# QueryViewClient Execution DAG and Node Architecture

## 1. Overview and Design Principles

`internal/views/queryclient` executes QueryView Search, Hybrid Search, Query, Search-by-PK, and read-side DML pipelines over a single in-process, compile-time-typed, skippable, stream-capable dataflow DAG engine.

The execution layer follows three principles:

1. **Nodes encapsulate locally recoverable failures.** Each node owns retryable, locally recoverable work (such as `shard_client` replica failover, hedging, and controlled stream rebuilds) and surfaces only failures it cannot recover on its own.
2. **Single attempts are strictly monotonic; retries happen outside the graph.** One `Executor.Run` never rewinds or rolls back nodes inside a graph. Graph-level retries and recompilations—such as `ErrQueryViewNotReady` schema/view refreshes, AutoLoad recovery, `ErrInconsistentRequery`, or `ResultSizeInsufficient` fallback—are driven by `Executor.RunWithRetry` and host orchestration policies.
3. **Graphs compose via nesting.** Any node may invoke the same `Executor` to execute a child graph, propagating cancellation and OpenTelemetry span parentage, returning only the child's net incremental cost and optional `SubTrace`, and sharing the outermost concurrency slot and retry budget.

### Scope and Boundaries

- **Standalone client boundary:** The DAG engine, canonical frames, and execution nodes are independent of `internal/proxy`. They carry no dependency on `*SearchTask`, `*QueryTask`, Proxy `metacache`, or Proxy task schedulers.
- **No distributed DAG scheduling:** Cross-node planning, worker dispatch, and shard-level failover remain inside `shard_client` and the Phase 1/Phase 2 QueryView protocol (see [Query Client Design](query_client.md)).
- **Materialized graph outputs:** Every declared graph output must have `OutputMode == OutputMaterialized`. Unmaterialized live streams are never transferred outside `Executor.Run`, ensuring all stream lifetimes close deterministically before `Run` returns.
- **Batch `ExecuteDQL` isolation:** Multi-query batch requests (`internal/proxy/execute_dql.go`) keep per-item error/panic isolation, partial success, item-level admission retries, and batch-level byte budgets in the host batch scheduler; each individual Search item runs this DAG internally.

---

## 2. Four-Layer Acyclic Package Architecture

Packages form a strict four-layer unidirectional dependency graph enforced by the Go compiler. No package under `internal/views/queryclient/...` or `internal/util/searchutil/agg` imports `internal/proxy/...`.

```text
internal/views/queryclient/dag      # Layer 1: Pure DAG engine (zero business/segcore/internalpb deps)
  ├── types.go                      # NodeID, NodeKind, OutputMode, JoinPolicy, StepAction, NodeSpec,
  │                                 # Node[T], Result[T], CostMerger, ExecContext, ExecConfig, RunResult
  ├── ref.go                        # Ref[T] (graphID + slot), Inputs, Add, AddStream, AddInput,
  │                                 # MustRead, ReadOptional, ReadExactlyOne, IsShared,
  │                                 # NewFuncNode, MergeExactlyOne, NestedQueryNode
  ├── builder.go                    # Builder and Build() static validation
  ├── graph.go                      # Immutable Graph and Explain()
  ├── executor.go                   # Single-scheduler O(V+E) Executor.Run, two-phase stream cancel,
  │                                 # nesting depth/cycle guard, slot lending, RunWithRetry
  ├── stream.go                     # WakeableStream contract, streamTracker, type-based leak guard
  └── trace.go                      # ExecutionTrace and NodeTraceEvent
          ▲
internal/views/queryclient/frame    # Layer 2: Canonical immutable frames, ReadBinding, ShardPlan,
  ├── frame.go                      # ReadBinding, ExecutionMeta, QueryBatch/QueryFrame/QueryResponse,
  │                                 # AnalyzerClient, StorageCostMerger
  ├── search.go                     # SearchBatch/SearchFrame/SearchResponse, FieldBatch,
  │                                 # PackedPlaceholder, ScoreInfo, node spec structs
  ├── scan.go                       # Scanner/SearchScanner/QueryScanner interfaces,
  │                                 # SearchStreamBundle, QueryStreamHandle, LoadErrorClassifier
  ├── wire.go                       # WireSpec, SearchWireSpec, QueryWireSpec
  ├── cursor.go                     # Search Iterator v2 cursor encoding/decoding
  └── error.go                      # ToMilvusError public error normalization
          ▲
internal/views/queryclient/nodes    # Layer 3: Reusable execution nodes
  │                                 # (depends only on dag, frame, internal/util/*, internal/agg,
  │                                 # internal/util/searchutil/agg)
          ▲
internal/views/queryclient          # Layer 4: Shard scanner adapter, graph assembly/compilation,
                                    # retry policies, and client entry points
```

Search aggregation computation lives in the proxy-independent package `internal/util/searchutil/agg` so `SearchAggNode` consumes it directly without depending on `internal/proxy`.

---

## 3. DAG Engine Core (`internal/views/queryclient/dag`)

### 3.1 Typed Nodes, References, and Immutable Inputs

- **`Node[T]` and `Result[T]`:** Every node declares a static `Spec() NodeSpec` and implements `Run(context.Context, *ExecContext, Inputs) (Result[T], error)`. Nodes must be reentrant and free of mutable per-run state.
- **`NodeKind`:** An open string classification (`KindScan`, `KindRequery`, `KindModel`, `KindAnalyzer`, `KindCompute`, `KindShape`, `KindControl` are defined in `package frame`; `dag` itself has no business constants).
- **`Ref[T]`:** Returned by `Add[T]`, `AddStream[S]`, or `AddInput[T]`. Each `Ref[T]` embeds `(graphID, slot, nodeID)` so references from another graph or a prior recompilation are rejected explicitly.
- **`Inputs`:** A per-worker immutable snapshot constructed by the scheduler containing only the settled incoming edges declared by that node. Edges skipped by `ActionJump` are unreadable even if their producer completed.
  - `MustRead[T]` reads a required active edge.
  - `ReadOptional[T]` reads an edge that may be `EdgeSkipped` (`(zero, false, nil)`), while still rejecting cross-graph or undeclared edges.
  - `ReadExactlyOne[T]` reads a `JoinExactlyOne` merge and fails if 0 or >=2 inputs are active.
  - `IsShared[T]` reports whether an output has more than one direct reachable consumer as a copy-on-write hint; correctness relies on frame immutability rather than `IsShared` alone.

### 3.2 Output Modes, Join Policies, and Control Flow

| Primitive | Values | Semantics |
| --- | --- | --- |
| `OutputMode` | `OutputMaterialized` | Immutable value freely shared across any fan-out. Must not embed a `WakeableStream` (including inside interface-typed containers such as `[]any` or `map[string]any`), because the executor guards stream leaks by inspecting types without traversing runtime container elements on the hot path, and closes all tracked streams when `Run` exits. |
| | `OutputStream` | Managed stream satisfying `WakeableStream` (`Close() error`, idempotent, concurrency-safe, and guaranteed to wake a blocked `Recv`). Enforced to have exactly one reachable consumer. |
| `JoinPolicy` | `JoinAll` (default) | Runs when all incoming edges are `EdgeReady`; cascade-skips if any incoming edge is `EdgeSkipped`. |
| | `JoinAny` | Runs after all incoming edges settle if at least one is `EdgeReady`; cascade-skips if all are `EdgeSkipped`. |
| | `JoinExactlyOne` | Runs after all incoming edges settle if exactly one is `EdgeReady`; cascade-skips if all are `EdgeSkipped`; fails the graph with an internal contract error if >=2 edges are `EdgeReady`. |
| `StepAction` | `ActionContinue` | Marks node `Done`, merges `Cost`, and marks all outgoing edges `EdgeReady`. |
| | `ActionSkip` | Single-node business bypass (e.g., 0 PKs for requery, 0 hits for highlight). Marks node `BypassSkipped`, forces zero cost, and publishes the typed passthrough/zero value on all outgoing edges (`EdgeReady`). |
| | `ActionJump` | Conditional routing. Validates `JumpTo` is non-empty, duplicate-free, and a subset of declared `JumpTargets`; marks selected outgoing edges `EdgeReady` and all remaining outgoing edges `EdgeSkipped`. |

Composition rules:

1. **Optional single-node execution** uses `ActionSkip` with downstream `JoinAll`.
2. **Mutually exclusive branches** (such as Search-by-PK all-null short-circuit vs normal search) use `ActionJump` paired with `MergeExactlyOne[T]` (`JoinExactlyOne`), with both branches producing the same output type `T`.
3. **Combined `R AND (A XOR B)` dependencies** merge the exclusive branches with `JoinExactlyOne` first, then join the required dependency `R` with `JoinAll`.
4. **Shared data across routed branches:** When a downstream node `E` depends on both router `P` and intermediate node `S` (`P -> S -> E`), `P`'s normal jump explicitly activates both `S` and `E` (`Jump(out, S, E)`), preventing `P -> E` from being marked `EdgeSkipped`.

### 3.3 State Boundary Contract

| Owner | Permitted State | Prohibited State |
| --- | --- | --- |
| `Node[T]` | Narrow immutable config, narrow service interfaces, upstream `Ref[T]` | Per-run mutable state; fat host objects (`*SearchTask`, `*QueryTask`, `*ViewQueryClient`) |
| `Inputs` | Read-only values on declared active incoming edges | In-place mutation of published frames, protobufs, slices, or maps |
| `ExecContext` | Pure execution infrastructure (`Tracer`, `TraceEnabled`, thread-safe non-blocking `Observer`) | Business intermediates (`ReadSchema`, `ShardPlans`, reduced results) or shared mutable state |

### 3.4 Builder and Static Validation

`Builder.Build(outputs ...NodeID) (*Graph, error)` freezes all specs, dependencies, jump targets, and outputs, and enforces seven static checks:

1. **Outputs:** Non-empty, duplicate-free, every output registered, and every output has `OutputMode == OutputMaterialized`.
2. **Nodes and dependencies:** Non-empty unique `NodeID`s; every dependency non-empty, duplicate-free, non-self-referential, registered, and bound to the same `graphID`.
3. **Reverse reachability pruning:** Reverse BFS from `outputs` along `Deps` retains only the reachable subgraph; all subsequent checks operate on the pruned subgraph.
4. **Cycle detection:** Kahn topological sort over the reachable subgraph rejects any cycle.
5. **Outgoing edges and `JumpTargets`:** `JumpTargets` must be duplicate-free and belong to surviving outgoing edges in the pruned subgraph. Returning `ActionJump` from a node without declared `JumpTargets` fails at runtime.
6. **Stream ownership:** `consumerCount(u)` counts reachable downstream references plus output appearances. Every `OutputStream` node must satisfy `consumerCount(u) == 1`.
7. **Type consistency:** `Add[T]`, `AddStream[S]`, and `AddInput[T]` bind reflection type metadata at registration time; `Build` checks static stream-leak types and runtime reads verify type compatibility.

The resulting `*Graph` is immutable, reusable across concurrent runs, and exposes `Explain() string` showing topology, output modes, join policies, and jump targets.

### 3.5 Executor Scheduling, Two-Phase Stream Cancellation, and Nesting

`Executor.Run` runs a single scheduler goroutine that exclusively owns graph state (`pendingCount` and `readyCount` per vertex) with explicit FIFO ready/skip queues in `O(V + E)` time:

1. **Snapshot dispatch:** When a vertex becomes ready, the scheduler builds an immutable `Inputs` snapshot for it and dispatches a worker. Workers recover panics and convert them into internal errors.
2. **Non-blocking completion drain:** `doneCh` is buffered to the full reachable vertex count so every in-flight worker can report completion without blocking even after cancellation.
3. **Two-phase stream-safe cancellation:**
   - *Phase 1 (first error or parent `ctx.Done()`):* Record the root error (preserving `context.Cause(ctx)` when canceled externally), stop dispatching new vertices, invoke `runCancel()`, and immediately trigger idempotent concurrent `Close()` on all tracked `WakeableStream`s in background cleanup goroutines tracked by `closeWg`. This unblocks consumers waiting in `Recv()` without stalling the scheduler's `doneCh` drain.
   - *Phase 2 (drain and close):* Drain all remaining in-flight workers from `doneCh` (immediately closing any late-registered streams) and wait on `closeWg` before returning. No worker goroutine or tracked stream remains live after `Run` exits.
4. **Dynamic nesting depth and cycle guard:** `Executor.Run` propagates an immutable call stack (`graphs []uint64`, `maxDepth`, `pool`) in `ctx`. Sibling branches may execute the same subgraph concurrently without false positives, while recursive re-entry (`graph.id` already in ancestor `graphs`) or depth exceeding `MaxNestingDepth` (default `8`) fails immediately with an internal error.
5. **Bounded worker-pool starvation prevention:** When `ExecConfig.PoolCap > 0`, a synchronous parent node calling a nested graph lends its acquired pool slot (`callerSlotKey`) directly to its child run rather than returning it to the shared pool, preventing unrelated siblings from starving the child.
6. **Cost merging and trace:** `CostMerger` accumulates net `Result.Cost` deltas across completed nodes (zero for `ActionSkip`; failed runs are discarded). When `TraceEnabled` is set, `ExecutionTrace` records per-node `NodeTraceEvent`s including `Done`, `BypassSkipped`, `CascadeSkipped`, `Jumped`, `Failed`, and nested `SubTrace`.

---

## 4. Recovery Boundaries and Metering

### 4.1 Three-Layer Recovery Model

Streaming scan nodes (`StreamSearchNode`, `StreamQueryNode`) encapsulate their own multi-attempt stream rebuild loops internally, keeping batch and stream scan boundaries symmetric and converging all recovery into three clean layers:

| Layer | Responsibility and State | Failure / Fallback Contract |
| --- | --- | --- |
| **1. Scan node self-healing** (`shard_client` + `Batch*ScanNode` / `Stream*Node`) | **Batch:** replica selection, hedging, Two-Stage FilterOnly + `QueryHook`, shard-level retries.<br>**Stream:** pre-first-chunk shard stream retries + post-first-chunk `for attempt` (`max(1, MaxRetries)`) full stream rebuilds, accumulating raw `RetryErrors []error` (driving failed-node exclusion and `BypassHandoff`). | Self-contained within the scan node. Invokes `LoadErrorClassifier` (`QueryViewLoadError`) **only on terminal scan failure** (batch failure or exhausted stream retries), never on model/compiler errors. |
| **2. Logical query recovery and recompilation** (`Executor.RunWithRetry` + top-level orchestration) | Caller owns mutable per-request state (`viewRefreshes`, `optimizedSearch`, `countFeatures`, same-`ReadBinding` `Embedding`/`PackedPlaceholder` cache). Handles:<br>• **Success fallback (`OnSuccess`):** `optimizedSearch && resultSizeInsufficient && isTopkReduce && EnableResultLimitCheck` → one-way flip `optimizedSearch = false`, record retry metrics, recompile and re-run reusing the same `ReadBinding` and caches.<br>• **Error recovery (`OnError`):** `ErrQueryViewNotReady` (non-iterator refresh up to 3 times with recompilation), `ErrCollectionNotLoaded` (AutoLoad), `ErrInconsistentRequery`.<br>• **Evaluation pass:** when `isRecallEvaluation` is enabled on non-hybrid Search, top-level orchestration runs a second ground-truth Search DAG serially after main success and computes recall. | Each attempt rebuilds a fresh `Attempt{Graph, Inputs, Decode}`. Nested `RunWithRetry` calls share the outermost extra-attempt budget (`budgetKey`) so retries never multiply across nesting levels. External cancellation returns `context.Cause(ctx)`; budget exhaustion preserves the last real terminal error. |
| **3. Host DML / batch layer** (Proxy / DML host) | **Upsert:** coordinates `WrapRetryLoop` + `WrapAttempt` with `taskmodel.RunDMLReadRetry` so DML slots are released during backoff/readiness waits and held only during actual reads.<br>**`ExecuteDQL`:** per-item isolation, partial success, item admission retries, and batch-level result byte limits. | The DAG never replays or owns DML write mutations. |

### 4.2 Cost, Metering, and Metadata Separation

| Artifact | Scope | Invariants |
| --- | --- | --- |
| `RunResult.Cost` | Single successful DAG attempt | Aggregated via injected `CostMerger` (`frame.StorageCostMerger`). Failed attempts are discarded; `ActionSkip` adds zero; nested runs return only their net delta so parent graphs never double-count. |
| Request-level `SearchUsage` | Logical Search / HybridSearch lifecycle | Recorded immediately as scan/requery reads complete (preserving retry accounting); reported once only on final uncancelled success; never overwritten by ground-truth recall runs. |
| `QueryReadUsage` | Query / Percentile / DML read paths | Merges per-field validity bits before rounding up across initial and percentile-rescan rounds; checks integer overflow; distinguishes disabled metering, valid zero usage, and missing usage errors. `SplitReadBytes` runs in the host after wire finalization. |
| `ExecutionMeta` | Final winning attempt | Records only the winning `ReadBinding`, `[]ShardPlan`, `ChannelSnapshots`, and feature flags; never polluted by failed attempts or recall evaluation. |

---

## 5. Canonical Data Frames and Read Binding (`internal/views/queryclient/frame`)

### 5.1 `ReadBinding`

All stages of one user query—PK lookup, embedding, primary Search, fallback Search, and conditional ground-truth recall—share one immutable `*frame.ReadBinding`:

- **Identity:** `DBName`, `CollectionName`, `CollectionID`, `ReadSchema` (exact `SchemaVersion`), and resolved `PartitionIDs`.
- **Mutually exclusive time / consistency contract:**
  1. Ordinary consistency sampling (`Strong`, `Bounded`, `Session`, `Eventually`; Strong skips Proxy TSO allocation when default consistency, guarantee timestamp, iterator, TTL properties, and metadata allow);
  2. Scalar `BarrierMVCC` (Customized timestamp, Delete `dr.ts`, Iterator first-page `BeginTs` / subsequent `GuaranteeTimestamp`, with aligned entity/collection TTL and initial `SessionTs`);
  3. Exact dual-frontier `MVCC` (`GrowingTimetick`, `TransformingTimetick`);
  4. Retained snapshot (`[]ShardPlan`, strictly distinguishing `nil` from an empty non-nil slice `[]ShardPlan{}`).
- **Iterator constraint:** Iterators do not refresh to a new snapshot on `ErrQueryViewNotReady`, while retaining AutoLoad recovery if the collection was released.

### 5.2 Batch vs Stream and Two-Stage Selection

Frozen once at compile time per attempt (retained across stream retries and all Hybrid sub-paths):

| Path | Streaming Condition | Notes |
| --- | --- | --- |
| Search / HybridSearch | `EnableReduceStream && !CollectSearchReadUsage` | `ReduceStreamChunkBytes` frozen at compile time |
| Plain / OrderBy / GroupBy Query | `EnableReduceStream && !CollectQueryReadUsage && Plans == nil && !HasPercentile` | — |
| Retained Requery | Always Batch | Executes directly against retained `[]ShardPlan` |
| Percentile Query (initial + rescan) | Always Batch | Retains per-shard summaries and `[]ShardPlan` |
| Complex Delete Read | Always Batch + completeness gate | Zero silent truncation |

Two-Stage FilterOnly + `QueryHook` applies to eligible non-hybrid sealed QN queries on both Batch and Stream paths inside `shard_client` (see [Query Client Design](query_client.md#filter-first-ann-search)).

### 5.3 Canonical Frames and Auxiliary Payloads

All frames and their embedded protobufs, slices, and maps are immutable once published. Transforming operators allocate a fresh outer envelope and copy only modified fields without deep-copying untouched large payloads.

| Type | Contract and Invariants |
| --- | --- |
| `*frame.SearchBatch` | Raw `[]*internalpb.SearchResults`, `[]ShardPlan`, `ReadBinding`, `IsAdvanced` (`len(SubReqs) > 0`), ordered sub-request layout, metric/score metadata, empty-shard records, request flags (`IsTopkReduce`, `IsRecallEvaluation`, `FeatureBits`), and stage metering attribution. |
| `*frame.SearchFrame` | Explicit `SearchMode` (`SearchUnfused`, `SearchFused`, `SearchAgg`), `IsAdvanced`, per-path windows, `[]ScoreInfo` (metric + `ScoreRewritten`), `(PK, elementIndex)` row identity, GroupBy layout, `AllSearchCount` (captured before reranking), `ExecutionMeta`, and `ResultSizeInsufficient` (computed on the final hit window, excluded for `SearchAgg`, before null-vector expansion). |
| `*frame.QueryBatch` | Raw `[]*internalpb.RetrieveResults`, all winning `[]ShardPlan` (distinguishing `nil` vs non-nil empty), `ChannelSnapshots` (covering all winning shards including empty shards via `max(Growing, Transform)`), `ReadBinding`, `QueryPurpose` (`QueryNormal`, `QueryRetained`, `QueryPercentile`, `QueryDML`), `ComputedResults`, completeness evidence, and `ReadUsage`. |
| `*frame.QueryFrame` | Reduced `*internalpb.RetrieveResults`, `QueryMode` (`QueryPlain`, `QueryOrderBy`, `QueryGroupRaw`, `QueryGroupFinal`), `QueryMeta`, `ComputedResults`, `ElementLevel`/`ElementIndices`, and internal vs public mode flags. |
| `*frame.FieldBatch` | Row-aligned column data carrying `FieldSource` (`FieldsFromReduced` for no-requery rerank or `FieldsFromRetainedRead` for retained requery) and PK/element identity. |
| `*frame.PackedPlaceholder` | Immutable placeholder payload (`PlaceholderFromPK` or `PlaceholderFromEmbedding`) carrying `OrigNQ`, `ValidNQ`, `ValidData`, ordered `Paths []PackedPath` (each with `PlaceholderGroup` and updated `Nq`), and `ApplyToSearchRequest` (clones request before patching). |
| `*frame.SearchStreamBundle` / `*frame.QueryStreamHandle` | Managed `dag.WakeableStream` handles exposing concurrent-safe `Close()` and `CloseAndMeta()` (guaranteed to drain/close before reading post-retry `[]ShardPlan`, `ChannelSnapshots`, and `FeatureBits`). Never embedded inside shareable frames. |
| `frame.WireSpec` / `SearchWireSpec` / `QueryWireSpec` | Public wire finalization options (`IsIterator`, `GuaranteeTimestamp`, `SessionTs`, `Timezone`, `TimeFields`, `OnReduced`, `MeasureReturnedBytes`, `CalcDistanceOutputName`, `MaxOutputSize`, `LegacyGroupByWire`, etc.). |

---

## 6. Execution Node Catalog (`internal/views/queryclient/nodes` & `dag`)

### 6.1 Control, Routing, and Nesting (`frame.KindControl`)

| Node | Package | Join / Mode | Input → Output | Responsibilities and Invariants |
| --- | --- | --- | --- | --- |
| `MergeExactlyOne[T]` | `dag` | `JoinExactlyOne` / Materialized | Mutually exclusive `Ref[T]` branches → `T` | Merges exclusive routed branches via `dag.ReadExactlyOne`; fails if >=2 branches become active. |
| `NestedQueryNode[Out]` | `dag` | `JoinAll` / Materialized | Upstream inputs → `Out` | Executes a dynamically built child `*dag.Graph` on the same `Executor`; propagates span context, nesting depth/cycle guard, caller pool slot, net `Cost`, and `SubTrace`. |
| `NewEmptySearchResponseFunc` | `nodes` | `JoinAll` / Materialized | `*PackedPlaceholder` → `*milvuspb.SearchResults` | Builds a standard zero-hit Search response for all-null Search-by-PK inputs (`NumQueries = OrigNQ`, `TopK = 0`, zero `Topks`, typed empty `Ids`). |
| `ReducedFieldExtractFunc` | `nodes` | `JoinAll` / Materialized | `*SearchFrame` → `*FieldBatch` | Extracts a `*FieldBatch` (`FieldsFromReduced`) from already-reduced search hits on no-requery rerank paths. |

### 6.2 Model and Analyzer (`frame.KindModel` / `frame.KindAnalyzer`)

| Node | Kind | Input → Output | Responsibilities and Skip Rules |
| --- | --- | --- | --- |
| `EmbeddingNode` | `KindModel` | `*internalpb.SearchRequest` + `ReadBinding` → `*PackedPlaceholder` | Invokes `util/function/embedding.FunctionExecutor` only for fields actually queried (single or per-subrequest Hybrid); emits immutable `*PackedPlaceholder` with per-path `PlaceholderGroup` and updated `Nq`. Skipped via `ActionSkip` when no embedding is needed; cacheable within one `ReadBinding` generation. |
| `HighlightNode` | `KindAnalyzer` / `KindModel` | `*SearchFrame` → `*SearchFrame` | Stateless across calls. Lexical mode runs through injected `frame.AnalyzerClient` (pinned to `ReadSchemaVersion`) with concurrency bounds, handling nullable/default/dynamic JSON fields, `AnalyzerNames`, `Topks`, and fragment formatting. Semantic mode invokes `util/function/highlight.SemanticHighlight`. Returns `ActionSkip(frame)` with zero RPCs when there are 0 hits. |

### 6.3 Distributed Scan and Retained Requery (`frame.KindScan` / `frame.KindRequery`)

| Node | Kind | Input → Output | Responsibilities and Failure Contract |
| --- | --- | --- | --- |
| `BatchSearchScanNode` | `KindScan` | `CompiledSearchPlan` (+ optional `*PackedPlaceholder`) → `*SearchBatch` | Clones the search request, applies `*PackedPlaceholder`, delegates single/Hybrid batch fanout (replica routing, hedging, Two-Stage FilterOnly + `QueryHook`, shard retries) to `frame.SearchScanner`, and normalizes terminal errors through `LoadErrorClassifier`. |
| `StreamSearchNode` | `KindScan` | `CompiledSearchPlan` (+ optional `*PackedPlaceholder`) → `*SearchFrame` | Self-contained streaming Search: opens single/Hybrid `*SearchStreamBundle` inside a `for attempt` (`max(1, MaxRetries)`) rebuild loop, consumes sub-streams concurrently (canceling and joining siblings on first error), enforces `preserveCandidates` (Hybrid GroupBy), `Offset=0` cloning (GroupBy+OrderBy), chunk validation, `MaxOutputSize`, and `CloseAndMeta()` metadata merge. Accumulates raw `RetryErrors` across attempts and classifies only terminal exhaustion via `LoadErrorClassifier`. |
| `BatchQueryScanNode` | `KindScan` | `CompiledQueryPlan` → `*QueryBatch` | Delegates batch Query fanout to `frame.QueryScanner`, records `ChannelSnapshots` for all winning shards (including empty shards), and classifies terminal errors via `LoadErrorClassifier`. |
| `StreamQueryNode` | `KindScan` | `CompiledQueryPlan` → `*QueryBatch` | Self-contained streaming Query: opens `*QueryStreamHandle` inside a `for attempt` (`max(1, MaxRetries)`) loop, performs `drainOrderBy` duplicate-PK checking on ungrouped OrderBy, validates chunks/`ComputedResults`/`HasMoreResult`/`MaxOutputSize`, merges `CloseAndMeta()` snapshots/feature bits, and classifies terminal exhaustion via `LoadErrorClassifier`. |
| `RetainedRequeryNode` | `KindRequery` | `*SearchFrame` → `*FieldBatch` | Skips Phase 1 completely; extracts either pre-rerank candidate PKs or final winning PKs and dispatches `QueryOnView` directly against the upstream non-nil `[]ShardPlan` (preserving empty-slice semantics, WAL replica, workers, segment selection union, View version, dual-frontier MVCC, and `ReadSchema`). Returns `ActionSkip` on 0 PKs. Never replans locally; returns only its net `StorageCost` delta. |
| `QueryPercentileAggNode` | `KindRequery` | `*QueryBatch` → `*QueryFrame` | Runs two-phase exact percentile aggregation via `internal/agg` and a retained-plan rescan callback (cloning `plannedRetrieve`, preserving predicates/TTL, rewriting aggregates, clearing OrderBy, setting `Limit=-1`, reusing `[]ShardPlan`). Second-round failures abort without view reselection; `ReadUsage` merges validity bits with round one before rounding. |

### 6.4 Search Compute (`frame.KindCompute`)

| Node | Input → Output | Responsibilities |
| --- | --- | --- |
| `SearchReduceNode` | `*SearchBatch` → `*SearchFrame` | Reduces single-path or per-subrequest Hybrid (`IsAdvanced = len(SubReqs) > 0`, including single-subrequest Hybrid) across shards; supports `reduceOffset=0` for downstream OrderBy; preserves per-path `ScoreInfo`, `AllSearchCount`, and field names. |
| `ElementCollapseNode` | `*SearchFrame` → `*SearchFrame` | Preserves `(PK, elementIndex)` identity when all Hybrid sub-searches are element-level on the same parent struct; otherwise collapses element hits to document level (`max`/`sum`/`avg`/top-k) using runtime metric direction and `ScoreRewritten`. |
| `SearchAggNode` | `*SearchFrame` → `*SearchFrame` (`SearchAgg`) | Uses `internal/util/searchutil/agg` to build nested `AggBuckets`, per-NQ `AggTopks`, zeroed `Topks`, and preserved `AllSearchCount`. Downstream `SearchProjectNode` physical pruning, `HighlightNode`, and `ResultSizeInsufficient` checks are bypassed in `SearchAgg` mode. |
| `ScoreRerankNode` | `*SearchFrame` → `*SearchFrame` | Classic protobuf fusion and reranking: legacy RRF / Weighted multi-path fusion and `FunctionScore` (Decay, Boost, Model Rerank). |
| `FunctionChainNode` | `*SearchFrame` → `*SearchFrame` | Arrow DataFrame `FunctionChain` execution: distinguishes explicit chain limits from request limits, applies the single window/offset point, validates empty inputs, honors `GroupScorer` and system-column rules, and releases all Arrow buffers on every exit path. |
| `HybridAssembleNode` | `candidates`, `ranked *SearchFrame` → `*SearchFrame` | No-requery Hybrid path: aligns candidate columns carried by sub-search results to the final ranked hit order. |
| `OrganizeFieldsNode` | `target *SearchFrame` + `*FieldBatch` → `*SearchFrame` | Reorders and attaches fetched or reduced fields by PK or `(PK, elementIndex)` identity with copy-on-write safety. Reusable under distinct `NodeID`s both before Hybrid function reranking and after final ranking. |
| `SearchOrderByNode` | `*SearchFrame` → `*SearchFrame` | Non-hybrid Search `order_by` sorting across supported scalar/JSON/dynamic key types with final `offset`/`limit` slicing (reordering `Geometry`, `Text`, and `Timestamptz` columns alongside). |

### 6.5 Query Compute and Completeness (`frame.KindCompute`)

| Node | Input → Output | Responsibilities |
| --- | --- | --- |
| `QueryMergeNode` | `*QueryBatch` → `*QueryFrame` | Merges shard retrieve results via `queryutil`: `SortAndCheckPKPage` (`QueryPlain`, PK dedup + pagination) or `ConcatAndCheckPK` (`QueryOrderBy`, concat + PK uniqueness check). |
| `QueryGroupAggNode` | `*QueryBatch` → `*QueryFrame` | Non-percentile GroupBy/Aggregate reduction: finalizes directly when unordered (`QueryGroupFinal`), or emits raw `[group_cols..., agg_cols...]` layout (`QueryGroupRaw`) for downstream ordering. |
| `QueryOrderByNode` | `*QueryFrame` → `*QueryFrame` | Applies `queryutil.OrderByLimit(offset + limit)` by either field IDs or raw aggregate column positions. |
| `QuerySliceNode` | `*QueryFrame` → `*QueryFrame` | Applies `queryutil.Slice(limit, offset)` window slicing. |
| `QueryRemapNode` | `*QueryFrame` → `*QueryFrame` | Projects output columns via `FieldIDRemap` (matching dynamic subkeys by `$meta` FieldID) on OrderBy paths or `AggregationFieldMap.Finalize` on `QueryGroupRaw` paths. |
| `QueryComplementFieldsNode` | `*QueryFrame` → `*QueryFrame` | Populates schema metadata (`FieldName`, `Type`, `IsDynamic`) on returned columns and strips the internal timestamp column on non-grouped paths. |
| `QueryPostProcessNode` | `*QueryFrame` → `*QueryFrame` | Executes a compiled `chain.QueryPostProcessPlan` Arrow function chain on plain query results after pagination and field completion, keeping the input frame immutable and releasing all Arrow buffers. Returns `ActionSkip` when `plan == nil` or row count is 0. |
| `RequireCompleteBatchNode` | `*QueryBatch` → `*QueryBatch` | Generic zero-truncation completeness gate (used by complex Delete reads): verifies `HasMoreResult == false` on every shard batch (including empty batches) before any reduction or pagination. |

### 6.6 Shaping and Wire Finalization (`frame.KindShape`)

| Node | Input → Output | Responsibilities and Boundaries |
| --- | --- | --- |
| `PackPlaceholderNode` | `*QueryResponse` → `*PackedPlaceholder` | Converts Search-by-PK lookup rows into a `*PackedPlaceholder`: verifies no missing PKs, reorders vectors/BM25 text to match request ID order, packs `PlaceholderGroup` and `ValidData`. Routes via `ActionJump`: `Jump(empty)` when all inputs are null (`len(ValidData) > 0 && ValidNQ == 0`), otherwise `Jump(main, expand)`. |
| `ExpandNullVectorsNode` | `*milvuspb.SearchResults` + `*PackedPlaceholder` → `*milvuspb.SearchResults` | Restores original `NumQueries`, `Topks`, and non-empty `AggTopks` slots (inserting `0` for null inputs without inserting synthetic hit rows) after `ResultSizeInsufficient` evaluation. Returns `ActionSkip` when `len(ValidData) == 0`. |
| `SearchProjectNode` | `*SearchFrame` → `*SearchFrame` | Internal logical projection: prunes temporary rerank/highlight columns against `translatedOutputFields`, reconstructs `ArrayOfStruct` fields, ensures explicit PK column presence, and sets `OutputFields`, `CollectionName`, and `PrimaryFieldName`. Produces a clean internal `*SearchFrame` reusable by nested queries; skips physical pruning in `SearchAgg` mode. |
| `SearchWireFinalizeNode` | `*SearchFrame` → `*frame.SearchResponse` | Outermost Search wire boundary: encodes Iterator v2 cursor (from unrounded scores, PK, and element index) → `RoundSearchScores` → initial `SessionTs` → `Geometry` WKB→WKT conversion (including GroupBy columns, strictly before legacy singular GroupBy downgrade) → `Timestamptz` formatting/extraction → optional legacy GroupBy wire downgrade → logical returned-byte measurement. |
| `QueryWireFinalizeNode` | `*QueryFrame` → `*frame.QueryResponse` | Outermost Query wire boundary: converts to `*milvuspb.QueryResults`, converts `ElementIndices`, fills empty-page stored columns (`FillRetrieveResultIfEmpty`) before appending `ComputedResults`, converts `Geometry` WKB→WKT, rewrites synthetic `calc_distance` column (`RewriteCalcDistanceColumn`) and appends its name only when present, reconstructs `ArrayOfStruct` fields and preserves zero-FieldID computed output names in `OutputFields`, invokes `OnReduced`, sets initial iterator `SessionTs`, formats `Timestamptz` fields, enforces `MaxOutputSize` when configured (e.g., PostProcess queries), and measures logical returned bytes. Internal requery callers consume `*QueryFrame` or `Requery: true` directly without formatting/size limits. |

---

## 7. Control-Plane and Host Responsibilities (Outside the DAG)

Five concerns intentionally stay outside the dataflow DAG:

1. **`ResultSizeInsufficient` Fallback:** Handled by `Executor.RunWithRetry` (`OnSuccess`), flipping `optimizedSearch = false` irreversibly and recompiling with the shared `ReadBinding` and caches.
2. **`RecallEval`:** Driven by top-level Search orchestration when `isRecallEvaluation == true` on non-hybrid requests; runs a serial ground-truth Search DAG (`optimized=false`) after main success and computes recall.
3. **`ExplainSearch`:** Reuses the request compiler in plan-only mode without entering `Executor`, issuing zero network or model calls.
4. **`Statistics`:** Splits loaded vs unloaded partitions in the host; loaded partitions execute through the shard scanner while unloaded partitions fall back to DataCoord metadata counts.
5. **Batch `ExecuteDQL` and DML Write Paths:** `ExecuteDQL` retains host-level batch scheduling, item isolation, and batch byte limits; `Upsert` retains `RunDMLReadRetry` slot lifecycle and write conflict handling; `Delete` retains PK deduplication and write execution while reusing `BatchQueryScanNode -> RequireCompleteBatchNode` for expression reads.

---

## 8. Key Packages

- **DAG engine:** `internal/views/queryclient/dag/{types,ref,builder,graph,executor,stream,trace}.go`
- **Canonical frames and contracts:** `internal/views/queryclient/frame/{frame,search,scan,wire,cursor,error}.go`
- **Execution nodes:** `internal/views/queryclient/nodes/{query,query_post_process,query_scan,query_wire,aggregate,complete,search,search_scan,search_reduce,search_agg,search_fields,search_order,search_project,search_wire,element_collapse,rerank,highlight,embedding,search_by_pk,scan,wire_fields}.go`
- **Shared search aggregation:** `internal/util/searchutil/agg/`
- **Scanner adapter and client wiring:** `internal/views/queryclient/{scanner,shard_client,legacy_client,legacy_reduce}.go`
- **Proxy integration points:** `internal/proxy/dql/{query_pipeline,search_pipeline,highlighter,task_query,task_search,search_requery,calc_distance}.go`, `internal/proxy/impl.go`, `internal/proxy/dml/task_delete.go`
