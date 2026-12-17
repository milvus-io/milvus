# ViewQueryClient execution DAG and node architecture

## 1. Scope and ownership

The standalone [ViewQueryClient](query_client.md) accepts preprocessed Go
requests. Its compiler binds the schema, partitions, read time and output
fields, then builds a typed in-process graph for Search, HybridSearch,
Search-by-PK, Query or the read portion of a mutation. The client owns every
step through wire finalization. It can run without Proxy tasks or a scheduler.

- `dag.Executor.Run` executes one graph monotonically. The client uses
  `runWithPolicy` and `Executor.RunWithRetry` to rebuild complete attempts.
- Scan nodes use the relevant methods of `frame.ScanRuntime`. Its implementation,
  `shardScanner`, coordinates VChannel fan-out, shard reduction, retained plans and streams.
  `shardViewQueryClient` handles replica selection, hedging, two-stage search,
  worker dispatch and shard-local replanning.
- Nested reads share the current admission, context, concurrency pool and
  retry allowance. Each child reports its incremental cost. All declared
  graph outputs are materialized, so no live stream escapes `Executor.Run`.
- Proxy `SearchTask` and `QueryTask` unpack the external API envelope, arrange
  per-attempt queue admission and report metrics. `ExecuteDQL` retains item
  isolation, admission retries, partial success and batch byte budgets.

---

## 2. Five-layer package architecture

An arrow points to a dependency. Each package may also use the contracts of
lower layers directly. No lower layer imports its parent `queryclient`.
Neither this tree nor `internal/util/searchutil/agg` imports Proxy packages.

```text
5  queryclient   Public reads, admission, compilers, binding and transport
       ↓
4  plan          Logical graph, optimizer passes and physical lowering
       ↓
3  nodes         Reusable typed operators and scan consumers
       ↓
2  frame         Read schema, execution data, scanner interfaces and reports
       ↓
1  dag           Generic graph builder, scheduler, control flow and tracing
```

`dag` has no Milvus query or storage semantics. `frame` provides
`StorageCostMerger` and the scanner contracts. `nodes` and `plan` use those
contracts without importing gRPC or `internal/views/viewerror`.
`shardScanner` implements `frame.ScanRuntime` in the client package.

### 2.1 Logical plans

`LogicalBuilder` assigns stable IDs and records typed operators and edges in
topological order. `Build` validates dependencies and infers output schemas.
The frontend supplies parsed expressions, field demands and immutable
operator specifications. Runtime handles and callbacks belong to `LowerEnv`.
For example, `LogicalPostProcess` carries the prepared chain representation
and projection while lowering rebuilds executable operators from `Repr`.

| Read | Logical path |
| --- | --- |
| Search | `Embed → VectorScan → [Rerank] → [Sort] → [Highlight] → Project` |
| HybridSearch | `Embed → VectorScan → Collapse → Rerank → [Highlight] → Project`. A single hybrid sub-request retains its path layout. |
| Search aggregation | `Embed → VectorScan → SearchAgg → Project`. The wire node emits the aggregate layout. |
| Search by primary key | `Lookup(SearchByPK) → Embed → VectorScan → Project`. The compact input determines the inner Search plan. |
| Query and Upsert read | `ScalarScan → [GroupAgg] → [Sort] → [Slice] → Project → [PostProcess]`. Plain PK merge owns its page. Percentile aggregation owns its retained rescan and page. Post-processing requires a plain query. |
| Query with an expression reference | `Lookup(CalcDistanceRef) → ScalarScan` followed by the main Query operators. A literal vector is already part of the main scan. |
| Complex Delete | `ScalarScan → Project` with a complete raw batch as the physical output. |

`FallbackPolicy` and `RecallPolicy` annotate the vector scan. They affect
execution without adding result-dependent decisions to the logical graph.

### 2.2 Optimization and lowering

`plan.Optimize` works on a private graph copy and applies three ordered passes.

1. `DeadNodeAndCSEPass` drops unreachable nodes and shares equivalent lookups
   and embeddings whose inputs identify the same operation.
2. `PartitionRouteAndPushdownPass` routes the original parsed predicates,
   including each hybrid sub-request. It sets Search reduction offset to zero
   before a final sort. A grouped query that sorts after aggregation keeps the
   raw group layout until ordering and output remapping are complete.
3. `ColumnPruningAndLateMaterializationPass` propagates output, reranking,
   sort and highlight demands. It selects scan columns and inserts
   `LogicalFetchFields` when needed. Single-path reranking consumes the
   columns already present in the reduced scan. A retained fetch then reads
   only the selected IDs. Hybrid reranking that needs fields can fetch them
   before ranking and reuse the batch for final alignment. Inline columns
   use hybrid assembly or reduced-field extraction when ranking changes row
   order. Explicit requery policies can require a retained read even on
   ID-only pages.

`plan.Lower` builds one typed physical graph and exposes output references
in logical output order. It chooses streaming or batch scans, selects reduction
operators, expands the vector scan policies and appends wire finalization.
Nested plans are built only when their controlling data is available.
`ExplainSearch` stops at the optimized scan and formats its expression plan
without executing the graph.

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
6. **Cost merging and trace:** `CostMerger` accumulates net `Result.Cost` deltas across completed nodes (zero for `ActionSkip`; failed runs are discarded). When `TraceEnabled` is set, `ExecutionTrace` records per-node `NodeTraceEvent`s including `Done`, `BypassSkipped`, `CascadeSkipped`, `Jumped`, `Failed`, and nested `SubTrace`. Nodes may attach a `NodeProfile` to their result to report `InputRows`, `OutputRows` and `OutputBytes` to both trace and observer. A nil profile means the node provided no measurements.

---

## 4. Recovery Boundaries and Metering

### 4.1 Three-Layer Recovery Model

`shardScanner` owns stream rebuilds and batch fallback. A scan node supplies a
callback that consumes one attempt into a private frame. Setup retries require
a retryable View error. During receive, gRPC Unavailable also permits a retry.
The runtime bounds attempts by `max(1, MaxRetries())` and retains the original
receive errors for worker exclusion. A cancellation callback closes the handle
to wake blocked receivers. After success, `CloseAndMeta` joins producers before
reading the winning plans. The runtime merges execution features and fills in
missing channel frontiers, including shards that returned no rows.

| Layer | Responsibility and State | Failure / Fallback Contract |
| --- | --- | --- |
| **1. Scan** | `shardScanner` coordinates local retries with `shardViewQueryClient`. Stream setup and receive retries before output share the shard budget. A failed materialization can rebuild the stream with accumulated `RetryErrors` for failed-node exclusion and handoff bypass. | The runtime converts terminal errors through `ToMilvusError`. `QueryViewLoadError` probes load state only for `ErrQueryViewNotReady` or `ErrServiceUnavailable`. |
| **2. Logical read** | `readRunner` rebuilds an attempt for AutoLoad after `ErrCollectionNotLoaded`, a metadata refresh after `ErrQueryViewNotReady`, or a full DQL restart after `ErrInconsistentRequery`. | Ten attempts include the initial read. At most three non-iterator refreshes may invalidate metadata. A retained read propagates failure to its parent. Parent cancellation takes precedence via `context.Cause`. |
| **3. Host** | `Admission.AcquireLoop` surrounds readiness, attempts and backoff. `AcquireAttempt` spans one admitted graph, decoding and completion reporting. | Proxy DQL enqueues a fresh task per attempt. Upsert delegates slot release and reacquisition to `taskmodel.RunDMLReadRetry`. Only the host can retry a mutation. |

The request admission takes precedence over the client default. With no
admission configured, `noopAdmission` executes callbacks synchronously.
Fallback and recall are conditional graph edges within an admitted attempt.
They do not consume restart budget.

### 4.2 Cost, Metering, and Metadata Separation

| Artifact | Scope | Invariants |
| --- | --- | --- |
| `RunResult.Cost` | Single successful DAG attempt | Aggregated via injected `CostMerger` (`frame.StorageCostMerger`). Failed attempts are discarded; `ActionSkip` adds zero; nested runs return only their net delta so parent graphs never double-count. |
| Request-level `SearchUsage` | Logical Search / HybridSearch lifecycle | Recorded immediately as scan/requery reads complete (preserving retry accounting); reported once only on final uncancelled success; never overwritten by ground-truth recall runs. |
| `QueryReadUsage` | Query / Percentile / DML read paths | Merges per-field validity bits before rounding up across initial and percentile-rescan rounds; checks integer overflow; distinguishes disabled metering, valid zero usage, and missing usage errors. `SplitReadBytes` runs in the host after wire finalization. |
| `ExecutionMeta` | Winning result | Carries the selected binding, plans, channel snapshots and feature flags. Search cost includes the winning ANN branch and its field reads. Search-by-PK also includes the lookup. |
| `frame.ExecutionReport` | One admitted graph | Includes `PlanName`, `FallbackTriggered`, `FallbackInsufficient`, `RecallEvaluated`, `FeatureBits` and `ScanCost`. Traced requests include `LogicalExplain`, `PhysicalExplain` and the execution trace with nested `SubTrace` values. |

---

## 5. Canonical Data Frames and Read Binding (`internal/views/queryclient/frame`)

### 5.1 `ReadBinding`

`resolveReadBinding` pins `DBName`, `ResolvedCollectionName`, `CollectionID`,
`VChannels`, explicit partition restrictions and the exact `ReadSchema`,
including version zero. For partition-key collections, the optimizer routes
predicates against an attempt-local binding before any scan sees it. Related
reads share the same schema and snapshot. A refresh rebuilds embeddings and
packed inputs against the new schema.

The [read contract](query_client.md#read-binding-and-recovery) selects ordinary
consistency sampling, scalar `BarrierMVCC`, an exact `MVCC` pair or retained
`[]frame.ShardPlan`. A non-nil empty plan slice is authoritative. An iterator
returns `SessionTs` for the initial snapshot and pins subsequent pages to the
supplied guarantee. It may wait for AutoLoad after release, but never refreshes
the snapshot on `ErrQueryViewNotReady`.

### 5.2 Batch vs Stream and Two-Stage Selection

Frozen once at compile time per attempt (retained across stream retries and all Hybrid sub-paths):

| Path | Streaming Condition | Notes |
| --- | --- | --- |
| Search / HybridSearch | `EnableReduceStream && !CollectSearchReadUsage` | `ReduceStreamChunkBytes` frozen at compile time |
| Plain / OrderBy / GroupBy Query | `EnableReduceStream && !CollectQueryReadUsage && RetainedPlans == nil && !HasPercentile && !RequireComplete` | — |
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
| `*frame.QueryBatch` | Raw `[]*internalpb.RetrieveResults`, all winning `[]ShardPlan` (distinguishing `nil` vs non-nil empty), `ChannelSnapshots` (covering all winning shards including empty shards via `max(Growing, Transform)`), `ReadBinding`, `QueryPurpose` (`QueryOrdinary`, `QueryRetained`, `QueryPercentile`, `QueryDML`), `ComputedResults`, completeness evidence, and `ReadUsage`. |
| `*frame.QueryFrame` | Reduced `*internalpb.RetrieveResults`, `QueryMode` (`QueryPlain`, `QueryOrderBy`, `QueryGroupRaw`, `QueryGroupFinal`), `QueryMeta`, `ComputedResults`, `ElementLevel`/`ElementIndices`, and internal vs public mode flags. |
| `*frame.FieldBatch` | Row-aligned column data carrying `FieldSource` (`FieldsFromReduce` for no-requery rerank or `FieldsFromRetainedRead` for retained requery) and PK/element identity. |
| `*frame.PackedPlaceholder` | Immutable placeholder payload (`PlaceholderFromPK` or `PlaceholderFromEmbedding`) carrying `OrigNQ`, `ValidNQ`, `ValidData`, ordered `SubPlaceholders` (each with `PlaceholderGroup` and updated `Nq`), and `ApplyToSearchRequest` (clones request before patching). |
| `*frame.SearchStreamBundle` / `*frame.QueryStreamHandle` | Managed `dag.WakeableStream` handles exposing concurrent-safe `Close()` and `CloseAndMeta()` (guaranteed to drain/close before reading post-retry `[]ShardPlan`, `ChannelSnapshots`, and `FeatureBits`). Never embedded inside shareable frames. |
| `frame.WireSpec` / `SearchWireSpec` / `QueryWireSpec` | Public wire finalization options (`IsIterator`, `GuaranteeTimestamp`, `SessionTs`, `Timezone`, `TimeFields`, `OnReduced`, `MeasureReturnedBytes`, `CalcDistanceOutputName`, `MaxOutputSize`, `LegacyGroupByWire`, etc.). |

---

## 6. Execution Node Catalog (`internal/views/queryclient/nodes` & `dag`)

### 6.1 Control, Routing, and Nesting (`frame.KindControl`)

| Node | Package | Join / Mode | Input → Output | Responsibilities and Invariants |
| --- | --- | --- | --- | --- |
| `MergeExactlyOne[T]` | `dag` | `JoinExactlyOne` / Materialized | Mutually exclusive `Ref[T]` branches → `T` | Merges exclusive routed branches via `dag.ReadExactlyOne`; fails if >=2 branches become active. |
| `NestedQueryNode[Out]` | `dag` | `JoinAll` / Materialized | Upstream inputs → `Out` | Executes a dynamically built child `*dag.Graph` on the same `Executor`; propagates span context, nesting depth/cycle guard, caller pool slot, net `Cost`, and `SubTrace`. |
| `SearchFallbackCheckNode` | `nodes` | `JoinAll` / Materialized | `*SearchFrame` → `*SearchFrame` | Tests reduced top-k and the final hit window. Routes to fallback or the exclusive merge. |
| `NewEmptySearchResponseFunc` | `nodes` | `JoinAll` / Materialized | `*PackedPlaceholder` → `*milvuspb.SearchResults` | Builds a standard zero-hit Search response for all-null Search-by-PK inputs (`NumQueries = OrigNQ`, `TopK = 0`, zero `Topks`, typed empty `Ids`). |
| `ReducedFieldExtractFunc` | `nodes` | `JoinAll` / Materialized | `*SearchFrame` → `*FieldBatch` | Extracts a `*FieldBatch` (`FieldsFromReduce`) from already-reduced search hits on no-requery rerank paths. |

### 6.2 Model and Analyzer (`frame.KindModel` / `frame.KindAnalyzer`)

| Node | Kind | Input → Output | Responsibilities and Skip Rules |
| --- | --- | --- | --- |
| `EmbeddingNode` | `KindModel` | `*internalpb.SearchRequest` + `ReadBinding` → `*PackedPlaceholder` | Invokes `util/function/embedding.FunctionExecutor` only for fields actually queried (single or per-subrequest Hybrid); emits immutable `*PackedPlaceholder` with per-path `PlaceholderGroup` and updated `Nq`. Skipped via `ActionSkip` when no embedding is needed; cacheable within one `ReadBinding` generation. |
| `HighlightNode` | `KindAnalyzer` / `KindModel` | `*SearchFrame` → `*SearchFrame` | Stateless across calls. Lexical mode runs through injected `frame.AnalyzerClient` (pinned to `ReadSchemaVersion`) with concurrency bounds, handling nullable/default/dynamic JSON fields, `AnalyzerNames`, `Topks`, and fragment formatting. Semantic mode invokes `util/function/highlight.SemanticHighlight`. Returns `ActionSkip(frame)` with zero RPCs when there are 0 hits. |

### 6.3 Distributed Scan and Retained Requery (`frame.KindScan` / `frame.KindRequery`)

| Node | Kind | Input → Output | Responsibilities and Failure Contract |
| --- | --- | --- | --- |
| `BatchSearchScanNode` | `KindScan` | `CompiledSearchPlan` (+ optional `*PackedPlaceholder`) → `*SearchBatch` | Applies the packed placeholder to a private request, calls `SearchBatch`, and records the raw results, read usage and winning plans. |
| `StreamSearchNode` | `KindScan` | `CompiledSearchPlan` (+ optional `*PackedPlaceholder`) → `*SearchFrame` | Calls `SearchStream` with a callback that consumes single or Hybrid results, joins siblings on failure, preserves Hybrid GroupBy candidates and enforces the output limit. GroupBy with OrderBy sends offset zero and retains the final window. |
| `BatchQueryScanNode` | `KindScan` | `CompiledQueryPlan` → `*QueryBatch` | Calls `QueryBatch` and materializes per-shard rows, snapshots, cost and optional read usage. |
| `StreamQueryNode` | `KindScan` | `CompiledQueryPlan` → `*QueryBatch` | Calls `QueryStream` with a callback that validates chunks, computed columns, truncation and output size. It drains ungrouped OrderBy streams for duplicate-PK checking. |
| `RetainedRequeryNode` | `KindRequery` | `*SearchFrame` → `*FieldBatch` | Selects candidate or winning PKs and skips an empty set. The refill builds an unlimited PK plan, calls `ScanRetained` on the winning selection and uses raw Query reduction. The node reports only the additional storage cost. Its optional profile counts requested PKs, returned rows and the encoded sizes of the returned field columns. |
| `QueryPercentileAggNode` | `KindRequery` | `*QueryBatch` → `*QueryFrame` | Runs exact percentile aggregation on the selected page. `ScanRetained` clones each planned request, preserves predicates and TTL, replaces aggregates, clears OrderBy and sets `Limit=-1`. The node adds second-round costs and merges validity bits before rounding. Failures propagate without view reselection. |

### 6.4 Search Compute (`frame.KindCompute`)

| Node | Input → Output | Responsibilities |
| --- | --- | --- |
| `SearchReduceNode` | `*SearchBatch` → `*SearchFrame` | Reduces single-path or per-subrequest Hybrid (`IsAdvanced = len(SubReqs) > 0`, including single-subrequest Hybrid) across shards; supports `reduceOffset=0` for downstream OrderBy; preserves per-path `ScoreInfo`, `AllSearchCount`, and field names. |
| `RecallComputeNode` | Selected and ground-truth `*SearchFrame` → `*SearchFrame` | Computes per-query recall on an owned copy of the selected hits. Preserves the selected binding, feature bits and scan cost. |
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
| `PackPlaceholderNode` | `*QueryResponse` → `*PackedPlaceholder` | Verifies the requested PKs, restores the input order and packs vectors or BM25 text with `ValidData`. All-NULL input selects `empty`. Other inputs select `main` and supply the expansion mask for a new page. |
| `ExpandNullVectorsNode` | `*milvuspb.SearchResults` + `*PackedPlaceholder` → `*milvuspb.SearchResults` | Restores original `NumQueries`, `Topks` and any `AggTopks` or `Recalls` after `ResultSizeInsufficient` evaluation. NULL positions receive zero without adding hit rows. Returns `ActionSkip` when `len(ValidData) == 0`. |
| `SearchProjectNode` | `*SearchFrame` → `*SearchFrame` | Internal logical projection: prunes temporary rerank/highlight columns against `translatedOutputFields`, reconstructs `ArrayOfStruct` fields, ensures explicit PK column presence, and sets `OutputFields`, `CollectionName`, and `PrimaryFieldName`. Produces a clean internal `*SearchFrame` reusable by nested queries; skips physical pruning in `SearchAgg` mode. |
| `SearchWireFinalizeNode` | `*SearchFrame` → `*frame.SearchResponse` | Outermost Search wire boundary: encodes Iterator v2 cursor (from unrounded scores, PK, and element index) → `RoundSearchScores` → initial `SessionTs` → `Geometry` WKB→WKT conversion (including GroupBy columns, strictly before legacy singular GroupBy downgrade) → `Timestamptz` formatting/extraction → optional legacy GroupBy wire downgrade → logical returned-byte measurement. |
| `QueryWireFinalizeNode` | `*QueryFrame` → `*frame.QueryResponse` | Outermost Query wire boundary: converts to `*milvuspb.QueryResults`, converts `ElementIndices`, fills empty-page stored columns (`FillRetrieveResultIfEmpty`) before appending `ComputedResults`, converts `Geometry` WKB→WKT, rewrites synthetic `calc_distance` column (`RewriteCalcDistanceColumn`) and appends its name only when present, reconstructs `ArrayOfStruct` fields and preserves zero-FieldID computed output names in `OutputFields`, invokes `OnReduced`, sets initial iterator `SessionTs`, formats `Timestamptz` fields, enforces `MaxOutputSize` when configured (e.g., PostProcess queries), and measures logical returned bytes. Raw secondary reads set `Requery: true` and consume the internal columns from `frame.QueryResponse`. |

---

## 7. Execution paths and host integration

### 7.1 Search policy

With fallback and recall enabled, the physical control flow is as follows.

```text
request → embedding → opt_search
                           ↓
                      check_limit ──→ fallback
                           ↓             │
                         merge ←─────────┘
                           ↓
                      recall_check ──→ recall_gt
                           │    │          ↓
                           │    └─→ recall_compute
                           ↓               │
                     recall_merge ←────────┘
                           ↓
                       [highlight] → end → search_wire
```

The embedding output feeds all selected scans. Each branch ends after
reduction, ranking, field alignment and any ordering. The fallback test uses
the ordinary top-k minus offset or the final hybrid rank limit. A short page
from a reduced top-k scan selects one unoptimized search. `MergeExactlyOne`
chooses the result. The optional recall check evaluates a caller request or
the winner's recall flag. Only eligible single-path searches run ground truth.
Aggregate search uses bucket counts and skips these branches.

`HighlightNode`, `SearchProjectNode` and `SearchWireFinalizeNode` consume the
winning page once. Only the first scan asks workers to collect execution
feature bits. The graph cost includes all executed branches. The result cost
excludes discarded candidates and ground truth.

A serial read can carry a `SearchRecovery` checkpoint across a genuine error.
Once fallback is selected, a new binding keeps optimization disabled. A
refresh or reload during ground truth preserves the winner and its output
descriptors while compiling a fresh reference scan. An inconsistent retained
read discards the selection and restarts the read.

### 7.2 Secondary reads

- `LookupSearchByPK` runs a raw Query graph to fetch vectors or BM25 text
  under the parent binding. `PackPlaceholderNode` restores input order and
  compacts NQ. All-NULL input selects `NewEmptySearchResponseFunc` without
  ANN work. Otherwise `NestedQueryNode(main)` executes the optimized compact
  Search graph, including any fallback and recall. `ExpandNullVectorsNode`
  restores `Topks`, `AggTopks` and `Recalls` before the exclusive merge.
  If ground truth needs a new binding, the checkpoint retains the selected
  page's NULL mask and lookup cost. `RecallComputeNode` aligns hit counts
  by original input position and produces recalls in the selected page's
  compact order. An all-NULL reference lookup supplies empty ground truth
  without an ANN scan. Expansion always uses the selected page's mask.
- `LookupCalcDistanceRef` lowers to `ref_lookup → extract_ref → main_query`.
  The reference scan is limited to two rows. Extraction merges the batch,
  requires exactly one non-NULL vector and validates its type and dimension.
  Only then does `NestedQueryNode(main_query)` compile the main scan with the
  reference bytes. Both scans use the same `ReadBinding`. A literal vector
  runs directly in the main graph.
- Retained field fetches and exact percentile rescans call `ScanRetained`
  with the winning plans. Percentile rounds contribute to the same unrounded
  `QueryReadUsage`. All child reads propagate errors to the owning attempt.

### 7.3 Reporting and related operations

`SearchObserver.OnReport` fires after the executor drains and before the host
releases admission. Policy flags persist across a read restart, including
a failed fallback. Proxy counts each event once across admissions.
The observer sees the compact ANN page for scheduler metrics, or no page on
failure or an all-NULL lookup. The public result has the expanded logical
shape and its own report without a response pointer. `OnTrace` receives the
winning stages in graph order when requested.

Complex Delete consumes raw shards after `RequireCompleteBatchNode` checks
truncation and status, including empty shards. Each accepted shard reports
retrieve count, remote bytes and total bytes. The host deduplicates keys and
owns writes. Upsert validates the read schema and uses channel snapshots for
CAS. `Statistics` delegates loaded partitions to `shardScanner`. The host
combines these counts with metadata for unloaded partitions.

---

## 8. Key Packages

- `internal/views/queryclient/dag/` contains typed refs, the graph builder, executor, stream tracker and tracing.
- `internal/views/queryclient/frame/` defines the data frames, scanner contracts, reports and wire specifications.
- `internal/views/queryclient/nodes/` implements physical operators. Search aggregation uses `internal/util/searchutil/agg/`.
- `internal/views/queryclient/plan/{ir,ir_nodes,schema,explain,path}.go` define logical nodes and graph inspection.
- `internal/views/queryclient/plan/{optimize,opt_cse,opt_pushdown,opt_columns}.go` implement the optimizer passes.
- `internal/views/queryclient/plan/{lower,lower_search,lower_policy,lower_pk,lower_query}.go` build the physical graphs.
- Client contracts and recovery live in `internal/views/queryclient/{client,request,admission,binding,policy,execution,error}.go`.
- The frontends and secondary reads live in `internal/views/queryclient/{search,search_plan,search_compile,search_by_pk,search_requery,query,query_compile,calc_distance,explain}.go`.
- The private scanner lives in `internal/views/queryclient/{scanner,shard_scanner,shard_client,adaptive_shard_client,shard_reduce,statistics}.go`.
- Proxy wiring lives in `internal/distributed/proxy/query_view_client.go` and `internal/proxy/{query_view_client,impl,execute_dql}.go`.
- Host tasks live in `internal/proxy/dql/{task_query,task_search,task_statistic,explain}.go` and `internal/proxy/dml/{task_delete,task_upsert}.go`.
