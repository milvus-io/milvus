# QueryView query client

## Standalone interface

`internal/views/queryclient` owns the complete read, from binding a collection
to returning a formatted response. A host supplies immutable, preprocessed Go
requests. The package and its tests have no dependency on Proxy packages.

```go
type ViewQueryClient interface {
    Search(ctx context.Context, req *SearchRequest) (*frame.SearchResponse, error)
    Query(ctx context.Context, req *QueryRequest) (*frame.QueryResponse, error)
    ExplainSearch(ctx context.Context, req *SearchRequest) (*planparserv2.PlanExplanation, error)
    Statistics(ctx context.Context, req *StatisticsRequest) (int64, error)
    HasAvailableReplicas(ctx context.Context, vchannels []string) (bool, error)
    Close() error
}
```

`NewViewQueryClient(cfg, planClient, queryClient, resolver)` creates a shared
DAG executor and a private `shardScanner` implementing `frame.ScanRuntime`.
All reads share the scanner's shard client and replica router. A traced read
uses a request-local executor, including for its nested graphs. Worker RPCs
continue to carry `LegacySearchRequest` and retrieve payloads in `viewpb`.

### Five-layer architecture

Dependencies point from each package to the layers below it. The client and
`internal/util/searchutil/agg` are independent of all Proxy packages.

| Layer | Package under `internal/views/queryclient` | Responsibility |
| --- | --- | --- |
| 5 | `queryclient` | Public API, admission, read recovery, binding, request compilers, physical request encoding, shard transport and observers. |
| 4 | `plan` | Logical graph, schema inference, optimization and lowering into a typed [execution DAG](query_dag.md). |
| 3 | `nodes` | Reusable scan, reduction, model, control, projection and wire operators. |
| 2 | `frame` | Shared read contracts, scan interfaces, immutable data frames, cost accounting and `ExecutionReport`. |
| 1 | `dag` | Typed graphs, scheduling, branching, child execution, stream cleanup and tracing. |

The request compiler parses each filter once against the bound schema.
`plan.Optimize` eliminates dead nodes and common subexpressions, routes
partitions and pushes down constraints, then plans columns and deferred field
fetches. `plan.Lower` combines the optimized graph with `LowerEnv`, which
supplies runtime dependencies such as the scanner, executor, analyzers and
request encoders. The client submits the resulting graph to the executor.
Neither `plan` nor `nodes` owns gRPC or View error classification.

### Request and response contracts

| Input | Meaning |
| --- | --- |
| `ReadRequest` | Original database and collection names, optional collection ID guard, partition and output names, timezone, `TimeSpec`, `IteratorSpec`, metering, `WireOptions` and an optional `Admission` override. |
| `SearchRequest` | The embedded `SubSearchRequest` describes a single ANN path. Nonempty `SubRequests` select hybrid execution, including a single path. `IDs` select Search-by-PK. Grouping, ordering, SearchAgg, `RerankRequest`, function chains and `HighlightRequest` describe the result pipeline. |
| `QueryRequest` | Filter with template values or IDs, limit, offset, grouping, order, aggregate expressions, `CalcDistanceRequest`, `PostProcessRequest` and a read purpose. `ReadFields` adds metered source fields. `RequireComplete` guards readers that need all matches. |
| `StatisticsRequest` | Collection ID, loaded partition IDs and a normalized scalar barrier. |

The client resolves field names and compiles expressions against the schema of
each attempt. The request can therefore be reused after a metadata refresh.
`frame.SearchResponse` and `frame.QueryResponse` pair the result with the
winning read metadata. `WireOptions.Raw` preserves internal fields for secondary
reads. Each response has a `Report` with the plan name, selected feature bits
and scan cost, fallback status and recall status. `TraceEnabled` adds the
optimized logical and physical explanations and a nested `dag.ExecutionTrace`.

`SearchObserver.OnReport` runs once when an admitted graph finishes, before
the slot is released. Policy flags cover the logical read across view
refreshes. A failed fallback still reports `FallbackTriggered`, with
`FallbackInsufficient` false. If a fresh attempt completes that fallback,
its result determines the final insufficiency flag. A successful report carries the physical
ANN page in `Response`, before NULL expansion. A failed run or an all-NULL PK
lookup has no such page. The report attached to the public result omits this
back-reference.

The observer also receives `Discarded` statistics for optimized pages replaced
by fallback, primary pages discarded when ground truth fails, and completed
ground-truth pages. Each admission starts with empty statistics. The ordinary
Proxy hook receives a report per completed search, with the selected page
determining client cost.
Only the selected page contributes returned bytes. A dedicated usage reporter
receives one report for the successful RPC, including all measured reads.

`ExplainSearch` uses the same single-path frontend and optimizer with a local
TTL clock. It formats the selected scan as a `planparserv2.PlanExplanation`.
It skips admission, TSO, worker RPCs and model execution. It rejects hybrid
paths, nonempty IDs and semantic highlighting.

## Component and integration boundary

`internal/distributed/proxy/query_view_client.go` supplies
`streaming.WAL().QueryViewClient()` as `QueryPlanClient` for owner-routed
planning and resumable replica watches. A composite `ViewQueryServiceClient`
dispatches work to SN and QN. `ShardResolver` resolves collection VChannels.
The client owns its logical subscriptions. `Close` wakes waiters, closes each
subscription once and returns any close errors. The Proxy logs a close failure
and still stops its hook watcher, resolver and QN transport. The host owns the
shared WAL service.

| Dependency | Responsibility |
| --- | --- |
| `MetadataProvider` | Resolves collection identity, schema and matching helper, partition lookup and hash order, VChannels, properties, TTL and default consistency. Invalidates the original names, including aliases. |
| `TSOProvider` | Allocates a cluster timestamp when the chosen read contract requires it. |
| `AutoLoader` | Optionally exposes the host's enablement switch and `EnsureCollectionReady`. |
| `LoadInfoClient` | Supplies the Coordinator's authoritative load configuration for empty directories and terminal scan errors. Proxy injects MixCoord. |
| `frame.AnalyzerClient` | Provides analyzer RPCs for highlighting. The distributed Proxy injects the WAL analyzer client. |
| `QueryHook` and `ReplicaSelection` | The host initializes the optimizer hook and supplies live replica-selection and hedging settings. `MaxRetries` controls the per-shard attempt budget. |
| `ObservabilityHooks` | The optional `Observer` records readiness, availability, loading, admission readiness and retry waits using the request context. Search and Query observers receive read-only events for individual operations. |
| `Admission` | `ReadRequest.Admission` takes precedence over `ViewQueryClientConfig.Admission`. The default `noopAdmission` runs both callbacks synchronously. |

`Admission.AcquireLoop` wraps the whole read loop, including readiness and
backoff. `AcquireAttempt` wraps one binding, compilation, execution and
decode. `AdmissionFunc` implements the attempt callback and runs the loop
directly. Proxy `SearchTask` and `QueryTask` use it to enqueue a fresh task
on `DqQueue` for each attempt. The request goroutine handles readiness and
backoff. The Proxy owns API validation, access logs, metrics and usage
reporting. `ExecuteDQL` retains batch admission, isolation and response limits.
Each item uses the same Search entry point.

## Read binding and recovery

`resolveReadBinding` selects the collection identity, exact `ReadSchema`
(including version zero), explicit partition names and timestamps. For a
partition-key collection, `PartitionRouteAndPushdownPass` gives the parsed
predicates to the binding's `PartitionRouter`. It resolves the union and
each hybrid path's partition IDs using the provider's ordered names before
the binding is published to scans. Retained reads preserve their selection.
`TimeSpec` selects one of four contracts.

| Contract | Snapshot selection |
| --- | --- |
| Ordinary consistency | `ConsistencySpec` selects Strong, Bounded, Session or Eventually, optionally from collection defaults. The WAL samples the writer. The worker guarantee respects the collection update timestamp, the bounded grace period, session timestamps, Eventually's value of one and older SDK sentinels. |
| Scalar barrier | `BarrierMVCC` fixes the WAL lower bound. Customized consistency uses the normalized guarantee. An iterator's first page uses the supplied begin timestamp or TSO and returns `SessionTs`. Later pages use the supplied guarantee as their fixed snapshot. |
| Exact frontiers | `MVCC` carries both growing and transforming timeticks unchanged. Their maximum supplies the TTL clock. |
| Retained execution | `TimeSpec.Retained` carries the original `ExecutionMeta.Binding` and a non-nil `Plans` slice. An empty slice selects zero shards. A nil slice leaves normal planning enabled. |

Without a supplied begin time, ordinary reads can use the local clock. The
client allocates TSO when Strong reads use the collection default or a zero
guarantee and need a clock for collection or entity TTL. A failed Strong or
default-consistency TTL probe can fall back to TSO and a fresh metadata lookup. Collection expiry uses the begin time minus the collection TTL. Entity
expiry uses the physical part of the normalized guarantee in microseconds.

The `readRunner` in `policy.go` configures `dag.Executor.RunWithRetry`. The outer allowance is
ten attempts including the initial one. Failure backoff starts at 200 ms and
doubles up to three seconds within the caller's deadline. A canceled parent
takes precedence through `context.Cause`. A child timeout alone preserves the
attempt's error. Nested lookups and retained reads get one attempt and propagate
failure to the owning read.

- With AutoLoad enabled, `HasAvailableReplicas` waits for initialized discovery
  and returns false on the first empty channel. The client then calls
  `EnsureCollectionReady`. A confirmed `ErrCollectionNotLoaded` forces this call
  even when a watch still advertises a candidate.
- A transient `ErrQueryViewNotReady` can invalidate metadata and rebuild the
  read up to three times. Iterators retain the fixed binding and skip schema
  refresh. `ErrInconsistentRequery` can restart the entire DQL read.

These errors are the only reasons to restart a read. A retained read cannot
reselect a view. DML pins its collection identity and leaves mutation retries
to the host.

### Search policy within a single admission

When result-limit checking is enabled, `SearchFallbackCheckNode` tests the
final per-query hit counts of an optimized top-k scan. A short, reduced page
selects the unoptimized branch. `MergeExactlyOne` publishes the winner.
Search aggregation uses bucket counts and bypasses this check. An eligible
single-path search can request recall explicitly or through the winning
worker response. `RecallComputeNode` compares the winner with an unoptimized
ground-truth scan and attaches recall to a copy of the winning hits.

All selected branches share one immutable embedding on the same binding.
Highlighting, user projection and wire finalization run once on the selected
page. The branch choices consume no extra queue slots or read attempts.

If a view refresh or reload interrupts ground truth, the read runner
restarts the entire Search graph. The new primary and any ground truth
share the refreshed binding and embedding. The new primary determines
worker-requested recall. Once fallback starts, optimization stays disabled
for the rest of the read. An inconsistent retained read also restarts the
whole graph.

Search-by-PK repeats the lookup and packs the new vectors on each attempt.
Only the successful attempt's NULL mask and lookup cost contribute to the
response. An all-NULL lookup returns an empty result without an ANN scan.
Request usage includes completed reads from earlier attempts.

## Planning, dispatch and retries

For each resolved VChannel, the client retains one replica subscription from the
primary StreamingNode. Its callback updates a local route snapshot and wakes
queries without per-VChannel workers. Ordinary routing cycles through explicit
ReplicaIDs. On batch reads, the adaptive policy can select replicas by observed
QN latency and hedge eligible work. Only the winning attempt publishes its
results and plan.

The directory needs a valid snapshot from the current stream attempt. Neither
a subscription ACK nor an invalid callback initializes the list. An initialized
empty directory triggers `GetQueryViewLoadInfo(CollectionID, version=0)`.
A confirmed release reaches the client's recovery policy. An existing load
configuration keeps the request waiting even when readiness is below 100%.
Coordinator errors retain their identity. A racing directory revision
supersedes the probe result and is re-evaluated before returning an error.

Concurrent empty-directory requests share one probe per Collection. Successful
checks are reused for one second while requests remain active, then checked
again even without a Watch notification: a collection can be released before SN
ever receives its first View. Negative results are not cached for future probes.
Each probe uses its initiating query's context without an additional timeout;
the one-second interval controls successful-result reuse and rechecks only.
If that query is canceled, other live waiters retry independently of the RPC
error's representation. While a probe is in flight, its initiating query
rechecks Watch updates after the RPC returns or its context is canceled.
The helper owns no background goroutines and releases its entry after the last
active waiter exits; normal queries with available replicas do not acquire it.
AutoLoad's pre-execution EnsureCollectionReady avoids the ordinary initial
unloaded case, but cannot prevent a subsequent concurrent release.
Subscriptions live until `ViewQueryClient.Close`.

Phase 1 resolves the current writer through StreamingNode session discovery.
Strong, Bounded, Session and Eventually sample completed writes on that writer.
Strong also validates the advertised writer term. Customized queries with an
effective timestamp B use the same fixed `barrier_mvcc=B` input as iterator
snapshots. The writer selects the highest Up View matching the request schema
and returns its exact version. RO replicas prepare QueryView resources for
promotion.

Phase 2 sends `SearchOnView` or `QueryOnView` concurrently to every worker in the
plan. The client retains the responding WAL replica with the shard plan. All SN
work in this attempt and retained-plan requery returns to that node and WAL
instance. Requests retain the plan's View version and `QueryPlanMVCC`. The legacy
request timestamp is GrowingTimetick on SN and TransformingTimetick on QN.
The client clones each worker request. For an unmetered retrieve, the scanner
can discard a successful empty response only when it carries no rows, counts,
computed fields, feature bits, scan bytes or truncation signal. In particular,
`HasMoreResult` survives even on an empty page. Metered reads also retain
zero-row usage. An empty worker set or empty result still contributes a winning
shard plan and a channel snapshot for CAS.

With `queryView.handoffPolicy.type=mirroringLinear`, the SN starts the
mirror phase at the local Ready-to-Up transition. For `mirrorDuration`
(default 30s) it plans on the source View. SN selects target plans by
weighted round robin per shard and target View. With a positive `mirrorRatio`,
the first eligible plan always selects the target too. For subsequent
zero-based ordinals `n`, SN selects the target when `floor(n * mirrorRatio)`
increases. The default 0.01 selects plans 1, 101, 201 and so on.
The shard lock orders these decisions before plan construction.
Neither `primary_only` nor handoff bypass advances the rotation.
The Phase 1 response is
`GetQueryPlanResponse { PlannedQuery primary; MirrorExecution mirror; }`.
StreamingNode and Proxy must use the same protocol version during deployment.
SN resolves MVCC and optimizes the request once. Both plans use that snapshot
and independent request messages. [Payload restoration](query_plan.md#payload-ownership-and-wire-compatibility)
lets the mirror borrow immutable bytes from the restored primary. Each View
supplies its own worker topology, execution summary, client hints and payload
reuse flags.
A target-local planning failure leaves the source usable. Cancellation of
the shared planning context aborts both plans.

Batch Search and Query race both plans with separate response buffers and
two-stage Search state. Worker callbacks use the branch plan, channel count
and read-usage flag. Completion carries the branch's responses and retained
plan without callbacks or planning parameters. Only the foreground caller
commits the first successful branch to the shared reducer and retains its
plan for requery. A background target can therefore finish without holding
the shard request, the reducer or results from other shards.
A target win cancels the source. A source win clears the target's buffered
responses and discards later results. The target can finish in the
background for the `mirror.warmup_timeout_ms` supplied by
SN from `mirroringLinear.timeout` (default 5s, measured from the win). A non-positive timeout cancels the target at once.
Caller cancellation during the race cancels both. A failed branch waits for
its sibling, and existing shard retry rules apply when both fail. Retry
planning sets `bypass_handoff`. Proxy executes only primary for unknown mirror modes or known missing target workers.

On dual failure the source error takes precedence, except when the source
is overloaded and the target has a retryable non-overload error. Both
branches contribute missing QN sessions to the exclusion set. A missing
session blocks the advertised maximum until a directory or session change
only if that View uses the missing worker. A transient failure on a disjoint
target can retry on the normal timer even if the source lost a worker.

Adaptive execution shares one speculative slot between a mirror and a
cross-replica hedge. The first to claim it runs. A hedge can claim the slot
while the initial planner is pending, in which case each replica runs its
primary plan. Sending a hedge spends the one sequential overload failover.
If both Views of one replica refuse admission, the client can still try one
unvisited replica with handoff bypassed after both branches finish.
Streaming Search and Query set `primary_only` on every planning attempt.
SN keeps the handoff primary route and skips the mirror lease and plan.
Statistics continues to bypass handoff.

After mirroring, SN randomly selects one View per plan. The probability
of choosing the target rises linearly from `mirroringLinear.linearInitialRatio`
to 1 over `mirroringLinear.linearDuration`. A zero mirror ratio or
non-positive mirror duration starts the linear phase immediately.
A non-positive linear duration ends the transition at the end of mirroring.
A compatible replacement target inherits the original start time while the
source remains eligible. Its rotation starts fresh if mirror time remains.
Switching to immediate ends the window. Switching
to linear drops mirroring and evaluates the linear duration from the original
start. An existing linear window continues through a switch to mirroringLinear.

A retryable View error restarts the shard from Phase 1. The client first cancels
and joins all workers in that attempt, then clears the shard's partial results.
A response completing after cancellation therefore cannot leak into the next
attempt. Other shards retain their results. The caller context bounds foreground
attempts; non-retryable errors are returned to the caller.

`handler.QueryViewClient` owns SN assignment lookup and RPC readiness handling.
Phase 1 can wait for WAL readiness. A failure at the MVCC source during Phase 2 returns
to query orchestration. SN services retain WAL readiness handling. The injected QN transport is required to use
an explicit fail-fast picker mode and disable hidden same-node gRPC retries;
ordinary WAL RPCs keep their existing picker behavior.
`UpRecovering` waits inside the SN handler for local state notifications, under
the same caller deadline, rather than repeatedly generating plans.

QN transport Unavailable and retryable View errors trigger shard replanning.
Every current candidate is tried before repeating a temporarily failed one.
The existing attempt budget defaults to three, extended to cover all untried
current candidates. Exhaustion hands the normalized failure to the client's
whole-read recovery policy. Waiting for an empty or uninitialized directory does
not consume attempts. After all temporary candidates fail, wait 100 ms or a
route change before retrying. Request cancellation bounds all waits.

A QN missing from the session resolver is not dispatched again on that timer.
A QN ownership mismatch (including an address reused by a replacement NodeID)
uses the same client-local session-unavailable signal. Record the node and the
attempted replica/advertised version. When the failed plan selected the advertised
maximum, try other replicas or wait for a new maximum Up version or QN
session-directory revision. When the actual plan differs from that maximum,
keep the candidate eligible for bounded planning retries: an old handoff source
or exact-schema View cannot certify failure of the newer advertised View, and
ending a handoff need not change the directory. These retries retain the existing
100 ms backoff and attempt budget. On shard retries and stream reopens carrying prior errors,
`GetQueryPlanRequest.bypass_handoff` selects the newest eligible View, preserving
exact schema, greatest already-Up LoadInfoVersion and MVCC constraints.
Statistics and sealed-only requests also bypass linear handoff, including hybrid searches with
a non-skipped sealed-only subrequest. During recovery a serving View may still
be selected while a newer one recovers if it meets the generation’s handoff
lower bound. The handoff window remains active for other queries. Proxy and SN use the same GetQueryPlan protocol version.

The client rejects a new plan containing a known missing QN before accepting
inline SN results or dispatching workers. A shared QN session observer broadcasts
resolver revisions without copying topology or creating per-query watches.
Capture its change channel before RPC dispatch; resolver changes racing with
failure cannot be lost. On a revision, clear request-local exclusions and
reconsider candidates: apparent absence may have been discovery lag, rather
than permanent removal. Missing/temporarily disconnected nodes always fail
promptly at the QN picker; no dead RPC is kept waiting for readiness.

Retries clear partial results only after canceled workers have joined. Statistics
also clears its inline SN count. Explicit paired MVCC and BarrierMVCC remain
unchanged across replicas; ordinary consistency may resample on the same primary
WAL. Other successful shards are retained.

For [segment pruning](segment_pruning.md), each worker receives its own selection
and hybrid subqueries retain separate selections. Requery uses the original
selection union. Successful empty shards still contribute an empty result and
MVCC; fieldless aggregation results use the schema-aware identity (for example,
count=0). Only the successful attempt's ExecutionSummary contributes feature usage.

## Public error boundary

The scanner normalizes terminal RPC errors through `frame.ToMilvusError`,
including stream receive failures and retained reads. The statistics path
uses the same conversion. Shard retries inspect ViewError, StreamingError and
transport status before conversion. Local validation and compilation return
business errors directly.

Structured `commonpb.Status` in RPC details takes precedence over generic protocol
codes, preserving the original business code (including segcore 2042), input/system
classification and retryability. Existing business errors are preserved. LocalWAL
protocol errors and remote protocol errors use the same mapping:

- ViewNotFound/ViewInvalidated become retriable `merr.ErrQueryViewNotReady`.
  The client applies the whole-read policy described above.
- Shutdown, ownership changes and unavailable transports become retriable
  `merr.ErrServiceUnavailable`. These do not establish that a collection is unloaded.
- Cancellation/deadline keep the existing business codes and are marked with
  `merr.Mark` so `cockroachdb/errors.Is` and `merr.IsCanceledOrTimeout` recognize them.
- Rate limiting and unimplemented RPCs use their corresponding business errors;
  unclassified protocol failures become system internal errors. Internal RPC
  InvalidArgument is not assumed to be invalid user input.

`classifyLoadError` binds `QueryViewLoadError` to the collection and partitions
of the scan. Only terminal `ErrQueryViewNotReady` or `ErrServiceUnavailable`
trigger this Coordinator check. A confirmed missing or unloaded collection
returns the Coordinator error. A requested partition absent from the load
configuration returns `ErrPartitionNotLoaded`. A loaded collection or an
inconclusive probe preserves the original scan failure.

### Mutation reads

Complex Delete, partial Upsert and AutoID Upsert call `ViewQueryClient.Query`
directly. A primary-key delete or a plain upsert can proceed without loading
the collection. Only the read participates in client recovery.

- `DeleteRead` requires an unlimited, zero-offset batch and `RequireComplete`.
  A new attempt obtains a fresh barrier and recompiles the predicate against
  the original collection identity. `RequireCompleteBatchNode` rejects a
  truncated shard before any write, even if that shard returned zero rows.
- `UpsertRead` validates each read schema against the write requirements.
  `dmlSlotAdmission` delegates to `taskmodel.RunDMLReadRetry`
  to release the DML slot during readiness waits and retry backoff, reacquire
  it for each read and resume the mutation with a slot. Partial updates use
  `ChannelSnapshots` from every winning shard for CAS, including empty shards.

The DML host retains allocated IDs and write state. Rebinding to a replacement
collection fails before writing. A CAS retry remains a host decision.

### RPC attribution

The shared client error interceptors attach an independent `RPCRequestContext`
protobuf in gRPC status details. It describes the request and leaves
`ViewError` and `StreamingError` unchanged. It records the generated full
RPC method name and a `target` oneof containing `QueryNodeRequestContext` or
`StreamingNodeRequestContext`. Each target contains only the NodeID. PChannel and Term
are not universal Streaming RPC context and are omitted. Existing routing
metadata and request-body channel fields remain unchanged.

Routing callers create `WithPickServerID` state immediately before each RPC or
stream attempt. The shared interceptor reuses it when present, including an
existing unspecified route; only callers without state get a new instance. The
same state contains the immutable requested NodeID and an atomic actual NodeID;
no separate recorder, resolver address or connection metadata is retained. Zero means unspecified: the picker
selects a ready server and fills the actual ID, which `GetPickServerID` exposes
when no explicit route was supplied. At the start of each pick the actual ID is
cleared, so an automatic retry can select a different server and failed attempts
cannot retain stale attribution. An explicit route stays fixed across retries.
Diagnostics use only the actual ID, never a request that has not selected a
connection. Concurrent RPCs may share a parent context, but each explicit route
is created at dispatch rather than shared between those calls. No additional
worker or global address lookup is needed.

The shared `streamingutil/service/interceptor` package provides paired
`NewServiceUnaryClientInterceptor` / `NewServiceUnaryServerInterceptor` and
`NewServiceStreamClientInterceptor` / `NewServiceStreamServerInterceptor`.
SN and QN both register the server pair outside cluster/node validation and use
the client pair on their outbound service connections. Each pair dispatches by
the proto-package method prefix: Streaming services use StreamingError, View
services use ViewError, and unrelated services retain their existing errors.

View handlers return domain errors; only the server interceptor encodes them.
WAL ownership/term/fencing failures become ViewError.NotPrimary, shutdown becomes
ViewError.OnShutdown, and other WAL protocol failures become ViewError.Unknown.
Rate limits and business errors retain their merr status details alongside the
ViewError. Native transport statuses and cancellation retain their gRPC behavior.
Query-plan logic still maps released load configurations to ViewInvalidated before
wire conversion, since that is a domain-level replan decision.

The View client always uses ConvertViewError, including SyncQueryView. It does
not inspect Any types or call Status.Proto to classify errors. The SN assignment
retry path recognizes ViewError.NotPrimary and reports stale ownership, preserving
assignment refresh after WAL migration without leaking StreamingError onto a
View service.
The interceptors preserve protocol details and error chains for
readiness, session discovery and retries. It also handles stream creation,
Header, SendMsg, RecvMsg and CloseSend failures; EOF remains unchanged. Context
protos are created only for errors with a known selected node. Local failures
before gRPC invocation carry no remote attribution.

`ToMilvusError` restores the business error first, then formats the context with
`merr.Wrapf`, for example `fail to search on QueryNode 123: <business cause>`.
Both SN and QN use the actual selected NodeID. This applies to ordinary queries,
retained requery, filter-only search and statistics below orchestration. Local
planning/reduction errors are not attributed to a remote worker.
Proxy forwards these business errors. A second normalization cannot duplicate
the remote context prefix.

## Reduction and retained requery

`shardScanner` collects responses by shard. Search reduction preserves
plain and hybrid sub-results, scan costs and recall flags. Retrieve reduction
uses `segments.RunDelegatorQueryPipeline` with the immutable read schema when
multiple worker results or aggregation require a merge.

`RetainedRequeryNode` skips empty PKs. For a refill the client builds an
unlimited PK plan with the Query projection and calls `ScanRuntime.ScanRetained`
with the winning binding and plans. The scanner executes `QueryOnView` on
the original workers with the selected View, WAL replica, segment selections,
schema and MVCC. It skips metadata lookup, channel resolution and Phase 1.
A nil plan slice is invalid here. A non-nil empty slice performs zero RPCs.
The client reuses PK merge, field completion and raw wire finalization without
a child DAG. A failed refill aborts the parent attempt. A retry must include
the primary search to keep the snapshots consistent.

The `LookupSearchByPK` node executes a raw query on the original binding.
It retrieves source vectors or BM25 text before the ANN predicate is routed.
`PackPlaceholderNode` restores input order and compacts nullable inputs.
All-NULL input produces a zero-hit page without scanning ANN. Otherwise the
child Search graph uses compact NQ, and `ExpandNullVectorsNode` restores
`Topks`, `AggTopks` and `Recalls` to the original positions.

Expression-based `calc_distance` uses `LookupCalcDistanceRef`. The query
DAG runs `ref_lookup`, checks the single reference row in `extract_ref` and
builds the `main_query` child with the extracted vector. Both scans share
the same binding and partition selection. A literal vector is validated
during compilation and the query runs as a flat graph. Percentile rescans
use `ScanRetained` with candidate targets and the original planned retrieve
payload. All secondary reads stay inside the original admission.

`RunResult.Cost` sums the work of the whole graph. `SearchResponse.ScanCost`
contains the winning ANN branch, its retained field fetch and any PK lookup.
An executed fallback replaces the optimized cost. Ground truth leaves the
winning cost unchanged. Request-scoped `SearchUsage` includes all ANN scans
and secondary reads. `QueryReadUsage` merges data bytes and validity bits
across percentile rounds before the host splits queried and returned bytes.

Requery may select additional output/render/rerank fields without declaring them
in Phase 1 or adding them to the initial search projection. The new request is
executed against the retained View and MVCC; field errors abort that operation
without replanning. See [plan and MVCC contracts](query_plan.md) and
[node-side execution](query_execution.md).

## Key packages and tests

- [Query execution DAG](query_dag.md) describes the kernel, frames and execution nodes.
- `internal/views/queryclient/{client,request,admission,binding,policy,execution,error}.go` define the contracts and read policy.
- `internal/views/queryclient/{search,search_plan,search_by_pk,search_requery,explain,query,calc_distance}.go` compile and run the read graphs.
- `internal/views/queryclient/plan/` defines the logical nodes, optimizer passes and physical lowering.
- `internal/views/queryclient/{scanner,shard_scanner,shard_client,adaptive_shard_client,shard_reduce,statistics}.go` implement fan-out, reduction and runtime counts.
- `internal/views/queryclient/{shard_scanner,shard_client,shard_reduce,adaptive_shard_client}_test.go` cover retained plans, empty shards, exact frontiers, hedging and retry cleanup.
- `internal/streamingnode/client/handler/node_mismatch_test.go` and `internal/querynodev2/qnview/shard_retry_test.go` exercise recovery through the public client.

## Runtime row statistics

Proxy `GetStatistics` uses `ViewQueryClient.Statistics` for loaded
partitions. Unloaded partitions retain the DataCoord metadata-count path;
`GetCollectionStatistics` and `GetPartitionStatistics` are unchanged.

For each shard the client sends a `statistics_request` through `GetQueryPlan`.
The client receives `StatisticsRequest{CollectionID, PartitionIDs, BarrierMVCC}`.
It maps the partition IDs to `viewpb.StatisticsRequest` and sends the barrier
through the outer `barrier_mvcc` field, preserving it across retries. A zero
barrier selects ordinary Strong sampling.
SN selects the latest serving Up View (physical statistics do not select a
logical read schema), waits for the requested consumption lower bound, resolves
the View's partition scope, and counts its retained growing resources in the
same call. `GetQueryPlanResponse.primary.growing_inline_response.statistics_response`
contains the growing row count, including an explicit response for zero rows.
The separate `plan` contains the selected View/version, MVCC frontiers, resolved
partitions and QN workers only. There is no follow-up SN execution RPC and no
expression/index optimizer work for statistics. The inline-response oneof can
later carry other SN result types without adding result fields to QueryPlan.

The client then calls `StatisticsOnView` on those QNs and sums their row counts
with the SN result. The QN provider contract requires waiting for Transform
application on the exact acquired physical registrations and counting the
View's pinned ReadStates. SN uses the same DataVersion-based growing exclusion
as queries; QN uses the selected View's sealed membership. One replica per shard contributes, including during handoff.

These are runtime `RowNum` statistics with applied deletes, not a historical
MVCC snapshot, a TTL-filtered `count(*)`, or a globally atomic row count. The
barrier ensures that changes through B are applied; its execution wait targets
may be lower where the complete prefix proves no intervening changes. Later
applied writes/deletes can still be reflected by RowNum. This reuses the existing scoped barrier path,
including Transform advancement, without a statistics-specific freshness policy. No new periodic row-count reporting or Coordinator aggregation
is introduced. Growing reuses its existing native `GetRealCount`; sealed reads
use the existing physical deletion-cardinality counter.

A retryable QN View failure cancels and joins that shard's workers, discards
both the SN sample and all partial QN counts, and restarts at SN. Other shards
retain successful results. Empty and growing-only shards still retain the SN
result even when there are no QN workers. Errors use existing View RPC status
handling; the new response carries only a successful row count.

## StreamingNode replica discovery

[Replica Discovery](replica_discovery.md) defines the resumable, PChannel-multiplexed
VChannel subscriptions exposed by StreamingNodeHandlerService. It supplies each candidate ReplicaID
and its maximum locally Up QueryViewVersion, including updates when only the
version changes. These versions are routing hints, not pinned query versions;
`ViewQueryClient` uses this directory for explicit selection and failover as
described above. Discovery itself does not choose or pin a query View.

## Filter-first ANN search

`shardScanner` owns the optional `autoIndex.twoStageSearch` execution. For a
non-hybrid PURE_ANN_SEARCH_WITH_FILTER request meeting the configured TopK and
sealed-segment thresholds, SN includes compact `SearchOptimizationInfo` in
`GetQueryPlanResponse.primary.client_optimize_info` after
partition/segment pruning: selected sealed count, vector dimension and index
type. Other requests carry no such metadata. The admission threshold uses the
selected segment count; actual filtered cardinalities drive the tuning hook.
This count intersects each worker's selection with the request's partition scope.
Worker exclusions are encoded against full node membership, so IDs from other
partitions must not be subtracted from the requested partitions' count. `All`
uses partition lengths directly; partial selections count matching IDs without
copying the View.
The same `QueryPlanClientOptimizeInfo` groups the payload reuse markers consumed
by client restoration. Neither belongs to the reusable worker plan. No
per-segment row-count array or Schema is copied into the response.

Within one shard attempt, the client first sends SearchOnView with FilterOnly
and expression caching to QNs only. It retains the same View version, Schema,
MVCC and per-worker segment selection for the subsequent ANN round. The existing
native search executor extracts the pre-filter subtree, evaluates it and returns
per-segment valid counts. It can reuse a cached predicate bitmap in the ANN round;
cache retention is an optimization, never a correctness precondition.

The client checks count/SegmentID correspondence, duplicate IDs, nonnegative
counts and completeness against the planned sealed count. Missing statistics
fall back to ordinary ANN. Invalid statistics fail the attempt. Complete counts
feed CalculateEffectiveSegmentNum and OptimizeSearchParams with second-stage
semantics. The hosting process supplies an initialized QueryHook through
`ViewQueryClientConfig.QueryHook`. Proxy initializes the hook and owns its
configuration watchers. QN propagates execution options to its native search
adapter. Without a hook the client keeps the ordinary parameter handling.

Only then does ANN fan out to every planned QN and SN. Filter results never enter
the search reducer. Their execution feature bits are preserved, while the
two_stage_search bit is attached only to ANN results after complete statistics
and tuning. A retriable failure in either round cancels and joins that round,
resets partial ANN results and starts a fresh shard attempt; no statistics cross
attempts. Retained requery still uses the successful attempt's View and MVCC.
