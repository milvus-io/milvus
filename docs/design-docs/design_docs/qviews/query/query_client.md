# QueryView query client

## Component and integration boundary

`internal/views/queryclient` provides injectable two-phase execution. Its
`QueryPlanClient`, `ViewQueryServiceClient` and `ShardResolver` dependencies do
not depend on the QueryCoord balancer or load manager. `NewLegacyViewQueryClient`
accepts already planned internal requests and returns per-shard reduced results
and retained `ShardPlan`s. The surrounding Proxy pipeline owns API rendering. A generic ViewQueryClient
and its Legacy facade share one shard client and replica router; the owning client
closes that router once. Independently constructed Legacy clients own independent
routers.

Proxy Search, Query, Delete, Upsert and Iterator use the legacy QueryView
client. Coordinator publication and the SN/QN resources are wired in this
branch. The generic staged client API is not the production entry.

The injected QN transport must opt into `contextutil.WithFailFastPick`, disable
hidden same-node gRPC retries, and wrap a missing session with
`viewerror.NodeSessionUnavailable`. Capture its `Changed` channel before dispatch
so a racing resolver update cannot be lost. The QN session observer/transport
implementation and Proxy ownership wiring remain in the parent integration;
this branch supplies their contracts and verifies retry behavior through injection.
Inject `streaming.WAL().QueryViewClient()` as QueryPlanClient: it combines
owner-routed query RPCs with the streaming-owned resuming replica client.
`HandlerClient.QueryViewClient()` provides only query RPCs and no longer satisfies
the discovery contract by itself. The parent Proxy must adapt this injection
when absorbing the extraction. Query clients close their logical subscriptions
before the shared WALAccesser shuts down; they do not close that shared owner.
Both client constructors also require `ViewQueryClientConfig.LoadInfoClient`
to be supplied by the Coordinator client. This is a separate dependency from
the streaming transport; parent Proxy wiring must inject its MixCoord client.

## One-time prewarming

`queryclient.Prewarm(ctx, client, collectionID, loadVersion)` uses the same replica subscriptions
and query transports, with its own one-attempt orchestration. The version is captured by the original load admission, not by the delayed background request. Missing identity or an active load-info version that no longer matches discards the request before dispatch. It captures every configured replica from
matching load-info metadata, waits independently for each shard to advertise Up, and
asks `GetPrewarmPlan` for that exact version. The request retains that topology
and SN owner through execution; it does not use query retry/replan loops.
A request-owned load-info probe cancels on release, config replacement or probe
failure. Caller timeout, client closure and Proxy shutdown also cancel the
request. No hint is persisted or passed through View synchronization. See the
[warmup design](../../20260907-load-collection-warmup-hint.md) for lifetime and
all-replica semantics.

## Planning, dispatch and retries

For each resolved VChannel, the client retains one replica subscription from the
primary StreamingNode. Its callback updates a local route snapshot and wakes
queries without per-VChannel workers. The client round-robins explicit ReplicaIDs;
there is no UnknownReplicaID fallback. Invalid/uninitialized directories wait
for a valid snapshot from the current stream attempt; a subscription creation
ACK or an invalid callback does not initialize the list. An initialized empty
directory triggers `GetQueryViewLoadInfo(CollectionID, version=0)` to check the
current Coordinator load configuration. Confirmed CollectionNotLoaded is
returned to the caller, including Proxy's AutoLoad retry when enabled. Existing
configuration means continue waiting, even before readiness reaches 100%.
Coordinator errors retain their original identity; transport failure does not
imply an unloaded collection. A racing directory revision supersedes the probe
result and is re-evaluated before returning an error.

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
`Client.Close`
unsubscribes and wakes waiters before the underlying handler clients shut down.
TODO: reclaim idle route subscriptions together with Proxy metadata GC.

Phase 1 resolves the current writer through StreamingNode session discovery.
Strong, Bounded, Session and Eventually sample completed writes on that writer.
Strong also validates the advertised writer term. Customized queries with an
effective timestamp B use the same fixed `barrier_mvcc=B` input as iterator
snapshots. The writer selects the highest Up View matching the request schema
and returns its exact version. RO replicas prepare QueryView resources for
promotion. Serving queries from RO is a TODO.

Phase 2 sends `SearchOnView` or `QueryOnView` concurrently to every worker in the
plan. The client retains the responding WAL replica with the shard plan. All SN
work in this attempt and retained-plan requery returns to that node and WAL
instance. Requests retain the plan's View version and `QueryPlanMVCC`. The legacy
request timestamp is GrowingTimetick on SN and TransformingTimetick on QN.
The request is cloned for each worker. Empty successful retrieve responses do
not enter reduction, but the successful shard plan is retained even for an empty
worker set or an empty result. CAS consumers use the retained Strong snapshot too.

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
current candidates; exhausting it converts the final failure to a business error
for Proxy's outer recovery (including AutoLoad). Waiting for an empty/uninitialized directory does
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
100 ms backoff and attempt budget. On shard retries and from the first attempt
of a whole-Proxy retry,
`GetQueryPlanRequest.bypass_handoff` selects the newest eligible View, preserving
exact schema, greatest already-Up LoadInfoVersion and MVCC constraints.
Statistics and sealed-only requests also bypass linear handoff, including hybrid searches with
a non-skipped sealed-only subrequest. During recovery a serving View may still
be selected while a newer one recovers if it meets the generation’s handoff
lower bound. The handoff window remains active for other queries. Proxy and SN use the same GetQueryPlan protocol version.
A newly planned
View still containing a known missing QN is rejected before accepting inline SN
results or dispatching workers. The parent QN client uses a single shared session observer to broadcast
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

Collection-level `ViewQueryClient.Search/Query` and `Legacy.Search/Query/Statistics`
normalize every error return through `toMilvusError`, including resolver failures,
retained requery and reduce/render failures. Internal shard retries continue to use
ViewError, StreamingError and transport status; those protocol wrappers must not
escape the collection-level API.

Structured `commonpb.Status` in RPC details takes precedence over generic protocol
codes, preserving the original business code (including segcore 2042), input/system
classification and retryability. Existing business errors are preserved. LocalWAL
protocol errors and remote protocol errors use the same mapping:

- ViewNotFound/ViewInvalidated become retriable `merr.ErrQueryViewNotReady`.
  Proxy uses that sentinel for whole-request replanning, retaining its existing
  retry budget, AutoLoad and Iterator restrictions.
- Shutdown, ownership changes and unavailable transports become retriable
  `merr.ErrServiceUnavailable`. These do not establish that a collection is unloaded.
- Cancellation/deadline keep the existing business codes and are marked with
  `merr.Mark` so `cockroachdb/errors.Is` and `merr.IsCanceledOrTimeout` recognize them.
- Rate limiting and unimplemented RPCs use their corresponding business errors;
  unclassified protocol failures become system internal errors. Internal RPC
  InvalidArgument is not assumed to be invalid user input.

Expression deletes, partial upserts and full AutoID upserts use
`QueryRunner.RetryRead` for their read stage. A primary-key delete or a plain
upsert can proceed without loading the collection.

The read finishes before the first write. On retry, Delete fetches the schema
for the original collection ID, rebuilds its plan and reads at a new BarrierMVCC.
If the name resolves to a replacement collection, the request fails before writing.
Upsert keeps its write schema and rebuilds the query task, read schema and
channel snapshots. Partial upsert uses the successful read's snapshots for CAS.

With AutoLoad enabled, the read waits until the collection is ready at its current
load configuration. That includes a loaded collection during a load-requirement
change, while its old Up view still serves. Delete waits on the request goroutine.
Upsert releases its DML execution slot during readiness checks and retry backoff,
then reacquires a slot for each read and before continuing the mutation. The same
task retains its collection identity, allocated IDs and CAS state, including when
a view is invalidated after admission or a CAS retry needs another read. Pending
readiness waits therefore do not consume the slots needed by unrelated DML.

The shared client error interceptors attach an independent `RPCRequestContext`
protobuf in gRPC status details. It describes the request, not an error category;
`ViewError` and `StreamingError` remain unchanged. It records the generated full
RPC method name and a `target` oneof: `QueryNodeRequestContext` or
`StreamingNodeRequestContext`, each containing only NodeID. PChannel and Term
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

`toMilvusError` restores the business error first, then formats the context with
`merr.Wrapf`, for example `fail to search on QueryNode 123: <business cause>`.
Both SN and QN use the actual selected NodeID. This applies to ordinary queries,
retained requery, filter-only search and statistics below orchestration. Local
planning/reduction errors are not attributed to a remote worker.
Proxy's QueryView Search/Query entry points propagate the result directly without
adding `failed to search/query`. The legacy delegator path retains its own error
handling. Context details are not retained in the normalized public error, so a
second normalization cannot duplicate the prefix.

Proxy's load-state error translation consumes the business sentinels and still
checks the Coordinator's authoritative configuration before reporting
CollectionNotLoaded/PartitionNotLoaded. Handoff alone never establishes release.

## Reduction and retained requery

Legacy collectors partition responses by shard. Search reduction preserves
plain/hybrid sub-results, scan costs and recall flags. Retrieve reduction reuses
`segments.RunDelegatorQueryPipeline` with the request's immutable read schema.
These are additional callers of existing helpers; the old delegator is unchanged.

A non-nil `LegacyQueryRequest.Plans` (including an empty slice) selects retained
requery. It does not resolve a new shard, schema, View or MVCC. It sends the new
PK retrieve expression through `QueryOnView` to the original workers and retains
the original schema identity. A retained-plan failure aborts the parent operation;
replanning only the refill would mix snapshots with the original reduced search.
There is no separate requery RPC.

Requery may select additional output/render/rerank fields without declaring them
in Phase 1 or adding them to the initial search projection. The new request is
executed against the retained View and MVCC; field errors abort that operation
without replanning. See [plan and MVCC contracts](query_plan.md) and
[node-side execution](query_execution.md).

## Key packages and tests

- `internal/views/queryclient/{shard_client,legacy_client,legacy_reduce,requery}.go`
- `internal/streamingnode/client/handler/query_view_client.go`
- `internal/views/qviews/query_payload.go`
- `legacy_reduce_test.go`: reduction, fixed MVCC/barrier retries, late-response
  cleanup and empty-shard proof retention.
- `client_legacy_test.go`: retained requery without replanning.
- Handler `query_view_ready_test.go`: migration, readiness and cancellation.

## Runtime row statistics

The experimental Proxy `GetStatistics` uses `Legacy().Statistics` for loaded
partitions. Unloaded partitions retain the DataCoord metadata-count path;
`GetCollectionStatistics` and `GetPartitionStatistics` are unchanged.

For each shard the client sends a `statistics_request` through `GetQueryPlan`.
The caller supplies its normalized timestamp as the separate `barrierMVCC`
argument to `Legacy().Statistics`; the client reuses the outer `barrier_mvcc`
field and preserves it across retries. A zero argument uses the shared ordinary
Strong sampling path. `StatisticsRequest` contains only the partition scope.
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
QueryViewClient uses this directory for explicit selection and failover as
described above. Discovery itself does not choose or pin a query View.

## Filter-first ANN search

QueryViewClient tunes each executable ANN request after restoring Phase 1
payloads. The primary and mirror each use the hints from their own
`PlannedQuery.client_optimize_info` and keep separate filter results.
For HybridSearch it expands the plan into independent regular
requests and skips disabled positions. Each request uses its own field, TopK,
partition scope and worker selections. The [plan metadata](query_plan.md)
provides vector dimension, index type, selected sealed count and, when complete,
the physical row counts of the selected sealed segments.

With complete row counts the client calls `CalculateEffectiveSegmentNum` using
the hosting process's QueryHook and the request TopK. Otherwise it uses the
raw selected count. Missing optimization metadata defaults to zero counts,
zero dimension and an empty index type. Only filtered pure ANN
with selected sealed segments can enter `autoIndex.twoStageSearch`. The client
checks the configured TopK and effective segment thresholds independently
for each subrequest.

Single-stage ANN and incomplete FilterOnly rounds call
`OptimizeSearchParams(..., false, ...)` with the original effective count.
This applies hook tuning, Knowhere search defaults, strict group settings and
TopK reduction / recall evaluation flags even when two-stage search is disabled.
Missing serialized plans and skipped subrequests bypass tuning.

Within one shard attempt, eligible subrequests run their filter rounds
concurrently. Each sends a regular SearchOnView with FilterOnly and
expression caching to QNs with a nonempty selection. It retains the same
View version, Schema,
MVCC and per-worker segment selection for the subsequent ANN round. The existing
native search executor extracts the pre-filter subtree, evaluates it and returns
per-segment valid counts. It can reuse a cached predicate bitmap in the ANN round;
cache retention is an optimization, never a correctness precondition.

The client checks count/SegmentID correspondence, duplicate IDs, nonnegative
counts and completeness against the planned sealed count. Missing statistics
fall back to ordinary ANN. Invalid statistics fail the attempt. Complete counts
feed CalculateEffectiveSegmentNum and OptimizeSearchParams with second-stage
semantics (`OptimizeSearchParams(..., true, ...)`). Proxy initializes the
QueryHook, owns its configuration watchers and supplies it through
`ViewQueryClientConfig.QueryHook`. QN passes execution options to its native
search adapter. Knowhere defaults and strict group settings apply even
without a hook.

Batch and adaptive dispatch write the optimized plans back in subrequest order
and OR the active TopK reduction and recall flags on the parent. If any round
completed, positional `SubExecutionOptions` enable expression caching only for
those subrequests. Each worker's result includes its own filter read usage,
scan bytes, service time and feature bits, including successful filter work
before a single-stage fallback. Streaming dispatch keeps individual plans and
flags, passes each child's options as `ExecutionOptions` and merges filter
metadata once on that worker and child's first chunk.

ANN fans out to every planned QN and SN after tuning. Filter results never enter
the search reducer. The client adds the `two_stage_search` bit only after
complete statistics and tuning. A retriable failure in either round cancels
and joins that round, resets partial ANN results and starts a fresh shard
attempt with its own statistics. Retained requery still uses the successful attempt's View and MVCC.
