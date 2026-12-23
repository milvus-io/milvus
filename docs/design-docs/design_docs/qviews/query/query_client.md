# QueryView query client

## Component and integration boundary

`internal/views/queryclient` provides injectable two-phase execution. Its
`QueryPlanClient`, `ViewQueryServiceClient` and `ShardResolver` dependencies do
not depend on the QueryCoord balancer or load manager. `NewLegacyViewQueryClient`
accepts already planned internal requests and returns per-shard reduced results
and retained `ShardPlan`s. The surrounding Proxy pipeline owns API rendering. A generic ViewQueryClient
and its Legacy facade share one shard client and its cancellation scope.
Independently constructed Legacy clients own independent shard clients.

Proxy Search, Query, Delete, Upsert and Iterator use the legacy QueryView
client. Coordinator publication and the SN/QN resources are wired in this
branch. The generic staged client API is not the production entry.

The injected QN transport must opt into `contextutil.WithFailFastPick`, disable
hidden same-node gRPC retries, and wrap a missing session with
`viewerror.NodeSessionUnavailable`. The QN handler captures the picker revision before
dispatch. Proxy wires the same picker's availability snapshot into planning so
a racing connectivity update can wake the shard.
Inject `streaming.WAL().QueryViewClient()` as QueryPlanClient for owner-routed
query RPCs. `HandlerClient.QueryViewClient()` implements the same planning
contract. Clients own no replica discovery subscriptions and do not close the
shared WALAccesser or HandlerClient.
Both client constructors also require `ViewQueryClientConfig.LoadInfoClient`
to be supplied by the Coordinator client. This is a separate dependency from
the streaming transport; parent Proxy wiring must inject its MixCoord client.

## Planning, dispatch and retries

For each resolved VChannel, the client sends `GetQueryPlan` with
`vchannel` and a fresh `QueryRoutingConstraints` snapshot. The WAL owner chooses a replica and an eligible locally Up
View matching the request's exact schema. The returned plan supplies the actual
ShardID and full View version; these are the identities used for execution and
reduction. There is no client-side replica directory or per-VChannel subscription.
See [server-side replica selection](replica_discovery.md).

An unbound Phase 1 ViewNotFound triggers `GetQueryViewLoadInfo(CollectionID, version=0)`
to check current Coordinator load intent. Confirmed CollectionNotLoaded is
returned to the caller, including Proxy's AutoLoad retry when enabled. A loaded
collection may still be preparing; keep retrying planning under the caller's
deadline. Coordinator errors retain their original identity; transport failure
is not treated as an unloaded collection.

If only a newer schema can serve and no replica is recovering the requested schema,
SN returns ViewError with VIEW_CODE_STALE_QUERY_SCHEMA (6) as a FailedPrecondition
gRPC status detail. QueryViewClient ends the shard attempt immediately and maps
the ViewError to merr.ErrQueryViewSchemaMismatch (2203) at the collection boundary. Proxy refreshes the published schema and rebuilds the
whole request up to three times. Iterators return the error with their binding intact.

Concurrent requests share one load-info probe per collection. Successful checks
are reused for one second while requests remain active; negative results are
not cached. Each probe uses its initiating query's context. If that query is
canceled, other live waiters retry independently. The helper owns no background
goroutines and releases its entry after the last active waiter exits. Normal
queries with usable plans do not acquire it. With AutoLoad enabled, a confirmed CollectionNotLoaded
marks the request cold. Proxy calls EnsureCollectionReady before its next attempt
and rebuilds the plan. Hot requests go directly to planning.
`Client.Close` cancels outstanding shard planning, execution and retry waits.

For Strong planning and `GetMVCCTimestamp`, Proxy resolves the primary writer
from StreamingNode sessions and includes its positive term. For Bounded,
Session, Eventually, Customized, fixed barriers and explicit MVCC pairs, the
handler rotates through the sorted healthy WAL replicas of each PChannel.
With one RW and K ROs each receives 1/(K+1) of initial calls. Local picker
readiness filters unavailable SNs when any are ready. During cold startup the
handler can retry the full set. Assignment and picker revisions captured
before dispatch can both interrupt the retry backoff.

An unavailable connection, shutdown or lost ownership moves planning to the
next physical WAL in the snapshot. Only permanent writer failures can trigger
an assignment error report. The handler records each target before dispatch
so a concurrent hedge can exclude it and an ordinary retry can prefer another
WAL even if planning failed. An RO that exceeds its one-second wait for
View recovery, WAL coverage or runtime visibility returns `NotPrimary`.
The handler tries the next route, including the RW, even with hedging disabled
or suppressed. An RO can lag the writer and have fewer serving Views.
If it reports `ViewNotFound` or `ALL_CANDIDATES_EXCLUDED`, the handler
continues through the remaining routes, including the RW, with the same
exclusions. Either error from the writer returns immediately. If every
route is an RO reporting one of these two errors, the handler returns the
last error without waiting for an assignment change. A transport failure
such as `Unavailable` still allows the usual readiness wait unless the
request is fail-fast.
Overload returns immediately to the shard client.
Each WAL selects its own eligible QueryView with the same handoff policy and
request exclusions, independently of the physical WAL rotation.

Phase 2 sends `SearchOnView` or `QueryOnView` concurrently to every worker in the
plan. The client retains the responding WAL replica with the shard plan. All SN
work in this attempt and retained-plan requery returns to that node and WAL
instance. Both client and server validate physical membership by PChannel,
ServerID and WALReplicaID. Replica-mode execution omits the writer term even
after Strong planning. A role change on the same instance preserves the lease
and runtime. Removal or replacement invalidates the attempt and requires a
fresh plan. SN failures stay outside the cross-request QN circuit breaker.
Requests retain the plan's View version and `QueryPlanMVCC`. The legacy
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
The Phase 1 response contains `primary`, optional `mirror` and optional
`routing_hints` of type `QueryRoutingHints`. SN sets
`routing_hints.has_alternative_replica` only when it finds a retry target.
Proxy treats an absent envelope or a false hint as no known alternative.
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
Client shutdown also cancels detached warmup. Caller cancellation during the race cancels both. A failed branch waits for
its sibling, and existing shard retry rules apply when both fail. Retry
planning sets `bypass_handoff`. Proxy executes only primary for unknown mirror modes or known missing target workers.

On dual failure the source error takes precedence, except when the source
is overloaded and the target has a retryable non-overload error. Both
branches contribute missing QN sessions to the exclusion set. A missing QN session excludes the affected worker until the picker changes
or the exclusion expires. SN checks both plans against the request's routing
constraints. An excluded optional target leaves the primary usable.

Streaming Search and Query set `primary_only` on every planning attempt.
SN keeps the handoff primary route and skips the mirror lease and plan.
Statistics always uses the handoff target.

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
`UpRecovering` waits inside the SN's `QueryViewLB` for local state notifications, under
the same caller deadline, rather than repeatedly generating plans.

QN transport Unavailable and retryable View errors trigger shard replanning.
The attempt budget defaults to three. Without a replica directory the client
cannot extend the budget to guarantee one visit to every replica; server-side
selection is shared by concurrent requests. Exhausting the budget preserves the
last failure for Proxy's outer recovery. Waiting for a loaded collection with no
usable plan does not consume attempts. Execution retries normally wait 100 ms. A picker update can wake a retry after an unconfirmed target miss. Request cancellation bounds all waits.

A replacement QN can reuse the address of an old session. The handler
maps NOT_PRIMARY to the same local session-unavailable signal as a missing
picker target. Only confirmed session removal creates a shared exclusion.

On shard retries and from the first attempt of a whole-Proxy retry,
`GetQueryPlanRequest.bypass_handoff` prefers the target and allows the active
source if the target is excluded, preserving exact schema, greatest already-Up
LoadInfoVersion and MVCC constraints. Statistics and sealed-only requests
require the target even on retry. This includes hybrid searches with a
non-skipped sealed-only subrequest. During recovery a serving View may still
be selected while a newer one recovers if it meets the generation’s handoff
lower bound. The handoff window remains active for other queries. Proxy and SN use the same GetQueryPlan protocol version.

### Overload and hedged reads

Each shard has two independent budgets across all retry rounds. Each phase
can spend one extra attempt on either a hedge or overload failover.

| Phase | Alternative required | Exclusion for the extra attempt |
| --- | --- | --- |
| 1 · `GetQueryPlan` | At least two ready physical WAL replicas (RW or RO) for the PChannel | The current or refusing `(ServerID, WALReplicaID)` in the handler |
| 2 · Worker execution | The selected plan reports `routing_hints.has_alternative_replica` | The selected QueryView replica in `excluded_replica_ids` |

A handoff mirror occupies the Phase 2 speculative execution slot for this shard.
It suppresses cross-replica execution hedges. If both branches report
overload and another replica is eligible, sequential failover remains
available. Replans, streams and statistics request `primary_only`.

Strong sampling requires the writer and has no Phase 1 alternative. Explicit
MVCC pairs and fixed barriers can use either role and retain their timestamps.
The optional availability check leaves WAL rotation unchanged. A planner
without this capability gets no extra Phase 1 attempt.

On `ErrServiceTooManyRequests`, Proxy returns immediately if that phase has
no alternative or has spent its slot. Otherwise it replans immediately with
`bypass_handoff` and the corresponding exclusion, even when hedging is off.
The WAL handler stops at the first overload in each planning attempt. An
excluded attempt can still move past transport or lifecycle failures in its
snapshot, but never waits for a new assignment. A retryable failure or an
empty candidate set on failover returns the original overload without an
admission wait. Successful planning clears the WAL refusal and preserves
the spent budget.

With live `proxy.hedging.enabled` and an alternative, Search and Query can
hedge both planning and execution in batch and Streaming Reduce. Each delay
is the greater of `proxy.hedging.minDelay` and recent successful P99 for the
VChannel, operation and consistency level. Each sample measures the winning
attempt from its own launch to its first result. Time before a hedge starts
and time spent joining the loser are excluded. Planning uses `plan_search` and
`plan_query`, keeping its latency and win rates separate from worker fanout.
Low win rates suppress most hedges while allowing recovery probes.

A Phase 2 hedge or immediate overload failover replans with the original
QueryView replica excluded. It excludes the losing WAL only if the
planning attempts finished on distinct
`(ServerID, WALReplicaID)` pairs. Without a distinct loser, the replan
prefers a different WAL and keeps the winning WAL eligible. If the shard
still has its Phase 1 slot, it can hedge a stalled replan. Both planning
attempts keep the QueryView exclusion. Across all retry rounds, a shard can send at most one
planning hedge and one execution hedge.

Dispatch spends the phase's slot. Each hedge builds a fresh planning request
with handoff bypassed. If no candidate remains or the first WAL pick is still
pending, the primary continues alone. A local miss before any RPC increments
`skipped_no_replica`, leaves the slot available for overload failover and
contributes neither a `sent` count nor a win-rate sample. A remote rejection
counts as a Phase 1 dispatch. When a Phase 2 hedge replan returns
`ALL_CANDIDATES_EXCLUDED`, it leaves the execution slot available and records
no execution dispatch or win-rate sample. Other remote replan failures
still consume the slot. The first success cancels and joins its
sibling, even if that sibling reported a terminal error first. If both fail,
input errors take precedence, followed by other terminal errors, overload
and retryable failures. Ties keep the primary.

Batch attempts isolate filter-first state and worker responses. Only the
first successful attempt commits to the reducer. Ordinary streams race through
setup and their first requested reduced chunk or clean EOF. The hedge timer
runs while opening the primary. Once open, the primary saves the remaining
delay until the first `Recv`, so other VChannels can finish setup without
triggering duplicates. Each stream's latency excludes its wait for demand.
The winner owns the retained plan and subsequent chunked output. The client
cancels and joins the loser. No shard restart or switch is allowed after any output, including
metadata. HybridSearch can hedge its shared plan before any sub-search opens.
Hybrid streams can retry setup but cannot hedge individual sub-searches.
Hybrid filter-only RPCs follow setup cancellation and client shutdown. Open worker
streams survive successful setup until the request or client ends or they close.
Retained requery and statistics never hedge.

### Routing exclusions

QueryViewCircuitBreaker observes raw worker RPC results before reduction.
The QN balancer supplies the unready server IDs and wakes routing when its picker changes. Confirmed session deletion and exact ViewNotFound/ViewInvalidated failures
are TTL exclusions, without probes. Local picker absence alone does not confirm
session deletion. Every retry carries a fresh bounded exclusion snapshot to SN;
retained requery observes results but never substitutes a new plan.
ALL_CANDIDATES_EXCLUDED does not trigger load-info/AutoLoad. Ordinary admission retries
poll at most once per second, wake on picker changes or relevant TTL expiry, and have a separate
five-second total wait budget in addition to the caller deadline.
See [circuit breaker](query_view_circuit_breaker.md).

Retries clear partial results only after canceled workers have joined. Statistics
also clears its inline SN count. Explicit paired MVCC and BarrierMVCC remain
unchanged across replicas. Ordinary consistency may resample on another eligible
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
  Phase 1 checks load intent on ViewNotFound before returning a collection-level
  error. Proxy refreshes the read schema on ErrQueryViewSchemaMismatch.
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

DML reads use the same optimistic planning and confirmed-release retry as DQL.
Delete waits on the request goroutine.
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

## StreamingNode replica selection

[Server-side replica selection](replica_discovery.md) describes the local
VChannel index and selection ownership. The former SubscribeReplicas protocol,
local/RPC watches and resumable subscription manager have been removed.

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
