# QueryView query client

## Public reads and resource ownership

`internal/views/queryclient.ViewQueryClient` exposes Search, HybridSearch, Query, ExplainSearch, Statistics and Close. Search and Query accept the Milvus requests and return public result messages plus `ExecutionMeta`. Standalone callers supply etcd, MixCoord and WAL handles to `NewStandaloneClient`. The client uses MixCoord for metadata, timestamps and readiness, and WAL for the published read schema, analyzers and QueryView planning. It owns the QueryNode session client, replica subscriptions, the default metadata cache and any query-hook watcher it creates. Call `Close` before closing the shared cluster handles. `NewViewQueryClient` accepts injected services for hosts with their own transport or metadata lifecycle.

Proxy supplies adapters for its MetaCache, timestamp allocator, readiness policy and request observers. All collections on a Proxy share its `ProxyCfg.MaxTaskNum` public read slots. Each admitted RPC holds one slot throughout AutoLoad waits, retries and nested reads. The handler releases the slot when it returns on success, error or cancellation. Cold reads can occupy every slot, so the same Proxy immediately rejects new reads even for other collections that are already loaded.

ExecuteDQL can retry that local rejection independently of errors from a downstream service. Request cancellation follows the original context through readiness, retries and shard execution.

For direct reads, an installed DQL observer receives `execute` once per top-level attempt. Admission rejections and internal reads do not start attempts. A retry starts a fresh attempt after backoff. Direct execution has no queue phase.

## Planning a public request

The frontend binds the request against the published collection schema. The DAG compiler checks artifact types and dependencies before execution, then retains the nodes reachable from its declared outputs. Each execution owns its values and per-node metadata. A shared ancestor runs once. Query can stream the reduction or consume per-shard batches. A complete primary-key read checks truncation before mutation code can emit writes.

The standalone and Proxy metadata adapters resolve explicit partitions and partition keys by the bound collection ID. One plan shares a single partition map and key index across HybridSearch subrequests. Name-only metadata providers remain supported. A nil HybridSearch subrequest produces an indexed parameter error before conversion.

Search uses the same planner for ordinary Search, HybridSearch and ExplainSearch. The execution graph reduces candidates, fetches retained fields when required by ranking or output projection, applies ranking and highlighting, and assembles the public result. Search-by-PK resolves stored vectors internally. Approximate search may rerun with the limit optimization disabled. The sampling flag on the successful approximate result selects recall evaluation, including when fallback provided that result. Ground truth uses the existing retry and billing rules.

Search and HybridSearch apply `MaxOutputSize` to the projected field payload of flat hits. Repeated hits count separately. The primary key counts only when selected for output. Retained requery checks the winning rows before gathering them, except when ORDER BY still has to select a page. Inline results and ordered pages are checked before final assembly. Earlier reduction limits still protect intermediate allocations. Internal Upsert reads use the same client-side exemption in streaming and batch mode. Worker limits still apply.

Read recovery can refresh a retired view and rebind a collection. Iterator requests keep their fixed snapshot. Retained requery uses the selected plans, schema and MVCC from the candidate-producing read. Result metadata and storage cost describe the successful attempt.

When storage tracking is enabled, Proxy adds the remote and total bytes of every successful Search or HybridSearch pass to its scan counters, even when a later pass fails or the caller cancels. The response carries the storage cost of the returned pass. Query records one scan cost on RPC success.

With `RequestUsageReporter` installed, Proxy reports usage once per successful RPC. Query counts only reads completed in the final successful attempt, including the percentile summary and any successful candidate rescan. Search and HybridSearch accumulate billable reads across attempts. Each successful request counts returned bytes once.

Without that reporter, Proxy calls the legacy `Report` hook once for Query and once per completed search pass in execution order. The initial search, fallback and sampled ground truth each contribute their own result size, related bytes and search count. Internal lookups and failed attempts have no separate report. Proxy buffers only these measurements until `finishRequest` confirms success. The response carries the report value of the approximate result returned to the caller, including when fallback supplied it. Neither reporting path emits usage for failed or canceled RPCs.

Delete-by-expression reads the full primary-key set before writing. Partial updates validate their read schema and receive a timestamp for each successful shard, including empty shards. The scheduler releases the mutation's execution slot during readiness and backoff and reacquires it before continuing. These reads use the same high-level Query client as standalone callers.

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
`ViewQueryClient.Close`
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

A retryable View error restarts the shard from Phase 1. The client first cancels
and joins all workers in that attempt, then clears the shard's partial results.
A response completing after cancellation therefore cannot leak into the next
attempt. Other shards retain their results. The caller context bounds all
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
for the client's outer recovery (including AutoLoad). Waiting for an empty/uninitialized directory does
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
of a whole-request retry,
`GetQueryPlanRequest.bypass_handoff` selects the newest eligible View, preserving
exact schema, greatest already-Up LoadInfoVersion and MVCC constraints.
Statistics and sealed-only requests also bypass linear handoff, including hybrid searches with
a non-skipped sealed-only subrequest. During recovery a serving View may still
be selected while a newer one recovers if it meets the generation’s handoff
lower bound. The handoff window remains active for other queries. Older SNs
ignore the additive flag; the existing retry budget still bounds repeated old
plans, but deterministic target selection requires an upgraded SN.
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

Search, HybridSearch, Query and Statistics normalize execution errors through
`ToMilvusError`, including resolver failures,
retained requery and reduce/render failures. Internal shard retries continue to use
ViewError, StreamingError and transport status; those protocol wrappers must not
escape the collection-level API.

Structured `commonpb.Status` in RPC details takes precedence over generic protocol
codes, preserving the original business code (including segcore 2042), input/system
classification and retryability. Existing business errors are preserved. LocalWAL
protocol errors and remote protocol errors use the same mapping:

- ViewNotFound/ViewInvalidated become retriable `merr.ErrQueryViewNotReady`.
  The query client uses that sentinel for whole-request replanning, retaining its existing
  retry budget, AutoLoad and Iterator restrictions.
- Shutdown, ownership changes and unavailable transports become retriable
  `merr.ErrServiceUnavailable`. These do not establish that a collection is unloaded.
- Cancellation/deadline keep the existing business codes and are marked with
  `merr.Mark` so `cockroachdb/errors.Is` and `merr.IsCanceledOrTimeout` recognize them.
- Rate limiting and unimplemented RPCs use their corresponding business errors;
  unclassified protocol failures become system internal errors. Internal RPC
  InvalidArgument is not assumed to be invalid user input.

Expression deletes, partial upserts and full AutoID upserts use
`ViewQueryClient.Query` with `taskmodel.RunDMLReadRetry` for their read stage.
A primary-key delete or a plain upsert can proceed without loading the collection.

The read finishes before the first write. On retry, Delete fetches the schema
for the original collection ID, rebuilds its plan and reads at a new BarrierMVCC.
If the name resolves to a replacement collection, the request fails before writing.
Upsert keeps its write schema and rebuilds the query task, read schema and
channel snapshots. Partial upsert uses the successful read's snapshots for CAS.
An explicit Upsert read partition must be a valid write partition name and
match the bound collection's partition map exactly. A missing name returns
`ErrPartitionNotFound` (200, Input) before scanning. Public Query retains its
configured partition pattern matching and parameter errors.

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
adding `failed to search/query`. Context details are not retained in the normalized public error, so a
second normalization cannot duplicate the prefix.

Proxy's load-state error translation consumes the business sentinels and still
checks the Coordinator's authoritative configuration before reporting
CollectionNotLoaded/PartitionNotLoaded. Handoff alone never establishes release.

## Reduction and retained requery

The client owns its shard executor, resolver and replica subscriptions. AutoLoad
checks readiness against the same subscriptions that serve subsequent reads.
Batch collectors group worker responses by shard. A retry waits for outstanding
workers before discarding that shard's partial results. Search reduction preserves
plain/hybrid sub-results, scan costs and recall flags. Retrieve reduction reuses
`segments.RunDelegatorQueryPipeline` with the request's immutable read schema.
These are additional callers of existing helpers; the old delegator is unchanged.

Streaming reduction keeps one live plan reference per channel. Before the first
chunk, a shard retry can replace that plan. The client closes all streams,
including sibling HybridSearch streams, before reading the final plans.
A retry after output discards the entire attempt and its accounting.

A non-nil slice of shard plans (including an empty slice) selects retained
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

A percentile candidate rescan reuses each winning shard's planned predicate,
partition scope and TTL cutoffs. The candidate pass contributes its costs once.
The first pass supplies the row counts and channel snapshots.

### Partial-update read snapshots

Internal Partial Update uses ordinary Strong planning. The primary WAL returns
Growing and Transform frontiers from one atomically published complete ACK
prefix. The query client records `ReadTs = max(G,T)` for every successful shard, including
empty results, and binds each candidate write channel to that read timestamp.
This is not a maximum assembled from independently sampled executor progress.

Let P be the complete published prefix and R=max(G,T). There is no query-visible
channel mutation in (R,P]: any such mutation would have advanced G or T before
publication. Thus the returned data snapshot is valid at R even when an idle
channel's R is older than the read's begin timestamp. This argument relies on the
paired-prefix publication invariant; arbitrary supplied pairs do not acquire a
CAS proof merely by taking their maximum.

The write path still checks the WAL owner term, recovery-history boundary,
incomplete transactions, conflicting PK versions and collection/channel fences.
PK-history expiry advances the validation floor only to actually forgotten or
omitted writes, not wall-clock age. Equality with that floor is valid; an earlier
read retries. A new CAS reread gets fresh shard results/frontiers. Phase 2 retries
retain their plan; full replanning replaces the results and recorded timestamps.
There is no separate read-certificate RPC or requirement that ReadTs reach a new
local TSO. Iterator's fixed scalar BarrierMVCC remains a distinct contract. See
[query MVCC](query_plan.md#three-distinct-timestamp-contracts).

## Key packages and tests

- `internal/views/queryclient/{client_impl,shard_client,shard_batch,shard_stream,shard_reduce,requery}.go`
- `internal/streamingnode/client/handler/query_view_client.go`
- `internal/views/qviews/query_payload.go`
- `shard_reduce_test.go`: reduction, fixed MVCC/barrier retries, late-response
  cleanup and empty-shard proof retention.
- `shard_fanout_test.go`: retained requery without replanning.
- Handler `query_view_ready_test.go`: migration, readiness and cancellation.

## Runtime row statistics

The experimental Proxy `GetStatistics` uses `ViewQueryClient.Statistics` for loaded
partitions. Unloaded partitions retain the DataCoord metadata-count path;
`GetCollectionStatistics` and `GetPartitionStatistics` are unchanged.

For each shard the client sends a `statistics_request` through `GetQueryPlan`.
Proxy passes the collection ID, loaded partition IDs and normalized
`GuaranteeTimestamp` in `queryclient.StatisticsRequest`. The timestamp maps to
`BarrierMVCC` and stays in the outer `barrier_mvcc` field across retries.
Zero selects ordinary Strong sampling. The wire `viewpb.StatisticsRequest`
contains only the partition scope. Expression-based `count(*)` uses the Query
planner and normal Query visibility.
SN selects the latest serving Up View (physical statistics do not select a
logical read schema), waits for the requested consumption lower bound, resolves
the View's partition scope, and counts its retained growing resources in the
same call. `GetQueryPlanResponse.growing_inline_response.statistics_response`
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

QueryViewClient owns the optional `autoIndex.twoStageSearch` execution. For a
non-hybrid PURE_ANN_SEARCH_WITH_FILTER request meeting the configured TopK and
sealed-segment thresholds, SN includes compact `SearchOptimizationInfo` in
`GetQueryPlanResponse.client_optimize_info` after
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
Dependencies.QueryHook. The standalone constructor initializes its default hook and owns its configuration watcher; QN propagates
execution options to its native search adapter. Without a hook, existing non-hook parameter handling remains.

Only then does ANN fan out to every planned QN and SN. Filter results never enter
the search reducer. Their execution feature bits are preserved, while the
two_stage_search bit is attached only to ANN results after complete statistics
and tuning. A retriable failure in either round cancels and joins that round,
resets partial ANN results and starts a fresh shard attempt; no statistics cross
attempts. Retained requery still uses the successful attempt's View and MVCC.
