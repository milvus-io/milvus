# QueryView plan, schema and read boundaries

## Phase 1 binding

Strong Phase 1 planning and `GetMVCCTimestamp` require the advertised RW, a
positive matching writer term and writer admission. For non-Strong Phase 1 MVCC
inputs, Proxy rotates across healthy WAL replicas of the PChannel via Layer 1-A
`WALReplicaExecutor`. Once Phase 1 locks `(ShardID, Version, QueryPlanMVCC)`,
Phase 2 `StreamingWorkNode` execution (and retained-plan requery) for **both
Strong and non-Strong** plans may execute on any healthy WAL replica in the
PChannel with `sourceWAL` as fallback. Both roles use the same `QueryViewLB`
and plan builder, including replica exclusions, alternative hints, handoff
bypass and exact View filters.
SN includes `QueryRoutingHints` in `GetQueryPlanResponse.routing_hints`
only when `has_alternative_replica` is true. This advisory signal covers
QueryView replica selection (used to gate single-attempt QN overload failover).
Proxy determines physical WAL availability separately inside Layer 1-A.

The WAL adaptor applies the [handoff policy](replica_discovery.md) to Up QueryViews whose SchemaVersion exactly
matches the legacy request. Version zero is an exact schema identity too.
It never substitutes the latest schema. The planning request supplies a vchannel.
`QueryViewLB` selects a replica and the adaptor returns its real identity in
the plan. SN checks exact View exclusions before acquisition. For node exclusions it pins
the View for planning and checks the final WorkNodes before inline statistics
or timed lease renewal.
Matching UpRecovering state waits for local recovery. Missing or unusable views
return the existing View errors. On an RO, `QueryViewLB.Acquire` bounds the
recovery wait to one second across candidate changes. RW recovery waits
remain bounded by the caller and WAL lifetime.

Waiting is local to SN; the Coord-facing `UpRecovering` to `Up` projection is
unchanged. WAL shutdown stops query acquisition before draining its in-flight
operations: waiters wake and new acquisitions fail with an on-shutdown error.
QueryView resources are released only after those operations finish.

After admission, planning acquires a serving View with the request's exact
schema, fixes one MVCC and waits for Growing and Transform data visibility.
It resolves the View's loaded partitions and optimizes against its exact read
runtime. The lease is renewed just before a successful plan return.

A mirrored plan shares the source's planning context and MVCC. If the target
alone fails, SN can return the source. If the writer is sealed while building
the target, a live caller receives a retriable `OnShutdown`. Caller cancellation
or deadline expiry propagates to the caller. These cancellations discard both
plans and release both references without renewing either lease on return.

The selected QueryView determines read-schema identity and resource lifetime.
A later write-schema change does not independently revoke fields in a retained
serving View. Search, Query and requery share this rule; a missing or unavailable
View fails through the View lifecycle. MVCC determines data visibility and does
not grant access to a View. There is no field allowlist in the plan and no
Phase 1 declaration of future requery fields. Field errors are reported when
the corresponding request is planned/executed against the selected resources.

## Three distinct timestamp contracts

| Input | Meaning | Retry behavior |
| --- | --- | --- |
| Consistency level | Obtain paired frontiers from a complete prefix of the selected WAL | May select a new prefix when replanning |
| Explicit `QueryPlanMVCC` | Caller fixes Growing and Transform frontiers | Preserve both frontiers |
| `BarrierMVCC=B` | Establish WAL coverage for a scalar snapshot B | Preserve logical B; execution frontiers may be smaller where the covered prefix proves no intervening events |

`QueryMVCCManager` owns one executable frontier map, the complete published
prefix position, and pending freshness bounds. Successful append callbacks only
raise the pending bounds. After the confirmation append succeeds and before WAB delivery, the
serialized sync operator applies successful ACK messages in TimeTick order and
atomically publishes both frontiers with the complete ACK-prefix position. A pair
is never assembled from append-time maxima sampled at different stages.

When planning Strong, Bounded, Session or Eventually on RW, the writer fixes
its minimum once from completed query-relevant writes of this VChannel and
global publication operations. Later appends do not move the attempt's target.
A sufficient published snapshot returns immediately on an idle channel. Pending
writes trigger TimeTick sync. Writer seal and caller cancellation interrupt waits.

ACK publication can precede the deferred append callback. Callbacks at or below
the published prefix are ignored; newer callbacks retain only a pending bound.
Only ordered publication changes channel membership, so delayed Create/Drop
callbacks cannot register or revive channels. Recovery initializes live channels
at its complete opening fence before append admission opens.

For a Customized read, the query client puts the effective nonzero guarantee B
in `barrier_mvcc`. The selected replica returns a snapshot at B, including when newer
writes are already visible. A zero effective timestamp selects the latest
local snapshot. Retained execution MVCC and iterator snapshots take precedence.

The manager logically owns (G,T,P): per-channel Growing/Transform frontiers and
the shared PChannel complete-prefix boundary P (`through`). All three are read
atomically. `SnapshotAt(B)` requires P >= B and returns (min(G,B), min(T,B)).
Planning rejects a zero pair because it denotes a missing channel. A read at
logical B requires no extra Transform progress when only Growing writes or
idle confirmations advanced.

### RO execution frontiers

The replica scanner feeds confirmed, transaction-assembled batches to
`QueryMVCCManager` before publishing the buffer prefix P. It uses the writer's
classification. Inserts, insert-only transactions and Upserts without deletes
advance G alone. Deletes, mixed transactions and transforming Upserts advance
both frontiers. Transform barriers advance T at their VChannel or PChannel scope.
A persisted MVCCBarrier advances both for its named VChannels. Ordinary TimeTicks
advance P alone. An already subscribed QN can therefore satisfy T even if no
TransformLog event follows an Insert.

On each new replica watch, the writer requests a persisted PChannel
`RecoveryBarrier`. The RO establishes its baseline by scanning a local
CreateCollection or RestoreSnapshot, or by scanning a RecoveryBarrier at R.
A local DropCollection invalidates the channel even across later barriers.
Without a baseline, snapshot selection returns `NotPrimary`.

For a fixed barrier B, let L be min(P, B). Otherwise L is P. If the local
frontiers are G and T and the latest global Transform barrier is D, the
replica returns `(min(L, max(G, R)), min(L, max(T, D, R)))`. Missing ticks
are zero. All active QN Transform subscriptions receive coverage through R,
including when the last data record shares R. ReplicaQueries also delivers
physical progress to every active local read runtime.

| Request | RO snapshot selection |
| --- | --- |
| Strong | Return `NotPrimary`. |
| Bounded | Check the writer heartbeat and scanner lag, then take the latest local pair. Ignore the legacy guarantee timestamp. |
| Eventually | Take the latest local pair immediately, independently of the writer heartbeat and legacy guarantee. |
| Session | Require physical coverage of the largest legacy Search or Retrieve guarantee, then take the latest pair. |
| BarrierMVCC | Require physical coverage of B and clip both frontiers to B. Only RW can request scoped progress for a lagging barrier. |
| Explicit QueryPlanMVCC | Require physical coverage of max(G,T) and return the original pair unchanged. A zero pair needs no progress. |

The [watch](../../wal/wal-replica-protocol.md#3-watch-snapshots-changes-and-reports)
reports the writer's confirmed persisted TimeTick W. A Bounded request requires
a connected sample whose local receipt age fits within positive `common.gracefulTime`
and positive P. When `P >= W`, no unseen persisted writes existed at receipt so
idle channels remain serviceable across repeated heartbeats. When `P < W`, RO
lags behind a committed write and additionally requires `time.Since(physical(P))`
to fit within `common.gracefulTime`. A failed check immediately returns `NotPrimary`
without waiting for the scanner. A heartbeat never advances P, G or T.

Before `QueryViewLB.Select`, RO checks `canServeBounded` for Bounded reads
and compares any physical floor above P (`through`) with the last observed W.
If the Bounded check fails or `floor > P && floor > W`, RO immediately returns
`NotPrimary` without waiting for View recovery, pinning a View or calling
`WaitThrough`. MVCC resolution repeats these checks because the heartbeat
can expire during selection. A floor at or below P needs no scanner wait.
For `P < floor <= W`, `WaitThrough` gives the scanner up to one second to
cover the floor.

RO skips `viewFeedback` recording. Promotion drains the retained handler's
previous window so the new writer counts only accesses in its own term.

All plans still require the selected View's `ReadRuntime` to expose the pair
via `WaitMVCCVisible`.
On RO, Phase 1 visibility waits have a one-second budget; expiry with a live
caller returns `NotPrimary` so Proxy can try another WAL. Caller cancellation,
caller deadlines and WAL shutdown retain their existing errors. Optimization
and RW visibility waits retain the caller's deadline.

### RO Phase 2 execution (`OpenScope`) for Strong and non-Strong plans

Because Phase 1 already locked `(ShardID, Version, QueryPlanMVCC=(G, T))`,
Phase 2 `StreamingWorkNode` execution (`SearchOnView`, `QueryOnView`, and
retained requery) may land on any healthy RO replica even when Phase 1 ran on
the RW under `Strong` consistency:

1. **Role-scoped wait budget (zero proto change)**: Because replica-mode RW's
   `walAdaptorImpl.OpenScope` delegates to `w.readSide` (concrete type
   `*roWALAdaptorImpl`), the short wait budget MUST be passed explicitly by the
   role entrypoint rather than inferred from the reader Go type:
   - `walAdaptorImpl.OpenScope` (RW entry) passes `waitBudget = 0` (full caller
     `ctx`), so `sourceWAL` RW fallback is never truncated.
   - `roWALAdaptorImpl.OpenScope` (RO entry) passes `waitBudget = roScopeWaitBudget`
     (default 30–50 ms, bounded by caller `ctx`), covering local `(ShardID, Version)`
     `UpRecovering` wait, physical WAL coverage `WaitThrough(max(G, T))`, and
     runtime visibility `WaitMVCCVisible(G, T)`. The derived short-timeout `ctx`
     applies **strictly to `OpenScope`** and is never passed into `Pin` or native
     execution.
   - If the RO already served Phase 1 (`sourceWAL == RO`) or an RW demoted in
     place after Phase 1, `(G, T)` is already visible locally and `OpenScope`
     returns in 0 ms without waiting.
2. **No periodic heartbeat gate**: Phase 2 on RO does **not** compare
   `max(G, T)` against the periodic `writerPersistedTimeTick` heartbeat (which
   ticks every `gracefulTime / 2` and may trail a just-committed Strong write
   even when the RO scanner has already read or is milliseconds behind the WAL).
3. **Data equivalence invariants**: RO Phase 2 requires exact match on
   `(VChannel, ReplicaID, QueryViewVersion, SchemaVersion)` plus that View's
   `LoadInfo`, partition scope, `DataVersion`, prepared `ReadRuntime`, and
   synchronized sealed-segment assignments (`syncAssignments` /
   `queryableAtLocked`), ensuring growing vs sealed ownership across Flush
   boundaries matches RW with zero missing or duplicate rows. Phase 1's omission
   of a `StreamingWorkNode` (`SkipGrowing` fast path) is preserved; RO never adds
   an omitted worker, and a missing runtime/history/unloaded partition is never
   treated as an empty result. PK-based retained requery is replica-migratable,
   whereas row-offset materialization remains bound to its physical segment.
4. **Phase 2 error contract (`NotPrimary` vs `ViewInvalidated`)**:
   - On a non-source RO, local View absence/not-Up, physical instance removal,
     or `roScopeWaitBudget` expiry while the caller is live returns
     `VIEW_CODE_NOT_PRIMARY` — **never** `VIEW_CODE_VIEW_INVALIDATED` — so
     Layer 1-A (`WALReplicaExecutor`) jumps directly to `sourceWAL` (at most one
     RO wait, never `K × 50ms`) without canceling sibling QueryNode work.
   - Reader closure or `WaitThrough` EOF preserves `VIEW_CODE_ON_SHUTDOWN`;
     contract errors (`VIEW_CODE_STALE_QUERY_SCHEMA`, input errors, caller
     cancellation) propagate immediately without rotating across WAL replicas.
   - Only `sourceWAL` can authoritatively declare the plan's View invalidated and
     trigger a Layer 2 shard replan. Phase 2 never triggers writer assignment
     error reports.

### Writer publication

WAL initialization constructs the MVCCManager at the opening fence. After
bounded recovery, the opener registers recovered live channels before append
admission and live replay resume.

The sync operator collects the complete ACK prefix and appends its confirmation.
Only after the append succeeds does it call `query.Publish`, followed by
`WriteAheadBuffer.Append`. AlterWAL follows the same order. A failed append
leaves the pending ACKs unpublished. The operator clears the batch after WAB
delivery and then completes covered scoped waiters. A RecoveryBarrier can
publish the pending scopes while also establishing a physical baseline for ROs.

WAB consumers see the confirmation after query MVCC publication. A scanner
reading the physical WAL can observe the durable confirmation independently
of RW publication. Publication grants query targets. Growing and Transform
visibility still depend on consumption. Planning acquires the selected View
before sampling. Later publications cannot replace it inside the attempt.
Existing Views can reuse an adequate prefix without waiting for an unrelated
in-flight sync. A newly granted target waits only for the runtime's existing
data-visibility checks. Fixed snapshots retain
the same complete-prefix clipping rule.

For either frontier X, if X < B <= P, the complete prefix contains no relevant
event in (X,B], so reading at X is equivalent to reading at B. If X >= B, the
executor reads at B and filters out later row mutations. Delete advances both
frontiers; insert-only transactions advance Growing at Commit, while mixed
transactions advance both at Commit. Flush/import publication advances Transform,
so sealed membership cannot be used to treat newly published rows as unrelated
to that frontier. This argument assumes the acquired View's existing resource
and history guarantees; it does not introduce historical DDL or extend retention.

A clipped pair is an execution bound, not necessarily the exact maxima of
historical events at B. Subsequent prefixes or a recovered owner may produce a
different pair for the same B; both must remain logically equivalent to B.
Iterator continuation retains the original scalar B, never max of the optimized
pair. Explicit QueryPlanMVCC and retained requery still preserve their exact pair.

Explicit MVCC and BarrierMVCC are mutually exclusive. A barrier is useful for
Iterator snapshot continuation; an ACK published later than B does not change
the query's snapshot. The RW supplies scoped barrier production and its ordered
TransformLog/query-resource delivery. If the RW prefix does not cover B,
RW planning first waits for `TSOAllocator.BarrierUntil` under the caller and WAL-owner
contexts, then calls `TimeTickSyncInspector.EnsureBarrier`. An unallocated future
timestamp cannot occupy shared TimeTick sync work. The inspector certifies
publication; planning separately waits for the selected runtime to apply the
required frontiers before executing. This slow path retains the conservative
(B,B) execution pair after establishing coverage.
Proxy Iterator uses this scalar barrier for snapshot continuation. Historical
retention is unchanged.

Internal partial-update CAS reads use the ordinary Strong snapshot. Their
channel ReadTs is max(GrowingMVCC, TransformMVCC): both frontiers come from one
complete prefix and there are no later query-visible channel changes inside
that prefix. No extra certificate or requirement that ReadTs reach BeginTs is
needed. The write path still checks conflicts and the actual forgotten-write boundary.
TTL only reclaims PK records: eviction or a budget omission advances that
boundary to the discarded write's TimeTick, never to current time minus TTL.
Reads below the boundary fail; equality is valid because that write is already
in the snapshot. Thus idle snapshots do not expire solely with wall-clock age.
WAL lifecycle, term and collection/transaction fences remain enforced.
The client retains successful shard snapshots even for empty results.

DropCollection removes the channel when its complete prefix is published.
Pending bounds covered by that prefix are discarded. Scoped barriers update
only existing channels and cannot revive a dropped channel. A Strong waiter
covering Drop returns a channel-unavailable error; an unpublished Create waits
for its prefix. MVCC retirement does not replace View admission or resource
lifetime management.

## Exact read resources and shared physical resources

`queryresource.ReadRuntime` borrows the resources owned by its QueryView. Read-only
CCollections share `(CollectionID, SchemaVersion)` identity; the View retains its
load scope independently. LoadInfoVersion is an identity, not an ordered revision.
Existing View Acquire/Release controls schema, function and field-IDF guards.
Withdrawal cancels work and waits for in-flight preparation/planning before releasing
the guards. A serving lease protects the enclosing QueryRuntime; growing
handles also retain their selected schema through execution and result conversion.
The physical growing runtime and ordered WAL subscription remain shared.

The no-gap WAL snapshot exposes both `Schema` (the requested read version) and
`WriteSchema` (the WAL's write version). New physical growing segments capture
their encoding schema; subsequent schema changes must not reinterpret buffered
inserts under the current write schema. Shared per-field BM25 aggregates are described
in [IDF runtime](../snview/idf_oracle_runtime.md). Resources with no remaining View
owner are reclaimed even while other Views keep the QueryRuntime alive; native
handles independently retain their selected schema until execution finishes.

A field analyzer request may carry optional `read_schema_version`. Presence,
including zero, selects the exact schema and a call-owned function scope, released
when analysis finishes. Absence retains the existing WAL function-runner path.
The handler clones and forwards the optional field across assignment retries;
Proxy lexical highlighting uses this exact-schema analyzer binding after search;
fragment construction runs inside the SN Highlight operation and tag rendering
runs on Proxy. The response carries fragments rather than detailed tokens.

## Payload ownership and wire compatibility

Phase 1 can omit serialized expression plans and placeholders using
`PlannedQuery.client_optimize_info.reused_payloads`. Each marker identifies
the corresponding field in a fixed source. Primary uses the original request.
The mirror uses the optimized primary. SN compares the mirror first, while
the primary still contains every payload, then compares the primary with the
input. A BM25 placeholder rewritten to sparse vectors therefore crosses the
wire once even when both Views execute it.

Streaming and statistics callers drop the mirror before restoring the
primary. When racing both plans, Proxy restores the primary first, then
the mirror from that complete primary before either branch starts. Only explicitly marked,
nonempty matches are borrowed. Different fields and intentional clearing
survive the round trip. Hybrid markers follow subrequest order and the
decoder validates the counts against the source and destination. Request
messages stay independent. Both branches treat borrowed bytes as immutable.

Each View supplies its own optimization inputs in `PlannedQuery.client_optimize_info`.
The same `QueryPlanClientOptimizeInfo` carries ANN tuning inputs separately
from the reusable worker plan. After pruning, SN supplies `SearchOptimizationInfo`
for every non-skipped regular search, including a search with zero sealed
segments. HybridSearch uses positional `sub_search_optimizations` parallel to
`sub_reqs`, with empty messages in skipped slots. Payload restoration clears
only the reuse markers.

Coord publishes physical row counts from the selected DataView statistics in
`QueryViewOfPartition.segment_row_counts`, parallel to `segment_ids`. A known
empty segment contributes zero. A partition with incomplete statistics omits
the array. SN intersects each QN's selection with the search partition scope.
For a hybrid subrequest it uses the corresponding `sub_selections` entry when
available, otherwise the worker selection. IDs outside the partition scope
never change the count. `sealed_segment_count` counts selected segments.
`sealed_segment_row_counts` is present only if all contributing partitions
have aligned arrays. Legacy or incomplete views therefore retain the raw
segment count fallback.

SN resolves the vector dimension and index type from the leased read resources.
The client uses these inputs for [single-stage and filter-first ANN](query_client.md#filter-first-ann-search)
and decides eligibility independently for each subrequest. Phase 2 carries
only the tuned request and execution controls, including positional
`SubExecutionOptions` on hybrid batch requests.

The added fields are `GetQueryPlanResponse.primary.client_optimize_info` and
`StreamingFieldAnalyzer.read_schema_version`.
This master-based extraction also synchronizes the query-facing schema contracts:
`QueryViewMeta.schema_version`, Search/RetrieveRequest.schema_version,
required_fields in GetQueryViewLoadInfoResponse. Dynamic-field preloading hints
are already expressed by load_fields, without a separate skip boolean in this
response. It does not add their
Coordinator or QN/native implementations. The BarrierMVCC input and scoped WAL
barrier implementation are already provided by master. The unused, unimplemented
RequeryOnView RPC and its messages are removed; retained requery uses QueryOnView.
DataView fields are preserved.
GetQueryPlan requires a same-version StreamingNode and Proxy deployment. Both
peers must understand the primary and mirror envelopes before queries resume.

## Key packages

- `internal/streamingnode/server/wal/adaptor/{query_plan,analyzer}.go`
- `internal/streamingnode/server/wal/snview/{handler,shard_view,handoff,query_lease}.go`
- `internal/streamingnode/server/wal/snview/lb/{policy,selection}.go`
- `internal/streamingnode/server/wal/vchannel/queryresource/read_schema.go`
- `internal/streamingnode/server/wal/vchannel/{schema,query_resource_module}.go`
- `internal/streamingnode/server/wal/interceptors/timetick/mvcc/query_mvcc.go`
- `internal/streamingnode/server/wal/interceptors/timetick/timetick_sync_operator.go`

## Physical statistics selection

A `statistics_request` selects the latest Up View independently of a logical
SchemaVersion. It reuses the outer `barrier_mvcc` and serving lease, counts
growing resources before renewing the lease, and returns QN workers in the plan.
The growing count is returned separately in
`GetQueryPlanResponse.primary.growing_inline_response.statistics_response`, including
an explicit response for zero rows. QueryPlan itself contains no inline result.
Resolved partition scope is echoed in `statistics_request`. This operation does
not run query optimizers or use the barrier timestamp to filter historical rows. See [runtime statistics](query_client.md#runtime-row-statistics).

## Transaction and restore publication

Successful transaction bodies record whether Transform consumption is required
before releasing their in-flight slots. Recovery reconstructs the same
classification. At a complete ACK prefix, an insert-only commit advances only
GrowingMVCC; a commit containing Delete advances both frontiers. ACK details
remain available until WAB.Append and QueryMVCC publication finish. The production
integration rejects transactions with no successful bodies after in-flight appends
finish.

A published RestoreSnapshot, like CreateCollection, initializes both frontiers
for its channel. Observing its append alone cannot register a query snapshot;
late append callbacks cannot overwrite newer published progress. The
RestoreSnapshot creation workflow is wired by the production integration.

## Partition statistics and pruning

[Global segment pruning](../query/segment_pruning.md) defines immutable DataView
statistics references, SN resource readiness and shared ownership, and per-worker
Plan selections. Scalar and vector clustering pruning run on SN during Phase 1;
QN applies the recorded selection before acquiring execution handles.
