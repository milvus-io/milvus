# QueryView plan, schema and read boundaries

## Phase 1 binding

`wal.Router` uses the SN transport's `WALReplicas` to obtain a private
assignment snapshot and its change notification channel in one call.
`wal.PlanOptions` carries writer preference, previous and
excluded assignments, fail-fast policy and hedge admission. Eligible
non-Strong plans can race a second WAL via `ha.RaceHedge`. Only the
winning assignment binds the plan. A forced Hybrid overload switch uses
fail-fast planning from the first pass, suppressing waits and hedges and
preserving the original overload if planning fails.

An RO can report `ViewNotFound`, `ViewInvalidated` or
`ALL_CANDIDATES_EXCLUDED` during Phase 1. The planner tries the remaining
WAL replicas in the same round. The same errors from the writer are terminal
for that round. If no replica succeeds and there is no overload,
`ALL_CANDIDATES_EXCLUDED` takes precedence
over a sibling's request to wait. Proxy refreshes routing constraints before
another round. Writer discovery waits for an assignment change, cancellation
or the backoff timer. Replica planning also wakes when the node availability
snapshot changes. Each retry reads fresh snapshots and notification channels.

Strong Phase 1 planning and `GetMVCCTimestamp` require the advertised RW, a
positive matching writer term and writer admission. For non-Strong Phase 1 MVCC
inputs, Proxy rotates across healthy WAL replicas of the PChannel via Layer 1-A
`wal.Router`. Once Phase 1 locks `(ShardID, Version, QueryPlanMVCC)`,
Phase 2 `StreamingWorkNode` execution (and retained-plan requery) for **both
Strong and non-Strong** plans may execute on any healthy WAL replica in the
PChannel with `sourceWAL` as fallback. Both roles use the same candidate
scan and group planner. Proxy selects a replica locally, then a route within
that replica. Physical WAL availability is handled independently in Layer 1-A.

The WAL adaptor applies the [handoff policy](replica_discovery.md) to Up QueryViews whose SchemaVersion exactly
matches the legacy request. Version zero is an exact schema identity too.
It never substitutes the latest schema. The planning request supplies a vchannel.
SN stages candidate Views and checks exact exclusions against projected workers
before inline statistics or timed lease renewal.
An eligible Up wins immediately. When no Up is eligible,
`candidate.Snapshot.Wait` prioritizes matching UpRecovering over Ready.
The [readiness budget](#ro-readiness-budget) bounds the Ready-to-Up wait
on both roles and the recovery wait on RO.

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

The replica scanner updates the buffer's query frontiers from confirmed,
transaction-assembled batches before publishing the buffer prefix P.
It shares the writer's `querymvcc.Advance` classification. Inserts,
insert-only transactions and Upserts without deletes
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

The [replica watch](../../wal/wal-replica-protocol.md#3-watch-snapshots-changes-and-reports)
delivers `WALReplicaTimeTick` updates. `WriterClock` tracks the writer's
persisted and confirmed ticks for this connection. A disconnect or fresh
snapshot clears both values and preserves the scanner prefix P.
`WriterClock.WaitCovered` waits for either source of progress to establish
logical coverage.

```text
covered(target) = P >= target || (confirmed >= target && P >= persisted)
```

Physical progress alone suffices during a watch outage. An idle writer
can confirm a target beyond P once the reader has scanned the writer's
persisted prefix. This confirmation leaves P, G and T unchanged.

| Request | RO snapshot selection |
| --- | --- |
| Strong | Return `NotPrimary`. |
| Bounded | Use the nonzero Search or Retrieve guarantee first. Otherwise use the current time minus positive `common.gracefulTime`, or return `NotPrimary` if grace is disabled. Wait for `covered(target)` and take the latest local pair. |
| Session | Wait for `covered(guarantee)` using the Search or Retrieve timestamp and take the latest local pair. Zero requires no coverage wait. |
| Eventually or Customized with zero guarantee | Take the latest local pair without a coverage wait. |
| Scalar `BarrierMVCC=B` | Require logical `covered(B)`. Clip the snapshot at `min(P, B)`. Only RW can request scoped progress. |
| Explicit `QueryPlanMVCC=(G,T)` | Require physical `WaitThrough(max(G,T))` and preserve both frontiers. A zero pair needs no progress. |

After all groups pass validation, the planner records one [shard access](../view_feedback.md)
against a uniformly sampled distinct ReplicaID in the final response.
RO sends nonempty `WALReplicaShardAccessReport` frames separately from clock
updates. RW merges counts into its own feedback window using its local clock.

RW waits for the current RO Up reports within `queryView.replicaSyncTimeout`
before reporting Up to Coord.
Ready alone allows preparing resources but cannot make a new partition
selectable by an immediate Phase 1 request. On QN, `OpenScope` returns
`NewSchemaMismatch` if the request schema differs from the acquired View.
It releases the lease before returning so Proxy can rebind the read schema.

All plans still require the selected View's `ReadRuntime` to expose the pair
via `WaitMVCCVisible`.

### RO readiness budget

Both roles compute the Phase 1 deadline at RPC entry. The budget is
`queryView.readWaitTimeTickMultiplier` (default 4) times
`proxy.timeTickInterval` (default 200 ms), capped at half the remaining
caller time when a deadline exists. A nonpositive multiplier or interval
disables waiting at bounded stages. Immediately ready reads still proceed.

The shared planner receives two contexts in `planWait`. A rescan never
restarts the deadline.

| Role | `ready` for Ready to Up | `progress` for recovery and runtime visibility | Local timeout with a live caller |
| --- | --- | --- | --- |
| RW | Bounded deadline | Caller context subject to WAL lifetime | `ViewNotFound` |
| RO | Bounded deadline | Same bounded deadline, also used for logical or physical coverage | `NotPrimary` |

RW resolves MVCC under the caller and WAL lifetime. Partition resolution,
optimization and worker selection retain the request context on both roles.
Caller cancellation and WAL shutdown retain their own errors.

### RO Phase 2 execution (`OpenScope`) for Strong and non-Strong plans

Because Phase 1 already locked `(ShardID, Version, QueryPlanMVCC=(G, T))`,
Phase 2 `StreamingWorkNode` execution (`SearchOnView`, `QueryOnView`, and
retained requery) may land on any healthy RO replica even when Phase 1 ran on
the RW under `Strong` consistency:

1. RO `OpenScope` computes a fresh **readiness deadline**
   using the same rule. Physical coverage through `max(G,T)`, local
   `UpRecovering` and runtime visibility of `(G,T)` share it. RW uses the
   caller context even when delegating to the same physical reader. `Pin` and
   native execution keep the caller context on both roles.
   An exact Ready View can serve an existing plan while the writer's Up
   publication is in flight. Its call reference protects resources through
   pinning without extending timed retention. Up retains normal lease renewal.
   Only Up participates in Phase 1 planning, routing and handoff.
2. RO uses physical scanner progress directly. A just-committed Strong
   write may be ahead of the last writer clock update.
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
   - On a non-source RO, a missing or unusable local View, physical instance removal,
     or readiness budget expiry while the caller is live returns
     `VIEW_CODE_NOT_PRIMARY` — **never** `VIEW_CODE_VIEW_INVALIDATED` — so
     Layer 1-A (`wal.Router`) jumps directly to `sourceWAL` (at most one
     RO wait before source fallback) without canceling sibling QueryNode work.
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

The response carries `mvcc` and `groups`. Each `QueryPlanGroup` owns its
request, optimization inputs, summary and replica routes. Reuse markers in
`client_optimize_info.reused_payloads` let later groups borrow matching
nonempty expression and placeholder bytes from group zero. SN processes those
groups before comparing group zero to the original request. Proxy restores in
forward order, even if all group zero routes will be filtered locally. Empty
payloads without a marker stay empty. Hybrid slots preserve their indices.
Proxy clones each mutable execution request before tuning, including both
branches of a mirror race.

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

The added fields are `GetQueryPlanResponse.groups[i].client_optimize_info` and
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
peers must understand the group envelope before queries resume. The old
field numbers have new message types. Quiesce queries for deployment or
rollback, replace both peers together and discard cached plans before resuming.

## Key packages

- `internal/streamingnode/server/wal/adaptor/{query_plan,analyzer}.go`
- `internal/streamingnode/server/wal/snview/{handler,shard_view,handoff,query_lease}.go`
- `internal/streamingnode/server/wal/snview/candidate/{policy,selection}.go`
- `internal/streamingnode/server/wal/vchannel/queryresource/read_schema.go`
- `internal/streamingnode/server/wal/vchannel/{schema,query_resource_module}.go`
- `internal/streamingnode/server/wal/interceptors/timetick/mvcc/query_mvcc.go`
- `internal/streamingnode/server/wal/interceptors/timetick/timetick_sync_operator.go`

## Physical statistics selection

A `statistics_request` selects the latest Up View independently of a logical
SchemaVersion. It reuses the outer `barrier_mvcc` and serving lease, counts
growing resources before renewing the lease, and returns QN workers in the plan.
The growing count is returned separately in
`GetQueryPlanResponse.groups[i].growing_inline_response.statistics_response`, including
an explicit response for zero rows.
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
