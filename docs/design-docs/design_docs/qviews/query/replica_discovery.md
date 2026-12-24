# StreamingNode replica selection

## Ownership

Proxy resolves a collection to VChannels and sends GetQueryPlan with
`vchannel` and request-local routing constraints to the current WAL owner.
That owner already manages the VChannel's QueryView replicas. It selects a
replica and an eligible locally Up View matching the exact requested schema.
Statistics uses the newest Up View without a read-schema selector.
The planning RPC no longer accepts an explicit ReplicaID. Internal explicit-View
execution continues to use its actual ShardID.

The returned QueryPlan carries the actual ShardID, full QueryViewVersion, paired
MVCC and work nodes. Proxy uses these identities for Phase 2, reduction and
retained requery. Moving selection does not change schema, load/partition,
DataVersion or MVCC semantics. Immediate handoff selects the newest eligible
View. Linear handoff may sample its serving source within the same schema and
LoadInfoVersion, subject to the minimum handoff DataVersion. An exact exclusion
does not end the handoff window. Client retries with `bypass_handoff` skip
sampling and mirror rotation. They prefer the target and may fall back to
the active source if the target is excluded.

A Flush can move rows from growing to sealed during handoff. Statistics
(`StatisticsRequest`) and sealed-only reads (`ignore_growing`) therefore require
the target, even on retry. For these requests, `TargetOnly` prevents
`InspectCandidate` from exposing `HandoffSource` or advancing mirror rotation.
If an exact exclusion or worker admission rejects the target, selection
tries another replica's target and never falls back to the source.

## Local index and selection

SNQueryViewHandler keeps an index from VChannel to its shard handlers, alongside
the existing full ShardID map. Recovery and new shard creation register membership;
final removal unregisters it only if the callback still refers to the same shard
incarnation. Closing the handler clears both indexes. The index contains pointers,
not duplicated View metadata or segment topology.

`QueryViewLB` lists shard identities and a membership notification through
`CandidateStore`. Its default `RoundRobinPolicy` rotates the starting replica
within the VChannel once per UnknownReplicaID request. Internal retries do not advance rotation. An explicit shard lookup
leaves the rotation unchanged. A recovering replica must not hide a
servable replica. When a matching UpRecovering entry requires waiting, state
notifications from every candidate are observed, including a preparing replica
that becomes Up later. Membership notifications also wake requests when another
replica joins or leaves. RW waits use the caller context. RO recovery waits
also have a one-second budget starting at the first wait. Notifications do
not restart it. Expiry with a live caller returns `NotPrimary`, allowing
the next WAL route to serve the request. Selection never scans unrelated collections
and never acquires a shard mutex while holding the handler mutex.

Under the shard mutex, `InspectCandidate` determines the eligible generation
and snapshots the target, any active handoff source and its target weight.
The LB samples the handoff window and applies exact View exclusions.
`PinView` advances pending Down and takes a reference under the same shard
mutex. If the selected View retired after inspection, the LB tries another
replica or refreshes the candidates. Planning runs without either mutex.

The rotation is shared across concurrent requests; it is not a per-request
promise to visit every replica before the client's retry budget expires.
SN checks exact View exclusions during selection. With node exclusions it pins
the candidate until it can check the optimized plan’s actual QN workers. A
rejected plan releases its reference and excludes that exact View for the
rest of the selection. SN tries an eligible handoff peer on the same replica
before moving to another replica. Exclusions
never authorize a fallback to an older data/load generation. A candidate touching
an excluded QN is skipped as a whole, never returned with missing workers.
See [client circuit breaker](query_view_circuit_breaker.md).

The LB skips `excluded_replica_ids` before inspecting a replica. Excluding
all candidates yields `ALL_CANDIDATES_EXCLUDED`. After admission, the LB
checks for another eligible retry target without advancing rotation, sampling
handoff or acquiring another lease. The `hasAlternative` probe preserves
`TargetOnly` and applies both request exclusions and admission rejections.
For target-only requests, only an eligible target on another replica counts.
For other requests, an eligible active source also counts. SN sets
`GetQueryPlanResponse.routing_hints.has_alternative_replica` on success
when an alternative exists and omits `QueryRoutingHints` otherwise.
A false or absent hint suppresses single-attempt QN overload replans (and
determines whether Q4 transient QN errors switch replicas immediately or use
short jittered backoff). A true hint still requires fresh worker admission on
the next optimized plan. Physical WAL replica rotation for Phase 1 non-Strong
and Phase 2 `StreamingWorkNode` execution is handled separately in Layer 1-A
`WALReplicaExecutor` and is independent of `has_alternative_replica`.

## Retry and load intent

Without a usable View, planning reports ViewNotFound. Proxy checks the current
Coordinator load configuration before concluding that the collection is unloaded.
A loaded collection continues planning retries under the caller deadline, with
bounded backoff and shared load checks. No discovery watch is needed to notice
preparation completion or a concurrent release.

Actual Phase 2 failures still cancel and join the whole failed shard attempt
before resetting its partial results. Explicit executor MVCC and BarrierMVCC
survive replanning. Retained requery does not acquire a different plan.

## Lease and retirement

This change removes discovery publication, not the serving-lease protocol.
Pending Down and explicit release control retain their existing behavior.
Already admitted planning and explicit-version execution keep their existing
references and renewal rules; this change adds no hard lifetime limit.
See [QueryView lease](../query_view_lease.md).

## Protocol removal and compatibility

SubscribeReplicas, its creation metadata, stream/subscription messages,
VChannelReplicas, domain watches, local/RPC adapters and resumable clients are
removed. There is no replacement candidate-list protocol. Coordinator replica
management and ViewFeedback remain independent and unchanged.

This feature is unpublished. GetQueryPlanRequest field 2 changes directly from
ShardID to string vchannel; all callers must use the updated protocol. No old
client/server compatibility path is provided.

## Key packages and verification

- `internal/views/queryclient`: owner-routed planning, retries and load checks.
- `internal/streamingnode/server/wal/snview`: replica index, candidate snapshots and serving leases.
- `internal/streamingnode/server/wal/snview/lb`: replica ordering, View selection, recovery waits and admission retries.
- `internal/streamingnode/server/wal/adaptor/query_plan.go`: actual plan identity and MVCC.
- `internal/distributed/streaming/query_view.go`: shared owner-routed client access.

Tests cover replica rotation, VChannel/schema isolation, explicit-replica
compatibility, recovery waits, membership changes, cancellation, shard-incarnation
cleanup, actual-plan dispatch, missing-node suppression, session updates and
load-info rechecks. Live failure/recovery validation must be
reported separately from unit/static validation.
