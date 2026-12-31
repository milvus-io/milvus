# StreamingNode replica selection

## Ownership

Proxy resolves a collection to VChannels and sends GetQueryPlan to a WAL owner.
SN returns one MVCC and up to two descending DataVersion groups covering up to
four distinct ReplicaIDs. Proxy binds the selected route to its actual ShardID,
QueryViewVersion and worker topology for execution and retained reads. On a
retry it prefers the newest surviving version within the selected replica.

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

`candidate.Scan` inspects every shard on the VChannel before rotation or exclusions.
The newest committed generation fences all targets and handoff sources by
schema, LoadInfoVersion and minimum DataVersion. Schema zero is an exact match.
Statistics takes the newest committed schema. A disabled Up lease or recovered
Up in recovery or failed recovery can advance the fence. An unpersisted Up
cannot. Initial scans rotate the sample start once per request.
An eligible Up takes priority. Otherwise `candidate.Snapshot.Wait` watches
membership and every candidate's state, including preparing replicas that
can become Up. Eligible recovery takes precedence over a matching Ready.
Both roles bound the Ready-to-Up wait by the [Phase 1 readiness deadline](query_plan.md#ro-readiness-budget).
RW uses the caller and WAL lifetime for recovery and runtime visibility.
RO shares the same absolute deadline across Ready, recovery, coverage and
visibility. Notifications trigger a rescan without extending the budget.
Local expiry with a live caller returns `ViewNotFound` on RW or `NotPrimary`
on RO. Selection scans only this VChannel and releases the handler mutex
before acquiring shard mutexes.

Under the shard mutex, `InspectCandidate` determines the eligible generation
and snapshots the target, any active handoff source and its target weight.
The adaptor stages pins without renewal. A retirement during acquisition
releases staged references and restarts discovery. It optimizes once, prunes
per group and projects the selected logical segments onto each replica.
`ExcludesRoute` checks the actual QNs after pruning. Rejected routes release
their pins and the next eligible replica can fill the sample. Only emitted
routes renew leases. Both roles record one access against a
uniformly chosen distinct ReplicaID from the final response.

The latest admitted group has priority. If it has fewer than two replicas,
an older legal group can supply alternatives. Active handoff pairs may also
need an older group. The group covering the most pairs wins, with newer data
breaking ties. Only admitted pairs advance their own mirror window ordinal.
If the latest group is empty, the next legal group takes its place.

A complete exclusion returns `ALL_CANDIDATES_EXCLUDED` before recovery waits.
With no eligible recovery, a newer serving schema takes precedence over
ViewNotFound. Caller cancellation and shutdown take precedence throughout.
Physical WAL selection remains independent of QueryView replica selection.
See [client circuit breaker](query_view_circuit_breaker.md).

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
- `internal/streamingnode/server/wal/snview/candidate`: replica ordering, View selection, recovery waits and admission retries.
- `internal/streamingnode/server/wal/adaptor/query_plan*.go`: shared planning, writer MVCC, candidate admission and worker projection.
- `internal/distributed/streaming/query_view.go`: shared owner-routed client access.

Tests cover replica rotation, VChannel/schema isolation, explicit-replica
compatibility, recovery waits, membership changes, cancellation, shard-incarnation
cleanup, actual-plan dispatch, missing-node suppression, session updates and
load-info rechecks. Live failure/recovery validation must be
reported separately from unit/static validation.
