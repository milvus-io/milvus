# WAL replica state machine and Coord reconciliation

A WALReplicaID identifies one lifetime of a PChannel on one StreamingNode (SN). Coord creates and removes IDs and grants one member the writer term. Each SN owns its resources and reports the outcome of the requested operation. Clients discover endpoints through SN sessions. In the inventory, `PREPARING` means an operation is in progress. `RO`, `RW` and `CLOSED` describe completed outcomes. Only `RW` carries the writer term in effect locally. [Protocol definitions](../../../../pkg/proto/streaming.proto) · [Replica workflows](wal-replicas.md)

## 1. Lifetime of one replica ID

The diagram follows a fixed (PChannel, NodeID, WALReplicaID). An operation on an edge may take time, during which the SN reports Preparing. Opening and Closing describe local resource ownership. RO, RW(t) and Closed are outcomes the SN can report to Coord.

```mermaid
stateDiagram-v2
    state "Opening (first open)" as Opening
    state "RO" as Reader
    state "RW(t)" as Writer
    state "Closing (draining the instance)" as Closing
    state "Closed (end of this ID)" as Closed
    [*] --> Opening : Coord allocates a new ID
    Opening --> Reader : Initial RO open succeeds
    Opening --> Writer : Initial RW open succeeds
    Opening --> Closing : Cold open abandoned or target removed
    Reader --> Writer : Promotion succeeds
    Reader --> Reader : Promotion abandoned with reader intact
    Writer --> Reader : Seal and release writer resources
    Reader --> Closing : Removal or instance failure
    Writer --> Closing : Removal or instance failure
    Closing --> Closed : Stop admission, drain and withdraw route
    Closed --> [*]
```

Resource ownership determines the outcome of a failure. A cold Open owns everything it creates, including any temporary reader. An established RO already owns its scanner, buffer and QueryRuntime. Promote owns only the new write side. Consequently a terminal writer initialization failure can close a new ID, while an existing healthy reader reports RO under its original ID. During a role change the new writer alone receives the recovery replay it needs. Existing QueryRuntime instances continue receiving input from their original scanner. [Open and in-place promotion](../../../../internal/streamingnode/server/wal/adaptor/opener.go) · [Recovery baseline and buffer](wal-replica-commit.md)

| Operation | Preconditions and actions | Completion and retry |
| --- | --- | --- |
| First RO open | The current registration receives the new ID. Read the etcd checkpoint and durable views, open the shared WAL at the safe position, establish the reader and advertise RO. | Report RO when the reader is usable. Views recover individually. Transient read failures leave the instance Opening. Report Closed only after abandoning and cleaning up the attempt. |
| First RW(t) open | Verify the grant. With a predecessor, use a temporary reader to catch up and cooperate. Otherwise recover from durable state. Fence the old writer, finish recovery through the term's RecoveryBarrier, open write admission and advertise RW(t). | Report RW(t) on success. On terminal cold-open failure, drain the write side, close the temporary reader and withdraw any possibly published route before reporting Closed. A previously installed and advertised RO follows the promotion rule below. |
| Promote RO to RW(t) | Keep the established reader, pin a recovery cursor, build writer-side RecoveryStorage and complete handoff or failover before enabling writes. | Report RW(t) on success. On terminal failure stop the new writer's external effects, release temporary resources, confirm the RO advertisement and report RO. The reader retains its ID even if the attempt consumed the term. |
| Demote RW(t) to RO | After accepting the target, continue serving until the successor catches up. Catchup stops new persistence and drains in-flight commits. Seal stops Append and Strong admission, drains writes and releases writer resources. Local reconciliation updates the route independently of the Seal reply. | Report RO when complete. Report Preparing while an RPC has timed out, the drain is incomplete or the advertisement outcome is unknown. Once admission closes, draining must run to completion. |
| Remove or close | Removing the ID, closing the whole PChannel or an independent instance-wide failure transfers cleanup to Closing. Stop admission, drain writer and query references, stop background work and withdraw the route. | Keep the old ID in the inventory as Preparing during cleanup, then enter Closed. Future placement on the same node requires a new ID. |
| Retain the target | The ID, actual role and writer term match. Update QueryView participants after membership changes. | Reuse the WAL. Retry an advertisement I/O failure independently and report the existing role after publication. |

Two events can interrupt any operation. An **instance-wide failure**, such as a fatal error in the shared local scanner, transfers cleanup to Closing from any open phase. A late promotion callback cannot overwrite that result. If only the writer failed, the instance can retain RO once the old term is fenced and the reader is demonstrably healthy. A **process crash** destroys the local state machine. Coord replans on registration loss without requiring a final Closed report. Losing only the Sync stream or replica subscription can leave both registration and instance alive.

## 2. Two IDs in a writer handoff

### Graceful moves and urgent grants

When A is live, eligible and confirmed at its current RW term, Coord moves
the writer to B in two phases. The same rule covers automatic primary-group
failback and manual transfers.

1. Keep A's ID and term. Reuse B's reader or add B as RO, including within
   A's resource group. A matching RO inventory with `query_views_ready=false`
   holds this placement. A true value, or an absent field from an older
   replica-aware SN, permits promotion. Repeated identical plans leave the
   catalog revision unchanged.
2. Grant B the next writer term and keep A as a member. B's matching RW
   report completes the migration. Normal retirement then removes A if it
   belongs to B's group. In different groups A normally remains RO.

Cold startup, registration loss, a definitive RO or Closed writer outcome,
and evacuation of a stopping or frozen writer bypass warm-up and pacing.
A live writer with an unresolved grant still needs a definitive report.
An explicit close and the drain checks for reopening retain their usual rules.

### Automatic pacing

Coord reads the following refreshable settings under `streaming.walBalancer`
on each planning round. Destinations progress independently.

| Setting | Default | Behavior |
| --- | --- | --- |
| `gracefulHandoffMaxConcurrencyPerNode` | `1` | Count a slot from admission through confirmation of RW at the granted term. Zero removes the cap while preserving warm-up. |
| `gracefulHandoffInterval` | `0s` | After RW confirmation, delay new admissions on that target by this interval. Zero allows immediate reuse. |
| `gracefulHandoffWarmupTimeout` | `2m` | Limit the time waiting for a ready RO. Zero disables this deadline. It never revokes a writer grant. |

Deferred channels keep their current writer. Coord excludes an absent target
from reader placement until admission, while other groups can still repair
their readers. If warm-up expires, release the slot, retain A's grant and
retry the channel after the larger of `backoffMaxInterval` and half the
warm-up timeout. Ordinary placement retires an extra same-group reader
and retains an existing cross-group reader. A ready RO at the deadline
can proceed. Manual transfers bypass these admission limits and backoff.

Slots and deadlines are process-local. After restart, unconfirmed multi-member
writer grants count against the destination limit. The balance loop wakes at
the earliest Sync resend, warm-up, interval or backoff deadline. Convergence
stops Sync retries even when a pacing deadline still needs a wakeup.

### Promotion protocol

Suppose A serves RW(7) and B is RO. Coord persists a topology targeting B as RW(8) and retaining A as RO. Each SN can report Preparing upon accepting that topology. A can continue serving writes after accepting the demotion target.

```mermaid
sequenceDiagram
    participant C as Coord
    participant A as A (old writer)
    participant B as B (successor)
    C->>A: Sync target RO
    C->>B: Sync target RW(8)
    B->>A: PreparingWALHandoff(8)
    A-->>B: Return durable handoff TimeTick T
    B->>B: Observe T on the existing scanner
    B->>A: WALHandoffCatchup(8)
    A-->>B: Persistence drained, appends still open
    B->>B: CAS catalog term 7 to 8, stage writer from frozen baseline and follow tail
    B->>A: SealWALHandoff(8)
    A-->>B: Writes drained (including forced completion)
    A-->>C: RO under original ID
    B->>B: Verify grant, fence old WAL writer and observe own barrier
    B-->>C: RW(8) advertised under original ID
```

Coord can receive the final reports in either order. B requires a writer grant, fencing and the recovery barrier. It can proceed independently of A's RO report to Coord. After Catchup, A still admits Append and Strong while new persistence and view commits are frozen. Writes can wait from the start of Seal until clients discover B/8. WAL queries currently use the RW too. Retaining QueryRuntime avoids rebuilding views on role changes. [Handoff RPCs and barrier](wal-replica-protocol.md#5-cooperative-handoff) · [Write admission drain](../../../../internal/streamingnode/server/wal/replica/admission.go)

| Interruption | What A can still do | How B and Coord proceed |
| --- | --- | --- |
| Preparing or waiting for the TimeTick | A retains full RW(7) capability. | B samples A's persisted TimeTick and waits for its scanner to observe it. A returns the same point on a retry for that term. If A's registration disappears, B verifies its grant and takes the failover path. |
| Catchup started, before Seal | Persistence admission is closed and work may still be draining. Appends remain open. | Confirm or retry the same Catchup if its outcome is unknown. If B abandons promotion it reports RO. Coord grants a higher term for the next attempt. A can hand off to that successor or change term locally if reselected. |
| Seal started, reply lost or RO advertisement unconfirmed | Write admission is closed. Outstanding writes and route publication may still be in flight. | A finishes draining and updates the route asynchronously. B retries Seal or verifies retirement on the original lease. A replacement successor C waiting to catch up must resolve the writer again when A's route changes or the wait times out. Stale RPCs cannot change admission for a newer term. |
| A sealed, B's activation unpublished | A can operate only as a reader. | B completes recovery. If the writer exists but the session PUT outcome is unknown, read back that registration, retry publication and report Preparing. If B ultimately abandons the writer, it releases write-side state and reports RO, allowing Coord to grant a higher term. |
| A or B crashes | The lost registration cannot report. A surviving A retains its current drain stage. | If A exits, authorized B takes over from etcd, object storage and the WAL. If B exits, Coord selects a successor using current resource-group placement and raises the term. It cooperates with A if A can still write, or recovers from durable state if A has sealed. If both exit, cold-start newly allocated IDs. |

**Reselecting the old writer.** A serves RW(7) as ID1. Coord has persisted B/8, but B loses its registration before asking A to Seal. If placement selects A again, the durable target changes from B/8 to A/9 while A may still serve RW(7). Under its original ID, A drains persistence, seals the old term, demotes to RO and promotes to RW(9). If already sealed, it can promote directly from RO. With a stable writer target, changing RO membership, repeating Sync or advancing the topology revision preserves the writer term. [Reassignment after writer confirmation](../../../../internal/streamingcoord/server/balancer/topology/controller.go) · [Local term drain](../../../../internal/streamingnode/server/walmanager/replica_sync.go)

**Replacing the successor during Seal.** Once A accepts Seal, it must finish even if B exits. Local in-flight work or idempotent operations under the latest grant can drive completion. If A kept advertising RW while waiting for B, and C required another TimeTick from A, progress would stop. The old writer's lifetime owns the drain. There is no durable handoff phase in etcd. A prolonged registration or storage outage can delay completion, but cannot reopen the old writer. [Catch-up and retry](../../../../internal/streamingnode/server/walmanager/replica_sync.go) · [Persistence and write drains](../../../../internal/streamingnode/server/wal/adaptor/wal_adaptor.go)

## 3. Coord decisions from a full inventory

Coord persists one desired topology per PChannel. On a membership, writer or term change, it allocates a new monotonic revision, uses the previous topology for CAS and broadcasts on success. The SN reports the maximum revision across all PChannels in the batch as `observed_revision`. Each inventory entry contains the PChannel, WALReplicaID and operation result. Only RW reports its actual term. The current registration's control stream supplies the NodeID. For example, if P has revision 2 and Q has revision 11, the outer report carries 11. The term attempted for ID1 on P comes from P's topology. [Revision allocation](../../../../internal/streamingcoord/server/balancer/topology/controller.go) · [Topology CAS](../../../../internal/metastore/kv/streamingcoord/replica_topology.go)

| Target | Report on the current registration, stream and full-set revision | Coord action |
| --- | --- | --- |
| RO or RW(t) | Preparing, or expected ID temporarily absent | Wait and resend the same target. Defer moving a live target writer until its current-revision report confirms RW at the granted term or gives a definitive RO or Closed outcome. Drop reports when the control stream disconnects and obtain a fresh inventory. |
| RO or RW(t) | Matching RO or RW(t) | The member has reached its target. Repeated reports require no etcd write. |
| RW(t) | RO | The reader survived. If reselected, retain its ID and advance term and revision. A different successor also gets a higher term. A final RO report ends the pending promotion attempt. |
| RO or RW(t) | Closed | This ID has ended. If placement is still required, allocate a new ID and revision, even on the same node. Replacing the target writer raises its term. Replacing only a reader preserves it. |
| Remove old ID | The full inventory for this revision still contains it | Wait for drain. Removal completes when the old ID disappears from the inventory or its registration is confirmed gone. A Closed ID still in the target needs only its identity and result in memory until removal. |
| Demote or change term | Final RW with a role or term that contradicts the target | Reconcile the inventory, grant and session. A persistent contradiction indicates an implementation error. An old writer awaiting its peer reports Preparing and may still advertise RW. |

For target `B/ID1, revision=2, term=8`, a report of RW(8) leaves the topology unchanged. If B reports RO, selecting B again yields ID1 at term 9. If B reports Closed, selecting B again yields ID2 at term 9. Both retries allocate a fresh revision. After restart, Coord sends a full Sync from the durable target without recovering previous reports.

**Idempotence.** Reconnecting within one registration, advancing the full-set revision on another channel or changing other members on this channel must preserve the outcome of an already completed promotion for the same ID and term. When a new target supersedes work, serialize local resource ownership by the effective replica, role and grant. Recheck late callbacks and advertisement writes. A freeze, Seal or close already in progress still needs to finish. Closing cannot return to Opening. Keep reporting Closed while the target names the ID so losing its first report cannot reopen it. On an ambiguous topology CAS result, Coord rereads the target before issuing another term or ID.

**Discovery, relocation and membership confirmation.** A serving writer publishes its own term in its session. A move proceeds through `A/B → A/B/C → A/C`. Coord removes the original member after its replacement reaches the target. An explicit channel close persists an empty topology and retains the highest allocated term. All live SNs drain the channel. Before a rapid reopen, require a complete inventory for the empty topology confirming old instances and pending opens have exited, or confirm loss of their registrations. Reopen with fresh IDs and a higher term. This prevents overlapping grants across close and reopen. A live registration with a disconnected control stream can delay reopening that channel. QueryView's `confirmed_query_memberships` requires same-revision inventories from all live SNs and no draining nonmember. Ready, Up and Down have their own confirmations. [Placement](../../../../internal/streamingcoord/server/balancer/topology/topology.go) · [QueryView confirmations](wal-replica-protocol.md#4-confirming-up-and-down)

## 4. Invariants and validation

For one ID, Open may create a whole instance, promotion adds a writer, demotion releases it and close destroys the reader. The final report therefore tells Coord whether it can reuse the ID. A handoff can leave a PChannel temporarily without a writer. Exclusive writes still rely on backend fencing. Preparing covers intermediate states such as a draining writer that still serves requests. These phases need no durable records, and a Preparing report alone gives no estimate of recovery time.

| Failure or race to exercise | Injection and expected observation |
| --- | --- |
| Cold Open and Promote fail at the same writer initialization step | A fresh ID cleans up and reports Closed. An advertised RO keeps its scanner, buffer and QueryRuntime and reports RO. Repeating the same target does not initialize the writer again. |
| Target changes during initial open, promotion or drain | Reuse an installed healthy reader if the ID remains a member. Drain the pending Open if removed. Delay an old advertisement PUT and verify it cannot overwrite the new ID's advertisement. |
| Replies to Preparing, Catchup, Seal or initial publication are lost | Observe persistence, Append and discovery separately. Make B exit after A closes write admission but before its advertisement update succeeds. Restore etcd and verify C can take over without a fresh TimeTick from A. |
| Writer-only or reader-wide failure | After writer cleanup, a healthy reader can report RO. A fatal reader error closes the whole instance. Deliver a stale completion after Closed and verify it cannot restore service or its advertisement. |
| Closed report lost and Coord restarts around topology CAS | The same SN registration reports its full inventory again. Before CAS, the old target drives reconciliation. After CAS, the new target filters stale reports. Each new ID and term receives only one effective grant. |
| Replacement on the same node or immediate reopen after removal | Hold an old query reference through close. Keep the old ID in the draining inventory. Start a new ID after drain or registration loss. Repeated Sync cannot close twice or reopen the old ID. |
| SN re-registers while Coord restarts | A standalone SN restart normally gets a new NodeID. If registrations can reuse a NodeID, verify Coord can distinguish their generations across restart. A numeric NodeID and the new process's empty inventory cannot establish continuity of the old lifetime. [Registration](../../../../internal/util/sessionutil/session_util.go) |
| Persistent failure or frequent full-set revision changes | Back off recoverable errors within one operation and rate-limit replanning after repeated terminal outcomes. A live but blocked node, constantly changing targets or unavailable storage can delay convergence. A timeout alone cannot prove an old writer stopped. |

The SN finishes an accepted Seal under its own lifetime. If advertisement publication fails transiently, it resumes on the next Sync. The successor remembers the source and target term before sending Seal so it can retry the same source after a lost reply. Both endpoints keep only local in-flight progress in memory. After process loss the survivor uses the current grant and sessions. [Handoff implementation](../../../../internal/streamingnode/server/walmanager/replica_handoff.go) · [Lost-reply tests](../../../../internal/streamingnode/server/walmanager/replica_handoff_test.go)

Coord replans from the complete inventory on the current control stream. Stable RO and RW instances retain their IDs. Closed instances require new ones. The WAL balancer's backoff limits repeated terminal replanning. While waiting for one revision to converge, Coord resends full Sync at `streaming.walBalancer.backoffMaxInterval`. Progress reports cannot postpone an already scheduled resend. Cancel resends once roles, terms and removals match. The planner checks that live registrations have confirmed drain before reopening an empty topology. [SN reconciliation](../../../../internal/streamingnode/server/walmanager/replica_sync.go) · [Coord decisions](../../../../internal/streamingcoord/server/balancer/topology/controller.go) · [Replanning tests](../../../../internal/streamingcoord/server/balancer/topology/controller_test.go)
