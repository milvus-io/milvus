# WAL replica workflows

Each replica of a PChannel reads the shared WAL independently. The read-write replica (RW) handles appends, Strong queries and RecoveryStorage persistence. A read-only replica (RO) owns a local WAL buffer, a scanner and any QueryRuntime instances its views require. The RW sends ROs its published WALCheckpoint, QueryView signals and the persisted and confirmed TimeTicks. Each RO derives its query MVCC frontiers from the local WAL scan, including persisted `RecoveryBarrier` records. All replicas have access to the same etcd metadata, objects and WAL for recovery. [Replica state machine](wal-replica-state-machine.md) · [Protocol and timing](wal-replica-protocol.md) · [Truncation and recovery](wal-replica-commit.md)

| Workflow | Inputs and completion conditions |
| --- | --- |
| Placement | Coord places one replica in each StreamingNode (SN) resource group and prefers `streaming.primaryResourceGroup` for the writer. It persists the desired topology, broadcasts it to all live SNs, and resends it after restart or while convergence is pending. Each SN publishes the routes it can serve. |
| Cold RO startup | Wait for the writer's format-2 checkpoint, read the PChannel's persisted Up views from etcd and rebuild the buffer with a scanner opened at the safe MessageID. Load query metadata and objects for each view version and replay its missing tail. A persisted Up enters UpRecovering until local resources, catch-up and lease requirements are satisfied. Once a writer is available, reconcile the checkpoint and QueryView targets with it. |
| Steady state | The RO buffers ordered WAL input and dispatches it to registered readers. The checkpoint persisted by the RW advances the buffer's release boundary. A new view loads the schemas, segment metadata, files and historical transforms it needs. |
| Cold RW startup or failover | The target writer claims the catalog term, recovers component metadata from the catalog and restores the summary from S3. A new channel publishes its initial barrier. On format-1 migration, the writer converts the legacy components and replays the shared WAL from the retained inclusive seek. It waits for the first confirmed format-2 checkpoint before admitting appends. On ordinary restart it replays from the published checkpoint. The writer opens and advertises after backend fencing and observation of this term's RecoveryBarrier. Promotion requires a writer grant. |
| Cooperative handoff | B samples the latest durable TimeTick from A. When its existing scanner observes that point, B asks A to pause and drain persistence. B claims the catalog term, rebuilds writer state and catches up while A still accepts appends. A then stops writes, acknowledges Seal after drain and reconciles its Session advertisement asynchronously. B verifies its grant, fences the backend, observes its own barrier, opens write admission and advertises. |

When the desired writer loses its registration and the policy selects a node without a current RO or RW report for this channel, Coord first looks for a ready RO among eligible members of the current topology. It prefers the policy target's resource group, then the lowest replica count, then the lowest NodeID. Without a ready RO it keeps the policy target. Explicit transfer requests retain their destinations. A disconnected Sync stream alone cannot trigger this preference.

For example, if the primary group has only a newly registered node and the secondary group has a ready RO, the same topology promotes that RO and places a new RO in the primary group. Once the successor reports RW at the granted term, normal policy can transfer ownership back to the primary group through cooperative handoff.

If the successor exits mid-handoff, Coord uses SN sessions to select a writer, persists a higher-term topology and broadcasts Sync. Each SN converges on the latest target. The protocol relies on the underlying WAL fence to isolate the previous writer. [Successor failure](wal-replica-protocol.md#successor-exit-during-handoff)

On a graceful node stop, the SN publishes Stopping and continues serving its advertised replicas. Coord removes it from placement candidates and includes its live registration in Sync. Each writer keeps serving until its own Seal. After the final local replica retires the SN closes its services and revokes the registration. If evacuation has not finished by `common.gracefulStopTimeout`, local shutdown takes over. A last SN with active replicas observes the same deadline even when no successor exists.

If a reopen follows an explicit channel close, Coord first confirms that all live SNs have accepted the full Sync containing the empty topology and drained all instances and pending opens for that channel. It then allocates fresh IDs and a higher term. Other PChannels can converge independently. [Close and reopen](wal-replica-state-machine.md)

## The outer WAL lifetime

The original `walLifetime` orders assignments by term and availability and closes and reopens the entire WAL on a term change. Replica-aware WALManager reconciliation and admission preserve one read side per local PChannel and WALReplicaID. Moving to another node creates a new ID. The local lifetime serializes role changes on the same instance. Topology revisions discard stale targets. A repeated Sync or handoff for the same target reuses completed work. [WAL lifetime](../../../../internal/streamingnode/server/walmanager/wal_lifetime.go) · [Request admission](../../../../internal/streamingnode/server/walmanager/manager_impl.go)

| Transition | Resource ownership and actions |
| --- | --- |
| New ID → RO or RW | Create the scanner, transaction assembler, buffer and query resource manager. Follow the corresponding cold-start sequence above. |
| RO → RW | Keep the reader, QueryRuntime and in-flight queries. After Catchup, build writer-side RecoveryStorage from the stable baseline and replay the uncovered buffer tail only to the writer. Existing views receive each live event once from the original scanner. |
| RW → RO | Catchup drains persistence. Seal closes Append and Strong admission and drains in-flight writes. If the replica remains a member, update its session entry to RO. Release writer-only state after relinquishing write ownership. The buffer has stayed active throughout the RW term, so the scanner, QueryRuntime and query references continue to work. |
| RO or RW → Closed | On removal or replacement by a new ID, stop admission, withdraw the route and complete the old writer's handoff or fencing obligations. Cancel subscriptions, stop background work, drain references and close the instance. Report Closed while the target still names the ID. Omit it from the inventory once removed and drained. |

## Query execution on a physical WAL replica

Phase 1 Strong planning and `GetMVCCTimestamp` require the current RW, a matching
positive term and open writer admission. An RO can plan non-Strong reads against
a local Up view matching the requested schema. The plan binds the actual
ShardID, QueryViewVersion and Growing and Transform MVCC pair.

Each successful watch subscription requests a persisted `RecoveryBarrier` on the
active writer. All replica scanners see this PChannel record, including readers
whose checkpoint follows collection creation. It establishes a common Growing
and Transform baseline. The writer's Summary wakes all Transform subscribers,
and each replica delivers progress to its local query runtimes. A local Create
or Restore can also establish a baseline for that channel. A dropped channel
or missing baseline causes `NotPrimary` during snapshot selection.

After the [watch](wal-replica-protocol.md#3-watch-snapshots-changes-and-reports)
snapshot, the RW pushes `WALReplicaTimeTick(persisted_time_tick, confirmed_time_tick)`
whenever periodic sampling detects a change. Idle confirmations can advance
the second value without a physical WAL append. The RO clears both values on
disconnect or a fresh snapshot. The RO sends per-shard counts separately in
nonempty `WALReplicaShardAccessReport` frames.

For slow subscribers, `Publisher` coalesces checkpoint and view changes to
the latest state. The watch worker hands diffs to the RPC goroutine over
an unbuffered channel. After a stream or transport disconnect, the RO
reconciles from a fresh snapshot.

For Bounded, Session and scalar barriers, `covered(target)` holds when the
scanner has reached the target, or the writer has confirmed the target and
the scanner has reached the writer's persisted prefix. The first condition
also works during a watch outage. Bounded uses the request guarantee or,
if absent, the current time minus a positive `common.gracefulTime`. Session
uses the request guarantee. Only scalar barriers clip the local snapshot.
Eventually needs no coverage wait. Explicit Growing and Transform pairs
require physical scanner progress through both timestamps.

On RW and RO, Phase 1 uses an eligible Up immediately. If only a matching
Ready is available, the planner can wait for Up. The budget is
`queryView.readWaitTimeTickMultiplier` (default 4) times `proxy.timeTickInterval`,
capped at half the remaining caller deadline. Nonpositive values disable
this wait. Expiry returns `ViewNotFound` on RW and `NotPrimary` on RO.
RO shares one RPC deadline across readiness stages. RW recovery retains
the caller's deadline.

Phase 2 can execute an existing plan, including a Strong plan, on a physical
replica with the exact Ready or Up view and sufficient local visibility.
The reader owns the scope and segment pins across Seal and in-place role
changes. A Ready scope holds a call reference without renewing a serving
lease. Removing the replica cancels its pending waits. See the
[readiness rules](wal-replica-protocol.md#2-wal-routes-in-sn-sessions).

On the read side, `ReplicaQueries` tracks QueryView references by VChannel. Preparing protects the version as soon as its reference is registered. Dropped releases it. Both a cold writer and a promoted RO bind the writer to these references before starting background cleanup. RecoveryStorage consults the oldest local DataVersion in use before deleting segment metadata and checks for outstanding references before removing a dropped VChannel. The VChannel lock serializes reference admission and advancement of the version floor. Segment metadata deletion requires that floor to be durable. Demotion detaches the writer while the reader retains its references and QueryRuntime.

## QueryView confirmation across replicas

The RW matches reports by active watch, ShardID and QueryViewVersion.
`queryView.replicaSyncTimeout` (default `10s`) bounds RO report waits per
command; for Preparing and Up that replace an existing Up view across schema,
load info, or `minimum_handoff_data_version` changes (such as Truncate, Import,
or DropPartition), `queryView.nonEquivalentReplicaSyncTimeout` (default `30s`)
provides an independent longer wait budget. Nonpositive values skip these waits.

- Preparing waits for RO Ready reports after local preparation, then the RW reports Ready to Coord.
- Up starts one deadline after local preparation and assignment publication complete, shared by the Ready reports before committing Up and the Up reports after publication and local activation. The RW reports Up to Coord when current ROs acknowledge Up or the remaining budget expires. Healthy ROs can switch versions before Coord observes a same-schema change such as Truncate. On warm promotion of a lagging RO, `seed()` fences durable Up records in `readViews` so planning enforces the same `MinimumHandoffDataVersion` and `LoadInfoVersion` isolation as cold recovery (equivalent Flush views remain servable while non-equivalent views wait for the newer committed Up).
- Down drains local leases and references, then waits for RO Down or Dropped reports before deleting durable Up. On timeout the RW may proceed while an RO still drains. A query holding an RO plan longer than `replicaSyncTimeout` may need to retry if a remote QueryNode retires the view.

`Publisher.WithReports` always captures a confirmed topology under its
mutex for a catalog commit. It releases the mutex before the transaction,
which checks both topology and writer term. Retries reuse the original
deadline. Metadata GC still requires a confirmed revision and a `buffer_floor`
from every current RO. `WALReplicaBufferFloor.time_tick` is the inclusive
upper bound of the released prefix. Each RO retains `(floor, through]`,
with active recovery pins limiting floor advancement.
[Membership confirmation](wal-replica-protocol.md#4-confirming-up-and-down)

## Runtime costs

In steady state an RO needs neither a mirror of every segment nor a publishable summary. View loading and promotion incur metadata reads, object reads and tail replay. A stalled checkpoint or slow loader retains more local message references. A cooperative handoff can do most recovery work while the old writer is still available. During failover this work contributes to write recovery time.

## Recovery boundaries

| Scenario | Requirement |
| --- | --- |
| A view needs history earlier than the RO buffer floor | In-process references protect memory. Once historical deletes or segment versions have been removed from object storage, rereading metadata cannot recover them. Use the authoritative version and its existing retention window. Report the view as unready if the history is missing. Cross-node summary GC is a separate issue. [Summary retention](summary.md) |
| Checkpoint notifications or new WAL input stop | After disconnect, on reconnect or under buffer pressure, reread the persisted checkpoint to distinguish a missed notification from a stalled publication. A genuine stall still requires memory budgeting and backpressure. A samples the latest durable confirmation retained by its write-ahead buffer and reuses it for retries in the same target term, including on an idle WAL. |
