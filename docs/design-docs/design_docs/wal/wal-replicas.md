# WAL replica workflows

Each replica of a PChannel reads the shared WAL independently. The read-write replica (RW) handles appends, Strong queries and RecoveryStorage persistence. A read-only replica (RO) owns a local WAL buffer, a scanner and any QueryRuntime instances its views require. The RW sends ROs its published WALCheckpoint, query MVCC frontiers and QueryView signals. All replicas have access to the same etcd metadata, objects and WAL for recovery. [Replica state machine](wal-replica-state-machine.md) · [Protocol and timing](wal-replica-protocol.md) · [Truncation and recovery](wal-replica-commit.md)

| Workflow | Inputs and completion conditions |
| --- | --- |
| Placement | Coord places one replica in each StreamingNode (SN) resource group and prefers `streaming.primaryResourceGroup` for the writer. It persists the desired topology, broadcasts it to all live SNs, and resends it after restart or while convergence is pending. Each SN publishes the routes it can serve. |
| Cold RO startup | Wait for the writer's format-2 checkpoint, read the PChannel's persisted Up views from etcd and rebuild the buffer with a scanner opened at the safe MessageID. Load query metadata and objects for each view version and replay its missing tail. A persisted Up enters UpRecovering until local resources, catch-up and lease requirements are satisfied. Once a writer is available, reconcile the checkpoint and QueryView targets with it. |
| Steady state | The RO buffers ordered WAL input and dispatches it to registered readers. The checkpoint persisted by the RW advances the buffer's release boundary. A new view loads the schemas, segment metadata, files and historical transforms it needs. |
| Cold RW startup or failover | The target writer claims the catalog term, recovers component metadata from the catalog and restores the summary from S3. A new channel publishes its initial barrier. On format-1 migration, the writer converts the legacy components and replays the shared WAL from the retained inclusive seek. It waits for the first confirmed format-2 checkpoint before admitting appends. On ordinary restart it replays from the published checkpoint. The writer opens and advertises after backend fencing and observation of this term's RecoveryBarrier. Promotion requires a writer grant. |
| Cooperative handoff | B samples the latest durable TimeTick from A. When its existing scanner observes that point, B asks A to pause and drain persistence. B claims the catalog term, rebuilds writer state and catches up while A still accepts appends. A then stops writes, acknowledges Seal after drain and reconciles its Session advertisement asynchronously. B verifies its grant, fences the backend, observes its own barrier, opens write admission and advertises. |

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

Strong planning and `GetMVCCTimestamp` require the current RW, a matching positive term and open writer admission. Append and Strong can wait from A's Seal until B completes its barrier and clients discover it. Non-Strong planning shares traffic equally among healthy WAL replicas. The session projection keeps `Channels` writer-only and lists valid RO advertisements in `ReadOnlyChannels`. Producers, consumers and TransformLog keep using the writer.

The initial replica watch snapshot and checkpoint updates carry the writer's atomic `mvcc_through` and `vchannel_mvcc`. ROs combine this baseline with ordered scanner observations under the [query MVCC rules](../qviews/query/query_plan.md#ro-execution-frontiers). A lagging reader waits for its own complete prefix. An older RW may omit the fields. Until local creation, restore or recovery proves the baseline, the reader returns `NotPrimary` for snapshot selection and Proxy tries another replica.

The RW also sends `(empty_after, empty_through]` on the watch. Every sync with data persists a confirmation. An idle heartbeat can therefore extend the confirmed prefix beyond the latest persisted confirmation without adding a WAL record. The writer advances this proof after successful delivery, including persisted scoped barriers and AlterWAL boundaries. An RO can use it for query waits once its scanner reaches `empty_after`. Handoff, recovery and buffer release still use the physical prefix.

A proven interval survives a same-term reconnect. Loss of Coord confirmation
suspends publication. Reconfirmation refreshes the interval for active readers.
An RO watches for a higher advertised writer term and reconnects. A higher-term
snapshot, a scanned RecoveryBarrier or contradictory WAL input invalidates
unverified coverage. Idle heartbeats bypass backend append fencing. During an
asymmetric partition, an old writer that still sees confirmed membership can
send proofs until the reader observes evidence of the change.

The WAL portion of a plan, including streaming RPCs and retained requery, stays on the same (ServerID, WALReplicaID). In replica mode the physical reader owns each execution scope and pending segment pin. Seal, forced writer drain and in-place promotion or demotion preserve that reader. During forced drain the raw read lookup can still resolve the reader before the manager publishes the role change. Removing or replacing the replica cancels reader waits and invalidates the route. [Query discovery](../qviews/query/replica_discovery.md)

On the read side, `ReplicaQueries` tracks QueryView references by VChannel. Preparing protects the version as soon as its reference is registered. Dropped releases it. Both a cold writer and a promoted RO bind the writer to these references before starting background cleanup. RecoveryStorage consults the oldest local DataVersion in use before deleting segment metadata and checks for outstanding references before removing a dropped VChannel. The VChannel lock serializes reference admission and advancement of the version floor. Segment metadata deletion requires that floor to be durable. Demotion detaches the writer while the reader retains its references and QueryRuntime.

## QueryView confirmation across replicas

A logical view is identified by ShardID and QueryViewVersion. The RW obtains the reporting WALReplicaID from the current watch and matches the report to that view. Duplicate reports are idempotent. The RW coordinates Ready and Down across the current participants. ROs use the same state machine to prepare and drain local resources and report their state. When Coord requests Up and all participants are Ready, the RW persists Up, synchronizes it to the replicas and reports it to Coord. For Down, the RW first distributes the drain request. Each participant honors existing leases and operation references. After all have reported Down or safely exited, the RW deletes the durable Up and reports Down. Dropped follows the existing release path. After reconnect or writer change, the RW collects state on the new streams. Changes in membership use the new participant set, with each new member confirming independently. [QueryView state machine](../qviews/query_view_state_machine.md) · [Membership confirmation](wal-replica-protocol.md)

## Runtime costs

In steady state an RO needs neither a mirror of every segment nor a publishable summary. View loading and promotion incur metadata reads, object reads and tail replay. A stalled checkpoint or slow loader retains more local message references. A cooperative handoff can do most recovery work while the old writer is still available. During failover this work contributes to write recovery time.

## Recovery boundaries

| Scenario | Requirement |
| --- | --- |
| A view needs history earlier than the RO buffer floor | In-process references protect memory. Once historical deletes or segment versions have been removed from object storage, rereading metadata cannot recover them. Use the authoritative version and its existing retention window. Report the view as unready if the history is missing. Cross-node summary GC is a separate issue. [Summary retention](summary.md) |
| Checkpoint notifications or new WAL input stop | After disconnect, on reconnect or under buffer pressure, reread the persisted checkpoint to distinguish a missed notification from a stalled publication. A genuine stall still requires memory budgeting and backpressure. A samples the latest durable confirmation retained by its write-ahead buffer and reuses it for retries in the same target term, including on an idle WAL. |
