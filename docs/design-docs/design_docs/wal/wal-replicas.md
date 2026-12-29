# WAL replica workflows

Each replica of a PChannel reads the shared WAL independently. The read-write replica (RW) handles appends, Strong queries and RecoveryStorage persistence. A read-only replica (RO) owns a local WAL buffer, a scanner and any QueryRuntime instances its views require. The RW sends ROs its published WALCheckpoint, QueryView signals and replies to persisted TimeTick probes. Each RO derives its query MVCC frontiers from the local WAL scan, including persisted `RecoveryBarrier` records. All replicas have access to the same etcd metadata, objects and WAL for recovery. [Replica state machine](wal-replica-state-machine.md) · [Protocol and timing](wal-replica-protocol.md) · [Truncation and recovery](wal-replica-commit.md)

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

Phase 1 Strong planning and `GetMVCCTimestamp` require the current RW, a matching positive term and open writer admission. Append and Strong planning can wait from A's Seal until B completes its barrier and clients discover it. For non-Strong Phase 1 planning, Proxy orders healthy WAL replicas using `proxy.replicaSelectionPolicy`. The default `latency_weighted` policy samples the first replica by inverse cost, accounting for latency, penalties and in-flight requests. Other policies use round robin for WAL ordering. Once Phase 1 locks `(ShardID, Version, QueryPlanMVCC)`, Phase 2 growing-segment execution (including Strong, pre-first-chunk streaming, and retained requery) uses the same policy across healthy RW and RO replicas of the PChannel with the planning replica (`sourceWAL`) as fallback. An RO that lacks the exact Ready or Up View or cannot cover the plan's MVCC within the RO readiness budget returns `NotPrimary` so failover stays inside the SN branch. The session projection keeps `Channels` writer-only and lists valid RO advertisements in `ReadOnlyChannels`. Producers, consumers and TransformLog keep using the writer.

Each successful watch subscription requests a persisted `RecoveryBarrier` on the
active writer. All replica scanners see this PChannel record, including readers
whose checkpoint follows collection creation. It establishes a common Growing
and Transform baseline. The writer's Summary wakes all Transform subscribers,
and each replica delivers progress to its local query runtimes. A local Create
or Restore can also establish a baseline for that channel. A dropped channel
or missing baseline causes `NotPrimary` during snapshot selection.

The initial [watch](wal-replica-protocol.md#3-watch-snapshots-changes-and-reports)
snapshot advertises `supports_persisted_time_tick_probe`. An RO probes a capable
writer immediately and every half of a positive `common.gracefulTime` (minimum
1 ms). Otherwise it sends no unknown requests to legacy writers. A writer
answers only probes, so a legacy RO receives only snapshots and changes.
Probes carry best-effort per-shard access counts. With grace disabled the RO
checks once per second and sends only when feedback is pending.

With confirmed membership the RW echoes the sequence as `probe_seq` and returns
the durable TimeTick and `has_unconfirmed_writes`. The RO measures freshness
from its own monotonic send time. Each reconnect invalidates outstanding probes
and the freshness sample. Bounded reads require a fresh sample and nonzero
scanner progress. An idle scanner at or beyond the durable prefix may serve
without checking its physical age only when the writer has no completed write
beyond that prefix. Otherwise the scanner's physical lag must fit within grace.
Eventually reads use the local snapshot
independently of the watch. Session, fixed barriers and explicit execution pairs
can wait for missing physical coverage only if the last observed persisted
TimeTick covers their floor. See the [query MVCC rules](../qviews/query/query_plan.md#ro-execution-frontiers).

The WAL portion of a plan (Phase 2 Search/Query, worker-stream pre-first-chunk, and retained requery) uses the same selection policy for healthy `(ServerID, WALReplicaID)` replicas of the PChannel. Layer 1-A `WALReplicaExecutor` uses separate Phase 2 rotation state and falls back directly to `sourceWAL` on RO miss. An RO that lacks the exact Ready or Up View or lags beyond the RO readiness budget (applied only on RO entry, never on RW delegation or `Pin`) returns `NotPrimary` so failover stays inside the SN branch without canceling sibling QN work. In replica mode the physical reader owns each execution scope and pending segment pin. Seal, forced writer drain and in-place promotion or demotion preserve that reader. During forced drain the raw read lookup can still resolve the reader before the manager publishes the role change. Removing or replacing a replica cancels its reader waits and lets `WALReplicaExecutor` fail over to another member (or triggers Layer 2 replan if all WAL members fail). [Query discovery](../qviews/query/replica_discovery.md)

On the read side, `ReplicaQueries` tracks QueryView references by VChannel. Preparing protects the version as soon as its reference is registered. Dropped releases it. Both a cold writer and a promoted RO bind the writer to these references before starting background cleanup. RecoveryStorage consults the oldest local DataVersion in use before deleting segment metadata and checks for outstanding references before removing a dropped VChannel. The VChannel lock serializes reference admission and advancement of the version floor. Segment metadata deletion requires that floor to be durable. Demotion detaches the writer while the reader retains its references and QueryRuntime.

## QueryView confirmation across replicas

A logical view is identified by ShardID and QueryViewVersion. The RW obtains the reporting WALReplicaID from the current watch and matches the report to that view. Duplicate reports are idempotent. The RW coordinates Ready, Up and Down across the current participants. ROs use the same state machine to prepare and drain local resources and report their state. When Coord requests Up and all participants are Ready, the RW persists Up, publishes the target and applies it locally. It reports Up to Coord only after local Up and an Up report from every current RO. This second wait is in memory. A disconnect withdraws the vote until the replacement reports or membership removes the RO. A superseding command cancels the wait.

`Publisher.WithReports` captures the immutable confirmed topology under its mutex and releases the mutex before invoking the conditional catalog commit. The etcd transaction compares both topology and writer term. Membership updates and status collection can proceed while persistence stalls.

For Down, the RW first distributes the drain request. Each participant honors existing leases and operation references. After all have reported Down or safely exited, the RW deletes the durable Up and reports Down. Dropped follows the existing release path. After reconnect or writer change, the RW collects state on the new streams. Changes in membership use the new participant set, with each new member confirming independently. [QueryView state machine](../qviews/query_view_state_machine.md) · [Membership confirmation](wal-replica-protocol.md)

## Runtime costs

In steady state an RO needs neither a mirror of every segment nor a publishable summary. View loading and promotion incur metadata reads, object reads and tail replay. A stalled checkpoint or slow loader retains more local message references. A cooperative handoff can do most recovery work while the old writer is still available. During failover this work contributes to write recovery time.

## Recovery boundaries

| Scenario | Requirement |
| --- | --- |
| A view needs history earlier than the RO buffer floor | In-process references protect memory. Once historical deletes or segment versions have been removed from object storage, rereading metadata cannot recover them. Use the authoritative version and its existing retention window. Report the view as unready if the history is missing. Cross-node summary GC is a separate issue. [Summary retention](summary.md) |
| Checkpoint notifications or new WAL input stop | After disconnect, on reconnect or under buffer pressure, reread the persisted checkpoint to distinguish a missed notification from a stalled publication. A genuine stall still requires memory budgeting and backpressure. A samples the latest durable confirmation retained by its write-ahead buffer and reuses it for retries in the same target term, including on an idle WAL. |
