# WAL replica protocol

`StreamingNodeWALReplicaService` exposes five RPCs. Sync exchanges desired topology and observed state. Watch replicates checkpoint and QueryView signals and pushes persisted and confirmed TimeTicks. Preparing, Catchup and Seal coordinate the transfer of write ownership. [Protocol definitions](../../../../pkg/proto/streaming.proto) · [Replica state machine](wal-replica-state-machine.md) · [Replica workflows](wal-replicas.md)

| Workflow | Messages and responsibilities |
| --- | --- |
| Placement and recovery | Coord sends the complete topology over SyncWALReplicas. Each SN reports its local instances and their state. Clients discover serving endpoints through SN sessions. |
| Cold RO startup | Establish a local baseline from etcd and the shared WAL. Read objects as needed for historical queries. |
| Steady state, reconnection or change of source | The RO opens WatchWALReplicaState. Its first response contains the checkpoint and full QueryView signal set. Subsequent responses carry changes or a new TimeTick pair. The RO reports local view state and the released buffer prefix on the same stream. |
| A/7 → B/8 | B requests a durable TimeTick from A in Preparing. Once B observes it locally, B requests Catchup. A drains persistence. B stages recovery from the frozen baseline, then requests Seal. |
| Failover | Once the target writer's session is confirmed lost, Coord selects a successor and broadcasts a new topology. The authorized successor recovers from durable storage and the WAL. |

## 1. Desired topology and observed inventory

**Coord catalog.** Each `streamingcoord-meta/wal-topology/<name>` stores one WALReplicaTopology. A nonempty topology has exactly one desired writer. The other members are ROs. An empty topology closes the channel. Each member ID is bound to a node and survives role changes. A global monotonic allocator supplies topology revisions. Writer terms must also avoid reuse. An RO-only change preserves the writer term. An empty topology retains the revision and highest allocated term and sets the writer ID to zero. The maximum revision across the full set of topologies, including empty targets, identifies that set. An empty set has revision zero. Query membership confirmations and inventory reports leave this revision unchanged. Runtime registrations and reports supply addresses and instance progress. In the same topology transaction Coord writes the channel revision as a decimal string to `streamingcoord-meta/wal-topology-revision/<name>`, including for an empty topology. SNs compare this value during GC. The balancing cooldown can restart after the first recovery Sync because it affects only optional rebalancing.

`MigrateLegacyPChannels` supports metadata migration only during an offline upgrade. Live rolling upgrades that mix legacy and v2 StreamingNodes or legacy and v2 Proxies are out of scope. Coord requires inventory from every live StreamingNode before opening a migrated topology, so it waits until all legacy StreamingNodes exit.

Before recovery, Coord validates the legacy assignments under `streamingcoord-meta/pchannel/`. For each channel it creates an empty topology at revision 1 with the highest term in the current assignment and its history. Both new keys and the deletion of the legacy key commit together, conditioned on the original assignment bytes and the absence of the topology key. Startup retries scan the remaining legacy assignments.

**Full Sync.** Coord broadcasts the complete target to every live SN. After accepting it, each SN reports `observed_revision` and its full local inventory. An instance reports Preparing during an operation, then its actual RO, RW(term) or Closed outcome. A Closed ID remains in the inventory while the target includes it. The SN can omit it once removed and locally drained. Reports for the same revision on the current control stream drive Coord's next placement decision. Clients obtain serving endpoints from SN sessions. [Reconciliation rules](wal-replica-state-machine.md)

**Query membership confirmation.** Suppose A/B/C shrinks to A/C. B may have withdrawn its route while still draining a view. Coord confirms that A/C includes everyone who might still serve only after collecting full inventories covering the target or confirming B's session exit. Each entry in `confirmed_query_memberships` applies to the corresponding PChannel revision and may be sent later within the same full-set revision. Confirmation concerns participants. Individual views report readiness separately. Coord keeps this confirmation outside the persisted topology and reestablishes it when the control connection is rebuilt. The RW can commit new view outcomes only with a valid grant and current membership confirmation.

## 2. WAL routes in SN sessions

`SessionRaw.WALReplicas` lists a node's serving instances as WALAdvertisement entries. The enclosing registration supplies the address, NodeID and lease. A node can advertise at most one instance per PChannel. [SessionRaw](../../../../internal/util/sessionutil/session_util.go)

**WALReplicas.** The list is empty on first registration. An instance advertises RO or RW after opening local admission. On close, it stops admission before withdrawing the route. A positive `writer_term` identifies an RW that can accept Append and Strong requests for that term. An RO omits the field. OpenWALReplicaWatch identifies its source term, so an RO can keep the same advertisement while switching sources. A replica can serve a read addressed to its WALReplicaID across in-place role changes. Strong planning and `GetMVCCTimestamp` require the RW. The SN rewrites its session only when local serving state changes. One serialized publisher handles the entire node, including GoingStop. A PUT checks registration identity and the version it read and preserves the original lease. If the outcome is unknown, reread and retry idempotently. An expired registration must stay expired.

**CChannel.** The active StreamingCoord creates the immutable binding at `streamingcoord-meta/cchannel` in the configured metadata store using put-if-absent. Each streaming client node registers its MetaKV at startup. One background task retries the read with backoff until it succeeds or the node stops. Callers wait for the cached name with their own context. WAL handoff only changes the writer endpoint advertised for that PChannel.

**Client discovery.** Read the SN registration prefix consistently, then watch from the next revision. A PUT replaces that node's entire routing table. Deletion or loss of the original lease withdraws its routes. Stopping makes the node ineligible for new placement. Each PChannel continues to use its published writer until Seal. During overlapping advertisements clients and subscribers select the unique highest writer term for that PChannel. A tie at the highest term has no writable route. Reconcile after a disconnect or compaction. If the client cannot resolve a unique RW, it waits for a refresh. The sealed source rejects requests from a stale client cache. Session watchers distinguish a fresh registration from an update on an existing one. [Session resolver](../../../../internal/util/streamingutil/service/discoverer/session_discoverer.go)

AssignmentDiscover still supplies replication configuration, StreamingVersion, control version and existing error feedback. Its response fields 2 (assignments) and 3 (cchannel) retire from client route discovery. QueryView directory SubscribeReplicas requests carry the current writer term and subscribe to logical query replicas that are Up on the RW. Reject old connections to a replaced instance by ID.

The SN checks the PChannel and physical WALReplicaID. Strong planning requires
a positive writer term. Legacy term-only requests still resolve the writer.
Seal ends directory subscriptions. A replacement instance cannot accept an
old instance's plan by matching only the PChannel.

Both roles compute a Phase 1 readiness deadline on entry. The budget is
`queryView.readWaitTimeTickMultiplier` (default 4) times `proxy.timeTickInterval`,
capped at half the remaining caller deadline. A nonpositive budget allows
immediately ready reads. An eligible Up wins immediately. Without one, an
eligible UpRecovering waits for local recovery under the caller context on
RW and the readiness deadline on RO. Otherwise a matching Ready may wait
for Up. A state change wakes the planner to recheck all candidates. Loss
of the last candidate returns `ViewNotFound`. Ready wait expiry returns
`ViewNotFound` on RW and `NotPrimary` on RO. Caller cancellation takes priority.

RO shares that deadline across Phase 1 view acquisition, scanner coverage
and runtime visibility. RO Phase 2 has its own RPC budget for scope readiness.
When Growing is needed, the scanner must cover the fixed Growing and Transform
pair. The exact version may be Ready or Up. A Ready scope holds a call
reference without renewing a serving lease. Pinning and execution retain the
caller deadline. RW delegation to the shared reader adds no Phase 2 deadline.

The legacy upgrade-only access_mode, Assign/Remove workflow and its dedicated types retire from this design. CollectStatus can continue to provide node metrics.

## 3. Watch snapshots, changes and reports

The serving writer excludes its own `WALReplicaID` from Watch membership. During handoff the desired `writer_replica_id` already names the successor, which keeps receiving checkpoints and QueryView targets from the predecessor. Until membership is confirmed for the serving writer, reports cannot authorize QueryView commits or advance the cleanup floor.

WatchWALReplicaState is a bidirectional stream for one PChannel. The RO opens with an `open` request identifying the writer instance and term it discovered in the session and its own subscriber instance. The RW verifies identity and role. When the endpoint relinquishes write ownership, callbacks and reports on its old streams expire. The first response on every connection is a `snapshot`, followed by `changes` or `time_tick` frames. Only snapshots and changes carry `WALReplicaState`.

| WALReplicaState field | First response | Changes and RO behavior |
| --- | --- | --- |
| checkpoint | Latest durable WALCheckpoint, projected to time_tick and message_id. Omit if none has been published. | Notify after successful persistence. The first value and subsequent values from the same writer can coalesce to the latest position. Use it only to truncate the local buffer. Absence means no change in this batch. |
| query_views | Complete effective signal set for the PChannel, one entry per logical view, including targets still draining. | Both snapshot and changes carry the full QueryViewOfShard for each included view, with meta, control fields, SN resources and QN distribution. meta.state identifies a Preparing target, durable Up, Down or Dropped. An omitted view in a changes frame retains its prior state. |

Each successful subscription asks the TimeTick inspector to persist a PChannel
`RecoveryBarrier`. Concurrent requests can share a sync with pending scoped
barriers. If an earlier append blocks the ACK prefix, the inspector retries at
the next periodic sync. The writer publishes the complete ACK prefix to
QueryMVCC before appending the confirmation to the WAL. Only a successful
append permits WAB delivery and ACK removal. Each scanner establishes the execution
baseline from ordered WAL records independently of watch delivery.

With confirmed membership and a nonzero confirmed tick, the writer sends
`WALReplicaTimeTick(persisted_time_tick, confirmed_time_tick)` immediately
after the snapshot. The same sender periodically samples both values under
one MVCC lock and sends only changes. After each sample the writer recomputes
the interval from `proxy.timeTickInterval` (default 200 ms), with a 100 ms
floor. If half of a positive `common.gracefulTime` is shorter, the writer
uses that half with a 50 ms floor. The final interval is capped at 1 s.
Persisted confirmations advance both frontiers. Volatile confirmations
advance only the logical frontier. Each watch tracks its own last sent pair.

The RO ignores older terms, advances each frontier monotonically within a
term, and clears the pair on disconnect or a new snapshot, including same-term
reconnects. Let `through` be the local scanner prefix. The RO tests
`covered(target) = through >= target || (confirmed_time_tick >= target && through >= persisted_time_tick)`.
A reader waiting for coverage wakes on either scanner progress or a writer
sample change. A sample cannot advance the scanner or release metadata.

| Phase 1 source | Coverage and result |
| --- | --- |
| Strong | Return `NotPrimary` on RO. |
| Eventually | Use the local snapshot without waiting for progress. |
| Session | Require coverage of the search or retrieve guarantee timestamp. |
| Bounded | Use the guarantee if nonzero. Otherwise use the current time minus `common.gracefulTime`, or return `NotPrimary` if grace is disabled. |
| `BarrierMvcc` | Require coverage of the nonzero barrier B. Clip the snapshot at `min(through, B)`. |
| `QueryPlanMvcc` | Wait for physical scanner coverage of `max(G, T)` and preserve the supplied pair. |

Logical coverage selects the local `Buffer.QuerySnapshot`. Only a scalar barrier
clips it. A missing baseline or expired RO budget returns `NotPrimary`.
Shutdown interrupts the wait and caller cancellation is preserved.
The scanner retains Drop tombstones for ten minutes. Once a tombstone is
pruned, a RecoveryBarrier may supply a historical baseline for that channel.
QueryView admission and retirement remain responsible for preventing new
reads of a dropped collection.

Like non-persisted RW TimeTicks, volatile confirmations bypass the WAL's
exclusive-producer fence. During failover, an old writer that has yet to
exit can keep advancing `confirmed_time_tick` without persisting any writes.
Until the RO watch switches terms, `covered(target)` can therefore accept a
target from the new term before the local scanner reads the corresponding
writes. Closing this window would require fencing each idle confirmation
through WAL persistence or a lease check. We accept this window to keep
idle TimeTicks free of additional WAL writes.

The RO reports local state in `view_report` and sends a separate
`WALReplicaShardAccessReport` only for nonempty per-shard counts, checked
once a second. The writer merges counts on its own feedback window.
`buffer_floor` carries `WALReplicaBufferFloor.time_tick`, the inclusive upper
bound of the released prefix. The retained suffix is `(floor, through]`.
Active recovery pins limit how far the floor can advance. Each connection
reports again. Replaced watches lose their votes and floors. Metadata GC
requires a confirmed membership and a floor from every member. The RW uses
their minimum with its local floor and checks the PChannel revision in the
GC transaction. [Tombstone collection](wal-replica-commit.md#recoverystorage-tombstone-collection)

The RW seeds the initial snapshot with durable Up records from its own PChannel catalog. On promotion it drops local Preparing views absent from that catalog. QueryCoord's ViewSync syncer replays outstanding Preparing, unacknowledged Up, Down and Dropped commands when it reconnects. A replayed Preparing or uncommitted Up waits for the required segment assignments before the RW sends Preparing to ROs. The RW captures the signal set and latest checkpoint and registers the subscriber under the same lock. For a slow subscriber, `Publisher` coalesces changes to the latest checkpoint and view targets. The watch worker sends each diff to the RPC goroutine over an unbuffered channel. Withdrawing Preparing requires an explicit Down or Dropped. If the transport or stream disconnects, the RO reconciles from a fresh snapshot on reconnect. Only absence from a **complete snapshot** triggers the RO's existing retirement, lease and reference-drain rules. [Coord recovery](../../../../internal/views/coord/coordview/shard_view_registry.go) · [Syncer retry semantics](../qviews/syncer.md)

An RO restoring an Up from the SN catalog starts in UpRecovering. For in-progress Preparing and Down targets, Coord's durable intent and the RW's synchronization govern the outcome. An RO can start from etcd without an RW. Serving requires a confirmed target, recovered resources and a valid read lease. An unconfirmed view remains in recovery. The RO uses the complete definition supplied by the current writer. After reconnect or source change it drains a local view missing from the snapshot using its saved definition. A repeated Down uses the newly supplied control fields so it can preempt an existing lease. The RW applies replayed commands to its local view and its subscribers. Coord persists a target before sending it. [SN Up records](../../../../internal/metastore/kv/streamingnode/kv_catalog.go) · [Coord publication order](../../../../internal/views/coord/coordview/dirty_view_flush_scheduler.go)

A cold process can recover a durable Up while a Down command is pending. It inherits no local serving lease. The durable Up supplies the recovery baseline. The RW forwards Down when ViewSync replays it, and each replica applies its own lease and reference-drain rules. [Recovery leases](../qviews/query_view_lease.md)

## 4. Confirming Up and Down

`queryView.replicaSyncTimeout` (default `10s`, refreshable) bounds the RW's
wait for RO reports per QueryView command; when Preparing or Up replaces an
existing Up view across schema, load info, or `minimum_handoff_data_version`
changes, `queryView.nonEquivalentReplicaSyncTimeout` (default `30s`,
refreshable) is used instead. Reports from all current members of a confirmed topology
finish the wait early. On timeout the RW logs lagging replica IDs, the view
key and the target state, then proceeds. Nonpositive values skip waiting
for RO reports. A superseding command cancels the current wait.

1. On Preparing, each replica pins its suffix and subscription, loads the durable baseline and verifies schema, ownership and catch-up. Once locally Ready, the RW waits for Ready reports before reporting Ready to Coord. Up also satisfies Ready.
2. On Up, the RW sets one deadline after local preparation and assignment publication complete. Unless Up is already durable, the RW waits for Ready reports before committing Up. It publishes Up and applies it locally, then waits for Up reports before reporting Up to Coord. Both waits share the deadline, including time spent retrying the commit. This gives healthy ROs time to switch to a new version even when the schema is unchanged, as with Truncate. If a lagging RO is warm-promoted before the older view retires, `seed()` fences all durable Up views in `readViews` so planning preserves the same `MinimumHandoffDataVersion` and `LoadInfoVersion` isolation as cold recovery.
3. On Down, the RW forwards the drain target. Each participant honors its own leases and references. After local drain the RW waits for Down or Dropped reports, deletes durable Up and reports Down. Expiry permits deletion while an RO is still draining. A query holding an RO plan beyond `replicaSyncTimeout` may need to retry if a remote QueryNode retires the view. A restarted writer receives outstanding targets from ViewSync.
4. The RO sends the logical view key and local state in WALQueryViewReport. The RW takes WALReplicaID and writer term from the current watch and tracks each view per replica. Only reports valid for the current transition advance confirmation. A repeated Ready counts once. Once the target is Down, a late Ready cannot confirm drain. An RO accepts an asynchronous preparation result only if it still belongs to the current resource reference. [Report matching](../../../../internal/views/coord/coordview/syncer/pending_sync_query_views.go) · [Preparation checks](../../../../internal/streamingnode/server/wal/vchannel/queryresource/manager.go)

If an RO fails to load a given (ShardID, QueryViewVersion), it stays Preparing and retries that version with backoff. Success produces a Ready report on the current watch without a new QueryCoord command. The RW reports its own permanent preparation or assignment failure through ViewSync and publishes Down for that version. An existing Up version continues under its lease.

A promoted reader can reuse its prepared resources for a durable Up. An RO promoted to RW classifies subsequent load failures under RW rules. After demotion, if the new writer still requests a version that failed in the old term, retain its resource reference and restart preparation. This prevents a higher DataVersion from advancing the collection floor first. A late callback from the old attempt cannot advance the new one. Healthy versions retain their leases.

If an RO lacks a required historical baseline, retrying the same input cannot produce Ready. The RW can progress after the report deadline while the RO remains unready. Down or Dropped supersedes the load and a late completion cannot reactivate it. A newly added RO independently recovers a previously published Up while other ready replicas continue serving.

When A/B expands to A/B/C, an existing Ready from B remains valid on the same instance and watch. C must report for itself. On instance replacement, reconnect or writer change, discard superseded watch reports and caches and collect state on the new stream. If reacquiring resources for the same view key invalidates a previous Ready, replace that replica's watch before counting its confirmation again. A repeated unchanged target simply reports current local state. On contraction, wait for drain or confirmed exit under the membership rules above.

When serially processing a report, the RW rechecks the active watch, WALReplicaID, view key and target state. A report queued by the old receive task before replacement must still be discarded when executed afterwards. Replacement takes effect when the RW installs the new watch. Closing the RO socket cannot synchronously revoke a Ready already received by the RW. When reacquiring the same key, first stop local serving admission. A durable Up arriving before local readiness takes the UpRecovering path.

The RW checks membership and reports under `Publisher.mu`. It captures the confirmed topology and releases the mutex before the conditional catalog transaction. After confirmation, CommitReplicaQueryView publishes Up or deletes its durable record in a transaction guarded by the current topology and the writer's catalog term. A topology change requires reconciliation. A writer-term conflict ends catalog writes for that grant. ROs perform local resource and state transitions. [Catalog commit](../../../../internal/metastore/kv/streamingnode/kv_catalog.go) · [Replica confirmation](../../../../internal/streamingnode/server/wal/adaptor/replica_views.go)

A timeout never supplies membership confirmation. Reporting Ready or Up to
Coord can proceed on expiry even during control reconnection. Catalog commits
still wait for confirmed membership and reuse one absolute report deadline
across all retries. Report timeout grants no permission to advance metadata GC.

The checkpoint can advance while a task prepares. The loader retains the references it needs, deduplicates by component and confirms Ready at the required boundary. [Truncation and loading](wal-replica-commit.md)

## 5. Cooperative handoff

Coord uses registrations for liveness and placement eligibility. A live target writer with a missing or Preparing report retains its grant until its current Sync stream reports the outcome for the full revision. Coord records a confirmed writer location from a matching node, replica ID and RW term. A report covering the PChannel revision remains valid for that location across changes to other PChannels. At completion the SN reports the actual outcome. RO means the reader survived and this ID needs a higher term for another grant. Closed ends the ID and redeployment requires a fresh ID and, for a writer, a higher term. Coord acts on definitive results for the current revision first. Registration loss triggers failover. After restart Coord recovers from durable targets and full inventories. [Coord responses and failure cases](wal-replica-state-machine.md)

The new writer can publish a segment before Coord receives its RW report. If DataCoord rejects the request because the channel owner is still unconfirmed, the segment task retries the publication.

| Stage | A/7 (old writer) | B (RO targeting RW/8) |
| --- | --- | --- |
| PreparingWALHandoff(P, 8) | Sample the latest persisted confirmation from the local write-ahead buffer. Return persisted_time_tick on success. Writes and persistence remain open. | Wait for the existing scanner and local buffer to observe that TimeTick before requesting Catchup. |
| WALHandoffCatchup(P, 8) | Pause new external persistence and view commits. Give admitted persistence operations the WAL close grace period to finish. At expiry cancel their I/O and wait for the workers to return. A forced completion returns STREAMING_CODE_HANDOFF_FORCED. Append and Strong remain available. | Keep the reader, isolate stale predecessor callbacks and CAS the catalog writer term to 8 before reading the frozen writer baseline from etcd/S3. Replay the required tail to the writer alone and continue following the existing scanner. |
| Successful Seal | Close Append and Strong admission. Allow accepted writes the same three-second grace period as WAL close, then cancel any remaining writer operations and wait for their return. Keep the local outcome for the target term and return once the writer is drained. Return STREAMING_CODE_HANDOFF_FORCED after a forced drain. The existing Sync worker publishes the new role asynchronously, retries under the current topology and preserves the session lease. | Request SealWALHandoff(P, 8) after staging. Verify the latest topology and source registration. A Seal confirmation from that registration permits its old advertisement to remain while B fences the old backend writer. |
| B activates | Continue local reads as permitted. Discover B/8 and subscribe to its checkpoint and QueryView signals. | Write this term's RecoveryBarrier, observe it through the original scanner and finish recovery. Open writes and persistence and advertise B/8. |

A forced completion acknowledges that phase. A repeats the result for the same target term. B claims the catalog term before reading the published checkpoint and component state. An in-flight transaction from A either committed before the claim and is visible to B, or fails the term predicate. Graceful and forced completions use this same fence. B stages once, replays the suffix on the existing scanner and observes its own RecoveryBarrier before serving. An ordinary RPC timeout leaves the phase unconfirmed.

All three RPCs validate the caller's SN registration, local phase, PChannel and target term. Successful effects are retryable for that term. After accepting Seal, A owns completion of its drain and route update. B retries the pending Seal or verifies its effect. Even if A's old RW advertisement is still visible, completing Seal must not require A to write another TimeTick. When a reply is lost and A is live, B retries the same source. A missing RW route alone cannot prove drain. Loss of A's original session triggers failover. B continues only as a reader until authorized to write. A retains the first successful handoff TimeTick for each target term and replica. Lost Preparing replies and catch-up timeouts reuse that position. On an idle channel the startup RecoveryBarrier supplies the initial durable position. Exclusive writing in the new term relies on backend fencing. Individual backend fence implementations and their verification are outside this PR. The checkpoint serves neither as the handoff cut nor as a writer grant.

For each grant B tracks A's NodeID and original lease along with its confirmed TimeTick, Catchup and Seal. While the registration remains valid, each RPC retries its own stage with backoff. Local catch-up watches the same registration. The shared SN session resolver signals changes and B reads etcd to confirm the original lease disappeared. An RPC timeout, an RO advertisement or a disconnected discovery stream alone cannot establish lease loss. If an earlier successor requested Seal, a live A may already have retired. When A replies ChannelNotExist, B also checks that the same live lease has withdrawn the WAL's writer advertisement. Together these facts establish retirement. Superseding the target or shutting down the node cancels the operation and releases its watch.

| Confirmation held by B | Recovery after loss of A's registration |
| --- | --- |
| Catchup unconfirmed | Pin the local log, claim the catalog term and stage from the resulting etcd/S3 baseline. Complete recovery through the writer barrier after the applicable grace check. |
| Catchup confirmed, Seal unconfirmed | Reuse the drained persistence baseline and staged replay. |
| Seal confirmed | Activate through the normal handoff path without a grace wait. |

Without confirmed Seal, B starts `streaming.walBalancer.nodeLostGracePeriod` once when it confirms loss of the original lease. Recovery overlaps this interval. Before opening a writer on an existing reader, B skips the remaining wait only for a Pulsar backend enforcing exclusive access (`exclusive` or `exclusiveWithFencing`, including fallback to exclusive). Shared Pulsar, other backends and unknown targets wait until the deadline. Skipping the wait never skips the grant and visible-writer checks. Initializing or migrating a checkpoint to format 2 still requires write authority. A cold successor that never identified a predecessor registration opens directly in the first term. In later terms it conservatively starts grace when it first confirms there is no RW advertisement. A cold open without a reader treats the backend as unknown. Both paths recheck the grant and visible writer before activation, even with zero grace.

During promotion, a transient physical writer Open failure such as a busy producer keeps the staged `FrozenSnapshot` and pinned recovery cursor. B retries locally after 200ms, 400ms, 800ms and then every second while the operation remains active. Each attempt reads the latest physical position to account for AlterWAL, applies the corresponding grace check and revalidates the grant and writer. Cancellation, loss of the reader, failed activation, unrecoverable errors, data integrity failures and consumed terms end the attempt. Once the backend opens, a failure during writer initialization returns to reconciliation.

A cold replica reads the checkpoint before opening a physical WAL. With a format 2 checkpoint it opens the backend named by the MessageID and starts the scanner at that same position. If the checkpoint is absent or still at format 1, an RO waits for the writer to publish it. A successor holding the writer grant can initialize or migrate it after the activation checks above. Catalog errors, unsupported formats and physical open failures propagate to reconciliation.

### Concurrent AlterWAL and promotion

The RO opens its logical scanner at the physical position in the durable checkpoint. On an AlterWAL record on the old backend, it continues from the target position in that record and remembers the latest switch TimeTick and target MessageID. This anchor can select the candidate writer even after the buffer releases the switch record at a later checkpoint. The replica watch needs no backend-switch event.

Promotion pins the recovery cursor on the local buffer and writes a RecoveryBarrier on the candidate backend. Bounded writer recovery can finish at that barrier only after the same logical scanner observes a RecoveryBarrier with the expected TimeTick. The buffer can retain the first physical copy even if the writer received the acknowledgement for a later copy. If a newer AlterWAL arrives first, recheck the grant, visible writer and remaining grace for its target before switching writers and writing another barrier. This lets the successor reach the new backend from an old checkpoint when the old writer crashes between logging the switch and publishing the checkpoint. Write admission and the session advertisement still follow the normal term recovery sequence. [AlterWAL](alter-wal.md)

### Successor exit during handoff

If B's SN session exits during A/7 → B/8, Coord selects another writer such as C/9, persists the topology and broadcasts Sync to all live SNs. If Coord also restarts it makes the same decision from durable topology and current sessions. If the target node is still live and only Sync or its reply was lost, Coord resends the same topology and the SN applies it idempotently.

If A/7 can still accept writes, C obtains a catch-up point from A under its grant, catches up, then requests Catchup and Seal. A can reuse an already completed persistence drain. If A has begun Seal and still advertises RW, it completes the drain and route update. A waiting C must resolve the source again and proceed from the observed state. If A already advertises RO after Seal, C recovers from the durable baseline under C/9. A's session can remain live and C needs no Seal reply addressed to B/8. The latest grant fences late requests for earlier terms.

## 6. Acceptance scenarios

| Scenario | Observable outcome |
| --- | --- |
| RW unreachable during cold RO startup | Obtain the recovery position from etcd and start the read-only scanner independently, without writes or persistence tasks. |
| Truncation races with capturing load references, then a load retries | Success leaves no gap and filters repeated input per component. Failure, cancellation and replacement release references. |
| A view requires deletes before the checkpoint | Perform bounded replay from objects for that version. Missing history prevents Ready. |
| DataView published before SN metadata writeback | Prepare using the authoritative first sealed binding. Both old and new views return rows exactly once. |
| Duplicate Ready, Ready after Down or watch replacement | Count each replica once. A Ready cannot confirm Down. Reports from the replaced watch are stale. |
| A Ready RO receives Down without an intervening Up | Report local Down and retain resources. The RW deletes durable Up after local drain and the bounded report wait. Dropped releases resources on all replicas. |
| V1 is Up, RO fails to load V2, RW becomes locally Ready | V1 continues serving. RO retries V2 and reports Ready on success. RW advances V2 when reports arrive or the report deadline expires, subject to confirmed membership for the commit. |
| RO still preparing V2 when RW preparation reaches Unrecoverable | RW reports V2 failure to QueryCoord immediately. RO later cleans up V2 under the retirement target. |
| A member joins, an old member is draining, or RW crashes after persisting Up | New members confirm independently. A live draining member must be accounted for. The new writer can report the durable Up. |
| Queries and writes during handoff | Existing readable views retain their runtime. A rejects the old term after Seal. B opens writes after its barrier. Existing queries receive no duplicate replay. |
| B exits after Catchup, or exits after Seal while Coord restarts | Coord uses sessions to reassign with a higher term and broadcast. All SNs converge idempotently and stale RPCs lose authority. |
| Old writer's QueryView Up/Down metadata commit arrives late | Topology and ownership checks in the catalog transaction prevent it from overwriting the new writer's view. |
