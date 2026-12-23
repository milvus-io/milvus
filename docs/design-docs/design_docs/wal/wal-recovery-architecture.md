# WAL Recovery Architecture

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

RecoveryStorage restores and persists the WAL-derived state owned by one
StreamingNode PChannel. Its persistence scope is object storage plus recovery
metadata in etcd. QueryView and QueryRuntime consume recovered state, but do not
participate in the checkpoint protocol.

This document is the entry point for the WAL recovery design. Detailed rules
are split by responsibility:

- [Checkpoint And Snapshot Persistence](checkpoint-persistence.md)
- [Message Workflow](message-workflow.md)
- [WAL Message Ack Design](message_ack.md)
- [Recovery Tail Controller](recovery-tail-controller.md)
- [VChannel Recovery Module](vchannel_view_module.md)
- [Segment View Component](segment_view_module.md)
- [L0 Materializer](l0_materializer.md)
- [TransformLog Subscription Adaptor](transform_log.md)
- [WALSummary](summary.md)
- [Broadcast Ack Module](broadcast_ack_module.md)
- [StreamingNode VChannel WAL Input View](streamingnode_vchannel_wal_view.md)

**Current runtime:** [WAL L0 Materializer](l0_materializer.md) retains Delete
handles for legacy query recovery. The [Summary consumer](summary_l0_materializer.md)
is retained as an unwired alternative; QueryView resource preparation and
execution already use the summary-backed subscription adaptor independently of
L0 materialization. The two L0 implementations are not run together.

## 1. Goals

RecoveryStorage has three responsibilities:

1. replay WAL messages into recoverable VChannel-owned state;
2. publish one global checkpoint whose preceding WAL prefix is fully durable;
3. bound the logical bytes between the published checkpoint and the WAL tail.

Data layout is not a RecoveryStorage responsibility. Forced persistence may
create small or scattered objects. A future log Defrag subsystem will coalesce
those objects without changing the recovery checkpoint protocol.

## 2. Runtime Components

```text
RecoveryStorage
  +-- background persistence task (publishes the global checkpoint)
  +-- messageack.Tracker
  +-- WALSummary (chunks, manifests, independent backlog and LastAcked)
  +-- RecoveryTailController
  +-- PChannelRecoveryManager
  |     +-- VChannelRecoveryModule*
  |           +-- VChannelView
  |           +-- SegmentView*
  |           +-- L0Materializer
  +-- BroadcastAck
```

There is no generic top-level recovery-module interface. The PChannel manager,
BroadcastAck, SegmentView, and L0Materializer keep separate APIs because their
ownership and completion conditions differ.

Asynchronous data recovery tasks share the process-level NodeScheduler, which owns
execution concurrency and delayed retries. Each RecoveryStorage keeps a scoped
task tracker only to cancel and wait for its own tasks during shutdown; it has
no per-PChannel concurrency limit or separate pending queue. Scheduling fairness
between PChannels is future work in NodeScheduler. The scoped tracker forwards
submission priority and `PriorityTaskHandle.SetPriority` to the shared executor;
this does not interrupt running work or advance delayed retries. NodeScheduler
provides task-level starvation protection within cumulative worker limits,
not PChannel shares. QueryView release uses priority 5, build/ready the immutable View priority
(default 0; shared build uses the maximum pending dependency priority),
and ordinary data work -5 (promoted to 5 under recovery-tail pressure).
Broadcast ACKs run in independent retry goroutines. Each VChannel and the
CChannel preserve FIFO order. Ordinary PChannel-wide tasks wait for earlier
consuming ACKs and gate later ACKs on that PChannel.
[ForcePromote](broadcast_ack_module.md#3-wal-observation-order) instead registers
unfinished earlier replicated copies in WAL order through the batch
`Observe` RPC before its own consuming ACK. Each RPC retains a handle for
every included copy to prevent checkpoint advancement. Retries resume
at the failed batch. Poisoned predecessors and previous promotions block
promotion. Earlier PChannel-wide gates still apply to later ordinary copies.
The coordinator uses ACK positions and
`observed_checkpoints` to validate the recovery DAG before supplementing
missing copies. All pre-promotion tasks must reach durable TOMBSTONE before
the final promotion callback. Rolling upgrades fail closed because older
coordinators return `Unimplemented` for `Observe` without consuming any
copy. Upgrade coordinators first, including failover targets, to keep
ForcePromote available. Delay coordinator downgrades until unfinished tasks
with `observed_checkpoints` or `Ignore=true` reach durable TOMBSTONE.
BARRIER holds later in-scope L1/L0 persistence until the local consuming ACK succeeds.

No production DDL registers a business AckOnce callback. CommitImport exposes
durable business-channel ACK positions through the broadcaster until AckAll
persists the fences in `ImportJob.TransformCommitTimeticks` and the task
reaches durable TOMBSTONE. TruncateCollection uses SYNC_UP. Compaction queries
the broadcaster for active truncates by collection ID. Each BroadcastID stays
indexed until its own TOMBSTONE is durable, including after recovery and when
truncates overlap.
See [Broadcast ACK ordering modes](broadcast_ack_mode.md).
Standalone QueryView notifications use independent goroutines.
See the
[NodeScheduler contract](../../../../pkg/util/nodescheduler/README.md).

## 3. One Global Checkpoint

A PChannel has exactly one global recovery checkpoint:

```text
Candidate = Tracker.CheckpointThrough(WALSummary.LastAcked())
Checkpoint = published candidate with all required component snapshots durable
```

The checkpoint's WAL position consists of:

- `MessageID`, using the message's `LastConfirmedMessageID`;
- `TimeTick`, using the message's unique PChannel-order TimeTick.

PChannel control state such as replication configuration and AlterWAL state
is embedded in the checkpoint itself (fields `replicate_config`,
`replicate_checkpoint`, `alter_wal_state`) and stored atomically with it.
Control may contain newer state than the global replay position, just like
Segment snapshots. Recovery must preserve or reconstruct the latest state and
make repeated control effects idempotent. The embedded
`control_checkpoint_time_tick` preserves Control's own applied frontier;
see [checkpoint control state](checkpoint-persistence.md#7-pchannel-control-state).

The checkpoint is the only:

- WAL replay start position;
- WAL truncation position;
- published recovery progress returned by `GetCheckpoint`;
- starting point for recovery-tail byte accounting.

There is no Meta checkpoint, Data checkpoint, DataBarrier, or recovery mode.
`Metrics().RecoveryTimeTick` currently reports Tracker completion, which can be
ahead of Summary confirmation and published progress. There is no periodic
DataCoord VChannel checkpoint reporter. Streaming Flush completes through
consuming-side acknowledgements, independently of global checkpoint publication.

## 4. Component Snapshot Checkpoints

Component snapshots may be ahead of the global checkpoint because work for
later messages can complete while an earlier message remains blocked. Every
component snapshot therefore records a `checkpoint_time_tick`.

This is a component snapshot checkpoint, not another WAL checkpoint:

- it never starts a scanner;
- it never truncates WAL;
- it does not divide recovery into phases;
- it is only a replay-idempotency boundary for that component.

A component `checkpoint_time_tick` is a continuous prefix of messages relevant
to that component. A component must not advance it from 100 to 102 while its
work for 101 is incomplete, even if the work for 102 completed first.

## 5. Recovery Startup

RW startup is one logical replay:

```text
open the checkpoint physical WAL
  -> claim the catalog writer term, read the checkpoint and append RecoveryBarrier
  -> load component snapshots and restore Summary plus L0 materialization cursors
  -> open the first physical scanner from the checkpoint
  -> observe messages with complete semantics
  -> on AlterWAL, RecoveryStorage opens the target writer, writes a new barrier,
     and continues the same recovery after the target anchor
  -> reach the current leg's RecoveryBarrier and capture the write-path snapshot
  -> construct autowalimpls from the recovered writers and initialize WAB
  -> pause raw input while initializing the write path
  -> resume the same scanner through WriteAheadBuffer
```

RecoveryBarrier is a writer fence and startup catch-up marker. It never
switches component observation behavior. Recovery and ordinary reads share the
same scanner constructor, ordering, transaction assembly, source switching, and
shutdown paths. Recovery supplies an optional startup boundary and pauses at cross-backend
AlterWAL records. Physical scanner legs change only after that ordered boundary;
RecoveryStorage retains all component state and pending completion handles.
The final leg receives its WAB only after bounded recovery succeeds.

The startup boundary matches a RecoveryBarrier with the exact expected TimeTick.
A backend retry can persist the same barrier under more than one MessageID.
Earlier barriers and TimeTicks cannot trigger the handoff. Before delivering the
boundary, the scanner takes an independent snapshot of unfinished transaction
builders, including their body slices. The live scanner retains its original
TxnBuffer, reorder buffer, and pending queue. A BeginTxn or transaction body
before the barrier can therefore be completed by CommitTxn or RollbackTxn after
it; live transaction assembly cannot mutate the write-path startup snapshot.

After write-path initialization, the scanner reads WAB exclusively after the
barrier TimeTick. The WAB is created after bounded recovery and seeded by that exact final barrier, so this also works
when it contains no later messages: creating the reader needs no additional
persisted TimeTick. Startup does not wait for TimeTickInspector registration.
The final barrier is delivered once; live handoff reuses the final scanner.

The sync operator publishes QueryMVCC from the complete ACK prefix before
appending its confirmation to WAL and WAB. The acknowledged data is already
durable; queries still wait for runtime consumption to reach their granted
Growing/Transform targets. Consequently WAL and WAB consumers cannot dispatch a
Flush and expose its new DataView/QueryView before the corresponding query
frontiers are published. RecoveryStorage adds no per-message publication wait.
MVCCManager remains owned by WAL initialization. After bounded recovery, the
opener registers recovered live channels at the opening fence before append
admission and live replay resume.

WAB protects the live suffix from construction onward. RecoveryStorage marks
only the complete prefix it has observed and dispatched as evictable, after each
confirmation. Actual eviction retains the original capacity/TTL policy.
This includes volatile scoped MVCCBarriers, which remain pending until consumed
and cannot be replaced by ordinary TimeTicks. Capacity/keepalive do not evict
unconsumed records, so startup handoff and live recovery tailing cannot lose
this suffix. Current WAB occupancy drives producer backpressure directly.

The latest durable confirmation is retained independently of queue eviction.
Consumed volatile barriers after it follow the ordinary cache policy rather than
waiting for another durable confirmation. Readers at or beyond that confirmation
can rejoin the remaining queue or receive latest volatile progress after their
cached prefix expires, without waiting for a new durable write. This applies to
both initial catchup handoff and existing tailing offsets. Readers behind evicted
durable data still require WAL replay. The scanner still
supports durable catchup from the last consumed message's safe physical
LastConfirmedMessageID, filtering already consumed TimeTicks and preserving its
transaction and ordering state. Cancellation releases the scanner while reading durable WAL,
paused at the startup boundary, or waiting on an empty WAB. Open failure and
normal close release the retained stream. The legacy AlterWAL stage/reopen path
is deprecated; linked switches preserve the live stream.

The current RO opener only constructs the read-only adaptor and does not run
RecoveryStorage initialization. Recovery against a stable readable WAL frontier
is a future RO design, not the current startup behavior.

Reaching the barrier proves that all startup WAL messages have been observed.
It does not require every asynchronous object write to finish. Pending work
continues to retain message handles and prevents the checkpoint from passing it.

## 6. Message Flow

```text
raw WAL message M
  -> Owner O = Tracker.Track(M)
  -> dispatch Retained D = O.Clone()
  -> WALSummary.ObserveMessage(M) installs records and readable coverage
  -> PChannelRecoveryManager.ObserveMessage(D)
       -> PChannel/VChannel metadata
       -> affected SegmentViews and L1 materialization bound
       -> WALMaterializer.ObserveMessage retains Delete/explicit Flush handles
       -> QueryRuntime ordered immutable live event
  -> D.Release()
  -> BroadcastAck.Accept(O)
  -> all retained work and Coordinator Ack succeed without poison
  -> Tracker advances its continuous completed prefix
```

Each component sees every relevant message through one complete Observe path.
There are no `MetaOnly`, `DataOnly`, or `MetaAndData` modes.

## 7. Persistence

For a frozen completed prefix, RecoveryStorage:

1. consumes stable dirty component snapshots;
2. writes component deltas to catalog;
3. writes the global checkpoint last as the commit marker;
4. marks the snapshots published;
5. truncates WAL through the published checkpoint.

Component snapshots may include state beyond the frozen WAL checkpoint. Their
`checkpoint_time_tick` fields make replay from an older WAL checkpoint
idempotent if a crash happens before the checkpoint commit.

## 8. Recovery Tail Control

The primary pressure signal is:

```text
recovery_tail_bytes = observed_tail_offset - published_checkpoint_offset
```

AckTracker requests persistence from VChannels blocking the oldest incomplete
prefix. These requests do not trigger Summary sealing. Summary seals on staged
size or independent tail-pressure checks, so already released messages do not
hide its backlog; elapsed time alone does not seal a chunk. SegmentView and
Summary own their batching decisions; the current WALMaterializer batches retained Deletes without waiting for L1
final flush. Its shared age check also makes progress during idle traffic. RecoveryStorage does not aggregate
objects across segments.

Background persistence gives a soft target. A strict upper bound requires WAL
append backpressure at a high watermark and release at a low watermark.

## 9. Branch Baseline

All RecoveryStorage changes on this branch are unpublished. The implementation
directly removes the dual-checkpoint fields, observation modes, aliases, and
migration adapters introduced by this branch. No intermediate format on this
feature branch receives a reader, writer, migration path, or fallback.

## 10. Correctness Invariants

1. WAL replay is the source of truth for all state after the global checkpoint.
2. A message is dispatched once and has one Tracker Owner.
3. Async Segment consumers own independent Retained handles; Summary copies
   records, while WALMaterializer retains Delete/explicit Flush handles.
4. Successful release requires recoverability; poisoned release frees memory but leaves checkpoint progress blocked.
5. Tracker advancement uses only the continuous completed WAL prefix.
6. Component `checkpoint_time_tick` fields are continuous component-local prefixes.
7. Dirty component snapshots are written before the global checkpoint.
8. WAL truncation never passes the published global checkpoint.
9. RecoveryBarrier is not a checkpoint or observation-mode boundary.
10. QueryRuntime does not participate in persistence acknowledgement.
11. Summary confirmation independently bounds every published checkpoint.
12. Summary installs readable records before VChannel observation; this does not
    require Summary persistence.
13. The current L0 consumer rebuilds unfinished Delete handles from WAL replay.
    The alternative Summary L0 consumer needs a barrier to expose pre-checkpoint Deletes.
