# WAL L0 Materializer

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031

## 1. Integration

`VChannelRecoveryModule` owns one [Summary-backed materializer](summary_l0_materializer.md).
WALSummary copies Delete effects from Delete, Upsert and committed transactions
before VChannel observation. A transaction is one cursor unit at its commit
TimeTick. The consumer holds only window positions, explicit completion
handles and a bounded working batch. SegmentView still publishes growing packs
and the first StartPosition required by QueryView.

## 2. Completion and isolation

ManualFlush, FlushAll, DropCollection, DropPartition, TruncateCollection,
AlterWAL and CreateSnapshot require L0 completion through their own TimeTicks.
Each affected VChannel clones the request until registration has succeeded
and the owner has installed dirty materialization metadata. A single-Segment
Flush drives L1 only. Ordinary Deletes and delete-bearing Upserts or transactions
can complete in the tracker independently of L0. Summary confirmation bounds
checkpoint publication and protects those effects across restart.

Each batch respects explicit cuts and active FlushBarrier fences. Deletes on
opposite sides of an explicit cut use separate outputs even for SYNC_UP.
Within each partition, all blocks at one TimeTick stay together. The first
and last Delete timestamps of each output supply its StartPosition and
DmlPosition. The consumer reads no physical WAL IDs from Summary.

## 3. Admission

Capacity uses `StreamingCfg.FlushL0MaxSize`. Explicit completion and Summary
backlog can drain smaller tails. Summary checks age against
`StreamingCfg.SummaryMaxRetentionDuration` and requests progress on its oldest
blocking chunk under retention pressure. Recovery-tail pressure only promotes
existing dependencies. See [batching and retry](summary_l0_materializer.md#5-read-and-materialize).

## 4. Final L1 Publication Before Materialization

Materialization through T requires every L1 created before T in the VChannel,
across every partition, to complete final DataCoord publication or retirement.
Initial AllocSegment registration or a durable first pack is insufficient.
The owner checks final-commit state, including recovered `sealed_at_data_version`;
concurrent final Flush RPCs remain blockers until acknowledged. A later
CreateSegment cannot invalidate the captured earlier batch.

Final publication wakes the waiting window. L1 tasks run independently.
DropPartition flushes earlier Segments across the VChannel and logically
drops only the requested partition.

## 5. Recovery and GC

RecoveryBarrier exposes Summary history through the replayed boundary.
WAL replay rebuilds unfinished explicit requests. Restored M can trail the
global checkpoint. Successful full and base-only snapshot commits report
their captured M. Summary retires a Transform section only when both that
durable cursor and the DataView retention frontier cover its end.

### Proposed shared consumption after registration

[Non-exclusive compaction](../20261223-nonexclusive-compaction.md#planning-a-complete-interval)
uses the persisted `transform_materialized_time_tick` as M. DataCoord reads
M before selecting registered files. A dirty in-memory update or the largest
registered delete alone cannot certify a complete interval. The L1 gate and
the handle-release sequence above stay unchanged.

L0 compaction and Mix compaction can independently pin and read the same
immutable output.
Releasing a WAL handle, finishing a worker or observing M alone cannot retire
an L0. DataCoord checks the whole L0 against the Delta watermark and active
readers. Summary retention continues to protect TransformLog separately.

### Registration errors and WAL ownership

DataCoord distinguishes lifecycle retirement from a missing assignment. A
persisted dropped-channel checkpoint permits `ChannelNotFound`; the consumer
can finish because that channel's data lifecycle has ended. An unavailable WAL
assignment returns `ChannelNotAvailable`, and lookup failures propagate as
errors. Neither means registration completed.

Publication continues to compare only the publisher NodeID against the current
WAL owner. A mismatch returns `ChannelMisrouted`. No assignment term or new RPC
field is introduced. This retains the existing limitation for reassignment back
to the same NodeID.

On `ChannelMisrouted`, L0 and L1 return `nodescheduler.ErrDelay`. The scheduler
retries the pending batch with backoff while ownership converges. Demotion
cancels the writer context. Only a successful registration or confirmed
lifecycle retirement releases covered explicit handles. The recovery metadata
writer makes one registration attempt per output per task execution.

An in-memory task remembers DELETE output IDs and selected formats by partition
and complete TimeTick interval. It drops the row buffers after each attempt.
A retry skips acknowledged DELETE groups. UPDATE groups have independent
registration and retry behavior even when they span the same interval. After a lost
registration reply the object may be unregistered, or its segment may have
already been registered and retired by compaction. Reuse the closed file
only during the first half of the shorter of `dataCoord.gc.missingTolerance`
and `dataCoord.gc.dropTolerance`, measured from the start of the write.
This assumes consistent retention settings across the cluster and leaves
time for registration. A later attempt stops before publishing a reference
that GC could have removed. Recovery restarts from the durable frontier
and may repeat physical output. See [standalone L0 deltalogs](../20261229-packed-l0-deltalogs.md).

## Runtime Closing And Tombstone Publication

Drop/Flush observation first sets a runtime-only closing boundary. Existing
asynchronous work continues; completion callbacks must not be suppressed merely
because the object is closing. Stable tombstones become dirty only after all
boundary dependencies finish, before the corresponding retained handles release.
VChannel Drop joins both Segment final commits and L0 completion. Metadata
publication cannot cross an unfinished Partition Drop. See
[VChannel lifecycle](vchannel_view_module.md#runtime-close-and-stable-tombstones)
and [Segment Flush](segment_view_module.md#34-flush).

Global checkpoint progress and Summary retirement gate final metadata GC, not
local task completion or tombstone installation. Shutdown does not complete
pending closes; WAL replay reconstructs them.
