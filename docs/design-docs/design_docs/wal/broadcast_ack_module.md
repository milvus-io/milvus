# Broadcast Ack Module

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

`BroadcastAck` sends consuming-side acknowledgements for broadcast WAL messages
to StreamingCoord. It is a dedicated RecoveryStorage sink, not a data
persistence component.

The common lifetime contract is defined in
[WAL Message Ack Design](message_ack.md).

**Current runtime:** [WAL L0 Materializer](l0_materializer.md) retains Delete
handles for legacy query recovery. The [Summary consumer](summary_l0_materializer.md)
is retained for future QueryView wiring; the two implementations are not run together.

The common [ACK ordering modes](broadcast_ack_mode.md) supersede the deprecated
`ack_sync_up` bool and define None, SyncUp and bidirectional Barrier.

## 1. Ownership

```go
func (m *BroadcastAck) Accept(owner message.OwnedImmutableMessage)
```

`Accept` consumes top-level ownership:

- ordinary messages are released immediately;
- broadcast messages are queued in PChannel observation order;
- the caller must not clone or use the Owner after `Accept`.

## 2. Readiness Callback

BroadcastAck registers one exclusive callback. The callback fires when all
local Retained consumers have released and BroadcastAck is the only remaining
Owner holder. Explicit Flush/lifecycle requests include L0Materializer among
these consumers: readiness waits for L1 final commit, required L0 output, and
installation of dirty materialization metadata. The current WAL materializer also retains ordinary Delete handles through
output and registration. L1/L0 work on an explicit request joins through message handles; L0 waits for
final publication of every L1 created before its materialization boundary.

For successful consumers the callback marks the task ready and nonblockingly
wakes the dispatcher; it performs no Coordinator I/O. If any consumer poisoned
the message, the callback releases the Owner to free payload memory and records
a poisoned task. Its lane and any installed flush fence remain blocked until replay.

## 3. WAL observation order

Each business VChannel and the CChannel has a FIFO lane. A task may start after
its exclusive callback fires and every earlier task in its lane finishes.
Different lanes can make progress concurrently. A PChannel-level message such
as FlushAll waits for all earlier tasks on the PChannel, including ordinary
control copies. All later lanes wait for that PChannel-level ACK.

This order applies to every ACK mode. Rename can change collection resource
keys while keeping the same VChannel. Even an empty local ManualFlush behind a
DropCollection on that VChannel waits for the Drop's consuming ACK. Coordinator
resource keys still govern broadcast admission and callback scheduling.

## 4. ACK execution and retry

Preparing a frozen snapshot queues ready ACKs through bounded replay. Activation
wakes the dispatcher after the writer installs its persistence admission gate.
Discarding the staged snapshot leaves those messages for replay.

The dispatcher starts each ready RPC in its own goroutine. An in-flight
attempt and its retries occupy the same lane without using a NodeScheduler
data worker. A stalled shard therefore leaves capacity for the local work and
independent control ACKs on which its coordinator operation may depend.

Before sending a legacy business-channel CommitImport ACK, the lane runs
`ackLegacyCommitImport` to publish the channel's original commit timestamp
through HandleCommitVchannel. This compatibility step shares the lane's retry
and shutdown context. Coordinator-owned imports and CChannel copies skip it.
Its presence depends on the historical CommitImport header, independently of
ACK mode. See [Import commit ownership](#8-import-commit-ownership).

Each attempt enters writer persistence admission before either RPC. Every RPC
error retries while the attempt context is live. Drain closes admission to new
attempts and waits for admitted work. If the grace period cancels the attempt,
even a late successful response leaves the fence and owner for replay.

Before leaving admission, a successful consuming ACK releases the local BARRIER
fence, releases the message owner and wakes later tasks. Business copies release their own
VChannel fence, PChannel-level copies release their PChannel fence, and ordinary
control copies have no flush fence. Cancellation leaves unfinished work for
replay. An ACK can repeat after a lost response or a crash before checkpoint
publication. See [Broadcast ACK ordering modes](broadcast_ack_mode.md).

## 5. Recovery Tail Interaction

A stalled BroadcastAck holds the global continuous prefix but cannot be fixed
by Segment persistence. Coordinator failures use the Ack retry path; poisoned
local work remains incomplete and keeps the WAL available for replay. Explicit
Tracker blocker categories are not implemented yet, so a VChannel persist
request may still be issued for such an entry without resolving it.

## 6. Close

Close cancels dispatch and retry work. It does not release an unfinished Owner.
The message is replayed from the last published global checkpoint.

## 7. Invariants

1. `Accept` consumes the Owner exactly once.
2. A successful broadcast releases its Owner after Coordinator Ack; poisoned release never acknowledges success.
3. The readiness callback is one-shot and nonblocking.
4. Earlier unfinished tasks retain their lane and any flush fence through retry.
5. BroadcastAck has no component `checkpoint_time_tick`.
6. BroadcastAck does not wait for checkpoint catalog publication.

## Flush API Completion

FlushAll uses `AckSyncUp`: its cluster-level broadcast cannot FastAck on WAL
append. Every PChannel dispatches it to all affected VChannels and waits for
their L1 final commits and L0 output/registration before consuming-side Ack.
The RPC returns success only after all channel Acks and the broadcast callback
complete. `GetFlushAllState` is a follow-up completion endpoint and returns true
on a healthy server; it does not compare independently reported channel
checkpoints against a cross-channel maximum timestamp.

Global recovery checkpoint publication is not part of this RPC completion
boundary. A crash before publication replays unfinished recovery bookkeeping
and may repeat already durable output safely.

Collection Flush calls DataCoord's Flush RPC. DataCoord acquires the shared
DB and exclusive collection-name broadcast resource keys, then broadcasts a
ManualFlush with AckSyncUp to every collection VChannel. The broadcaster also
adds CChannel; its copy has no L1 or L0 data to flush.
The RPC waits for every split message's L1 final commits and L0 output/registration,
independently of unrelated VChannels holding the global recovery checkpoint.

Each VChannel uses its ManualFlush message TimeTick as the completion boundary.
L0 batches stop at each explicit WAL flush/lifecycle message, including ManualFlush
and FlushAll queued behind an active task; later Deletes stay in the next batch.
No independent coordinator TSO or BarrierTimeTick is needed. The returned FlushTs
is zero: completion is already guaranteed by the successful RPC. GetFlushState
checks the supplied segment states, then returns true for zero FlushTs even if
channel checkpoints are absent. Nonzero FlushTs retains the existing channel
checkpoint checks. TimeOfSeal remains an informational wall-clock timestamp.

A successful streaming Flush returns an empty pending SegmentIDs list. Proxy
preserves the collection entry with an empty array. The existing flushed-segment
list is still collected from DataCoord metadata after completion, with the same
state and non-L0 filters. Channel checkpoints are captured before broadcasting,
as before; they are recovery positions, not proof of this Flush's completion.

## Snapshot API Completion

New messages selecting the common `ack_mode = BARRIER` use a bidirectional Flush barrier on each business VChannel
and durable per-shard AckOnce recipe described in [Snapshot cut and shard capture](snapshot.md).
Their final callback resolves exact anchored revisions and the registered L0 IDs. The
legacy flow below remains applicable to messages without that mode.

Legacy CreateSnapshot messages used `AckSyncUp` to broadcast to every collection VChannel plus
CChannel under the existing collection/snapshot resource locks. The append
interceptor fences segment allocation, and business-channel consuming-side Acks
wait for earlier L1 final commits and L0 output/registration. L0 treats each
CreateSnapshot as a hard batch boundary, including requests behind active work.

The all-Ack callback derives each channel's snapshot position from that channel's
broadcast append result and excludes CChannel. The shared WAL recovery checkpoint
is not the snapshot cut. Snapshot generation receives these positions explicitly;
it neither calls Flush RPC nor waits for DataCoord channel checkpoints. Existing
compaction protection and snapshot publication remain in the snapshot manager.

New CreateSnapshot messages carry a primary-allocated SnapshotID; callback replay
reuses a committed matching identity. Replicas build snapshots from their own
acknowledged business-channel cuts. The callback waits for the collection to
be available, including completion of an earlier asynchronous Restore. Restore
creation carries the primary's collection/partition/index/Job IDs, with channel
placement remapped on receipt. Each receiver owns its local source pin and copy
Job. Replicated DropSnapshot may retry until that Job releases its pin; the
checker releases it without acquiring the callback's resource keys. Old messages
carrying `_ur` retain their local-only behavior.

New RestoreSnapshot and DropSnapshot headers also carry the source SnapshotID.
Callbacks resolve that exact generation and never substitute a newer snapshot
with the same name. Restore jobs persist the ID for asynchronous recovery; local
pin installation and snapshot reads use it, and external bundles must match it.
A missing generation is logged at Error level and does not hold the DDL callback
open. Restore retains a Failed Job for diagnosis, while Drop is a no-op. Transient
storage or catalog failures still retry, as does Drop while the matching snapshot
is pinned. Zero-ID historical messages retain their legacy name lookup.

## Truncate API Completion

New TruncateCollection messages use `BARRIER` so suffix Flush cannot publish
before shard retirement and compaction cannot mix data across the cut. Legacy
messages retain SyncUp compatibility. The broadcast includes all VChannels and
CChannel. Business-channel consuming-side Acks wait for pre-truncate L1 final
commits and L0 output/registration, then AckOnce drops that shard’s pre-cut
segments. The final callback retains idempotent segment-drop reconciliation for
legacy persisted ACKs and performs collection metadata/QueryView completion.
Neither phase waits for DataCoord channel checkpoints. Recovery checkpoint and
Summary backlog publication are independent of this completion boundary.

The callback retains each business channel's own Truncate TimeTick as the
inclusive segment-drop boundary. Segments after that boundary are preserved;
CChannel's TimeTick does not replace a business-channel boundary. Existing
compaction protection, target refresh, and collection metadata updates remain
part of the truncate flow.

## 8. Import Commit Ownership

Import, CommitImport, and RollbackImport broadcast to the business VChannels
plus CChannel. Business-channel append results supply their own commit fences;
CChannel supplies the common ordering point for replicated callbacks. These
Import and RollbackImport can FastAck after durable WAL append. Coordinator-owned
CommitImport requests AckSyncUp: query MVCC publication precedes consumer ACK,
which must precede AckOnce publishing that shard’s imported segments in DataView. This
applies to both explicit CommitImport RPCs and automatic import commits. Legacy
consumer-owned CommitImport retains FastAck so its callback can enter Committing
before the consumer calls HandleCommitVchannel.

New Import messages set `commit_by_coordinator=true` in ImportHeader. The Import
callback persists this choice in ImportJob, and CommitImportHeader inherits it.
DataCoord owns the complete commit flow for these jobs:

1. Each shard AckOnce waits for local Uncommitted preparation, persisting its
   TransformCommitTimeticks fence first. Under ImportMeta's mutex it durably
   enters Committing before changing segment visibility.
2. Set only that shard's segments' CommitTimestamp to its append TimeTick, clear
   IsImporting, then persist the committed-vchannel marker. Retrying is idempotent.
3. Outside ImportMeta's mutex, synchronously publish DataView. Publication must
   succeed even on retry after the shard marker was already saved. Only then may
   the shard ACK complete and the next Snapshot capture run.
4. The globally ordered final callback reconciles older fence-only persisted ACKs
   and persists Completed. Until then pending transform bounds remain conservative
   for the whole job; one shard success never releases another shard's constraint.

Failed coordinator-owned jobs cannot acknowledge shard publication as successful.
Legacy consumer-owned jobs retain their old completion behavior. New strict
ordering requires all participating nodes to implement shard publication.

Import completion does not wait for QueryView Up. Load/Refresh owns serving
readiness: a fresh Load sees the committed DataView, and refresh waits for the
corresponding serving publication on an already loaded collection. QN availability
must not hold the import commit's collection lock.

Committing protects against timeout/cleanup during partial shard publication. Failed writes return
errors to the broadcast callback scheduler. Its persisted task retries after
failure/restart; segment updates are idempotent. Completed replay leaves segment
and job metadata unchanged but synchronously reconciles DataView again (including
repair of a job completed by the former asynchronous producer).
The segment and job writes are ordered, not one atomic transaction.

For these new messages, RecoveryStorage has no Import-specific RPC task, Flush
request, or retained completion handle. CommitImport is an ordinary Barrier for Summary/L0 window
observation; it does not force L1/L0 output. RecoveryStorage checkpoint progress waits for shard ACK completion, but not
for the final callback; the broadcast task owns recovery of that final effect. HandleCommitVchannel returns success without
mutating coordinator-owned jobs, including when an old StreamingNode sends the
RPC before the callback runs. The checker never completes these jobs.

During coordinator-first rolling upgrades, absent/false protocol flags retain
the master completion path. The legacy callback only persists Committing.
Before acknowledging a legacy CommitImport on a business VChannel,
BroadcastAckModule calls HandleCommitVchannel using that message's original
TimeTick. RPC failure retains the Ack handle and retries, blocking the physical
checkpoint and conflicting broadcasts; CChannel never calls this RPC. DataCoord
updates segment visibility before recording the committed VChannel, and the
legacy checker completes the job after all channels have committed. This also
works when the original broadcast task is already TOMBSTONE. No WAL scan or
rebroadcast by the checker is needed. RPC calls may repeat after a failure or
restart; their effects are idempotent, not exactly-once calls.

A replay can arrive after importChecker.checkGC removed the job. A job exists
before any CommitImport for it is written, so on a cluster that is not a CDC
secondary a missing job at commit time is a terminal job that GC removed: both
HandleCommitVchannel and the CommitImport callback return success and leave
metadata unchanged. On a CDC secondary the replicated CommitImport can precede
the local Import ack callback, so a missing job there still returns a retriable
error. When the replication role cannot be read yet, the error is retriable too.
A secondary cannot tell a job that is not created yet from a job that its own
checkGC removed, so a replay of a garbage-collected CommitImport on a secondary
retries without end. A durable tombstone at GC time (see #54425) would close
that case. It is follow-up work.

This branch uses the existing segment-metadata serving path: MVCC already
tracks CommitImport's WAL position, and QueryNode uses CommitTimestamp for
import visibility and the delete replay boundary. DataView publication is completed in the broadcast callback that owns the segment
mutation before the job becomes Completed.
Growing/Transforming MVCC frontiers are not introduced here.

Validation covers per-channel timestamps including a higher CChannel tick,
empty channels, readiness retries, segment/job persistence failures, callback
replay, timeout during a partial commit, and initial/commit/rollback routing.

## Schema ALTER completion boundary

Schema-changing AlterCollection sets AckSyncUp. Allocation fencing prevents new
schema writes from entering old segments. RecoveryStorage retains ALTER through
pre-boundary L1 final commits (including DataView publication); only then may
BroadcastAck acknowledge and run the DDL callback. The callback advances the
DataView read schema directly or waits for historical Function materialization,
then waits for QueryView handoff before publishing public schema. No extra
Broadcast or recovery-checkpoint wait is introduced.
A Restore creation recipe that reads a local snapshot also carries a shared
source-snapshot resource key. This orders a replicated Restore after the
CreateSnapshot callback that publishes its source, including when that callback
is retrying behind an earlier asynchronous Restore. The same dependency orders
DropSnapshot after source pin admission. External restores read their immutable
external bundle and do not acquire this local source key.

A callback blocked on one resource key retains its ordering dependency on all
its other keys for that scheduling pass. Later conflicting callbacks wait behind
it, including transitive dependencies; independent keys and compatible shared
readers can still run concurrently. Control-channel order therefore also covers
a Snapshot blocked behind Load and a Restore waiting for that Snapshot, even
before their business-channel ACKs have all arrived.

## Local AckOnce results

Coordinator callbacks may return a typed proto, packed as Any in the matching
BroadcastTask AckedCheckpoint.ack_once_meta. Callback success and metadata are
prepared before a single Task KV update commits both the result and ACK.
AckAll receives the recovered local Any in AppendResult.AckOnceMeta. The Any
is not added to the original message or replicated WAL. Business handlers own
version dispatch; Broadcaster preserves opaque payloads. Resource lifetime can
be protected by [Broadcaster resource reservations](broadcast_gc_assertion.md).

## DataView anchor lifecycle

For a BARRIER message with a positive `data_view_collection_id`, prepare the
business-channel ACK by calling `DataViewAnchor.PinLatest`. Pass its exact
version to the typed AckOnce callback. A callback error releases the reference
before returning to WAL recovery. Successful preparation retains the version,
reference and opaque Any until the complete checkpoint write is confirmed. A
retry after an uncertain write uses those same values. The CChannel has no pin.

AckAll receives each checkpoint's version in `BroadcastResult.Results[channel]`.
The task retains all pins through publication and durable TOMBSTONE. Startup
reacquires persisted versions before DataCoord starts its version GC. A missing
version of an active collection fails startup. A confirmed dropped collection
has no remaining reference to recover.

CreateSnapshot validates the pinned shard against the SegmentMeta read that
also selects active L0s. Pure V3 shards store the IDs in the Any. Shards with
unversioned bases also store a path to those bases' frozen descriptors. See
[Snapshot cut and shard capture](snapshot.md).
