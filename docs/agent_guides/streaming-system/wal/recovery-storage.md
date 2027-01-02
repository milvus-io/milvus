# RecoveryStorage

Persists WAL consumer state to the catalog (etcd) and object storage. The authoritative design is [WAL Recovery Architecture](../../../design-docs/design_docs/wal/wal-recovery-architecture.md) and its linked documents. **Core invariant**: the published checkpoint and persisted component state allow replay of the remaining WAL tail without losing data.

## Persisted State

- **WALCheckpoint** (etcd): safe `LastConfirmedMessageID` and logical `TimeTick`, publisher term, and replication configuration/progress. The old AlterWAL state field is deprecated. Publication is bounded by both AckTracker's successful continuous prefix and WALSummary's `LastAcked`.
- **VChannel metadata** (etcd): Per-VChannel collection info, partition list, schema history, state (NORMAL / DROPPED).
- **Segment assignments** (etcd): Per-segment growing/flushed status with row count and binary size stats.
- **Segment data** (object storage): SegmentView writes L1 binlogs and statistics; [L0Materializer](../../../design-docs/design_docs/wal/l0_materializer.md) owns Delete-to-L0 materialization. Index building is outside RecoveryStorage.
- **WALSummary** (object storage): PChannel-scoped immutable chunks and term manifests, storing keyed-write summaries and Delete records independently of source-message handles.

### Storage V2 binlog paths

New WAL segment assignments store only LogIDs. Recovery accepts legacy full
paths, IDs and mixtures of both, preserving flush order. It normalizes the
in-memory copy on read. The stored record changes only when the assignment
is next saved. Readers reconstruct complete paths before opening files.

Once a writer has saved ID-only assignments, use only StreamingNodes that
can recover them for handoff, read-only replicas and rollback. Earlier readers
that open LogPath directly cannot load these records.

## Recovery Flow

Magic 2 identifies a confirmed global recovery checkpoint. Each migrated VChannel and segment assignment also carries its own recovery version.
During legacy migration, the writer validates component metadata and fetches each active collection with a legacy VChannel record through
`DescribeCollectionInternal`. The last retained NORMAL schema with the same
SchemaVersion is replaced with an owned copy of the complete Coord schema,
including fields, functions, TTL and the field-ID watermark;
`collection.on.truncating` is excluded. Other history entries and all effective
timestamps are retained. If no matching version exists, history is unchanged;
WAL replay supplies newer versions. This directly repairs schema
updates that older nodes missed, including legacy property-only TTL changes.
The writer saves aligned schemas, unfinished assignments and tombstones for retired original segments before replay. When opening from v1, the fenced writer appends a PChannel-local, unreplicable FlushAll before its startup RecoveryBarrier. Replay closes old growing allocations and schedules pending L1, L0 and WALSummary work even on an idle channel. The resulting allocation snapshot excludes those closing segments. This FlushAll uses no coordinator broadcast. Normal persistence publishes magic 2 at the first confirmed WAL prefix and removes the inclusive migration seek atomically. All readers of this format follow durable WAL links. Fresh PChannels
initialize at magic 2. See [AlterWAL](../../../design-docs/design_docs/wal/alter-wal.md).

This upgrade uses an ordinary Describe snapshot, without an additional
coordinator DDL completion barrier. It does not provide an atomic snapshot of
in-flight coordinator callbacks and the recovering WAL. Subsequent retained
WAL messages use the normal mask application path. Alignment uses Coord as the
authority only for the matching version; it never rolls a newer WAL version back.

Only V2-capable StreamingNodes may take ownership after migration. Deployment
must enforce this during assignment and rollback (#40451).

1. RW WAL opening constructs autowalimpls around the checkpoint physical writer and appends a RecoveryBarrier. RecoveryStorage observes AlterWAL, asks auto to select the linked writer, writes its next barrier and continues replay. Auto owns and reuses all physical handles; recovery completion initializes WAB and keeps that same auto. See [AlterWAL](../../../design-docs/design_docs/wal/alter-wal.md).
2. **Metadata recovery** (`recoverRecoveryInfoFromMeta`): Claim the PChannel catalog writer term, then read the published checkpoint, load component metadata and restore WALSummary. Each catalog transaction checks that term. L0Materializer restores its safe starting cursor and reads outstanding Deletes lazily from Summary.
3. **Startup recovery** (`runBoundedRecovery`): Use the ordinary scanner to observe the WAL from the checkpoint through this open's exact barrier. Capture the write-path snapshot and an independent copy of unfinished transaction builders, and restore idempotency snapshots from retained Summary history plus replayed records (retrying transient object reads until recovery or cancellation, and failing WAL open on permanent errors or cancellation); pause further raw input until write-path initialization finishes. Asynchronous persistence need not have finished.
4. Resume the same scanner exclusively after the barrier through the opener-provided WAB, retaining its ordering and transaction state. An empty WAB needs no additional persisted TimeTick to switch. WAB retains the live suffix until RecoveryStorage reports complete consumption; capacity/keepalive cannot evict that suffix. After observing each confirmation, including Summary and ordered VChannel query-barrier dispatch, mark its complete prefix eligible for WAB eviction. Capacity/TTL still determines actual eviction, and the latest durable confirmation is retained separately for catchup handoff without pinning consumed volatile barriers in the queue. This consumption boundary is separate from persistence completion. WAB occupancy directly controls producer backpressure; scanner catchup/tailing transitions do not. Run AckTracker stall checks, independent Summary backlog checks, and catalog publication. Component snapshots precede checkpoint publication and WAL truncation. Poisoned messages remain incomplete and block the checkpoint.

Control may persist its latest state ahead of the global checkpoint, like a Segment snapshot. Its `control_checkpoint_time_tick` suppresses already covered control effects without skipping data replay. External effects still require idempotent retries when a crash precedes metadata publication. Startup failure and normal shutdown close the retained stream, including when it is paused at the barrier.

The physical LastConfirmedMessageID may overlap the completed prefix. Startup
observation skips scanner output at or before the recovered checkpoint's
TimeTick, including broadcasts whose consuming ACK has already completed. This
filter runs after ordering and transaction assembly; raw transaction fragments
before the checkpoint remain available to assemble commits beyond it. The exact
RecoveryBarrier is still recognized independently of this observation filter.

The legacy DataCoord seek is inclusive. Before changing component records the
writer saves its physical position in the PChannel catalog key
`legacy-replay-anchor`. Only the writer's private replay cursor starts with a
zero TimeTick, so it consumes the boundary record. Component checkpoints and
the independent control frontier provide deduplication. The cluster still sees
the original v1 checkpoint. If the writer stops after appending FlushAll, the
next v1 attempt may append another one. Replay preserves the first closing
boundary of each segment and skips segments whose final commit completed.
Normal persistence publishes the acknowledged v2 checkpoint and removes the
anchor atomically. RO and client appends wait for that commit.

WAL append cancellation ends the writer lifecycle and requires this recovery flow
before writes resume. It does not prove that the interrupted record was absent.
A durable Commit is replayed as a completed transaction; an incomplete receiving
prefix reconstructs both TxnManager and ReplicatesManager from the same TxnBuffer;
a durable exclusive operation (including ManualFlush/FlushAll) removes the aborted
prefix in its scope, regardless of replication origin or the `_ur` marker.
Explicitly ignored topology records have no abort effect. The old session is not reset
for another Commit attempt on the cancelled writer. See
[Append retry and writer lifetime](../walbackend/walbackend.md#append-retry-and-writer-lifetime).

The [Summary L0 materializer](../../../design-docs/design_docs/wal/summary_l0_materializer.md)
retains only explicit Flush and lifecycle requests. Delete effects, including
those from Upsert and Txn, live in Summary. Capacity, explicit requests and
Summary backlog trigger output. RecoveryBarrier exposes pre-checkpoint backlog.
Each read respects active FlushBarrier cuts and the L1 safety bound.
Materialization through T waits for final DataCoord publication of every L1
created before T, across all partitions of the VChannel. Growing registration or
object output alone is insufficient; an in-flight final Flush remains a blocker.
Final L1 publication does not wait for L0 completion. An explicit Flush joins
both sides through message handles and consuming-side acknowledgements, avoiding
a circular wait; it does not wait for global checkpoint publication. The global
checkpoint is persisted by RecoveryStorage, without periodic reporting to
DataCoord. Durable materialization progress and DataView retention must
both cover a Transform section before Summary GC can retire it.

## Unified Upsert recovery

Upsert uses shared partition selections and `InsertRowsReader` for L1 row
persistence. Explicit delete effects use the existing L0 path. Recovery restores
L1 and L0 independently: completion on one side cannot suppress missing work on
the other. Growing pack publication releases Insert handles. Summary confirmation
protects Delete effects that still await L0 output. Transactions recover successful body counts and lightweight effects
classification, without retaining complete members for Commit revalidation.
Insert batch dispatch errors poison the outer message and return through startup recovery or the live fatal handler, before query/L0 observation. Native apply errors stop progress; no whole-unit predecode or rollback is added.
See [Unified Insert and Upsert WAL format](../../../design-docs/design_docs/wal/upsert_message.md).

## Key Packages

- `internal/streamingnode/server/wal/adaptor/` — shared scanner, startup boundary and durable WAL/WAB source switching
- `internal/streamingnode/server/wal/recovery/` — recovery orchestration, BroadcastAck, tail control and checkpoint publication
- `internal/streamingnode/server/wal/utility/` — checkpoint and recovery snapshot types
- `internal/streamingnode/server/wal/messageack/` — message completion and stall tracking
- `internal/streamingnode/server/wal/vchannel/` — VChannel metadata and component ownership
- `internal/streamingnode/server/wal/vchannel/segment/` — L1 persistence and final DataCoord commit
- `internal/streamingnode/server/wal/vchannel/l0materializer/` — window tracking and bounded Summary-to-L0 materialization
- `internal/streamingnode/server/wal/walsummary/` — summary persistence, recovery and retention

[TransformLog](../../../design-docs/design_docs/wal/transform_log.md) is a read-only subscription adaptor over Summary. Local SN bounded Delete replay is wired into QueryRuntime preparation via `walsummary.Stream`; subsequent live events arrive through VChannel observation. Remote/QN subscriptions use `walsummary.DispatchStream`: replay captures a prefix and registers the live suffix under Summary's observation lock, then RecoveryStorage's ordered observation directly dispatches subsequent transforms. Shared physical-stream workers deliver callbacks without a waiting goroutine per VChannel. The adaptor owns neither a separate WAL scanner nor L0 materialization.

The former `flusher/flusherimpl` path and periodic VChannel checkpoint reporting
have been removed. Historical DataCoord checkpoints remain readable for legacy
recovery. Dropped-segment GC reads `WALCheckpoint.time_tick` directly from
StreamingNode catalog once per PChannel per sweep, reusing the value for all
its segments. GC uses only a published V2 checkpoint. While V1 migration can
still rewind, GC retains the segment metadata needed to restart it. Missing
checkpoints and read failures also prevent reclamation for that PChannel.
Native RecoveryStorage checkpoint persistence, replay and truncation remain
independent.
