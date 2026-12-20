# Snapshot cut and DataView selection

CreateSnapshot uses one replicated WAL broadcast with a primary-allocated
SnapshotID. Each business VChannel copy defines its own ordered cut. The source
cut identifies a replicated logical prefix; the receiving cluster records its
own local cut. Local TimeTicks, DataVersions, SegmentIDs and physical layouts
are not required to be equal across clusters.

## Bidirectional Flush barrier

New messages select the common `BroadcastHeader.ack_mode = BARRIER`
[ordering protocol](broadcast_ack_mode.md). Append retains the existing allocation
fence in its message-specific shard handler: old L1 segments cannot accept
inserts after the cut. This append behavior and the message type’s exclusive
lock/transaction boundary are independent of AckMode. Ordered recovery
observation installs a Flush barrier on each business VChannel before dispatching its cut.

Work through the cut, including the Snapshot's required L1 final commits and
complete L0 output, continues. Following L1 pack/final commits and L0 output
must yield until the consuming ACK succeeds. The active WAL L0 materializer
also treats Snapshot as a hard physical batch boundary; no L0 may span it.
Overlapping Snapshot operations sharing a PChannel retain independent barriers
identified by their local message TimeTick. Releasing one ACK never releases
another fence. An ordinary CChannel copy participates in ACK ordering without
fencing data VChannels on the same WAL.

The barrier does not stop the scanner or DML append. Waiting tasks release
scheduler capacity. Backlog may eventually trigger the existing WAL/memory
backpressure. It must not require the global checkpoint to advance.

## Per-shard ACK and globally ordered final callback

The primary acquires SharedDBName and ExclusiveCollectionName plus the snapshot
name key. Before allocating the ID or broadcasting, it checks live base segments
and the loadable projection for unsupported storage. New snapshots require
StorageV3 bases with positive manifest revisions. Empty shards and shards with
only L0 are valid. The checks cover visible metadata at admission. A later
inconsistent or unsupported pinned base prevents publication.

Business ACKs complete in VChannel WAL order. CommitImport, TruncateCollection
and CreateSnapshot have no business AckOnce callback. A coordinator-owned
CommitImport publishes imported segments in AckAll, which can run after a
later snapshot pins the shard on a replica. A snapshot waits for a preceding
asynchronous Restore to publish its target before pinning. The broadcaster
reconciles DataCoord's loadable projection and pins a collection DataVersion
for each business channel. It persists that version with the local TimeTick
and message IDs in the same checkpoint. CChannel schedules the final callback
in ResourceKey order without pinning data. Duplicate attempts on a shard
serialize while other shards and the control channel can progress.

## Selecting segments in AckAll

For each local cut, AckAll calls the task's borrowed DataView reader and
selects the matching shard before reading the next channel. This avoids
reacquiring the version or retaining multiple collection copies.
Each base is identified by partition, SegmentID and ManifestVersion. A missing
base or revision fails the operation. A retired parent can still be selected.
If its manifest advanced, resolve indexes and BuildIDs at the pinned revision.
Keep finished catalog indexes as explicit files only for unchanged columns
and IDs absent from that revision. Restore recovers delete statistics from
the copied files. Collection metadata comes from the ordered final callback.

An earlier CommitImport finishes AckAll before CreateSnapshot AckAll. After
reading the pinned bases, even on an empty shard, the snapshot adds visible
import bases missing from that shard in ascending SegmentID order. Each must
belong to a retained partition and have a nonzero local CommitTimestamp
strictly before the cut. A private Sort before commit retains `CompactionFrom`
and receives the import timestamp in AckAll. Compactions after commit fold
that timestamp into the rows and clear `CommitTimestamp`. The scan excludes
L0, retired inputs and segments created by compaction. A pinned base takes
precedence over the same ID and any replacement with that pinned ancestor.
DataCoord rechecks the segment and captures its index tasks under the same
segment lock, then reads the committed StorageV3 revision.

While the import is pending, `PendingCommitImportAckTimeTick` supplies the
durable business ACK position. The earliest nonzero fence across the job and
pending broadcasts bounds W and therefore A. A delete ending after the
import commit and before the cut remains eligible even if the pinned view
has no base yet. This requires no wait for CommitImport AckAll in the
BARRIER or ForcePromote ACK path.

Let A be the shard's pinned `CompactedTransformStartAfterTimeTick`. Include L0
deltalogs starting before the local cut whose effective end exceeds A or is
unknown. Import commit timestamps override physical positions. The WAL barrier
separates the suffix. A batch may overlap deletes already in a base manifest.
Keep compacted L0 inputs even after retirement. Exclude unpublished imports
and partitions outside the snapshot, and retain all-partition deletes.

TruncateCollection and DropPartition retire segments in ordered AckAll.
SegmentMeta persists the earliest local WAL invalidation TimeTick
in `l0_invalidated_at_timetick` with the drop, including for already compacted
L0. A batch with that marker is eligible only for cuts strictly before it.
A replay cannot move the marker forward or reset the physical GC timestamp.
Zero retains the historical rule that only compacted Dropped batches can
contribute. An ordinary previously dropped batch never gains a new interval.
The marker and the cut belong to the same original local VChannel. Source
replication ticks and wall-clock DroppedAt do not order them.

A DropPartition ACK can predate shard retirement. Its callback runs
after earlier snapshots in AckAll order. A later snapshot may already have
pinned the stale projection. It excludes partitions confirmed Dropping in
the ordered collection metadata, and still fails on an unexplained missing
partition. Similarly, a Truncate ACK can precede shard retirement.
The collection view carries the last completed Truncate TimeTick for each
VChannel from RootCoord’s persisted ShardInfos. Snapshot excludes dropped
bases and compacted L0 entirely within that local prefix, including older
inputs without an invalidation marker. A later Truncate cannot advance
this metadata until the snapshot has completed.

## GC and recovery

DataCoord retains a dropped L0 that can contribute to an older snapshot cut
until its effective end is covered by the oldest retained DataView on that
VChannel. The exclusive Transform frontier F = min(W, A) never regresses.
A newer view alone cannot establish coverage. Each sweep reads retention
once per affected PChannel. A busy collection omitted from that read, a
missing shard, zero coverage or an unknown end defers deletion. A missing
or Dropping collection has no future cut. Replay checkpoints, restore jobs,
import state, retention time and published snapshot references still apply.

A segment can advance its manifest without changing its ID. Before selecting
a CreateSnapshot shard version, DataCoord pins the collection's files in
SnapshotMeta and drains admitted deletions, including V0 orphans of unknown
ownership. Each shard holds its own pin. Already admitted compactions can
still publish new revisions. Other barrier messages and ordinary Latest
readers acquire no snapshot file pins. An uncertain checkpoint write keeps
the original pin.
On restart, DataCoord reinstates the pins with the exact versions before
GC starts. Failed acquisitions release their temporary pins.

`HasPendingSnapshot` checks the broadcaster's collection index from primary
registration or the first replicated ACK through durable TOMBSTONE. During
that interval, policy selection and admission defer new Mix, L0, clustering,
force merge and visible segment sort work. These operations could replace
an imported base or rewrite its manifest before the ordered read. Private
import and staged output sorts can still prepare an earlier publication.
Schema version bumps and recovery of in-flight work retain their existing
paths. Overlapping snapshots keep independent entries in the index.

Queued deletes check local admission at execution. Grouped segment and index
deletions retain admission through their catalog update. Workers recheck
SegmentID or BuildID against snapshot references before deleting objects.
LOB GC also reads published snapshot manifest revisions and defers deletion
if a new SnapshotID appeared after the scan or a revision was unreadable.
Legacy capture and AckAll drain local deletions before generating the bundle.

AckAll publishes durable snapshot references. The task keeps its shard
references and file pins through callback and TOMBSTONE retries. A durable
TOMBSTONE or coordinator shutdown releases them. If the coordinator
restarts between publication and durable TOMBSTONE, a
committed snapshot with the same collection ID, name and SnapshotID permits
idempotent replay even if the version has been collected. Otherwise a missing
version for a live collection fails recovery. Replay never substitutes Latest.

**Boundary of #56601.** When Mix selects a fallback parent, a retained compacted
L0 overlapping its uncovered range is included even if the replacement has
already consumed it. The scan cannot reconstruct inputs collected before the
first shard pin. Index readiness and summary materialization remain unchanged.

Old Snapshot WAL messages without Barrier retain their legacy interpretation.
The deprecated `ack_sync_up` bool is decoded by the common message layer;
`ack_mode` supersedes it, including the old single-direction SyncUp mode.
All participating producers and consumers must support the barrier protocol
before its strict guarantee is used; it is not a mixed-version guarantee.
This protocol assumes complete source-prefix replication and does not repair
history already lost before Snapshot. TTL evaluation and independent physical
expiry must obey the existing retention/replication contract.

## Restore admission and permanent failure

CreateSnapshot records `SnapshotInfo.Replicable` with the generation in the
catalog and snapshot object metadata. It is true only when the WAL message
carries a primary-allocated SnapshotID and has no `_ur` property. Legacy
callback allocation and existing metadata without this field remain local-only.
Replaying a committed generation preserves its original flag.

Restore of a named snapshot holds the shared cluster and source snapshot-name
locks while checking the live topology. On a replicating cluster, the catalog
ID must match the loaded generation and the catalog flag must be true.
Otherwise admission returns `ErrOperationNotSupported` before target preparation
or broadcast. A topology lookup error also prevents broadcast. Rejection releases
the temporary source pin. Standalone clusters can still use local-only snapshots.
External restore verifies its self-contained bundle using the fingerprint
carried in the WAL header.

A permanent source error during a creation-bearing restore persists a Failed
copy Job before releasing its source pin. Replay finds the Failed Job before
creation and retries pin release without recreating the collection, indexes
or Job. The checker retains the Failed Job while its broadcast can replay or
failed tasks still need cleanup. Job status follows the usual retention policy.

The target stays in `CollectionRestoring` during the copy and after failure.
It keeps its name, quota and indexes until successful publication or explicit
deletion. A local failure on either cluster never initiates deletion. Users
can drop a failed or in-progress target through the standard replicable
DropCollection WAL broadcast. Both clusters apply the same cleanup by ID,
including whole-collection index removal. Individual index drops still wait
for publication.

RootCoord serializes the transition from Restoring to Dropping with restore
completion. It persists and publishes Dropping under the same write lock,
so a late completion cannot overwrite the tombstone. A new RestoreSnapshot
can reuse the name as soon as DropCollection completes, even while the old
collection ID awaits asynchronous garbage collection.

## Replica operations after Restore

A fast business channel can reach a later DDL before CreateCollection or
Restore has registered the collection. CreateSnapshot BARRIER preparation
retries until the local collection is Created and a DataView can be
published. This includes the asynchronous copy phase in CollectionRestoring.

The broadcaster's pending TruncateCollection entry guards compaction.
Truncate and DropPartition check restore state in ordered AckAll before
retiring data. CommitImport uses
the local Job's preparation and commit state. Shard ACKs can advance while
other tasks still have outstanding final callbacks. See
[retirement and replay](broadcast_ack_module.md#truncate-and-partition-drop).

## Validation

Exercise empty and delete-only shards, mixed storage rejection before broadcast,
historical manifests, L0 overlap and retirement between ACK and AckAll. Cover
uncertain saves, restart before GC, primary and replica cuts, Restore publication
and subsequent destructive DDL on a fast shard.

Key packages include `wal/moduleapi`, `wal/recovery`, `wal/vchannel/segment`,
`wal/vchannel/l0materializer`, `streamingcoord/server/broadcaster`, `datacoord`,
`datacoord/ddl`, `datacoord/snapshot`, `snapshotio/storage` and the DataCoord KV
catalog. See [message ACK](message_ack.md), [broadcast ACK](broadcast_ack_module.md)
and [DataView](../qviews/data_view.md).
