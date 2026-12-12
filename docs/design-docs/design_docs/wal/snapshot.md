# Snapshot cut and shard capture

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

## Shard AckOnce and globally ordered final callback

Business AckOnce callbacks complete in VChannel WAL order. CChannel ACKs progress
independently and queue final callbacks in CChannel/ResourceKey order. A final
callback waits for all durable ACKs. A shard callback never waits for its own
final callback lock. Waiting RPCs do not occupy NodeScheduler workers, so control
ACKs and pre-cut Flush can always continue. Duplicate same-shard callback attempts
serialize without holding the BroadcastTask mutex during business IO.

Import AckOnce waits for local preparation, commits that shard's imported segments
and publishes DataView before succeeding. Truncate and DropPartition retire only
the acknowledged shard's data before subsequent shard captures run. Truncate
also uses Barrier to hold suffix Flush until retirement succeeds. An earlier
asynchronous Restore must publish its target before capture; this is an explicit
business prerequisite rather than a generic global callback gate.

## Frozen shard recipe

CreateSnapshot and GC both use SharedDBName and ExclusiveCollectionName.
GC acquires these existing DDL keys through the common
[Broadcaster resource locker](broadcast_gc_assertion.md). The unfinished Task
reserves its keys before capture starts, independently of individual shard ACKs.

For each business VChannel, Broadcaster synchronously reconciles DataCoord's
loadable projection and pins the resulting collection DataVersion. AckOnce takes
one SegmentMeta snapshot for both loadable base selection and active L0 selection.
It checks the selected segment IDs, manifest revisions and transform cursors against
the pinned shard. A mismatch returns ErrServiceNotReady and releases the tentative
pin. Retry reconciles again. Once Restore has published the collection, capture
keeps pre-cut L0 segments with deltalogs whose effective start precedes the cut.
When the shard coverage A and DML position are known, their effective end must
exceed A. Sorted unique L0 IDs and the local DataVersion commit with the ACK.

Pure StorageV3 shards use no capture objects. For a shard containing unversioned
bases, AckOnce holds their index task slots and definitions stable across the
SegmentMeta read. It writes their frozen file descriptions under the private
capture path. This preserves the deltalogs visible before suffix Flush resumes.

**Known limitation (#56601, Summary L0 Materializer).** Mix compaction may retire a parent
while its replacement is awaiting index completion. Ordinary L0 compaction can
apply a pre-cut delete to that replacement and retire the input L0. The loadable
projection can still select the old parent with an unchanged manifest and cursor.
Capture accepts that parent without waiting for the index. Restoring this snapshot
can therefore expose a deleted row.

## Final callback and recovery

AckAll reads each pinned shard at its own exact version. A frozen parent or L0
can already be Dropped. A missing segment is an integrity failure. If a V3
manifest advanced, use the pinned revision's indexes and BuildIDs. Keep finished
catalog indexes as explicit files only for unchanged columns and IDs missing
from that revision. Discard newer delete statistics so restore can recover
delete counts and bytes from the copied files. For an unchanged revision use
the catalog index summaries. Merge the frozen
unversioned descriptions and L0 deltalogs, then populate the collection metadata
in global callback order. Publish the snapshot and its durable references before
removing private descriptors from every attempt for that snapshot ID. Repeat
cleanup on committed replay even when a lost ACK preceded a pure V3 capture.
Historical BARRIER captures containing a metadata
path and no DataVersion retain their original whole-shard descriptor semantics.

WAL replay rebuilds unacknowledged Flush barriers. Task ACK metadata and resource reservations are recovered
before resource GC admission. Replay after a lost ACK reuses the frozen recipe;
later component snapshots cannot change an already captured Snapshot. Permanent
data corruption remains a failure requiring intervention; it is not repaired
by skipping the shard. Snapshot name reuse never changes the captured ID.

Old Snapshot WAL messages without Barrier retain their legacy interpretation.
The deprecated `ack_sync_up` bool is decoded by the common message layer;
`ack_mode` supersedes it, including the old single-direction SyncUp mode.
All participating producers and consumers must support the barrier protocol
before its strict guarantee is used; it is not a mixed-version guarantee.
This protocol assumes complete source-prefix replication and does not repair
history already lost before Snapshot. TTL evaluation and independent physical
expiry must obey the existing retention/replication contract.

## Replica operations after Restore

A fast business channel can reach DropPartition or Truncate before the
creation callback has registered the collection. The channel's ordered ACKs
already include its CreateCollection or Restore checkpoint. The broadcaster
indexes those durable replica checkpoints by collection ID and channel, and
rebuilds the index before accepting ACKs on recovery. A later shard ACK
retries until the creation callback has durably completed. Control-only
legacy Restores have no such checkpoint.

The shard callback reads collection state **after** that check. Registration
can leave the target in `CollectionRestoring` while the copy job runs.
DropPartition and Truncate then retry before retiring shard data. Their final
callbacks reconcile older persisted shard ACKs by partition ID or per-channel
cut. DropCollection, DropIndex and normal Import also wait for publication
before their first destructive action or job creation. A replay after an
actual collection removal can still finish its idempotent cleanup.

## Validation

Exercise a delayed pre-cut L1 with an early post-cut L1, Delete-only/empty
shards, all L0 flush triggers, control/business copies on one PChannel, independent
PChannels, preceding Import/Restore and concurrent compaction. Inject failure
before/after capture object writes, Task ACK/Any
persistence, then restart and run GC. Restore primary and secondary captures
with different segment layouts and compare logical rows/deletes rather than
local versions or file hashes.

Key packages: `wal/moduleapi`, `wal/recovery`, `wal/vchannel/segment`,
`wal/vchannel/l0materializer`, `streamingcoord/server/broadcaster`,
`datacoord/ddl`, `datacoord/snapshot`, `snapshotio/storage`, and the DataCoord KV
catalog. Any type matching/version conversion belongs to the business decoder;
unknown types fail explicitly and must not silently trigger recapture. The existing [message ACK](message_ack.md),
[broadcast ACK](broadcast_ack_module.md) and
[DataView](../qviews/data_view.md) contracts remain applicable.
