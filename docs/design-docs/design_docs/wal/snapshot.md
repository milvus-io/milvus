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
observation installs a PChannel Flush barrier **before** dispatching the cut.

Work through the cut, including the Snapshot's required L1 final commits and
complete L0 output, continues. Following L1 pack/final commits and L0 output
must yield until the consuming ACK succeeds. The active WAL L0 materializer
also treats Snapshot as a hard physical batch boundary; no L0 may span it.
Overlapping Snapshot operations sharing a PChannel retain independent barriers
identified by their local message TimeTick. Releasing one ACK never releases
another fence. A collection's allocator uses distinct business PChannels; its
CChannel copy may still share one business WAL and must establish ACK ordering.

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

For each `(SnapshotID, VChannel)`, DataCoord returns `SnapshotShardCapture` with
collection identity, local cut, source identity and immutable metadata path.
Broadcaster stores it as `AckedCheckpoint.ack_once_meta` (protobuf Any), atomically
with that shard's ACK in the same BroadcastTask KV. There is no independent
capture catalog or capture recovery index. Only small identity/path metadata is
stored in the Task; the descriptions themselves retain the existing object
storage format.

While the suffix Flush barrier is held, DataCoord captures a coherent sealed
metadata frontier for that shard, including L0, and writes immutable snapshot
descriptors using the existing Snapshot storage format. Shard descriptors do not
sample mutable collection schema, partition or index definitions. The recipe names exact
binlog/deltalog/manifest/index resources. It does not use a sampled latest
collection DataVersion to infer the cut: local versions describe publication
order, and may never have represented the required isolated prefix without a
barrier. A direct coherent shard projection is the Snapshot-specific view.

Normal compaction may change physical layout while the suffix is blocked. Its
atomic metadata publication must leave a complete frontier: original inputs
with their L0, or their replacement bases/deltas. Selection takes one metadata
snapshot; descriptors and GC protection keep that frontier usable even after
later compaction. Required-resource failures must not become successful empty
captures. Future changes to L0 publication must preserve this invariant.

AckOnce writes description objects first and returns its recipe. Broadcaster
prepares the result and ACK together, persists the complete Task, then returns
success. An uncertain save retains the prepared result for retries. After
restart, a committed ACK necessarily includes its Any, so replay reuses that
recipe without capturing a newer projection. An uncommitted attempt may be
repeated while its WAL barrier and Task assertion remain active; descriptions
from failed attempts are cleaned with the private SnapshotID prefix at completion.
This is not a transaction between object storage and KV, nor a generic
exactly-once guarantee for callback side effects.

## Final callback and recovery

The all-ACK callback verifies that every expected shard has a frozen recipe at
the exact local broadcast cut. It reads those descriptors and produces the
final Snapshot. Under global callback order it fills the collection schema,
active partitions and index definitions, after earlier collection DDL and before
later conflicting callbacks. Dropping partition tombstones are excluded. It never
rescans live SegmentMeta or falls back to Latest().
After final Snapshot metadata and GC references are installed, private capture
descriptors can be cleaned. The assertion is released only after the Task is
durably TOMBSTONE. Before that handoff resources remain protected indefinitely
through transient failures; timeouts do not fabricate successful completion.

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
