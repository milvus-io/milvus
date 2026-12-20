# Collection Messages

Messages operating on collections, partitions, segments, indexes, snapshots, imports, and DML.

All broadcast messages implicitly carry **SharedCluster** via the Broadcaster.

| Message | Dispatch | ExclusiveRequired | ResourceKey |
|---------|----------|-------------------|-------------|
| CreateCollection | Broadcast: VChannels + CChannel | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| DropCollection | Broadcast: VChannels + CChannel | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| AlterCollection | Broadcast: VChannels + CChannel (AckSyncUp) | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| TruncateCollection | Broadcast: VChannels + CChannel (SYNC_UP) | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| CreatePartition | Broadcast: VChannels + CChannel | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| DropPartition | Broadcast: VChannels + CChannel (SYNC_UP) | Yes (VChannel) | SharedDBName + ExclusiveCollectionName |
| CreateIndex | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName |
| AlterIndex | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName |
| DropIndex | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName |
| CreateSnapshot | Broadcast: All Collection VChannels + CChannel (BARRIER) | Yes | SharedDBName + ExclusiveCollectionName + ExclusiveSnapshotName |
| DropSnapshot | Broadcast: CChannel | No | ExclusiveSnapshotName |
| RestoreSnapshot | Broadcast: target VChannels + CChannel (AckSyncUp); legacy CChannel-only | Yes for target creation | SharedDBName + ExclusiveCollectionName + SharedSnapshotName (local source) |
| DropSnapshotsByCollection | Broadcast: CChannel | No | SharedDBName + SharedCollectionName |
| Import | Broadcast: VChannels + CChannel | No | SharedDBName + ExclusiveCollectionName |
| UpdateImport | Broadcast: VChannels + CChannel | No | SharedDBName + ExclusiveCollectionName |
| CommitImport / RollbackImport | Broadcast: VChannels + CChannel | No | SharedDBName + ExclusiveCollectionName |
| Insert | Single VChannel | No | — |
| Delete | Single VChannel | No | — |
| Upsert | Single VChannel | No | — |
| CreateSegment *(SelfControlled)* | Single VChannel | No | — |
| Flush *(SelfControlled)* | Single VChannel | No | — |
| ManualFlush | Broadcast: collection VChannels + CChannel, AckSyncUp, Unreplicable (`_ur`) | Yes (data VChannels) | SharedDBName + ExclusiveCollectionName |
| AlterLoadConfig | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName |
| DropLoadConfig | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName (or ExclusiveCluster) |
| BatchUpdateManifest | Broadcast: CChannel | No | SharedDBName + SharedCollectionName |
| RefreshExternalCollection | Broadcast: CChannel + collection VChannels (AckSyncUp) | No | — |

## Message Descriptions

- **CreateCollection**: Creates a new collection with its partitions and VChannels.
- **DropCollection**: Drops a collection and all its data, indexes, and load config. Implicitly flushes all growing segments.
- **AlterCollection**: Alters collection properties, description, consistency level, or schema. Schema changes implicitly flush growing segments. Producers use AckSyncUp so recovery schema updates complete before the coordinator callback invalidates Proxy metadata caches; checkpoint publication is independent. When used for **RenameCollection**, the ResourceKey changes to `ExclusiveDBName(srcDB) + ExclusiveDBName(dstDB)` (deduplicated if same DB), blocking all collection DDL in both databases.
- **TruncateCollection**: Flushes earlier growing segments. Compaction checks the broadcaster for active truncates. There is no AckOnce callback. AckAll retires the prefix through each business VChannel's saved local WAL timestamp, waits for QueryView handoff and records each shard's boundary.
- **CreatePartition** / **DropPartition**: Creates or drops a partition. DropPartition seals and flushes all earlier growing segments of the collection on each VChannel. AckAll retires only the requested partition on each business shard and marks the partition Dropping.
- **CreateIndex** / **AlterIndex** / **DropIndex**: Manages indexes on a collection's field. CChannel-only.
- **CreateSnapshot**: Broadcasts to all collection VChannels plus CChannel with BARRIER. The primary allocates SnapshotID before broadcast; replicas reuse it while generating their own local storage snapshot. Flushes earlier L1/L0 data and uses each receiving business channel's message position as the snapshot cut. A callback waits for an earlier asynchronous Restore to make the collection available.
- **RestoreSnapshot**: New messages carry the primary's collection, partition, index and Job IDs. Replicas remap the embedded creation channels and install the source pin locally before starting their own copy Job. Collections become available after local restore publication. Empty legacy bodies restore into an already-created target.
- **DropSnapshot** / **DropSnapshotsByCollection**: CChannel-only snapshot deletion. A replicated DropSnapshot retries while an earlier local restore still holds the source pin.
- **Import**: Initiates a bulk import job for a collection through its broadcast callback; CChannel is excluded from the job's data-channel list.
- **CommitImport** uses durable broadcast checkpoints for per-channel Transform fences before AckAll. AckAll persists those fences on the ImportJob with Committing. For coordinator-owned jobs it publishes imported segment visibility at each business VChannel's own append TimeTick, then persists Completed. The broadcast task retries failures. New jobs carry `commit_by_coordinator=true` and do not require a StreamingNode Flush or per-channel commit RPC. Legacy messages keep the per-channel RPC before BroadcastAckModule Ack and the counter-based checker completion.
- **RollbackImport**: The DataCoord callback marks an uncommitted job Failed; committed jobs are unchanged.
- **UpdateImport**: Assigns the per-file ID ranges to an in-progress import job once preimport reports exact row counts; replicated so both clusters derive identical PK/RowID. DataCoord ack callback only (no local recovery data work).
- **Insert** / **Delete**: DML on a single VChannel. CipherEnabled.
- **Insert V2**: Ordinary Insert uses a row-only message with a distinct header/body. `InsertMessageBody.rows` contains shared `InsertRows`; the body has no delete effects or header result. Historical Insert v0/V1 remains readable.
- **Upsert**: Upsert and partial update combine the same nested `InsertRows` with producer-decided explicit delete effects and optional CAS proof. The partition table places rows in several partitions of one collection/VChannel. Delete scope is independent. Deletes affect strictly older versions; equal-TimeTick duplicates keep existing semantics. Proxy creates one logical message per VChannel, and SN performs physical payload chunking when needed. There is no format or chunk activation setting in 3.1. The prerequisite latest 3.0 release and CDC targets must have complete reading/receiving support before upgrade. See [Unified Insert and Upsert WAL format](../../../design-docs/design_docs/wal/upsert_message.md).
- **CreateSegment** / **Flush**: WAL-generated (SelfControlled). Allocates or seals a growing segment.
- **ManualFlush**: Flushes the collection on the receiving cluster, on either replication role. Broadcasts to all collection VChannels plus CChannel and waits for local L1/L0 completion with AckSyncUp. See [Local Flush Control](../wal/local-flush.md) for ordering between replicated transactions.
- **AlterLoadConfig**: Modifies load configuration — partition set, replica count, load fields, etc. CChannel-only, consumed by QueryCoord.
- **DropLoadConfig**: Removes load configuration, unloading/releasing from query nodes. Uses ExclusiveCluster when part of DropCollection flow.
- **BatchUpdateManifest**: Updates segment manifest versions in batch. Used after compaction or index building. CChannel-only.
- **RefreshExternalCollection**: Submits an external collection refresh job using a pre-allocated job ID from the WAL message. Target business VChannels advance Transform MVCC; the callback persists their TimeTicks with the job. Legacy CChannel-only messages remain consumable. Job completion separately waits for schema publication and QueryView handoff after applying segment results.

The retired `AlterRLSMetadata` and `DropRLSMetadata` wire types remain decodable,
but have no ACK callbacks and do not maintain metadata during replay.

## 3.1 namespace write restriction

Insert V2 and Upsert producers reject namespace-bearing Insert, Upsert and
partial-update requests before WAL append. They also reject writes to
namespace-enabled collections when namespace is omitted. This deliberately
changes the namespace write behavior exposed by released 3.0 SDKs; there is no
legacy producer fallback. Historical records remain readable, namespace reads retain their existing
behavior, and standalone Delete keeps its namespace routing. See the
[WAL format compatibility contract](../../../design-docs/design_docs/wal/upsert_message.md).

## Replication Compatibility

Current producers explicitly mark BatchUpdateManifest, RefreshExternalCollection and ManualFlush with `Unreplicable` (`_ur`). New CreateSnapshot, DropSnapshot and creation-bearing RestoreSnapshot messages replicate through the ordinary DDL path. Their historical WAL records already carrying `_ur` remain skipped; enabling this protocol does not retroactively copy old local snapshots. A zero SnapshotID retains legacy callback allocation. Both clusters' coordinators and the receiving replication path must support the new identity and restore-creation contract before using it. Segment/log/compaction-plan identities remain local, as with ordinary independently materialized replicated data.

The CreateSnapshot callback stores `SnapshotInfo.Replicable` in the catalog and
object metadata only for a nonzero WAL SnapshotID without `_ur`. Historical
snapshots default to false. On a replicating cluster, RestoreSnapshot checks
the current local generation under SharedSnapshotName before preparing the
target. An ID mismatch or a local-only generation returns
`ErrOperationNotSupported`. An unknown topology also stops admission. External
restores use the fingerprint of their self-contained bundle.

A creation-bearing RestoreSnapshot reserves its target in `CollectionRestoring`
until publication or explicit deletion. A permanent failure persists a Failed
Job and releases the source pin. Replay retries pin release without recreating
the target or its indexes. Neither cluster deletes the target on local failure.
Users can remove a failed or in-progress target with the standard replicable
DropCollection WAL broadcast. Its callback clears all indexes and marks the
collection Dropping, allowing immediate name reuse before tombstone GC.
DropPartition, TruncateCollection and individual index drops still wait for
restore publication.

## Data Lifecycle Ordering Invariants

All TimeTick comparisons are within the same PChannel.

### Collection Lifecycle

```
CreateCollection → [CreatePartition | DropPartition]* → DropCollection
```

- **CreateCollection** must precede all other messages targeting this collection.
- **DropCollection** must be the last message. No messages may follow.
- **CreatePartition** must precede Insert/Delete targeting that partition.
- **DropPartition** terminates a partition. No Insert/Delete may target it afterward.
- **AlterLoadConfig** must come after CreateCollection. Referenced partitions must already exist.
- **DropLoadConfig** must come before DropCollection. DropPartition should be preceded by AlterLoadConfig removing the partition from the load set.

### Segment Lifecycle

```
CreateSegment → Insert* → (Flush | ManualFlush | DropPartition | DropCollection | TruncateCollection | FlushAll)
```

- **CreateSegment** must precede any Insert referencing that segment.
- Any message with flush semantics (Flush, ManualFlush, DropPartition, DropCollection, TruncateCollection, FlushAll) seals the segment. No Insert may reference it afterward.

### Import Lifecycle

```
Import → UpdateImport → (CommitImport | RollbackImport)
```

- For the same job, **Import** must precede **UpdateImport**, which must precede **CommitImport** or **RollbackImport**. All are broadcast to the job's data VChannels plus the CChannel, so per-PChannel WAL order enforces the sequence and the CChannel copy gives their ack callbacks a single cluster-wide order.

### Exclusive Lock Rule

DDL messages (CreateCollection, DropCollection, CreatePartition, DropPartition, TruncateCollection, ManualFlush, FlushAll) acquire exclusive locks. While held:
- No DML (Insert/Delete) can append to locked VChannels.
- Successfully appended exclusive operations abort in-flight transactions on locked VChannels, including replicated sessions. Local Flush holds replication admission through its durable abort boundary; CDC can then replay an incomplete source transaction from Begin. See [Local Flush Control](../wal/local-flush.md).

DML (Insert/Delete) acquires **shared** locks — concurrent with each other, blocked by any exclusive lock.

### Example Timeline (single VChannel)

```
CreateCollection(p0)@tt=1                    (creates collection with default partition p0)
  → CreateSegment(seg=100)@tt=3              (WAL-generated)
    → Insert(p0, seg=100)@tt=5
    → Insert(p0, seg=100)@tt=6               (concurrent with tt=5)
    → Delete(p0)@tt=7                        (concurrent with Insert)
  → Flush(seg=100)@tt=8                      (WAL-generated, seg=100 sealed)
  → CreatePartition(p1)@tt=10                (add new partition)
    → CreateSegment(seg=101)@tt=11           (WAL-generated)
      → Insert(p1, seg=101)@tt=13
  → DropPartition(p1)@tt=15                  (exclusive, seals all earlier segments, no more p1 DML)
  → ManualFlush@tt=18                        (exclusive, seals remaining segments)
→ DropCollection@tt=20                       (exclusive, flushes all segments, collection terminated)
```

During replicated Restore, a latest by-ID Describe from another Milvus component
returns a retriable NotReady while the collection is Restoring. This prevents a
following Load callback from treating the collection as dropped and acknowledging
the load without applying it. User describes still hide the collection, and
DescribeCollectionInternal continues to expose the recipe for recovery.
