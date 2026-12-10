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
| CreateIndex | Broadcast: CChannel. `KV` (primary key): VChannels + CChannel (AckSyncUp) | Yes (data VChannels only, so only `KV`) | SharedDBName + ExclusiveCollectionName |
| AlterIndex | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName |
| DropIndex | Broadcast: CChannel. Header `index_type=KV`: VChannels + CChannel | Yes (data VChannels only, so only `KV`) | SharedDBName + ExclusiveCollectionName |
| CreateSnapshot | Broadcast: All Collection VChannels + CChannel (BARRIER) | Yes | SharedDBName + ExclusiveCollectionName + ExclusiveSnapshotName |
| DropSnapshot | Broadcast: CChannel | No | SharedDBName + ExclusiveCollectionName + ExclusiveSnapshotName |
| RestoreSnapshot | Broadcast to target VChannels + CChannel (AckSyncUp). Legacy messages use CChannel only. | Yes (VChannel) | Target SharedDBName + ExclusiveCollectionName, plus source SharedDBName + SharedCollectionName + SharedSnapshotName for in-cluster restore |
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
| DropLoadConfig | CChannel broadcast for release, inline callback for DropCollection | No | SharedDBName + ExclusiveCollectionName, inherited from DropCollection during cleanup |
| BatchUpdateManifest | Broadcast: CChannel | No | SharedDBName + SharedCollectionName |
| RefreshExternalCollection | Broadcast: CChannel + collection VChannels (AckSyncUp) | No | — |

## Message Descriptions

- **CreateCollection**: Creates a new collection with its partitions and VChannels.
- **DropCollection**: Drops a collection and all its data, indexes, and load config. Implicitly flushes all growing segments.
- **AlterCollection**: Alters collection properties, description, consistency level, or schema. Schema changes implicitly flush growing segments. Producers use AckSyncUp so recovery schema updates complete before the coordinator callback invalidates Proxy metadata caches; checkpoint publication is independent. When used for **RenameCollection**, the ResourceKey changes to `ExclusiveDBName(srcDB) + ExclusiveDBName(dstDB)` (deduplicated if same DB), blocking all collection DDL in both databases.
- **TruncateCollection**: Flushes earlier growing segments. Compaction checks the broadcaster for active truncates. There is no AckOnce callback. AckAll retires the prefix through each business VChannel's saved local WAL timestamp, waits for QueryView handoff and records each shard's boundary. Sets `ever_written` of each VChannel meta back to NEVER, and resets an enabled primary key index in place at the truncate position.
- **CreatePartition** / **DropPartition**: Creates or drops a partition. DropPartition seals and flushes all earlier growing segments of the collection on each VChannel. AckAll retires only the requested partition on each business shard and marks the partition Dropping.
- **CreateIndex** / **AlterIndex** / **DropIndex**: Manages indexes on a collection's field. CChannel-only, except for the primary key index. The CreateIndex and DropIndex headers carry `index_type`.
  - A CreateIndex of type `KV` (`unique=true`) goes to every VChannel of the collection with AckSyncUp. Each StreamingNode decides at the CreateIndex position whether the VChannel is empty (`ever_written` in the VChannel meta), sets `pk_index` when it is, and acks with a `CreateIndexAckResult` in the ack `extra`. The DataCoord callback writes the index state Finished or Failed from these results. The index inspector of the primary cluster broadcasts a DropIndex for a Failed index.
  - A DropIndex whose `index_ids` hold the primary key index, or that drops all indexes of a collection that has one, carries `index_type=KV` and goes to every VChannel. The StreamingNode clears `pk_index` and closes the index.
  - `AlterIndex` on a `KV` index is rejected (`ParameterInvalid`).
  - The control-channel copy of both messages takes the shared lock. See [primary key index DDL](../../../design-docs/design_docs/primary-key-index/ddl.md).
- **CreateSnapshot** allocates a snapshot ID on the primary. Each cluster pins its own DataView at each business VChannel's BARRIER ACK. AckAll publishes a local snapshot under that ID. A replay of the same committed generation succeeds without regenerating it.
- **DropSnapshot** targets the generation ID captured under the name lock. The primary rejects active pins before broadcasting. A replica with local readers hides the name immediately and keeps the deleting generation by ID until the last pin expires or is released. **DropSnapshotsByCollection** retires each visible generation the same way during the CChannel drop callback.
- **RestoreSnapshot** publishes the target collection, partitions and index definitions in one broadcast. Each cluster starts its own copy job before making the target visible. See [Restore ordering and recovery](#restore-ordering-and-recovery).
- **Import**: Initiates a bulk import job for a collection through its broadcast callback; CChannel is excluded from the job's data-channel list.
- **CommitImport** uses durable broadcast checkpoints for per-channel Transform fences before AckAll. AckAll persists those fences on the ImportJob with Committing. For coordinator-owned jobs it publishes imported segment visibility at each business VChannel's own append TimeTick, then persists Completed. The broadcast task retries failures. New jobs carry `commit_by_coordinator=true` and do not require a StreamingNode Flush or per-channel commit RPC. Legacy messages keep the per-channel RPC before BroadcastAckModule Ack and the counter-based checker completion.
- **RollbackImport**: The DataCoord callback marks an uncommitted job Failed; committed jobs are unchanged.
- **UpdateImport**: Assigns the per-file ID ranges to an in-progress import job once preimport reports exact row counts; replicated so both clusters derive identical PK/RowID. DataCoord ack callback only (no local recovery data work). While a cluster has not yet split its copy of a Lance dataset into import files, the callback returns a retriable error, so the message keeps its resource keys until the split ends; see [Lance import](../../../design-docs/design_docs/20261027-lance_import_design.md).
- **Insert** / **Delete**: DML on a single VChannel. CipherEnabled.
- **Insert V2**: Ordinary Insert uses a row-only message with a distinct header/body. `InsertMessageBody.rows` contains shared `InsertRows`; the body has no delete effects or header result. Historical Insert v0/V1 remains readable.
- **Upsert**: Upsert and partial update combine the same nested `InsertRows` with producer-decided explicit delete effects and optional CAS proof. The partition table places rows in several partitions of one collection/VChannel. Delete scope is independent. Deletes affect strictly older versions; equal-TimeTick duplicates keep existing semantics. Proxy creates one logical message per VChannel, and SN performs physical payload chunking when needed. There is no format or chunk activation setting in 3.1. The prerequisite latest 3.0 release and CDC targets must have complete reading/receiving support before upgrade. See [Unified Insert and Upsert WAL format](../../../design-docs/design_docs/wal/upsert_message.md).
- **CreateSegment** / **Flush**: WAL-generated (SelfControlled). Allocates or seals a growing segment.
- **ManualFlush**: Flushes the collection on the receiving cluster, on either replication role. Broadcasts to all collection VChannels plus CChannel and waits for local L1/L0 completion with AckSyncUp. See [Local Flush Control](../wal/local-flush.md) for ordering between replicated transactions.
- **AlterLoadConfig**: Modifies load configuration — partition set, replica count, load fields, etc. CChannel-only, consumed by QueryCoord.
- **DropLoadConfig** releases the collection from query nodes. A standalone release follows the restore state checks. DropCollection invokes this callback under its own broadcast lock so it can release a restoring or failed target.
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

New CreateSnapshot and DropSnapshot messages replicate with a stable `snapshot_id`.
Legacy records with `Unreplicable` (`_ur`) remain skipped. On local replay a zero
ID uses the original allocation or name lookup. New in-cluster RestoreSnapshot
messages carry the same source generation. A replicating cluster rejects
local-only generations and external restores before broadcast. A standalone
cluster can restore local-only snapshots and marks external restores `_ur`.
BatchUpdateManifest, RefreshExternalCollection and ManualFlush still set `_ur`.

## Restore ordering and recovery

1. Resolve the source database and collection by ID. Acquire the target's
   `SharedDBName` and `ExclusiveCollectionName` together with the source's
   `SharedDBName`, `SharedCollectionName` and `SharedSnapshotName` in a single
   broadcast request. Recheck the source identity, target availability and
   snapshot generation while holding these keys. Validate the recipe, indexes
   and target channel availability before writing to the WAL.
   Snapshot recipes include user index definitions and their builds. The
   target builds its own implicit PK lookup (`-fieldID`), even when the same
   field also has a user index.
2. The secondary maps the collection body's physical and virtual channels to
   the local broadcast targets. Each RootCoord derives start positions from
   the local append results. Both clusters map source to target shards by
   numeric VChannel index. Legacy channel lists without parsable indices use
   lexical order.
3. The callback creates a hidden `CollectionRestoring` target with initial
   DataView `(1,0)` and the restore cut as both transform frontiers. For an
   in-cluster restore, it pins `snapshot_id` locally using `job_id`. New WAL
   headers leave `pin_id` zero. Replay reuses an existing pin or durable job.
   A deleting generation remains readable by ID while pinned. Older messages
   and jobs retain their original pin or name lookup.
4. Completion publishes the target. Permanent failure moves it to
   `CollectionRestoreFailed`, which keeps its name and quota reserved. Other
   collection DDL waits with `ErrServiceNotReady` while restoring. After
   failure, release file resource references. Apply replicated renames, database
   moves and alias changes so names, grants and aliases track the primary.
   For other mutations, log the collection ID and message type, increment
   `restore_failed_ddl_skipped_total` and acknowledge without applying the DDL.
   A CreateSnapshot business ACK pins the existing DataView on a failed or
   dropping target so the shard queue can advance.
5. Replicated DropCollection can retire either hidden state. Its inline load,
   index and snapshot cleanup runs normally. The checker aborts copy and
   restore compaction work, retires private segments and releases the source
   pin. The name can be reused once the old target enters Dropping.

CopySegment retries preserve target segment IDs. Before dispatch, DataCoord
persists cleanup prefixes, a fresh task version and the worker assignment.
Each dispatch uses fresh index build IDs. A failed worker leaves cleanup to
the versioned DropCopySegment request, which joins all copy workers and
finishes cleanup before acknowledging. A transport error during removal
keeps the same assignment for retry. An admitted result cannot be dispatched
again. Version zero supports older workers.

## Data Lifecycle Ordering Invariants

All TimeTick comparisons are within the same PChannel.

### Collection Lifecycle

```
(CreateCollection | RestoreSnapshot) → [CreatePartition | DropPartition]* → DropCollection
```

- **CreateCollection** or a collection-creating **RestoreSnapshot** establishes the collection before subsequent messages.
- **DropCollection** must be the last message. No messages may follow.
- **CreatePartition** must precede Insert/Delete targeting that partition.
- **DropPartition** terminates a partition. No Insert/Delete may target it afterward.
- **AlterLoadConfig** must come after CreateCollection. Referenced partitions must already exist.
- **DropCollection** runs the DropLoadConfig callback before retiring collection metadata. DropPartition should be preceded by AlterLoadConfig removing the partition from the load set.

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
