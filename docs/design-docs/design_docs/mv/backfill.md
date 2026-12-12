# Historical backfill for a materialized view

Each source VChannel `i` has one cut, the TimeTick `B_i` of its CreateMaterializedView WAL record. Backfill would reconstruct matching rows from inserts and deletes with effective timestamps below `B_i`. Online maintenance handles writes above `B_i`. Transactions use their commit TimeTick.

## Current behavior

Create uses SyncUp. Each shard installs the binding, seals earlier segments and waits for final L1 publication and the complete L0 delete prefix. Replay and IDF respect the same segment boundary. Later flushes can proceed. Create starts online maintenance without pinning a DataView or running backfill.

The [historical projector](../../../../internal/streamingnode/server/wal/materializedview/history.go) processes decoded batches offline.

1. `NewHistoryProjector` binds the definition to the source schema, looks up `B_i` by source VChannel and maps the source partition ID to its target ID. The caller supplies complete decoded delete batches, including all-partition deletes. The projector keeps the latest delete `d < B_i` per primary key.
2. `ProjectRecord` takes a borrowed `storage.Record`, a segment commit timestamp and an allocated target segment ID. A nonzero import commit timestamp overrides stored row times. A delete hides a historical row at effective time `t` exactly when `t < d < B_i`. An upsert replacement at `d` survives.

The projector reads system columns and resolves bound fields by ID, including renamed and predicate-only fields. It applies the online predicate and ordered projection to surviving rows with `t < B_i`, preserving row IDs, primary keys and effective timestamps. It returns owned columns, possibly empty, without appending to the WAL.

## Proposed backfill

RootCoord selects `OptBuildBroadcastAckBarrier()` and `OptBuildBroadcastDataViewAnchor(sourceID)` on the existing Create broadcast. Participants must support the [two-sided Barrier](../wal/broadcast_ack_mode.md) and the shared `DataViewAnchor` contract proposed for snapshots. No new public API, WAL marker or Snapshot object is needed. Drop keeps SyncUp.

### Capture each shard at its own ACK

1. **Close the prefix.** RecoveryStorage fences the source VChannel before dispatch. The ACK waits for final publication or retirement of every earlier L1 segment and registration of all preceding delete groups. Create ends a physical [L0 batch](../wal/l0_materializer.md) even when queued, so no L0 spans the cut.
2. **Fence later flushes.** L1 pack writes, final commits and L0 output past `B_i` yield until the shard's consuming ACK is durable. DML append and scanning continue. Replay restores unfinished fences. Each shard resumes independently of the global checkpoint, final callback and backfill.
3. **Pin the bases.** `AckOnce` runs in VChannel order after earlier DDL takes effect, including publication of imports and asynchronous restores. DataCoord synchronously publishes the [reconciled loadable projection](../qviews/data_view.md#compaction-admission-and-recovery-frontier) and pins its collection DataVersion `D_i` under the same lock. Parents can remain loadable while a replacement awaits indexing. If compaction changes the selected bases during validation, retry under the fence.
4. **Commit the cut.** The Broadcaster saves `B_i`, `D_i` and any frozen file references atomically with the local ACK in the existing `BroadcastTask`. Keep tentative pins across uncertain writes. Duplicate ACKs reuse the committed pair. The ControlChannel only orders the final callback.

Read **only shard `i` from `D_i`**. Shards can pin different versions of the same collection. Each selection must be complete and free of overlap.

For StorageV3, take the segment ID, exact manifest revision and cursor `C(s)` together. Each relevant transform through `C(s)` is reflected in that base or cannot affect its rows. For legacy unversioned bases, freeze the matching binlogs, deltalogs, commit metadata and cursor at ACK. Protect the exact revisions and files durably before acknowledging. GC sweeps already in flight must honor that protection.

### Transfer the pins to DataCoord

After all ACKs, the final callback creates a durable DataCoord job keyed by target ID. It stores the source ID, bound definition, partition ID pairs, per-channel `(B_i, D_i)` and frozen file references. The job acquires its own exact DataView and file references before the Broadcaster can tombstone the task or release its pins. Shards can share a DataView reference per `(sourceID, D_i)`.

Recovery re-pins the original versions and files of unfinished broadcasts and jobs before GC starts. Never substitute the latest version. Keep the job's pins throughout offline work and retries. Release them only after publication or durable cancellation, once workers and readers have drained.

### Retain and replay source deletes

Standalone L0s are absent from DataView membership. A replacement can absorb a delete and retire its L0 while the pinned view still selects the old parent. Scanning only active L0s would miss that delete. Keep the metadata and delta files of committed L0s discoverable across restarts, even after compaction marks them `Dropped`.

Compute a GC floor per live `(collectionID, VChannel)` using the [Transform frontier](../qviews/transform_start_after_timetick.md).

- For each DataVersion `D`, the shard's `transform_start_after_timetick` is `F(D) = min(W, A)`. `W` is the WAL frontier certified at final L1 publication. `A` is the minimum `C(s)` across all selected bases and partitions, or `W` for an empty shard.
- The floor is `min_D F(D)` over all retained versions. Count the latest version, pinned versions, unreferenced versions readers can still acquire and temporary tombstones pending catalog deletion. Since `F` never decreases, the oldest retained version suffices.

For a retired L0, let `E` be its last effective delete time. Reclaim it only if `E <= floor` and the existing expiry, physical WAL checkpoint, pause, import, restore, snapshot, reader, index and lineage checks pass. Keep the L0 until recovery completes and both bounds are trustworthy. On an idle shard with only deletes, `W` can stall and delay GC. Terminal cleanup requires a confirmed drop and drained readers.

For each pinned base, `floor <= F(D_i) <= C(s)`. Any required delete `d > C(s)` implies `E >= d > floor`. Jobs can omit L0 IDs only with proof that retention covered the entire required interval from the start. Enabling this rule cannot restore previously collected files. An unverified prefix, unknown cursor, missing version or unreadable file blocks publication.

Combine each base's own deltalogs with individual deletes `C(s) < d < B_i` from active and compacted L0s. Match the source collection, VChannel and partition ID, including all-partition deletes. Exclude unpublished and aborted inputs. Pass the decoded batches to the projector. Queries continue to use [TransformLog only](../qviews/pure_transform_subscription.md).

### Protect post-cut deletes on the target

For `score >= 80`, key 7 qualifies with score 90 at tick 40. After `B_i = 50`, an upsert at tick 60 changes its score to 10. The target receives a delete and no insert. Losing that delete would resurrect key 7 during backfill.

The target needs its own durable bound from creation, before the first target DataView publication. Start each empty shard at `W = A = B_i`. As in `pendingTransformBounds`, cap incoming WAL certificates at `B_i` to keep `F <= B_i` without regression. Restore the bound before recomputation. This keeps post-cut deletes in the shared source TransformLog while online ingestion, flush and L0 materialization continue.

Defer target L0 retirement on this shard, including the fast finish when compaction finds no eligible segments. Once the prefix is validated, historical bases carry `C = B_i` and preserve effective row timestamps. Resume retirement and release the bound only when all historical bases can participate in compaction or the shard has durably completed with no output.

### Publish and serve the complete view

Stage files outside the serving set. Persist the chosen target segment IDs or explicit empty completion per shard, partition and input range. Once every shard completes, revalidate target and partition IDs. Atomically publish the historical segments and coverage marker alongside current online data and delete coverage, even for an empty result. Recovery reuses completed ranges and any committed publication.

RootCoord releases DDL locks after the final callback, before waiting for backfill. Synchronous Create succeeds at publication for an unloaded target. Block reads from creation until every required shard and replica serves an Up QueryView covering the publication. For a loaded target, Create also waits for this [QueryView handoff](flush-and-query-handoff.md). Equivalent retries join the same job. A client timeout leaves it running.

Drop fences stale publishers by ID and cancels the job. Drain workers and readers before reclaiming staged files and releasing pins. A cascading drop completes this sequence before tearing down source DataViews. Recreated targets and partitions have new IDs. Legacy online-only MVs require explicit recreation or migration to gain historical coverage.
