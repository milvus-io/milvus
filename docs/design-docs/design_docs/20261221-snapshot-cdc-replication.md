# Snapshot CDC Replication Design (CreateSnapshot, DropSnapshot & RestoreSnapshot)

- Issue: #44358
- Baseline: `milvus-io/master` (post-`#56896` `3979831fcd`) & lightweight replication flow proven in `44358-snapshot_refactor`
- Prerequisite: Phase 0 (`BARRIER` pin vs `ForcePromote` deadlock fix in `56722-barrier_force_promote`)
- Status: Draft (Converged on Lightweight CDC Baseline)
- Date: 2026-12-22

---

## 1. Background and Goals

Milvus provides collection-level point-in-time backup and fast recovery through `CreateSnapshot`, `DropSnapshot`, `DropSnapshotsByCollection`, and `RestoreSnapshot`. On `master`, these snapshot broadcasts still carry `Unreplicable` (`_ur`), preventing CDC primary-secondary clusters from replicating snapshots or snapshot restores.

This design adopts the **lightweight CDC replication path** established in `44358-snapshot_refactor` (primary-allocated `snapshot_id` in WAL headers, ~29-line channel-name localization in `replicate_service.go`, and **zero changes** to `ReplicateConfigurationMeta` / `ChannelManager` / `streaming.proto`), and converges two implementation stages to close every architectural and correctness gap:

- **Stage 1 — `CreateSnapshot` + `DropSnapshot` Refactor and CDC Replication**:
  1. Strictly reuse `#56896`'s native `BARRIER` broadcast mode and **`broadcaster.DataViewSource` without modifying that generic abstraction** (removing the custom `Pin(kind, id, ver)` / `CheckMissing` changes that `snapshot_refactor` introduced in Broadcaster).
  2. Capture each shard's StorageV3 L1/L2 bases and exact manifest revisions from its pinned `DataViewOfShard` (retaining `CommitImport` late-publication base capture and `LastTruncateTimeTicks` / live-partition filtering), and compute L0 delete coverage strictly with **`F_v = min(W_v, A_v)`** rather than `A_v` alone.
  3. Sink pinned-DataView manifest/index/stats/L0 anti-GC protection into the general **`DataCoord` + `DataViewManager`** layer rather than Broadcaster-hooked snapshot file pins.
  4. Enable CDC replication for `CreateSnapshot` and `DropSnapshot` (carrying primary-allocated `snapshot_id`, removing `_ur`), and transition `DropSnapshot` to **`SnapshotStateDeleting`** so new pins are immediately rejected while existing active local pins keep GC/read protection until unpinned or expired.

- **Stage 2 — `RestoreSnapshot` CDC Replication and Async Restore State-Machine Closure**:
  1. Enable CDC replication for in-cluster `RestoreSnapshot` (`external=false`) using the single-broadcast collection-creation recipe and `replicate_service.go` channel localization; reject `external=true` on replicating clusters.
  2. Complete source-table lock ordering (`RestoreSnapshot` vs `DropCollection(source)` / `DropSnapshot` / `RenameCollection(source)`) by adding source DB/collection keys to the single broadcast lock and pinning the source snapshot locally in the symmetric `ApplyRestoreCollection` callback.
  3. Keep `SnapshotInfo.replicable` strictly as the protocol-generation guard against legacy `_ur` / local-only snapshots (no `replicated_cluster_ids` or `ReplicateConfigurationMeta` topology guards; cross-topology baseline alignment remains the responsibility of the `backup/restore` workflow, consistent with all other Milvus CDC objects).
  4. Add **preflight VChannel validation** (extending `validateRestoreSnapshotRecipe` with target `AvailableInReplication` checks and shard-index deterministic channel mapping).
  5. Close the `CollectionRestoring` lifecycle **without any out-of-band local `AbortRestoreCollection`**: allow standard replicable `DropCollection` to clean up restoring or failed collections.
  6. Explicitly separate **restore in progress (`CollectionRestoring`)** from **restore permanently failed (`CollectionRestoreFailed`)**, so a permanent restore failure on a secondary never causes subsequent replicated DDLs (or `CreateSnapshot` BARRIER ACKs) to hold locks/lanes indefinitely and deadlock `DropCollection`.
  7. Harden re-entrant **`CopySegment` retry attempt cleanup isolation** on top of `restore_retry.go` without rewriting `CopySegmentJob.IdMappings` or violating `path_contract.md`.

### 1.1 Non-Goals & Strict Boundaries

- **Zero modification to `broadcaster.DataViewSource`**: `internal/streamingcoord/server/broadcaster/broadcaster.go` keeps `{qviews.DataViewRefProvider, Refresh func(context.Context, int64) (qviews.DataViewRef, error)}` unchanged.
- **Zero modification to `ReplicateConfigurationMeta` / `ChannelManager` / `streaming.proto`**: Replication control-plane metadata remains completely agnostic to Snapshot.
- **No out-of-band local `AbortRestoreCollection`**: All collection teardowns travel through standard replicable `DropCollection`.
- **Phase 0 (`BARRIER` pin vs `ForcePromote` deadlock)** is resolved independently in `56722-barrier_force_promote` and is a deployment prerequisite.
- **`external=true` restore under CDC**: Rejected on replicating clusters; retains existing `_ur` behavior on standalone clusters.

---

## 2. Replication Layer Impact (Minimal & Surgical)

To keep the CDC core minimal and avoid coupling replication infrastructure to Snapshot:

1. **WAL Message Headers (`pkg/proto/messages.proto`)**:
   - `CreateSnapshotMessageHeader`: add `int64 snapshot_id = 5` (primary-allocated before broadcast; `0` retains legacy callback allocation).
   - `DropSnapshotMessageHeader`: add `int64 snapshot_id = 3` (exact generation match to prevent same-name Drop/Recreate ABA; `0` retains legacy name lookup).
   - `RestoreSnapshotMessageHeader`: add `int64 snapshot_id = 10` (exact source snapshot generation; `0` retains legacy name lookup).
2. **Secondary Replicate Channel Localization (`internal/distributed/streaming/replicate_service.go`)**:
   - Add one `case message.MessageTypeRestoreSnapshot:` branch (~29 lines total), reusing `overwriteCollectionChannels` (shared with `overwriteCreateCollectionMessage`) to map `body.Collection.PhysicalChannelNames` and `VirtualChannelNames` to the secondary cluster's PChannels.
   - No changes to `ChannelReplicator`, `ReplicateManager`, `ReplicateConfigurationMeta`, `ChannelManager`, or `streaming.proto`.
3. **Message-Level Replication Opt-In**:
   - Stop setting `.WithUnreplicable()` (`_ur`) on newly constructed `CreateSnapshot`, `DropSnapshot`, and in-cluster `RestoreSnapshot` (`external=false`) messages.
   - Existing WAL records carrying `_ur` remain skipped by CDC automatically.

---

## 3. Stage 1: `CreateSnapshot` + `DropSnapshot` Refactor and CDC Replication

### 3.1 `CreateSnapshot` Admission & `BARRIER` Broadcast

#### Primary Entrance (`internal/datacoord/services.go`)

1. Acquire the existing broadcast lock set via `broadcast.StartBroadcastWithResourceKeys`:
   - `SharedDBName(dbName)`
   - `ExclusiveCollectionName(dbName, collectionName)`
   - `ExclusiveSnapshotName(collectionID, snapshotName)`
2. Under the lock:
   - Re-check collection `IsCreated()`, database and collection names, and snapshot name absence (`ErrSnapshotNotFound` only; surface all other errors).
   - Run `validateSnapshotBases(ctx, collectionID)` before allocating an ID or writing a durable barrier: require StorageV3 bases with positive manifest revisions (`version > 0`), checking both live bases and the loadable projection (to catch retired fallback parents). Empty shards and L0-only shards still require `common.storage.useLoonFFI=true`.
   - Pre-allocate `snapshotID` via `Allocator.AllocID(ctx)`.
3. Broadcast `CreateSnapshotMessageV2` to `coll.VChannelNames` (+ automatic CChannel):
   - `AckMode`: `message.OptBuildBroadcastAckBarrier()`
   - Replicable: **no** `.WithUnreplicable()`
   - Header: `{CollectionId, Name, Description, CompactionProtectionSeconds, SnapshotId: snapshotID}`

#### StreamingNode Consumption & Unmodified `#56896` BARRIER Pinning

1. **SN Append (`shard_interceptor.go`)**: Acquires exclusive VChannel lock, fences segment allocation, and seals earlier growing L1 segments.
2. **SN Consume (`recovery` / `l0materializer` / `BroadcastAck`)**:
   - Installs per-VChannel `BARRIER` fence at local TimeTick `T_v`.
   - Allows all L1 final commits and L0 materializations `<= T_v` to finish (`CreateSnapshot` is a hard L0 batch boundary; no L0 mixes deletes across `T_v`).
   - Fences all L1/L0 persistence `> T_v` on VChannel `v` until VChannel `v`'s consuming ACK returns success.
3. **Broadcaster Business ACK (`internal/streamingcoord/server/broadcaster/data_view.go` — UNMODIFIED)**:
   - Calls existing `source.pin(ctx, v)` -> `DataCoord.refreshBroadcastDataView(ctx, collectionID)`:
     - Waits (`ErrServiceNotReady`) if `collection` is not yet `IsCreated()` (covering replica arrival before `CreateCollection` or before an async `RestoreSnapshot` publishes the collection).
     - Calls `RecomputeNowWithRef` and returns `DataViewRef`.
   - Persists `AckedCheckpoint{MessageId, LastConfirmedMessageId, TimeTick: T_v, AckDataVersion: ref.Version()}` and retains `ref` until durable `TOMBSTONE`.
   - On Coordinator restart, `MixCoord` invokes `broadcast.AttachDataViews` **before** DataCoord starts GC, so every unfinished (non-`TOMBSTONE`, non-`DONE`) BARRIER task is guaranteed to find its persisted `AckDataVersion` in `DataViewManager` via exact `Get` without needing any `CheckMissing` hook on `broadcaster.DataViewSource`.

### 3.2 Generating Snapshot from Per-Shard Pinned `DataView` (`AckAll`)

In `CreateSnapshotV2AckCallback` -> `SnapshotManager.CreateSnapshotFromAck` -> `ServerHandler.GenSnapshotFromDataViews`:

#### 3.2.1 Replay Idempotency & Replicable Marker

- **Replay Idempotency**: Under `createSnapshotLocks.Lock(collectionID)`, if a `COMMITTED` snapshot with `(collectionID, name)` already exists:
  - When `header.SnapshotId != 0 && existing.Id == header.SnapshotId`, an ACK must also match `existing.Replicable` or return `ErrDataIntegrity`. Matching replays and legacy calls without an ACK return `(existing.Id, nil)`.
  - When `header.SnapshotId != 0 && existing.Id != header.SnapshotId`: a replicated create may replace a local-only generation. Commit the new generation and mark the old one deleting in one catalog transaction. Existing pins keep the old generation readable by ID. Other conflicts return `ErrDataIntegrity`.
- If a pinned or late-imported base has an unsupported storage version or no committed revision, log the error and acknowledge the barrier. Return transient I/O and integrity errors for retry.
- **Replicable Protocol Marker (`SnapshotInfo.replicable`)**:
  - `replicable = !result.Message.IsUnreplicable() && header.GetSnapshotId() != 0`.
  - Records only whether this snapshot generation was created via the replicable WAL protocol (with a primary-allocated stable `snapshot_id`). `SnapshotInfo` does **not** store cluster topology lists; baseline synchronization across topology additions/migrations belongs to the `backup/restore` workflow.

#### 3.2.2 L1/L2 Base Selection (Pinned `DataView` + Late `CommitImport` Capture)

For each business VChannel `v` with local cut `T_v` and borrowed `dv := ack.DataView()`:
1. Locate `shard := findShard(dv, v)` (missing shard fails with `ErrDataIntegrity`).
2. **Pinned Bases**: For each partition and `(segID, manifestVer)` in `shard`:
   - Exclude partitions confirmed `Dropping` in the CChannel-ordered `coll.DroppingPartitions` (a fast shard could have pinned before a preceding `DropPartition` `AckAll` ran); fail on an unexplained missing partition.
   - Exclude bases retired by a preceding `TruncateCollection` (`retiredByTruncate(info, coll.LastTruncateTimeTicks[v])`).
   - Require `info.StorageVersion == StorageV3` and `manifestVer > 0`, with `currentManifestVer >= manifestVer`.
   - Construct exact pinned manifest path `packed.MarshalManifestPath(base, manifestVer)`. If `currentManifestVer > manifestVer`, rewind/resolve index BuildIDs and stats at `manifestVer` (preserving catalog-backed explicit index files only for unchanged columns absent from `manifestVer`).
3. **Late `CommitImport` Base Capture** (retained from `snapshot_refactor`):
   - An earlier `CommitImport` finishes `AckAll` before `CreateSnapshot` `AckAll`, even if a fast replica shard pinned `CreateSnapshot` before `CommitImport` `AckAll` published those imported bases into `DataView`.
   - After reading pinned bases, scan `SegmentMeta` on `(collectionID, v)` for visible, non-L0, non-compaction-created flushed segments with `0 < CommitTimestamp < T_v`, live partition, `!retiredByTruncate`, and no ancestor already in `seen` (`hasPinnedSnapshotAncestor`), sorted by ascending `SegmentID`, and append them at their committed StorageV3 revision.
   - While `HasPendingBroadcast(collectionID, MessageTypeCreateSnapshot)` is true, compaction policies defer new Mix/L0/clustering/force-merge/visible-sort admissions on `collectionID` so neither pinned bases nor late-published import bases are replaced before `AckAll` reads them (matching the existing `HasPendingBroadcast(TruncateCollection)` pattern).

#### 3.2.3 L0 Delete Selection Using `F_v = min(W_v, A_v)`

For each business VChannel `v`:
1. Compute the shard's canonical delete-coverage lower bound directly from the pinned `shard`:
   ```go
   W := shard.GetGrowingTransformStartAfterTimetick()
   A := shard.GetCompactedTransformStartAfterTimetick()
   F := min(W, A)
   ```
   **Why `F = min(W, A)` instead of `A` alone**:
   - `F = min(W, A)` is the monotonic shard coverage frontier across all DataView versions (`docs/design-docs/design_docs/qviews/transform_start_after_timetick.md`) and matches `DataViewRetention`'s GC floor.
   - Using `A` alone risks under-selecting L0 deletes when `W < A` (e.g., empty/out-of-order flush or pending import fence bounding `W`), whereas `F = min(W, A)` is provably conservative and aligned with DataView retention.
2. Select all L0 segments on `(collectionID, v)` with nonempty deltalogs satisfying:
   - `!seg.GetIsImporting() && seg.GetState() != SegmentState_Importing`
   - `!retiredByTruncate(seg, coll.LastTruncateTimeTicks[v])` (excludes any L0 at or before the last completed `TruncateCollection` on `v`, including previously compacted L0s)
   - Lifecycle state: `seg.GetState() == SegmentState_Flushed || (seg.GetState() == SegmentState_Dropped && seg.GetCompacted())`.
     - Because `#56896` moved `TruncateCollection` and `DropPartition` retirement strictly into CChannel-ordered `AckAll` (no business `AckOnce` callbacks), no later `Truncate`/`DropPartition` can retire an L0 before an earlier `CreateSnapshot`'s `AckAll` finishes; and any earlier `DropPartition` / `TruncateCollection` has already updated `coll.Partitions` / `coll.LastTruncateTimeTicks[v]` before `CreateSnapshot`'s `AckAll` runs. Thus no extra per-segment `l0_invalidated_at_timetick` field is needed.
   - Partition check: `seg.PartitionID == common.AllPartitionsID` or `seg.PartitionID` is in `SnapshotInfo.PartitionIds`.
   - Coverage window:
     ```go
     end := meta.SegmentEffectiveDmlTs(seg)
     eligible := meta.SegmentEffectiveTs(seg) < T_v && (end == 0 || end > F)
     ```
   - Assert `end <= T_v` (since `CreateSnapshot` is a hard L0 batch boundary, an L0 spanning `T_v` is a data-integrity error).

### 3.3 General Pinned-DataView Anti-GC Layer (`DataCoord` / `DataViewManager`)

Instead of adding Snapshot-specific file-pin hooks into `Broadcaster`, pinned-DataView file/manifest protection lives entirely in the general `DataCoord` + `DataViewManager` layer and uniformly protects both `BARRIER` pins and serving `QueryView`s.

#### 3.3.1 Protection Snapshot API on `dataview.Manager` (`internal/dataview/`)

```go
type RetainedDataViewProtection struct {
    // Existing ReferencedSegments: all segments in any non-tombstone DataView version.
    Segments map[int64]struct{}
    // Segments pinned by at least one active DataViewRef (refs.count > 0) ->
    // deduplicated pinned manifest versions (> 0).
    PinnedManifestVersions map[int64][]int64
    // Per-vchannel minimum F = min(W, A) across all non-tombstone versions
    // (generalizing DataViewRetention across all PChannels).
    MinRetainedTransformStarts map[string]uint64
    // Collections skipped due to lock contention during snapshot; GC fails closed for these.
    BusyCollections map[int64]struct{}
}

func (m *dataViewManager) SnapshotGCProtection() RetainedDataViewProtection
```

#### 3.3.2 Integration Across DataCoord GC Sweeps (`internal/datacoord/gc/`)

Snapshot `dvProt := gc.Meta.DataViewManager.SnapshotGCProtection()` per sweep (failing closed for `BusyCollections`):

1. **`RecycleDroppedSegments` (L1/L2 & L0)**:
   - L1/L2: Keep existing `ReferencedSegments` + `dataViewCompactionProtection` + `RetainsGrowingSource`.
   - L0: For a Dropped L0 (`Compacted == true`), retain it while its `end := SegmentEffectiveDmlTs(seg)` is `0` or `end > dvProt.MinRetainedTransformStarts[vchannel]` (or `vchannel` is missing / collection is busy for a live collection). Once the oldest retained DataView's `F = min(W, A)` passes `end`, the L0 is eligible for normal GC.
2. **Pin-Safe Two-Phase `recycleManifestSegmentIndexes` (Avoids GC Starvation on Loaded Collections)**:
   - Today `garbage_collector.go:2150-2175` deletes physical index files **before** retracting the build from the manifest. If a pinned `M_pin` still references `buildID`, deleting files first corrupts `M_pin`.
   - **Rule**: Because loaded collections always hold a `QueryView` `DataViewRef` on `latest`, we must NOT blindly block all index GC whenever `refs.count > 0`. Instead:
     - **Phase 1 (Logical Retract)**: Retracting a deleted/superseded `buildID` from the **current** manifest (`M_curr -> M_curr+1`) is always safe because historical `M_pin` manifests are immutable. Advancing `M_curr` allows `DataView` and `QueryView` to converge past `M_pin` and release the old ref.
     - **Phase 2 (Physical Delete)**: Retain the deleted `SegmentIndex` tombstone row and defer `RemoveObjectFiles` for `buildID` while any `M_pin` in `dvProt.PinnedManifestVersions[segID]` (or `SnapshotMeta.IsBuildIDGCBlocked`) still references `buildID`. Once all refs move past `M_pin`, the next GC sweep deletes the files and removes the `SegmentIndex` row.
3. **`recycleRecordOnlySegmentIndex` / `RecycleUnusedIndexFilesV0` / `recycleUnusedIndexFilesV1` / V3 `_index` Orphan Scan**:
   - Check `dvProt.PinnedManifestVersions[segID]` alongside `SnapshotMeta.IsBuildIDGCBlocked`. If `buildID` is referenced by any pinned `M_pin` (or `segID` belongs to a busy collection), skip deletion.
4. **Historical Text / JSON Stats & Index GC (`RecycleUnusedTextIndexFiles`, `RecycleUnusedJSONStatsFiles`, `RecycleUnusedJSONIndexFiles`)**:
   - Skip deleting older versions `i < currentVersion` if `segID` has a pinned `M_pin < seg.CurrentManifestVersion()` (or belongs to a busy collection). Once all pinned views converge to `currentManifestVersion`, old versions are reclaimed normally.
5. **V3 Manifest & TEXT LOB GC (`internal/datacoord/gc/lob.go`)**:
   - Include every `M_pin` in `dvProt.PinnedManifestVersions[segID]` (as well as published snapshot manifest revisions) when collecting live manifest LOB references, and fail closed if a pinned manifest revision is unreadable.
6. **Queued Delete Worker Recheck**:
   - Workers executing queued object removals recheck `SnapshotMeta` and `DataViewManager` protection before physical `Remove`, closing the scan-to-delete TOCTOU window (consistent with `path_contract.md`).

### 3.4 `DropSnapshot` & `DropSnapshotsByCollection` with `SnapshotStateDeleting`

#### Primary Entrance (`internal/datacoord/services.go`)

1. Acquire `SharedDBName + ExclusiveCollectionName + ExclusiveSnapshotName`.
2. Re-check snapshot existence (idempotent success on `ErrSnapshotNotFound`); capture exact `snapshotID := info.GetId()`.
3. Preserve the primary pre-flight `HasActivePins` check under the exclusive lock: reject synchronously with `ErrSnapshotPinned` if active pins exist on primary.
4. Broadcast `DropSnapshotMessageV2` to CChannel with `SnapshotId: snapshotID` and **no `.WithUnreplicable()`**.

#### Callback Semantics: Non-Blocking `SnapshotStateDeleting` (`internal/datacoord/snapshot/meta.go`, `gc/garbage_collector.go`)

When `DropSnapshotV2AckCallback` runs (especially on a secondary where an earlier replicated `RestoreSnapshot` or local `ExportSnapshot` / `PinSnapshotData` may still hold an active local pin on `snapshotID`):

1. Resolve target snapshot by exact `header.SnapshotId` (falling back to `(collectionID, name)` only when `SnapshotId == 0` for legacy WAL messages). If absent or already `SnapshotStateDeleting`, return `nil` (idempotent).
2. Under the snapshot's `pinLock`:
   - Reap any already-expired pins.
   - Persist `SnapshotInfo.State = SnapshotStateDeleting` **keeping any remaining active `PinIds` / `PinExpireAtMs` intact**.
   - **Immediately remove `(collectionID, name)` from the name index (`SnapshotName2ID`) and user-visible collection listing (`CollectionID2Snapshots`)**:
     - No new `PinSnapshot`, `RestoreSnapshot`, `ExportSnapshot`, `DescribeSnapshot`, or `ListSnapshots` can match this snapshot by name anymore.
     - A subsequent `CreateSnapshot` reusing the same name succeeds immediately on both primary and secondary without colliding.
     - `DropSnapshot` callback returns `nil` immediately and releases `ExclusiveCollectionName` + `ExclusiveSnapshotName` (never stalling replication on a slow local restore/export or long-TTL local pin).
   - **If `activePins == 0`**: Proceed immediately with existing S3 cleanup + catalog delete + `SnapshotID2RefIndex.Remove` + `RebuildAllSegmentProtection()`.
   - **If `activePins > 0`**:
     - Keep `SnapshotInfo` in `SnapshotID2Info` (lookup by `snapshotID` ONLY), keep `pinID2SnapshotID` entries, and keep `SnapshotID2RefIndex` so active holders (e.g., in-flight `CopySegmentJob` reading via `ReadSnapshotDataByID`) continue reading the snapshot and remain fully protected from segment/index/buildID GC!
     - `UnpinSnapshot(pinID)` continues to work on `SnapshotStateDeleting` snapshots.
3. **GC Reclamation (`recycleSnapshots`) & Restart Recovery (`SnapshotMeta.reload`)**:
   - `SnapshotMeta.reload` loads `SnapshotStateDeleting` records that still have active pins into `SnapshotID2Info` (excluded from `SnapshotName2ID` / `CollectionID2Snapshots`), `pinID2SnapshotID`, and `SnapshotID2RefIndex` (preserving GC protection across restarts!).
   - `recycleSnapshots` reaps expired pins on `Deleting` snapshots; only when `countActivePins(snap) == 0` does it delete S3 manifests + metadata JSON, delete the etcd catalog key, remove `SnapshotID2Info` / `SnapshotID2RefIndex`, and call `RebuildAllSegmentProtection()`.
4. **`DropSnapshotsByCollection`**:
   - Invoked inside `dropCollectionV1AckCallback` on both primary and secondary; applies the exact same `SnapshotStateDeleting` transition to every snapshot of the dropped collection so collection drop is never blocked while active restore/export pins stay protected until drained.

---

## 4. Stage 2: `RestoreSnapshot` CDC Replication & Async Restore State-Machine Closure

### 4.1 Single-Broadcast Replicable `RestoreSnapshot` & `external=true` Boundary

- **In-cluster (`external=false`)**: Uses the existing single-broadcast `RestoreSnapshotMessageV2` (`body.CollectionHeader`, `body.Collection`, `body.Indexes`, `header.JobId`, `header.SnapshotId`) to `targetVChannels + CChannel` with `AckSyncUp`, **without `.WithUnreplicable()`**.
- **External (`external=true`)**:
  - On a **standalone cluster** (no active replication topology): retains existing `_ur` behavior (`WithUnreplicable()`).
  - On a **replicating cluster** (active downstream secondaries): rejected synchronously before broadcast with `ErrOperationNotSupported("external snapshot restore is not supported on a replicating cluster")` to avoid replicating foreign credentials (`external_spec`) or unreachable external buckets.

### 4.2 Source-Table Lock Ordering & Symmetric Callback-Side Local Pin

#### Closing the `RestoreSnapshot` vs `DropCollection(source)` Race

Current `master` (`callbacks.go:157`) unlocks `phase0Lock` before broadcasting and omits source DB/collection keys; `snapshot_refactor` added `SharedSnapshotName` to `broadcastRestoreCollection` but still omitted source DB/collection keys, leaving `DropCollection(source)` (`ExclusiveCollectionName(source)`) unordered relative to `RestoreSnapshot` on both primary and secondary.

**Unified Single-Lock Broadcast (`internal/datacoord/snapshot/restore_collection.go`)**:
1. For `external=false`, resolve `(sourceDbName, sourceCollectionName)` from `sourceCollectionID`, then acquire **one** broadcast API via `broadcast.StartBroadcastWithResourceKeys` with the complete 5-key set:
   - Target: `SharedDBName(targetDb)`, `ExclusiveCollectionName(targetDb, targetColl)`
   - Source: `SharedDBName(sourceDb)`, `SharedCollectionName(sourceDb, sourceColl)`, `SharedSnapshotName(sourceCollectionID, snapshotName)`
   - `Broadcaster` sorts keys by `(Domain, Key)` and deduplicates (Exclusive dominates Shared), so `sourceDb == targetDb` or `sourceColl == targetColl` never deadlocks.
   - Using `SharedCollectionName(source)` + `SharedSnapshotName` allows parallel restores from the same snapshot while strictly serializing against `DropCollection(source)`, `DropSnapshot`, `RenameCollection(source)`, and `DropDatabase(sourceDb)` on **both primary and secondary** (via `ackCallbackScheduler` CChannel order).
2. Under this single lock (no unlock-relock window):
   - Re-verify `sourceCollection` is `Created` and still maps to `(sourceDb, sourceColl)` (closes pre-lock rename race).
   - Check `CheckRestoreTargetAbsent(ctx, targetDb, targetColl)` (ignoring `CollectionDropping`/`CollectionDropped` tombstones for immediate name reuse after `DropCollection`).
   - Load source `SnapshotInfo` (`GetSnapshot`) and run **local-only snapshot admission** (Section 4.3).
   - Read snapshot data, validate CMEK, validate indexes, run **preflight VChannel validation** (Section 4.4), call `PrepareRestoreCollection`, allocate `jobID`.
   - Set `header.SnapshotId = snapshot.SnapshotInfo.GetId()` and **`header.PinId = 0`** (never send a cluster-local `PinId` over WAL).
   - Broadcast `RestoreSnapshotMessageV2` (replicable, `AckSyncUp`, `targetVChannels + CChannel`).
3. **Symmetric Callback-Side Local Pin (`ApplyRestoreCollection`)**:
   - Because `ackCallbackScheduler` holds the 5 resource keys until `TOMBSTONE`, neither `DropSnapshot` nor `DropCollection(source)` can mark the source snapshot `Deleting` before `ApplyRestoreCollection` finishes.
   - Inside `ApplyRestoreCollection` (on both primary and secondary):
     1. If `CopySegmentMeta.GetJob(ctx, jobID)` already exists (including `Failed` replay), handle idempotently without recreating the collection/indexes/job (if `Failed` with unreleased pin, retry `UnpinSnapshot`).
     2. Apply target collection creation (`CollectionRestoring`), initial DataView `(1,0)` (`W = A = R`), and target index definitions.
     3. Acquire a **cluster-local, `jobID`-idempotent pin** on `header.SnapshotId` by using **`pinID = jobID`** directly via `SnapshotMeta.PinSnapshotWithID(ctx, sourceCollID, snapshotID, name, ttlSeconds, jobID)` into the existing `SnapshotInfo.pin_ids` / `pin_expire_at_ms` fields: if `ApplyRestoreCollection` crashes between pin and `AddJob` and replays, finding `jobID` already in `pin_ids` returns `jobID` idempotently with zero orphan pins and zero extra proto fields.
     4. Persist `CopySegmentJob` carrying `PinId: jobID` and `SnapshotId: header.SnapshotId`. All subsequent checker/task snapshot reads use `ReadSnapshotDataByID(ctx, job.SnapshotId, ...)` so even if a later `DropSnapshot` transitions the snapshot to `SnapshotStateDeleting`, the in-flight restore completes cleanly!

### 4.3 Replicable Snapshot Admission Boundary (No Extra Topology Guard)

**Architecture Responsibility Boundary**:
- Baseline state alignment when onboarding a new secondary (`AddNewMember`) or rebuilding a standby after `ForcePromote` is owned by the **`backup/restore` workflow** — matching Milvus CDC's contract for collections, partitions, indexes, RBAC, and file resources. Neither `ReplicateConfigurationMeta` nor `SnapshotInfo` maintains per-cluster replication membership lists or custom topology watermarks.
- **`SnapshotInfo.replicable` guard (`checkRestoreReplication`)** exists solely to reject legacy/pre-upgrade local-only snapshots (created with `_ur` or without a primary-allocated `snapshot_id`):
  - Under the unified `RestoreSnapshot` lock (which implicitly holds `SharedCluster`), if the cluster has an active replication topology (`IsReplicatingCluster(ctx) == true`):
    - Verify the loaded snapshot matches the catalog generation (`current.GetId() == info.GetId()`) and `current.GetReplicable() == true`.
    - Otherwise reject synchronously before target preparation or WAL broadcast with `merr.WrapErrAsInputError(merr.WrapErrOperationNotSupportedMsg("restoring local-only snapshot %s is not supported on a replicating cluster", name))`.
  - On a standalone cluster (`!replicating`), local-only/legacy snapshots remain restorable.
  - After a planned `SwitchOver` (`A -> B` to `B -> A`), both clusters already share identical replicable snapshot generations (`replicable == true`), so restores continue to work seamlessly with zero special-case logic.

### 4.4 Preflight VChannel Validation & Deterministic Channel Mapping

1. **Source Recipe Preflight (`validateRestoreSnapshotRecipe` — extended from `snapshot_refactor`)**:
   - Validate partition IDs are unique.
   - Validate `snapshot.Collection.VirtualChannelNames` is non-empty, has no empty/duplicate names, and matches `NumShards` when `NumShards > 0`.
   - Validate every segment has non-empty data/manifest, valid channel membership in `VirtualChannelNames`, and valid partition membership (for non-L0).
   - Validate external source root URI derivation when `external=true`.
2. **Target VChannel Preflight (Before WAL Broadcast)**:
   - After `PrepareRestoreCollection`, validate `len(targetVChannels) == len(snapshotChannels)`, every `targetVChannel` parses via `funcutil.ParseVChannel`, and every target PChannel is `AvailableInReplication`.
3. **Deterministic Shard-Index Channel Mapping (`buildChannelMapping`)**:
   - Replace bare lexicographic `sort.Strings` with sorting by **parsed shard index** (`v<shardIndex>` from `funcutil.ParseVChannel`, falling back to lexicographic only for legacy unparseable names).
   - Guarantees identical logical shard-to-shard mapping on primary and secondary regardless of PChannel naming prefixes or `shardsNum >= 10` (`v10` vs `v2`).

### 4.5 Standard Replicable `DropCollection` on `CollectionRestoring` & `CollectionRestoreFailed`

Strictly following `44358-snapshot_refactor` (`66b2f22693`) — **no local `AbortRestoreCollection`**:

1. Users clean up any in-progress (`CollectionRestoring`) or permanently failed (`CollectionRestoreFailed`) collection through standard replicable `DropCollection(dbName, collectionName)`.
2. `Proxy` `DropCollectionTask` forwards to `MixCoord.DropCollection` even when `MetaCache` misses unavailable collections; `RootCoord` `dropCollectionTask.validate` resolves both states via `GetCollectionByName(..., allowUnavailable=true)`.
3. `RootCoord` `MetaTable` persists and publishes `CollectionRestoring / CollectionRestoreFailed -> CollectionDropping` **under the same `ddLock` write lock** (serialized against `CompleteRestoreCollection` and `FailRestoreCollection`), so a late completion cannot overwrite a `Dropping` tombstone.
4. `dropCollectionV1AckCallback` cleans up `DropLoadConfig`, whole-collection `DropIndex` (empty `IndexIds` allowed on `Restoring`/`RestoreFailed`; targeted single-index drops still wait for `Created`), `DropSnapshotsByCollection`, `MetaTable.DropCollection`, `DropCollectionDataView`, and `DropVirtualChannel`.
5. `CheckRestoreTargetAbsent` treats `CollectionDropping`/`CollectionDropped` tombstones as absent so a new `RestoreSnapshot` can immediately reuse the collection name once `DropCollection` completes.
6. `CopySegmentChecker.checkRestoreTarget` observes `IsCollectionDropped == true`, calls `FailJobForDroppedCollection`, aborts pending/in-progress copy and compaction tasks, drops target segments, and unpins the local source snapshot.

### 4.6 Separating `CollectionRestoring` (In Progress) vs `CollectionRestoreFailed` (Permanent Failure)

#### Problem Solved
In `snapshot_refactor` (`66b2f22693`), a failed restore leaves the target in `CollectionRestoring`. If primary succeeded and replicated follow-up DDLs (`AlterCollection`, `CreatePartition`, `TruncateCollection`, `DropPartition`, `CreateIndex`, `AlterLoadConfig`, `Import`, `CreateSnapshot`) while secondary's local restore failed permanently, those follow-up DDLs retry forever on `ErrServiceNotReady` while holding `ExclusiveCollectionName` (or blocking a VChannel `BroadcastAck` lane on `CreateSnapshot` BARRIER), **deadlocking any subsequent replicated `DropCollection`**!

#### Minimal Closure Design

1. **Add `CollectionState_CollectionRestoreFailed = 5` (`pkg/proto/etcd_meta.proto`)**:
   - Same public invisibility & name/quota reservation semantics as `CollectionRestoring` (`Available() == false`, recovered on startup, blocks `DropDatabase`, visible to `allowUnavailable=true` for `DropCollection` and `CheckRestoreTargetAbsent`).
   - Allowed transitions under `MetaTable.ddLock`:
     - `CollectionRestoring -> CollectionRestoreFailed` via idempotent `FailRestoreCollection(ctx, collectionID)`
     - `CollectionRestoreFailed -> CollectionDropping` via standard `DropCollection`
     - `CompleteRestoreCollection` rejects `CollectionRestoreFailed`.
2. **Self-Healing Failure Propagation (`internal/datacoord/copysegment/checker.go`)**:
   - When a `createsCollection` `CopySegmentJob` reaches `CopySegmentJobFailed` for any reason *other* than `FailJobForDroppedCollection`, `Checker` (`CheckFailedJob`) idempotently calls `CollectionRestorer.FailRestoreCollection(ctx, job.CollectionId)` until persisted or `IsCollectionDropped == true`.
   - `checkGC` refuses to delete a `createsCollection` `Failed` job while its target collection is still `CollectionRestoring`, guaranteeing restart self-healing.
3. **Callback Matrix for `CollectionRestoring` vs `CollectionRestoreFailed`**:
   - **`DropCollection`**: Executes normally on both states.
   - **Rename, database move and alias changes** wait while restoring. After permanent failure, replay identity changes and keep grants, aliases and proxy caches consistent. Release file resource references on failure, once per collection.
   - **Other collection-scoped replicated DDL callbacks** (non-identity `AlterCollection`, `CreatePartition`, `DropPartition`, `TruncateCollection`, `CreateIndex`, `AlterIndex`, `DropIndex` (targeted), `AlterLoadConfig`, `Import` / `CommitImport` / `UpdateImport` / `RollbackImport`, `CreateSnapshot`, `DropSnapshot`):
     - On `CollectionRestoring`: return `ErrServiceNotReady` (wait for local restore to complete or fail).
     - On `CollectionRestoreFailed`: **short-circuit and return `nil`** (log `ERROR` with `collectionID` + `msgType` and increment `restore_failed_ddl_skipped_total` metric), releasing `ExclusiveCollectionName` immediately so subsequent `DropCollection` can always proceed!
   - **`CreateSnapshot` BARRIER Business ACK (`refreshBroadcastDataView` in `internal/datacoord/queryview_balance_provider.go`)**:
     - On `CollectionRestoring`: keep returning `ErrServiceNotReady` (wait for restore to finish or fail).
     - On `CollectionRestoreFailed` (or already `Dropping`/`Dropped`): return the existing `(1,0)` `DataViewRef` from `DataViewManager.Latest` (without touching `broadcaster.DataViewSource`!) so the VChannel's `BroadcastAck` FIFO lane unblocks; then `CreateSnapshotV2AckCallback` observes `CollectionRestoreFailed` and short-circuits cleanly!
   - **Post-`ForcePromote` safety**: If secondary is force-promoted while a collection is `CollectionRestoreFailed`, the collection remains `Available() == false` (rejecting client DML/DQL/DDL) while `GetRestoreSnapshotState` reports `Failed` and standard `DropCollection` cleans it up.

### 4.7 CopySegment Re-entrant Attempt Cleanup Isolation (Built on `restore_retry.go`)

Preserve `snapshot_refactor`'s clean forward-retry model (`CopySegmentJob.IdMappings` and `targetSegmentID` bindings stay unchanged; `QueryCopySegmentResponse.failure_status` classifies transient vs permanent errors; `CleanupRequired == true` admitted results are never re-dispatched), and close the remaining attempt-isolation races:

1. **Strict Synchronous Teardown Before Rescheduling (`retryFailedCopy`)**:
   - DataNode reports `Failed` only after all copy goroutines for that attempt have exited.
   - On DataNode `DropCopySegment(taskID, taskVersion)`: synchronously cancel/join any remaining goroutines for that exact `(taskID, taskVersion)`, synchronously finish `CleanupCopiedFiles()` (excluding shared partition `lobs/`), and remove the task from `TaskManager` **before** returning RPC success.
   - Delete each owned file separately within a 30-second timeout. Missing keys are already clean. Save only unresolved keys for the next drop.
   - In DataCoord `retryFailedCopy`: only reset the task to `Pending` (`NodeId = NullNodeID`) **after** `DropCopySegment` returns confirmed success (or confirmed `ErrNodeNotFound` / `ErrImportSysFailed`). On transient transport errors, keep the task `InProgress` and retry `DropCopySegment` on the next tick — never re-dispatch while the old attempt may still be writing or cleaning!
2. **Attempt Fencing via `TaskVersion`**:
   - `CreateTaskOnWorker` persists an incremented `TaskVersion` **before** dispatching `CreateCopySegment` to the target DataNode, and passes `TaskVersion` in `CopySegmentRequest`, `QueryCopySegmentRequest`, and `DropCopySegmentRequest`.
   - DataNode remembers the highest dropped version even for absent tasks and rejects delayed registrations through that version. When a reachable worker reports a missing task, DataCoord drops its assigned version before resetting the task.
   - DataNode rejects or ignores stale `DropCopySegment` / `QueryCopySegment` calls whose `TaskVersion` does not match the resident task, and DataCoord rejects any `QueryCopySegment` response from a stale `TaskVersion`.
3. **Partitioned / Zombie Worker Isolation**:
   - When `isCopyTaskLostOnWorker` triggers re-dispatch to a new DataNode B (while old DataNode A was partitioned or restarted):
     - After ambiguous worker loss, delay dispatch by `max(30s, common.session.ttl) + 5s` (35 seconds by default) to cover the cleanup timeout and the worker lease. A confirmed drop permits immediate retry. A recovered versioned pending task waits again because its prior deadline is unknown.
     - Retire the current index prefixes after confirmed cleanup. Above 64 abandoned index prefixes, remove their objects and persist the shorter list before dispatch. Keep deterministic segment prefixes.
     - Fresh index `buildID`s are allocated per dispatch and recorded in `CopySegmentTask.CleanupPrefixes` before dispatch, so index paths are physically disjoint across attempts.
     - DataNode's `CleanupCopiedFiles()` runs ONLY on explicit `DropCopySegment` (or local `Failed` teardown of its own task before reporting); on a restarted node the old in-memory task is gone. For the rare zombie-node partition where old DataNode A later wakes up and fails its old attempt: DataNode A MUST NOT run `CleanupCopiedFiles()` autonomously on task failure (cleanup of abandoned deterministic target files is driven exclusively by DataCoord's `DropCopySegment` while `TaskVersion` matches, or by `RecycleDroppedSegments` / `CleanupRejectedCopy` on job failure), ensuring a partitioned old attempt can never delete deterministic data/manifest files written by the new attempt on DataNode B!

---

## 5. Proto & Metadata Changes Summary

| File | Message / Enum | Additive Fields | Stage |
| --- | --- | --- | --- |
| `pkg/proto/messages.proto` | `CreateSnapshotMessageHeader` | `int64 snapshot_id = 5` | Stage 1 |
| `pkg/proto/messages.proto` | `DropSnapshotMessageHeader` | `int64 snapshot_id = 3` | Stage 1 |
| `pkg/proto/data_coord.proto` | `SnapshotInfo` | `bool replicable = 17` | Stage 1 |
| `pkg/proto/messages.proto` | `RestoreSnapshotMessageHeader` | `int64 snapshot_id = 10` | Stage 2 |
| `pkg/proto/data_coord.proto` | `CopySegmentJob` | `int64 snapshot_id = 27` | Stage 2 |
| `pkg/proto/data_coord.proto` | `QueryCopySegmentResponse` | `common.Status failure_status = 7`, `int64 task_version = 8` | Stage 2 |
| `pkg/proto/data_coord.proto` | `CopySegmentRequest` / `QueryCopySegmentRequest` / `DropCopySegmentRequest` | `int64 task_version` (tags `12` / `4` / `4`, attempt fencing) | Stage 2 |
| `pkg/proto/etcd_meta.proto` | `CollectionState` | `CollectionRestoreFailed = 5` | Stage 2 |
| **`pkg/proto/streaming.proto`** | *(none)* | **Zero changes** | — |

---

## 6. Failure, Recovery & Rolling Upgrade Matrix

### 6.1 Key Failure & Recovery Guarantees

| Failure / Race Scenario | Guarantee |
| --- | --- |
| MixCoord crashes mid-`CreateSnapshot` BARRIER (partial shard ACKs) | `AttachDataViews` restores exact `AckDataVersion` refs before GC starts (using unmodified `DataViewSource`); remaining shards ACK and `AckAll` completes. |
| MixCoord crashes after `SaveSnapshot` commits, before `TOMBSTONE` | `AckAll` replays, matches `(collectionID, name, snapshotID, replicable)` idempotently, persists `TOMBSTONE`, releases `DataViewRef`s. |
| L0 compaction or index retraction runs between BARRIER ACK and `CreateSnapshot` `AckAll` | General `DataViewManager.SnapshotGCProtection()` protects `M_pin` manifest/index/stats/LOBs and `Compacted` L0 above `F = min(W, A)` without starving GC on loaded collections. |
| Replicated `DropSnapshot` arrives on secondary with active restore/export pin | Marks `SnapshotStateDeleting`, removes name index immediately (unblocking `DropSnapshot` & future same-name `CreateSnapshot`), preserves ID lookup + pins + GC protection across restart until pins drain, then `recycleSnapshots` reaps. |
| Concurrent `RestoreSnapshot` and `DropCollection(source)` | Ordered by `SharedCollectionName(source)` vs `ExclusiveCollectionName(source)` in one broadcast lock on primary and CChannel order on secondary. |
| Primary tries `RestoreSnapshot` of legacy `_ur` / local-only snapshot on a replicating cluster | Rejected before broadcast via `SnapshotInfo.replicable` check; cross-topology baseline alignment is handled by `backup/restore`. |
| Secondary local restore permanently fails, followed by replicated DDLs and `DropCollection` | `Checker` transitions target to `CollectionRestoreFailed`; identity changes still apply, other mutations and the `CreateSnapshot` BARRIER ACK short-circuit cleanly; `DropCollection` succeeds without deadlock. |
| Worker crashes/partitions during `CopySegmentTask` retry | `retryFailedCopy` waits for synchronous `DropCopySegment` teardown, fences attempts via `TaskVersion`, and disables autonomous worker-side cleanup on partitioned nodes so old attempts cannot delete new attempt files. |

### 6.2 Rolling Upgrade Order

1. Deploy **Phase 0** (`56722-barrier_force_promote`) first.
2. Upgrade secondary cluster before primary cluster; within each cluster, upgrade MixCoord before StreamingNode / DataNode / Proxy.
3. Legacy `_ur` snapshot messages remain skipped by CDC and readable via legacy `SYNC_UP` / `snapshot_id == 0` fallbacks; legacy `RestoreSnapshot` messages with empty `body.Collection` retain their existing handler.

---

## 7. Verification Plan

### Stage 1
- **Unit & Concurrency**:
  - `GenSnapshotFromDataViews` using `F = min(W, A)` (`W < A`, `W > A`, empty shard, `(Dropped && Compacted)` L0 in `(F, T_v]`, `LastTruncateTimeTicks` & `PartitionIds` exclusions, late `CommitImport` base capture, StorageV3 manifest rewind at `M_pin`).
  - General `DataViewManager.SnapshotGCProtection()` across `RecycleDroppedSegments` (L0 & L1/L2), two-phase pin-safe `recycleManifestSegmentIndexes`, V0/V1/V3 `_index` orphan GC, historical text/JSON stats GC, LOB GC, and **anti-starvation test** confirming loaded collections converged to `latest` still reclaim dropped indexes and old stats.
  - `SnapshotStateDeleting` with active pins: immediate name release, new pin rejection, same-name `CreateSnapshot` allowed, `ReadSnapshotDataByID` works, restart reload preserves protection, GC reaps after last unpin/expiry.
  - Assert `broadcaster.DataViewSource` remains completely unmodified from `master` (`#56896`).
- **CDC Integration**:
  - Primary `CreateSnapshot` under concurrent DML/Compaction/Index DDL -> consistent snapshots on primary and secondary; MixCoord restart mid-BARRIER recovery.
  - Primary `DropSnapshot` while secondary holds active local pin -> zero CDC stall, secondary reader succeeds, files reaped after unpin.

### Stage 2
- **Unit & Concurrency**:
  - 5-key lock ordering (`RestoreSnapshot` vs `DropCollection(source)`, `DropSnapshot`, `RenameCollection(source)`, concurrent parallel restores from same snapshot).
  - `SnapshotInfo.replicable` admission tests (reject legacy `_ur` / local-only snapshots on replicating clusters, allow on standalone, allow seamlessly across `SwitchOver`).
  - Preflight VChannel validation & shard-index deterministic `buildChannelMapping` (`shardsNum >= 10`, mismatched primary/secondary PChannel prefixes).
  - `CollectionRestoring` & `CollectionRestoreFailed` state machine: standard `DropCollection` cleanup (Proxy -> RootCoord -> DataCoord -> `Checker`), `ddLock` serialization with `CompleteRestoreCollection`, secondary permanent failure short-circuiting all follow-up replicated DDLs + `CreateSnapshot` BARRIER ACK -> `DropCollection` succeeds, `checkGC` retention until `FailRestoreCollection` is durable.
  - `CopySegment` attempt isolation: synchronous `DropCopySegment` drain, `TaskVersion` fencing, transient transport error not prematurely re-dispatching, partitioned zombie worker unable to delete live attempt files.
- **CDC Integration**:
  - End-to-end `CreateSnapshot` -> `RestoreSnapshot` (L1 + L0 deletes + indexes + partitions) -> query parity + subsequent DML/DDL on primary and secondary.
  - `DropCollection` during active `CollectionRestoring` -> clean abort & unpin on both clusters.
  - Fault-injected permanent restore failure on secondary -> follow-up DDLs + `DropCollection` on primary -> zero deadlock, clean recovery.
  - `SwitchOver` & `ForcePromote` during/after snapshot & restore workflows.
