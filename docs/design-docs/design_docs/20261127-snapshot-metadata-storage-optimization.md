# Snapshot Metadata Storage Optimization: Inline StorageV3 Metadata & MetaKV Small Snapshot Storage

- **Feature DRI:** Wei Liu
- **Primary Approver:** Pending designation
- **Independent Approver:** Pending designation
- **Design Review:** In Progress
- **Status:** Implemented (inline StorageV3 segment metadata + fixed-backend MetaKV small snapshot storage)

## 1. Overview & Motivation

Milvus Snapshot persists collection point-in-time state in object storage using an Iceberg-like layout under `snapshots/{collection_id}/`:

- `metadata/{snapshot_id}.json`: collection schema, index definitions, snapshot metadata, `manifest_list`, `storagev2_manifest_list`, `segment_ids`, and `build_ids`.
- `manifests/{snapshot_id}/{segment_id}.avro`: one Avro Object Container File (OCF, FormatVersion 6) per segment storing the full `datapb.SegmentDescription`.

At scale—either a single large collection with many segments or multi-collection snapshot workloads—this layout creates two layers of object-storage metadata amplification:

1. **Per-segment `.avro` amplification**: each V6 OCF `.avro` file embeds the full Avro writer schema JSON (~3.4 KB minified) via `ocf.FullSchemaMarshaler`, making every file ~3.8–6 KB even when binlog arrays are empty. For a collection with **100,000 StorageV3 segments**, `CreateSnapshot` issues **100,001 S3 PUTs** (~400–650 MB of tiny `.avro` files) and `ReadSnapshot` issues **100,001 S3 GETs**.
2. **Per-snapshot metadata I/O for small collections**: even after eliminating per-segment `.avro` files, each small collection snapshot still requires an object-storage `metadata.json` PUT on create, GET on read/recovery, and DELETE on drop.

This design addresses both bottlenecks through two orthogonal, default-off, hot-reloadable layers:

- **Part 1 — Inline StorageV3 Segment Metadata**: for eligible StorageV3 non-L0 segments, inline the remaining coordinator-owned scalar/position fields into `StorageV2SegmentManifest.segment_meta` inside `metadata.json` (keeping `SnapshotFormatVersion = 6`), eliminating per-segment `.avro` files without changing `milvus-storage` or any data write path.
- **Part 2 — Small Snapshot MetaKV Storage**: behind a unified `hybridSnapshotStore`, store bounded small snapshot metadata payloads directly in MetaKV with deterministic protobuf CAS transitions, on-demand read-only S3 materialization, and zero-S3 drop for unmaterialized snapshots.

Data/index files and native StorageV3 manifests always remain in object storage; neither layer puts raw segment data into MetaKV.

---

## 2. Goals & Non-Goals

### Goals

1. **Eliminate per-segment `.avro` files for eligible StorageV3 non-L0 segments** while keeping `SnapshotFormatVersion = 6` and human-readable multiline JSON.
2. **Eliminate per-snapshot object-storage metadata I/O for eligible small snapshots** across create, list, describe, local restore, startup reference recovery, and unmaterialized drop.
3. **Safe two-stage rollout and instant rollback**: both write paths default to `false`, are dynamically refreshable without restart, and unconditionally enable read support on upgraded binaries.
4. **Automatic fallback**: ineligible segments fall back to per-segment `.avro`, and ineligible/oversize/over-budget snapshots fall back to the existing object-storage 2PC path.
5. **Zero `milvus-storage` or write-path changes**: no changes to `milvus-storage` manifest format, Flush, Compaction, or BulkImport.
6. **Full consumer adaptation**: support inline V3 and MetaKV snapshots across Restore (`copysegment`), distributed Export (`snapshot_export*.go` / `export_shards.go`), summary-mode index resolution (`snapshot_index_files.go`), BulkImport (`bulkimport`), external `milvus-table` refresh (`packed/milvus_table.go`), and GC reference/compaction protection (`SnapshotMeta`).

### Non-Goals

- No online `MetaKV -> ObjectStorage` backend promotion or automatic eviction while a snapshot is live.
- No compression (gzip/zstd) or compact single-line JSON minification for `metadata.json`.
- No `SnapshotFormatVersion` bump to 7.
- No retroactive migration of existing snapshots.
- No new DataNode MetaKV access or new public RPC/SDK fields.

---

## 3. Configuration & Rollout Gates

All switches live under `dataCoord.snapshot` in `pkg/util/paramtable/component_param.go` and `configs/milvus.yaml`, and are hot-reloadable:

```yaml
dataCoord:
  snapshot:
    # Part 1: Inline eligible StorageV3 non-L0 segment metadata in metadata.json.
    # Effective only when dataCoord.index.writeSegmentIndexToManifest is also true.
    inlineV3MetadataEnabled: false
    # Part 2: Store eligible small snapshot payloads in MetaKV instead of object storage.
    # Enable only after all DataCoord nodes support MetaKV snapshot reads.
    enableSmallSnapshotOptimize: false
    # Maximum serialized snapshot payload bytes eligible for MetaKV (512 KiB default).
    smallSnapshotMaxBytes: 524288
    # Logical payload byte budget across MetaKV snapshots; 0 means unlimited.
    smallSnapshotMaxTotalBytes: 0
    # Materialize a read-only S3 copy when DescribeSnapshot requests a materialized URI.
    # Keeps MetaKV as the fixed authoritative backend.
    materializeOnDescribe: false
```

---

## Part 1: Inline StorageV3 Segment Metadata

### 4. Format Design (FormatVersion 6 Extension)

#### 4.1 Why Keeping `SnapshotFormatVersion = 6` Works

1. **Self-describing wire field**: `ParseSnapshotMetadata` (`internal/snapshotio/snapshot.go`) uses `protojson.UnmarshalOptions{DiscardUnknown: true}`. Readers branch purely on `mapping.GetSegmentMeta() != nil`.
2. **Unchanged `.avro` encoding**: any fallback `.avro` files (L0, V1/V2, legacy etcd index, legacy non-`_stats/` stats, `compactTo` delta) continue using V6 OCF (`SelfDescribingManifestVersion = 6`).
3. **Fail-closed on un-upgraded readers**: `ValidateFormatVersion` checks `version < 0` only. An un-upgraded V6 reader discards the unknown `segment_meta` field and fails closed in `applyStorageManifestPaths` / `validateSnapshotSegmentIDs` / `buildMilvusTableFileInfosFromSnapshotMetadata` (`"missing segment"` / `"unknown segment"` / `"no source segment manifest"`). Rolling-upgrade safety is enforced by two-stage rollout (deploy readers first, enable writer second).
4. **JSON formatting**: `marshalSnapshotMetadata` retains `Multiline: true, Indent: "  ", UseProtoNames: true, EmitUnpopulated: false`.

#### 4.2 Protobuf Schema Additions (`pkg/proto/data_coord.proto`)

```protobuf
// Compact WAL position omitting channel_name (inherited from the owning segment).
message SnapshotMsgPosition {
  bytes msg_id = 1;
  string msg_group = 2;
  uint64 timestamp = 3;
  common.WALName wal_name = 4;
}

// Inline coordinator metadata for a StorageV3 non-L0 segment whose physical
// binlogs, deltalogs, stats (bloom/BM25/text/JSON), and segment-rooted indexes
// are stored in its pinned StorageV3 LOON manifest.
message SnapshotSegmentMeta {
  int64 partition_id = 1;
  SegmentLevel segment_level = 2;
  // Index into CollectionDescription.virtual_channel_names.
  // Optional so index 0 is distinguishable from unset.
  optional int32 channel_index = 3;
  // Fallback when channel_index is unset (channel absent from virtual_channel_names).
  string channel_name = 4;
  int64 num_of_rows = 5;
  bool is_sorted = 6;
  SnapshotMsgPosition start_position = 7;
  SnapshotMsgPosition dml_position = 8;
  // Mirrors SegmentInfo.commit_timestamp. Non-zero only for BulkImport / CDC /
  // Restore segments; omitted in JSON when 0.
  uint64 commit_timestamp = 9;
  // Mirrors SegmentInfo.manifest_has_index: true when the pinned V3 manifest
  // contains vector/scalar index entries.
  bool manifest_has_index = 10;
  // Restore can remap catalog build IDs without rewriting native stat entries.
  // Non-empty maps signal Restore to resolve Text/JSON stats from the manifest.
  map<int64, int64> text_index_build_ids = 11;
  map<int64, int64> json_key_index_build_ids = 12;
  // Mirrors SegmentInfo.field_logical_sizes for non-L0 StorageV3 segments.
  FieldLogicalSizes field_logical_sizes = 13;
}

// StorageV2SegmentManifest maps a segment ID to its storage manifest path.
// For inline StorageV3 segments, segment_meta carries the segment's remaining
// coordinator metadata so no per-segment .avro file is needed.
message StorageV2SegmentManifest {
  int64 segment_id = 1;
  string manifest = 2;
  // Present only for inline StorageV3 segments omitted from manifest_list.
  // Nil for StorageV2 segments, legacy V6 snapshots, and fallback segments.
  SnapshotSegmentMeta segment_meta = 3;
}
```

Extending `StorageV2SegmentManifest` avoids duplicating `(segment_id, manifest)` across a second top-level array, automatically reuses `RebaseSelfContainedSnapshotMetadata` and `checkSnapshotMetadataPaths`, and provides unambiguous discrimination (`mapping.GetSegmentMeta() != nil`).

#### 4.3 Field Mapping (`SegmentDescription` vs V3 Manifest vs `segment_meta`)

| `SegmentDescription` Field | Source in Inline Mode | Notes |
| :--- | :--- | :--- |
| `segment_id`, `manifest_path` | `StorageV2SegmentManifest` | Already present in `metadata.json` |
| `storage_version` | Implicit (`StorageV3 = 3`) | Fixed when `segment_meta != nil` |
| `partition_id`, `segment_level`, `num_of_rows`, `is_sorted`, `commit_timestamp` | `segment_meta.*` | L0 always falls back to `.avro`; `commit_timestamp` omitted when 0 |
| `channel_name` | `collection.virtual_channel_names[channel_index]` (fallback: `segment_meta.channel_name`) | Deduplicates channel string across segment, start position, and DML position |
| `start_position`, `dml_position` | `segment_meta.{start,dml}_position` + reconstructed `ChannelName` | |
| `manifest_has_index` | `proto.Bool(segment_meta.manifest_has_index)` | Preserves zero-read fast path when false |
| `binlogs`, `deltalogs`, `statslogs`, `bm25_statslogs` | Pinned V3 manifest (`column_groups`, `delta_logs`, `stats`) | Segments carrying explicit delta/stats/BM25 logs fall back to `.avro` |
| `text_index_files`, `json_key_index_files` | Pinned V3 manifest (`stats["text_index.{fieldID}"]`, `stats["json_stats.{fieldID}"]`) | Field selection & catalog BuildIDs come from `segment_meta.{text,json_key}_index_build_ids`; legacy non-`_stats/` paths fall back to `.avro` |
| `index_files` | Pinned V3 manifest (`indexes`) | Resolved on demand during Restore / Export; explicit `IndexFiles` (legacy etcd/non-segment-rooted) fall back to `.avro` |

#### 4.4 Size Budget (100,000 StorageV3 Non-L0 Segments, Uncompressed Multiline JSON)

| Component | Current V6 (All `.avro`) | V6 Inline V3 (Multiline JSON) |
| :--- | ---: | ---: |
| `metadata.json` — fixed header (`snapshot_info`, `collection`, `indexes`) | ~10–30 KB | ~10–30 KB |
| `metadata.json` — `manifest_list` | ~9.35 MB | **0 B** |
| `metadata.json` — `storagev2_manifest_list` (with `segment_meta`, ~690 B/entry) | ~18.88 MB | ~65.80 MB |
| `metadata.json` — `segment_ids` + `build_ids` (`K=1` / `K=3`) | ~5.14 – 10.29 MB | ~5.14 – 10.29 MB |
| **Total `metadata.json`** | **~33.4 – 38.6 MB** | **~71.0 – 76.1 MB** |
| **Per-segment `.avro` files** | **~400 – 650 MB (100,000 files)** | **0 B (0 files)** |
| **Total S3 PUTs on `CreateSnapshot`** | **100,001** | **1** |

### 5. Write & Read Path (Inline V3)

#### 5.1 Dual Gate & Per-Segment Eligibility (`canInlineV3Segment`)

`SnapshotMeta` evaluates `inlineV3SnapshotMetadataEnabled()` per save via `WithInlineV3MetadataProvider`:

```go
func inlineV3SnapshotMetadataEnabled() bool {
    return Params.DataCoordCfg.SnapshotInlineV3MetadataEnabled.GetAsBool() &&
        index.WriteSegmentIndexToManifest()
}
```

A segment is inlined if and only if **all** conditions hold:
1. Cluster-level dual gate is enabled.
2. `StorageVersion == StorageV3` and `SegmentLevel != L0`.
3. Manifest descriptor names a non-empty base path and committed revision `> 0`.
4. `len(Statslogs) == 0 && len(Bm25Statslogs) == 0 && len(Deltalogs) == 0` (freshly flushed V3 segments may still carry insert binlog summaries in DataCoord memory, which can be omitted because the pinned native manifest identifies column files; explicit delta/stats/BM25 logs require `.avro`).
5. `ManifestHasIndex != nil` and `len(IndexFiles) == 0`. New snapshots omit finished builds without files and retain their collection index definitions. Explicit catalog files and historical fileless records still require `.avro`.
6. Every `TextIndexFiles` path lives under `_stats/text_index.` and every `JsonKeyIndexFiles` path lives under `_stats/json_stats.`.
7. Non-empty `StartPosition.ChannelName` and `DmlPosition.ChannelName` match `segment.ChannelName`.

#### 5.2 Read Reconstruction (`SnapshotReader`)

`ReadSnapshotFromMetadata` (`internal/snapshotio/storage/snapshot_data.go`) records Avro paths in `SnapshotData.SegmentManifestPaths`, loads `manifest_list` entries, and processes `storagev2_manifest_list` via `applyStorageManifestEntries`:
- Rejects nil entry, empty `manifest`, duplicate `segment_id`, segment appearing in both `manifest_list` and `segment_meta`, or out-of-range `channel_index` with `merr.ErrDataIntegrity`.
- Reconstructs `*datapb.SegmentDescription` directly from `segment_meta` with **zero V3 manifest reads** during `ReadSnapshot`.
- Preserves `validateSnapshotSegmentIDs`, `checkSegmentSnapshotPaths`, and self-contained rebasing/fingerprint invariants.

### 6. Consumer Adaptations (Inline V3)

1. **Restore (`internal/datacoord/copysegment/` & `internal/storagev2/packed/manifest_async.go`)**:
   - `ManifestSnapshotMeta` + `SubmitManifestSnapshotMeta` / `GetManifestSnapshotMetaAsync` open a single `LoonTransactionHandle` to extract both `indexes` and `stats` (`TextIndexStats` / `JSONKeyStats`), exposed on `meta.Meta` as `ReadManifestSnapshotMetaWithIO` / `SubmitManifestSnapshotMetaRead` sharing `m.manifestReadSlots`.
   - `ResolveSnapshotIndexFilesWithStats` caches resolved stats in memory on `SnapshotData.ResolvedManifestStats` (excluded from serialization and fingerprinting). Internal restore seeds `CopySegmentSnapshotCache` from the callback read, and all job-cache priming entry points (`loadCopySnapshotWithSegments`, `registerRestoreSegments`, and `restore_compaction`) pass `ReadManifestSnapshotMetaWithIO` so each copy-job cache performs **at most 1 manifest read per segment** (0 reads when `ManifestHasIndex == false` and no text/JSON stats exist). External restore preserves out-of-band fingerprint re-verification on job startup.
   - `AssembleCopySegmentRequest` enforces `INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED` when `!IndexFilesFromManifest` and allocates target `NewBuildIds` from the resolved stats.
2. **Distributed Export (`snapshot_export*.go`, `snapshot_copy.go`, `export_shards.go`)**:
   - Unified segment index space (`ExportSegmentCount`) spans `ManifestPaths` followed by inline `segment_meta` entries.
   - To preserve the portable V6 bundle compatibility contract ("Portable bundles must preserve compatibility with V6 readers"), DataNode shards materialize standard V6 `{segment_id}.avro` manifests for every inline V3 segment using the single pinned `ReadManifestFiles` read (populating live `IndexFiles`, `TextIndexFiles`, and `JsonKeyIndexFiles`), while coordinator finalization emits all segments in `manifest_list`, clears `segment_meta`, and sets `index_files_from_manifest = false`. Internal named snapshots (`SnapshotLayoutReferenced`) retain full inline V3 and MetaKV storage optimization.
3. **BulkImport (`internal/datacoord/bulkimport/snapshot.go`)**:
   - Removes the `len(Segments) != len(ManifestPaths)` assumption and looks up `SegmentManifestPaths[segID]` only for non-L0 `StorageV2` segments (failing with `ErrDataIntegrity` if missing).
4. **External `milvus-table` Refresh (`internal/storagev2/packed/milvus_table.go`)**:
   - Reads `NumOfRows` directly from `manifest.GetSegmentMeta()` without `.avro` reads, rejects duplicate sources, and requires `getSegmentDescription != nil` only when `len(metadata.GetManifestList()) > 0`.
5. **GC & Snapshot Drop**:
   - `CollectSnapshotReferenceIDs` (`internal/snapshotio/storage/payload.go`) extracts canonical `SegmentIDs` and `BuildIDs` once in `SaveSnapshot` (including summary-mode `IndexSummaries` builds) so `IsBuildIDGCBlocked` protects inline-referenced builds; `Drop` skips `MultiRemove` when `manifest_list` is empty.

---

## Part 2: Small Snapshot MetaKV Storage

### 7. Architecture & Backend Selection (`hybridSnapshotStore`)

Core principles:
1. **Fixed authoritative backend**: MetaKV or ObjectStorage is chosen once before persistence and never changes for the snapshot's lifetime. On-demand S3 copy publication (`Materialize`) never changes `StorageMode`, deletes the MetaKV payload, or releases MetaKV budget early.
2. **Single storage boundary**: `SnapshotMeta` owns names, pins, lifecycle, and GC/compaction protection; `hybridSnapshotStore` owns backend selection, content I/O, on-demand S3 copy materialization, and physical cleanup.
3. **Zero-S3 drop for unmaterialized MetaKV snapshots**: a one-way `s3_materialized` bit (`false -> true`) records whether an S3 copy was ever started; unmaterialized MetaKV snapshots drop in a single atomic CAS transaction with zero S3 requests.
4. **CAS-guarded MetaKV state transitions**: deterministic protobuf marshaling (`proto.MarshalOptions{Deterministic: true}`) plus `predicates.KeyNotExist` / `predicates.ValueEqual` prevent delayed commits or stale caches from overwriting updates or resurrecting dropped snapshots on etcd and TiKV.
5. **Lock-free S3 I/O & bounded startup recovery**: S3 materialization never holds per-snapshot `pinLock`, honors caller deadlines via `singleflight.DoChan`, and coordinates with `DropSnapshot`/GC via a per-snapshot `materializeGate`.

`hybridSnapshotStore.Save` selects MetaKV only when:
1. `enableSmallSnapshotOptimize == true` and the catalog implements `snapshotPayloadCatalog`;
2. `PrepareSnapshotPayload` confirms the encoded payload fits within `min(smallSnapshotMaxBytes, 1 MiB)` (with an early lower-bound byte check before `protojson.Marshal`);
3. Combined transaction size (`proto.Size(info) + len(encoded) + 256`) stays within `maxMetaKVSnapshotTxnBytes` (1 MiB, safely under etcd's 1.5 MiB default `--max-request-bytes`);
4. Logical budget reservation (`smallSnapshotMaxTotalBytes`) succeeds (on startup, `restoreBudget` charges both `COMMITTED` and `DELETING` MetaKV snapshots).

Otherwise `Save` falls back cleanly to the existing object-storage 2PC flow (`PENDING -> S3 writes -> COMMITTED`).

### 8. Persistent Data & Fingerprint Compatibility

Two-key MetaKV layout keeps `ListSnapshots` lightweight (reads only `infoKey`):

```text
datacoord-meta/snapshot/<collectionID>/<snapshotID>         -> SnapshotInfo
datacoord-meta/snapshot-payload/<collectionID>/<snapshotID> -> SnapshotMetaKVPayload
```

`SnapshotInfo` additions (`pkg/proto/data_coord.proto`):
- `SnapshotStorageMode storage_mode = 14`: `0` = `ObjectStorage` (default, preserving full backwards compatibility), `1` = `MetaKV`.
- `int64 metakv_payload_bytes = 15`: serialized payload byte count for budget accounting.
- `bool s3_materialized = 16`: one-way intent flag set before publishing a read-only S3 copy.

`SnapshotMetaKVPayload` stores `format_version`, `metadata_json`, fallback Avro `manifests`, and redundant `segment_ids` / `build_ids` for fast startup GC `RefIndex` recovery without parsing JSON. Catalog-only fields (`storage_mode`, `metakv_payload_bytes`, `s3_materialized`) are cleared in `clearSnapshotCatalogFields` so frozen JSON and external-restore fingerprints stay stable across pins, materialization, and restarts.

### 9. Operations, Concurrency & Failure Recovery (MetaKV)

#### 9.1 Pre-Allocated `snapshot_id`, Uniform `KeyNotExist` CAS & Stateless Adoption

`CreateSnapshotMessageHeader` carries a pre-allocated `int64 snapshot_id = 5` allocated once before WAL broadcast (legacy messages with `snapshot_id == 0` fall back to allocating inside `Manager.CreateSnapshot`). Because every DDL ACK replay—even after a DataCoord crash or leader failover—uses the exact same `snapshot_id` and therefore the exact same catalog key (`datacoord-meta/snapshot/<collectionID>/<snapshotID>`):

1. **MetaKV path** writes `(infoKey, payloadKey)` atomically with `SaveSnapshotWithPayload` (`predicates.KeyNotExist(infoKey)`).
2. **Object-storage 2PC Phase 1** writes `PENDING` via `SaveSnapshotIfNotExists` (`predicates.KeyNotExist(infoKey)`), preventing a fallback retry from ever overwriting a committed MetaKV snapshot on the same `snapshot_id`.
3. **Stateless catalog adoption (`adoptCommittedFromCatalog`) & same-ID GC serialization**: `hybridSnapshotStore.opLocks` serializes `Save` against stale `PENDING` GC (`TryCleanupPendingSnapshot`, which re-reads catalog under `opLocks` before deleting S3 files and drops catalog via `DropSnapshotCAS`). If either write returns an error (timeout, caller cancel, network/TiKV undetermined, or `KeyNotExist` CAS conflict), `hybridSnapshotStore.Save` reconciles against the durable catalog under `context.WithoutCancel(ctx)`:
   - If `COMMITTED` in catalog: verifies payload identity (including format version and `segment_ids`/`build_ids` consistency with `metadata_json`) for MetaKV or reads object metadata for ObjectStorage, populates `data.SegmentIDs`/`data.BuildIDs` from the **committed** snapshot, calibrates MetaKV byte budget (`setChargedExact`) to the persisted `MetakvPayloadBytes`, clears pending protection, and returns the committed `SnapshotInfo`.
   - If `PENDING` in catalog: releases MetaKV budget if any and resumes the object-storage 2PC flow idempotently.
   - If `SaveSnapshotWithPayload` failed with a definite `predicates.ErrNotMet` and `LoadSnapshot` confirms `!exists`: releases MetaKV budget without holding pending protection. For unknown-outcome errors (timeout/cancel/transport) or failed reconcile reads: retains budget and fail-closed `pendingProtections[snapshotID]` (unioning segment/build IDs and compaction TTL across retries) until WAL replay converges under `KeyNotExist` CAS.
4. **Cross-restart idempotency**: `Manager.CreateSnapshotWithID` treats an existing snapshot whose `Id == snapshotID` as an idempotent WAL replay and returns `existing.GetId(), nil`, while rejecting an independent request with a different `snapshotID` on the same name with `ErrParameterInvalid`.

#### 9.2 Load & On-Demand Materialization

- **Load**: `MetaKV` snapshots read `payloadKey` via `LoadSnapshotPayload`, verify size, format, `(collectionID, snapshotID)` identity, and `segment_ids`/`build_ids` consistency against `metadata_json` (`verifySnapshotPayloadIdentity` in both `Load`, `LoadMetadataBatch`, and `loadRefMetadata`), and decode through `ReadSnapshotFromPayload` with zero object-storage metadata I/O.
- **Materialize** (triggered by `ExportSnapshot` or `DescribeSnapshot` with `materializeOnDescribe = true`):
  1. `EnsureS3Location` coalesces concurrent callers via `singleflight.DoChan` and `select`s on `ctx.Done()`.
  2. `materializeOnce` enters `beginMaterializeGate(snapshotID)` (bound to `loaderCtx` and a 10m timeout; rejected immediately if drop/GC has started).
  3. Under a short per-snapshot `pinLock` (no S3 I/O), if `!s3_materialized`, persists `s3_materialized = true` via `SaveSnapshotCAS` and releases `pinLock`.
  4. Outside `pinLock`, returns immediately if `s3_materialized` was already true and deterministic `metadata.json` exists on S3; otherwise verifies payload identity and publishes manifests + `metadata.json` via `PublishSnapshotPayload` (skipping already-existing immutable `.avro` objects so retries make forward progress).

#### 9.3 Pin, Unpin, Drop & GC

All mutations to `MetaKV` `SnapshotInfo` use `SaveSnapshotCAS` / `DropSnapshotWithPayloadCAS` (`predicates.ValueEqual`) and reconcile errors with `WithoutCancel(ctx)` (evicting stale memory if absent, adopting if equal, or refreshing for retry).

`DropSnapshot` lock ordering prevents deadlocks and orphan S3 objects:
1. Under `pinLock`: verify `activePins == 0` and call non-blocking `beginDropGate(snapshotID)` (`dropping = true`).
2. **Fast path (`MetaKV && !s3_materialized && !gateActive`)**: execute `DropSnapshotWithPayloadCAS` with zero S3 operations, reconcile ambiguous errors, evict memory, release budget, release `pinLock`.
3. **Two-phase path (`ObjectStorage` or `s3_materialized` or `gateActive`)**: persist `State = Deleting` (setting `s3_materialized = true` if `gateActive`), evict memory, rebuild protection, release `pinLock`.
4. Outside `pinLock`: cancel and wait for any active `Materialize` (`<-gateDone`), delete deterministic S3 paths, and remove `(infoKey, payloadKey)` via `deleteMetaKVRecords`. Cleanup failures return the error to `DropSnapshot` so it logs pending GC retry instead of false completion.

Background GC cleanup of `DELETING` MetaKV snapshots calls `CancelAndCheckMaterializing`, which acquires `pinLock`, evicts any stale cache entry, and installs a persistent `dropping = true` gate until `CleanupDeletingSnapshot` deletes the MetaKV records—blocking any concurrent re-materialization between S3 delete and catalog delete.

#### 9.4 Startup Reference Recovery

`LoadMetadataBatch` performs a bounded-timeout `WalkSnapshotPayloads` scan over `snapshot-payload/` using a fixed hard-ceiling page size (`4 MiB / 1 MiB = 4` keys/page, capped by `metastore.paginationSize`). `scanned` is set to `true` after a complete scan or when the bounded prefix scan times out (so startup falls back to per-key reads instead of restarting from key 0 at scale). Any orphan payload candidates already observed before timeout are enqueued onto `pendingOrphans` for bounded retry, while any unseen tail orphans remain for a subsequent restart scan. Transient non-timeout scan errors leave `scanned = false` so the next tick retries the batch scan. Orphan payloads are re-verified against `LoadSnapshot` before `DropSnapshotPayload`.

---

## 10. Compatibility, Rollout, Downgrade & Failure Modes

### Rolling Upgrade & Rollback

1. **Stage 1 (Deploy)**: upgrade DataCoord, DataNode (for distributed `ExportSnapshot`), and external `milvus-table` / cross-cluster restore consumers with both `inlineV3MetadataEnabled = false` and `enableSmallSnapshotOptimize = false`. All nodes gain full read support while continuing legacy writes.
2. **Stage 2 (Hot-Enable)**: dynamically flip `inlineV3MetadataEnabled = true` (requires `writeSegmentIndexToManifest = true`) and/or `enableSmallSnapshotOptimize = true` with no restart.
3. **Rollback / Downgrade**:
   - Dynamically setting either flag to `false` immediately stops new inline V3 / MetaKV writes while existing snapshots remain readable, restorable, exportable, and droppable on upgraded binaries.
   - **Downgrade caveat**: do not downgrade DataCoord to a binary unaware of `segment_meta` or `storage_mode = 1` until all inline V3 / MetaKV snapshots have been dropped.
4. **CDC / Replication**: `CreateSnapshotMessage` remains `.WithUnreplicable()` cluster-local DDL; no cross-cluster replication behavior changes.

### Key Failure Modes & Error Classification

| Failure Mode | Detection Site | Error Class (`merr`) | Behavior |
| :--- | :--- | :--- | :--- |
| Segment in both `manifest_list` and `segment_meta` | `SnapshotReader` / `milvus_table.go` | `ErrDataIntegrity` | Fails read cleanly |
| `channel_index` out of range | `SnapshotReader` | `ErrDataIntegrity` | Fails read cleanly |
| Ineligible V3 segment (`compactTo`, legacy index, non-`_stats/` stats) | `canInlineV3Segment` | N/A | Automatic per-segment `.avro` fallback |
| Oversize / over-budget MetaKV payload | `hybridSnapshotStore.Save` | N/A | Automatic fallback to object-storage 2PC (`SaveSnapshotIfNotExists`) |
| Ambiguous MetaKV/2PC save timeout | `hybridSnapshotStore.Save` | Propagated error | Keeps fail-closed `pendingProtections`; WAL replay reuses pre-allocated `snapshot_id` under `KeyNotExist` CAS and adopts exact committed refs/budget |
| Payload size / format / identity / ref-ID mismatch against catalog or `metadata_json` | `hybridSnapshotStore` | `ErrDataIntegrity` | Rejects corrupt payload across Load, RefIndex, and Materialize |
| Pinned V3 manifest unreachable during internal/external Restore | `copysegment/task.go` | Propagated `packed` error | Transient storage errors retry via task scheduler |
| Live-segment index dropped/rebuilt after inline or MetaKV snapshot | `gc/garbage_collector.go` | Blocked by `IsBuildIDGCBlocked` | Old `_index/{buildID}` retained until snapshot is dropped |
| Concurrent `DropSnapshot`/GC vs `Materialize` | `materializeGate` + `SaveSnapshotCAS` | `ErrSnapshotNotFound` / deferred GC | Cancels writer, blocks re-materialization, prevents orphan S3 files |

---

## 11. Test Coverage Matrix

1. **Inline V3 (`internal/snapshotio/storage`, `internal/storagev2/packed`, `internal/datacoord/{copysegment,bulkimport,gc}`)**:
   - Dual-gate default-off & write-gate-off regression; mixed eligible V3 + L0 + V2 + legacy etcd index + legacy Text/JSON stats + `compactTo` delta round-trip; integrity rejection for duplicate segments / OOB `channel_index`; self-contained rebase & fingerprint stability; single-GET manifest reuse across internal & external Restore (`registerRestoreSegments`, `restore_compaction`, `AssembleCopySegmentRequest`); distributed Export portable V6 `.avro` materialization (clearing `segment_meta` and `index_files_from_manifest` while preserving live `_index/` and Text/JSON stats); `milvus-table` pure inline V3 refresh; BulkImport V2/V3; GC `IsBuildIDGCBlocked`.
2. **MetaKV Small Snapshots (`internal/datacoord/snapshot`, `internal/metastore/kv/datacoord`, `tests/integration/snapshot`)**:
   - Save/Load/Drop zero-S3 fast path; oversize & 1 MiB ceiling & byte-budget fallback; `SaveSnapshotWithPayload` / `SaveSnapshotIfNotExists` / `SaveSnapshotCAS` / `DropSnapshotWithPayloadCAS` conflict and ambiguous-commit reconciliation; pre-allocated `snapshot_id` cross-restart WAL replay idempotency, exact committed ref/budget adoption, and ObjectStorage fallback CAS protection; fail-closed `pendingProtections` survival across `RebuildAllSegmentProtection`; RefIndex payload ref-ID consistency check; `EnsureS3Location` singleflight deadline cancellation, retry skipping existing `.avro` objects, and `materializeGate` serialization with `DropSnapshot`/GC; bounded-page `WalkSnapshotPayloads` timeout fallback + orphan payload enqueueing and retry; end-to-end integration round-trip.
