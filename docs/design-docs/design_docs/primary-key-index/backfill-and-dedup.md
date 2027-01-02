# Primary Key Index Online Backfill and Explicit Deduplication

- **Created:** 2026-12-31
- **Author:** bigsheeper
- **Status:** Draft
- **Component:** DataCoord, DataNode, StreamingNode, QueryCoord, QueryNode, Proxy, `internal/pkindex`, `internal/datacoord/pkindex/uniquejob`, `internal/datanode/pkindex/unique`
- **Related work:** Primary Key Index Compaction (`compaction.md`), Primary Key Index Manifest Service (`manifest.md`), Primary Key Index Recovery (`recovery.md`), Primary Key Index Write Path (`write-path.md`), Primary Key Index CMEK (`cmek.md`), issue #52305, issue #57952

## Summary

Creating a unique Primary Key Index (`index_type="KV", unique=true`) currently requires an empty collection. Existing StorageV3 collections have no online path to enable primary key uniqueness, and no collection-wide way to clean cross-segment duplicate primary keys.

This design introduces two decoupled capabilities sharing one distributed DataCoord/DataNode execution engine (`PKUniqueJob`):

1. **Strict Read-Only Online Backfill (`CreateIndex(KV, unique=true)`)**: Scans existing StorageV3 sealed segments into non-overlapping base PKIndex SSTs (`R_base`, `sorted_run_id = 1`), installs the base manifest atomically, prewarms StreamingNodes by catching up WAL writes from the backfill cut point `T_cut`, and atomically activates the unique index online without blocking concurrent writes. If any duplicate primary key exists in historical data or arrives during the `(T_cut, T_activate]` prewarm window, backfill fails fast with `merr.ErrDuplicatePrimaryKey` (code `113`, `InputError`, non-retriable) and rolls back cleanly with zero data mutation.
2. **Explicit LWW Deduplication (`DeduplicateCollection`)**: Cleans duplicate primary keys on existing StorageV3 collections under Last-Write-Wins (LWW) semantics ordered by `(PK ASC, EffTs DESC, RowID DESC, SegID ASC)`:
   - Strict-older duplicates (`ts_victim < ts_keep`) and cross-segment same-timestamp duplicates (`ts_victim == ts_keep && seg_victim != seg_keep`) are resolved by writing standard L1 `DeltaLog` files without rewriting segments.
   - Same-segment same-timestamp duplicates (`ts_victim == ts_keep && seg_victim == seg_keep`) are resolved via targeted single-segment `Mix/SortCompaction` with `drop_row_ids` filtering.
   - Segments whose live row count reaches zero are dropped directly via `DropSegment`. Once deduplication converges, the user can immediately invoke `CreateIndex(KV, unique=true)`.

## Architectural Principles

1. **Strict separation of concerns**: `CreateIndex(KV, unique=true)` never silently deletes user rows. Data cleaning is an explicit user operation (`DeduplicateCollection`).
2. **Zero new persistent file formats**: Intermediate outputs reuse standard Pebble SSTables (`Coarse-SST`) with embedded key anchors in `TablePropertyCollector` `UserProperties` and Seekable `PKSSTENC` V1 encryption (#57853). Deduplication reuses standard StorageV3 L1 `MultiFieldDeltalog` files and single-segment compaction (`drop_row_ids`, inline Roaring64 up to 256 KiB or pure-Int64 `rowid_drop/` staging spill).
3. **Native Hummer pooled-worker compatibility**: All three DataNode computation stages (`PKScanSort`, `PKPlanSplit`, `PKRangeMerge`) run as generic tasks over `workerpb.IndexNodeServer` (`CreateTask` / `QueryTask` / `DropTask`), with zero custom `datapb.DataNodeServer` RPCs. They enforce explicit `task_slot > 0`, reject empty `Payload` (Hummer `reloadFromKV` defense), rotate `attempt_task_id` on `taskcommon.Retry`, keep outer `QueryTaskResponse.Status = merr.Success()` on terminal task failures, and delete local scratch immediately upon terminal state.
4. **StorageV3-only scope**: All target L1/L2 segments must have `StorageVersion == StorageV3` and a non-empty `ManifestPath`; non-V3 segments are rejected at admission with `ErrOperationNotSupported`.
5. **CDC symmetric replication**: State transitions are driven solely by replicable WAL broadcast messages (`PreparePKIndexBackfill`, `ActivatePKIndex`, `PrepareDeduplicate`) carrying only logical IDs (`index_id`, `job_id`), never cluster-local `SegmentID`s, `NodeID`s, or object storage paths.

## End-to-End Architecture

`Strict Read-Only Backfill` and `DeduplicateCollection` share one DataCoord `PKUniqueJob` state machine and three stateless DataNode generic tasks. All large-scale scanning and merging execute on DataNodes; DataCoord never reads SSTs, never contacts KMS for SST decryption, and never persists raw primary key split boundaries in etcd.

```text
           Input: StorageV3 L1/L2 Segments (+ L0 Deletes <= T_cut / T_dedup)
                  Grouped into W <= 32 batches (~32 segments per batch)

      Batch B0 (S1..S32)      Batch B1 (S33..S64)   ...   Batch B31 (S969..S1000)
     (RowID, TS, PK[, TTL])  (RowID, TS, PK[, TTL])      (RowID, TS, PK[, TTL])

                                        |
                                        v
┌───────────────────────────────────────────────────────────────────────────────┐
│ Stage 1: PKScanSort (W <= 32 tasks, StorageV3 column-projected scan)          │
│                                                                               │
│ - Reads {RowID, TimeStamp, PK[, TTL]} via V3 manifest + L1/L0 delta filtering │
│   with disable_ttl_filter = true and tsoutil.EffectiveTimestamp               │
│ - Backfill mode: Key = EncodePK(PK), Val = 9B PKEntry([0x01][PartID 8B BE]);  │
│                  intra-batch duplicate fails fast (ErrDuplicatePrimaryKey 113)│
│ - Dedup    mode: Key = CompositeKey(PK ASC, EffTs DESC, RowID DESC, SegID ASC)│
│                  Val = empty or uvarint(coalescedCount); read-only per-       │
│                  (PK, SegID) pre-coalesce keeping all maxTs rows + 1 older    │
│                  representative tuple when older rows exist                   │
│ - Output: W standard Pebble Coarse-SSTs (reusing SSTRef, Seekable PKSSTENC V1)│
│           with <= 64 KiB truncated anchors in UserProperties                  │
└───────────────────────────────────────────────────────────────────────────────┘
                                        |
                                        v
┌───────────────────────────────────────────────────────────────────────────────┐
│ Stage 2: PKPlanSplit (1 lightweight task, task_slot = 1, < 20 ms on worker)   │
│                                                                               │
│ - Reads only UserProperties["pkindex.anchors.v1"] from W Coarse-SST footers   │
│   using CipherContext (zero SST/KMS dependency on DataCoord)                  │
│ - Deterministic weighted-quantile partitioning -> R_eff <= R disjoint ranges  │
│   (Backfill: R = 32; Dedup: R = 8..16 << SingleCompactionDeltalogMaxNum=200)  │
│ - Split keys (<= 128 B each) kept in DataCoord RAM (splitCache) only;         │
│   deterministically recomputed on DataCoord restart                           │
└───────────────────────────────────────────────────────────────────────────────┘
                                        |
                                        v
┌───────────────────────────────────────────────────────────────────────────────┐
│ Stage 3: PKRangeMerge (R_eff parallel tasks, OpenReadable 4 MiB read-ahead)   │
│                                                                               │
│   Range KR_r: K-way merge across overlapping Coarse-SSTs in [start, end)      │
│                                                                               │
│   ├── Backfill mode (RejectDuplicates = true):                                │
│   │     Cross-batch duplicate fails fast with ErrDuplicatePrimaryKey (113)    │
│   │     Clean merge streams non-overlapping ~32 MiB R_base SSTs (srid = 1)    │
│   │                                                                           │
│   └── Dedup mode (DedupResolver):                                             │
│         First tuple per PK is global winner (max EffTs, max RowID, min SegID):│
│         - Strict older (ts < ts_keep): write L1 DeltaLog(pk, ts_keep)         │
│         - Cross-segment same-ts (ts == ts_keep, seg != win_seg):              │
│           write L1 DeltaLog(pk, ts_keep + 1) to victim_seg (zero rewrite)     │
│         - Same-segment same-ts (ts == ts_keep, seg == win_seg):               │
│           collect victim RowIDs -> single-segment compaction (drop_row_ids)   │
└───────────────────────────────────────────────────────────────────────────────┘
                                        |
                                        v
┌───────────────────────────────────────────────────────────────────────────────┐
│ Commit & Convergence                                                          │
│                                                                               │
│ - Backfill: ManifestManager.InstallBase(srid=1, T_cut) -> StreamingNode       │
│             StartBackfillPrewarm / QueryBackfillPrewarmState (T_cut, live]    │
│             -> ActivatePKIndex(T_activate) -> MarkReady / lossless rollback   │
│ - Dedup   : SameTsCompacting (drop_row_ids + overlap extra_v3_delta_paths)    │
│             -> Committing (0-live DropSegment + idempotent V3 manifest commit │
│             + dvMgr.RecomputeNow) -> Converging (non-auto-loading QueryCoord  │
│             WaitCollectionDataVersion) -> Completed                           │
└───────────────────────────────────────────────────────────────────────────────┘
```

## Data Plane Design

### Seekable `OpenReadable` and `PKSSTENC` V1

**Prerequisite (#57853)**: `PKSSTENC` V1 is natively seekable:
- Fixed header (`34 + EDEKLen` bytes) stores `ChunkSize` (`uint32 BE` at `[28:32]`, default `1 MiB`, reader accepts `[4 KiB, 1 MiB]`).
- After the final ciphertext frame, the file appends `FrameIndex` (`FrameCount * uint64 BE` absolute frame offsets) and a fixed 28-byte `SeekFooter` (`FrameIndexOffset u64 | FrameCount u32 | FooterVersion=1 u16 | FooterFlags=0 u16 | IndexCRC32C u32 | FooterMagic="PKSSTFTR" 8B`), where `IndexCRC32C` covers `FrameIndex || SeekFooter[0:16]` with Castagnoli CRC-32C.
- Every decrypted frame must have exact plaintext length `min(ChunkSize, plainSize - totalPlain)`.

`(*objstore.Store).OpenReadable(ctx, key, expectedPlainSize) (objstorage.Readable, error)` in `internal/pkindex/objstore/readable.go`:
1. Issues one `HEAD` (`cm.Size`) to determine `objSize` (missing object -> `pkindex.ErrCorrupted`; transient S3/network error -> `pkindex.ErrUnavailable`).
2. **Plaintext (`EzID == 0`)**: Validates `objSize == expectedPlainSize` (when `>= 0`), rejects accidental `"PKSSTENC"` files as `ErrCorrupted`, and prefetches up to `64 KiB` from the tail for Pebble footer/property reads.
3. **Encrypted (`EzID > 0`)**: Concurrently reads the head window `[0, min(objSize, 4 KiB))` (parsing `34 + EDEKLen` header and acquiring the decryptor; KMS errors map to `ErrUnavailable`) and tail window `[max(0, objSize-64 KiB), objSize)` (parsing `SeekFooter`, validating `FrameCount`, `FrameIndexOffset`, `maxFrameIndexBytes`, monotonic frame offsets, and Castagnoli `IndexCRC32C`; fetching `[FrameIndexOffset, tailStart)` if an SST exceeds `~8 GiB`). Short reads from `RemoteChunkManager.ReadAt` explicitly map to `ErrCorrupted`.
4. **Sequential read-ahead**: Each `ReadHandle` holds a `4 MiB` read-ahead buffer (4 consecutive `1 MiB` frames when encrypted), amortizing 4 KiB Pebble block reads into sequential 4 MiB range GETs.
5. **`MarkPebbleErr` fix (`internal/pkindex/sst/sst.go`)**: Passes already-classified `pkindex.ErrCorrupted`, `pkindex.ErrUnavailable`, `pkindex.ErrIO`, and `merr.IsMilvusError` errors through untouched so transient S3/KMS errors from `OpenReadable` are never misclassified as local disk `ErrIO`.

### Key-Anchor Sampling and Deterministic `PKPlanSplit`

1. **Write-time adaptive sampling (`internal/pkindex/sst/anchor.go`, `anchor_dedup.go`)**:
   - Enabled only for `PKScanSort` `Coarse-SST` writers via `WithAnchorCollector` (never on `R_base` or ordinary handover/compaction SSTs).
   - Starts with `stride = 1 MiB` and `maxPoints = 512`. Accumulates entry bytes and emits `(truncKey, accBytes)` each stride, folding identical adjacent keys. Whenever point count exceeds `maxPoints`, doubles `stride` and merges adjacent pairs back to `256` points. Total memory stays $O(1)$ and serialized `UserProperties["pkindex.anchors.v1"]` is capped at `<= 64 KiB`.
   - **Safe key truncation**: Backfill truncates encoded PKs to `<= 128 B`. Dedup strips the 24-byte composite suffix first (after `[0x00, 0x00]` for `VarChar`, or fixed 8-byte PK for `Int64`), truncates the pure escaped PK to `<= 128 B`, and strips any dangling trailing `0x00` escape byte so a single PK is never split across reducers. If a single 128 B prefix absorbs `>= 25%` of weight, that cluster relaxes up to `4 KiB`.
2. **Deterministic weighted-quantile split (`ComputeRangeBounds`)**:
   - `PKPlanSplit` (`task_slot = 1`) reads `UserProperties` from all `W` Coarse-SST footers (`<= 2 MiB` total, `< 20 ms`), aggregates weights per anchor key, and computes `R_eff - 1` split keys via deterministic integer arithmetic (`math/bits.Mul64` / `Div64`, zero randomness, zero map-order dependence).
   - Dedup appends `0x00^24` only when an anchor is a complete PK (guaranteeing all versions of that PK fall into the same reducer); truncated prefixes are used directly.
   - Empty `VarChar` PK `""` (`[]byte{}`) is preserved as a legal key without being conflated with an unbounded `-inf` sentinel.
   - If fewer than `R - 1` distinct cut points exist, `R_eff` shrinks dynamically to `len(split_keys) + 1 <= R`.
   - For extreme long-prefix skew where a single anchor exceeds `2 * TotalBytes / R_eff`, `PKPlanSplit` refines `[P, PrefixUpperBound(P))` (with all-`0xFF` upper bound set to `nil/+inf`) from overlapping SST index separator keys (`SanitizeDedupRefinedSeparator` in Dedup mode preserves PK boundaries).
   - Split keys remain exclusively in DataCoord RAM (`splitCache`), never persisted in etcd. On DataCoord restart during `MERGING`, `Controller` deterministically re-runs one `PKPlanSplit` task to reconstruct the identical `R_eff` ranges without resetting already-finished reducers.

### `Coarse-SST` Key/Value Layout and Dedup Composite Key Codec

| Mode | `Coarse-SST` Key | `Coarse-SST` Value | Purpose |
|---|---|---|---|
| **Backfill** | `EncodePK(pk)` (`internal/pkindex/codec/key.go`) | 9B `PKEntry`: `[0x01][PartitionID 8B BE]` (`internal/pkindex/codec/value.go`) | Matches live PKIndex wire format directly; `PKRangeMerge` copies clean entries straight into `R_base` with zero re-encoding. |
| **Dedup** | Order-preserving self-delimiting composite key (`PK ASC, EffTs DESC, RowID DESC, SegID ASC`) | Empty `[]byte{}` (weight 1) or canonical `uvarint(coalescedCount)` | Places `SegID` at the tail to prevent cross-segment `(PK, EffTs, RowID)` collisions and give deterministic merge order; allows exact per-segment delta targeting and live-row counting. |

Dedup composite key encoding (`internal/pkindex/codec/dedup_key.go`):

```text
Int64 PK (fixed 32 B):
  [EncodeInt64PK(pk): 8B] | [^uint64(effTs): 8B BE] | [^uint64(uint64(rowID)^SignBit): 8B BE] | [uint64(segID)^SignBit: 8B BE]

VarChar PK (self-delimiting escape + fixed 24 B suffix):
  [EscapeVarChar(pk)] | [0x00, 0x00] | [^uint64(effTs): 8B BE] | [^uint64(uint64(rowID)^SignBit): 8B BE] | [uint64(segID)^SignBit: 8B BE]
```

`EscapeVarChar` encodes every `0x00` byte as `[0x00, 0xFF]` and terminates with `[0x00, 0x00]`. For any true prefix `A` of `B`, at offset `len(A)` `Enc(A)` has `[0x00, 0x00]` while `Enc(B)` has `[0x00, 0xFF]` or `>= 0x01`, preserving strict bytewise `PK ASC` order while keeping the 24-byte suffix uniquely reversible.

### Three Generic Tasks and Protobuf Contracts (`pkg/proto/pkindex.proto`)

All three tasks reuse `pkindexpb.SSTRef` (no separate `CoarseSSTRef`), define a minimal 4-field `SegmentScanInput` (instead of `CompactionSegmentBinlogs`), define `L0DeltaInput` (supporting both V3 manifest-backed and legacy V1 L0 segments with explicit `partition_id`), and encapsulate CMEK credentials in `CipherContext { repeated common.KeyValuePair plugin_context = 1; int64 ez_id = 2; }`:

1. **`PKScanSort` (`taskcommon.PKScanSort`)**:
   - Column-projects `{RowIDField, TimeStampField, pkFieldID[, ttlFieldID]}` from StorageV3 `manifest_path` with CMEK `WithPluginContext`, mapping Loon FFI `ErrLoonTransient` to retriable `ErrUnavailable` and `ErrLoonPermanent` to non-retriable integrity/internal errors (`classifyV3ReadErr`).
   - Applies segment L1 `DeltaLogs` and `<= cut_timestamp` `L0DeltaInput` via `EntityFilter` with `WithDisableTTLFilter(true)`, skips defensive `effTs > cut_timestamp` rows, and records `live_rows_per_seg[segID]`.
   - Sorts within bounded memory (`256–512 MiB`, spilling to local sorted runs under `<localStorage.path>/pk_index/_unique/`).
   - **Backfill**: Fails fast with `ErrDuplicatePrimaryKey (113)` on intra-buffer or cross-run duplicates.
   - **Dedup**: Runs streaming `dedupPreCoalescer` per `(PK, SegID)` — keeps every row at `effTs == maxTs`, and whenever one or more older rows (`effTs < maxTs`) exist in that segment, retains **one synthetic older representative** `(PK, effTs=0, rowID=MinInt64, segID)` with `coalescedCount` weight. This guarantees that if `(maxTs, segID)` becomes the global winner in `PKRangeMerge`, the same segment still receives a `DeltaLog(pk, ts_keep)` covering its older rows.
2. **`PKPlanSplit` (`taskcommon.PKPlanSplit`, `task_slot = 1`)**:
   - Opens `W` Coarse-SST footers with `CipherContext`, computes `split_keys` and `effective_reducers`, and returns them in memory-only `PKPlanSplitResult`.
3. **`PKRangeMerge` (`taskcommon.PKRangeMerge`)**:
   - Filters `coarse_ssts` overlapping `[range_start, range_end)` and streams through `OpenReadable` (`4 MiB` read-ahead).
   - **Backfill**: `MergeWithOptions(..., RejectDuplicates: true)` fails fast with `ErrDuplicatePrimaryKey (113)` on any cross-batch duplicate; otherwise streams non-overlapping `~32 MiB` `R_base` SSTs (`sorted_run_id = 1`).
   - **Dedup (`DedupResolver`, `R = 8..16`)**:
     - First entry per PK is global winner `(pkKeep, tsKeep, rowIDKeep, segIDKeep)`, with `tsKeep < T_dedup` (`tsKeep + 1 <= T_dedup`).
     - **Strict older (`ts_i < tsKeep`, same or different segment)**: If `segID_i` is not yet in `emittedDeltaSegs`, writes `(pkKeep, tsKeep)` via memory-bounded `storage.NewDeltalogWriter` (`StorageV2`, no `WithPluginContext`, task-local AES-256-GCM spill under `_unique/`), records `emittedDeltaSegs[segID_i]`, and increments `dropped_rows_by_seg[segID_i] += weight`.
     - **Cross-segment same-ts (`ts_i == tsKeep && segID_i != segIDKeep`)**: Writes `(pkKeep, tsKeep + 1)` to `segID_i` (zero segment rewrite). Because QueryNode and all Compactors apply segment `DeltaLog`s per segment independently and `segID_i` is sealed with no rows `> tsKeep`, `tsKeep + 1` deletes every tied and older duplicate in `segID_i` without ever affecting `segIDKeep`.
     - **Same-segment same-ts (`ts_i == tsKeep && segID_i == segIDKeep`)**: Existing `(PK, ts)` `DeltaLog` semantics (`row.ts < delete.ts`) cannot distinguish two rows sharing `(SegmentID, PK, effectiveTs)`, and changing `<` to `<=` would break `Upsert`. Records `rowID_i` in `same_ts_victims[segID_i]` (without adding `segID_i` to `emittedDeltaSegs`, so older rows in the same segment still receive `DeltaLog(pk, tsKeep)`) and increments `dropped_rows_by_seg[segID_i]++`.
     - Any error or cancellation runs `Discard` (`context.WithoutCancel` + 30s timeout `MultiRemove`) to delete uncommitted `_delta` and spill files.

### Compaction `drop_row_ids` and Overlap Delta Union

1. **Proto (`pkg/proto/data_coord.proto`, `CompactionSegmentBinlogs`)**: Adds `bytes compressed_drop_row_ids = 17`, `bool invert_drop_row_ids = 18`, `string drop_row_ids_spill_path = 19`, and `repeated string extra_v3_delta_paths = 20`.
2. **RowID Bitmap & Spill Wire Format (`internal/compaction/rowid_filter.go`)**:
   - Signed-to-unsigned order-preserving transform: `RowIDToKey(id int64) uint64 = uint64(id) ^ (1 << 63)`.
   - Inline (`<= 256 KiB`, inverted to `keep_row_ids` when `len(drops) > liveRows/2`): `[0x01][roaring64 RunOptimize() bytes][crc32c u32 BE]`.
   - Spill (`> 256 KiB`, pure Int64 with zero PK plaintext or CMEK requirement): `["PKRID001" 8B][version=1 u16 BE][flags u16 BE (bit0=invert)][count u64 BE][roaring64 RunOptimize() bytes][crc32c u32 BE]`.
   - `LoadRowIDFilter` returns `(nil, nil)` without touching object storage on ordinary compactions, `ErrServiceInternal` on invalid combinations, and `ErrDataIntegrity` on missing/corrupt spills.
3. **`EntityFilter.FilteredWithRowID` (`internal/compaction/entity_filter.go`)**: Tracks `deltalogMatchedCount` separately from `deletedCount` (which includes `RowIDFilter` drops) so both `sort_compaction.go`'s `numValidRows == numRows - GetDeletedCount() - GetExpiredCount()` invariant and `GetMissingDeleteCount()` remain exact. Wired into `MixCompactor`, `MergeSortCompactor`, and `SortCompactor`.
4. **Overlap segment optimization (`internal/compaction/common.go`)**: When a segment hits both L1 `DeltaLog` and same-segment same-ts `drop_row_ids`, DataCoord skips `CommitSegmentManifests` for that segment and passes its pending delta paths via `extra_v3_delta_paths`. `readFromSegment` unions manifest delta paths with `extra_v3_delta_paths` so one single-segment compaction filters both and produces the clean replacement segment.

## Control Plane, Streaming Activation, and CDC Symmetry

### `ManifestManager.InstallBase` and StreamingNode Backfill Prewarm/Activation

1. **`ManifestManager.InstallBase` (`internal/datacoord/pkindex/manifest/manager.go`)**: Atomically installs `Version = 1, LastFlushTerm = 0, CheckpointTimeTick = T_cut` with `SortedRunId = 1` non-overlapping `R_base` SSTs (empty slice allowed for 0-row shards). Retries are idempotent when `Version == 1` matches field-for-field or when `Version > 1 && CheckpointTimeTick >= T_cut`; conflicting SST IDs return `ErrStaleEdit`. Therefore DataCoord persists `r_base_outputs` before transitioning `MERGING -> INSTALLING`.
2. **StreamingNode 4-step online activation**:
   - **`PreparePKIndexBackfill`** (`ExclusiveRequired`, `AckBarrier`, lands `T_cut`): Seals and flushes segments `<= T_cut`; registers lightweight `backfillPins[vchannel] = {T_cut, T_cut_msgID}` in `PChannelIndexManager` without opening Pebble. `backfillPins` does **not** clamp `LastAcked()` (so `WALCheckpoint` and `recoveryTailController` advance freely during long-running backfill without slowing down or rejecting unrelated PChannel writes); instead, `BlocksTruncate` blocks physical WAL truncation past `T_cut` or `T_cut_msgID` until the first post-activation handover commits. Rejects `SerializedExprPlan` deletes and transactional writes while permitting normal DML.
   - **`StartBackfillPrewarm` & `QueryBackfillPrewarmState`** (unary RPCs, no long-lived stream):
     - `LOADING_BASE`: Opens a staged local `Index` (`EnableTimeTick = T_cut`, `backfillMode = true`, `Ready() = false`) and downloads `R_base` SSTs via `sstStore.installIfNewer`.
     - `REPLAYING`: Opens an independent read-only WAL scanner from `T_cut_msgID` (`Recovery.SetOpenBackfillScanner` propagates the opener across `FrozenSnapshot.Stage -> Recover` on PChannel failover or SN restart) and feeds `(T_cut, live]` messages to `applyBackfill` without blocking `runLiveScanner`.
     - `CAUGHT_UP`: Once within `< 100 ms` of live `observedTT`, attaches a `stagingBuffer` at `handoffTT` under `Recovery.mu`, drains `(scannerTT, handoffTT]`, closes the independent scanner, drains `(handoffTT, now]` from `stagingBuffer`, and hands off seamlessly to live `ObserveMessage`.
   - **Validation replay (`applyBackfill`)**:
     - `Insert` / non-all-partition `Upsert`: Checks intra-batch duplicates and `idx.eng.MultiGet`; any live collision sets `idx.backfillErr = ErrDuplicatePrimaryKey (113)`.
     - Partition-scoped `Delete` / `UpsertDeleteEffect`: Decodes `PKEntry.PartitionID` and writes a tombstone only when `entry.PartitionID == targetPartID` (also enforced during post-activate pre-handover crash replay).
     - Expression delete or transactional write arriving in a narrow race sets `idx.backfillErr = ErrOperationNotSupported` rather than panicking.
   - **`ActivatePKIndex`** (`ExclusiveRequired`, `AckSyncUp`, lands `T_activate`):
     - Write path calls `OnCreateIndexPending(vchannel, indexID, T_activate)` before releasing the VChannel lock; subsequent writes read `(Index, BackfillPin)` atomically via `LookupState` and wait outside the WAL lock via `*redo.WaitRequiredError` on `WaitObserved` (`obs > tt || idx.EnableTimeTick() >= tt || (idx.Ready() && idx.ActivateTimeTick() >= tt)`).
     - Observe finishes consuming `(lastObserved, T_activate]`: if clean, promotes the staged index into `c.indexes` (atomically replacing `backfillPins[vchannel]` with a `postActivateTruncateFloor` and arming an explicit handover covering `max(T_activate, lastLiveMsgTT, lastObserved)`), holds `ActivatePKIndex`'s `RetainedImmutableMessage` handle while keeping `VChannelMeta` in `BACKFILLING`, and calls `idx.MarkReady()`. Only after the first post-activation handover commits the manifest covering `flushTargetTT` does `completePostActivateFloor` clear the truncation floor and flip `VChannelMeta` to `State = ACTIVE`, `ActivateTimeTick = T_activate` (preserving `EnableTimeTick = T_cut`), releasing `ActivatePKIndex`'s durability hold (and therefore the `ACTIVATED` broadcast ACK) strictly after `SaveRecoverySnapshot` persists the updated `VChannelMeta` (tracked by monotonic `VChannelView.metaVersion`). If failed, closes the staged index safely, persists `PkIndex = nil` before ACK, and returns a failed ACK triggering `dropFailedPKIndex`.

### `PKUniqueJob` Abstraction, State Machines, and Hummer Contract

Implemented in `internal/datacoord/pkindex/uniquejob/` using a K8s-style **single-reconciler `Controller` + `Notify(jobID)` + 5-method `ModeStrategy`** (no event bus, no separate inspector):

- **etcd Persistence**:
  - `PKUniqueJobMeta` (`datacoord-meta/pk-job/<collectionID>/<jobID>`): Stores `source_data_version` and per-vchannel `vchannel_source_data_version` (pinned at AckBarrier via `dvMgr.RecomputeNowWithRef` / `DataViewRef`, never storing large `target_segment_ids` arrays in etcd). `Controller.Reload()` re-acquires `DataViewRef`s before GC starts and releases them on terminal states.
  - `PKTaskMeta` (`datacoord-meta/pk-task/<jobID>/<logical_id>`): Separates stable `logical_id` (`W + 1 + R_eff` fixed keys) from `attempt_task_id` (rotated on each retry with monotonic `run_id` as Hummer `task_version`) and uses typed `oneof detail` (`ScanSortTaskMeta`, `PlanSplitTaskMeta`, `RangeMergeTaskMeta` with `stale_cleanups`).
- **Backfill State Machine**:
  `Pending -> Preparing -> [0-seg fast path -> Installing] | Scanning -> PlanningSplit -> Merging -> Installing -> Prewarming -> Activating -> Completed` (any failure before activation -> `Failed` with lossless rollback; `Activating` outcome follows broadcast ACK).
- **Dedup State Machine**:
  `Pending -> Preparing -> [0-seg fast path -> Completed] | Scanning -> PlanningSplit -> Merging -> [SameTsCompacting] -> Committing -> Converging -> Completed`.
  - `SameTsCompacting` uses `DedupJobID > 0` compaction-fence exemption (preserving snapshot protection while setting `PreserveHandoffBase = false`), waits for `SegmentChangeStateCommitted` under `SegmentChangeEnabled = true` and `LoadableProjection` readiness (`PKLookupReady` + segment indexes) under `SegmentChangeEnabled = false`.
  - Post-merge stages (`SameTsCompacting`, `Committing`, `Converging`) retry transient errors with `1s -> 60s` backoff; unrecoverable errors or timeout transition monotonically to `Failed` without undoing committed work, call `dvMgr.RecomputeNow` when committed work exists (including legacy `Dropped && Compacted` segments), and persist `PendingDeltaCleanup` atomically with `State = FAILED` for crash-resumable cleanup.
- **Hummer Pooled-Worker Contract**:
  1. Explicit `task_slot > 0` (`PKPlanSplit = 1`, `PKScanSort`/`PKRangeMerge = 8..16`) so `newNodePicker` does not default to `64`.
  2. Self-contained `Payload` with `StorageConfig` and `CipherContext` (`hookutil.RegisterEZsFromPluginContext` in `CreateTask`); worker state isolated by `(clusterID, taskID)`.
  3. On `taskcommon.Retry` or empty-payload `Failed` (Hummer restart stripping memory-only `ResultPayload`), best-effort `DropTask(oldAttemptID)`, record `StaleAttemptCleanup` (Dedup), rotate `attempt_task_id`, exit old attempt via `taskcommon.None`, and enqueue the new attempt.
  4. `CreateTask` rejects empty `Payload` with `ErrServiceInternal` (never `ErrParameterInvalid`) so Hummer `reloadFromKV` transitions to `JobStateRetry`.
  5. Outer `QueryTaskResponse.Status` is always `merr.Success()` on terminal task failures (`Failed(113)` lives in inner `result.Status`); local scratch under `<localStorage.path>/pk_index/_unique/` is deleted immediately on terminal state with bounded `TerminalTaskTTL` for in-memory results.

### Concurrency Fences, Compaction Drain, and TTL Suspension

Collection-level DDL broadcast locks (`StartBroadcastWithCollectionID`) plus persisted `PKUniqueJob` fences enforce:
- Mutual exclusion across `CreateIndex(KV)`, `DeduplicateCollection`, `ShardSplit`, `Import`, and `Snapshot (Create/Restore)`.
- Rejection (`ErrServiceNotReady`) of `DropPartition`, `TruncateCollection`, and `AlterCollectionProperties` during active jobs; `DropCollection` preempts and aborts the active job.
- `AbortCollectionCompactions` drains/aborts ordinary in-flight compaction tasks and aborts/reclaims pre-existing non-terminal ordinary compaction `SegmentChangeGroup`s (`DedupJobID == 0`) under `SegmentChangeEnabled = true`, preventing pre-dedup compaction outputs from publishing after dedup completes or blocking `SameTsCompacting`.
- `CompactionPlan.disable_ttl_filter = true` suspends both `collection.ttl.seconds` and `ttl_field` physical expiration across all compactors and policies while a job is active.

### CDC Symmetry

- `PreparePKIndexBackfill`, `ActivatePKIndex`, and `PrepareDeduplicate` are ordinary replicable broadcasts carrying only logical IDs.
- On a CDC secondary during `PrepareDeduplicate`, if local compactions replaced pre-`T_dedup` segments before `Preparing` ran, DataCoord walks `GetCompactionTo` to resolve exact pre-`T_dedup` descendants, persists `ScanSortTaskMeta` first, and then re-pins `DataViewRef` once so retries never leak post-`T_dedup` segments.
- On a CDC secondary during `Backfill`, an early replicated `ActivatePKIndex` does not block replicated writes (`RoleSecondary` bypasses `Decider`); `backfillPins` and `!idx.Ready()` guard `SwitchOver`/`ForcePromote` until local prewarm catches up (including volatile-tick deferred activation on quiet channels).
- Because DML rows share isomorphic causal `TimeTick` order and identical replicated `RowID`s across primary and secondary, `(PK ASC, EffTs DESC, RowID DESC, SegID ASC)` converges row-for-row even when physical segment boundaries differ across clusters (e.g., cross-segment `DeltaLog(ts_keep+1)` on primary vs same-segment `drop_row_ids` compaction on secondary).
- **Documented import boundary**: Historical `BulkImport` segments written without `FileIDRange` (cluster-local `RowID`s) or with embedded `rawTs` violating `rawTs <= min(commitTs_pri, commitTs_sec)` cannot guarantee identical tie-breaking across clusters.

## Storage Paths, Orphan GC, V3 Idempotent Commit, and Read Convergence

### Path Contract (`docs/agent_guides/storage/path_contract.md`, `internal/pkindex/objpath.go`)

- **Remote staging** (under existing `pk_index` internal storage root):
  - Coarse-SSTs: `<rootPath>/pk_index/_staging/<collectionID>/<jobID>/<vchannel>/{backfill,dedup}/<output_sst_id>.sst`
  - Extreme same-segment same-ts `RowID` spills:
    - Reducer spills: `<rootPath>/pk_index/_staging/<collectionID>/<jobID>/rowid_drop/<segmentID>-<taskID>-<runID>.binlog`
    - Coordinator-merged spills: `<rootPath>/pk_index/_staging/<collectionID>/<jobID>/rowid_drop/<segmentID>-<planID>.binlog`
  - `ParseIndexDir` skips `_staging` (`strconv.ParseInt` fails), keeping active staging isolated from index/manifest GC.
- **Local scratch**: `<localStorage.path>/pk_index/_unique/<hex(clusterID)>-<taskID>-<runID>/` (separate from `_compaction/` so `pkindexCompaction.prepareRoot()` never wipes active uniquejob scratch).

### Orphan GC Closure

1. **Staging cleanup**: Job termination removes `<rootPath>/pk_index/_staging/<collectionID>/<jobID>/`; crash fallback `runStagingGC` in `internal/datacoord/pkindex/gc/staging_gc.go` reclaims expired staging prefixes whose job is no longer alive and collection is not paused.
2. **Backfill `R_base` cleanup**: Pre-allocated SST IDs register in `gc.Config.InFlightOutputs`; failed jobs trigger `dropFailedPKIndex` and `index_gc.go` cleanup.
3. **Dedup `SIGKILL` `_delta/<logID>` cleanup (`StaleAttemptCleanup` & `PendingDeltaCleanup`)**: DataCoord persists pre-allocated `[log_id_begin, log_id_end)` per attempt. On task failure/retry, DataCoord deletes any uncommitted `_delta/<logID>` in `[begin, end)` not referenced by the current manifest before allocating a new ID range. Uncommitted overlap deltas are recorded in `PendingDeltaCleanup` atomically with `State = FAILED` and deleted without S3 `LIST` (resumed in `Reload()`).

### StorageV3 Idempotent Manifest Commit

In `internal/storagev2/packed/manifest_commit.go`, `manifest_async.go`, and `internal/datacoord/meta/segment_manifest_commit.go`:
- Inside the already-open `LoonTransactionHandle` (zero extra S3 GETs), read existing delta paths via `deltaLogsFromManifest`, build a filtered copy of `updates.DeltaLogs` without mutating caller inputs, skip redundant manifest versions when no new changes remain, and return `ExistingDeltaPaths`.
- `SegmentCatalogMutation.Deltalogs` lets `publishSegmentManifestOperator` deduplicate before updating `Stats.DeleteNumRows` and `Stats.DeltaBinlogCount`, guaranteeing exact `1x` accounting across DataCoord restarts (also fixing `L0CompactionTask`).

### Read Visibility & QueryView Convergence

1. **QueryNode incremental V3 manifest delta loading (`internal/querynodev2/segmentload/delta.go`, `loader.go`)**: Tracks loaded V3 manifest delta paths on `LocalSegment`; when `segmentload.PrepareRead` reuses an already-loaded `segmentBase`, `pendingManifestDeltaPaths` (falling back fail-closed to `packed.GetDeltaLogPathsFromManifest` when `LoadManifest` is absent from `ctx`, and checking `ChildManifestPaths`) incrementally loads newly committed L1 dedup delta logs with memory admission accounting.
2. **Non-auto-loading `WaitCollectionDataVersion` (`internal/querycoordv2`)**: Once `Committing` publishes `target_data_version` via `dvMgr.RecomputeNow(ctx, collectionID, meta.LoadableProjection)`, `Converging` waits for all loaded replicas to reach `target_data_version` via `RefreshVersions` + `loadstatus.Wait`. Unloaded/released collections immediately return `Success` without triggering `LoadCollection`.

## Delivery Plan (3-PR Stack)

- **Prerequisite**: #57853 (Seekable `PKSSTENC` V1) and companion `milvus-proto` PR (`DeduplicateCollection` / `GetDeduplicateState` / `ListDeduplicateJobs` RPCs, `MsgType` 2600–2602, `PrivilegeDeduplicateCollection`).
- **PR 1**: StorageV3 manifest idempotent delta commit, `ManifestManager.InstallBase`, StreamingNode `PreparePKIndexBackfill` / `StartBackfillPrewarm` / `QueryBackfillPrewarmState` / `applyBackfill` / `ActivatePKIndex` / `WaitObserved` (with `Recovery.SetOpenBackfillScanner` propagation), `CompactionPlan.disable_ttl_filter` + TTL/L0 fence, and `pk_index/_staging` path contract + `runStagingGC`.
- **PR 2**: Seekable `OpenReadable` + `MarkPebbleErr` fix, `TablePropertyCollector` anchors + `ComputeRangeBounds`, `pkindex.proto` generic task & job protos, `ErrDuplicatePrimaryKey` (`113`), DataNode `PKScanSort` / `PKPlanSplit` / `PKRangeMerge` (Backfill), DataCoord `PKUniqueJob` (`Meta`, `dvMgr`, `Controller`, `backfillMode`), DDL guards, and `MiniClusterV3` strict read-only online backfill E2E.
- **PR 3**: Compaction `drop_row_ids` + `RowIDFilter` + `EntityFilter.FilteredWithRowID` + overlap `extra_v3_delta_paths` union across 3 compactors, Dedup composite key codec + `anchor_dedup` + DataNode pre-coalesce & `DedupResolver`, `dedupMode` (`PrepareDeduplicate`, `StaleAttemptCleanup`, `PendingDeltaCleanup`, 0-live `DropSegment`, `SameTsCompacting`, `Committing`, `Converging`), QueryNode incremental V3 manifest delta loading, non-auto-loading QueryCoord `WaitCollectionDataVersion`, Proxy/DataCoord/MixCoord RPCs + RBAC, and `MiniClusterV3` `DeduplicateCollection` + `Dedup -> Backfill` E2E.

## Known Limits and Follow-ups

- Non-StorageV3 (StorageV1/V2) segments are not supported and are rejected at admission with `ErrOperationNotSupported`.
- Import-time deduplication is tracked separately under #52305.
- `CreateIndex(KV, unique=true)` remains strictly read-only; automatic deduplication during index creation is intentionally not provided.
