# Cluster Index — Incremental Global Clustering, Topology Evolution, and Two-Phase Query Routing

- **Created:** 2026-12-13
- **Status:** Draft
- **Component:** DataCoord / DataNode / StreamingNode / QueryNode / Segcore / Knowhere
- **Related work:**
  - `docs/design-docs/design_docs/20260909-datacoord-segment-change-staging-design.md` (`SegmentChangeGroup` atomic batch publication)
  - `docs/design-docs/design_docs/qviews/data_view.md` (`DataViewOfCollection` immutable frontier and `DataViewRef` leasing)
  - `docs/design-docs/design_docs/qviews/qnview/querynode_queryview_resource_preparation.md` (QueryView pinned resource lifecycle)
  - `docs/agent_guides/storage/path_contract.md` (object-storage and manifest path ownership)

## Summary

Milvus supports clustering keys on scalar and dense float vector fields so that
queries can prune irrelevant segments before executing index or column scans.
However, the legacy `ClusteringCompaction` pipeline treats clustering as a
monolithic, full-partition rewrite:

1. **Full-L2 write amplification**: every round re-clusters and rewrites all L2
   segments in `(collection, partition, channel)`, causing quadratic write
   amplification under continuous ingestion (`100M -> 1B+` rows).
2. **Stale centroids and skewed partitions**: vector centroids and scalar range
   boundaries are frozen until another full rewrite runs. Skewed writes or
   bulk deletes create oversized hot groups or tiny fragmented groups without
   adaptive split/merge evolution.
3. **Coarse segment-only pruning**: vector queries can at best prune whole
   segments via heuristic centroid-distance cutoffs (`PartitionStats`); surviving
   segments receive no per-query cluster candidate hints or active-query
   compaction across batched queries.
4. **Non-atomic metadata and ad-hoc visibility**: `PartitionStats` files update
   out-of-band from `DataViewOfCollection`, requiring ad-hoc segment visibility
   flips and read-time fallbacks.

This document specifies **Cluster Index**, a closed-loop incremental clustering
architecture modeled as an asynchronous **Mini-Batch K-Means** state machine
decoupled across three orthogonal background tasks and integrated natively with
`DataView`, `SegmentChangeGroup`, and `QueryView`:

- **Immutable versioned snapshots (`ClusterStatsSnapshot`)**: each scope
  `S = (collection_id, partition_id, vchannel, field_id)` publishes content-immutable
  snapshots under a 7-level `<analyze_version>` storage hierarchy containing a
  lightweight protobuf `snapshot` header, a columnar `centroids.parquet`
  topology table, and (for vector keys) a serialized `HeadIndex` under `head/`.
  Vector Init and Refresh can both write a scope-wide scalar sample.
- **Three decoupled tasks (`Init -> Shuffle -> Refresh`)**, driven automatically
  by `is_clustering_key = true` (at `CreateCollection` or one-way via
  `AlterCollectionField(is_clustering_key=true)`, plus an active vector index via
  `CreateIndex` for vector clustering keys):
  - **`ClusterStatsInit`** (bootstrap, reusing native `AnalyzeTask`): once a
    partition accumulates at least `initDataSizeMultiplierLimit * max_segment_size`
    (default `10x`, checked strictly at automatic patrol admission with no
    post-admission byte-threshold re-check at dispatch), DataCoord prices the
    training sample at `min(clusterTrainSizeLimit, ceil(fieldBytes * trainSampleRatio))`
    (default `clusterTrainSizeLimit = 4096` MB, `trainSampleRatio = 0.10`,
    effective proportional sampling ratio `min(trainSampleRatio, clusterTrainSizeLimit / fieldBytes)`)
    using the standard `Analyze` resource model and dispatches
    `dataCoord.clusterIndex.vector.cluster_type` (default `KMEANS`) via `worker.proto`.
    DataNode trains initial centroids or live scalar quantile boundaries (`V = 1`),
    and DataCoord stages an empty-member `READY` `SegmentChangeGroup`
    (`SegmentChangeSourceClusterStatsInit`) so `PublishGroup` atomically publishes
    `V = 1` into `DataView.ClusterStats` while initializing an empty
    `ClusterDeltaLedger`. Legacy `ClusteringCompactionPolicy` and
    `ManualCompaction(MajorCompaction=true)` are retired and return `InputError`
    (`ErrClusteringCompactionClusterNotSupport`).
  - **`ClusterShuffleCompaction`** (data-plane assignment): assigns unclustered
    `L1` segments (`P1`, up to `shuffleL1MaxBatchSegments = 128` segments per
    batch) or greedily batches multiple high-drift / draining `L2` groups (`P2`,
    prioritized by `Score` descending, slicing each batch to at most
    `shuffleL2BatchRatio = 5%` of scope L2 rows and `shuffleL2MaxBatchSegments = 128`
    segments while capping total in-flight + awaiting-handoff L2 repair volume per
    scope to `shuffleL2MaxInflightRatio = 10%` of L2 rows) against a pinned
    `ClusterStatsSnapshot` via a single-pass direct object-storage writer
    (lazy-opened per-bucket `MultiSegmentWriter`s with `2 MiB` write buffer,
    `5 MiB` Multipart upload floor, `DeferredBloomFilter`, and zero local disk spill).
    Vector L2 segments write a single per-segment **MCLV** (`Milvus Cluster Local
    Vector`) Parquet sidecar carrying each row's group-local `cluster_local_id`
    plus a compact footer histogram (`cluster.mclv.summary`), attaching per-row
    cluster assignments (`knowhere::ClusterData`) to index builds and segment
    histograms for StreamingNode routing. Every `Shuffle` and routine
    L2 compaction (`Mix`, `ForceMerge`, `Sort`, `BumpSchemaVersion`) emits exact
    row/centroid deltas folded atomically into an inline double-buffer
    **`ClusterDeltaLedger`** in Etcd in the **same Etcd transaction** as
    segment/DataView publication.
  - **`ClusterStatsRefresh`** (single-writer topology evolution): a standalone
    `GlobalScheduler` task holding a `DataViewRef` lease (decoupled from
    concurrent segment drops). Driven purely by sealed delta accumulation (gating
    ratio-based advancement on convergence of the prior snapshot's L2 repair
    groups while keeping the `512`-file ledger cap as an ungated escape valve),
    `Refresh` folds `sealed_batch` deltas in deterministic order (`Step 1`),
    reclaims drained disabled groups/centroids safe past `min_inflight_version`
    (derived via stateless pull across active `CompactionTaskMeta` and
    `segmentChangeGroups`) (`Step 2`), performs dual-cap (`384` active + `16`
    turnover = `400` max total) split/shrink balancing protected by parent-ID
    lineage (`from_group_ids` / `from_local_id`) (`Step 3`), and draws up to
    `1,024` row-weighted uniformly strided live samples per normal vector group
    to compute next-round `cross_group_ratio` / `cross_cluster_ratio` before
    staging an empty-member `READY` `SegmentChangeGroup`
    (`SegmentChangeSourceClusterStatsRefresh`) for unified `PublishGroup`
    publication of `V + 1` (`Step 4`).
- **Synchronous `QueryView` resource binding and two-phase pruning**:
  StreamingNode builds a per-view Copy-on-Write **`ViewMCCC`** count matrix,
  **`EmptyClusterBitset`**, **`FallbackGroups`**, and reference-counted
  **`HeadSnapshotBinding`** synchronously during `QueryView` `Preparing -> Up`
  (zero lazy I/O in `Up`, zero changes to `QueryViewOfPartition`, reusing state
  with zero Coordinator RPCs across `StreamingVersion`-only flushes). At query
  time, StreamingNode performs **Phase-1** global routing (`Head.SearchMasked` +
  per-segment MCCC pruning for vectors; active + draining range/NULL interval
  pruning for scalars), and QueryNode/Segcore performs **Phase-2** pinned-view
  `NQ` batching, active-query gathering, and per-query `knowhere::SearchHint`
  forwarding.

---

## Problem: Legacy Clustering Compaction

| Dimension | Legacy `ClusteringCompaction` | Cluster Index |
| --- | --- | --- |
| **Supported types** | Scalar types + non-nullable `FloatVector` (gated by deprecated switch) | Scalar (`Bool`, `Int8/16/32/64`, `Float`, `Double`, `VarChar`, `Timestamptz`) + dense float vectors (`FloatVector`, `Float16Vector`, `BFloat16Vector`, nullable or non-nullable) |
| **Ingestion scaling** | Rewrites 100% of partition L2 segments on every round | `L1` batches (`Shuffle`) assign incrementally; only high-drift or draining `L2` groups are repaired |
| **Centroid / range drift** | Static until full re-clustering | Incremental `ClusterDeltaLedger` + 4-step `ClusterStatsRefresh` with split/shrink and parent-lineage protection |
| **Publication atomicity** | Out-of-band `PartitionStats` file + per-segment visibility flips | Single atomic Etcd transaction (`UpdateAtomic`) across `SegmentChangeGroup`, `DataViewOfCollection`, and `ClusterDeltaLedger` |
| **Query pruning** | Coarse segment centroid-distance cutoff only | Two-phase: SN `HeadIndex` + `ViewMCCC` segment pruning **and** QN/Segcore active-query batching with optional `knowhere::SearchHint` forwarding |
| **NULL & `COSINE` zero vectors** | Nullable vectors unsupported; zero-norm vectors distort centroids | Pure-NULL dedicated `is_null_group` (`G_special`); `COSINE` zero-norm vectors stay in normal groups with unit direction contribution `u(0) = 0` |

---

## Core Model & Closed-Loop Architecture

### Scope and Orthogonality

A **Cluster Scope** is uniquely identified by:

```text
Scope S = (collection_id, partition_id, vchannel, field_id)
```

For `ClusterDeltaLedger` keys and `DataView.ClusterStats`, scopes within a
collection are keyed by `(partition_id, vchannel, field_id)` where `field_id`
is frozen from the collection's clustering key at `Init` time and resolved from
the persisted `ClusterSnapshotRef.Scope` thereafter.

### Automatic DDL Lifecycle, Immutable Metric Binding & Reserved Parameters

- **Automatic trigger & retirement of manual major compaction**:
  - Cluster Index (`Init -> Shuffle -> Refresh`) activates automatically when a
    supported scalar field is marked `is_clustering_key = true` (either at
    `CreateCollection` or via one-way `AlterCollectionField(is_clustering_key=true)`),
    or when a supported dense float vector field is marked `is_clustering_key = true`
    and has an active vector index created via `CreateIndex`.
  - Legacy `ClusteringCompactionPolicy` and `ManualCompaction(MajorCompaction=true)`
    are retired; calling `ManualCompaction` with `MajorCompaction=true` returns an
    `InputError`-wrapped `ErrClusteringCompactionClusterNotSupport` (and `GetCompactionState`
    no longer aggregates `AnalyzeTask` state for manual major compaction).
- **Vector index constraints & same-metric segment index rebuilds**:
  - `CreateIndex` on a vector clustering key requires an explicit user-supplied
    `metric_type` (including when `AUTOINDEX` is requested). Building any vector
    index type (including `FLAT`) is permitted; at query time, StreamingNode
    Phase-1 vector routing automatically checks `clusterquery.IsClusterSupportedVectorIndexType`
    and falls back to exact unpruned scan for `FLAT`/exact `KNN` segments.
  - Once a `ClusterStatsSnapshot` is published (or its `ClusterStatsInit` task is
    in flight), the scope's clustering key `field_id` and vector `metric_type`
    binding are **immutable**. Users may execute `DropIndex -> CreateIndex` on
    the vector clustering key to rebuild segment indexes (e.g. changing index
    type or parameters) provided the **same** `metric_type` is specified; changing
    `metric_type` or enabling `is_clustering_key=true` on a different field is
    rejected with `ErrParameterInvalid`.
- **Reserved `clustering.projection_fields` placeholder**:
  - `clustering.projection_fields` (Go SDK `WithClusteringProjectionFields`) is
    intercepted immediately at the SDK / Proxy `CreateIndex` entry point with
    `ErrServiceUnimplemented` (deferred until materialized-view projection
    contracts are finalized).

```mermaid
flowchart LR
    L1["Flushed L1 Segments"] -->|"P1: L1 Assign"| Shuffle["ClusterShuffleCompaction\n(Assign + MCLV + Delta)"]
    L2["Clustered L2 Segments\n(cluster_group_id > 0)"] -->|"P2: Score > 0 Repair / Drain"| Shuffle
    L2 -->|"Mix / Sort / BumpSchema\nmin(version) + Neg Delta"| Ledger[("Etcd ClusterDeltaLedger\n(open_batch / sealed_batch)")]
    Shuffle -->|"Single-Txn Atomic Commit\n(SegmentChangeGroup + DataView)"| Ledger
    Init["ClusterStatsInit\n(Native AnalyzeTask, >= 10x SegSize)"] -->|"Publish V=1 + Empty Ledger"| DV[("DataView.ClusterStats\n(Immutable Snapshot V)")]
    Ledger -->|"Seal open_batch -> sealed_batch"| Refresh["ClusterStatsRefresh\n(4-Step Evolution, DataViewRef Lease)"]
    DV -->|"Pin Snapshot V"| Shuffle
    DV -->|"Pin Snapshot V"| Refresh
    Refresh -->|"Atomic Clear sealed_batch + Publish V+1"| DV
    DV -->|"GetStreamingNodeQueryViewResources"| SN["StreamingNode Preparing -> Up\n(CoW ViewMCCC + Head Cache)"]
    SN -->|"Phase-1 Prune + Sparse CSR VectorSegmentSearchHints"| QN["QueryNode / Segcore Phase-2\n(Active-Query Gather & SearchHint Forwarding)"]
```

### Dual Group Cap (`384 + 16 = 400`) and Special NULL Group

To bound Compactor fan-out buffers and prevent small-file explosion while leaving
headroom for skewed splits while old groups drain:

- **`maxActiveGroups` (default `384`, hard ceiling `384`)**: maximum number of
  writable (`disable_version == 0`) groups in a scope, **including** the
  dedicated NULL group `G_special` (`is_null_group == true`) when present.
  Thus a nullable vector or scalar scope has at most `383` active normal groups
  plus `1` permanent `G_special`.
- **`ClusterTurnoverSlotCount` (`16`, fixed)**: reserved draining-group slots so
  splits/merges can mint replacement active groups before disabled parent groups
  finish draining (`maxTotalGroups = 400`).
- **Pure-NULL `G_special` (`is_null_group == true`)**:
  - Holds **exclusively** rows whose clustering key is `NULL`.
  - Never disabled, split, or reclaimed (`disable_version == 0`,
    `total_centroids == 0`, `cross_group_ratio == 0`, `cross_cluster_ratio == 0`).
  - Segments in `G_special` write **no** `MCLV` Parquet file (`vector_cluster_logs`
    empty) and build ordinary vector/scalar indexes without `ClusterData` metadata.
  - Vector searches unconditionally prune `G_special` segments in Phase 1
    (`PRUNED_EMPTY`), because `NULL` vectors never participate in top-K ANN match.
- **`COSINE` zero-norm vectors (`||v||_2 == 0`)**:
  - Non-null zero-norm vectors are **not** routed to `G_special`; they remain in
    normal groups (`is_null_group == false`).
  - During `Init` and `Refresh` sampling/K-Means splitting, zero-norm vectors
    are skipped so they never distort centroid directions.
  - During `Shuffle`, an existing L2 zero-norm vector stays in its current
    centroid slot if still writable, or falls back deterministically to the
    lowest-`(group_id, cluster_local_id)` writable centroid slot.
  - In `PlanDeltaAccumulator` and `Refresh` Step 1, zero-norm vectors increment
    `delta_n` (`+/- 1`) with exact zero direction contribution **`u(0) = (0, ..., 0)`**
    (`delta_norm = 0`).

### Group-Local Centroid Identity and Parent-Lineage Protection

Each normal vector group `g` assigns 1-based group-local centroid IDs
`cluster_local_id in [1, max_local_id]` (`0` and `INT32_MAX` are reserved/forbidden).
Because IDs are group-local rather than renumbered on shrink, unaffected L2
segments in `g` keep their existing `MCLV` files valid across `Refresh` versions.

Newly split groups and centroids initially have zero or partial physical segment
residency until `Shuffle` moves rows into them. Rather than heuristic "inbound
ratio" estimates that break under sampling variance, Cluster Index uses
**deterministic parent-ID lineage protection**:

- Split child groups record `GroupState.from_group_id = parent_gid` (where
  `parent_gid` was disabled in the same `Refresh`).
- Intra-group split child centroids record `CentroidRow.from_local_id = parent_cid`
  (where `parent_cid` in the same group was disabled in the same `Refresh`).
- **Protection invariant**: while the disabled parent group/centroid still
  exists in the topology (not yet drained and reclaimed in `Step 2`), its child
  cannot be marked disabled by `Step 3.1a / 3.2` low-row shrinking, **without**
  blocking further splits if the child itself becomes a hot spot (`> 5.0 * L_target`).
  Once `Step 2` reclaims the drained parent, it clears `from_group_id = 0` /
  `from_local_id = 0` on surviving children, lifting protection cleanly.

---

## Storage Formats & Wire Contracts

### 7-Level Object Storage Hierarchy

All snapshot paths include `<analyze_version>` (set to the originating
`AnalyzeTask` ID on `Init`) and `<version>-<attempt_uuid>` so retries and
post-`TruncateCollection` re-initializations reside in disjoint prefixes without
introducing any `truncate_incarnation` metadata field:

```text
1. Snapshot Directory (7-level prefix):
   {rootPath}/cluster_snapshot/{collID}/{partID}/{vchannel}/{fieldID}/{analyze_ver}/{ver}-{attemptUUID}/
     ├── snapshot            (Protobuf binary ClusterStatsSnapshot, lightweight metadata + GroupState[])
     ├── centroids.parquet   (Vector only; sorted strictly by (group_id ASC, cluster_local_id ASC))
     ├── scalar_sample.binpb.zst  (Optional scalar rows from vector Init or Refresh)
     └── head/               (Vector only; Knowhere HeadIndex files: FLAT for K < 2000, HNSW for K >= 2000)

2. Compaction Delta Parquet (Vector normal groups only; Scalar and G_special emit zero S3 delta files):
   {rootPath}/cluster_delta/{collID}/{partID}/{vchannel}/{fieldID}/{delta_log_id}.parquet

3. Segment-Level MCLV Parquet (Vector normal L2 segments only, exactly 1 file per segment):
   - StorageV1 / V2: {rootPath}/vector_cluster_log/{collID}/{partID}/{segID}/{fieldID}/{logID}.parquet
   - StorageV3:      {manifestBasePath}/_stats/vector_cluster.{fieldID}/{logID}.parquet
```

### Columnar Parquet Schemas & Integrity Verification

1. **`centroids.parquet`** (7 columns, ZSTD):
   - `(group_id INT64, cluster_local_id INT32, row_count INT64, centroid_norm FLOAT, disable_version INT64, from_local_id INT32, centroid FIXED_SIZE_LIST<FLOAT>[dim])`.
   - Footer metadata enforces `cluster.format_version = "1"`, `cluster.dimension`,
     `cluster.metric_type`, and `cluster.num_centroids`.
   - Enables projected reads: StreamingNode reads only **2 columns**
     (`group_id, cluster_local_id`); `Shuffle` reads **5 columns** (skipping
     `row_count, centroid_norm`); `Refresh` reads all **7 columns**.
2. **`<delta_log_id>.parquet`** (5 columns, ZSTD):
   - `(group_id INT64, cluster_local_id INT32, delta_count INT64, delta_norm DOUBLE, delta_centroid FIXED_SIZE_LIST<FLOAT>[dim])`,
     sorted strictly by `(group_id ASC, cluster_local_id ASC)`.
   - `delta_centroid` stores a unit direction vector (`||u||_2 == 1.0` when
     `delta_norm > 0`, or all zeros when `delta_norm == 0`) plus double-precision
     magnitude `delta_norm`, preserving FP64 accumulation fidelity while storing
     coordinates in compact FP32.
3. **`MCLV` Parquet** (1 column, ZSTD):
   - Single physical column `cluster_local_id INT32` (`num_rows == segment.num_of_rows`).
   - Footer KV metadata embeds `cluster.mclv.format_version = "1"`,
     `cluster.mclv.group_id`, `cluster.mclv.num_rows`, and `cluster.mclv.summary`
     (Base64 little-endian `(cluster_local_id INT32, row_count INT32)` pairs for
     all non-empty clusters in ascending ID order).
   - StreamingNode reads `cluster.mclv.summary` via a **16 KiB two-step tail
     Range read** (`1` RTT for almost all segments, `2` RTTs only if footer > 16 KiB)
     without downloading per-row `cluster_local_id` payloads. IndexBuilder
     verifies both `group_id == segment.cluster_group_id` and exact parity
     between `cluster.mclv.summary` and the physical `cluster_local_id` column.

### Key Protobuf & Etcd Metadata Contracts

- **`SegmentInfo` / `CompactionTask` (`data_coord.proto`)**:
  - `int64 cluster_group_id = 47` (`0` for unclustered L0/L1; `> 0` for L2).
  - `repeated FieldBinlog vector_cluster_logs = 48` (1 MCLV entry for normal
    vector L2 segments in V1/V2; resolved from Loon manifest `_stats` in V3).
  - `int64 cluster_snapshot_version = 49` (pinned snapshot version `V` under
    which this L2 segment was produced; Mix/ForceMerge preserves `min(inputs)`).
  - `CompactionTask` carries `clustering.ClusterSnapshotRef route_snapshot = 33`,
    `repeated int64 target_cluster_group_ids = 34` (empty slice for `L1 Shuffle`;
    sorted deduplicated source group IDs for single- or multi-group batched
    `L2 Shuffle`), and `string vector_cluster_metric_type = 35`.
- **`DataViewOfPartition` (`view.proto`, zero changes to `QueryViewOfPartition`)**:
  - `repeated clustering.ClusterSnapshotRef cluster_stats = 6` (authoritative
    published snapshot frontier per scope).
- **`ClusterDeltaLedgerProto` (`clustering.proto`, registered via `metastore.RegisterModelType`
  at `datacoord-meta/cluster-delta-ledger/{collID}/{partID}/{vchannel}/{fieldID}`)**:
  - Pure inline double-buffer (`open_delta_log_ids`, `open_changed_rows`,
    `open_group_deltas`, plus optional `sealed_batch` carrying
    `min_inflight_version`, `delta_log_ids`, and `sealed_group_deltas`) persisted
    through DataCoord's standard `GenericCatalog` model registry (zero custom
    KV catalog layer intrusion). Both Vector and Scalar Cluster Index allocate a
    dedicated pure-NULL `is_null_group` whenever `field.Nullable == true`, so a
    single `group_row_deltas` channel tracks all row counters with zero
    `null_rows` / `null_deltas` redundancy. Zero external S3 ledger manifest
    files are used.
- **`GetStreamingNodeQueryViewResourcesResponse` (`data_coord.proto`)**:
  - Piggybacks `repeated StreamingNodeClusterResource cluster_resources = 6`
    (pre-resolved `segment_id, partition_id, cluster_group_id, cluster_snapshot_version, num_rows, mclv_log_id, mclv_file_size, manifest_path`)
    and `repeated clustering.ClusterSnapshotRef cluster_stats = 7` onto the
    existing BM25 StreamingNode query-resource RPC, requiring **zero** changes
    to `QueryViewOfPartition` or `QueryViewOfStreamingNode` (`view.proto`).

---

## DataNode Execution Pipeline (`Init`, `Shuffle`, `Refresh`)

### 1. `ClusterStatsInit` (Reusing Native `AnalyzeTask`)

- **No `AnalyzeMode` bifurcation**: `ClusterStatsInit` reuses the existing
  `AnalyzeTask` / `Worker.CreateAnalyze` pipeline while preserving `JobStateRetry`
  semantics in DataNode's `TaskScheduler`.
- **Configurable `clusterTrainSizeLimit` & standard `Analyze` scheduling**:
  - DataCoord prices `ClusterStatsInit` over the exact eligible sorted L1 segment
    set at `sampledBytes = min(clusterTrainSizeLimit, ceil(fieldBytes * trainSampleRatio))`
    (configured in MB by `dataCoord.clusterIndex.clusterTrainSizeLimit`, default
    `4096` MB, with `trainSampleRatio = 0.10`) using the standard `Analyze`
    resource model (`taskresource.ClusterStatsInit`), dispatches the proportional
    effective sample ratio `min(trainSampleRatio, clusterTrainSizeLimit / fieldBytes)`
    and `cluster_type` (`dataCoord.clusterIndex.vector.cluster_type`, default
    `KMEANS`) via `worker.proto`, and uses standard `GlobalScheduler` task
    placement without worker-side memory admission overrides.
- **Single-CGO vector training (`KmeansClustering::RunClusterStatsInit`)**:
  - Intersects `/proc/meminfo` (`MemAvailable`) with container cgroup v1/v2
    memory limits and caps peak allocations (`training` buffer + Knowhere FP32
    working buffer + assignment arrays + `3 * K * dim * 4` centroid workspace)
    within 85% of the 80% available-memory budget.
  - Enforces `std::isfinite` across `L2`, `IP`, and `COSINE`; skips `NULL` rows
    and `COSINE` zero-norm vectors; clamps `K_eff <= valid_samples`; drops 0-row
    empty clusters after training; and deterministically merges smallest-row
    buckets if Knowhere's `BuildCompactionPlan` returns more than `normalCap`
    groups (`384` non-nullable / `383` nullable).
- **Filter selectivity at V = 1**. Vector Init writes an optional scalar
  sample before publishing the snapshot. It uses the L1 inputs selected for
  training and a separate sampling budget. The first routed L2 searches can
  use it as soon as Shuffle outputs become visible, before any Refresh.
  Unclustered L1 searches continue to use the ordinary search path.
- **Live-filtered scalar quantile partitioning**: streams up to 65,536 non-null
  live values via Algorithm-R reservoir sampling—filtering out deleted rows
  (`Deltalogs` / V3 manifest deletes) and collection/entity TTL-expired rows via
  `ComposeDeleteFromDeltalogs` + `EntityFilter` while keeping the single-column
  projection fast path when no deletes or TTL apply, applying schema
  `default_value` only for absent evolved columns (never for explicit `NULL`s),
  deferring snapshot publication with `(nil, nil)` if `0` live rows survive, and
  extracting strictly increasing quantile boundaries via binary-search deduplication.

### 2. `ClusterShuffleCompactor`, L2 Default Two-Tiered Compaction & Routine L2 Compactions

- **Single-pass bounded-memory direct shuffle**:
  - Reads each input segment once (`1` S3 read + `1` S3 write + `0` local disk
    spill), routing rows directly into lazy-opened per-group `MultiSegmentWriter`s
    (preserving strict PK sort via K-way merge whenever inputs are sorted) tuned
    with a `2 MiB` Go write buffer (preserving `1 MiB` C++ Parquet RowGroups),
    a `5 MiB` S3 Multipart upload floor, and `DeferredBloomFilter` (`MaxSegmentRows`).
- **Cluster L2 default Two-Tiered Compaction**:
  - Routine Mix compaction on clustered L2 group buckets (`cluster_group_id > 0`)
    unconditionally uses Two-Tiered Compaction (even when global
    `dataCoord.compaction.twoTierCompaction` is `false`, leaving unclustered L1
    compaction behavior unchanged).
  - Governed by `dataCoord.clusterIndex.maxFragmentsPerGroup` (default `2`) and
    `dataCoord.clusterIndex.compactionMiddleSizeRatio` (default `0.5`, in
    `(0.1, 0.5]`), small L2 shuffle tail fragments first coalesce into middle-tier
    segments before merging into full-sized L2 segments, bounding routine L2
    compaction write amplification to `<= 2x`.
- **CMEK fail-closed posture**: until end-to-end CMEK encryption is wired across
  DataCoord and StreamingNode snapshot/MCLV readers, CMEK-enabled collections
  are skipped early at DataCoord scheduling and fail closed at `Init`, `Refresh`,
  and `Shuffle` worker boundaries so plaintext customer vectors or keys are never
  written to object storage.
- **Delta conservation across all L2 writers**:
  - `L1 -> L2` Shuffle adds `+1` (`+u(v)` / `+v`) to destination `(gid, cid)`.
  - `L2 -> L2` Shuffle subtracts `-1` from the input row's old `(old_gid, old_cid)`
    (read from input MCLV, including physically deleted/TTL-expired rows!) and
    adds `+1` to the surviving row's new `(new_gid, new_cid)`.
  - Routine L2 `Mix`, `ForceMerge`, `Sort`, and `BumpSchemaVersion` never cross
    `cluster_group_id`, assign `cluster_snapshot_version = min(inputs)`, merge
    surviving MCLV rows, and emit negative deltas (`-1`) for every deleted or
    TTL-filtered row (including rows expired during staged Private Sort). Because
    `ClusterIndexPolicy` defers `L2 Shuffle` while `L1 Shuffle` is active on the
    scope, routine `MixCompaction` merges within each `cluster_group_id` bucket
    without requiring a separate cross-layer repair-version cache.
  - `ClusterShuffleCompactor` and `ClusterStatsRefresh` rely directly on the
    Knowhere `HeadIndex` topK=1 contract (requiring a valid writable slot
    whenever at least one writable centroid exists, with no Go-side linear-scan
    fallback).

### 3. Standalone 4-Step `ClusterStatsRefresh`

Executed on DataNode via `Worker.CreateTask(ClusterStatsRefresh)` against the
frozen `sealed_batch` and `DataViewRef` segment set:

| Step | Operation | Key Invariants |
| --- | --- | --- |
| **Step 1: Fold Deltas** | Stream `sealed_batch.delta_log_ids` via 16-slot bounded ordered reader (`slot 0 -> N-1`) and apply `sealed_group_deltas`. | Double-precision FP64 accumulation; fail closed with `ErrDataIntegrity` on any negative row count or unknown group/centroid key. |
| **Step 2: Reclaim Drained** | Delete disabled groups/centroids with `rows == 0` and `disable_version <= sealed_batch.min_inflight_version`. | Never reclaims `is_null_group` or the last remaining active normal group/centroid; clears `from_group_ids` / `from_local_id` on surviving children of reclaimed parents. |
| **Step 3: Balance Topology** | **3.1** Disable low-row unprotected groups (`< 0.10 * R_max_seg`) or adjacent-merge scalar pairs; **3.2** disable low-row unprotected centroids (`< 0.05 * L_target`, keeping `>= 1` writable centroid per active group); **3.3** split hot centroids (`> 5.0 * L_target` via full-segment live vector read + multi-way K-Means, marking `unsplittable_hotkey` on coincident points and auto-resetting when `<= 5.0 * L_target`); **3.4** split hot groups (`> groupSplitSizeMultiplier * R_max_seg`). | Strictly obeys `activeGroups <= maxActiveGroups` (`384`) and `totalGroups <= 400`; all minted group IDs stay within DataCoord's pre-allocated `401`-ID window. |
| **Step 4: Score & Publish** | Order each active normal vector group's visible L2 segments by **`NumOfRows DESC, SegmentID ASC`**, allocate `min(1024, totalRows)` proportional quotas via largest-remainder, and draw uniformly strided live non-null samples (`stride = max(1, segRows / quota)`, carrying deficits forward across filtered/404 segments) against `HeadIndex.SearchMasked` to compute `cross_group_ratio` and `cross_cluster_ratio`, then write `V + 1` artifacts. | Selective block/RowGroup/Take reads across StorageV1 (per-field `EntriesNum` binlog skipping), StorageV2 (range-backed Parquet RowGroup selection), and StorageV3 (`ManifestTakeReader`); skips S3 GETs on 0-quota micro-fragments; disabled groups (`disable_version > 0`) receive `(1.0, 1.0)` with zero I/O; active groups fold in exact `disabled_rows / group_total_rows` floors. |

### Scalar sampling for filter selectivity at Init and Refresh

The scope-wide candidate budget is
`min(scalarSampleRows, 8192, ceil(physicalRows * scalarSampleRatio))`.
A zero row budget or a ratio outside (0, 1] disables sampling on the next
Init or Refresh. Existing snapshots retain their sample.

- **Init** uses the L1 segments dispatched for vector training. DataCoord sends
  their read descriptors and the collection TTL with the Analyze request.
  DataNode takes physical row counts from `SegmentStats`, including for
  manifest-only V3 inputs. No L2 group counts exist yet, so it samples the
  entire range with a seed derived from the analyze version.
- **Refresh** uses the pinned L2 inputs of active, non-empty normal vector
  groups after scoring. Allocate quotas across groups in proportion to
  physical rows using largest remainders. Seed each group using the
  snapshot version and group ID.

Within each range, order segments by ID and split their combined rows into
equal-width strata (up to rounding). Choose one random offset per stratum.
This preserves row correlations and makes offset selection reproducible
across retries with identical inputs.

Use the same deletion rules, TTL cutoff and commit timestamp handling as vector
scoring. Discard expired or deleted candidates without borrowing rows from
other segments. Read projected columns from touched V1 chunks, sparse V2
Parquet row groups, or V3 manifest Take batches. Use a projected stream for
older layouts without chunk counts and for V2 layouts that need schema filling.
The sample contains primary keys and supported top-level scalar columns,
including JSON, scalar arrays and validity bits. Exclude system fields, vectors,
struct arrays, TEXT LOB references and types without a scalar Arrow converter.

Store aligned columns in a zstd-compressed `segcorepb.InsertRecord` under
`scalar_sample.binpb.zst`. Bound the serialized record and compressed file to
`scalarSampleMaxBytes` (default 4 MiB, capped at 64 MiB; `0` disables sampling),
retaining the maximum surviving row prefix that fits within the byte budget. If
the sample is empty or even a single row exceeds the budget, omit all three
fields in `VectorClusterSpec`. Otherwise write the file first and set
`scalar_sample_file`, `scalar_sample_file_size` (compressed bytes) and
`scalar_sample_rows` (surviving rows). Read, conversion and write errors abort
publication. A new attempt always owns its own artifacts.

The descriptor format version stays at 1. Older vector Init requests without
segment descriptors and scalar scopes omit the sample. Existing snapshots
without a sample remain readable. DataCoord protects referenced files during
snapshot GC. Upgrade GC before enabling sample producers in a mixed-version
deployment. As the sample contains actual field values, apply the source
collection's storage access controls and snapshot retention policy.

StreamingNode loads the compressed sample with the head snapshot. On the
first eligible filter in a pinned view epoch, it projects the scalar columns
into a private growing segment. A two-dimensional zero vector satisfies
the ANN plan contract. Segcore executes the original predicate in
`FilterOnly` mode and reports `ValidCount`. The epoch caches up to 4096
estimates by predicate digest and releases the segment on drain. An absent
or incompatible sample, unsupported predicate, filter error or missing
field gives `passRatio = 1`. Otherwise use `max(1, ValidCount) / sampleRows`.
When `scalarFallbackPassRatio > 0` (default `0.01`) and an estimated
`passRatio < scalarFallbackPassRatio`, vector routing skips `headTopK`
evaluation, `HeadIndex` probing and segment pruning for that scope, falling
back to unpruned filtered ANN search. QueryNode still evaluates the full filter
over the real segments.

The scope supplies the built-in formula inputs `__topk`, `__nq`,
`__active_centroids`, `__total_rows` and `__pass_ratio` after sampling.
The single `dataCoord.clusterIndex.vector.headTopK` setting accepts an expression
or an assignment to `__head_topk`. For example, a test can set
`__head_topk = 32 + 6 * sqrt(__topk / __pass_ratio)`.

The default uses `24 + 4 * sqrt(k)`, where `k = topK / passRatio`. For a known row count it caps
`k` at the visible rows and applies a floor of
`k / max(1, visibleRows / activeCentroids)`. The function `cap(x, limit)`
returns x for an unknown limit (zero). The router rounds up and clamps
the result to the number of active centroids. The original K is preserved.

A request pins the compiled formula for all of its scopes. An invalid
configuration keeps the last valid policy. An invalid result for a
particular scope falls back to the built-in expression. AutoIndex can
supply a budget through `ClusterHeadHook` before the search, with the
configured formula as fallback. The segment planner receives the resulting
probe count, the original K and the scope pass ratio.

---

## DataCoord Control Plane, Double-Buffer Ledger & GC

### Single-Transaction Atomic Publication via `SegmentChangeGroup`

All cluster visibility transitions — segment shuffles, routine L2 compactions,
and `Init` / `Refresh` snapshot cutovers — converge through the unified
`SegmentChangeGroup` + `PublishGroup` pipeline and commit atomically in a single
Etcd transaction (`Catalog.UpdateAtomic`) under single-leader DataCoord locks
(`DataView` collection lock -> `groupMu` -> `DeltaLedger.LockScope`):

1. **`Init` (`V = 1`)**: when the `AnalyzeTask` finishes, `clusterMaintenanceController`
   stages an empty-member `READY` `SegmentChangeGroup`
   (`SegmentChangeSourceClusterStatsInit`) carrying the candidate snapshot ref,
   originating input lineage, and locked metric; `PublishGroup` verifies under
   locks that inputs were not truncated and metric matches, then commits
   `DataView(V=1)` + clean `ClusterDeltaLedger(V=1)` + `COMMITTED` group in one
   `UpdateAtomic` transaction.
2. **`Shuffle` & L2 Compactions**: folds plan deltas into `open_batch` in the
   same `UpdateAtomic` Etcd transaction as `SegmentChangeGroup` / `DataView` /
   `SegmentInfo` replacement (rejecting post-truncate stale plans whose base
   snapshot version or `<analyze_version>` mismatches the active `DataView`).
   Direct non-staged clustered L2 Mix/ForceMerge batches cap input segment counts
   against `MaxEtcdTxnNum` so single-transaction commits never overflow Etcd's
   txn limit.
3. **`Refresh` (`V -> V + 1`)**:
   - **Pre-dispatch seal**: `SealForRefresh` pulls `min_inflight_version`
     statelessly via `PullClusterScopeInflight` across `CompactionTaskMeta` and
     `segmentChangeGroups`, then atomically moves `open_batch` into `sealed_batch`
     via `retryUntilDone` while opening a fresh `open_batch` for concurrent
     compactions.
   - **Completion commit**: `clusterMaintenanceController` stages an empty-member
     `READY` `SegmentChangeGroup` (`SegmentChangeSourceClusterStatsRefresh`)
     carrying `ExpectedSnapshot(V)` and `PublishedSnapshot(V+1)`; `PublishGroup`
     verifies the expected snapshot fence under locks, clears `sealed_batch = nil`
     while retaining concurrent `open_batch` deltas, and commits
     `DataView.ClusterStats(V + 1)` + updated `ClusterDeltaLedger` + `COMMITTED`
     group in one idempotent `UpdateAtomic` transaction. `DataViewRef` leases
     always `Deref()` on terminal retirement.
4. **`TruncateCollection` / `DropPartition` / `DropCollection`**: aborts active
   `Init`/`Refresh`/`Shuffle` tasks and uncommitted snapshot groups first, bumps
   scope drop epochs, and executes durable Etcd ledger subtree deletes **inside**
   sorted `commitLocks` so no in-flight compaction writer can resurrect a zombie
   ledger key.

### Scheduling Gates, Compaction Queue Priority & GC

- **Mandatory `Init` admission threshold**: `eligible_bytes >= initDataSizeMultiplierLimit * max_segment_size`
  (default `10x`) is enforced strictly at **automatic patrol admission** once
  `is_clustering_key = true` is set (and, for vector clustering keys, an eligible
  ANN index exists on the clustering key field; no small-data exemption, and no
  redundant byte-threshold re-check when a queued task is dispatched to a worker).
  `ManualCompaction(MajorCompaction=true)` is retired and immediately returns
  `InputError` (`ErrClusteringCompactionClusterNotSupport`).
- **Pure data-driven `Refresh` triggers** (single-flight per scope, gated if sorted pre-`analyze_time` L1 segments remain un-ingested; zero wakeups on an empty `open_batch` without `sealed_batch`):
  1. **`sealed_retry`**: `sealed_batch != nil` (crash/worker retry; ungated by L2 convergence),
  2. **`first_calibration`**: `V == 1 && !open_batch.IsEmpty()` once pre-`analyze_time` sorted L1 segments have entered L2 (ungated by L2 convergence),
  3. **`delta_file_cap`**: `len(open_delta_log_ids) >= maxPendingDeltaFiles` (`512`, ledger-protection escape valve; ungated by L2 convergence), or
  4. **`delta_threshold`**: `open_changed_rows >= refreshMinDeltaRows` (`10,000`) **and** `open_changed_rows / max(1, current_L2_rows) >= refreshDeltaRatio` (`0.15`), **provided all repair groups of snapshot `V` have converged** (no visible healthy flushed L2 segment in a repair group has `cluster_snapshot_version < V`, and no active L2 Shuffle task or non-terminal L2 `SegmentChangeGroup` is in flight on the scope).
- **`ClusterIndexPolicy` (`L1 > L2` priority, multi-group L2 batching, and handoff cap)**:
  - **L1 queue**: triggers on initial pre-`analyze_time` L1 drain / `current_L2_rows == 0`, when `pending_L1_rows / (pending_L1_rows + current_L2_rows) >= shuffleL1Ratio` (`0.10`), or when the oldest eligible L1 segment waits `>= shuffleL1MaxWait` (`86400s` / `24h`). Slices batches within `len(batch) <= shuffleL1MaxBatchSegments` (`128`), `batchBytes <= 8 * preferSegmentBytes`, and `SegmentChangeGroupMaxMembers` (`512`).
  - **L2 repair queue**: defers while any `L1 Shuffle` task/group is active on the scope (`!hasActiveL1`), selects idle `< V` segments from non-special repair groups (`disable_version > 0 || cross_group_ratio >= 0.05 || cross_cluster_ratio >= 0.15`), orders candidate groups strictly by **`Score(g) = group_total_rows * (2 * eff_cross_group + eff_cross_cluster)` descending** (`eff_* = 1.0` when `disable_version > 0`, so draining groups always rank first; tie-broken by `group_id ASC`), and **greedily packs multiple repair groups into combined batches**:
    - Per-batch **slicing caps** (strictly slicing ceilings, **not** an accumulation threshold—if only `1%` of L2 needs repair after `Refresh`, it dispatches immediately; if `30%` needs repair, it slices into `<= 5%` batches): `batchRows <= max(1, ceil(shuffleL2BatchRatio (0.05) * total_L2_rows))` (allowing a single oversized segment `> 5%` as a 1-segment batch), `len(batch) <= shuffleL2MaxBatchSegments` (`128`), and `len(batch) + 1 + estOutputSegs <= 512`. Coalescing multiple repair groups merges cross-group tail rows in DataNode memory before upload, preventing micro-fragment fan-out.
    - Per-scope **handoff inflight watermark cap**: statelessly pulls source rows across active L2 Shuffle tasks and non-terminal L2 `SegmentChangeGroup`s awaiting index build / QueryNode view handoff (`inflight_L2_rows` via `PullClusterScopeInflight`); unconditionally admits 1 top-priority batch when `inflight_L2_rows == 0`, and admits additional batches while `inflight_L2_rows + batchRows <= max(1, ceil(shuffleL2MaxInflightRatio (0.10) * total_L2_rows))`, bounding QueryNode segment-handoff memory jitter to `<= 10%`, while `CompactionQueue` preserves `L1 > L2` and `PlanID ASC`.
  - Legacy `ClusteringCompactionPolicy` and `ManualCompaction(MajorCompaction=true)`
    are retired (`ErrClusteringCompactionClusterNotSupport`); historical
    `PartitionStats` remain read-compatible.
- **Walk-first producer-before-consumer GC**:
  - **Snapshots**: retains every snapshot version referenced by active/historical
    pinned `DataView`s plus `snapshotGCRetainVersions` (`2`) additional historical
    versions past `snapshotGCRetainDuration` (`600s`); fails closed on unparsed keys.
  - **Orphan deltas**: walks object storage **first** to collect aged candidates
    (`> 24h`), and **only after** the walk completes collects protected IDs in
    strict `active CompactionTasks -> non-terminal SegmentChangeGroups -> ClusterDeltaLedger`
    order, eliminating TOCTOU deletion races.

---

## StreamingNode & QueryNode Two-Phase Query Routing

### Synchronous `Preparing -> Up` Resource Preparation on StreamingNode

During `QueryView` `Preparing -> Up`, `clusterViewModule` prepares an immutable
`PinnedClusterView` with **zero lazy I/O in `Up`**:

1. **Epoch & schema short-circuiting**: captures `VChannelWALView` locally (zero
   `QueryViewLoadInfo` pre-RPC), short-circuits with zero RPCs on schemas that
   cannot hold any clustering key, and caches prepared state across
   `StreamingVersion`-only flushes whenever `(CompactVersion, LoadInfoVersion)`
   is unchanged. On DataCoord, `GetStreamingNodeQueryViewResources` skips BM25
   serialization entirely on collections without BM25 functions.
2. **Shared `HeadSnapshotBinding` cache**: pins shared `(scope, analyze_ver, V)`
   `HeadIndex` + 2-column `(group_id, cluster_local_id)` routing tables via
   `Refs++` while unpinned entries obey dynamically refreshable
   `streaming.clusterHeadCacheCapacity` (`256`) and `clusterHeadMaxMemoryMB`
   (`512 MiB`) limits (closing C++ handles outside the cache mutex and isolating
   singleflight loads from caller context cancellation).
3. **Incremental dirty-group CoW `ViewMCCC`**: copies clean `GroupMCCC` maps by
   pointer from the previous view and recomputes only groups whose segment set
   changed, reading each new segment's MCLV footer via the 16 KiB two-step tail
   read (propagating the 15s `readCtx` timeout through StorageV3 manifest loads).
   Builds the global `EmptyClusterBitset` (`1` = zero rows across all segments
   in the partition) and isolates any group containing an unloaded/missing MCLV
   segment into `FallbackGroups` (retaining all segments of that group without
   failing the view).

### Phase-1 Pruning (StreamingNode) & Phase-2 Execution (QueryNode / Segcore)

- **Vector Phase-1 Routing** (Knowhere `feature::KNN` Gate: excludes only exact
  `KNN` indexes and empty index type via `clusterquery.IsClusterSupportedVectorIndexType`,
  never hardcoding ANN index names; binary and sparse types are guarded orthogonally):
  1. Unconditionally prunes pure-NULL `G_special` segments (`0` active queries in Sparse CSR).
  2. Decodes `ProbeShape` and compacts finite query vectors **once per request**
     across all partitions, then probes `Head.SearchMasked(queries, head_topK, EmptyClusterBitset)`
     using the built-in `headTopK` policy or an active `extension.ClusterHeadHook`.
     When no route hook is active, a positive `search_params["head_topk"]` or
     `dataCoord.clusterIndex.vector.headTopK` integer fixes the probe count, with
     request values taking precedence. When a route hook is active, `search_params`
     is forwarded untouched to the hook and `head_topk` request overrides are ignored.
     Search requests can supply a positive count only; expression text is read
     from server configuration.
  3. **Deterministic non-zero `SegmentMCCC` pruning and Sparse Active-Query CSR encoding (`VectorSegmentSearchHints`)**:
     - Instead of allocating dense `nq` proto sub-messages per segment, each routed segment carries a compact **Sparse Active-Query CSR** layout (`nq`, strictly ascending `query_indices`, `cluster_counts`, flattened distance-ordered `cluster_ids`, and optional per-active-query `topks` and `search_budgets`), bounded by `maxHintEntries` (`1,048,576` total `cluster_ids` entries across a plan):
       - **Pruned-empty queries** (including unhit groups `len(probedByGroup[gid]) == 0` and segments with zero matching `SegmentMCCC`) are **omitted** from `query_indices` (`0` bytes on wire).
       - **Unconstrained fallback queries** (segments in `FallbackGroups`, unknown groups, or missing `SegmentMCCC`) appear in `query_indices` with `cluster_counts[i] == 0`.
       - **Routed queries (`cluster_counts[i] > 0`)**:
         - Under the default deterministic policy (no `ClusterRouteHook`), every segment with `sum(SegmentMCCC) > 0` across the probed centroids records its **distance-ordered** `cluster_ids` slice while leaving `topks` and `search_budgets` empty (`0` bytes on wire, preserving full request `topK` and caller index search parameters).
         - When an optional `extension.ClusterRouteHook` is active, candidate segments with `SegmentMCCC > 0` (along with their physical `IndexType` from `StreamingNodeClusterResource`) are passed to `PlanClusterSegments` in Phase 1 to select surviving segments and assign **per-query, per-segment** `(SegmentTopK, SearchBudget)` directly into `topks` and `search_budgets` (failing open to deterministic routing on error, with zero segment-level `max` aggregation inflation across `nq`).
     - **Per-segment `SegmentSelection` stripping**: at the end of `RoutePinnedView`, every clustered segment with `len(query_indices) == 0` (pruned across all `nq` queries) is removed individually from `worker.SegmentSelection` and `worker.VectorClusterHints` on each `QueryWorkNode` (and any `QueryWorkNode` left with zero surviving segments is dropped from `plan.WorkNodes`, skipping Phase-2 RPCs).
- **Scalar & `IS NULL` / `IS NOT NULL` Phase-1 Pruning**:
  - Evaluates predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `LIKE 'prefix%'`,
    `Bool`, `IS NULL`, `IS NOT NULL`) against **both** active (`disable_version == 0`)
    and draining (`disable_version > 0`) `GroupState` ranges and `is_null_group`
    flags; unclustered L0/L1 segments (`cluster_group_id == 0`) are never pruned.
- **QueryNode & Segcore Phase-2 Execution**:
  - `QNQueryViewHandler` skips `SerializedExprPlan` decoding entirely on
    unhinted searches (`0` extra decodes) and shares a single validated probe
    shape with `DirectSegmentTaskExecutor`.
  - Pinned-view `SearchTask`s sharing identical `(QueryViewKey, Collection, SegmentSet, TTL, ConsistencyLevel)`
    and compatible hints merge into combined `NQ` batches in QueryNode's scheduler;
    `Concat` shifts Sparse CSR `query_indices` by the accumulated batch offset so each
    sub-query preserves its exact per-query `(cluster_ids, topk, search_budget)` without
    cross-query `max` inflation.
  - Go borrows the protobuf Sparse CSR slices directly across CGo (`unsafe.SliceData`,
    zero intermediate heap repack) into `AsyncSearchWithClusterHints`. Segcore
    `ExecPlanNodeVisitor` short-circuits all-empty batches before `FilterBitsNode`
    (zero scalar filter or cold index I/O), `ClusterQueryBatch` gathers active
    queries and forwards per-query `knowhere::SearchHint{cluster_ids, topk, search_budget}`
    onto the query `DataSet`, and `SearchOnSealedIndex` shrinks `search_params.topk_`
    to the active batch's `max_query_topk` when bounded. Results scatter back with
    metric-appropriate sentinels using a `.bss`-preallocated `PreallocatedOOMFuture`
    + Go `nilCFuture` guard so `std::bad_alloc` returns `MemAllocateFailed` safely
    without risking a `SIGSEGV`.

---

## Configuration & Observability

### Core Configuration Parameters

| Key | Default | Dynamic | Description |
| --- | --- | --- | --- |
| `dataCoord.clusterIndex.initDataSizeMultiplierLimit` | `10` | Yes | Mandatory minimum sorted L1 footprint (`10 * max_segment_size`) checked at automatic `Init` admission |
| `dataCoord.clusterIndex.clusterTrainSizeLimit` | `4096` | Yes | Maximum sampled training data size in MB for `ClusterStatsInit` (`sampledBytes = min(clusterTrainSizeLimit, ceil(fieldBytes * trainSampleRatio))`) |
| `dataCoord.clusterIndex.preferSegmentSizeRatio` | `0.9` | Yes | Preferred target segment size ratio relative to `max_segment_size` |
| `dataCoord.clusterIndex.groupSplitSizeMultiplier` | `2.0` | Yes | Multiplier on `maxSegmentRows` defining `R_max_group` for online group splits |
| `dataCoord.clusterIndex.groupDeleteRatio` | `0.10` | Yes | Fraction of `R_max_seg` below which lineage-free groups shrink or merge |
| `dataCoord.clusterIndex.maxActiveGroups` | `384` | Yes | Maximum active writable groups per scope (hard ceiling `384`; total ceiling `400` with `16` turnover slots) |
| `dataCoord.clusterIndex.maxFragmentsPerGroup` | `2` | Yes | Maximum fragment segments allowed per Cluster L2 group (`cluster_group_id > 0`) before Two-Tiered fragment compaction triggers (minimum `1`) |
| `dataCoord.clusterIndex.compactionMiddleSizeRatio` | `0.5` | Yes | Target middle-tier segment size ratio relative to expected segment size for Cluster L2 group Two-Tiered compaction, in `(0.1, 0.5]` |
| `dataCoord.clusterIndex.shuffleL1Ratio` | `0.10` | Yes | Pending sorted L1 row ratio `pendingL1 / (pendingL1 + currentL2)` triggering `L1 Shuffle` |
| `dataCoord.clusterIndex.shuffleL1MaxWait` | `86400` | Yes | Maximum wait (`24h`) before automatically flushing pending sorted L1 segments into `L1 Shuffle` |
| `dataCoord.clusterIndex.shuffleL1MaxBatchSegments` | `128` | Yes | Maximum input L1 segments packed into a single `L1 Shuffle` batch |
| `dataCoord.clusterIndex.shuffleCrossGroupThreshold` | `0.05` | Yes | Outbound `cross_group_ratio` threshold qualifying an active group for `L2 Shuffle` |
| `dataCoord.clusterIndex.shuffleCrossClusterThreshold` | `0.15` | Yes | Outbound `cross_cluster_ratio` threshold qualifying an active vector group for `L2 Shuffle` |
| `dataCoord.clusterIndex.shuffleL2BatchRatio` | `0.05` | Yes | Per-batch source-row slicing cap (`5%` of scope L2 rows; strictly a slicing ceiling, not an accumulation threshold) for multi-group `L2 Shuffle` |
| `dataCoord.clusterIndex.shuffleL2MaxInflightRatio` | `0.10` | Yes | Per-scope in-flight + awaiting-handoff `L2 Shuffle` source-row cap (`10%` of scope L2 rows; admits 1 batch unconditionally when inflight is `0`) |
| `dataCoord.clusterIndex.shuffleL2MaxBatchSegments` | `128` | Yes | Maximum input L2 segments packed into a single multi-group `L2 Shuffle` batch |
| `dataCoord.clusterIndex.refreshPatrolInterval` | `60` | Yes | Interval in seconds for `ClusterStatsRefresh` trigger patrol |
| `dataCoord.clusterIndex.refreshDeltaRatio` | `0.15` | Yes | Changed-row ratio `open_changed_rows / max(1, current_L2_rows)` (`15%`) triggering `Refresh` once prior L2 repair groups converge |
| `dataCoord.clusterIndex.refreshMinDeltaRows` | `10000` | Yes | Minimum `open_changed_rows` required alongside `refreshDeltaRatio` |
| `dataCoord.clusterIndex.maxPendingDeltaFiles` | `512` | Yes | Ungated `open_batch` delta-file escape valve triggering `ClusterStatsRefresh` |
| `dataCoord.clusterIndex.snapshotGCRetainVersions` | `2` | Yes | Historical `ClusterStatsSnapshot` versions retained per scope beyond active views |
| `dataCoord.clusterIndex.snapshotGCRetainDuration` | `600` | Yes | Retention duration in seconds (`10m`) for unreferenced snapshot directories |
| `dataCoord.clusterIndex.vector.scalarSampleRows` | `512` | Yes | Maximum candidate rows per vector Init or Refresh scope, capped at 8192. Zero disables sampling |
| `dataCoord.clusterIndex.vector.scalarSampleRatio` | `1.0` | Yes | Fraction of physical input rows before the candidate cap, in [0, 1] |
| `dataCoord.clusterIndex.vector.scalarSampleMaxBytes` | `4194304` | Yes | Maximum serialized or compressed scalar sample size in bytes (default `4 MiB`, capped at `64 MiB`; `0` disables sampling) |
| `dataCoord.clusterIndex.vector.scalarFallbackPassRatio` | `0.01` | Yes | Minimum estimated filter pass ratio below which vector routing skips `headTopK` probing and segment pruning (`0` disables fallback) |
| `dataCoord.clusterIndex.vector.trainSampleRatio` | `0.10` | Yes | Fraction of eligible sorted L1 rows sampled during `Init` K-Means training |
| `dataCoord.clusterIndex.vector.centroidGrowthExponent` | `0.301` | Yes | Power-law exponent `k` in target centroid curve `K*(N) = clamp(100K * (N / 100M)^k, K_min, K_max)` |
| `dataCoord.clusterIndex.vector.minCentroids` | `1000` | Yes | Minimum target vector centroids `K_min` |
| `dataCoord.clusterIndex.vector.maxCentroids` | `1000000` | Yes | Maximum target vector centroids `K_max` |
| `dataCoord.clusterIndex.vector.centroidSplitRatio` | `5.0` | Yes | Overload threshold `5.0 * L_target` above which writable centroids split |
| `dataCoord.clusterIndex.vector.centroidDeleteRatio` | `0.05` | Yes | Shrink threshold `0.05 * L_target` below which lineage-free centroids are disabled |
| `dataCoord.clusterIndex.vector.cluster_type` | `KMEANS` | Yes | Knowhere clustering implementation |
| `dataCoord.clusterIndex.vector.indexType` | `HNSW` | Yes | Head index type for `Init` and `Refresh` (`num_centroids <= 1` falls back to `FLAT`; legacy `dataCoord.clusterIndex.vector.index.index_type` supported as fallback) |
| `dataCoord.clusterIndex.vector.indexParams` | `{}` | Yes | JSON string of extra HeadIndex build options (such as `{"M": 16, "efConstruction": 200}`); field determines metric and dimension |
| `dataCoord.clusterIndex.vector.analyzeParams` | `{}` | Yes | JSON string of extra Knowhere clustering analysis options |
| `dataCoord.clusterIndex.vector.compactionPlanParams` | `{}` | Yes | JSON string of extra Knowhere compaction-plan options |
| `dataCoord.clusterIndex.vector.enableRouting` | `true` | Yes | Enable Phase-1 `HeadIndex` routing and Phase-2 cluster hints |
| `dataCoord.clusterIndex.vector.headTopK` | Square-root expression above | Yes | One head formula, a positive count for manual probes, or 0 to restore the default. |
| `streaming.clusterHeadCacheCapacity` | `256` | Yes | Max unpinned `HeadSnapshotBinding` entries cached per StreamingNode vchannel |
| `streaming.clusterHeadMaxMemoryMB` | `512` | Yes | Max unpinned `HeadIndex` memory budget (MiB) per StreamingNode vchannel |
| `queryNode.enableClusterIndexPrune` | `true` | Yes | Enable Phase-1 Cluster Index scalar range and vector/scalar `IS [NOT] NULL` segment pruning |

Move any `knowhere.cluster.*` overrides to `dataCoord.clusterIndex.vector.*`
before upgrading. Use `headTopK` for both former head probe keys, and pass custom
engine options via the standard JSON string parameters `indexParams`,
`analyzeParams`, and `compactionPlanParams` (preserving exact key casing such as
`M` and `efConstruction`).

### Key Prometheus Metrics

- **DataCoord**: `datacoord_cluster_open_batch_delta_files`, `datacoord_cluster_open_batch_changed_rows`,
  `datacoord_cluster_refresh_accumulated_files_total`, `datacoord_cluster_refresh_cutover_lock_duration_us`,
  `datacoord_cluster_inflight_min_version`, `datacoord_cluster_refresh_trigger_total`,
  `datacoord_cluster_refresh_publish_total`, `datacoord_cluster_draining_groups_count`,
  `datacoord_cluster_protected_lineage_items_count`, `datacoord_cluster_gc_reclaimed_objects_total`.
- **StreamingNode**: `streaming_node_cluster_head_scopes_total{result="routed|fallback"}`,
  `streaming_node_cluster_head_probe_latency_seconds`, `streaming_node_cluster_fallback_groups`,
  `streaming_node_cluster_mclv_tail_read_total{rtt="1|2"}`.
- **QueryNode / Segcore**: `querynode_cluster_hint_requests_total`,
  `internal_cluster_leaf_batches_total{outcome="applied|pruned_empty|mixed|ordinary"}`,
  `internal_cluster_leaf_queries_total{outcome="hinted|pruned_empty|mixed_fallback"}`.

---

## Compatibility, Limitations & Staged PR Rollout

1. **Legacy `PartitionStats` & Config Compatibility**:
   - Deprecated `common.enableVectorClusteringKey` and `dataCoord.compaction.clustering.*`
     are superseded by `dataCoord.clusterIndex.*` (retained only as inert config
     stubs so historical `milvus.yaml` files parse cleanly).
   - Existing segments and historical `PartitionStats` remain readable during
     rolling upgrades; legacy vector centroid pruning is gated on verified
     approximate index types so exact `FLAT` searches never drop recall.
2. **Known Deferred Scope (Explicit TODOs)**:
   - External collections (`IsExternal()`) bypass Cluster Index scheduling.
   - `DropIndex -> CreateIndex` on a vector clustering key supports rebuilding
     segment indexes with the **same** `metric_type` (explicit user
     `metric_type` required for `AUTOINDEX`), while the published
     `ClusterStatsSnapshot` metric binding is immutable; changing a clustered
     collection's `metric_type` in place is not supported and is rejected with
     `ErrParameterInvalid`.
   - `clustering.projection_fields` (`WithClusteringProjectionFields` in the Go
     SDK) is intercepted with `ErrServiceUnimplemented` at the SDK / Proxy entry
     point as a reserved placeholder.
   - End-to-end CMEK encryption for cluster snapshot/MCLV/delta artifacts is
     deferred (`TODO`): CMEK-encrypted collections are skipped early during
     DataCoord Cluster Index scheduling (`Init`, `Shuffle`, `Refresh`) and fail
     closed at worker boundaries until DataCoord and StreamingNode cipher
     contexts are plumbed.
3. **Staged Upstream PR Plan (`PR-1` through `PR-10`)**:
   - **PR-1**: Design doc, storage path contract, `.proto` contracts, `dataCoord.clusterIndex.*` params, `clusterutil` invariants, and legacy pruner/policy safety guards.
   - **PR-2**: Columnar Parquet codecs (`centroids.parquet`, `delta.parquet`, two-step footer `MCLV`) and StorageV1/V2/V3 row-stats I/O + `ManifestTakeReader`.
   - **PR-3**: Knowhere dependency bump, single-CGO `KmeansClustering::RunClusterStatsInit`, `HeadIndex` + `ProcessHeadCache`, and C++ `IndexBuilder` MCLV histogram verification.
   - **PR-4**: DataNode `ClusterStatsInit` (`AnalyzeTask`) and standalone 4-step `ClusterStatsRefresh` worker execution.
   - **PR-5**: DataNode single-pass direct `ClusterShuffleCompactor` and L2 `Mix`/`Sort`/`BumpSchemaVersion` `min(version)` & negative delta emission.
   - **PR-6**: DataCoord inline double-buffer `ClusterDeltaLedger` (`datacoord-meta/cluster-delta-ledger/...`), atomic `DataView` / `SegmentChangeGroup` single-transaction publication, and 7-level snapshot & orphan delta GC.
   - **PR-7**: DataCoord `clusterMaintenanceController`, `DataViewRef`-leased `clusterRefreshTask`, `ClusterIndexPolicy` (`L1 > L2`), and `TruncateCollection` lifecycle integration.
   - **PR-8**: StreamingNode synchronous `QueryViewResourceModule` (`ViewMCCC`, `HeadSnapshotBinding` LRU, Phase-1 vector/scalar pruning) and QueryNode/Segcore Phase-2 active-query execution.
   - **PR-9**: Cluster Index parameter tuning, filter-selectivity scalar sampling (`scalar_sample.binpb.zst`), configurable `headTopK` formula, and `ClusterHeadHook` / `ClusterRouteHook` extensions.
   - **PR-10**: Go SDK options, automatic `is_clustering_key` + `CreateIndex` trigger (including one-way `AlterCollectionField`), `clusterTrainSizeLimit` proportional pricing, Cluster L2 default Two-Tiered Compaction, same-metric segment index rebuilds, and retirement of legacy `ClusteringCompaction` / `ManualCompaction(MajorCompaction=true)`.
