# MEP: Multiple Scalar Indexes per Field

- **Created:** 2026-11-30
- **Status:** Stage 1 (Creation Policy & DDL Surface), Stage 2 (Load Path & Segment Lifecycle), and Stage 3 (Index Selection & Conjunction Reordering) implemented behind the `dataCoord.index.multiScalarIndex.enable` version gate (`3.1.0`)
- **Component:** Proxy, DataCoord, RootCoord, QueryCoord, QueryNode, Segcore, ParamTable

## Summary

Milvus previously enforced a single-index-per-field limit on non-JSON scalar fields and handled JSON multi-path indexes through special-cased logic. This feature enables **multiple distinct scalar indexes on the same scalar field** (or on the same JSON path), allowing mixed filter workloads on a single column (for example, `BITMAP`/`INVERTED` for equality and `IN`, `STL_SORT` for range, `TRIE` for prefix, and `NGRAM`/`FMINDEX` for substring/pattern matching) as well as online index staging via a per-index `visible` switch.

The full feature is delivered incrementally as a multi-stage PR stack:

1. **Creation Policy & DDL Surface (Stage 1):** Per-field scalar index cap, normalized duplicate detection, per-index `visible` property with hot-reloadable `AlterIndex`, backward-compatible omitted `index_name` resolution, `DescribeIndex` deterministic ordering and field/path filtering, and rolling-upgrade gating across `CreateIndex` and snapshot restore.
2. **Load Path & Segment Lifecycle (Stage 2):** QueryView/LoadConfig visibility filtering and hot-reload refresh on `AlterIndex`, aligned Go/C++ single-index raw-column skipping policy, `(field_id, index_id)`-keyed sealed segment loading/reopening/dropping, and cold-slot-friendly static capability resolution.
3. **Index Selection & Conjunction Reordering (Stage 3, this stage):** Pure metadata-only eligibility gating and deterministic family-priority ranking in `DetermineExecPath`, unified `PatternMatch` selection with pre-pin `NGRAM` `min_gram` filtering, ordered post-pin candidate walk across expression and value-lookup consumers, and zero-I/O `GetIndexRequirement`-driven conjunction reordering over `PeekIndexCapabilities`.
4. **Subsequent stages (to be added to this document in follow-up PRs):** Query-time index hints (`index_hints` / `index_hint_strict`), execution explain (pipeline, timing, per-segment detail), per-index load status reporting, and Go client SDK support.

## Motivation

- **One scalar index cannot cover mixed predicates:** No single scalar index family accelerates every operator well. On a `VarChar` field, equality/`IN` favors `BITMAP` or `INVERTED`, range favors `STL_SORT`, prefix favors `TRIE`, and substring/wildcard `LIKE` favors `NGRAM` or `FMINDEX`. On JSON paths, users may combine a flat `JSON` inverted index with typed path projections or roll out new parameters (`min_gram`, `bitmap_cardinality_limit`) before dropping an old index.
- **No safe way to stage or retire an index online:** Without a per-index `visible` switch, creating an additional scalar index on a loaded collection cannot be decoupled from exposing it to query traffic.
- **Inconsistent `DescribeIndex` and error semantics:** Map-order `DescribeIndex` results, ignored `field_name` filters, and generic `"at most one distinct index is allowed per field"` errors (even for cross-field name collisions) must be normalized before multiple indexes coexist on one field.

## Goals and Non-Goals (Stages 1–3)

### Goals

- **Stage 1 (Creation Policy & DDL Surface):**
  - Allow up to `dataCoord.index.multiScalarIndex.maxNumPerField` (default `10`) distinct scalar indexes per scalar field (or per `(field, json_path)` target for JSON fields).
  - Keep vector fields strictly single-index per field.
  - Introduce per-index `visible` (`true`/`false`, default `true`), configurable at `CreateIndex` and hot-reloadable via `AlterIndex` without releasing the collection.
  - Reject duplicate scalar definitions across names via normalized build keys while preserving idempotent `CreateIndex` retries (including scalar `AutoIndex` drift).
  - Keep omitted-`index_name` compatibility on gRPC `DropIndex`, `GetIndexState`, and `GetIndexBuildProgress` when unambiguous, failing with `ErrIndexDuplicate` when multiple indexes match.
  - Guard multi-scalar creation and snapshot restore behind `dataCoord.index.multiScalarIndex.enable` (`VersionGateSwitcher`, `3.1.0`) for safe rolling upgrades.
- **Stage 2 (Load Path & Segment Lifecycle):**
  - Filter QueryView / `LoadConfig` index lists to `visible=true` indexes and automatically refresh active collection load requirements when `AlterIndex` commits (alongside `CreateIndex` and `DropIndex`), while keeping hidden (`visible=false`) indexes building normally on the build path.
  - Enforce a single, aligned raw-column skipping rule across Go resource estimation and C++ Segcore loading: skip a field's raw column only when a non-primary field carries a single resident raw-data-capable index (and only vector fields on StorageV3).
  - Key sealed-segment scalar index loading, reopening, dropping, and QueryNode segment metrics by `(field_id, index_id)` so sibling indexes coexist and drop independently without field-level assertions or JSON-path special cases.
  - Populate static capability metadata at index registration time so capability resolution avoids opening cold lazy index slots and skips unrelated typed JSON paths.
- **Stage 3 (Index Selection & Conjunction Reordering):**
  - Select deterministically among multiple scalar indexes on the same field via a pure metadata-only selector (`DetermineExecPath`) without pinning payloads, casting reader objects, or probing support by exception.
  - Rank eligible candidates by path specificity, exactness, JSON root prefix length, operator-specific family priority (equality/`IN`, ordered range, prefix, anchored substring/suffix, two-phase LIKE/regex, and cheap value lookup), and ascending `IndexIdentity` tie-break.
  - Walk the ordered candidate list once across post-pin runtime guards (`FMINDEX` count-first cost guard, legacy `NGRAM` `CanHandle`, JSON `CastTypesOf` / path view resolution, and cheap `ValueLookup` consumers) before falling back to `RawData` / `JsonStats`.
  - Align conjunction reordering (`ReorderConjunctExpr`) with `DetermineExecPath` through a shared `GetIndexRequirement()` contract and zero-I/O `PeekIndexCapabilities`, keeping cold lazy slots unpinned while promoting single-phase exact pattern lookups and preserving two-phase LIKE batch fusion.

### Non-Goals (Stages 1–3)

- **Multiple vector indexes per field:** Vector fields retain their single-index, vector-only replacement (`indexes_to_replace`), and `visible=true` invariants.
- **Query hints, execution explain, per-index load status, and SDK APIs:** Covered by subsequent stages in this stack, which will extend this document.

---

## 1. Creation Policy & DDL Surface

### 1.1 Admission Rules, Per-Target Cap, and Duplicate Detection

Creation policy is evaluated in a single read-locked pass in `IndexMeta.PlanCreateIndex` ([meta.go](../../../internal/datacoord/index/meta.go)):

- **Target scope:** Non-JSON scalar fields are scoped by `fieldID`; JSON fields are scoped by `(fieldID, json_path)` after `ParseAndVerifyNestedPath` encodes the nested path as an RFC 6901 JSON Pointer (`EncodeJSONPointer` in [json_util.go](../../../internal/util/typeutil/json_util.go)). Active indexes matching the target are collected into `candidates` sorted by `IndexID` ascending, alongside any collection-wide `collidingIndex` matching `targetName`.
- **Normalized scalar build key (`normalizeScalarBuildKey`):**
  - Canonicalizes the scalar index alias `Trie` -> `TRIE` via `NormalizeScalarIndexType` ([index_type.go](../../../internal/util/indexparamcheck/index_type.go)). The retired legacy aliases `"Asceneding"` and `"marisa-trie"` are removed from [conf_adapter_mgr.go](../../../internal/util/indexparamcheck/conf_adapter_mgr.go) and rejected across Proxy/RootCoord/DataCoord creation and snapshot restore paths (while existing persisted definitions remain readable, alterable, and droppable until migrated).
  - Normalizes JSON comparison fields (`json_path`, upper-trimmed `json_cast_type`, upper-trimmed `json_cast_function`).
  - Canonicalizes integer string parameters (`min_gram`, `max_gram`, `fm_sa_sample_rate`, `fm_block_bytes`, `bitmap_cardinality_limit`) and populates `FMINDEX` defaults (`FmSaSampleRateDefault = 8`, `FmBlockBytesDefault = 64`, shared as the single Go source of truth across [fm_index_checker.go](../../../internal/util/indexparamcheck/fm_index_checker.go), [slots.go](../../../internal/datacoord/index/slots.go), and [meta.go](../../../internal/datacoord/index/meta.go)) so `"02"` vs `"2"` and omitted vs explicit defaults match.
  - Excludes configurable/mutable index properties (`IsConfigableIndexParam`) via `filterIndexParams` ([type.go](../../../internal/datacoord/index/type.go)), including keys nested inside the `"params"` JSON object, while re-encoding surviving JSON objects canonically so formatting or key-order differences do not break idempotency.
- **Evaluation order in `PlanCreateIndex`:**
  1. **Idempotency check:**
     - Vector fields: match `(reqName == "" || idx.IndexName == reqName) && checkParams(ctx, idx, req)` (where `checkParams` symmetrically filters `IsConfigableIndexParam` on both stored and incoming `UserIndexParams`).
     - Scalar fields: match by `sameBuildKey` (exact `reqName` when provided; otherwise `defaultBaseName` first, then any candidate with the same build key), falling back to the self-contained legacy `findScalarAutoIndexDrift` helper for `AutoIndex` config drift (filtering by full drift criteria including JSON cast type/function before requiring a unique match).
     - When matched: if the request explicitly sets `visible` to the opposite of the existing index's `visible`, reject with `ErrParameterInvalid` (`index "<name>" already exists with visible=<bool>; use AlterIndex to change visible`); otherwise return `ErrIndexOperationIgnored`.
  2. **Permanent `InputError` validations** (evaluated before the upgrade gate so invalid requests fail deterministically):
     - Vector field with any existing active index -> reject (`creating multiple indexes on a vector field is not supported`).
     - Scalar field with a different-named index having the same normalized build key -> reject (`field <id> already has index "<name>" with the same definition`).
     - Scalar field already at `dataCoord.index.multiScalarIndex.maxNumPerField` -> reject (`field <id> already has <n> indexes, the limit is <limit>`).
  3. **Collection-wide index name uniqueness:**
     - If `collidingIndex != nil` and `reqName == ""`, reject (`index name "<name>" derived for field <id> is already used by an index with a different definition; specify index_name explicitly`) rather than auto-numbering.
     - If `collidingIndex != nil` and `reqName != ""`, reject (`index name is already used by another index in this collection`).
  4. **Software-upgrade / operator gate:**
     - When `!isVector && len(candidates) > 0`, consult `checkMultiScalarIndex()`.

### 1.2 Naming Rules and Omitted `index_name` Compatibility

- **`CreateIndex`:** When `index_name` is empty, `defaultBaseName` is always derived as `field.GetName()` (or `field.GetName() + json_path` for JSON) without auto-numbering. An unnamed request succeeds if that derived name is unused (and all other creation rules pass), and is rejected with a prompt to specify `index_name` explicitly whenever the derived name is already occupied by an index with a different definition.
- **gRPC `DropIndex` / `GetIndexState` / `GetIndexBuildProgress`:** Proxy (`resolveIndexNameByField` in [task_index.go](../../../internal/proxy/ddl/task_index.go)) preserves single-index compatibility when `index_name` is omitted and `field_name` (including dynamic/JSON key notation resolved by `resolveTargetField`) is provided:
  - `0` matching indexes: `DropIndex` succeeds as a no-op; `GetIndexState` and `GetIndexBuildProgress` return `ErrIndexNotFound`.
  - `1` matching index: resolves unambiguously to that index's `IndexName`.
  - `>= 2` matching indexes: returns `ErrIndexDuplicate`.
  - In DataCoord `Server.DropIndex` ([index_service.go](../../../internal/datacoord/index_service.go)), the ambiguous-name check (`!DropAll && len(indexes) > 1`) runs before the loaded-collection check so callers get `ErrIndexDuplicate` directly.
- **`AlterIndex` and RESTful v2 index endpoints:** Continue to require an explicit `index_name` so mutations never target an unintended sibling index.

### 1.3 Per-Index `visible` Property and Hot-Reloadable `AlterIndex`

- **Property key & helper:** `common.IndexVisibleKey = "visible"` and `common.IsIndexVisible(kvs ...*commonpb.KeyValuePair) (bool, bool)` ([common.go](../../../pkg/common/common.go)) read the flattened `IndexParams` KV slice (defaulting to `true` when omitted), matching `IsMmapIndexEnabled` and `GetWarmupPolicy`.
- **Validation:** `ValidateVisibleIndexParams` ([index_params_validation.go](../../../internal/util/indexparamcheck/index_params_validation.go), [index_type.go](../../../internal/util/indexparamcheck/index_type.go)) rejects non-boolean values and rejects `visible=false` on vector fields across Proxy `CreateIndex`, DataCoord `CreateIndex`/`AlterIndex`, RootCoord `prepareBoundFieldIndex`, and snapshot restore.
- **Hot-reloadable `AlterIndex`:** `hotReloadableIndexParams` (`IsHotReloadableIndexParam` / `OnlyHotReloadableIndexParams` in [index_params.go](../../../pkg/util/indexparams/index_params.go)) registers `common.IndexVisibleKey` as hot-reloadable. Proxy `AlterIndexTask.PreExecute` skips the loaded-collection release check when `OnlyHotReloadableIndexParams` is true, while any non-hot-reloadable property change still requires releasing the collection first.
- **Nested `"params"` cleanup:** `DeleteParams` ([type.go](../../../internal/datacoord/index/type.go)) and `UpdateParams` ([index_service.go](../../../internal/datacoord/index_service.go)) remove overwritten or deleted keys from both top-level KVs and nested `"params"` JSON objects so stale nested `"visible"` values cannot survive an `AlterIndex`.
- **Deterministic legacy `LoadCollectionRequest.FieldIndexID` shim:** Proxy `fieldIndexIDByField` ([task.go](../../../internal/proxy/ddl/task.go)) skips `visible=false` indexes and deterministically picks the smallest `IndexID` per field (marked TODO for removal once multi-index `LoadConfig` replaces the single-value `FieldIndexID` field).

### 1.4 `DescribeIndex` Ordering and Field/JSON Filtering

- **Deterministic ordering:** DataCoord `Server.DescribeIndex` ([index_service.go](../../../internal/datacoord/index_service.go)) sorts returned `IndexInfos` by `(field_id, index_id)` ascending instead of returning Go map iteration order.
- **`field_name` filtering:** Proxy `DescribeIndexTask` ([task_index.go](../../../internal/proxy/ddl/task_index.go)) resolves `field_name` (including dynamic/JSON paths) via `resolveTargetField` and filters `IndexInfos` via `filterIndexInfosByField` (matching `field_id` and exact or descendant `json_path` prefix). When only `field_name` is specified and no index matches, it returns success with an empty list (preserving compatibility with `ListIndexes(WithFieldName(...))`); when an explicit `index_name` does not match, it returns `ErrIndexNotFound`. Dynamic field names are unescaped via `UnescapeJSONPointerToken`.
- **RESTful `DescribeCollection`:** `getCollectionDetails` in [handler_v1.go](../../../internal/distributed/proxy/httpserver/handler_v1.go) and [handler_v2.go](../../../internal/distributed/proxy/httpserver/handler_v2.go) no longer populates `DescribeIndexRequest.FieldName` with the first vector field's name, because `DescribeIndex` now honors `field_name` and doing so would hide scalar indexes.

### 1.5 Configuration, Version Gate, Snapshot Restore, and Replication (CDC)

- **Configuration** ([configs/milvus.yaml](../../../configs/milvus.yaml), [component_param.go](../../../pkg/util/paramtable/component_param.go)):
  - `dataCoord.index.multiScalarIndex.enable` (`MultiScalarIndexEnable`, default `"auto"`): backed by `VersionGateSwitcher` (`GateVersion: "3.1.0"`, `SwitchDelay: 1m`). When `GetAsBool()` is `false` (either explicitly `"false"` or `"auto"` before all online components reach `3.1.0` for 1 minute), `checkMultiScalarIndex()` rejects creating a second scalar index on the same target with `ErrParameterInvalid` (`creating multiple indexes on same field is not supported`).
  - `dataCoord.index.multiScalarIndex.maxNumPerField` (`MultiScalarIndexMaxNumPerField`, default `10`): formatter enforces positive integers and falls back to `10` on invalid or non-positive values.
- **Snapshot restore:** Both `RestoreIndexes` ([manager.go](../../../internal/datacoord/snapshot/manager.go)) and `broadcastRestoreCollection` ([restore_collection.go](../../../internal/datacoord/snapshot/restore_collection.go)) run `ValidateRestoredIndexes` ([meta.go](../../../internal/datacoord/index/meta.go)) before broadcasting DDL, enforcing unique index names, single vector index, `MultiScalarIndexMaxNumPerField`, duplicate scalar build-key detection, and `checkMultiScalarIndex()`. Each restored index model is built and validated through `prepareRestoredIndex` (`ValidateIndexParams`, `CheckOrdinaryArraySortIndex`, `CheckJSONPathIndexVersion`, `CheckFMIndexEngineVersion`).
- **CDC / Replication:** For ordinary index DDL (`CreateIndex`, `AlterIndex`, `DropIndex`), all creation policy, parameter, and version-gate checks execute on the primary before WAL broadcast, and secondary clusters apply the replicated WAL messages directly without re-running local creation gates while building physical index artifacts locally. Snapshot restore (`RestoreSnapshot`) runs the same validation checks before local WAL broadcast, but is marked `WithUnreplicable()` and takes effect on the local cluster only.

---

## 2. Load Path & Segment Lifecycle

### 2.1 Load Configuration, Visibility Filtering, and Hot-Reload Refresh

- **`LoadConfigStore` visibility filtering** ([load_info_store.go](../../../internal/views/coord/loadmgr/load_info_store.go), [load_config.go](../../../internal/views/coord/loadmgr/load_config.go)):
  - `LoadConfigStore.normalize` collects all `visible=true` index IDs for each required field from `IndexMeta` (sorted and deduplicated), excluding `visible=false` indexes from both `RequiredFields[].IndexIds` and `LoadFields[].IndexIds`.
  - `visible=false` governs QueryView load visibility only: DataCoord build and compaction readiness ([segment_readiness.go](../../../internal/datacoord/meta/segment_readiness.go), [filter.go](../../../internal/datacoord/index/filter.go)) continue to treat hidden indexes like ordinary indexes so hidden indexes stay built and ready before being toggled visible.
- **Hot-reload refresh on `AlterIndex` and DataCoord loaded-collection guard:**
  - `Callbacks.alterIndexV2AckCallback` ([alter_index.go](../../../internal/datacoord/ddl/alter_index.go)) invokes `qvresource.PublishIndexes(ctx, result.Message.Header().GetCollectionId())` after updating `IndexMeta`, matching `CreateIndex` and `DropIndex` so toggling `visible` automatically refreshes active collection load configs and QueryViews without a subsequent `LoadCollection` / `LoadPartitions` call (and remains a no-op when the collection is not loaded). See also [collection_load_info.md](qviews/collection_load_info.md).
  - DataCoord `Server.AlterIndex` ([index_service.go](../../../internal/datacoord/index_service.go)) checks `isCollectionLoaded` whenever `!indexparams.OnlyHotReloadableIndexParams(req.GetParams(), req.GetDeleteKeys())`, rejecting non-hot-reloadable mutations on loaded collections under the broadcast lock while permitting `visible` toggles. `isCollectionLoaded` also fixes non-OK `ShowLoadCollections` status handling so `ErrCollectionNotLoaded` maps to `(false, nil)` and genuine coordinator errors propagate.
- **Deterministic legacy load config headers & autoscale precheck:**
  - `prepareAutoLoadRequest` ([collection_readiness.go](../../../internal/querycoordv2/collection_readiness.go)) skips `visible=false` indexes and deterministically picks the smallest visible `IndexID` per field.
  - `job.GenerateLoadFields` and zero-copy `job.EqualAlterLoadConfigHeaders` ([load_config.go](../../../internal/querycoordv2/job/load_config.go), [ddl_callbacks_alter_load_info_load_collection.go](../../../internal/querycoordv2/ddl_callbacks_alter_load_info_load_collection.go)) compare `RequiredFields` and `LoadFields` by sorted `FieldId` sets while ignoring the legacy single-value `LoadFieldConfig.IndexId`, preventing spurious WAL re-broadcasts when `LoadConfigStore` resolves authoritative `IndexIds` from `IndexMeta`.
  - `requiredLoadResourceByRG` ([autoscale_precheck.go](../../../internal/querycoordv2/autoscale_precheck.go)) filters expected segment indexes via `filterVisibleIndexesForSchema` (by schema fields and `common.IsIndexVisible`) and current segment indexes via `filterIndexesByFieldConfigs` (against `GetConfig.RequiredFields`) so autoscale resource deltas reflect visible and newly added scalar indexes accurately.
- **QueryNode segment metrics:** `SegmentResourceManager.SegmentMetrics` ([segment_resource_metrics.go](../../../internal/querynodev2/qnview/segment_resource_metrics.go)) deduplicates `IndexedFields` by `(IndexFieldID, IndexID, BuildID)` so multiple loaded scalar indexes on the same field report separate metric entries.

### 2.2 Raw-Column Skipping Policy (Go & C++ Alignment)

To avoid ambiguous raw-data ownership across sibling scalar indexes, Go resource estimation and C++ segment loading enforce the same **single-index raw-data rule**:

- A field skips loading its raw column only when **all** of the following hold:
  1. The field is **not** the primary key (PK columns stay resident for deletes and PK lookups).
  2. The field carries **exactly one** index with artifacts (`fieldIndexCount == 1`), and that index is resident (not a lazy scalar index slot) and provides raw data (`CanUseIndexRawDataForField` / `estimate.HasRawData`).
  3. `preferFieldDataWhenIndexHasRawData` is `false`.
  4. On StorageV3 (`manifest_path != ""` or `StorageV3`), only vector fields skip raw columns; scalar columns remain resident. (Sparse vector fields with `BM25` metric still skip raw data in resource estimation.)
- Fields with **two or more** indexes always keep/load their raw column. For legacy StorageV1 segments (being deprecated in `3.1`, with compaction automatically converting segments to StorageV3), shrinking from `>= 2` indexes back to `1` keeps the existing binlog rather than adding V1-only drop/re-download churn.
- **Implementation alignment:**
  - Go/CGO resource estimation: `EstimateLoadIndexResourceFromLoadInfo` ([load_index_c.cpp](../../../internal/core/src/segcore/load_index_c.cpp)) clears `request.has_raw_data` for cold lazy scalar slots (`CanLazyCreateSealedIndexSlot`), and `EstimateSegmentFinalResource` / `EstimateSegmentLoadingResource` ([segment.go](../../../internal/util/segcore/loadresource/segment.go)) share `countFieldIndexesWithArtifacts` and `canSkipRawColumn`, skipping a binlog entry only when every child field is in `skipRawFields`.
  - C++ reopen diff: `SegmentLoadInfo::BuildCache` ([SegmentLoadInfo.cpp](../../../internal/core/src/segcore/SegmentLoadInfo.cpp)) inserts a field into `field_index_has_raw_data_` only when `total_indexes == 1 && resident_raw_data_indexes == 1` (excluding PK and lazy scalar slots).
  - C++ runtime state: `IndexRegistration::has_raw_data` records per-index raw-data capability for loaded eager scalar indexes directly inside `IndexInventory`, and `NormalizePublishedState` ([ChunkedSegmentSealedImpl.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp)) unidirectionally derives field-level `index_has_raw_data` (`true` for a single eager raw-capable scalar index, `false` once a field holds two or more scalar indexes).

### 2.3 Segcore Multi-Index Container, `(field, indexID)` Reopen Diff, and Drop Lifecycle

- **`(field_id, index_id)`-keyed loading and sorted `INT64` PK cold slot** ([ChunkedSegmentSealedImpl.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp), [SealedIndexLoader.cpp](../../../internal/core/src/segcore/indexing/SealedIndexLoader.cpp)):
  - `LoadScalarIndex` keys every persisted scalar index by `IndexKey{field_id, IndexIdentity::PreBuiltIndex(index_id)}`, removes the legacy single-index `AssertInfo(!has_index)` and PK-sorted skip branch (so `VARCHAR` primary keys can load `NGRAM`/`FMINDEX`/`BITMAP` for `LIKE`), treats duplicate non-replace loads of the same `IndexKey` as idempotent no-ops, and on `is_replace=true` replaces only that `IndexKey` while preserving sibling indexes on the same field.
  - Because ordinary queries on a sorted `INT64` primary key always use the built-in `PkIndex`, `LoadBatchIndexes` forces user scalar indexes on a sorted `INT64` PK through `PrepareLazySealedIndexSlot` so they consume zero resident memory and zero remote I/O until explicitly opened.
  - `SealedIndexLoader` includes `index_id` in its in-memory `index_key_` (`seg_{segment_id}_si_{field_id}_{index_id}`) so sibling scalar indexes on the same field get distinct cache slot keys.
- **Unified `(field_id, index_id)` reopen diff** ([SegmentLoadInfo.h](../../../internal/core/src/segcore/SegmentLoadInfo.h), [SegmentLoadInfo.cpp](../../../internal/core/src/segcore/SegmentLoadInfo.cpp)):
  - `LoadDiff::indexes_to_drop` is unified to `unordered_map<FieldId, unordered_set<int64_t>>` for both scalar and vector index drops, removing the JSON-only `json_indexes_to_drop`, `json_index_path_cache_`, and `EraseJsonIndexesAtPath` special cases.
  - `ComputeDiffIndexes` reserves `indexes_to_replace` strictly for vector index replacement (where `LoadVecIndex` retires the prior vector index); all scalar additions and removals flow through `indexes_to_load` and `indexes_to_drop`.
  - `ComputeDiffReloadFields` and dead `LoadDiff::fields_to_reload` / `ChunkedSegmentSealedImpl::ReloadColumns` are removed: `raw_data_lost` (field transitions from `in field_index_has_raw_data_` to not in it) is folded directly into `ComputeDiffBinlogs`, `ComputeDiffColumnGroups` (preserving eager/lazy load scope and avoiding duplicate replace entries), and the external-manifest reload check in `ComputeDiff`.
- **Unified `DropIndex` and reopen ordering** ([ChunkedSegmentSealedImpl.h](../../../internal/core/src/segcore/ChunkedSegmentSealedImpl.h), [ChunkedSegmentSealedImpl.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp)):
  - `ChunkedSegmentSealedImpl::DropIndex(const IndexKey&, ...)` drops a single index entry from `runtime.indexes`. For vector fields it clears `vec_binlog_config` and field index state; for JSON fields it updates `SyncJsonIndexState`; for non-JSON scalar fields it clears field-level index ready/raw-data state only when no sibling scalar index remains (or the field was dropped from schema).
  - `PrepareLoadDiffForReopen` applies `indexes_to_drop` on the staged state **before** reloading field data so raw-column reload decisions observe the post-drop index coverage.

### 2.4 Cold-Slot-Friendly Static Capability Resolution

- **Private entry static capability** ([FieldIndexCapability.h](../../../internal/core/src/segcore/indexing/FieldIndexCapability.h), [IndexInventory.h](../../../internal/core/src/segcore/indexing/IndexInventory.h), [IndexInventory.cpp](../../../internal/core/src/segcore/indexing/IndexInventory.cpp), [Utils.h](../../../internal/core/src/segcore/Utils.h), [Utils.cpp](../../../internal/core/src/segcore/Utils.cpp), [TextMatchIndexLoader.h](../../../internal/core/src/segcore/indexing/TextMatchIndexLoader.h), [TextMatchIndexLoader.cpp](../../../internal/core/src/segcore/indexing/TextMatchIndexLoader.cpp)):
  - `MakeSealedIndexRegistration` returns `SealedIndexRegistration{IndexRegistration, std::optional<StaticIndexCapability>}` and stores `StaticIndexCapability` privately on lazy `IndexInventory::Entry` instances (excluding `HYBRID`, typed JSON projections whose `caps.json_paths` depend on persisted artifact completeness metadata, and nested StructArray scalar indexes that may be skipped on incompatible legacy metadata). `TextMatchIndexLoader::DeriveStaticCapability` derives static capability for lazy text indexes without duplicating capability config.
- **Zero-I/O resolution and JSON path filtering** ([SegmentInterface.h](../../../internal/core/src/segcore/SegmentInterface.h), [SegmentGrowingImpl.h](../../../internal/core/src/segcore/SegmentGrowingImpl.h), [Expr.h](../../../internal/core/src/exec/expression/Expr.h), [SearchGroupByOperator.h](../../../internal/core/src/exec/operator/search-groupby/SearchGroupByOperator.h)):
  - `ResolveIndexCapability(op_ctx, field_id, CapabilityResolveOption option = {})` reads `entry->static_capability()` directly without resolving lazy `CacheSlot` entries.
  - Both `SegmentExpr::SelectAndCreateIndexReader` ([Expr.h](../../../internal/core/src/exec/expression/Expr.h)) and `SealedDataGetter` ([SearchGroupByOperator.h](../../../internal/core/src/exec/operator/search-groupby/SearchGroupByOperator.h)) pass `CapabilityResolveOption{json_path}`, keeping unrelated lazy typed JSON path slots cold.

### 2.5 CDC / Replication and Known Follow-ups (Stage 2)

- **CDC / Replication:** `AlterIndex` (including `visible` toggles) replicates through the existing `AlterIndex` WAL message. Each cluster's `alterIndexV2AckCallback` executes `qvresource.PublishIndexes` locally to refresh its own `LoadConfigStore` and QueryViews, deriving physical segment and index load states independently on primary and secondary clusters.
- **Known QueryView framework follow-ups (pre-existing, out of scope for Stage 2):**
  - QueryNode `SegmentResourceManager` reserves full-segment resources before matching reusable `r.bases`; switching to incremental reservation relative to the reused read state is tracked as a follow-up so hiding/dropping indexes on high-utilization nodes never blocks on full-segment reservation.
  - QueryNode `SegmentMetrics` currently reads initial `LocalSegment.Indexes()` rather than updating Go-side index metadata on hot `PrepareReadState` / `AdoptReadState` transitions; refreshing live metrics and per-index load status reporting are tracked in follow-up work.

---

## 3. Index Selection & Conjunction Reordering

### 3.1 Metadata-Only Eligibility Gates (`DetermineExecPath`)

`DetermineExecPath(req, capabilities)` ([IndexPathSelection.h](../../../internal/core/src/exec/expression/IndexPathSelection.h)) is a pure function of `ExprIndexRequirement` and `FieldIndexCapability` — it never pins index payloads, casts reader objects, or probes support by exception. It returns `ExecPathDecision{path, candidates}` where `candidates` holds all eligible `IndexKey` entries ordered best-first (replacing the earlier single-key `std::optional<IndexKey>` result). `RequiredReader::Ngram` is folded into `RequiredReader::PatternMatch` so `NGRAM`, `FMINDEX`, `TRIE`/`MARISA`, `STL_SORT`, `INVERTED`, and `BITMAP` compete in a single unified ranking pass.

Every entry in `FieldIndexCapability` for `req.field_id` passes through the following metadata-only gates before ranking:

- **Path matching (`PathMatchScore`):** Non-JSON fields require an empty `entry.json_path` (score `1`); JSON fields require an exact `entry.json_path == req.json_path` match (score `2`).
- **Nested domain (`require_nested` & `Null`):** Element-level predicates on StructArray sub-fields require `caps.nested == true`. Conversely, `RequiredReader::Null` rejects nested indexes (`!caps.nested`) pre-pin rather than falling back after pinning.
- **Reader & operator capability (`ReaderMatches`):**
  - **Whole-array equality (`req.is_whole_array`):** `SupportsWholeArrayPredicate` requires `caps.predicate` and excludes `bitmap` pre-pin (removing the legacy post-pin `CanUseIndexForArray` filter). `ExecArrayEqualForIndex` evaluates the full segment without `bitmap_input` and verifies candidates via random `Take`, which underperforms masked sequential scans on low-cardinality bitmap columns; excluding `bitmap` before pinning also lets a sibling `INVERTED` index win instead of failing back to `RawData`. Floating-point arrays, native list arrays, empty array literals, and segments without raw data rows are rejected up front in `PhyUnaryRangeFilterExpr::GetIndexRequirement()`.
  - **`PatternMatch` (`SupportsPatternOp`):** Accepts `caps.ngram_candidates` or `caps.pattern_match`, restricting `inverted` to `Match` and `PrefixMatch`.
  - **`Null`:** Accepts any non-nested index exposing `predicate`, `pattern_match`, `ngram_candidates` (`NGRAM`), `spatial`, or `json_paths`.
  - **`ValueLookup`:** Uniformly requires `caps.value_lookup && caps.cheap_value_lookup` so `BITMAP` without an offset cache (whose per-row reverse lookup scans all bitmaps in `O(cardinality)`) is excluded pre-pin without per-caller boolean flags.
- **Candidate refinement & offset input:** `NeedsCandidateRefine` marks `!caps.exact` entries (on `Predicate`, `PatternMatch`, `Spatial`) and `FMINDEX` on `Match`/`RegexMatch` as candidate-producing; entries requiring refinement are filtered out when `req.accepts_candidates == false` (for example, `PatternMatch` on growing segments, under `has_offset_input`, or without raw data rows). When `req.has_offset_input` is set, `NGRAM` is rejected for `PatternMatch` while remaining eligible for `Null`.
- **Value type & JSON cast shape (`ValueTypeMatches`):** Non-JSON comparisons normalize `TIMESTAMPTZ` to `INT64` storage type (`ScalarIndexStorageType`). JSON comparisons normalize numeric types to `DOUBLE` and `STRING`/`TEXT` to `VARCHAR`, and match `entry.json_cast_type` scalar vs. `ARRAY` shape against `req.json_array_cast` (legacy `UNKNOWN` cast shape allows scalar predicates only).
- **Pre-pin `NGRAM` literal gate (`LiteralSupported`):** `MakeSealedIndexRegistration` populates `IndexRegistration::params` via `ParseScalarIndexRuntimeParams` ([FieldIndexCapability.h](../../../internal/core/src/segcore/indexing/FieldIndexCapability.h), [Utils.cpp](../../../internal/core/src/segcore/Utils.cpp), parsing and validating `min_gram >= 0` with `TryParseInt64Value`), which flows into `IndexCapabilityEntry::params`. When `entry.params.ngram.min_gram > 0`, `LiteralSupported` evaluates the shared `index::AcceptsNgramLiteral(pattern, pattern_op, min_gram)` ([INgramReader.h](../../../internal/core/src/index/contracts/query/INgramReader.h), [NgramIndexReader.cpp](../../../internal/core/src/index/scalar/ngram/NgramIndexReader.cpp)) before pinning, keeping ineligible cold lazy `NGRAM` slots unpinned and selecting cleanly among multiple `NGRAM` indexes with different `min_gram` bounds. When `min_gram == 0` (legacy metadata without `min_gram`), selection defers to post-pin `INgramReader::CanHandle`.

### 3.2 Deterministic Family Priority Ranking

Eligible candidates are ranked lexicographically by `CandidateRank = (path_score, exact_rank, root_length, FamilyPriority)` using `std::stable_sort` descending, preserving the ascending `IndexIdentity` tie-break established by `FieldIndexCapability`:

- `exact_rank` is `1` when `req.reader != RequiredReader::PatternMatch && entry.caps.exact && !needs_refine`, and `0` otherwise. For `PatternMatch`, exactness vs. two-phase preference is operator-dependent and captured directly by `FamilyPriority`:

| `RequiredReader` | Operator / Condition | `FamilyPriority` Order (Highest to Lowest) |
| --- | --- | --- |
| `Predicate` | Equality / `IN` / `NotIn` (`is_range == false`) | `BITMAP (3) > INVERTED (2) > STL_SORT / MARISA / others (0)` |
| `Predicate` | Ordered range `>` / `>=` / `<` / `<=` (`is_range == true`) | `STL_SORT (3) > INVERTED (1) > BITMAP / others (0)` |
| `PatternMatch` | `PrefixMatch` | `STL_SORT / MARISA (5) > INVERTED (4) > FMINDEX (3) > BITMAP (2) > NGRAM (1)` |
| `PatternMatch` | `InnerMatch` / `PostfixMatch` | `FMINDEX (4) > NGRAM (3) > BITMAP / MARISA (2) > STL_SORT / INVERTED (1)` |
| `PatternMatch` | `Match` / `RegexMatch` (two-phase) | `NGRAM (4) > FMINDEX (3) > BITMAP / MARISA (2) > STL_SORT / INVERTED (1)` |
| `ValueLookup` | Cheap reverse lookup (`cheap_value_lookup == true`) | `STL_SORT (3) > others (0)` |
| `TextMatch` | Text match | `TEXT (3)` |
| `Spatial` | Spatial predicate | `RTREE (3)` |

### 3.3 Ordered Post-Pin Candidate Walk and Execution Consumers

Callers with post-pin runtime checks walk `decision.candidates` once without re-running metadata selection:

- **`SegmentExpr::SelectAndCreateIndexReader`** ([Expr.h](../../../internal/core/src/exec/expression/Expr.h)): Resolves capabilities once with `CapabilityResolveOption{json_path}`, calls `DetermineExecPath`, and iterates `decision.candidates` through `TryOpenSelectedIndexReader(...) && post_pin_validator()`. `TryOpenSelectedIndexReader` opens the reader, verifies `SameCaps`, resolves `IJsonIndexReader::Resolve` for JSON path predicates, and validates `NeedsCandidateRefine(req, entry->family, reader_caps)` and required reader interfaces; only after `post_pin_validator()` succeeds does `SelectAndCreateIndexReader` emit one `LOG_DEBUG` line (`fieldID`, `indexID` via `IndexIdentity::ToString()` in [FieldIndexCapability.cpp](../../../internal/core/src/segcore/indexing/FieldIndexCapability.cpp), `family`, `reader`). If every candidate fails, `exec_path_` falls back to `RawData` (which `EnsureExecPathDetermined()` may upgrade to `JsonStats` when eligible).
- **Pattern & JSON post-pin validators:**
  - `PhyUnaryRangeFilterExpr` ([UnaryExpr.cpp](../../../internal/core/src/exec/expression/UnaryExpr.cpp)) checks `ngram_reader_->CanHandle` when `min_gram == 0`, and `pattern_reader_->ShouldUseForOp(req->pattern_op, req->pattern)` for pattern readers. When `FMINDEX`'s count-first cost guard declines a degenerate high-hit substring/suffix literal, the candidate loop falls through immediately to a sibling `NGRAM` (or dictionary) index instead of dropping straight to `RawData`.
  - `PhyExistsFilterExpr` ([ExistsExpr.cpp](../../../internal/core/src/exec/expression/ExistsExpr.cpp)) verifies `!json_reader_->CastTypesOf(pointer).empty()` inside the candidate loop so an index without the target path yields to sibling candidates.
- **Value-lookup and GIS consumers:**
  - `PhyMembershipFilterExpr` ([MembershipFilterExpr.h](../../../internal/core/src/exec/expression/MembershipFilterExpr.h)) relies directly on pre-pin `RequiredReader::ValueLookup` (`caps.value_lookup && caps.cheap_value_lookup`), removing its redundant post-pin reverse-lookup guards.
  - `ValueLookupSource` ([ValueLookupSource.h](../../../internal/core/src/exec/expression/ValueLookupSource.h)) and `SealedDataGetter` ([SearchGroupByOperator.h](../../../internal/core/src/exec/operator/search-groupby/SearchGroupByOperator.h)) walk `decision.candidates` in ranked order (continuing to the next candidate if opening or JSON view resolution returns null).
  - `PhyGISCoarseConjunctExpr` ([GISConjunctExpr.h](../../../internal/core/src/exec/expression/GISConjunctExpr.h), [GISConjunctExpr.cpp](../../../internal/core/src/exec/expression/GISConjunctExpr.cpp)) selects its `Spatial` reader in `DetermineExecPath()` via `SelectAndCreateIndexReader` (instead of lazily inside `RunRTreeQuery`) and explicitly overrides `CanExecuteAllAtOnce()` to `false` so coarse+refine GIS conjunctions stay batched.
  - `SegmentExpr::ProcessIndexChunksForValid()` ([Expr.h](../../../internal/core/src/exec/expression/Expr.h)) removes its unused template parameter and `ArrayView` type dispatch because `INullReader` is type-erased.

### 3.4 Shared `GetIndexRequirement()` and Zero-I/O Conjunction Reordering

Previously, `ReorderConjunctExpr` ([Expr.cpp](../../../internal/core/src/exec/expression/Expr.cpp)) promoted any non-LIKE leaf on a field where `segment->HasIndex(field_id)` was true, which misclassified expressions when a field carried only an incompatible index (for example, `==` on an `NGRAM`-only column or `ARRAY` predicates that always scan raw data) and failed to promote single-phase exact `LIKE` lookups (`PrefixMatch` on `TRIE`/`STL_SORT`/`INVERTED`, or `InnerMatch`/`PostfixMatch` on `FMINDEX`). Stage 3 replaces that heuristic with a single shared contract:

- **Unified `SegmentExpr::GetIndexRequirement() const`** ([Expr.h](../../../internal/core/src/exec/expression/Expr.h)): Returns `std::optional<ExprIndexRequirement>` (`std::nullopt` when the expression must scan raw data) and is implemented by all 7 index-filtering expression subclasses — `PhyUnaryRangeFilterExpr` ([UnaryExpr.cpp](../../../internal/core/src/exec/expression/UnaryExpr.cpp)), `PhyBinaryRangeFilterExpr` ([BinaryRangeExpr.cpp](../../../internal/core/src/exec/expression/BinaryRangeExpr.cpp)), `PhyTermFilterExpr` ([TermExpr.cpp](../../../internal/core/src/exec/expression/TermExpr.cpp), returning `std::nullopt` on mixed-type JSON arrays without throwing at compile time so `DetermineExecPath()` still raises `DataTypeInvalid` during evaluation), `PhyJsonContainsFilterExpr` ([JsonContainsExpr.h](../../../internal/core/src/exec/expression/JsonContainsExpr.h)), `PhyExistsFilterExpr` ([ExistsExpr.cpp](../../../internal/core/src/exec/expression/ExistsExpr.cpp)), `PhyNullExpr` ([NullExpr.cpp](../../../internal/core/src/exec/expression/NullExpr.cpp)), and `PhyGISFunctionFilterExpr` ([GISFunctionFilterExpr.cpp](../../../internal/core/src/exec/expression/GISFunctionFilterExpr.cpp)). Both `DetermineExecPath()` and `CanPromoteToIndexedExpr` consume the exact same requirement.
- **Zero-I/O `PeekIndexCapabilities`:** `IndexInventory::PeekCapabilities(FieldId)` ([IndexInventory.h](../../../internal/core/src/segcore/indexing/IndexInventory.h), [IndexInventory.cpp](../../../internal/core/src/segcore/indexing/IndexInventory.cpp)) and `SegmentInterface::PeekIndexCapabilities(FieldId)` ([SegmentInterface.h](../../../internal/core/src/segcore/SegmentInterface.h), [ChunkedSegmentSealedImpl.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp), [SegmentGrowingImpl.h](../../../internal/core/src/segcore/SegmentGrowingImpl.h)) return `std::vector<std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>` without triggering lazy initialization. Already-resolved entries return their resolved capabilities (skipping entries whose resolved index is null), while cold lazy entries return their private `static_capability_` when available.
- **Promotion rule (`CanPromoteToIndexedExpr` in [Expr.cpp](../../../internal/core/src/exec/expression/Expr.cpp)):**
  - Builds a temporary `FieldIndexCapability` from `PeekIndexCapabilities`. For unresolved cold lazy entries lacking static capability (`HYBRID`, typed JSON projections, or nested StructArray scalar indexes), it synthesizes a zero-I/O placeholder from `IndexRegistration` (`kind`, `json_path`, `json_cast_type`, `params`) so first-query reordering matches warm state without remote I/O.
  - Runs `DetermineExecPath(*req, capabilities)`. Non-pattern leaves promote to `indexed_expr` whenever `decision.candidates` is non-empty (so `IS NULL` promotes on `NGRAM`-only fields while raw-only `ARRAY` predicates and `==` on `NGRAM`-only fields do not).
  - `PatternMatch` leaves promote to `indexed_expr` only when the top candidate satisfies `SupportsFastExactPatternLookup` (single-phase exact `PrefixMatch`, or `FMINDEX` on `InnerMatch`/`PostfixMatch`); promoted LIKE leaves inside `AND` conjunctions are still recorded in `like_indices` so that if runtime `FMINDEX` cost guards decline and fall back to `NGRAM`, `PhyConjunctFilterExpr` can still fuse them via `PhyLikeConjunctExpr`. Two-phase pattern predicates (`NGRAM`, or `Match`/`RegexMatch` on `FMINDEX`) stay in the LIKE tier directly.

### 3.5 CDC / Replication (Stage 3)

Stage 3 is pure read-path query planning and execution inside Segcore (`exec` and read-only `segcore` capability inspection). It introduces no DDL, WAL, or metadata changes and behaves identically on primary and secondary clusters.

---

## Compatibility, Upgrade, and Rollback

- **Rolling upgrade:** `dataCoord.index.multiScalarIndex.enable` defaults to `auto` (`3.1.0`, 1-minute delay), preventing a second scalar index on any field until all cluster nodes run `3.1.0+` (older QueryNodes assert on a second scalar index per field). Operators can explicitly set `false` to keep multi-scalar creation disabled.
- **Error messages and idempotency:**
  - `PlanCreateIndex` returns specific, prefix-free `ErrParameterInvalid` messages distinguishing vector single-index violations, duplicate scalar build definitions, per-field limits, and collection-wide name collisions; existing Python and Go E2E assertions are updated accordingly.
  - Because `checkParams` now symmetrically excludes `IsConfigableIndexParam` on both stored and incoming `UserIndexParams`, retrying `CreateIndex` with identical configurable properties (such as `warmup`) is now idempotent rather than failing.
  - On `BOOL` / `ARRAY_BOOL` fields where `AUTOINDEX` resolves to `BITMAP` (which does not use `bitmap_cardinality_limit`), retrying with a different `bitmap_cardinality_limit` resolves to the same normalized build key and is idempotent.
- **Load config and segment compatibility:**
  - Legacy `LoadFieldConfig.index_id` continues to be populated deterministically with the smallest visible `IndexID` for older message readers, while `LoadConfigStore` resolves authoritative multi-index `IndexIds` from `IndexMeta` and `EqualAlterLoadConfigHeaders` ignores `LoadFieldConfig.IndexId` during header equality checks.
  - Single-index fields retain existing raw-column skipping behavior (`!isPrimaryKey && indexCount == 1 && (!isStorageV3 || isVector)`).
- **Existing callers:** Single-index workflows omitting `index_name` continue to work unchanged. Callers passing `field_name` to `DescribeIndex` now receive only that field's indexes.
- **Query-time index selection (Stage 3):** Single-index fields retain existing operator eligibility and `RawData`/`JsonStats` fallback behavior; fields with multiple scalar indexes automatically select the highest-priority compatible index per operator and fall through ranked candidates on post-pin declines without requiring query hints.
- **Retired legacy scalar aliases:** `"Asceneding"` and `"marisa-trie"` are rejected across index creation and snapshot restore paths (`"Trie"` remains supported); existing persisted definitions can still be described, altered, and dropped, and the C++ `kSort` fallback remains in place until a follow-up migration cleans up any legacy metadata.

## Verification Coverage

### Stage 1 (Creation Policy & DDL Surface)

- **DataCoord & Snapshot:** [meta_test.go](../../../internal/datacoord/index/meta_test.go), [index_service_test.go](../../../internal/datacoord/index_service_test.go), [json_array_index_version_test.go](../../../internal/datacoord/json_array_index_version_test.go), [manager_test.go](../../../internal/datacoord/snapshot/manager_test.go), [restore_collection_test.go](../../../internal/datacoord/snapshot/restore_collection_test.go)
- **Proxy & HTTP:** [task_test.go](../../../internal/proxy/ddl/task_test.go), [handler_v2_test.go](../../../internal/distributed/proxy/httpserver/handler_v2_test.go)
- **Param validation & common utilities:** [fm_index_checker_test.go](../../../internal/util/indexparamcheck/fm_index_checker_test.go), [ngram_index_checker_test.go](../../../internal/util/indexparamcheck/ngram_index_checker_test.go), [index_params_validation_test.go](../../../internal/util/indexparamcheck/index_params_validation_test.go), [json_util_test.go](../../../internal/util/typeutil/json_util_test.go), [common_test.go](../../../pkg/common/common_test.go), [param_item_version_gate_test.go](../../../pkg/util/paramtable/param_item_version_gate_test.go)
- **E2E tests:** [test_index.py](../../../tests/python_client/testcases/test_index.py), [test_milvus_client_index.py](../../../tests/python_client/milvus_client/test_milvus_client_index.py), [test_milvus_client_alter_warmup.py](../../../tests/python_client/milvus_client/test_milvus_client_alter_warmup.py), [index_test.go](../../../tests/go_client/testcases/index_test.go)

### Stage 2 (Load Path & Segment Lifecycle)

- **Go LoadConfig, QueryCoord, DataCoord, QueryNode, and loadresource:** [collection_load_info_versions_test.go](../../../internal/views/coord/loadmgr/collection_load_info_versions_test.go), [queryview_auto_load_config_test.go](../../../internal/querycoordv2/queryview_auto_load_config_test.go), [index_service_test.go](../../../internal/datacoord/index_service_test.go), [segment_resource_metrics_test.go](../../../internal/querynodev2/qnview/segment_resource_metrics_test.go), [segment_test.go](../../../internal/util/segcore/loadresource/segment_test.go)
- **C++ Segcore loading, reopen diff, and capability resolution:** [ChunkedSegmentSealedTest.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedTest.cpp), [SegmentLoadInfoTest.cpp](../../../internal/core/src/segcore/SegmentLoadInfoTest.cpp), [FieldIndexCapabilityTest.cpp](../../../internal/core/src/segcore/indexing/FieldIndexCapabilityTest.cpp), [test_sealed.cpp](../../../internal/core/unittest/test_sealed.cpp)

### Stage 3 (Index Selection & Conjunction Reordering)

- **Multi-index selection matrix, post-pin candidate walk, E2E family priority, and conjunction reordering:** [ExprMultiScalarIndexTest.cpp](../../../internal/core/src/exec/expression/ExprMultiScalarIndexTest.cpp)
- **Unit & sealed-segment selection regressions:** [test_determine_use_index.cpp](../../../internal/core/unittest/test_determine_use_index.cpp), [ChunkedSegmentSealedTest.cpp](../../../internal/core/src/segcore/ChunkedSegmentSealedTest.cpp)
