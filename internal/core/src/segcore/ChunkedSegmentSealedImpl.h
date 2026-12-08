// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <folly/ExceptionWrapper.h>
#include <stdint.h>
#include <algorithm>
#include <any>
#include <atomic>
#include <cstddef>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ConcurrentVector.h"
#include "DeletedRecord.h"
#include "NamedType/underlying_functionalities.hpp"
#include "SegmentSealed.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Utils.h"
#include "common/Array.h"
#include "common/StructElementOffsets.h"
#include "common/BitsetView.h"
#include "common/Chunk.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/GeometryCache.h"
#include "common/IndexMeta.h"
#include "common/Json.h"
#include "common/LoadInfo.h"
#include "common/OpContext.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/SystemProperty.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "common/protobuf_utils.h"
#include "fmt/core.h"
#include "folly/FBVector.h"
#include "google/protobuf/message.h"
#include "index/Families.h"
#include "index/contracts/query/IPkLookupReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IVectorReader.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/indexing/IndexInventory.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "mmap/ChunkStorage.h"
#include "mmap/Types.h"
#include "pb/common.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/plan.pb.h"
#include "pb/segcore.pb.h"
#include "query/PlanImpl.h"
#include "segcore/IndexConfigGenerator.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentReadLease.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/Types.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/MmapChunkManager.h"
#ifdef MILVUS_UNIT_TEST
#include "storage/MmapManager.h"
#endif
#include "segcore/TextColumnCache.h"

namespace milvus::storage {
struct MmapConfig;
}

namespace milvus {
class ChunkedColumnGroup;
}

namespace milvus::monitor {
class SegmentLoadTiming;
}

namespace milvus::segcore {

namespace storagev2translator {
class TimestampIndexCell;
class PkIndexCell;
}  // namespace storagev2translator

class TimestampData;
class TimestampIndex;
struct ManifestLoadTask;

using namespace milvus::cachinglayer;

// Test-only accessor that simulates v2/v3 segment state (raw timestamp column
// published in runtime alongside an overwritten timestamp index). Defined in
// internal/core/unittest/test_commit_timestamp.cpp.
class CommitTimestampV2TestAccess;

std::vector<VortexColumnGroupLocalFormat>
ResolveVortexColumnGroupLocalFormats(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const SealedFieldLayoutPtr& schema_snapshot);

// Rejects building struct offsets for a segment that stores none of the
// struct's current sub-fields but does store fields written after the struct
// was created; see the definition for the rule.
void
CheckStructProviderNotDropped(const SealedFieldLayout& schema,
                              const SegmentLoadInfo& load_info,
                              const std::string& struct_name,
                              int64_t segment_id);

class SourceLocationMap;

// Per-generation runtime state. All sealed index families share one
// inventory; its slots and metadata are copied and published together.
//
// Array offsets remain column-derived runtime state: column load builds them,
// struct fields share them, and column release/reopen replaces them. Do not
// capture them in an index reader; a surviving reader could otherwise use a
// stale mapping after column replacement.
struct RuntimeResourceState {
    std::unordered_map<FieldId, std::shared_ptr<ColumnInterface>> fields;

    // Only physical readers require chunks. A missing field is distinct from
    // a bound column that cannot serve a physical read.
    std::shared_ptr<ChunkStorage>
    GetChunkColumn(FieldId field_id) const;

    struct MemoryCharge {
        size_t fields{0};
        size_t bytes{0};
    };
    // Field bindings keep the charged backing alive until the last release.
    std::unordered_map<const void*, MemoryCharge> memory_charges;
    size_t memory_size{0};
    void
    ChargeColumnMemory(const ColumnInterface& column);
    void
    ReleaseColumnMemory(FieldId id);

    std::unordered_map<std::string, std::shared_ptr<StructElementOffsetsSealed>>
        struct_to_element_offsets;
    std::unordered_map<FieldId, std::shared_ptr<StructElementOffsetsSealed>>
        struct_element_offsets_map;
    IndexInventory indexes;
    uint64_t next_local_index_registration_id{0};
    std::unordered_map<FieldId, std::shared_ptr<const VecIndexConfig>>
        vec_binlog_config;
    std::unordered_map<FieldId, std::string> text_lob_paths;
    std::unordered_map<
        FieldId,
        std::shared_ptr<milvus::cachinglayer::CacheSlot<index::JsonKeyStats>>>
        json_stats;
    std::shared_ptr<milvus_storage::api::Reader> reader;
    std::shared_ptr<const SourceLocationMap> source_location_map;
    std::shared_ptr<TimestampData> timestamps;
    std::shared_ptr<const TimestampIndex> timestamp_index;
    std::shared_ptr<CacheSlot<storagev2translator::TimestampIndexCell>>
        timestamp_index_slot;
    std::shared_ptr<CacheSlot<storagev2translator::PkIndexCell>> pk_index_slot;
    std::shared_ptr<const OffsetMap> virtual_pk2offset;
    std::unordered_set<FieldId> mmap_field_ids;
    struct VariableFieldSize {
        int64_t rows = 0;
        int64_t avg_bytes = 0;
        // Compressed bytes or a same-source alias: verify decoded size as well.
        bool indirect = false;
        // Raw group bytes are divided equally, regardless of field widths.
        bool group_share = false;

        bool
        operator==(const VariableFieldSize&) const = default;
    };
    std::unordered_map<FieldId, VariableFieldSize> variable_fields_avg_size;
    // Sealed geometry caches are part of the immutable runtime snapshot.
    // A replace/reopen stages the new column and cache in the same clone,
    // then publishes both with one atomic PublishedSegmentState swap.
    std::unordered_map<FieldId,
                       std::shared_ptr<milvus::exec::SimpleGeometryCache>>
        geometry_caches;
    int64_t row_count{0};
};

struct PublishedSegmentState {
    exec::ExprCacheGenerationPtr expr_cache_generation =
        std::make_shared<exec::ExprCacheGeneration>();
    SealedFieldLayoutPtr fields;
    std::shared_ptr<const SegmentLoadInfo> load_info;
    std::shared_ptr<const RuntimeResourceState> runtime;
    Timestamp commit_ts{0};
    bool use_take_for_output{false};
    bool system_field_ready{false};
    BitsetType published_index_ready_bitset;
    BitsetType published_binlog_index_ready_bitset;
    std::unordered_map<FieldId, bool> published_index_has_raw_data;
    BitsetType field_data_ready_bitset;
    BitsetType index_ready_bitset;
    BitsetType binlog_index_bitset;
    std::unordered_map<FieldId, bool> index_has_raw_data;
};

class ChunkedSegmentSealedImpl : public SegmentSealed {
    friend class CommitTimestampV2TestAccess;

 public:
    explicit ChunkedSegmentSealedImpl(SealedFieldLayoutPtr schema,
                                      IndexMetaPtr index_meta,
                                      const SegcoreConfig& segcore_config,
                                      int64_t segment_id,
                                      bool is_sorted_by_pk = false);
    ChunkedSegmentSealedImpl(SchemaPtr schema,
                             IndexMetaPtr index_meta,
                             const SegcoreConfig& config,
                             int64_t segment_id,
                             bool sorted = false)
        : ChunkedSegmentSealedImpl(
              std::make_shared<const SealedFieldLayout>(
                  schema, LoadScope::FromLegacySchema(*schema)),
              index_meta,
              config,
              segment_id,
              sorted) {
    }

    ~ChunkedSegmentSealedImpl() override;

    // The new fork retains its own references to the current columns and indexes.
    // An intermediate fork may be released after this call. The original base
    // must outlive every fork because the shared delete record's PK lookup
    // callback captures the base.
    std::unique_ptr<ChunkedSegmentSealedImpl>
    PinReadState() const;

    // Retain the resources of a live fork instead of the original load scope.
    void
    AdoptReadState(const ChunkedSegmentSealedImpl& read);
    void
    LoadIndex(LoadIndexInfo& info) override;
    void
    LoadFieldData(const LoadFieldDataInfo& info,
                  milvus::OpContext* op_ctx = nullptr) override;
    void
    LoadDeletedRecord(const LoadDeletedRecordInfo& info) override;
    void
    LoadSegmentMeta(
        const milvus::proto::segcore::LoadSegmentMeta& segment_meta) override;
    void
    DropFieldData(const FieldId field_id) override;
    bool
    HasIndex(FieldId field_id) const override;
    bool
    HasJsonIndex(FieldId field_id) const override;
    bool
    HasFieldData(FieldId field_id) const override;
    bool
    is_sorted_by_pk() const override {
        return is_sorted_by_pk_;
    }
    // Checks the loaded external manifest for a storage column.
    bool
    HasColumnInLoadedManifest(const std::string& column_name) const override;

    bool
    HasFieldInLoadedManifest(FieldId field_id) const override;

    bool
    HasPkIndex() const override {
        return HasPkIndex(CaptureRuntimeResourceState());
    }

    FieldIndexCapability
    ResolveIndexCapability(milvus::OpContext* op_ctx,
                           FieldId field_id,
                           CapabilityResolveOption option = {}) const override;

    std::vector<IndexRegistration>
    IndexRegistrations(FieldId field_id) const override;

    std::vector<
        std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const override;

    index::IIndexReaderBasePtr
    CreateIndexReader(milvus::OpContext* op_ctx,
                      const IndexKey& key) const override;

    index::GrowingIndexSnapshotPin
    PinGrowingIndex(milvus::OpContext*, FieldId) const override {
        return {};
    }

    bool
    Contain(const PkType& pk,
            milvus::OpContext* op_ctx = nullptr) const override;

    void
    FillPrimaryKeys(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const override;

    void
    AddFieldDataInfoForSealed(
        const LoadFieldDataInfo& field_data_info) override;

    int64_t
    get_segment_id() const override {
        return id_;
    }

    std::shared_ptr<SegmentReadLease>
    AcquireReadLease(const folly::CancellationToken& cancel_token) const {
        return operation_gate_.AcquireRead(cancel_token, id_);
    }

    void
    ValidateSchemaCompatibility(const SchemaPtr& plan_schema) const;

    void
    ValidateLogicalFields(const std::vector<FieldId>& fields) const;

    bool
    HasRawData(int64_t field_id) const override;

    // Returns true only if the index itself contains raw data,
    // without considering whether field data is loaded.
    bool
    IndexHasRawData(FieldId field_id) const;

    bool
    CalcDistByIDs(FieldId field_id,
                  const knowhere::DataSetPtr& query_dataset,
                  const int64_t* seg_offsets,
                  size_t count,
                  bool is_cosine,
                  float* distances) const override {
        return CalcDistByIDs(nullptr,
                             field_id,
                             query_dataset,
                             seg_offsets,
                             count,
                             is_cosine,
                             distances);
    }

    bool
    CalcDistByIDs(milvus::OpContext* op_ctx,
                  FieldId field_id,
                  const knowhere::DataSetPtr& query_dataset,
                  const int64_t* seg_offsets,
                  size_t count,
                  bool is_cosine,
                  float* distances) const override;

    bool
    IsIndexRefineEnabled(FieldId field_id) const override {
        return IsIndexRefineEnabled(nullptr, field_id);
    }

    bool
    IsIndexRefineEnabled(milvus::OpContext* op_ctx,
                         FieldId field_id) const override;

    bool
    SupportsFilterStrategy(milvus::OpContext* op_ctx,
                           FieldId field_id,
                           knowhere::FilterStrategy strategy,
                           bool* out_is_disk_index = nullptr) const override;

    DataType
    GetFieldDataType(FieldId fieldId) const override;

    void
    RemoveFieldFile(const FieldId field_id) override;

    void
    CreateTextIndex(FieldId field_id,
                    milvus::OpContext* op_ctx = nullptr) override;

    std::shared_ptr<index::JsonKeyStats>
    GetJsonStats(milvus::OpContext* op_ctx, FieldId field_id) const override;

    bool
    HasJsonStats(FieldId field_id) const override;

    std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId field_id) const override;

    void
    BulkGetJsonData(milvus::OpContext* op_ctx,
                    FieldId field_id,
                    const std::function<void(milvus::Json, size_t, bool)>& fn,
                    const int64_t* offsets,
                    int64_t count) const override;

    void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& info,
           SchemaPtr schema,
           const LoadScope& scope) {
        Reopen(op_ctx,
               info,
               std::make_shared<const SealedFieldLayout>(schema, scope));
    }

    void
    Reopen(SchemaPtr sch) override;

    void
    Reopen(SealedFieldLayoutPtr sch);

    void
    Reopen(
        milvus::OpContext* op_ctx,
        const milvus::proto::segcore::SegmentLoadInfo& new_load_info) override;

    void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
           SchemaPtr new_schema) override;

    void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
           SealedFieldLayoutPtr fields);

    void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
           SealedFieldLayoutPtr fields,
           ManifestFieldMetadata metadata);

    void
    LazyCheckSchema(SchemaPtr sch, milvus::OpContext* op_ctx) override;

    void
    SetLoadInfo(milvus::proto::segcore::SegmentLoadInfo load_info) override;

    void
    SetLoadInfo(milvus::proto::segcore::SegmentLoadInfo load_info,
                ManifestFieldMetadata metadata);

    [[nodiscard]] ManifestFieldMetadata
    GetCachedMetadataForManifest(const std::string& manifest_path) const;

    void
    SetCommitTimestamp(uint64_t ts) override;

    uint64_t
    GetCommitTimestamp() const override;

    using RuntimeResourceState = milvus::segcore::RuntimeResourceState;
    using PublishedSegmentState = milvus::segcore::PublishedSegmentState;

    /**
     * @brief Single-use load plan owning metadata, never loaded resources.
     * The segment must outlive the plan and all executing native tasks.
     */
    struct PreparedLoadPlan {
        ChunkedSegmentSealedImpl* owner;
        std::weak_ptr<const PublishedSegmentState> base;
        SegmentLoadInfo load_info;
        SealedFieldLayoutPtr fields;
        LoadDiff diff;
        // Estimates borrow the actions until execution takes ownership.
        std::mutex action_mutex{};
        bool consumed{false};
    };

    /**
     * @brief Prepare metadata and the exact diff without loading payload.
     * @param target Null for initial Load; otherwise the Reopen target.
     * @return Plan with no update lock or runtime snapshot retained.
     */
    std::unique_ptr<PreparedLoadPlan>
    PrepareLoadPlan(milvus::OpContext* op_ctx,
                    const proto::segcore::SegmentLoadInfo* target = nullptr,
                    SealedFieldLayoutPtr fields = nullptr,
                    ManifestFieldMetadata metadata = {});

    /**
     * @brief Execute once under the segment update lock.
     * @return False if the plan became stale; no load is started in that case.
     */
    bool
    ExecuteLoadPlan(milvus::OpContext* op_ctx, PreparedLoadPlan& plan);

    struct StateDelta {
        std::optional<SealedFieldLayoutPtr> fields;
        std::optional<std::shared_ptr<const SegmentLoadInfo>> load_info;
        std::optional<std::shared_ptr<const RuntimeResourceState>> runtime;
        std::optional<Timestamp> commit_ts;
        std::optional<BitsetType> published_index_ready_bitset;
        std::optional<BitsetType> published_binlog_index_ready_bitset;
        std::optional<std::unordered_map<FieldId, bool>>
            published_index_has_raw_data;
    };

    // State-only read view over a captured immutable PublishedSegmentState.
    // Defined out-of-line in ChunkedSegmentSealedImpl.cpp; reads derive purely
    // from the state (no segment pointer). See CaptureReadSnapshot().
    class SealedReadSnapshot;

    static std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsetsFromState(const PublishedSegmentState& state,
                                     FieldId field_id);

    // Complete mappings while the new runtime is still private, after every
    // column in the load/reopen batch has been staged. Queries only read them.
    static void
    PrepareStructElementOffsets(const SealedFieldLayout& schema,
                                const SegmentLoadInfo& load_info,
                                RuntimeResourceState& runtime,
                                milvus::OpContext* op_ctx);

    static std::shared_ptr<const RuntimeResourceState>
    BuildRuntimeResourceState();

    static std::shared_ptr<RuntimeResourceState>
    CloneRuntimeResourceState(
        const std::shared_ptr<const RuntimeResourceState>& current);

    static std::shared_ptr<const RuntimeResourceState>
    FreezeRuntimeResourceState(const RuntimeResourceState& current);

    void
    Load(milvus::tracer::TraceContext& trace_ctx,
         milvus::OpContext* op_ctx) override;

 public:
    size_t
    GetMemoryUsageInBytes() const override;

    int64_t
    get_row_count() const override;

    int64_t
    get_field_avg_size(FieldId field_id) const override;

    struct FieldSizeEstimate {
        int64_t avg_bytes;
        bool requires_decoded_check;
    };

    static FieldSizeEstimate
    EstimateFieldSizeFromState(const PublishedSegmentState& state,
                               FieldId field_id);

    FieldSizeEstimate
    EstimateFieldSize(FieldId field_id) const;

    static int64_t
    GetFieldAvgSizeFromState(const PublishedSegmentState& state,
                             FieldId field_id) {
        return EstimateFieldSizeFromState(state, field_id).avg_bytes;
    }
    void
    set_field_avg_size(FieldId field_id,
                       int64_t num_rows,
                       int64_t field_size) override;

    FieldSkipMetricsView
    GetFieldSkipMetrics(FieldId field_id) const override;

    int64_t
    get_deleted_count() const override;

    int64_t
    get_real_count() const override;

    Timestamp
    get_max_timestamp() const override {
        auto runtime = CaptureRuntimeResourceState();
        return runtime != nullptr && runtime->timestamp_index != nullptr
                   ? runtime->timestamp_index->get_max_timestamp()
                   : 0;
    }

    bool
    RequiresExplicitReadSchema() const override {
        return read_state_fork_;
    }

    FieldMeta
    get_field_meta(FieldId id) const override {
        return CaptureFieldLayout()->operator[](id);
    }

    bool
    is_primary_field(FieldId id) const override {
        const auto primary = CaptureFieldLayout()->get_primary_field_id();
        return primary.has_value() && primary->get() == id.get();
    }

    SchemaPtr
    get_schema_snapshot() const override {
        return CaptureFieldLayout()->MakePhysicalSchema();
    }

    bool
    IsNoRawDataExternalField(FieldId field_id) const {
        const auto layout = CaptureFieldLayout();
        return layout != nullptr && layout->is_no_raw_data_mode() &&
               layout->logical_schema().IsExternalDataField(field_id);
    }

    void
    ThrowIfNoRawDataExternalField(FieldId field_id) const {
        const auto layout = CaptureFieldLayout();
        if (layout != nullptr && layout->is_no_raw_data_mode() &&
            layout->logical_schema().IsExternalDataField(field_id)) {
            milvus::ThrowNoRawDataUnsupported(
                layout->logical_schema()[field_id]);
        }
    }

    void
    pk_range(milvus::OpContext* op_ctx,
             proto::plan::OpType op,
             const PkType& pk,
             BitsetTypeView& bitset,
             const SegmentReadSnapshot* read_snapshot = nullptr) const override;

    void
    search_sorted_pk_range(
        milvus::OpContext* op_ctx,
        proto::plan::OpType op,
        const PkType& pk,
        BitsetTypeView& bitset,
        const std::shared_ptr<const PublishedSegmentState>& snapshot) const;

    void
    pk_binary_range(
        milvus::OpContext* op_ctx,
        const PkType& lower_pk,
        bool lower_inclusive,
        const PkType& upper_pk,
        bool upper_inclusive,
        BitsetTypeView& bitset,
        const SegmentReadSnapshot* read_snapshot = nullptr) const override;

    std::unique_ptr<DataArray>
    get_vector(milvus::OpContext* op_ctx,
               FieldId field_id,
               const int64_t* ids,
               int64_t count) const override;

    std::unique_ptr<DataArray>
    get_emb_list(milvus::OpContext* op_ctx,
                 FieldId field_id,
                 const FieldMeta& field_meta,
                 const int64_t* seg_offsets,
                 int64_t count) const;

    bool
    is_nullable(FieldId field_id) const override {
        auto schema_snapshot = CaptureFieldLayout();
        auto& field_meta = schema_snapshot->operator[](field_id);
        return field_meta.is_nullable();
    };

    bool
    is_chunked() const override {
        return true;
    }

    void
    search_pks(BitsetType& bitset,
               const std::vector<PkType>& pks,
               milvus::OpContext* op_ctx,
               const SegmentReadSnapshot* read_snapshot = nullptr) const;

    void
    search_batch_pks(
        const std::vector<PkType>& pks,
        const std::function<Timestamp(const size_t idx)>& get_timestamp,
        bool include_same_ts,
        const std::function<void(const SegOffset offset, const Timestamp ts)>&
            callback) const;

 public:
    // Non-virtual helper called via dynamic_cast from SegmentInterface.
    // Must be public for cross-class access.
    bool
    TryTakeForRetrieve(
        const query::RetrievePlan* plan,
        const std::unique_ptr<proto::segcore::RetrieveResults>& results,
        const int64_t* offsets,
        int64_t size,
        bool ignore_non_pk,
        bool fill_ids,
        std::shared_ptr<const PublishedSegmentState> snapshot = nullptr,
        milvus::OpContext* op_ctx = nullptr) const;

    // Result-fill reads through a request-pinned snapshot instead of
    // re-capturing the published state per field at this layer. The whole
    // per-field chain (index routing via HasFieldDataFromState /
    // IndexHasRawDataFromState / the runtime IndexInventory and column fill
    // via get_raw_data_from_state / get_vector_from_state /
    // get_emb_list_from_state) reads the same pinned snapshot end to end.
    // Public for cross-class access via dynamic_cast from SegmentInterface
    // (same pattern as TryTakeForRetrieve); the virtual bulk_subscript keeps
    // its frozen signature and delegates to these with a fresh capture.
    void
    bulk_subscript_from_state(
        const std::shared_ptr<const PublishedSegmentState>& snapshot,
        milvus::OpContext* op_ctx,
        FieldId field_id,
        DataType data_type,
        const int64_t* seg_offsets,
        int64_t count,
        void* data,
        TargetBitmap& valid_map,
        bool small_int_raw_type) const;

    // Reference gathering is synchronous; payload reads are deferred. The
    // returned future owns its output and no longer borrows op_ctx or offsets.
    // Optional for sealed TEXT GREP: synchronously reports the leading rows
    // accepted for one payload read; the next submission starts at rows_read.
    struct TextReadWindow {
        int64_t max_lob_rows;
        int64_t rows_read = 0;
        int64_t lob_rows_read = 0;

        int64_t
        NextReadSize(int64_t max_window_rows) const {
            // Without external reads a wider window only holds more inline
            // strings. Otherwise target one batch worth of LOB references at
            // the density observed in the prefix we actually consumed.
            if (lob_rows_read <= 0 || rows_read <= 0)
                return max_lob_rows;
            if (rows_read >= max_window_rows)
                return max_window_rows;
            if (max_lob_rows <= lob_rows_read)
                return std::min(max_window_rows, rows_read);
            if (rows_read >
                std::numeric_limits<int64_t>::max() / max_lob_rows) {
                const double scaled = static_cast<double>(rows_read) *
                                      (static_cast<double>(max_lob_rows) /
                                       static_cast<double>(lob_rows_read));
                return scaled >= static_cast<double>(max_window_rows)
                           ? max_window_rows
                           : static_cast<int64_t>(scaled);
            }
            return std::min(max_window_rows,
                            rows_read * max_lob_rows / lob_rows_read);
        }
    };

    folly::SemiFuture<TextReadBatch>
    bulk_subscript_text_views_async_from_state(
        const std::shared_ptr<const PublishedSegmentState>& snapshot,
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* seg_offsets,
        int64_t count,
        TextReadWindow* window = nullptr) const;

    std::unique_ptr<DataArray>
    bulk_subscript_from_state(
        const std::shared_ptr<const PublishedSegmentState>& snapshot,
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* seg_offsets,
        int64_t count) const;

    std::unique_ptr<DataArray>
    bulk_subscript_from_state(
        const std::shared_ptr<const PublishedSegmentState>& snapshot,
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* seg_offsets,
        int64_t count,
        const std::vector<std::string>& dynamic_field_names) const;

    // All entry checks for a request must use the same published version.
    void
    ValidateSchemaCompatibilityFromState(const PublishedSegmentState& state,
                                         const SchemaPtr& plan_schema) const;

    void
    ValidateLogicalFieldsFromState(const PublishedSegmentState& state,
                                   const std::vector<FieldId>& fields) const;

    static bool
    HasFieldInLoadedManifestFromState(const PublishedSegmentState& state,
                                      FieldId field_id);

    static bool
    HasIndexFromState(const PublishedSegmentState& state, FieldId field_id);

    bool
    FieldAccessibleFromState(const PublishedSegmentState& state,
                             FieldId field_id) const;

    void
    CheckSearchFromState(const PublishedSegmentState& state,
                         const query::Plan* plan,
                         bool filter_only = false) const;

    // Rebind a request-scoped SegmentReadSnapshot to the concrete published
    // state, sharing the snapshot's shared_ptr ownership (one ref-count bump)
    // and avoiding a second reference to the published state. Returns nullptr
    // when the snapshot is null; callers then fall back to
    // CapturePublishedState().
    std::shared_ptr<const PublishedSegmentState>
    StateForRead(const SegmentReadSnapshot* snapshot) const;

    static std::shared_ptr<const PublishedSegmentState>
    ToPublishedState(
        const std::shared_ptr<const SegmentReadSnapshot>& snapshot);

    // count of chunk that has raw data
    int64_t
    num_chunk_data(FieldId field_id,
                   OpContext* op_ctx = nullptr) const override;

    int64_t
    num_chunk(FieldId field_id) const override;

    // return size_per_chunk for each chunk, renaming against confusion
    int64_t
    size_per_chunk() const override;

    int64_t
    chunk_size(FieldId field_id,
               int64_t chunk_id,
               OpContext* op_ctx = nullptr) const override;

    // Capture the current published snapshot once per request. Returns a
    // state-only SegmentReadSnapshot; nullptr is never returned (sealed
    // segments always have a published state).
    std::shared_ptr<const SegmentReadSnapshot>
    CaptureReadSnapshot() const override;

    std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId field_id,
                        int64_t offset,
                        OpContext* op_ctx = nullptr) const override;

    int64_t
    num_rows_until_chunk(FieldId field_id,
                         int64_t chunk_id,
                         OpContext* op_ctx = nullptr) const override;

    SegcoreError
    Delete(int64_t size,
           const IdArray* pks,
           const Timestamp* timestamps) override;

    std::pair<std::vector<OffsetMap::OffsetType>, bool>
    find_first_n(int64_t limit, const BitsetTypeView& bitset) const override;

    std::tuple<std::vector<int64_t>, std::vector<std::vector<int32_t>>, bool>
    find_first_n_element(
        int64_t limit,
        const BitsetTypeView& element_bitset,
        const IStructElementOffsets* struct_element_offsets,
        const std::optional<QueryIteratorCursor>& cursor) const override;

    // Calculate: output[i] = Vec[seg_offset[i]]
    // where Vec is determined from field_offset
    std::unique_ptr<DataArray>
    bulk_subscript(milvus::OpContext* op_ctx,
                   FieldId field_id,
                   const int64_t* seg_offsets,
                   int64_t count) const override;

    std::unique_ptr<DataArray>
    bulk_subscript(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* seg_offsets,
        int64_t count,
        const std::vector<std::string>& dynamic_field_names) const override;

    bool
    is_mmap_field(FieldId id) const override;

    void
    ClearData() override;

    bool
    is_field_exist(FieldId field_id) const override {
        auto schema_snapshot = CaptureFieldLayout();
        return schema_snapshot->has_field(field_id);
    }

    void
    PrefetchTimestamps(milvus::OpContext* op_ctx) const override;

    void
    prefetch_vector(milvus::OpContext* op_ctx, FieldId field_id) const override;

    std::shared_ptr<milvus::exec::SimpleGeometryCache>
    GetGeometryCache(FieldId field_id) const override;

    void
    ApplyFieldValidData(milvus::OpContext* op_ctx,
                        FieldId field_id,
                        int64_t chunk_id,
                        int64_t offset,
                        int64_t size,
                        TargetBitmapView valid_result) const override;

    void
    ApplyFieldValidDataByRange(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t logical_offset,
        int64_t count,
        TargetBitmapView valid_result,
        const SegmentReadSnapshot* read_snapshot = nullptr) const override;

    void
    ApplyFieldValidDataByOffsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* offsets,
        int64_t count,
        TargetBitmapView valid_result,
        const SegmentReadSnapshot* read_snapshot = nullptr) const override;

    std::shared_ptr<ColumnInterface>
    GetColumn(FieldId field_id) const override {
        return get_column(field_id);
    }

    std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId field_id) const override;

 protected:
    // blob and row_count
    PinWrapper<SpanBase>
    chunk_data_impl(milvus::OpContext* op_ctx,
                    FieldId field_id,
                    int64_t chunk_id) const override;

    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    chunk_string_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override;

    PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
    chunk_array_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override;

    PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
    chunk_array_value_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override;

    PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
    chunk_vector_array_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override;

    PinWrapper<std::pair<std::vector<std::string_view>, FixedVector<bool>>>
    chunk_string_views_by_offsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const override;

    PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
    chunk_array_views_by_offsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const override;

    PinWrapper<std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
    chunk_array_value_views_by_offsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const override;

    // Calculate: output[i] = Vec[seg_offset[i]],
    // where Vec is determined from field_offset
    void
    bulk_subscript(milvus::OpContext* op_ctx,
                   SystemFieldType system_type,
                   const int64_t* seg_offsets,
                   int64_t count,
                   void* output) const override;

    void
    bulk_subscript(milvus::OpContext* op_ctx,
                   FieldId field_id,
                   DataType data_type,
                   const int64_t* seg_offsets,
                   int64_t count,
                   void* data,
                   TargetBitmap& valid_map,
                   bool small_int_raw_type = false) const override;

    // Override to inject take() fast path for Search output fields.
    // Uses existing vtable slot — no layout change.
    void
    FillTargetEntry(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const override;

    bool
    TryTakeForSearch(
        const query::Plan* plan,
        const int64_t* seg_offsets,
        int64_t size,
        SearchResult& results,
        std::shared_ptr<const PublishedSegmentState> snapshot = nullptr,
        milvus::OpContext* op_ctx = nullptr) const;

    // Shared helpers for TryTakeForRetrieve / TryTakeForSearch
    struct TakeContext {
        std::vector<int64_t> unique_offsets;
        std::vector<int64_t> result_mapping;  // orig_pos → unique index
    };

    static TakeContext
    BuildTakeContext(const int64_t* offsets, int64_t size);

    // Converts a combined Arrow array into a proto DataArray using
    // result_mapping for reorder.  Returns nullptr on unsupported type.
    static std::unique_ptr<DataArray>
    ArrowToDataArray(
        const std::shared_ptr<arrow::Array>& arr,
        const FieldMeta& field_meta,
        const std::vector<int64_t>& result_mapping,
        int64_t size,
        const std::vector<std::string>* dynamic_field_names = nullptr,
        const std::string* text_lob_path = nullptr);

    // Calls reader_->take() with timing and cancellation checks. No-raw-data
    // mode propagates storage errors; ordinary mode returns nullptr to allow
    // its existing fallback. A missing reader also returns nullptr.
    std::shared_ptr<arrow::Table>
    ExecuteTake(const std::shared_ptr<const PublishedSegmentState>& snapshot,
                const std::vector<int64_t>& unique_offsets,
                const std::shared_ptr<std::vector<std::string>>& needed_columns,
                const char* caller_tag,
                double& elapsed_ms,
                milvus::OpContext* op_ctx = nullptr) const;

    void
    check_search(const query::Plan* plan,
                 bool filter_only = false) const override;

    int64_t
    get_active_count(Timestamp ts) const override;

    const ConcurrentVector<Timestamp>&
    get_timestamps() const override {
        // Sealed segments no longer store timestamps in ConcurrentVector.
        // Only growing segments use this method.
        ThrowInfo(NotImplemented,
                  "sealed segment does not support get_timestamps()");
    }

    // Build a DETACHED geometry cache for a field. The caller stages it in the
    // same immutable RuntimeResourceState as the column it describes, so one
    // PublishedSegmentState swap exposes both and a failed reopen exposes
    // neither. Returns nullptr only if the caller decides not to build.
    std::shared_ptr<milvus::exec::SimpleGeometryCache>
    BuildGeometryCacheDetached(milvus::OpContext* op_ctx,
                               FieldId field_id,
                               const std::shared_ptr<ColumnInterface>& column);

 private:
    void
    init_storage_v2_timestamp_index(const std::shared_ptr<ChunkStorage>& column,
                                    size_t num_rows,
                                    const std::string& warmup_policy,
                                    RuntimeResourceState* runtime);

    template <typename PK>
    void
    search_sorted_pk_range_impl(proto::plan::OpType op,
                                const PK& target,
                                const std::shared_ptr<ChunkStorage>& pk_column,
                                BitsetTypeView& bitset) const {
        const auto num_chunk = pk_column->num_chunks();
        if (num_chunk == 0) {
            return;
        }
        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto all_chunk_pins = pk_column->GetAllChunks(&op_ctx);

        if (op == proto::plan::OpType::Equal) {
            // find first occurrence
            auto [chunk_id, in_chunk_offset, exact_match] =
                this->pk_lower_bound<PK>(
                    target, pk_column.get(), all_chunk_pins, 0);

            if (exact_match) {
                // find last occurrence
                auto [last_chunk_id, last_in_chunk_offset] =
                    this->find_last_pk_position<PK>(target,
                                                    pk_column.get(),
                                                    all_chunk_pins,
                                                    chunk_id,
                                                    in_chunk_offset);

                auto start_idx =
                    pk_column->GetNumRowsUntilChunk(chunk_id) + in_chunk_offset;
                auto end_idx = pk_column->GetNumRowsUntilChunk(last_chunk_id) +
                               last_in_chunk_offset;

                bitset.set(start_idx, end_idx - start_idx + 1, true);
            }
        } else if (op == proto::plan::OpType::GreaterEqual ||
                   op == proto::plan::OpType::GreaterThan) {
            auto [chunk_id, in_chunk_offset, exact_match] =
                this->pk_lower_bound<PK>(
                    target, pk_column.get(), all_chunk_pins, 0);

            if (chunk_id != -1) {
                int64_t start_idx =
                    pk_column->GetNumRowsUntilChunk(chunk_id) + in_chunk_offset;
                if (exact_match && op == proto::plan::OpType::GreaterThan) {
                    auto [last_chunk_id, last_in_chunk_offset] =
                        this->find_last_pk_position<PK>(target,
                                                        pk_column.get(),
                                                        all_chunk_pins,
                                                        chunk_id,
                                                        in_chunk_offset);
                    start_idx = pk_column->GetNumRowsUntilChunk(last_chunk_id) +
                                last_in_chunk_offset + 1;
                }
                if (start_idx < bitset.size()) {
                    bitset.set(start_idx, bitset.size() - start_idx, true);
                }
            }
        } else if (op == proto::plan::OpType::LessEqual ||
                   op == proto::plan::OpType::LessThan) {
            auto [chunk_id, in_chunk_offset, exact_match] =
                this->pk_lower_bound<PK>(
                    target, pk_column.get(), all_chunk_pins, 0);

            int64_t end_idx;
            if (chunk_id == -1) {
                end_idx = bitset.size();
            } else if (op == proto::plan::OpType::LessEqual && exact_match) {
                auto [last_chunk_id, last_in_chunk_offset] =
                    this->find_last_pk_position<PK>(target,
                                                    pk_column.get(),
                                                    all_chunk_pins,
                                                    chunk_id,
                                                    in_chunk_offset);
                end_idx = pk_column->GetNumRowsUntilChunk(last_chunk_id) +
                          last_in_chunk_offset + 1;
            } else {
                end_idx =
                    pk_column->GetNumRowsUntilChunk(chunk_id) + in_chunk_offset;
            }

            if (end_idx > 0) {
                bitset.set(0, end_idx, true);
            }
        } else {
            ThrowInfo(ErrorCode::Unsupported,
                      fmt::format("unsupported op type {}", op));
        }
    }

    template <typename PK>
    void
    search_sorted_pk_binary_range_impl(
        const PK& lower_val,
        bool lower_inclusive,
        const PK& upper_val,
        bool upper_inclusive,
        const std::shared_ptr<ChunkStorage>& pk_column,
        BitsetTypeView& bitset) const {
        const auto num_chunk = pk_column->num_chunks();
        if (num_chunk == 0) {
            return;
        }
        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto all_chunk_pins = pk_column->GetAllChunks(&op_ctx);

        // Find the lower bound position (first value >= lower_val or > lower_val)
        auto [lower_chunk_id, lower_in_chunk_offset, lower_exact_match] =
            this->pk_lower_bound<PK>(
                lower_val, pk_column.get(), all_chunk_pins, 0);

        int64_t start_idx = 0;
        if (lower_chunk_id != -1) {
            start_idx = pk_column->GetNumRowsUntilChunk(lower_chunk_id) +
                        lower_in_chunk_offset;
            // If lower_inclusive is false and we found an exact match, skip all equal values
            if (!lower_inclusive && lower_exact_match) {
                auto [last_chunk_id, last_in_chunk_offset] =
                    this->find_last_pk_position<PK>(lower_val,
                                                    pk_column.get(),
                                                    all_chunk_pins,
                                                    lower_chunk_id,
                                                    lower_in_chunk_offset);
                start_idx = pk_column->GetNumRowsUntilChunk(last_chunk_id) +
                            last_in_chunk_offset + 1;
            }
        } else {
            // lower_val is greater than all values, no results
            return;
        }

        // Find the upper bound position (first value >= upper_val or > upper_val)
        auto [upper_chunk_id, upper_in_chunk_offset, upper_exact_match] =
            this->pk_lower_bound<PK>(
                upper_val, pk_column.get(), all_chunk_pins, 0);

        int64_t end_idx = 0;
        if (upper_chunk_id == -1) {
            // upper_val is greater than all values, include all from start_idx to end
            end_idx = bitset.size();
        } else {
            // If upper_inclusive is true and we found an exact match, include all equal values
            if (upper_inclusive && upper_exact_match) {
                auto [last_chunk_id, last_in_chunk_offset] =
                    this->find_last_pk_position<PK>(upper_val,
                                                    pk_column.get(),
                                                    all_chunk_pins,
                                                    upper_chunk_id,
                                                    upper_in_chunk_offset);
                end_idx = pk_column->GetNumRowsUntilChunk(last_chunk_id) +
                          last_in_chunk_offset + 1;
            } else {
                // upper_inclusive is false or no exact match
                // In both cases, end at the position of first value >= upper_val
                end_idx = pk_column->GetNumRowsUntilChunk(upper_chunk_id) +
                          upper_in_chunk_offset;
            }
        }

        // Set bits from start_idx to end_idx - 1
        if (start_idx < end_idx) {
            bitset.set(start_idx, end_idx - start_idx, true);
        }
    }

    // Locate the LAST row of a PK in the sorted PK column — the only row the
    // deduped find_first_n_element can have returned for that PK (design
    // 20261119, review #4830548202). A query-iterator cursor always points at
    // a returned row, so resumption must skip that same row's already-returned
    // elements; pointing at the first duplicate row instead would re-emit the
    // returned row's remaining elements.
    template <typename PK>
    std::optional<int64_t>
    find_sorted_pk_last_doc_offset(
        const PK& pk, const std::shared_ptr<ChunkStorage>& pk_column) const {
        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto all_chunk_pins = pk_column->GetAllChunks(&op_ctx);
        auto [chunk_id, in_chunk_offset, exact_match] =
            this->pk_lower_bound<PK>(pk, pk_column.get(), all_chunk_pins, 0);
        if (!exact_match) {
            return std::nullopt;
        }
        auto [last_chunk_id, last_in_chunk_offset] =
            this->find_last_pk_position<PK>(
                pk, pk_column.get(), all_chunk_pins, chunk_id, in_chunk_offset);
        return pk_column->GetNumRowsUntilChunk(last_chunk_id) +
               last_in_chunk_offset;
    }

    template <typename PK>
    void
    search_pks_with_two_pointers_impl(
        BitsetTypeView& bitset,
        const std::vector<PkType>& pks,
        const std::shared_ptr<ChunkStorage>& pk_column) const {
        // TODO: we should sort pks during plan generation
        std::vector<PK> sorted_pks;
        sorted_pks.reserve(pks.size());
        for (const auto& pk : pks) {
            sorted_pks.push_back(std::get<PK>(pk));
        }
        std::sort(sorted_pks.begin(), sorted_pks.end());

        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto all_chunk_pins = pk_column->GetAllChunks(&op_ctx);

        size_t pk_idx = 0;
        int last_chunk_id = 0;

        while (pk_idx < sorted_pks.size()) {
            const auto& target_pk = sorted_pks[pk_idx];

            // find the first occurrence of target_pk
            auto [chunk_id, in_chunk_offset, exact_match] =
                this->pk_lower_bound<PK>(
                    target_pk, pk_column.get(), all_chunk_pins, last_chunk_id);

            if (chunk_id == -1) {
                // All remaining PKs are greater than all values in pk_column
                break;
            }

            if (exact_match) {
                // Found exact match, find the last occurrence
                auto [last_chunk_id_found, last_in_chunk_offset] =
                    this->find_last_pk_position<PK>(target_pk,
                                                    pk_column.get(),
                                                    all_chunk_pins,
                                                    chunk_id,
                                                    in_chunk_offset);

                // Mark all occurrences from first to last position using global indices
                auto start_idx =
                    pk_column->GetNumRowsUntilChunk(chunk_id) + in_chunk_offset;
                auto end_idx =
                    pk_column->GetNumRowsUntilChunk(last_chunk_id_found) +
                    last_in_chunk_offset;

                bitset.set(start_idx, end_idx - start_idx + 1, true);
                last_chunk_id = last_chunk_id_found;
            }

            while (pk_idx < sorted_pks.size() &&
                   sorted_pks[pk_idx] == target_pk) {
                pk_idx++;
            }
        }
    }

    // Binary search to find lower_bound of pk in pk_column starting from from_chunk_id
    // Returns: (chunk_id, in_chunk_offset, exists)
    //   - chunk_id: the chunk containing the first value >= pk
    //   - in_chunk_offset: offset of the first value >= pk in that chunk
    //   - exists: true if found an exact match (value == pk), false otherwise
    //   - If pk doesn't exist, returns the position of first value > pk with exists=false
    //   - If pk is greater than all values, returns {-1, -1, false}
    template <typename PK>
    std::tuple<int, int, bool>
    pk_lower_bound(const PK& pk,
                   const ChunkStorage* pk_column,
                   const std::vector<PinWrapper<Chunk*>>& all_chunk_pins,
                   int from_chunk_id = 0) const {
        const auto num_chunk = pk_column->num_chunks();

        if (from_chunk_id >= num_chunk) {
            return {-1, -1, false};  // Invalid starting chunk
        }

        using PKViewType = std::conditional_t<std::is_same_v<PK, int64_t>,
                                              int64_t,
                                              std::string_view>;

        auto get_val_view = [&](int chunk_id,
                                int in_chunk_offset) -> PKViewType {
            auto& pw = all_chunk_pins[chunk_id];
            if constexpr (std::is_same_v<PK, int64_t>) {
                auto src =
                    reinterpret_cast<const int64_t*>(pw.get()->RawData());
                return src[in_chunk_offset];
            } else {
                auto string_chunk = static_cast<StringChunk*>(pw.get());
                return string_chunk->operator[](in_chunk_offset);
            }
        };

        // Binary search at chunk level to find the first chunk that might contain pk
        int left_chunk_id = from_chunk_id;
        int right_chunk_id = num_chunk - 1;
        int target_chunk_id = -1;

        while (left_chunk_id <= right_chunk_id) {
            int mid_chunk_id =
                left_chunk_id + (right_chunk_id - left_chunk_id) / 2;
            auto chunk_row_num = pk_column->chunk_row_nums(mid_chunk_id);

            PKViewType min_val = get_val_view(mid_chunk_id, 0);
            PKViewType max_val = get_val_view(mid_chunk_id, chunk_row_num - 1);

            if (pk >= min_val && pk <= max_val) {
                // pk might be in this chunk
                target_chunk_id = mid_chunk_id;
                if (pk == min_val && mid_chunk_id > left_chunk_id) {
                    // pk is the first value of this chunk, so rows with the
                    // same pk may also occupy the tail of earlier chunks (a
                    // duplicated pk straddling a chunk boundary). Keep
                    // searching to the left for the earliest chunk holding it;
                    // this chunk stays recorded as the fallback.
                    right_chunk_id = mid_chunk_id - 1;
                    continue;
                }
                break;
            } else if (pk < min_val) {
                // pk is before this chunk, could be in an earlier chunk
                target_chunk_id = mid_chunk_id;  // This chunk has values >= pk
                right_chunk_id = mid_chunk_id - 1;
            } else {
                // pk is after this chunk, search in later chunks
                left_chunk_id = mid_chunk_id + 1;
            }
        }

        // If no suitable chunk found, check if we need the first position after all chunks
        if (target_chunk_id == -1) {
            if (left_chunk_id >= num_chunk) {
                // pk is greater than all values
                return {-1, -1, false};
            }
            target_chunk_id = left_chunk_id;
        }

        // Binary search within the target chunk to find lower_bound position
        auto chunk_row_num = pk_column->chunk_row_nums(target_chunk_id);
        int left_offset = 0;
        int right_offset = chunk_row_num;

        while (left_offset < right_offset) {
            int mid_offset = left_offset + (right_offset - left_offset) / 2;
            PKViewType mid_val = get_val_view(target_chunk_id, mid_offset);

            if (mid_val < pk) {
                left_offset = mid_offset + 1;
            } else {
                right_offset = mid_offset;
            }
        }

        // Check if we found a valid position
        if (left_offset < chunk_row_num) {
            // Found position within current chunk
            PKViewType found_val = get_val_view(target_chunk_id, left_offset);
            bool exact_match = (found_val == pk);
            return {target_chunk_id, left_offset, exact_match};
        } else {
            // Position is beyond current chunk, try next chunk
            if (target_chunk_id + 1 < num_chunk) {
                // Next chunk exists, return its first position
                // Check if the first value in next chunk equals pk
                PKViewType next_val = get_val_view(target_chunk_id + 1, 0);
                bool exact_match = (next_val == pk);
                return {target_chunk_id + 1, 0, exact_match};
            } else {
                // No more chunks, pk is greater than all values
                return {-1, -1, false};
            }
        }
    }

    // Find the last occurrence position of pk starting from a known first occurrence
    // Parameters:
    //   - pk: the primary key to search for
    //   - pk_column: the primary key column
    //   - first_chunk_id: chunk id of the first occurrence (from pk_lower_bound)
    //   - first_in_chunk_offset: offset in chunk of the first occurrence (from pk_lower_bound)
    // Returns: (last_chunk_id, last_in_chunk_offset)
    //   - The position of the last occurrence of pk
    // Note: This function assumes pk exists and linearly scans forward.
    //       It's efficient when pk has few duplicates.
    template <typename PK>
    std::tuple<int, int>
    find_last_pk_position(const PK& pk,
                          const ChunkStorage* pk_column,
                          const std::vector<PinWrapper<Chunk*>>& all_chunk_pins,
                          int first_chunk_id,
                          int first_in_chunk_offset) const {
        const auto num_chunk = pk_column->num_chunks();

        using PKViewType = std::conditional_t<std::is_same_v<PK, int64_t>,
                                              int64_t,
                                              std::string_view>;

        auto get_val_view = [&](int chunk_id,
                                int in_chunk_offset) -> PKViewType {
            auto pw = all_chunk_pins[chunk_id];
            if constexpr (std::is_same_v<PK, int64_t>) {
                auto src =
                    reinterpret_cast<const int64_t*>(pw.get()->RawData());
                return src[in_chunk_offset];
            } else {
                auto string_chunk = static_cast<StringChunk*>(pw.get());
                return string_chunk->operator[](in_chunk_offset);
            }
        };

        int last_chunk_id = first_chunk_id;
        int last_offset = first_in_chunk_offset;

        // Linear scan forward in current chunk
        auto chunk_row_num = pk_column->chunk_row_nums(first_chunk_id);
        for (int offset = first_in_chunk_offset + 1; offset < chunk_row_num;
             offset++) {
            PKViewType curr_val = get_val_view(first_chunk_id, offset);
            if (curr_val == pk) {
                last_offset = offset;
            } else {
                // Found first value != pk, done
                return {last_chunk_id, last_offset};
            }
        }

        // Continue scanning in subsequent chunks
        for (int chunk_id = first_chunk_id + 1; chunk_id < num_chunk;
             chunk_id++) {
            auto curr_chunk_row_num = pk_column->chunk_row_nums(chunk_id);

            // Check first value in this chunk
            PKViewType first_val = get_val_view(chunk_id, 0);
            if (first_val != pk) {
                // This chunk doesn't contain pk anymore
                return {last_chunk_id, last_offset};
            }

            // Update last position and scan this chunk
            last_chunk_id = chunk_id;
            last_offset = 0;

            for (int offset = 1; offset < curr_chunk_row_num; offset++) {
                PKViewType curr_val = get_val_view(chunk_id, offset);
                if (curr_val == pk) {
                    last_offset = offset;
                } else {
                    // Found first value != pk
                    return {last_chunk_id, last_offset};
                }
            }
            // All values in this chunk equal pk, continue to next chunk
        }

        // Scanned all chunks, return last found position
        return {last_chunk_id, last_offset};
    }

    template <typename S, typename T = S, typename SetValidity>
    static void
    bulk_subscript_impl(const ColumnInterface::TakeResult& take,
                        T* dst_raw,
                        SetValidity&& set_validity);

    static void
    bulk_subscript_impl(milvus::OpContext* op_ctx,
                        int64_t element_sizeof,
                        ChunkStorage* field,
                        const int64_t* seg_offsets,
                        int64_t count,
                        void* dst_raw);

    template <typename S, typename SetValidity>
    static void
    bulk_subscript_ptr_impl(
        const ColumnInterface::TakeResult& take,
        google::protobuf::RepeatedPtrField<std::string>* dst_raw,
        SetValidity&& set_validity);

    template <typename S, typename T = S, typename SetValidity>
    static void
    bulk_subscript_ptr_impl(const ColumnInterface::TakeResult& take,
                            T* dst,
                            SetValidity&& set_validity);

    template <typename T, typename SetValidity>
    static void
    bulk_subscript_array_impl(const ColumnInterface::TakeResult& take,
                              google::protobuf::RepeatedPtrField<T>* dst,
                              SetValidity&& set_validity);

    template <typename T>
    static void
    bulk_subscript_vector_array_impl(
        milvus::OpContext* op_ctx,
        const ChunkStorage* column,
        const int64_t* seg_offsets,
        int64_t count,
        google::protobuf::RepeatedPtrField<T>* dst);

    // TEXT column handling for StorageV2 (LOB reference resolution). Reads the
    // text_lob_paths map from the passed runtime so callers that already hold a
    // pinned snapshot avoid re-capturing the published state.
    void
    bulk_subscript_text_impl(
        FieldId field_id,
        const std::shared_ptr<const RuntimeResourceState>& runtime,
        const ColumnInterface::TakeResult& take,
        google::protobuf::RepeatedPtrField<std::string>* dst,
        bool* validity) const;

    static std::unique_ptr<DataArray>
    fill_with_empty(const FieldMeta& field_meta,
                    int64_t count,
                    int64_t valid_count = 0,
                    const void* valid_data = nullptr);

    std::unique_ptr<DataArray>
    get_raw_data(milvus::OpContext* op_ctx,
                 FieldId field_id,
                 const FieldMeta& field_meta,
                 const int64_t* seg_offsets,
                 int64_t count) const;

    // State-parameterized twins of get_raw_data / get_vector / get_emb_list
    // (Phase 4): the per-field fill chain reads one pinned snapshot end to
    // end. The public entry points below keep their frozen signatures and
    // delegate with a fresh capture.
    void
    ThrowIfNoRawDataMissingColumn(const PublishedSegmentState& snapshot,
                                  FieldId field_id) const;

    std::shared_ptr<ColumnInterface>
    RequireColumn(const PublishedSegmentState& snapshot,
                  FieldId field_id,
                  const char* context) const;

    std::shared_ptr<ColumnInterface>
    RequireReadyColumn(const PublishedSegmentState& snapshot,
                       FieldId field_id,
                       const char* missing_column_msg) const;

    std::shared_ptr<ChunkStorage>
    RequireChunkColumn(const PublishedSegmentState& snapshot,
                       FieldId field_id,
                       const char* context) const;

    std::shared_ptr<ChunkStorage>
    RequireReadyChunkColumn(const PublishedSegmentState& snapshot,
                            FieldId field_id,
                            const char* missing_column_msg) const;

    std::unique_ptr<DataArray>
    get_raw_data_from_state(const PublishedSegmentState& snapshot,
                            milvus::OpContext* op_ctx,
                            FieldId field_id,
                            const FieldMeta& field_meta,
                            const int64_t* seg_offsets,
                            int64_t count) const;

    std::unique_ptr<DataArray>
    get_vector_from_state(const PublishedSegmentState& snapshot,
                          milvus::OpContext* op_ctx,
                          FieldId field_id,
                          const int64_t* ids,
                          int64_t count) const;

    std::unique_ptr<DataArray>
    get_emb_list_from_state(const PublishedSegmentState& snapshot,
                            milvus::OpContext* op_ctx,
                            FieldId field_id,
                            const FieldMeta& field_meta,
                            const int64_t* seg_offsets,
                            int64_t count) const;

    struct ValidResult {
        int64_t valid_count = 0;
        std::unique_ptr<bool[]> valid_data;
        std::vector<int64_t> valid_offsets;
    };

    ValidResult
    FilterVectorValidOffsetsFromIndex(const index::IVectorReader& reader,
                                      const int64_t* seg_offsets,
                                      int64_t count) const;

    ValidResult
    FilterVectorValidOffsetsFromColumn(milvus::OpContext* op_ctx,
                                       const ColumnInterface* column,
                                       const int64_t* seg_offsets,
                                       int64_t count) const;

    void
    update_row_count(RuntimeResourceState& runtime, int64_t row_count) {
        // Rebinding columns must not write the shared delete state while
        // live Delete may be updating the same bitmap.
        if (runtime.row_count == row_count) {
            return;
        }
        AssertInfo(!read_state_fork_,
                   "read-state reopen cannot change the physical row domain");
        deleted_record_->set_sealed_row_count(row_count);
        runtime.row_count = row_count;
    }

    void
    mask_with_timestamps(BitsetTypeView& bitset_chunk,
                         Timestamp timestamp,
                         Timestamp collection_ttl) const override;

    void
    vector_search(SearchInfo& search_info,
                  const void* query_data,
                  const size_t* query_offsets,
                  int64_t query_count,
                  Timestamp timestamp,
                  const BitsetView& bitset,
                  milvus::OpContext* op_context,
                  SearchResult& output) const override;

    void
    mask_with_delete(BitsetTypeView& bitset,
                     int64_t ins_barrier,
                     Timestamp timestamp) const override;

    void
    search_ids(
        BitsetType& bitset,
        const IdArray& id_array,
        milvus::OpContext* op_ctx = nullptr,
        const SegmentReadSnapshot* read_snapshot = nullptr) const override;

    class StagedStateCommitter;

    void
    LoadVecIndex(LoadIndexInfo& info,
                 const SealedFieldLayoutPtr& schema_snapshot,
                 bool is_replace = false,
                 PublishedSegmentState* staged_state = nullptr,
                 StagedStateCommitter* committer = nullptr);

    void
    LoadScalarIndex(LoadIndexInfo& info,
                    const SealedFieldLayoutPtr& schema_snapshot,
                    bool is_replace = false,
                    RuntimeResourceState* runtime = nullptr,
                    PublishedSegmentState* staged_state = nullptr,
                    StagedStateCommitter* committer = nullptr);

    void
    LoadIndex(LoadIndexInfo& info, bool is_replace);

    void
    LoadIndex(LoadIndexInfo& info,
              const SealedFieldLayoutPtr& schema_snapshot,
              bool is_replace,
              RuntimeResourceState* runtime,
              PublishedSegmentState* staged_state = nullptr,
              StagedStateCommitter* committer = nullptr);

    void
    LoadIndex(LoadIndexInfo& info,
              bool is_replace,
              RuntimeResourceState* runtime,
              PublishedSegmentState* staged_state = nullptr,
              StagedStateCommitter* committer = nullptr);

    // Resolve the segment-local policy before payload execution.
    bool
    ShouldBuildInterimIndexes() const;

    // Only legacy direct/test entry points need a snapshot-based plan.
    std::vector<std::vector<FieldId>>
    PlanDirectInterimIndexes(const PublishedSegmentState& current,
                             const SealedFieldLayoutPtr& layout,
                             const std::unordered_set<FieldId>& fields) const;

    // Builds serially within each planned group after field loading and retirement.
    void
    BuildInterimIndexes(const std::vector<std::vector<FieldId>>& groups,
                        const SealedFieldLayoutPtr& layout,
                        milvus::OpContext* op_ctx,
                        StagedStateCommitter& committer);

    bool
    generate_interim_index(const FieldMeta& field_meta,
                           const SealedFieldLayoutPtr& layout,
                           int64_t num_rows,
                           const std::shared_ptr<ChunkStorage>& loaded_column,
                           milvus::OpContext* op_ctx,
                           StagedStateCommitter* committer = nullptr);

    bool
    CanUseLazyManifestField(FieldId field_id,
                            bool vortex,
                            const SegmentLoadInfo& segment_load_info,
                            const SealedFieldLayoutPtr& schema_snapshot,
                            const PublishedSegmentState* rebind) const;

    static std::shared_ptr<milvus::exec::SimpleGeometryCache>
    ReusableGeometryCache(const PublishedSegmentState& prior,
                          const SealedFieldLayout& target,
                          FieldId id,
                          bool vortex);

    void
    AttachLazyColumnGroup(
        const std::shared_ptr<milvus_storage::api::Reader>& reader,
        const std::shared_ptr<const std::vector<std::string>>&
            column_group_columns,
        const ManifestLoadTask& task,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        bool enable_async_load,
        bool is_replace,
        StagedStateCommitter& committer);

    bool
    IsIndexRefineEnabledLocked(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const std::shared_ptr<const RuntimeResourceState>& runtime) const;

    void
    prefetch_chunks_locked(milvus::OpContext* op_ctx, FieldId field_id) const;

    void
    fill_empty_field(const FieldMeta& field_meta,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     const SegmentLoadInfo& segment_load_info,
                     RuntimeResourceState& runtime,
                     const FieldLoadPolicy& policy);

    std::string
    resolve_field_data_warmup_policy(
        FieldId field_id,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        const std::string& explicit_warmup_policy = "") const;

    SealedFieldLayoutPtr
    CaptureFieldLayout() const;

    std::shared_ptr<const SegmentLoadInfo>
    CaptureLoadInfoSnapshot() const;

    std::shared_ptr<const PublishedSegmentState>
    CapturePublishedState() const;

    std::shared_ptr<const RuntimeResourceState>
    CaptureRuntimeResourceState() const;

    std::shared_ptr<const PublishedSegmentState>
    BuildPublishedState(const SealedFieldLayoutPtr& schema,
                        const std::shared_ptr<const SegmentLoadInfo>& load_info,
                        Timestamp commit_ts) const;

    std::shared_ptr<PublishedSegmentState>
    ClonePublishedState(
        const std::shared_ptr<const PublishedSegmentState>& current) const;

    std::shared_ptr<RuntimeResourceState>
    CloneMutableRuntimeResourceState() const;

    std::shared_ptr<milvus_storage::api::Reader>
    CaptureReaderSnapshot() const;

    static bool
    RuntimeVectorIndexReady(const RuntimeResourceState* runtime,
                            FieldId field_id);

    // Opens the field's unique vector index from the caller's runtime snapshot.
    // Returns null when no vector index is registered.
    static index::IIndexReaderBasePtr
    CreateIndexReader(
        milvus::OpContext* op_ctx,
        const std::shared_ptr<const RuntimeResourceState>& runtime,
        FieldId field_id);

    static void
    SyncJsonIndexState(PublishedSegmentState& state,
                       const RuntimeResourceState& runtime,
                       FieldId field_id);

    static IndexKey
    AllocateLocalIndexKey(RuntimeResourceState& runtime, FieldId field_id);

    std::shared_ptr<PublishedSegmentState>
    BuildNextPublishedState(
        const std::shared_ptr<const PublishedSegmentState>& current,
        const StateDelta& delta) const;

    void
    ApplyDeltaToState(PublishedSegmentState& state,
                      const StateDelta& delta) const;

    void
    NormalizePublishedState(PublishedSegmentState& state) const;

    enum class PublishMode {
        Drain,
        FailFast,
    };

    class StagedStateCommitter {
     public:
        StagedStateCommitter(
            ChunkedSegmentSealedImpl& segment,
            const std::shared_ptr<const PublishedSegmentState>& previous,
            RuntimeResourceState* runtime,
            PublishedSegmentState* staged_state,
            std::string pk_index_warmup = {})
            : segment_(segment),
              previous_(previous),
              runtime_(runtime),
              staged_state_(staged_state),
              pk_index_warmup_(std::move(pk_index_warmup)) {
            AssertInfo(runtime_ != nullptr, "staged runtime must not be null");
            AssertInfo(staged_state_ != nullptr,
                       "staged published state must not be null");
        }

        const std::string&
        pk_index_warmup() const {
            return pk_index_warmup_;
        }

        const std::shared_ptr<const PublishedSegmentState>&
        previous() const {
            return previous_;
        }

        RuntimeResourceState*
        runtime() const {
            return runtime_;
        }

        PublishedSegmentState*
        staged_state() const {
            return staged_state_;
        }

        template <typename Mutator>
        void
        Commit(Mutator&& mutator) {
            std::lock_guard<std::mutex> lock(mutex_);
            mutator(*runtime_, *staged_state_);
            segment_.NormalizePublishedState(*staged_state_);
        }

        // Returns whether a prior binding (and its memory charge) was replaced.
        bool
        BindColumnLocked(FieldId id,
                         const std::shared_ptr<ColumnInterface>& column,
                         bool is_replace);

        void
        StageVectorIndexMutationLocked(
            std::shared_ptr<IndexInventory::Entry> entry, bool drop_existing);

        // Detach text readers from the staged runtime. Retire them on publish.
        void
        StageTextIndexDropLocked(FieldId field_id);

        void
        StageVectorIndexDropLocked(FieldId field_id) {
            RetireVectorIndexingLocked(field_id);
            runtime_->vec_binlog_config.erase(field_id);
        }

        void
        StageInterimVectorIndexMutationLocked(
            std::shared_ptr<IndexInventory::Entry> entry,
            std::unique_ptr<VecIndexConfig> binlog_config) {
            auto field_id = entry->registration().key.field_id;
            RetireVectorIndexingLocked(field_id);
            RetireCacheIndexingLocked(
                runtime_->indexes.Register(std::move(entry)));
            runtime_->vec_binlog_config[field_id] =
                std::shared_ptr<const VecIndexConfig>(std::move(binlog_config));
        }

        // Retires a retained segment-local interim vector index for a field
        // whose raw column is being replaced. The interim translator binds
        // the old column, so keeping the registration would serve stale
        // data; a planned rebuild re-registers a fresh index from the new
        // column. Persisted vector indexes are left untouched.
        void
        RetireInterimVectorIndexingLocked(FieldId field_id) {
            for (const auto& entry : runtime_->indexes.Entries(field_id)) {
                if (entry.IsInterimVector()) {
                    RetireCacheIndexingLocked(
                        runtime_->indexes.Drop(entry.key));
                }
            }
            runtime_->vec_binlog_config.erase(field_id);
        }

        void
        Publish(const StateDelta& delta,
                milvus::OpContext* op_ctx = nullptr,
                PublishMode publish_mode = PublishMode::Drain) {
            // All load futures have completed. Do the raw read before taking
            // the publication lease, so old queries can keep using their state.
            segment_.PrepareStructElementOffsets(*staged_state_->fields,
                                                 *staged_state_->load_info,
                                                 *runtime_,
                                                 op_ctx);
            std::vector<std::shared_ptr<IndexInventory::Entry>>
                retired_indexings;
            std::shared_ptr<PublishedSegmentState> next;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                next = segment_.BuildNextPublishedState(previous_, delta);
                retired_indexings.swap(retired_indexings_);
            }
            segment_.PublishStateOnline(std::move(next), op_ctx, publish_mode);
            for (auto& indexing : retired_indexings) {
                if (indexing && !indexing->registration().IsInterimVector()) {
                    indexing->CancelWarmup();
                }
            }
        }

        void
        RetireCacheIndexingLocked(
            std::shared_ptr<IndexInventory::Entry> indexing) {
            if (indexing != nullptr) {
                retired_indexings_.push_back(std::move(indexing));
            }
        }

     private:
        void
        RetireVectorIndexingLocked(FieldId field_id) {
            for (const auto& entry : runtime_->indexes.Entries(field_id)) {
                if (entry.kind == IndexKind::Vector) {
                    RetireCacheIndexingLocked(
                        runtime_->indexes.Drop(entry.key));
                }
            }
        }

        ChunkedSegmentSealedImpl& segment_;
        const std::shared_ptr<const PublishedSegmentState> previous_;
        RuntimeResourceState* runtime_;
        PublishedSegmentState* staged_state_;
        const std::string pk_index_warmup_;
        std::vector<std::shared_ptr<IndexInventory::Entry>> retired_indexings_;
        std::mutex mutex_;
    };

    void
    PublishState(PublishLease& publish_lease,
                 const std::shared_ptr<const PublishedSegmentState>& state);

    void
    PublishState(PublishLease& publish_lease,
                 std::shared_ptr<PublishedSegmentState> state);

    void
    PublishStateOnline(
        const std::shared_ptr<const PublishedSegmentState>& state,
        milvus::OpContext* op_ctx = nullptr,
        PublishMode publish_mode = PublishMode::Drain);

    void
    PublishStateOnline(std::shared_ptr<PublishedSegmentState> state,
                       milvus::OpContext* op_ctx = nullptr,
                       PublishMode publish_mode = PublishMode::Drain);

    std::shared_ptr<cachinglayer::CacheSlot<index::JsonKeyStats>>
    BuildJsonKeyStatsIndex(
        milvus::OpContext* op_ctx,
        const std::shared_ptr<milvus::proto::indexcgo::LoadJsonKeyIndexInfo>&
            info_proto,
        const std::string& shard);

    void
    LoadBatchJsonKeyIndexes(
        milvus::OpContext* op_ctx,
        const std::unordered_map<
            FieldId,
            std::shared_ptr<milvus::proto::indexcgo::LoadJsonKeyIndexInfo>>&
            infos,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        StagedStateCommitter& committer);

    template <typename Mutator>
    void
    MutatePublishedStateLocked(Mutator&& mutator,
                               milvus::OpContext* op_ctx = nullptr) {
        const auto current = CapturePublishedState();
        auto next = ClonePublishedState(current);
        mutator(*next);
        NormalizePublishedState(*next);
        PublishStateOnline(std::move(next), op_ctx);
    }

    static bool
    HasIndexRawDataFromState(const PublishedSegmentState& state,
                             FieldId field_id);

    static void
    ClearIndexRawDataInState(PublishedSegmentState& state, FieldId field_id);

    static void
    SetPublishedIndexRawDataInState(PublishedSegmentState& state,
                                    FieldId field_id,
                                    bool has_raw_data);

    static void
    ClearPublishedIndexRawDataInState(PublishedSegmentState& state,
                                      FieldId field_id);

    static void
    ClearFieldBitsForAbsentLoadInfo(PublishedSegmentState& state);

    static void
    ResizeStateBitsets(PublishedSegmentState& state,
                       const SealedFieldLayout& schema);

    void
    SetSystemFieldReadyInState(PublishedSegmentState& state,
                               const SegmentLoadInfo* load_info) const;

    static void
    DropFieldFromState(PublishedSegmentState& state, FieldId field_id);

    static void
    DropIndexFromState(PublishedSegmentState& state, FieldId field_id);

    static void
    ClearState(PublishedSegmentState& state);

    static std::shared_ptr<const SegmentLoadInfo>
    CloneLoadInfoWithDefaultFilled(
        const std::shared_ptr<const SegmentLoadInfo>& current,
        const std::vector<FieldId>& field_ids);

    static std::shared_ptr<const SegmentLoadInfo>
    CloneLoadInfoWithTextIndexCreated(
        const std::shared_ptr<const SegmentLoadInfo>& current,
        FieldId field_id);

    static StateDelta
    MakeStateDelta(const SealedFieldLayoutPtr& schema_snapshot,
                   const std::shared_ptr<const SegmentLoadInfo>& load_info,
                   Timestamp commit_ts);

    static StateDelta
    MakeStateDelta(const SealedFieldLayoutPtr& schema_snapshot,
                   const std::shared_ptr<const SegmentLoadInfo>& load_info,
                   const std::shared_ptr<const RuntimeResourceState>& runtime,
                   Timestamp commit_ts);

    bool
    HasRawDataFromState(const PublishedSegmentState& state,
                        FieldId field_id) const;

    bool
    IndexHasRawDataFromState(const PublishedSegmentState& state,
                             FieldId field_id) const;

    index::IIndexReaderBasePtr
    CreateScalarValueReaderFromState(const PublishedSegmentState& state,
                                     milvus::OpContext* op_ctx,
                                     FieldId field_id) const;

    // State-parameterized twins of the public result-fill helpers below
    // (Phase 4): the per-field fill chain reads one pinned snapshot end to end
    // instead of re-capturing the published state per helper. Public entry
    // points keep their frozen signatures and delegate with a fresh capture.
    static bool
    HasFieldDataFromState(const PublishedSegmentState& state, FieldId field_id);

    void
    RecordDefaultFieldsFilledLocked(const std::vector<FieldId>& field_ids);

    void
    SetUseTakeForOutputForTestingLocked(bool val);

    void
    SetUseTakeForOutputForTestingImpl(bool val);

    void
    MarkSystemFieldReadyLocked(bool value);

    void
    ClearPublishedStateLocked();

    void
    PublishSystemFieldStateLocked();

    void
    PublishIndexReadyLocked(
        FieldId field_id,
        bool has_raw_data,
        const std::shared_ptr<const RuntimeResourceState>& runtime = nullptr);

    void
    PublishBinlogIndexReadyLocked(
        FieldId field_id,
        bool has_raw_data,
        const std::shared_ptr<const RuntimeResourceState>& runtime = nullptr);

    void
    PublishVectorIndexFactsLocked(FieldId field_id,
                                  bool ready,
                                  bool binlog_ready,
                                  std::optional<bool> has_raw_data);

    void
    PublishFieldDroppedLocked(
        FieldId field_id,
        const std::shared_ptr<const RuntimeResourceState>& runtime = nullptr);

    void
    PublishRuntimeStateLocked(
        const std::shared_ptr<const RuntimeResourceState>& runtime);

    static std::shared_ptr<const RuntimeResourceState>
    ToConstRuntimeState(std::shared_ptr<RuntimeResourceState> runtime);

    bool
    IsSystemFieldReadyFromState(const PublishedSegmentState& state,
                                const SegmentLoadInfo* load_info) const;

    static void
    InvalidateStaleStructElementOffsets(
        const SealedFieldLayoutPtr& current_schema,
        const SealedFieldLayoutPtr& target_schema,
        RuntimeResourceState& runtime);

    static std::optional<FieldId>
    SelectStructElementOffsetsSource(
        const RuntimeResourceState& runtime,
        const SealedFieldLayout& schema,
        const SegmentLoadInfo& load_info,
        const std::string& struct_name,
        const std::unordered_set<FieldId>& newly_loaded_fields,
        const std::unordered_set<FieldId>& excluded_fields);

    static void
    BuildStructElementOffsets(
        RuntimeResourceState& runtime,
        const SealedFieldLayoutPtr& schema_snapshot,
        const SegmentLoadInfo& segment_load_info,
        const StructOffsetBuilds& builds,
        milvus::OpContext* op_ctx,
        const std::unordered_set<FieldId>& newly_loaded_fields = {},
        const std::unordered_set<FieldId>& excluded_fields = {});

    void
    RegisterStructElementOffsetsForField(const FieldMeta& field_meta,
                                         RuntimeResourceState& runtime,
                                         bool is_replace = false);

    void
    EnsureStructElementOffsetsForField(const FieldMeta& field_meta,
                                       int64_t row_count,
                                       RuntimeResourceState& runtime);

    void
    FillDefaultValueFields(const std::vector<FieldId>& field_ids,
                           const SegmentLoadInfo& segment_load_info,
                           const SealedFieldLayoutPtr& schema_snapshot,
                           RuntimeResourceState* runtime = nullptr,
                           PublishedSegmentState* staged_state = nullptr);

    void
    FillDefaultValueFields(const std::vector<FieldId>& field_ids,
                           const SegmentLoadInfo& segment_load_info,
                           const SealedFieldLayoutPtr& schema_snapshot,
                           StagedStateCommitter& committer,
                           const DefaultFieldLoadPolicies& policies);

    void
    FillDefaultValueFields(const std::vector<FieldId>& field_ids);

    // Removes one (field, indexID), keeping any sibling indexes alive.
    void
    DropIndex(const IndexKey& key,
              const SealedFieldLayoutPtr& schema_snapshot,
              RuntimeResourceState& runtime,
              PublishedSegmentState& staged_state,
              StagedStateCommitter& committer);

    void
    DropFieldData(
        const FieldId field_id,
        const SealedFieldLayoutPtr& schema_snapshot,
        RuntimeResourceState* runtime = nullptr,
        const std::shared_ptr<const PublishedSegmentState>& current = nullptr);

    void
    LoadFieldData(const LoadFieldDataInfo& load_info,
                  const SegmentLoadInfo& segment_load_info,
                  milvus::OpContext* op_ctx,
                  bool is_replace,
                  const SealedFieldLayoutPtr& schema_snapshot,
                  StagedStateCommitter& committer);

    void
    LoadFieldData(const LoadFieldDataInfo& load_info,
                  milvus::OpContext* op_ctx,
                  bool is_replace);

    void
    load_field_data_internal(const LoadFieldDataInfo& load_info,
                             const SegmentLoadInfo& segment_load_info,
                             const SealedFieldLayoutPtr& schema_snapshot,
                             milvus::OpContext* op_ctx,
                             bool is_replace,
                             StagedStateCommitter& committer);

    void
    load_column_group_data_internal(const LoadFieldDataInfo& load_info,
                                    const SegmentLoadInfo& segment_load_info,
                                    const SealedFieldLayoutPtr& schema_snapshot,
                                    milvus::OpContext* op_ctx,
                                    bool is_replace,
                                    StagedStateCommitter& committer);

    void
    LoadBatchIndexes(milvus::tracer::TraceContext& trace_ctx,
                     std::unordered_map<FieldId, std::vector<LoadIndexInfo>>&
                         field_id_to_index_info,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     milvus::OpContext* op_ctx,
                     bool is_replace,
                     StagedStateCommitter& committer);

    void
    LoadBatchFieldData(milvus::tracer::TraceContext& trace_ctx,
                       std::vector<std::pair<std::vector<FieldId>,
                                             proto::segcore::FieldBinlog>>&
                           field_binlog_to_load,
                       const SegmentLoadInfo& segment_load_info,
                       const SealedFieldLayoutPtr& schema_snapshot,
                       milvus::OpContext* op_ctx,
                       bool is_replace,
                       StagedStateCommitter& committer,
                       const BinlogLoadPolicies& policies);

    void
    InitTextLobPaths(const std::string& manifest_path,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     RuntimeResourceState* runtime);

    void
    InitTextLobPaths(const std::string& manifest_path,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     StagedStateCommitter& committer);

    void
    SynthesizeExternalSystemFields(const SegmentLoadInfo& segment_load_info,
                                   const SealedFieldLayoutPtr& schema_snapshot,
                                   RuntimeResourceState* runtime);

    void
    SynthesizeExternalSystemFields(RuntimeResourceState* runtime);

    // Loads eager and lazy column group projections in one parallel batch.
    void
    LoadColumnGroups(
        const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const std::vector<ColumnGroupLoadAction>& eager_cg_field_ids,
        const std::vector<ColumnGroupLoadAction>& lazy_cg_field_ids,
        const std::vector<VortexColumnGroupLocalFormat>& local_formats,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        milvus::OpContext* op_ctx,
        bool is_replace,
        StagedStateCommitter& committer);

    // Load external collection column groups from staged segment load info.
    void
    LoadColumnGroups(const SegmentLoadInfo& segment_load_info,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     milvus::OpContext* op_ctx,
                     bool is_replace,
                     StagedStateCommitter& committer,
                     const LoadDiff& diff);

    void
    LoadColumnGroup(
        const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        milvus::OpContext* op_ctx,
        bool is_replace,
        StagedStateCommitter& committer,
        bool enable_async_load,
        ManifestLoadTask task);

    void
    LoadVortexColumnGroup(
        const std::shared_ptr<milvus_storage::api::ColumnGroup>& column_group,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const ManifestLoadTask& task,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        milvus::OpContext* op_ctx,
        bool is_replace,
        StagedStateCommitter& committer);

    void
    LoadBatchTextIndexes(milvus::OpContext* op_ctx,
                         std::unordered_map<FieldId, PreparedTextIndexLoad>&
                             text_indexes_to_load,
                         const SealedFieldLayoutPtr& schema_snapshot,
                         const SegmentLoadInfo& segment_load_info,
                         StagedStateCommitter& committer);

    void
    CreateTextIndexWithSchema(FieldId field_id,
                              const SealedFieldLayoutPtr& schema_snapshot,
                              const TextIndexBuildInfo& build,
                              milvus::OpContext* op_ctx = nullptr,
                              bool publish_marker = true,
                              RuntimeResourceState* runtime = nullptr);

    void
    CreateTextIndexWithSchema(FieldId field_id,
                              const SealedFieldLayoutPtr& schema_snapshot,
                              const TextIndexBuildInfo& build,
                              milvus::OpContext* op_ctx,
                              StagedStateCommitter& committer);

    class ScopedTextIndexBuildGuard {
     public:
        ScopedTextIndexBuildGuard(ChunkedSegmentSealedImpl& segment,
                                  FieldId field_id)
            : segment_(segment), field_id_(field_id) {
        }

        void
        Register();

        void
        Commit();

        ~ScopedTextIndexBuildGuard();

     private:
        ChunkedSegmentSealedImpl& segment_;
        FieldId field_id_;
        bool registered_{false};
        bool committed_{false};
    };

    std::shared_ptr<IndexInventory::Entry>
    BuildTextIndexFromFiles(milvus::OpContext* op_ctx,
                            const PreparedTextIndexLoad& action,
                            const SegmentLoadInfo& segment_load_info);

    void
    RecordTextIndexCreated(SegmentLoadInfo& segment_load_info,
                           FieldId field_id);

    void
    StageLoadDiff(milvus::OpContext* op_ctx,
                  SegmentLoadInfo& segment_load_info,
                  LoadDiff& load_diff,
                  const SealedFieldLayoutPtr& schema_snapshot,
                  StagedStateCommitter& committer,
                  milvus::monitor::SegmentLoadTiming* timing = nullptr);

    void
    ExecuteLoadDiff(milvus::OpContext* op_ctx,
                    SegmentLoadInfo& load_info,
                    LoadDiff& diff,
                    const SealedFieldLayoutPtr& fields,
                    StagedStateCommitter& committer,
                    milvus::monitor::SegmentLoadTiming* timing = nullptr);

    void
    FinalizeLoadDiff(milvus::OpContext* op_ctx,
                     SegmentLoadInfo& segment_load_info,
                     LoadDiff& load_diff,
                     const SealedFieldLayoutPtr& schema_snapshot,
                     StagedStateCommitter& committer);

    void
    ApplyLoadDiff(milvus::OpContext* op_ctx,
                  SegmentLoadInfo& segment_load_info,
                  LoadDiff& load_diff,
                  const SealedFieldLayoutPtr& schema_snapshot,
                  milvus::monitor::SegmentLoadTiming* timing = nullptr);

    using FieldWarmups = std::unordered_map<FieldId, std::string>;
    void
    PrepareExternalColumnGroups(const SegmentLoadInfo& info,
                                const SealedFieldLayoutPtr& fields,
                                const LoadDiffInputState& existing,
                                const storage::MmapConfig& config,
                                LoadDiff& diff) const;

    // External projections resolve storage settings only after retention.
    FieldLoadPolicy
    PrepareFieldLoadPolicy(
        const std::vector<FieldId>& ids,
        const SegmentLoadInfo& info,
        const SealedFieldLayoutPtr& fields,
        const storage::MmapConfig& config,
        bool eager,
        bool vortex = false,
        const std::string& warmup_override = {},
        const FieldWarmups* external_warmups = nullptr) const;

    void
    PrepareLoadActions(const SegmentLoadInfo& info,
                       LoadDiff& diff,
                       const SealedFieldLayoutPtr& fields,
                       const LoadDiffInputState& existing,
                       const PublishedSegmentState* prior,
                       milvus::OpContext* op_ctx) const;

    void
    PrepareNativeColumnGroups(const SegmentLoadInfo& info,
                              LoadDiff& diff,
                              const SealedFieldLayoutPtr& fields,
                              const LoadDiffInputState& existing) const;

    void
    PrepareColumnGroupPolicies(const SegmentLoadInfo& info,
                               LoadDiff& diff,
                               const SealedFieldLayoutPtr& fields,
                               const storage::MmapConfig& config,
                               const LoadDiffInputState& existing,
                               const PublishedSegmentState* prior,
                               milvus::OpContext* op_ctx) const;

    void
    Reopen(milvus::OpContext* op_ctx, SealedFieldLayoutPtr sch);

    void
    ReopenSchemaLocked(milvus::OpContext* op_ctx,
                       SealedFieldLayoutPtr sch,
                       PublishMode publish_mode);

    void
    BindRawColumnGroup(
        const std::shared_ptr<ChunkedColumnGroup>& group,
        const std::vector<FieldId>& field_ids,
        const std::unordered_map<FieldId, FieldMeta>& field_metas,
        size_t num_rows,
        bool enable_mmap,
        const std::string& timestamp_warmup,
        const SegmentLoadInfo& segment_load_info,
        const SealedFieldLayoutPtr& schema_snapshot,
        milvus::OpContext* op_ctx,
        bool is_replace,
        StagedStateCommitter& committer);

    struct FieldBinding {
        const FieldMeta& meta;
        std::shared_ptr<ColumnInterface> column;
        std::shared_ptr<milvus::exec::SimpleGeometryCache> geometry_cache{};
    };

    void
    load_field_data_common(std::span<FieldBinding> bindings,
                           size_t num_rows,
                           bool enable_mmap,
                           const SegmentLoadInfo& segment_load_info,
                           const SealedFieldLayoutPtr& schema_snapshot,
                           milvus::OpContext* op_ctx,
                           bool is_replace,
                           StagedStateCommitter& committer);

    // Pure function of the published runtime state: never touches this.
    // Static so callers that already hold a snapshot (SealedReadSnapshot,
    // bulk_subscript_from_state) can look a column up without a fresh capture.
    static std::shared_ptr<ColumnInterface>
    get_column(const std::shared_ptr<const RuntimeResourceState>& runtime,
               FieldId field_id) {
        if (runtime == nullptr) {
            return nullptr;
        }
        auto it = runtime->fields.find(field_id);
        if (it != runtime->fields.end()) {
            return it->second;
        }
        return nullptr;
    }

    // Zero-refcount borrowed twin of get_column for the per-chunk hot loop.
    // Returns a pointer owned by the published runtime state; callers must not
    // retain it past the request (same rule as
    // SegmentReadSnapshot::GetColumn).
    static const ColumnInterface*
    BorrowColumn(const std::shared_ptr<const RuntimeResourceState>& runtime,
                 FieldId field_id) {
        if (runtime == nullptr) {
            return nullptr;
        }
        auto it = runtime->fields.find(field_id);
        return it == runtime->fields.end() ? nullptr : it->second.get();
    }

    std::shared_ptr<ColumnInterface>
    get_column(FieldId field_id) const {
        return get_column(CaptureRuntimeResourceState(), field_id);
    }

    PinWrapper<const storagev2translator::TimestampIndexCell*>
    PinTimestampIndex(milvus::OpContext* op_ctx) const;

    PinWrapper<const storagev2translator::TimestampIndexCell*>
    PinTimestampIndex(
        const std::shared_ptr<const RuntimeResourceState>& runtime,
        milvus::OpContext* op_ctx) const;

    Timestamp
    ReadTimestamp(int64_t offset,
                  const std::shared_ptr<const RuntimeResourceState>& runtime,
                  std::optional<Timestamp> effective_commit_ts) const;

    PinWrapper<const storagev2translator::PkIndexCell*>
    PinPkIndex(const std::shared_ptr<const RuntimeResourceState>& runtime,
               milvus::OpContext* op_ctx) const;

    void
    init_storage_v2_timestamp_index(const std::shared_ptr<ChunkStorage>& column,
                                    size_t num_rows,
                                    const std::string& warmup_policy = "");

    std::shared_ptr<CacheSlot<storagev2translator::PkIndexCell>>
    BuildPkIndexSlot(const std::shared_ptr<ColumnInterface>& column,
                     DataType data_type,
                     bool eager,
                     const std::string& warmup,
                     milvus::OpContext* op_ctx) const;

    // PK lookup index (design 20261119): a scalar index registered on the PK
    // field serves point/range lookups for physically-unsorted segments.
    // DataSorted segments never register one (LoadScalarIndex skips the PK
    // field), so the two access paths are exclusive at query time.
    bool
    HasPkIndex(
        const std::shared_ptr<const RuntimeResourceState>& runtime) const;

    // Opens a request reader for the PK lookup index; the caller must keep it
    // alive while borrowing interfaces from it. Returns null when no scalar
    // PK index is registered.
    index::IIndexReaderBasePtr
    CreatePkIndexReader(
        milvus::OpContext* op_ctx,
        const std::shared_ptr<const RuntimeResourceState>& runtime,
        int64_t* selected_id = nullptr) const;

    // STL_SORT scalar-index operators for PK lookups (design 20261119).
    // Reader bitmaps live in the segment's row domain; OR only after a size
    // match, otherwise the caller falls back to the lazy pk2offset path.
    // The IPkLookupReader parameter enforces at compile time that only the
    // DataCoord-declared PK lookup index reaches these paths.
    template <typename PK>
    bool
    SearchPksViaIndex(const index::IPkLookupReader<PK>* reader,
                      const std::vector<PK>& values,
                      BitsetTypeView& bitset) const {
        auto bitmap = reader->In(values.size(), values.data());
        if (bitmap.size() != bitset.size()) {
            return false;
        }
        bitset |= bitmap;
        return true;
    }

    template <typename PK>
    bool
    SearchPkRangeViaIndex(const index::IPkLookupReader<PK>* reader,
                          const PK& value,
                          index::CompareOp op,
                          BitsetTypeView& bitset) const {
        auto bitmap = reader->Range(value, op);
        if (bitmap.size() != bitset.size()) {
            return false;
        }
        bitset |= bitmap;
        return true;
    }

    template <typename PK>
    bool
    SearchPkBinaryRangeViaIndex(const index::IPkLookupReader<PK>* reader,
                                const PK& lo,
                                bool lo_inc,
                                const PK& hi,
                                bool hi_inc,
                                BitsetTypeView& bitset) const {
        auto bitmap = reader->Range(lo, lo_inc, hi, hi_inc);
        if (bitmap.size() != bitset.size()) {
            return false;
        }
        bitset |= bitmap;
        return true;
    }

 private:
    ChunkedSegmentSealedImpl(
        const ChunkedSegmentSealedImpl& source,
        std::shared_ptr<const PublishedSegmentState> state);

    // Private read-state forks can prepare an exact schema independently of
    // the source segment's monotonic WAL/schema progression.
    bool read_state_fork_ = false;

    // deleted pks
    std::shared_ptr<DeletedRecord<true>> deleted_record_;

    LoadFieldDataInfo field_data_info_;

    // Reader-visible published segment state. Readers MUST use atomic_load to
    // capture a single consistent snapshot per call. Published snapshots are
    // immutable; writers clone, mutate, normalize, then atomic_store a fully
    // built next state.
    std::shared_ptr<const PublishedSegmentState> published_state_;

    // Serializes all published_state_ writers so reopen/load/runtime-marker
    // copy-on-write publications never interleave. Does NOT block readers —
    // reader paths access published_state_ via atomic_load.
    // Lock order: reopen_mutex_ → mutex_ (outer → inner) only. Never inverse,
    // and reader paths that take mutex_ must not take reopen_mutex_.
    std::mutex reopen_mutex_;

    // Cross-thread request leases block online publication while a sealed
    // SearchResult remains alive. Growing segments do not use this gate.
    mutable SegmentReadGate operation_gate_;

    storage::MmapChunkDescriptorPtr mmap_descriptor_ = nullptr;
    int64_t id_;
    // Stable physical PK identity. Transform replay must remain usable after
    // the collection that prepared this segment has been released.
    const FieldId primary_key_field_id_;
    const DataType primary_key_type_;
    // commit_ts_ remains the writer-side source of truth for load-time data
    // preparation; published readers consume the value through
    // PublishedSegmentState.
    uint64_t commit_ts_{0};

    std::unordered_set<FieldId> pending_text_index_fields_;

    // only useful in binlog
    SegcoreConfig segcore_config_;

    // whether the segment is sorted by the pk
    // 1. will skip index loading for primary key field
    bool is_sorted_by_pk_ = false;

    // Query-time reader calls remain non-thread-safe and must be serialized.
    // The reader object itself now lives in RuntimeResourceState snapshots so
    // reopen/load can stage a replacement reader without exposing it early.
    std::shared_ptr<std::mutex> reader_mutex_ = std::make_shared<std::mutex>();

#ifdef MILVUS_UNIT_TEST
 public:
    // Native fixtures can supply either their logical schema or an already
    // compiled physical layout. Neither adapter retains the logical owner.
    struct TestFieldLayout : SealedFieldLayoutPtr {
        TestFieldLayout(const SchemaPtr& schema)
            : SealedFieldLayoutPtr(std::make_shared<const SealedFieldLayout>(
                  schema, LoadScope::FromLegacySchema(*schema))) {
        }
        TestFieldLayout(const SealedFieldLayoutPtr& fields)
            : SealedFieldLayoutPtr(fields) {
        }
    };

    void
    TestLoadBatchIndexes(
        std::unordered_map<FieldId, std::vector<LoadIndexInfo>>& indexes,
        milvus::OpContext* op_ctx = nullptr,
        bool is_replace = false) {
        std::lock_guard<std::mutex> guard(reopen_mutex_);
        auto current = CapturePublishedState();
        auto runtime = CloneRuntimeResourceState(current->runtime);
        auto staged = ClonePublishedState(current);
        staged->runtime = runtime;
        StagedStateCommitter committer(
            *this, current, runtime.get(), staged.get());
        milvus::tracer::TraceContext trace_ctx{};
        LoadBatchIndexes(
            trace_ctx, indexes, current->fields, op_ctx, is_replace, committer);
        auto delta = MakeStateDelta(current->fields,
                                    current->load_info,
                                    ToConstRuntimeState(std::move(runtime)),
                                    current->commit_ts);
        delta.published_index_ready_bitset =
            staged->published_index_ready_bitset.clone();
        delta.published_binlog_index_ready_bitset =
            staged->published_binlog_index_ready_bitset.clone();
        delta.published_index_has_raw_data =
            staged->published_index_has_raw_data;
        committer.Publish(delta);
    }

    void
    TestLoadTextIndexFromFiles(const PreparedTextIndexLoad& action,
                               milvus::OpContext* op_ctx = nullptr) {
        std::lock_guard<std::mutex> guard(reopen_mutex_);
        auto current = CapturePublishedState();
        auto runtime = CloneRuntimeResourceState(current->runtime);
        auto staged = ClonePublishedState(current);
        staged->runtime = runtime;
        StagedStateCommitter committer(
            *this, current, runtime.get(), staged.get());
        std::unordered_map<FieldId, PreparedTextIndexLoad> indexes{
            {FieldId(action.info->fieldid()), action}};
        LoadBatchTextIndexes(
            op_ctx, indexes, current->fields, *current->load_info, committer);
        auto delta = MakeStateDelta(current->fields,
                                    current->load_info,
                                    ToConstRuntimeState(std::move(runtime)),
                                    current->commit_ts);
        committer.Publish(delta);
    }

    // Test-only: inject a mock Reader for unit testing take() paths.
    void
    SetReaderForTesting(std::unique_ptr<milvus_storage::api::Reader> r) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        auto runtime = CloneMutableRuntimeResourceState();
        runtime->reader =
            std::shared_ptr<milvus_storage::api::Reader>(std::move(r));
        PublishRuntimeStateLocked(ToConstRuntimeState(std::move(runtime)));
    }

    // Wrappers for protected methods to enable direct unit testing.
    void
    TestFillTargetEntry(const query::Plan* plan, SearchResult& results) const {
        FillTargetEntry(plan, results);
    }

    bool
    TestFieldAccessible(FieldId field_id) const {
        return FieldAccessible(field_id);
    }

    std::shared_ptr<const IStructElementOffsets>
    TestGetStructElementOffsets(FieldId field_id) const {
        return GetStructElementOffsets(field_id);
    }

    std::shared_ptr<const SegmentLoadInfo>
    TestGetLoadInfoSnapshot() const {
        return CapturePublishedState()->load_info;
    }

    SchemaPtr
    TestGetSchemaSnapshot() const {
        return CapturePublishedState()->fields->MakePhysicalSchema();
    }

    // Runs the check that rejects building struct offsets for a segment whose
    // stored sub-fields of the struct were all dropped.
    static void
    TestCheckStructProviderNotDropped(const SealedFieldLayout& schema,
                                      const SegmentLoadInfo& load_info,
                                      const std::string& struct_name) {
        CheckStructProviderNotDropped(schema, load_info, struct_name, 0);
    }

    // Holds the shared side of mutex_, as Search and Retrieve do.
    std::shared_lock<std::shared_mutex>
    TestAcquireSharedLock() const {
        return std::shared_lock<std::shared_mutex>(mutex_);
    }

    bool
    TestReadGateWriterPending() const {
        return operation_gate_.WriterPending();
    }

    std::shared_ptr<const PublishedSegmentState>
    TestGetPublishedStateSnapshot() const {
        return CapturePublishedState();
    }

    std::string
    TestResolveFieldDataWarmupPolicy(
        FieldId field_id,
        const SegmentLoadInfo& segment_load_info,
        const TestFieldLayout& schema_snapshot,
        const std::string& explicit_warmup_policy = "") const {
        return resolve_field_data_warmup_policy(field_id,
                                                segment_load_info,
                                                schema_snapshot,
                                                explicit_warmup_policy);
    }

    std::shared_ptr<ColumnInterface>
    TestStageLoadColumnGroupWithReader(
        const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        int64_t index,
        const std::vector<FieldId>& field_ids,
        const SegmentLoadInfo& segment_load_info,
        const TestFieldLayout& schema_snapshot,
        std::shared_ptr<milvus_storage::api::Reader> reader) {
        return TestStageLoadColumnGroupsWithReader(
                   column_groups,
                   properties,
                   {{static_cast<int>(index), field_ids}},
                   /*lazy_cg_field_ids=*/{},
                   segment_load_info,
                   schema_snapshot,
                   std::move(reader))
            .front();
    }

    // Returns eager columns first, then lazy columns, in input order.
    std::vector<std::shared_ptr<ColumnInterface>>
    TestStageLoadColumnGroupsWithReader(
        const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        std::vector<ColumnGroupLoadAction> eager_cg_field_ids,
        std::vector<ColumnGroupLoadAction> lazy_cg_field_ids,
        const SegmentLoadInfo& segment_load_info,
        const TestFieldLayout& schema_snapshot,
        std::shared_ptr<milvus_storage::api::Reader> reader) {
        auto current = CapturePublishedState();
        std::unordered_set<FieldId> loaded_fields;
        for (const auto* groups : {&eager_cg_field_ids, &lazy_cg_field_ids}) {
            for (const auto& action : *groups) {
                loaded_fields.insert(action.field_ids.begin(),
                                     action.field_ids.end());
            }
        }
        const auto interim_indexes =
            PlanDirectInterimIndexes(*current, schema_snapshot, loaded_fields);
        auto runtime = CloneMutableRuntimeResourceState();
        runtime->reader = std::move(reader);

        auto staged = ClonePublishedState(current);
        staged->fields = schema_snapshot;
        staged->load_info =
            std::make_shared<const SegmentLoadInfo>(segment_load_info);
        staged->runtime = ToConstRuntimeState(runtime);
        staged->commit_ts = current->commit_ts;
        NormalizePublishedState(*staged);

        StagedStateCommitter committer(
            *this, current, runtime.get(), staged.get());
        LoadDiff diff;
        diff.column_groups_to_load = std::move(eager_cg_field_ids);
        diff.column_groups_to_lazyload = std::move(lazy_cg_field_ids);
        diff.column_group_formats = ResolveVortexColumnGroupLocalFormats(
            column_groups, schema_snapshot);
        PrepareColumnGroupPolicies(
            segment_load_info,
            diff,
            schema_snapshot,
            storage::MmapManager::GetInstance().GetMmapConfig(),
            {},
            nullptr,
            nullptr);
        LoadColumnGroups(column_groups,
                         properties,
                         diff.column_groups_to_load,
                         diff.column_groups_to_lazyload,
                         diff.column_group_formats,
                         segment_load_info,
                         schema_snapshot,
                         nullptr,
                         false,
                         committer);

        BuildInterimIndexes(
            interim_indexes, schema_snapshot, nullptr, committer);
        std::vector<std::shared_ptr<ColumnInterface>> columns;
        for (const auto* cg_field_ids :
             {&diff.column_groups_to_load, &diff.column_groups_to_lazyload}) {
            for (const auto& action : *cg_field_ids) {
                for (const auto& field_id : action.field_ids) {
                    auto it = runtime->fields.find(field_id);
                    AssertInfo(it != runtime->fields.end(),
                               "test field {} was not loaded",
                               field_id.get());
                    columns.push_back(it->second);
                }
            }
        }
        return columns;
    }

    VortexColumnGroupLocalFormat
    TestResolveVortexColumnGroupLocalFormat(
        const std::shared_ptr<milvus_storage::api::ColumnGroup>& column_group,
        const TestFieldLayout& schema_snapshot) const {
        return ResolveVortexColumnGroupLocalFormats(
                   std::make_shared<milvus_storage::api::ColumnGroups>(
                       milvus_storage::api::ColumnGroups{column_group}),
                   schema_snapshot)
            .front();
    }

    LoadDiff
    TestPrepareLoadActions(const SegmentLoadInfo& info,
                           LoadDiff& diff,
                           const TestFieldLayout& fields,
                           const LoadDiffInputState& existing = {}) const {
        auto prepared = diff;
        PrepareLoadActions(info, prepared, fields, existing, nullptr, nullptr);
        return prepared;
    }

    std::vector<VortexColumnGroupLocalFormat>
    TestResolveVortexColumnGroupLocalFormats(
        const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
        const TestFieldLayout& schema_snapshot) const {
        return ResolveVortexColumnGroupLocalFormats(column_groups,
                                                    schema_snapshot);
    }

    void
    TestPublishRuntimeResourceState(
        std::shared_ptr<RuntimeResourceState> runtime) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        PublishRuntimeStateLocked(ToConstRuntimeState(std::move(runtime)));
    }

    void
    TestPublishSystemFieldState() {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        PublishSystemFieldStateLocked();
    }

    std::shared_ptr<PublishedSegmentState>
    TestBuildNextPublishedState(
        const std::shared_ptr<const PublishedSegmentState>& current,
        const StateDelta& delta) const {
        return BuildNextPublishedState(current, delta);
    }

    std::shared_ptr<RuntimeResourceState>
    TestCloneMutableRuntimeResourceState() const {
        return CloneMutableRuntimeResourceState();
    }

    std::shared_ptr<const RuntimeResourceState>
    TestFreezeRuntimeResourceState(
        std::shared_ptr<RuntimeResourceState> runtime) const {
        return ToConstRuntimeState(std::move(runtime));
    }

    // Exercise the snapshot copy rather than just wrapping the existing state.
    static std::shared_ptr<const RuntimeResourceState>
    TestFreezeRuntimeResourceStateCopy(const RuntimeResourceState& current) {
        return FreezeRuntimeResourceState(current);
    }

    void
    TestLoadIndex(LoadIndexInfo& info,
                  bool is_replace,
                  RuntimeResourceState* runtime) {
        LoadIndex(info, is_replace, runtime);
    }

    void
    TestLoadIndex(LoadIndexInfo& info,
                  bool is_replace,
                  const TestFieldLayout& schema_snapshot,
                  RuntimeResourceState* runtime,
                  PublishedSegmentState* staged_state,
                  StagedStateCommitter* committer = nullptr) {
        LoadIndex(info,
                  schema_snapshot,
                  is_replace,
                  runtime,
                  staged_state,
                  committer);
    }

    template <typename Verifier>
    void
    TestStageLoadIndexThenPublish(
        LoadIndexInfo& info,
        bool is_replace,
        const TestFieldLayout& schema_snapshot,
        std::shared_ptr<RuntimeResourceState> runtime,
        PublishedSegmentState* staged_state,
        const std::shared_ptr<const PublishedSegmentState>& current,
        StateDelta& final_delta,
        Verifier&& verifier) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        StagedStateCommitter committer(
            *this, current, runtime.get(), staged_state);
        committer.Commit([&](RuntimeResourceState& staged_runtime,
                             PublishedSegmentState& staged) {
            LoadIndex(info,
                      schema_snapshot,
                      is_replace,
                      &staged_runtime,
                      &staged,
                      &committer);
        });
        verifier();
        final_delta.runtime = ToConstRuntimeState(std::move(runtime));
        final_delta.published_index_ready_bitset =
            staged_state->published_index_ready_bitset.clone();
        final_delta.published_binlog_index_ready_bitset =
            staged_state->published_binlog_index_ready_bitset.clone();
        final_delta.published_index_has_raw_data =
            staged_state->published_index_has_raw_data;
        committer.Publish(final_delta);
    }

    template <typename Verifier>
    void
    TestStageLoadFieldDataThenPublish(
        FieldId field_id,
        const std::shared_ptr<ColumnInterface>& column,
        size_t num_rows,
        DataType data_type,
        const TestFieldLayout& schema_snapshot,
        std::shared_ptr<RuntimeResourceState> runtime,
        PublishedSegmentState* staged_state,
        const std::shared_ptr<const PublishedSegmentState>& current,
        StateDelta& final_delta,
        Verifier&& verifier) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        const auto interim_indexes =
            PlanDirectInterimIndexes(*current, schema_snapshot, {field_id});
        StagedStateCommitter committer(
            *this, current, runtime.get(), staged_state);
        FieldBinding binding{(*schema_snapshot)[field_id], column};
        Assert(binding.meta.get_data_type() == data_type);
        load_field_data_common({&binding, 1},
                               num_rows,
                               /*enable_mmap=*/false,
                               *current->load_info,
                               schema_snapshot,
                               nullptr,
                               /*is_replace=*/true,
                               committer);
        BuildInterimIndexes(
            interim_indexes, schema_snapshot, nullptr, committer);
        verifier();
        final_delta.runtime = ToConstRuntimeState(std::move(runtime));
        committer.Publish(final_delta);
    }

    bool
    TestGenerateInterimIndex(FieldId field_id,
                             int64_t num_rows,
                             const std::shared_ptr<ChunkStorage>& loaded_column,
                             milvus::OpContext* op_ctx = nullptr) {
        auto current = CapturePublishedState();
        auto layout = current->fields;
        if (RuntimeVectorIndexReady(current->runtime.get(), field_id) ||
            PlanDirectInterimIndexes(*current, layout, {field_id}).empty()) {
            return false;
        }
        return generate_interim_index((*layout)[field_id],
                                      layout,
                                      num_rows,
                                      loaded_column,
                                      op_ctx,
                                      nullptr);
    }

    bool
    TestVectorIndexReady(FieldId field_id) const {
        auto runtime = CaptureRuntimeResourceState();
        return RuntimeVectorIndexReady(runtime.get(), field_id);
    }

    void
    TestPublishVectorIndexFacts(FieldId field_id,
                                bool ready,
                                bool binlog_ready,
                                std::optional<bool> has_raw_data) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        PublishVectorIndexFactsLocked(
            field_id, ready, binlog_ready, has_raw_data);
    }

    void
    TestDropFieldFromState(PublishedSegmentState& state,
                           FieldId field_id) const {
        DropFieldFromState(state, field_id);
    }

    void
    TestDropIndexFromState(PublishedSegmentState& state,
                           FieldId field_id) const {
        DropIndexFromState(state, field_id);
    }

    bool
    TestTryTakeForSearch(const query::Plan* plan,
                         const int64_t* seg_offsets,
                         int64_t size,
                         SearchResult& results) const {
        return TryTakeForSearch(plan, seg_offsets, size, results);
    }

    void
    SetUseTakeForOutputForTesting(bool val) {
        SetUseTakeForOutputForTestingImpl(val);
    }

    void
    SetTextLobPathForTesting(FieldId field_id, std::string lob_base_path) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        auto current = CapturePublishedState();
        auto next = ClonePublishedState(current);
        auto runtime = CloneRuntimeResourceState(current->runtime);
        runtime->text_lob_paths[field_id] = std::move(lob_base_path);
        next->runtime = ToConstRuntimeState(std::move(runtime));
        PublishStateOnline(std::move(next));
    }

    void
    SetJsonStatsForTesting(
        FieldId field_id,
        std::shared_ptr<cachinglayer::CacheSlot<index::JsonKeyStats>> stats) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        auto current = CapturePublishedState();
        auto next = ClonePublishedState(current);
        auto runtime = CloneRuntimeResourceState(current->runtime);
        runtime->json_stats[field_id] = std::move(stats);
        next->runtime = ToConstRuntimeState(std::move(runtime));
        NormalizePublishedState(*next);
        PublishStateOnline(std::move(next));
    }

    std::shared_ptr<const SegmentLoadInfo>
    TestGetSegmentLoadInfo() {
        return CapturePublishedState()->load_info;
    }

    void
    TestRecordTextIndexCreated(FieldId field_id) {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        MutatePublishedStateLocked([&](PublishedSegmentState& state) {
            state.load_info =
                CloneLoadInfoWithTextIndexCreated(state.load_info, field_id);
            state.use_take_for_output = state.load_info != nullptr &&
                                        state.load_info->GetUseTakeForOutput();
            ClearFieldBitsForAbsentLoadInfo(state);
            SetSystemFieldReadyInState(state, state.load_info.get());
        });
    }

    bool
    TestHasPendingTextIndex(FieldId field_id) const {
        return pending_text_index_fields_.count(field_id) > 0;
    }

    void
    TestRegisterPendingTextIndex(FieldId field_id) {
        ScopedTextIndexBuildGuard guard(*this, field_id);
        guard.Register();
    }

    void
    TestCreateTextIndexWithSchema(FieldId field_id,
                                  const TestFieldLayout& schema_snapshot,
                                  milvus::OpContext* op_ctx = nullptr,
                                  bool publish_marker = true,
                                  RuntimeResourceState* runtime = nullptr) {
        CreateTextIndexWithSchema(
            field_id,
            schema_snapshot,
            TextIndexBuildInfo::Prepare(*schema_snapshot, field_id),
            op_ctx,
            publish_marker,
            runtime);
    }

    void
    TestClearPublishedState() {
        std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
        ClearPublishedStateLocked();
    }

    void
    TestSynthesizeExternalSystemFields(const SegmentLoadInfo& segment_load_info,
                                       const TestFieldLayout& schema_snapshot,
                                       RuntimeResourceState* runtime) {
        SynthesizeExternalSystemFields(
            segment_load_info, schema_snapshot, runtime);
    }

    void
    TestSynthesizeExternalSystemFields(RuntimeResourceState* runtime) {
        SynthesizeExternalSystemFields(runtime);
    }
#endif
};

inline SegmentSealedUPtr
CreateSealedSegment(
    SchemaPtr schema,
    IndexMetaPtr index_meta = empty_index_meta,
    int64_t segment_id = 0,
    const SegcoreConfig& segcore_config = SegcoreConfig::default_config(),
    bool is_sorted_by_pk = false) {
    return std::make_unique<ChunkedSegmentSealedImpl>(
        std::make_shared<const SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema)),
        index_meta,
        segcore_config,
        segment_id,
        is_sorted_by_pk);
}

struct LoadedGroupChunkMetadata {
    std::vector<milvus_storage::RowGroupMetadataVector> row_group_meta_list;
    storagev2translator::SkipMetricsByField skip_metrics_by_field;
};

LoadedGroupChunkMetadata
LoadGroupChunkMetadata(
    const std::vector<std::string>& insert_files,
    const std::vector<std::pair<FieldId, DataType>>& fields_for_stats,
    const std::string& debug_key);

}  // namespace milvus::segcore
