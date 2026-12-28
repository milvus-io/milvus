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

#ifndef MILVUS_SEGCORE_SEGMENT_INTERFACE_H_
#define MILVUS_SEGCORE_SEGMENT_INTERFACE_H_

#include <simdjson.h>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <numeric>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "boost/container/detail/std_fwd.hpp"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Utils.h"
#include "common/Array.h"
#include "common/StructElementOffsets.h"
#include "common/BitsetView.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/Geometry.h"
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
#include "exec/expression/ExprCacheGeneration.h"
#include "common/VectorArray.h"
#include "common/protobuf_utils.h"
#include "common/type_c.h"
#include "folly/CancellationToken.h"
#include "folly/FBVector.h"
#include "geos_c.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/SkipIndex.h"
#include "segcore/indexing/FieldIndexCapability.h"
#include "mmap/ColumnInterface.h"
#include "pb/plan.pb.h"
#include "query/PlanImpl.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/InsertRecord.h"

namespace milvus::proto::segcore {
class RetrieveResults;
class SegmentLoadInfo;
}  // namespace milvus::proto::segcore

namespace milvus::exec {
class SimpleGeometryCache;
}

namespace milvus::index {
class JsonKeyStats;
}

namespace milvus::segcore {

using namespace milvus::cachinglayer;

struct SegmentStats {
    // we stat the memory size used by the segment,
    // including the insert data and delete data.
    std::atomic<size_t> mem_size{};
};

// Monotonic source for SegmentInternalInterface::segment_instance_uid().
// Starts at 1 so 0 can never collide with a live instance.
inline uint64_t
NextSegmentInstanceUid() {
    static std::atomic<uint64_t> counter{0};
    return counter.fetch_add(1, std::memory_order_relaxed) + 1;
}

// Request-scoped read snapshot for sealed segments. Captured exactly once per
// search/retrieve request while the request read lease is held; it reads the
// immutable published state without locks or per-chunk re-capture. Growing
// segments and non-pinned paths return nullptr and fall back to per-call
// segment access with identical semantics.
class SegmentReadSnapshot {
 public:
    virtual ~SegmentReadSnapshot() = default;

    // Choose the data source and open it against this same generation.
    // The returned metadata is borrowed for the lifetime of this snapshot.
    virtual bool
    HasIndex(FieldId field_id) const = 0;

    virtual std::vector<IndexRegistration>
    IndexRegistrations(FieldId field_id) const = 0;

    virtual std::vector<
        std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const = 0;

    virtual const FieldMeta&
    GetFieldMeta(FieldId field_id) const = 0;

    virtual bool
    IsPrimaryField(FieldId field_id) const = 0;

    virtual bool
    HasPkIndex() const = 0;

    virtual bool
    HasFieldData(FieldId field_id) const = 0;

    virtual FieldIndexCapability
    ResolveIndexCapability(OpContext* op_ctx,
                           FieldId field_id,
                           CapabilityResolveOption option = {}) const = 0;

    virtual index::IIndexReaderBasePtr
    CreateIndexReader(OpContext* op_ctx, const IndexKey& key) const = 0;

    virtual exec::ExprCacheGenerationPtr
    GetExprCacheGeneration() const {
        return nullptr;
    }

    virtual int64_t
    get_row_count() const = 0;

    virtual std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId field_id) const = 0;

    // Column-only accessor for a logical read. Returns a borrowed
    // column pointer owned by the published state; callers must not retain it
    // past the request. Default implementation routes through
    // GetDataScanResources so test snapshots that only override the pair
    // accessor keep working; sealed snapshots override this with a zero
    // ref-count lookup.
    virtual const ColumnInterface*
    GetColumn(FieldId field_id) const {
        return GetDataScanResources(field_id).first.get();
    }

    // Returns nullptr when this field has no struct mapping in the captured
    // state. Consumers that require element-to-row conversion must check it.
    virtual std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId field_id) const = 0;
};

using SegmentReadSnapshotPtr = std::shared_ptr<const SegmentReadSnapshot>;

// common interface of SegmentSealed and SegmentGrowing used by C API
class SegmentInterface {
 public:
    virtual ~SegmentInterface() = default;

    virtual void
    FillPrimaryKeys(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const = 0;

    virtual void
    FillTargetEntry(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const = 0;

    virtual bool
    Contain(const PkType& pk, milvus::OpContext* op_ctx = nullptr) const = 0;

    virtual std::unique_ptr<SearchResult>
    Search(const query::Plan* Plan,
           const query::PlaceholderGroup* placeholder_group,
           Timestamp timestamp,
           const folly::CancellationToken& cancel_token,
           int32_t consistency_level,
           Timestamp collection_ttl,
           int64_t entity_ttl_physical_time_us = 0,
           bool filter_only = false,
           bool enable_expr_cache = false,
           milvus::tracer::SpanPtr trace_span = nullptr,
           const tracer::TraceContext* trace_ctx = nullptr) const = 0;

    // Only used for test
    std::unique_ptr<SearchResult>
    Search(const query::Plan* Plan,
           const query::PlaceholderGroup* placeholder_group,
           Timestamp timestamp) const {
        return Search(Plan,
                      placeholder_group,
                      timestamp,
                      folly::CancellationToken(),
                      0,
                      0,
                      0,
                      false,
                      false);
    }

    virtual std::unique_ptr<proto::segcore::RetrieveResults>
    Retrieve(tracer::TraceContext* trace_ctx,
             const query::RetrievePlan* Plan,
             Timestamp timestamp,
             int64_t limit_size,
             bool ignore_non_pk,
             const folly::CancellationToken& cancel_token,
             int32_t consistency_level,
             Timestamp collection_ttl,
             int64_t entity_ttl_physical_time_us = 0) const = 0;

    // Only used for test
    std::unique_ptr<proto::segcore::RetrieveResults>
    Retrieve(tracer::TraceContext* trace_ctx,
             const query::RetrievePlan* Plan,
             Timestamp timestamp,
             int64_t limit_size,
             bool ignore_non_pk) const;

    virtual std::unique_ptr<proto::segcore::RetrieveResults>
    Retrieve(tracer::TraceContext* trace_ctx,
             const query::RetrievePlan* Plan,
             const int64_t* offsets,
             int64_t size,
             const folly::CancellationToken& cancel_token =
                 folly::CancellationToken()) const = 0;

    virtual size_t
    GetMemoryUsageInBytes() const = 0;

    virtual int64_t
    get_row_count() const = 0;

    virtual SchemaPtr
    get_schema_snapshot() const = 0;

    virtual bool
    RequiresExplicitReadSchema() const {
        return false;
    }

    // Physical descriptors do not select a logical query schema.
    virtual FieldMeta
    get_field_meta(FieldId id) const {
        return get_schema_snapshot()->operator[](id);
    }

    virtual bool
    is_primary_field(FieldId id) const {
        const auto primary = get_schema_snapshot()->get_primary_field_id();
        return primary.has_value() && primary->get() == id.get();
    }

    virtual bool
    is_sorted_by_pk() const {
        return false;
    }

    virtual int64_t
    get_deleted_count() const = 0;

    virtual int64_t
    get_real_count() const = 0;

    virtual int64_t
    get_field_avg_size(FieldId field_id) const = 0;

    virtual void
    set_field_avg_size(FieldId field_id,
                       int64_t num_rows,
                       int64_t field_size) = 0;

    virtual SegcoreError
    Delete(int64_t size, const IdArray* pks, const Timestamp* timestamps) = 0;

    virtual void
    LoadDeletedRecord(const LoadDeletedRecordInfo& info) = 0;

    virtual void
    LoadFieldData(const LoadFieldDataInfo& info,
                  milvus::OpContext* op_ctx = nullptr) = 0;

    virtual int64_t
    get_segment_id() const = 0;

    virtual SegmentType
    type() const = 0;

    virtual bool
    HasRawData(int64_t field_id) const = 0;

    virtual bool
    HasFieldData(FieldId field_id) const = 0;

    virtual bool
    is_nullable(FieldId field_id) const = 0;

    virtual void
    CreateTextIndex(FieldId field_id, milvus::OpContext* op_ctx = nullptr) = 0;

    // Resolves complete index capabilities for query execution. Sealed lazy
    // indexes may read artifact metadata here; callers that only need to
    // inspect registrations must use IndexRegistrations instead.
    virtual FieldIndexCapability
    ResolveIndexCapability(milvus::OpContext* op_ctx,
                           FieldId field_id,
                           CapabilityResolveOption option = {}) const = 0;

    // Reads registrations without initializing lazy indexes. Used for lifecycle
    // operations, vector-index lookup, and feature accounting.
    virtual std::vector<IndexRegistration>
    IndexRegistrations(FieldId field_id) const = 0;

    // Reads registrations with any already-known or static capability without
    // initializing lazy indexes.
    virtual std::vector<
        std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const = 0;

    // Creates a sealed request reader. Missing keys return nullptr;
    // initialization failures propagate. The reader retains its Index version.
    virtual index::IIndexReaderBasePtr
    CreateIndexReader(milvus::OpContext* op_ctx, const IndexKey& key) const = 0;

    // Growing publication is independent from sealed reader creation. One pin
    // binds an immutable reader generation to its contiguous covered row end.
    virtual index::GrowingIndexSnapshotPin
    PinGrowingIndex(milvus::OpContext* op_ctx, FieldId field_id) const = 0;

    virtual void
    BulkGetJsonData(milvus::OpContext* op_ctx,
                    FieldId field_id,
                    const std::function<void(milvus::Json, size_t, bool)>& fn,
                    const int64_t* offsets,
                    int64_t count) const = 0;

    // JSON shredding is a column layout accessed through JsonKeyStats, not a scalar
    // predicate reader. TODO: use ordinary column interfaces for typed sub-columns
    // and retain only segment-specific path/cast layout routing here. That requires
    // sub-column integration beyond the current accessor.
    virtual std::shared_ptr<index::JsonKeyStats>
    GetJsonStats(milvus::OpContext* op_ctx, FieldId field_id) const = 0;

    // Reports whether JSON stats are registered without initializing them.
    virtual bool
    HasJsonStats(FieldId field_id) const = 0;

    // Compute exact distances from the index for given query vectors and candidate IDs.
    // Used for refine step in reduce phase. Returns false if not supported (e.g., no index).
    virtual bool
    CalcDistByIDs(milvus::OpContext* op_ctx,
                  FieldId field_id,
                  const knowhere::DataSetPtr& query_dataset,
                  const int64_t* seg_offsets,
                  size_t count,
                  bool is_cosine,
                  float* distances) const {
        return false;
    }

    virtual bool
    CalcDistByIDs(FieldId field_id,
                  const knowhere::DataSetPtr& query_dataset,
                  const int64_t* seg_offsets,
                  size_t count,
                  bool is_cosine,
                  float* distances) const {
        return CalcDistByIDs(nullptr,
                             field_id,
                             query_dataset,
                             seg_offsets,
                             count,
                             is_cosine,
                             distances);
    }

    virtual bool
    IsIndexRefineEnabled(milvus::OpContext* op_ctx, FieldId field_id) const {
        return false;
    }

    virtual bool
    IsIndexRefineEnabled(FieldId field_id) const {
        return IsIndexRefineEnabled(nullptr, field_id);
    }

    virtual bool
    SupportsFilterStrategy(milvus::OpContext* op_ctx,
                           FieldId field_id,
                           knowhere::FilterStrategy strategy,
                           bool* out_is_disk_index = nullptr) const {
        return strategy == knowhere::FilterStrategy::Pre;
    }

    virtual void
    LazyCheckSchema(SchemaPtr sch, milvus::OpContext* op_ctx) = 0;

    // reopen segment with new schema
    virtual void
    Reopen(SchemaPtr sch) = 0;

    virtual void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& new_load_info) = 0;

    virtual void
    Reopen(milvus::OpContext* op_ctx,
           const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
           SchemaPtr new_schema) = 0;

    virtual void
    SetLoadInfo(milvus::proto::segcore::SegmentLoadInfo load_info) = 0;

    virtual void
    SetCommitTimestamp(uint64_t ts) {
    }

    virtual uint64_t
    GetCommitTimestamp() const {
        return 0;
    }

    virtual void
    Load(milvus::tracer::TraceContext& trace_ctx,
         milvus::OpContext* op_ctx) = 0;

    // Get the shared struct-element mapping for a struct sub-field.
    // Returns nullptr if the field has no struct-element mapping.
    // Sealed segments build it during loading, before publishing the column
    // generation. This getter only reads immutable metadata and performs no IO.
    virtual std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId field_id) const = 0;
};

// internal API for DSL calculation
// only for implementation
class SegmentInternalInterface : public SegmentInterface {
 public:
    SegmentInternalInterface();
    ~SegmentInternalInterface() override;

    // Process-unique id for THIS segment OBJECT, distinct from
    // get_segment_id() which identifies the logical segment.
    //
    // Two live objects can share a logical segment id: a growing and a sealed
    // twin during handoff, and -- because segmentManager::Put installs the new
    // instance and releases the replaced one asynchronously
    // (querynodev2/segments/manager.go:409-441) -- two sealed instances of
    // different versions. Anything whose lifetime is tied to the object rather
    // than to the logical segment (the geometry cache) must key on this, or
    // the departing instance's teardown will take the incoming instance's
    // state with it.
    uint64_t
    segment_instance_uid() const {
        return segment_instance_uid_;
    }

    // Growing segments use the process-level cache manager. Sealed segments
    // override this to return the cache from their immutable published runtime
    // snapshot, so a column replacement and its cache become visible together.
    virtual std::shared_ptr<milvus::exec::SimpleGeometryCache>
    GetGeometryCache(FieldId field_id) const;

    virtual void
    PrefetchTimestamps(milvus::OpContext* op_ctx) const {
    }

    virtual void
    prefetch_vector(milvus::OpContext* op_ctx, FieldId field_id) const {
    }

    // Apply field nullability to an already-initialized valid_result bitmap.
    // Implementations only clear invalid rows and leave valid rows unchanged.
    virtual void
    ApplyFieldValidData(milvus::OpContext* op_ctx,
                        FieldId field_id,
                        int64_t chunk_id,
                        int64_t offset,
                        int64_t size,
                        TargetBitmapView valid_result) const = 0;

    // Applies validity for a contiguous segment-level logical-row range.
    virtual void
    ApplyFieldValidDataByRange(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t logical_offset,
        int64_t count,
        TargetBitmapView valid_result,
        const SegmentReadSnapshot* read_snapshot = nullptr) const = 0;

    // Offsets are segment-level row offsets. valid_result must have count bits.
    virtual void
    ApplyFieldValidDataByOffsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        const int64_t* offsets,
        int64_t count,
        TargetBitmapView valid_result,
        const SegmentReadSnapshot* read_snapshot = nullptr) const = 0;

    virtual std::shared_ptr<ColumnInterface>
    GetColumn(FieldId field_id) const {
        return nullptr;
    }

    virtual std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId field_id) const {
        auto column = GetColumn(field_id);
        auto view = FieldSkipMetricsView::FromProvider(
            std::dynamic_pointer_cast<FieldChunkMetricsProvider>(column));
        return {std::move(column), std::move(view)};
    }

    template <typename T>
    PinWrapper<Span<T>>
    chunk_data(milvus::OpContext* op_ctx,
               FieldId field_id,
               int64_t chunk_id) const {
        return chunk_data_impl(op_ctx, field_id, chunk_id)
            .transform<Span<T>>([](SpanBase&& span_base) {
                return static_cast<Span<T>>(span_base);
            });
    }

    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, ValidityView>>
    chunk_view(milvus::OpContext* op_ctx,
               FieldId field_id,
               int64_t chunk_id,
               std::optional<std::pair<int64_t, int64_t>> offset_len =
                   std::nullopt) const {
        if constexpr (std::is_same_v<ViewType, std::string_view>) {
            return chunk_string_view_impl(
                op_ctx, field_id, chunk_id, offset_len);
        } else if constexpr (std::is_same_v<ViewType, ArrayView>) {
            return chunk_array_view_impl(
                op_ctx, field_id, chunk_id, offset_len);
        } else if constexpr (std::is_same_v<ViewType, ArrayValueView>) {
            return chunk_array_value_view_impl(
                op_ctx, field_id, chunk_id, offset_len);
        } else if constexpr (std::is_same_v<ViewType, VectorArrayView>) {
            return chunk_vector_array_view_impl(
                op_ctx, field_id, chunk_id, offset_len);
        } else if constexpr (std::is_same_v<ViewType, Json>) {
            auto pw =
                chunk_string_view_impl(op_ctx, field_id, chunk_id, offset_len);
            auto& [string_views, valid_data] = pw.get();
            std::vector<Json> res;
            res.reserve(string_views.size());
            for (const auto& str_view : string_views) {
                res.emplace_back(Json(str_view));
            }
            std::pair<std::vector<ViewType>, ValidityView> content{
                std::move(res), std::move(valid_data)};
            return PinWrapper<std::pair<std::vector<ViewType>, ValidityView>>(
                std::move(pw), std::move(content));
        }
    }

    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, ValidityView>>
    get_batch_views(milvus::OpContext* op_ctx,
                    FieldId field_id,
                    int64_t chunk_id,
                    int64_t start_offset,
                    int64_t length) const {
        if (this->type() == SegmentType::Growing) {
            ThrowInfo(ErrorCode::Unsupported,
                      "get chunk views not supported for growing segment");
        }
        return chunk_view<ViewType>(
            op_ctx, field_id, chunk_id, std::make_pair(start_offset, length));
    }

    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, FixedVector<bool>>>
    chunk_views_by_offsets(milvus::OpContext* op_ctx,
                           FieldId field_id,
                           int64_t chunk_id,
                           const FixedVector<int32_t>& offsets) const {
        if constexpr (std::is_same_v<ViewType, std::string_view>) {
            return chunk_string_views_by_offsets(
                op_ctx, field_id, chunk_id, offsets);
        } else if constexpr (std::is_same_v<ViewType, Json>) {
            auto pw = chunk_string_views_by_offsets(
                op_ctx, field_id, chunk_id, offsets);
            auto& [string_views, valid_data] = pw.get();
            std::vector<ViewType> res;
            res.reserve(string_views.size());
            for (const auto& view : string_views) {
                res.emplace_back(view);
            }
            std::pair<std::vector<ViewType>, FixedVector<bool>> content{
                std::move(res), std::move(valid_data)};
            return PinWrapper<
                std::pair<std::vector<ViewType>, FixedVector<bool>>>(
                std::move(pw), std::move(content));
        } else if constexpr (std::is_same_v<ViewType, ArrayView>) {
            return chunk_array_views_by_offsets(
                op_ctx, field_id, chunk_id, offsets);
        } else if constexpr (std::is_same_v<ViewType, ArrayValueView>) {
            return chunk_array_value_views_by_offsets(
                op_ctx, field_id, chunk_id, offsets);
        }
    }

    template <typename ViewType>
    PinWrapper<std::pair<std::vector<ViewType>, FixedVector<bool>>>
    get_views_by_offsets(milvus::OpContext* op_ctx,
                         FieldId field_id,
                         int64_t chunk_id,
                         const FixedVector<int32_t>& offsets) const {
        if (this->type() == SegmentType::Growing) {
            ThrowInfo(ErrorCode::Unsupported,
                      "get chunk views not supported for growing segment");
        }
        return chunk_views_by_offsets<ViewType>(
            op_ctx, field_id, chunk_id, offsets);
    }

    // union(segment_id, field_id) as unique id
    virtual std::string
    GetUniqueFieldId(int64_t field_id) const {
        return std::to_string(get_segment_id()) + "_" +
               std::to_string(field_id);
    }

    // Bring in base class Search overloads to avoid name hiding
    using SegmentInterface::Search;

    std::unique_ptr<SearchResult>
    Search(const query::Plan* Plan,
           const query::PlaceholderGroup* placeholder_group,
           Timestamp timestamp,
           const folly::CancellationToken& cancel_token,
           int32_t consistency_level,
           Timestamp collection_ttl,
           int64_t entity_ttl_physical_time_us = 0,
           bool filter_only = false,
           bool enable_expr_cache = false,
           milvus::tracer::SpanPtr trace_span = nullptr,
           const tracer::TraceContext* trace_ctx = nullptr) const override;

    // C entry points pass the snapshot they validated under the read lease.
    // Direct callers use Search/Retrieve to pin once at the C++ entry.
    std::unique_ptr<SearchResult>
    SearchWithSnapshot(const SegmentReadSnapshotPtr& snapshot,
                       const query::Plan* Plan,
                       const query::PlaceholderGroup* placeholder_group,
                       Timestamp timestamp,
                       const folly::CancellationToken& cancel_token,
                       int32_t consistency_level,
                       Timestamp collection_ttl,
                       int64_t entity_ttl_physical_time_us = 0,
                       bool filter_only = false,
                       bool enable_expr_cache = false,
                       milvus::tracer::SpanPtr trace_span = nullptr,
                       const tracer::TraceContext* trace_ctx = nullptr) const;

    void
    FillPrimaryKeys(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const override;

    void
    FillTargetEntry(const query::Plan* plan,
                    SearchResult& results,
                    milvus::OpContext* op_ctx = nullptr) const override;

    // Bring in base class Retrieve overloads to avoid name hiding
    using SegmentInterface::Retrieve;

    std::unique_ptr<proto::segcore::RetrieveResults>
    Retrieve(tracer::TraceContext* trace_ctx,
             const query::RetrievePlan* Plan,
             Timestamp timestamp,
             int64_t limit_size,
             bool ignore_non_pk,
             const folly::CancellationToken& cancel_token,
             int32_t consistency_level,
             Timestamp collection_ttl,
             int64_t entity_ttl_physical_time_us = 0) const override;

    std::unique_ptr<proto::segcore::RetrieveResults>
    RetrieveWithSnapshot(const SegmentReadSnapshotPtr& snapshot,
                         tracer::TraceContext* trace_ctx,
                         const query::RetrievePlan* Plan,
                         Timestamp timestamp,
                         int64_t limit_size,
                         bool ignore_non_pk,
                         const folly::CancellationToken& cancel_token,
                         int32_t consistency_level,
                         Timestamp collection_ttl,
                         int64_t entity_ttl_physical_time_us = 0) const;

    std::unique_ptr<proto::segcore::RetrieveResults>
    Retrieve(tracer::TraceContext* trace_ctx,
             const query::RetrievePlan* Plan,
             const int64_t* offsets,
             int64_t size,
             const folly::CancellationToken& cancel_token) const override;

    std::unique_ptr<proto::segcore::RetrieveResults>
    RetrieveWithSnapshot(const SegmentReadSnapshotPtr& snapshot,
                         tracer::TraceContext* trace_ctx,
                         const query::RetrievePlan* Plan,
                         const int64_t* offsets,
                         int64_t size,
                         const folly::CancellationToken& cancel_token) const;

    // Materialize only PK and timestamp for rows surviving Grep, independently
    // of the output projection. IDs, offsets and timestamp preserve row order.
    // The take gate applies only to the local identity projection.
    std::unique_ptr<proto::segcore::RetrieveResults>
    RetrieveIdentitiesByOffsets(
        tracer::TraceContext* trace_ctx,
        const query::RetrievePlan* plan,
        const int64_t* offsets,
        int64_t size,
        bool take_for_output_allowed,
        const folly::CancellationToken& cancel_token = {}) const;

    std::unique_ptr<proto::segcore::RetrieveResults>
    RetrieveIdentitiesByOffsetsWithSnapshot(
        const SegmentReadSnapshotPtr& snapshot,
        tracer::TraceContext* trace_ctx,
        const query::RetrievePlan* plan,
        const int64_t* offsets,
        int64_t size,
        bool take_for_output_allowed,
        const folly::CancellationToken& cancel_token = {}) const;

    virtual bool
    HasIndex(FieldId field_id) const = 0;

    virtual bool
    HasPkIndex() const {
        return false;
    }

    bool
    FieldAccessible(FieldId field_id) const {
        return FieldAccessible(field_id, CaptureReadSnapshot());
    }

    bool
    FieldAccessible(FieldId field_id,
                    const SegmentReadSnapshotPtr& snapshot) const;

    // Sorted or PK-indexed INT64 primary keys keep their raw column resident
    // and register user scalar indexes as cold slots until explicitly
    // requested; row-wise value lookups read the raw column directly instead of
    // waking cold slots.
    bool
    PreferRawColumnForValueLookup(
        FieldId field_id,
        DataType data_type,
        const SegmentReadSnapshot* snapshot = nullptr) const {
        if (type() != SegmentType::Sealed || data_type != DataType::INT64) {
            return false;
        }
        if (snapshot) {
            return snapshot->IsPrimaryField(field_id) &&
                   (is_sorted_by_pk() || snapshot->HasPkIndex()) &&
                   snapshot->HasFieldData(field_id);
        }
        return is_primary_field(field_id) &&
               (is_sorted_by_pk() || HasPkIndex()) && HasFieldData(field_id);
    }

    // Returns whether the segment's loaded manifest contains the storage
    // column. Non-manifest segment types default to true.
    virtual bool
    HasColumnInLoadedManifest(const std::string&) const {
        return true;
    }

    virtual bool
    HasFieldInLoadedManifest(FieldId) const {
        return true;
    }

    // Projects whether IndexCapability contains a typed JSON-path entry;
    // it does not create a reader. Default false covers segment types that do
    // not install sealed JSON indexes, such as growing segments.
    virtual bool
    HasJsonIndex(FieldId field_id) const {
        return false;
    }

    int64_t
    get_real_count() const override;

    // Sum field averages under the lock required by growing-segment statistics.
    int64_t
    get_fields_avg_size(const std::vector<FieldId>& field_ids,
                        const std::shared_ptr<const SegmentReadSnapshot>&
                            snapshot = nullptr) const;

    // The caller must hold mutex_ when concurrent updates are possible.
    int64_t
    get_field_avg_size(FieldId field_id) const override;

    void
    set_field_avg_size(FieldId field_id,
                       int64_t num_rows,
                       int64_t field_size) override;

    void
    set_field_avg_size(const FieldMeta& field_meta,
                       int64_t num_rows,
                       int64_t field_size);

    virtual bool
    is_chunked() const {
        return false;
    }

    // Resolve skip metrics from the field column owned by the current sealed
    // segment generation. The column is the authoritative field lifecycle;
    // there is no second segment-level field -> provider map. Callers that
    // combine this view with layout/data reads while Reopen may run must hold
    // a SegmentReadLease for the whole operation, as the production C API does.
    virtual FieldSkipMetricsView
    GetFieldSkipMetrics(FieldId field_id) const;

    virtual DataType
    GetFieldDataType(FieldId fieldId) const = 0;

    void
    SetLoadInfo(milvus::proto::segcore::SegmentLoadInfo load_info) override;

    virtual std::shared_ptr<index::JsonKeyStats>
    GetJsonStats(milvus::OpContext* op_ctx, FieldId field_id) const override;

    bool
    HasJsonStats(FieldId field_id) const override {
        std::shared_lock lock(mutex_);
        auto iter = json_stats_.find(field_id);
        return iter != json_stats_.end() && iter->second != nullptr;
    }

 public:
    // `query_offsets` is not null only for vector array (embedding list) search
    // where it denotes the number of vectors in each embedding list. The length
    // of `query_offsets` is the number of queries in the search plus one (the first
    // element in query_offsets is 0).
    virtual void
    vector_search(SearchInfo& search_info,
                  const void* query_data,
                  const size_t* query_offsets,
                  int64_t query_count,
                  Timestamp timestamp,
                  const BitsetView& bitset,
                  milvus::OpContext* op_context,
                  SearchResult& output) const = 0;

    virtual void
    mask_with_delete(BitsetTypeView& bitset,
                     int64_t ins_barrier,
                     Timestamp timestamp) const = 0;

    // count of chunk that has raw data
    virtual int64_t
    num_chunk_data(FieldId field_id, OpContext* op_ctx = nullptr) const = 0;

    virtual int64_t
    num_rows_until_chunk(FieldId field_id,
                         int64_t chunk_id,
                         OpContext* op_ctx = nullptr) const = 0;

    // bitset 1 means not hit. 0 means hit.
    virtual void
    mask_with_timestamps(BitsetTypeView& bitset_chunk,
                         Timestamp timestamp,
                         Timestamp collection_ttl) const = 0;

    // count of chunks
    virtual int64_t
    num_chunk(FieldId field_id) const = 0;

    virtual int64_t
    chunk_size(FieldId field_id,
               int64_t chunk_id,
               OpContext* op_ctx = nullptr) const = 0;

    virtual std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId field_id,
                        int64_t offset,
                        OpContext* op_ctx = nullptr) const = 0;

    // element size in each chunk
    virtual int64_t
    size_per_chunk() const = 0;

    // Capture a request-scoped read snapshot, or return nullptr when the
    // segment does not use an immutable published snapshot (growing segments).
    // Called once per request; see SegmentReadSnapshot.
    virtual std::shared_ptr<const SegmentReadSnapshot>
    CaptureReadSnapshot() const {
        return nullptr;
    }

    virtual int64_t
    get_active_count(Timestamp ts) const = 0;

    virtual Timestamp
    get_max_timestamp() const = 0;

    /**
     * search offset by possible pk values and mvcc timestamp
     *
     * @param bitset The final bitset after id array filtering,
     *  `false` means that the entity will be filtered out.
     * @param id_array possible pk values
     * this interface is used for internal expression calculation,
     * so no need timestamp parameter, mvcc node prove the timestamp is already filtered.
     */
    virtual void
    search_ids(BitsetType& bitset,
               const IdArray& id_array,
               milvus::OpContext* op_ctx = nullptr,
               const SegmentReadSnapshot* read_snapshot = nullptr) const = 0;

    /**
     * Sort all candidates in ascending order, and then return the limit smallest.
     * Bitset is used to check if the candidate will be filtered out. `false_filtered_out`
     * determines how to filter out candidates. If `false_filtered_out` is true, we will
     * filter all candidates whose related bit is false.
     *
     * @param limit
     * @param bitset
     * @param false_filtered_out
     * @return All candidates offsets.
     */
    virtual std::pair<std::vector<OffsetMap::OffsetType>, bool>
    find_first_n(int64_t limit, const BitsetTypeView& bitset) const = 0;

    /**
     * Element-level version of find_first_n.
     * Find the first N elements that pass the filter from an element-level bitset.
     *
     * @param limit Maximum number of elements to return
     * @param element_bitset Element-level bitset (size = total_element_count)
     * @param struct_element_offsets Mapping between element IDs and (doc_id, element_index)
     * @return tuple of:
     *   - vector of unique doc_offsets (no duplicates)
     *   - vector of element_indices per doc (element_indices[i] for doc_offsets[i])
     *   - has_more_result flag
     */
    virtual std::
        tuple<std::vector<int64_t>, std::vector<std::vector<int32_t>>, bool>
        find_first_n_element(
            int64_t limit,
            const BitsetTypeView& element_bitset,
            const IStructElementOffsets* struct_element_offsets,
            const std::optional<QueryIteratorCursor>& cursor) const = 0;

    void
    FillTargetEntryDirectly(
        tracer::TraceContext* trace_ctx,
        const std::unique_ptr<proto::segcore::RetrieveResults>& results,
        RetrieveResult& retrieveResult) const;

    // ORDER BY path: move sorted columns, late-materialize deferred fields,
    // and populate PK-based IDs for proxy reduce.
    void
    FillOrderByResult(
        const query::RetrievePlan* plan,
        const std::unique_ptr<proto::segcore::RetrieveResults>& results,
        RetrieveResult& retrieveResult,
        milvus::OpContext* op_ctx) const;

    void
    FillTargetEntry(
        tracer::TraceContext* trace_ctx,
        const query::RetrievePlan* plan,
        const std::unique_ptr<proto::segcore::RetrieveResults>& results,
        const int64_t* offsets,
        int64_t size,
        bool ignore_non_pk,
        bool fill_ids,
        milvus::OpContext* op_ctx = nullptr) const;

    void
    FillTargetEntryWithSnapshot(
        const SegmentReadSnapshotPtr& snapshot,
        tracer::TraceContext* trace_ctx,
        const query::RetrievePlan* plan,
        const std::unique_ptr<proto::segcore::RetrieveResults>& results,
        const int64_t* offsets,
        int64_t size,
        bool ignore_non_pk,
        bool fill_ids,
        milvus::OpContext* op_ctx = nullptr) const;

    // return whether field mmap or not
    virtual bool
    is_mmap_field(FieldId field_id) const = 0;

    virtual std::unique_ptr<DataArray>
    bulk_subscript_not_exist_field(const milvus::FieldMeta& field_meta,
                                   int64_t count) const;

    std::unique_ptr<DataArray>
    bulk_subscript_not_exist_field(const milvus::FieldMeta& field_meta,
                                   int64_t row_begin,
                                   int64_t count,
                                   const IStructElementOffsets& offsets) const;

    std::unique_ptr<DataArray>
    bulk_subscript_not_exist_field(const milvus::FieldMeta& field_meta,
                                   const int64_t* row_ids,
                                   int64_t count) const;

 protected:
    // todo: use an Unified struct for all type in growing/seal segment to store data and valid_data.
    // internal API: return chunk_data in span
    virtual PinWrapper<SpanBase>
    chunk_data_impl(milvus::OpContext* op_ctx,
                    FieldId field_id,
                    int64_t chunk_id) const = 0;

    // internal API: return chunk string views in vector
    virtual PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    chunk_string_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const = 0;

    virtual PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
    chunk_array_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const = 0;

    virtual PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
    chunk_array_value_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const = 0;

    virtual PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
    chunk_vector_array_view_impl(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const = 0;

    virtual PinWrapper<
        std::pair<std::vector<std::string_view>, FixedVector<bool>>>
    chunk_string_views_by_offsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const = 0;

    virtual PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
    chunk_array_views_by_offsets(milvus::OpContext* op_ctx,
                                 FieldId field_id,
                                 int64_t chunk_id,
                                 const FixedVector<int32_t>& offsets) const = 0;

    virtual PinWrapper<
        std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
    chunk_array_value_views_by_offsets(
        milvus::OpContext* op_ctx,
        FieldId field_id,
        int64_t chunk_id,
        const FixedVector<int32_t>& offsets) const = 0;

    virtual void
    check_search(const query::Plan* plan, bool filter_only = false) const = 0;

    virtual const ConcurrentVector<Timestamp>&
    get_timestamps() const = 0;

 public:
    virtual bool
    is_field_exist(FieldId field_id) const = 0;
    // calculate output[i] = Vec[seg_offsets[i]}, where Vec binds to system_type
    virtual void
    bulk_subscript(milvus::OpContext* op_ctx,
                   SystemFieldType system_type,
                   const int64_t* seg_offsets,
                   int64_t count,
                   void* output) const = 0;

    virtual void
    bulk_subscript(milvus::OpContext* op_ctx,
                   FieldId field_id,
                   DataType data_type,
                   const int64_t* seg_offsets,
                   int64_t count,
                   void* data,
                   TargetBitmap& valid_map,
                   bool small_int_raw_type = false) const = 0;

    // calculate output[i] = Vec[seg_offsets[i]}, where Vec binds to field_offset
    virtual std::unique_ptr<DataArray>
    bulk_subscript(milvus::OpContext* op_ctx,
                   FieldId field_id,
                   const int64_t* seg_offsets,
                   int64_t count) const = 0;

    virtual std::unique_ptr<DataArray>
    bulk_subscript(
        milvus::OpContext* op_ctx,
        FieldId field_ids,
        const int64_t* seg_offsets,
        int64_t count,
        const std::vector<std::string>& dynamic_field_names) const = 0;

    virtual void
    pk_range(milvus::OpContext* op_ctx,
             proto::plan::OpType op,
             const PkType& pk,
             BitsetTypeView& bitset,
             const SegmentReadSnapshot* read_snapshot = nullptr) const = 0;

    virtual void
    pk_binary_range(
        milvus::OpContext* op_ctx,
        const PkType& lower_pk,
        bool lower_inclusive,
        const PkType& upper_pk,
        bool upper_inclusive,
        BitsetTypeView& bitset,
        const SegmentReadSnapshot* read_snapshot = nullptr) const = 0;

 protected:
    // mutex protecting rw options on schema_
    mutable std::shared_mutex sch_mutex_;

    std::unique_ptr<milvus::proto::segcore::SegmentLoadInfo> load_info_;

    mutable std::shared_mutex mutex_;
    // Keep exact totals so the average is independent of batch boundaries.
    struct VariableFieldStats {
        int64_t rows = 0;
        int64_t total_bytes = 0;

        int64_t
        AvgSize() const {
            return rows == 0 ? 0 : total_bytes / rows;
        }
    };
    std::unordered_map<FieldId, VariableFieldStats> variable_field_stats_;

    // The caller holds mutex_ when concurrent updates are possible.
    VariableFieldStats
    GetVariableFieldStatsUnlocked(FieldId field_id) const {
        auto it = variable_field_stats_.find(field_id);
        return it == variable_field_stats_.end() ? VariableFieldStats{}
                                                 : it->second;
    }

    std::unordered_map<FieldId, std::shared_ptr<index::JsonKeyStats>>
        json_stats_;

    // Assigned once per constructed object; never reused within a process.
    const uint64_t segment_instance_uid_ = NextSegmentInstanceUid();
};

int64_t
GetFieldAvgSizeWithSnapshot(
    const SegmentInternalInterface& segment,
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
    FieldId field_id);

bool
TryAddOutputSize(int64_t average_size, int64_t row_count, int64_t& total_size);

// Shared result-fill dispatch: reads one output field through the
// request-pinned sealed snapshot when the segment is a sealed segment that
// owns it, otherwise falls back to the per-call segment path (growing /
// non-pinned / not-loaded field). Centralizes the
// dynamic_cast -> ToPublishedState -> field-exists -> bulk_subscript dispatch
// so callers never name the segment's concrete published-state type.
std::unique_ptr<milvus::DataArray>
BulkSubscriptWithSnapshot(
    const SegmentInternalInterface* segment,
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const milvus::FieldMeta& field_meta,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>* dynamic_field_names = nullptr);

// Typed scalar projection for ProjectNode: primitive and STRING/VARCHAR/TEXT
// fields, including TIMESTAMPTZ, using native widths. JSON, GEOMETRY and ARRAY
// are unsupported. A null snapshot reads live state.
milvus::FieldDataPtr
BulkSubscriptWithSnapshot(
    const SegmentInternalInterface* segment,
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    milvus::DataType data_type,
    const int64_t* seg_offsets,
    int64_t count,
    milvus::TargetBitmap& valid_map);

// Zero-allocation sealed checks avoiding get_schema_snapshot()'s
// MakePhysicalSchema() deep copy on expression hot paths.
bool
IsNoRawDataExternalField(const SegmentInternalInterface& segment,
                         FieldId field_id);

void
ThrowIfNoRawDataExternalField(const SegmentInternalInterface& segment,
                              FieldId field_id);

inline void
EnsureRequiredDataColumn(const SegmentInternalInterface& segment,
                         FieldId field_id,
                         const ColumnInterface* column,
                         const char* context) {
    if (column == nullptr && segment.type() == SegmentType::Sealed) {
        ThrowIfNoRawDataExternalField(segment, field_id);
    }
    AssertInfo(column != nullptr, "field {} {}", field_id.get(), context);
}

// Acquires a required data column from snapshot (when pinned) or segment.
// Converts missing deferred no-raw-data external columns into Unsupported
// before falling through to AssertInfo (UnexpectedError).
inline std::shared_ptr<ColumnInterface>
RequireDataColumn(const SegmentInternalInterface& segment,
                  const SegmentReadSnapshot* snapshot,
                  FieldId field_id,
                  const char* context) {
    auto column = snapshot ? snapshot->GetDataScanResources(field_id).first
                           : segment.GetColumn(field_id);
    EnsureRequiredDataColumn(segment, field_id, column.get(), context);
    return column;
}

// Acquires required data scan resources from snapshot (when pinned) or segment.
// Converts missing deferred no-raw-data external columns into Unsupported
// before falling through to AssertInfo (UnexpectedError).
inline std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
RequireDataScanResources(const SegmentInternalInterface& segment,
                         const SegmentReadSnapshot* snapshot,
                         FieldId field_id,
                         const char* context) {
    auto resources = snapshot ? snapshot->GetDataScanResources(field_id)
                              : segment.GetDataScanResources(field_id);
    EnsureRequiredDataColumn(segment, field_id, resources.first.get(), context);
    return resources;
}
}  // namespace milvus::segcore

#endif  // MILVUS_SEGCORE_SEGMENT_INTERFACE_H_
