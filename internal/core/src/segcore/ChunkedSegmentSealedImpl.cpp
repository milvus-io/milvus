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

#include <numeric>
#include "index/scalar/sort/SortedMembership.h"
#include "ChunkedSegmentSealedImpl.h"
#include "exec/expression/ExprCache.h"
#include "segcore/default_fs.h"

#include <cxxabi.h>
#include <fmt/core.h>
#include <folly/ScopeGuard.h>
#include <folly/Try.h>
#include <folly/coro/BlockingWait.h>
#include <simdjson.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <exception>
#include <folly/futures/Future.h>
#include <iosfwd>
#include <limits>
#include <map>
#include <filesystem>
#include <memory>
#include <new>
#include <mutex>
#include <optional>
#include <ratio>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>
#include <nlohmann/json.hpp>

#include "NamedType/named_type_impl.hpp"
#include "Types.h"
#include "Utils.h"
#include "arrow/array.h"
#include "arrow/result.h"
#include "arrow/table.h"
#include "arrow/type.h"
#include "bitset/bitset.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "common/Array.h"
#include "common/StructElementOffsets.h"
#include "common/StructTextValues.h"
#include "common/ColumnarArrayChunkBuilder.h"
#include "common/ArrowDataWrapper.h"
#include "common/Channel.h"
#include "common/FastMem.h"
#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/GeometryCache.h"
#include "common/GroupChunk.h"
#include "common/Json.h"
#include "common/JsonCastType.h"
#include "common/LoadInfo.h"
#include "common/OffsetMapping.h"
#include "common/QueryInfo.h"
#include "common/Schema.h"
#include "common/ScopedTimer.h"
#include "common/Span.h"
#include "common/SystemProperty.h"
#include "common/Tracer.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VectorArray.h"
#include "common/resource_c.h"
#include "common/type_c.h"
#include "folly/Synchronized.h"
#include "geos_c.h"
#include "glog/logging.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "index/skipindex_stats/SkipIndexStats.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/Utils.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/vector/VectorLoadResource.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "knowhere/feature.h"
#include "knowhere/index/index_factory.h"
#include "knowhere/index/index_static.h"
#include "knowhere/sparse_utils.h"
#include "log/Log.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/format/vortex/vortex_footer_reader.h"
#include "milvus-storage/packed/chunk_manager.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/ChunkStorage.h"
#include "mmap/VortexColumn.h"
#include "mmap/VirtualPKChunkedColumn.h"
#include "mmap/Types.h"
#include "common/VirtualPK.h"
#include "monitor/Monitor.h"
#include "monitor/QueryMetrics.h"
#include "monitor/SegmentLoadMetrics.h"
#include "monitor/scope_metric.h"
#include "parquet/metadata.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "prometheus/histogram.h"
#include "query/PlanImpl.h"
#include "query/SearchOnSealed.h"
#include "segcore/CacheMetricAttribution.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/DeletedRecord.h"
#include "segcore/OutputFields.h"
#include "segcore/SegmentSealed.h"
#include "segcore/SourceLocationMap.h"
#include "segcore/TimestampIndex.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "segcore/storagev1translator/DefaultValueChunkTranslator.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "segcore/indexing/InterimSealedIndexTranslator.h"
#include "index/vector/VectorIndexReader.h"
#include "segcore/indexing/TextMatchIndexLoader.h"
#include "segcore/storagev2translator/AsyncChunkReader.h"
#include "segcore/storagev2translator/GroupChunkTranslator.h"
#include "segcore/storagev2translator/JsonStatsTranslator.h"
#include "segcore/storagev2translator/ManifestGroupTranslator.h"
#include "storage/LoadConfig.h"
#include "storage/LoadContext.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "segcore/TextColumnCache.h"
#include "storage/FileManager.h"
#include "storage/StatusToErrorCode.h"
#include "storage/KeyRetriever.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"

namespace milvus::segcore {

constexpr auto kCollectionSchemaVersionNotReady = static_cast<ErrorCode>(2046);

struct ColumnSizeEstimateState {
    storagev2translator::ColumnSizeEstimateResult
    Get(milvus_storage::api::ChunkReader& reader) {
        std::call_once(once_, [&]() {
            estimate_ = storagev2translator::FetchColumnSizeEstimates(reader);
        });
        return estimate_;
    }

 private:
    std::once_flag once_;
    storagev2translator::ColumnSizeEstimateResult estimate_;
};

// Describes one independently loaded manifest projection.
struct ManifestLoadTask {
    // Dispatch drains all workers before the plan can leave scope.
    const ColumnGroupLoadAction& action;
    bool eager_load;
    bool use_vortex;
    std::shared_ptr<ColumnSizeEstimateState> size_estimate_state;
    storagev2translator::ChunkReaderPtr preopened_chunk_reader;
    std::unordered_map<FieldId, FieldMeta> field_metas;

    bool
    NeedsReaderOpen() const {
        return !use_vortex && !action.policy.lazy_materialization &&
               !preopened_chunk_reader;
    }
};

static inline bool
field_exists_in_schema(const SealedFieldLayoutPtr& schema, FieldId field_id) {
    return field_id.get() < START_USER_FIELDID || schema->has_field(field_id);
}

namespace {

// Formats field identifiers for manifest-load diagnostics.
[[nodiscard]] std::string
FormatFieldIds(const std::vector<FieldId>& field_ids) {
    std::vector<int64_t> ids;
    ids.reserve(field_ids.size());
    for (const auto& field_id : field_ids) {
        ids.push_back(field_id.get());
    }
    return fmt::format("{}", ids);
}

// Opens one manifest projection synchronously while preserving the storage
// error classification at the Segcore boundary.
[[nodiscard]] storagev2translator::ChunkReaderPtr
OpenChunkReaderSync(
    milvus_storage::api::Reader& reader,
    const int64_t column_group_index,
    const std::shared_ptr<std::vector<std::string>>& needed_columns,
    const int64_t segment_id) {
    auto chunk_reader_result =
        reader.get_chunk_reader(column_group_index, needed_columns);
    if (!chunk_reader_result.ok()) {
        const auto error =
            milvus_storage::ToSegcoreError(chunk_reader_result.status());
        ThrowInfo(error.get_error_code(),
                  "get chunk reader failed, segment {}, column group index "
                  "{}, status: {}",
                  segment_id,
                  column_group_index,
                  error.what());
    }
    return storagev2translator::ChunkReaderPtr(
        std::move(chunk_reader_result).ValueOrDie());
}

// Resolves logical field identifiers to the physical projection names expected
// by the storage reader API.
[[nodiscard]] std::shared_ptr<std::vector<std::string>>
GetStorageColumnNames(const SealedFieldLayoutPtr& schema_snapshot,
                      const std::vector<FieldId>& field_ids) {
    auto columns = std::make_shared<std::vector<std::string>>();
    columns->reserve(field_ids.size());
    std::unordered_set<std::string> seen;
    seen.reserve(field_ids.size());
    for (const auto& field_id : field_ids) {
        auto column = schema_snapshot->get_storage_column_name(field_id);
        if (seen.emplace(column).second) {
            columns->push_back(std::move(column));
        }
    }
    return columns;
}

OrdinaryStructProjections
GetStructProjections(
    const SealedFieldLayoutPtr& schema_snapshot,
    const std::unordered_map<FieldId, FieldMeta>& field_metas) {
    std::vector<FieldId> selected;
    selected.reserve(field_metas.size());
    for (const auto& [id, _] : field_metas) {
        selected.push_back(id);
    }
    return schema_snapshot->GetOrdinaryStructProjections(selected);
}

std::unordered_map<std::string, std::vector<FieldId>>
GetStorageColumnFieldIds(const SealedFieldLayoutPtr& schema_snapshot,
                         const std::vector<FieldId>& field_ids,
                         const OrdinaryStructProjections& struct_projections) {
    std::unordered_map<std::string, std::vector<FieldId>> result;
    for (const auto field_id : field_ids) {
        const auto column = schema_snapshot->get_storage_column_name(field_id);
        if (struct_projections.count(column) == 0) {
            result[column].emplace_back(field_id);
        }
    }
    return result;
}

[[nodiscard]] ColumnInterface::TargetType
TakeTargetType(const FieldMeta& field_meta) {
    switch (field_meta.get_data_type()) {
        case DataType::BOOL:
            return TargetType::Bool;
        case DataType::INT8:
            return TargetType::Int8;
        case DataType::INT16:
            return TargetType::Int16;
        case DataType::INT32:
            return TargetType::Int32;
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return TargetType::Int64;
        case DataType::FLOAT:
            return TargetType::Float;
        case DataType::DOUBLE:
            return TargetType::Double;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
        case DataType::GEOMETRY:
            return TargetType::StringView;
        case DataType::JSON:
            return TargetType::Json;
        case DataType::ARRAY:
            return field_meta.is_native_list_array()
                       ? TargetType::ArrayValueView
                       : TargetType::ArrayView;
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "data type {} does not support scalar Take",
                      field_meta.get_data_type());
    }
}

[[nodiscard]] ColumnInterface::TakeResultPtr
TakeColumnData(milvus::OpContext* op_ctx,
               const ColumnInterface* column,
               ColumnInterface::TargetType target_type,
               const int64_t* offsets,
               int64_t count,
               TakePinPolicy pin_policy = TakePinPolicy::CurrentCell) {
    auto result =
        column->Take(op_ctx,
                     ColumnInterface::TakeOptions{
                         ColumnInterface::OffsetView::From(offsets, count),
                         target_type,
                         nullptr,
                         pin_policy});
    AssertInfo(result != nullptr,
               "column Take is unsupported for target {}",
               static_cast<int>(target_type));
    AssertInfo(result->Size() == count,
               "column Take returned {} rows, expected {}",
               result->Size(),
               count);
    return result;
}

[[nodiscard]] bool
TakeRowIsValid(const ColumnInterface::OwnedTakeData& data, int64_t index) {
    return !data.validity || data.validity[index];
}

// Legacy outputs can outlive the Take owner, including shared duplicate rows.
Json
CopyJsonForOutput(const Json& value) {
    simdjson::padded_string padded(value.c_str(), value.size());
    if (padded.data() == nullptr) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "failed to allocate JSON output value");
    }
    return Json(std::move(padded));
}

template <typename T, typename CopyValue, typename SetValidity>
void
CopyTakenValues(const ColumnInterface::TakeResult& take,
                CopyValue&& copy_value,
                SetValidity&& set_validity) {
    const auto items = take.Access<T>();
    for (int64_t i = 0; i < items.Size(); ++i) {
        const auto item = items[i];
        set_validity(i, item.is_valid);
        if (item.is_valid) {
            copy_value(i, *item.value);
        }
    }
}

}  // namespace

// Called when a struct's element offsets cannot be built from a real column
// of the segment: no sub-field of the struct that is in the schema has data
// loaded from storage. Throws when the segment stores sub-fields of the
// struct that have been dropped, and returns when the segment predates the
// struct.
//
// If the segment stores a current sub-field of the struct (not loaded yet),
// nothing is decided here. Otherwise field IDs tell two cases apart. They
// are allocated in increasing order and the sub-fields of a struct get IDs
// above the struct's own ID, so a segment written (or rewritten) after the
// struct appeared stores the sub-fields the struct had then:
//   - the segment stores a field ID above the struct's ID: it holds rows
//     written after the struct appeared, but every sub-field it stores was
//     dropped. All-zero offsets would turn rows with elements into null or
//     empty rows, and a sub-field backfilled earlier would only carry the
//     counts of the current process, so the load fails;
//   - otherwise the segment predates the struct, its rows are null struct
//     rows, and all-zero offsets (or a backfilled sub-field, which holds the
//     same) are correct.
// Only the segment's row columns (binlogs, manifest column groups) count. An
// index with raw data does not: it can be built after the struct appeared
// from a later field's default, for a segment with no row column of that
// field, so its field ID says nothing about when the rows were written.
// The drop rule (schemautil.CheckStructKeepsOriginalSubField in Go) keeps an
// original sub-field in every struct, so this only fires for data whose
// sub-fields were dropped without that rule. Schemas that do not carry the
// struct's own ID (built in tests without a proto) skip the check.
void
CheckStructProviderNotDropped(const SealedFieldLayout& schema,
                              const SegmentLoadInfo& load_info,
                              const std::string& struct_name,
                              int64_t segment_id) {
    auto struct_id = schema.GetStructFieldId(struct_name);
    if (!struct_id.has_value()) {
        return;
    }
    const auto stored = load_info.GetRowColumnFieldIds();
    for (const auto& field_id : stored) {
        if (schema.has_field(field_id) &&
            GetStructNameForArrayField(schema[field_id]) == struct_name) {
            return;
        }
    }
    for (const auto& field_id : stored) {
        if (field_id.get() > struct_id->get()) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "segment {} stores field {}, written after struct field "
                      "{} (id {}) was created, but none of the struct's "
                      "current sub-fields; the stored sub-fields that give "
                      "its element counts were dropped",
                      segment_id,
                      field_id.get(),
                      struct_name,
                      struct_id->get());
        }
    }
}

// Preopen async readers and split synchronous groups before dispatch.
// LoadColumnGroup computes the shared size estimate on first use.
void
ChunkedSegmentSealedImpl::LoadColumnGroups(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const std::vector<ColumnGroupLoadAction>& eager_cg_field_ids,
    const std::vector<ColumnGroupLoadAction>& lazy_cg_field_ids,
    const std::vector<VortexColumnGroupLocalFormat>& local_formats,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    const auto reader = committer.runtime()->reader;
    const bool enable_async_load = milvus::storage::LoadAsyncReadEnabled();
    AssertInfo(reader != nullptr,
               "reader must exist before preparing manifest column groups, "
               "segment {}",
               id_);
    std::unordered_map<int64_t, std::shared_ptr<ColumnSizeEstimateState>>
        size_estimate_states;
    const auto count = eager_cg_field_ids.size() + lazy_cg_field_ids.size();
    size_estimate_states.reserve(count);
    std::vector<ManifestLoadTask> tasks;
    tasks.reserve(count);
    auto add_task = [&](const ColumnGroupLoadAction& action, bool eager_load) {
        CheckCancellation(
            op_ctx, id_, "ChunkedSegmentSealedImpl::LoadColumnGroups()");
        const auto group = action.group_id;
        AssertInfo(group >= 0 && group < column_groups->size(),
                   "load column group index out of range");
        AssertInfo(!action.field_ids.empty(),
                   "load column group with empty field list");
        const bool vortex =
            local_formats.at(group) == VortexColumnGroupLocalFormat::Vortex;
        std::shared_ptr<ColumnSizeEstimateState> estimate;
        if (!vortex) {
            auto& state = size_estimate_states[group];
            if (!state) {
                state = std::make_shared<ColumnSizeEstimateState>();
            }
            estimate = state;
        }
        tasks.push_back(ManifestLoadTask{
            action,
            eager_load,
            vortex,
            std::move(estimate),
            {},
            schema_snapshot->get_field_metas(action.field_ids)});
    };
    for (const auto& action : eager_cg_field_ids) {
        add_task(action, /*eager_load=*/true);
    }
    for (const auto& action : lazy_cg_field_ids) {
        add_task(action, /*eager_load=*/false);
    }

    if (tasks.empty()) {
        return;
    }

    auto open_async = [&](const std::vector<ManifestLoadTask*>& batch) {
        if (batch.empty()) {
            return;
        }
        std::vector<storagev2translator::ChunkReaderOpenSpec> specs;
        specs.reserve(batch.size());
        for (const auto* task : batch) {
            const auto& action = task->action;
            CheckCancellation(
                op_ctx, id_, action.group_id, "LoadColumnGroups()");
            specs.push_back({
                action.group_id,
                GetStorageColumnNames(schema_snapshot, action.field_ids),
            });
        }
        auto readers = folly::coro::blockingWait(
            storagev2translator::OpenChunkReadersAsync(
                op_ctx,
                id_,
                reader,
                std::move(specs),
                {.load_priority = segment_load_info.GetPriority()}));
        AssertInfo(readers.size() == batch.size(),
                   "async chunk reader count mismatch for segment {}: "
                   "expected {}, got {}",
                   id_,
                   batch.size(),
                   readers.size());
        for (size_t i = 0; i < readers.size(); ++i) {
            batch[i]->preopened_chunk_reader = std::move(readers[i]);
        }
    };

    // Only one projection per group should occupy a worker or admission
    // slot while shared metadata is cold. Tasks stay fixed until opens drain.
    auto preopen_readers = [&] {
        std::unordered_set<int64_t> seen;
        std::vector<ManifestLoadTask*> batch;
        bool has_split_group = false;
        for (auto& task : tasks) {
            if (!task.NeedsReaderOpen()) {
                continue;
            }
            if (seen.insert(task.action.group_id).second) {
                batch.push_back(&task);
            } else {
                has_split_group = true;
            }
        }
        // Independent sync loads can open and warm up in the same worker.
        if (batch.empty() || (!enable_async_load && !has_split_group)) {
            return;
        }
        if (enable_async_load) {
            open_async(batch);
            batch.clear();
            for (auto& task : tasks) {
                if (task.NeedsReaderOpen()) {
                    batch.push_back(&task);
                }
            }
            open_async(batch);
            return;
        }

        auto pool = ThreadPools::GetMiddleLoadExecutor(
            op_ctx, segment_load_info.GetPriority());
        std::vector<folly::SemiFuture<folly::Unit>> futures;
        futures.reserve(batch.size());
        auto guard = folly::makeGuard([&] { storage::DrainFutures(futures); });
        for (auto* task : batch) {
            const auto group = task->action.group_id;
            CheckCancellation(op_ctx, id_, group, "LoadColumnGroups()");
            auto columns =
                GetStorageColumnNames(schema_snapshot, task->action.field_ids);
            const auto submitted = milvus::monitor::QueryStageClock::now();
            auto open = [this,
                         submitted,
                         op_ctx,
                         reader,
                         task,
                         group,
                         columns = std::move(columns)] {
                milvus::monitor::QueryStageTaskTimer task_timer(
                    milvus::monitor::QueryStage::LoadColumnGroupQueue,
                    milvus::monitor::QueryStage::LoadColumnGroupRun,
                    submitted);
                CheckCancellation(op_ctx, id_, group, "LoadColumnGroups()");
                task->preopened_chunk_reader =
                    OpenChunkReaderSync(*reader, group, columns, id_);
            };
            futures.emplace_back(
                folly::via(pool.get(), std::move(open)).semi());
        }
        milvus::monitor::QueryStageTimer wait_timer(
            milvus::monitor::QueryStage::LoadColumnGroupsWait);
        storage::WaitAllFutures(futures);
    };
    preopen_readers();

    auto pool = ThreadPools::GetMiddleLoadExecutor(
        op_ctx, segment_load_info.GetPriority());
    std::vector<folly::SemiFuture<folly::Unit>> load_group_futures;
    load_group_futures.reserve(tasks.size());
    auto futures_guard = folly::makeGuard(
        [&load_group_futures]() { storage::DrainFutures(load_group_futures); });
    for (auto& task : tasks) {
        const auto submitted = milvus::monitor::QueryStageClock::now();
        auto future =
            folly::via(
                pool.get(),
                [this,
                 submitted,
                 column_groups,
                 properties,
                 task = std::move(task),
                 enable_async_load,
                 &segment_load_info,
                 schema_snapshot,
                 op_ctx,
                 is_replace,
                 &committer]() mutable {
                    milvus::monitor::QueryStageTaskTimer task_timer(
                        milvus::monitor::QueryStage::LoadColumnGroupQueue,
                        milvus::monitor::QueryStage::LoadColumnGroupRun,
                        submitted);
                    CheckCancellation(
                        op_ctx,
                        id_,
                        task.action.group_id,
                        "ChunkedSegmentSealedImpl::LoadColumnGroup()");
                    LoadColumnGroup(column_groups,
                                    properties,
                                    segment_load_info,
                                    schema_snapshot,
                                    op_ctx,
                                    is_replace,
                                    committer,
                                    enable_async_load,
                                    std::move(task));
                })
                .semi();
        load_group_futures.emplace_back(std::move(future));
    }
    milvus::monitor::QueryStageTimer wait_timer(
        milvus::monitor::QueryStage::LoadColumnGroupsWait);
    storage::WaitAllFutures(load_group_futures);
}

static std::string
FormatRuntimeFieldIds(
    const std::shared_ptr<const ChunkedSegmentSealedImpl::RuntimeResourceState>&
        runtime) {
    if (runtime == nullptr) {
        return "[]";
    }
    std::vector<int64_t> ids;
    ids.reserve(runtime->fields.size());
    for (const auto& [field_id, _] : runtime->fields) {
        ids.push_back(field_id.get());
    }
    std::sort(ids.begin(), ids.end());
    return fmt::format("{}", ids);
}

namespace {

struct ColumnGroupMaterializationParams {
    int64_t segment_id;
    int64_t original_column_group_index;
    std::shared_ptr<milvus_storage::api::Reader> reader;
    std::shared_ptr<ColumnSizeEstimateState> size_estimate_state;
    std::shared_ptr<const std::vector<std::string>> column_group_columns;
    std::shared_ptr<std::vector<std::string>> needed_columns;
    std::unordered_map<FieldId, FieldMeta> field_metas;
    std::unordered_map<std::string, std::vector<FieldId>>
        physical_column_field_ids;
    OrdinaryStructProjections struct_projections;
    bool use_mmap;
    bool enable_async_load;
    bool mmap_populate;
    MmapChunkWritebackMode writeback_mode;
    std::string mmap_dir_path;
    milvus::proto::common::LoadPriority load_priority;
    std::string cache_key_suffix;
    int64_t fallback_bytes_per_row;
    std::string insert_channel;
};

std::unique_ptr<cachinglayer::Translator<GroupChunk>>
CreateColumnGroupTranslator(const ColumnGroupMaterializationParams& context,
                            milvus::OpContext* op_ctx) {
    CheckCancellation(
        op_ctx, context.segment_id, "CreateColumnGroupTranslator()");
    AssertInfo(context.reader != nullptr,
               "lazy manifest reader is null, segment {}, cg {}",
               context.segment_id,
               context.original_column_group_index);

    milvus::monitor::QueryStageTimer reader_timer(
        milvus::monitor::QueryStage::ManifestReaderOpen);
    storagev2translator::ChunkReaderPtr chunk_reader;
    if (context.enable_async_load) {
        auto readers = folly::coro::blockingWait(
            storagev2translator::OpenChunkReadersAsync(
                op_ctx,
                context.segment_id,
                context.reader,
                {{context.original_column_group_index, context.needed_columns}},
                {.load_priority = context.load_priority}));
        chunk_reader = std::move(readers.front());
    } else {
        chunk_reader = OpenChunkReaderSync(*context.reader,
                                           context.original_column_group_index,
                                           context.needed_columns,
                                           context.segment_id);
    }
    reader_timer.End();

    // Size estimation reads metadata of the opened reader for the translator.
    milvus::monitor::QueryStageTimer translator_timer(
        milvus::monitor::QueryStage::ManifestTranslator);
    std::optional<storagev2translator::ColumnSizeEstimateResult>
        column_size_estimate;
    if (context.size_estimate_state != nullptr) {
        column_size_estimate = context.size_estimate_state->Get(*chunk_reader);
    }

    auto translator =
        std::make_unique<storagev2translator::ManifestGroupTranslator>(
            context.segment_id,
            GroupChunkType::DEFAULT,
            context.original_column_group_index,
            std::move(chunk_reader),
            context.field_metas,
            context.physical_column_field_ids,
            *context.column_group_columns,
            *context.needed_columns,
            context.use_mmap,
            context.mmap_populate,
            context.mmap_dir_path,
            static_cast<int64_t>(context.field_metas.size()),
            context.load_priority,
            /*eager_load=*/false,
            /*warmup_policy=*/"disable",
            context.cache_key_suffix,
            context.fallback_bytes_per_row,
            context.insert_channel,
            std::move(column_size_estimate),
            context.writeback_mode,
            context.enable_async_load,
            context.struct_projections);
    translator_timer.End();
    return translator;
}

bool
IsLazyColumn(const std::shared_ptr<ChunkStorage>& column) {
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    return proxy != nullptr && proxy->IsLazy();
}

}  // namespace

std::shared_ptr<ChunkStorage>
RuntimeResourceState::GetChunkColumn(FieldId field_id) const {
    const auto it = fields.find(field_id);
    if (it == fields.end() || !it->second) {
        return nullptr;
    }
    auto chunks = std::dynamic_pointer_cast<ChunkStorage>(it->second);
    if (!chunks) {
        ThrowInfo(ErrorCode::Unsupported,
                  "field {} does not support physical chunk access",
                  field_id.get());
    }
    return chunks;
}

static std::shared_ptr<ChunkStorage>
get_chunk_column(const std::shared_ptr<const RuntimeResourceState>& runtime,
                 FieldId field_id) {
    return runtime ? runtime->GetChunkColumn(field_id) : nullptr;
}

static void
CheckVectorOutputCellsLoaded(int64_t segment_id,
                             FieldId field_id,
                             const FieldMeta& field_meta,
                             const ColumnInterface* column,
                             const int64_t* offsets,
                             int64_t count);

static inline void
set_bit(BitsetType& bitset, FieldId field_id, bool flag = true) {
    auto pos = field_id.get() - START_USER_FIELDID;
    AssertInfo(pos >= 0, "invalid field id");
    bitset[pos] = flag;
}

static inline bool
get_bit(const BitsetType& bitset, FieldId field_id) {
    auto pos = field_id.get() - START_USER_FIELDID;
    AssertInfo(pos >= 0, "invalid field id");

    return bitset[pos];
}

static inline bool
get_bit_if_present(const BitsetType& bitset, FieldId field_id) {
    auto pos = field_id.get() - START_USER_FIELDID;
    return pos >= 0 && static_cast<size_t>(pos) < bitset.size() && bitset[pos];
}

static inline bool
has_bit_position(const BitsetType& bitset, FieldId field_id) {
    auto pos = field_id.get() - START_USER_FIELDID;
    return pos >= 0 && static_cast<size_t>(pos) < bitset.size();
}

static inline void
clear_bit_if_present(BitsetType& bitset, FieldId field_id) {
    if (has_bit_position(bitset, field_id)) {
        set_bit(bitset, field_id, false);
    }
}

static inline void
cancel_warmup(const std::shared_ptr<IndexInventory::Entry>& slot) {
    if (slot) {
        slot->CancelWarmup();
    }
}

static bool
is_vector_entry(const IndexCapabilityEntry& entry) {
    return entry.family == index::families::kVectorMem ||
           entry.family == index::families::kVectorDisk;
}

static bool
is_text_entry(const IndexCapabilityEntry& entry) {
    return entry.family == index::families::kText;
}

static bool
is_vector_registration(const IndexRegistration& entry) {
    return entry.kind == IndexKind::Vector;
}

static bool
is_text_registration(const IndexRegistration& entry) {
    return entry.kind == IndexKind::Text;
}

static bool
is_pk_lookup_registration(const IndexRegistration& entry) {
    return entry.kind == IndexKind::Scalar &&
           entry.pk_index_type != PkIndexType::UNKNOWN;
}

static bool
has_pk_lookup_index(const IndexInventory& indexes, FieldId field_id) {
    // The pk_indexed fact is the DataCoord-declared PK lookup index, not any
    // user scalar index on the PK field: a user INVERTED/Trie index must never
    // substitute for pk2offset (design 20261119, review #56179).
    for (const auto& registration : indexes.Entries(field_id)) {
        if (is_pk_lookup_registration(registration)) {
            return true;
        }
    }
    return false;
}

static bool
is_scalar_or_ngram_registration(const IndexRegistration& entry) {
    return entry.kind == IndexKind::Scalar || entry.kind == IndexKind::Ngram;
}

// A system PK lookup index load carries the fixed STL_SORT marker in the
// system-reserved index-param key; user scalar indexes on the PK field never
// do. MakeSealedIndexRegistration reads the same key, so this check must stay
// in sync with it.
static bool
is_pk_lookup_index_load(const LoadIndexInfo& info) {
    const auto pk_index_type = info.index_params.find(index::PK_INDEX_TYPE);
    return pk_index_type != info.index_params.end() &&
           pk_index_type->second == index::PK_INDEX_TYPE_STL_SORT;
}

// Local mirror of milvus::exec::ToIndexCompareOp (exec/expression/Expr.h).
// ChunkedSegmentSealedImpl.cpp only includes ExprCache.h, so the mapping is
// duplicated here; the plan OpType and index CompareOp value orders differ and
// must not be compared directly.
static index::CompareOp
ToIndexCompareOp(proto::plan::OpType op) {
    switch (op) {
        case proto::plan::OpType::Equal:
            return index::CompareOp::Equal;
        case proto::plan::OpType::NotEqual:
            return index::CompareOp::NotEqual;
        case proto::plan::OpType::GreaterThan:
            return index::CompareOp::GreaterThan;
        case proto::plan::OpType::GreaterEqual:
            return index::CompareOp::GreaterEqual;
        case proto::plan::OpType::LessThan:
            return index::CompareOp::LessThan;
        case proto::plan::OpType::LessEqual:
            return index::CompareOp::LessEqual;
        default:
            ThrowInfo(
                OpTypeInvalid, "operator {} is not an index comparison", op);
    }
}

bool
has_scalar_index(const IndexInventory& indexes, FieldId field_id) {
    const auto entries = indexes.Entries(field_id);
    return std::any_of(
        entries.begin(), entries.end(), is_scalar_or_ngram_registration);
}

template <typename Predicate>
std::vector<std::shared_ptr<IndexInventory::Entry>>
erase_index_entries(IndexInventory& inventory,
                    FieldId field_id,
                    Predicate&& predicate) {
    std::vector<std::shared_ptr<IndexInventory::Entry>> retired;
    auto entries = inventory.Entries(field_id);
    retired.reserve(entries.size());
    for (const auto& entry : entries) {
        if (!predicate(entry)) {
            continue;
        }
        auto slot = inventory.Drop(entry.key);
        if (slot != nullptr) {
            retired.push_back(std::move(slot));
        }
    }
    return retired;
}

std::shared_ptr<IndexInventory::Entry>
make_persisted_index_entry(LoadIndexInfo& info, bool has_raw_data = false) {
    AssertInfo(info.index != nullptr || info.lazy_index_factory != nullptr,
               "loaded index for field {} has no index owner",
               info.field_id);
    if (info.lazy_index_factory != nullptr) {
        auto reg = MakeSealedIndexRegistration(info);
        reg.registration.has_raw_data = has_raw_data;
        return std::make_shared<IndexInventory::Entry>(
            std::move(reg.registration),
            std::move(info.lazy_index_factory),
            std::move(reg.static_capability));
    }
    return std::make_shared<IndexInventory::Entry>(
        MakeSealedIndexCapability(info), std::move(info.index), has_raw_data);
}

// Installs an already completed local artifact into the ordinary one-cell
// cache without adding a second storage-owning wrapper. Eviction is disabled:
// the one-shot builder and its borrowed input are gone after construction, so
// this translator cannot recreate the generation.
class CompletedTextStorageTranslator final
    : public cachinglayer::Translator<index::TextIndexStorage> {
    using CellResults = std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<value_type>>>;

 public:
    CompletedTextStorageTranslator(
        std::unique_ptr<index::TextIndexStorage> storage,
        std::string key,
        int64_t segment_id,
        bool file_backed,
        const std::string& shard)
        : storage_(std::move(storage)),
          key_(std::move(key)),
          segment_id_(segment_id),
          usage_(storage_ != nullptr ? storage_->CellByteSize()
                                     : cachinglayer::ResourceUsage{}),
          meta_(file_backed ? cachinglayer::StorageType::DISK
                            : cachinglayer::StorageType::MEMORY,
                cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
                getCellDataType(/* is_vector */ false, /* is_index */ true),
                CacheWarmupPolicy::CacheWarmupPolicy_Sync,
                /* support_eviction */ false,
                std::nullopt,
                MetricAttributionFromShard(shard)) {
        AssertInfo(storage_ != nullptr,
                   "completed index translator requires storage");
    }

    size_t
    num_cells() const override {
        return 1;
    }

    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t) const override {
        return 0;
    }

    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>& cids) const override {
        if (cids.empty()) {
            return {};
        }
        return {usage_, cachinglayer::ResourceUsage{}};
    }

    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>&) const override {
        return usage_.file_bytes;
    }

    const std::string&
    key() const override {
        return key_;
    }

    CellResults
    get_cells(milvus::OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids) override {
        return folly::coro::blockingWait(get_cells_async(ctx, cids));
    }

    folly::coro::Task<CellResults>
    get_cells_async(milvus::OpContext* ctx,
                    const std::vector<cachinglayer::cid_t>&) override {
        CheckCancellation(ctx, segment_id_, "CompletedTextStorageTranslator");
        AssertInfo(storage_ != nullptr,
                   "completed text storage was already transferred");
        std::vector<std::pair<cachinglayer::cid_t,
                              std::unique_ptr<index::TextIndexStorage>>>
            result;
        result.emplace_back(0, std::move(storage_));
        co_return result;
    }

    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

 private:
    std::unique_ptr<index::TextIndexStorage> storage_;
    std::string key_;
    int64_t segment_id_;
    cachinglayer::ResourceUsage usage_;
    cachinglayer::Meta meta_;
};

PinWrapper<const storagev2translator::TimestampIndexCell*>
ChunkedSegmentSealedImpl::PinTimestampIndex(
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    milvus::OpContext* op_ctx) const {
    auto slot = runtime != nullptr ? runtime->timestamp_index_slot : nullptr;
    if (!slot) {
        return cachinglayer::PinWrapper<
            const storagev2translator::TimestampIndexCell*>(nullptr);
    }
    auto ca = cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
    auto* cell = ca->get_cell_of(0);
    AssertInfo(
        cell != nullptr, "timestamp index cache is corrupted, segment {}", id_);
    return cachinglayer::PinWrapper<
        const storagev2translator::TimestampIndexCell*>(ca, cell);
}

cachinglayer::PinWrapper<const storagev2translator::TimestampIndexCell*>
ChunkedSegmentSealedImpl::PinTimestampIndex(milvus::OpContext* op_ctx) const {
    return PinTimestampIndex(CaptureRuntimeResourceState(), op_ctx);
}

Timestamp
ChunkedSegmentSealedImpl::ReadTimestamp(
    int64_t offset,
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    std::optional<Timestamp> effective_commit_ts) const {
    if (effective_commit_ts) {
        return *effective_commit_ts;
    }
    const auto* timestamps =
        runtime != nullptr ? runtime->timestamps.get() : nullptr;
    if (timestamps != nullptr && !timestamps->empty()) {
        return (*timestamps)[offset];
    }
    // Fallback: read one row straight from the timestamp column. On current
    // master this is effectively unreachable in production — every load path
    // that publishes the timestamp column also publishes a fully-pinned
    // TimestampData together with its timestamp index in the same atomic snapshot,
    // so the short-circuit above always hits; only tests and degenerate
    // states reach here.
    //
    // NOTE for anyone making this path live (e.g. an evictable timestamp
    // column for tiered storage): this access pattern pins a cell and
    // resolves the chunk PER CALL. Do not drive it from a per-row loop
    // (mask_with_timestamps grey-zone scan, search_batch_pks) — introduce a
    // batched ReadTimestamps(offsets, count) that pins all involved chunks
    // once and dedups resolution per distinct chunk (see ForEachResolvedRow
    // in mmap/ChunkedColumnGroup.h for the shape).
    auto column = get_chunk_column(runtime, TimestampFieldID);
    AssertInfo(column != nullptr, "timestamp data is not ready");
    const auto chunk_pos = column->GetChunkIDByOffset(offset);
    auto pin = column->Span(nullptr, chunk_pos.first);
    auto span = milvus::Span<Timestamp>(pin.get());
    return span[chunk_pos.second];
}

cachinglayer::PinWrapper<const storagev2translator::PkIndexCell*>
ChunkedSegmentSealedImpl::PinPkIndex(
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    milvus::OpContext* op_ctx) const {
    auto slot = runtime != nullptr ? runtime->pk_index_slot : nullptr;
    if (!slot) {
        return cachinglayer::PinWrapper<
            const storagev2translator::PkIndexCell*>(nullptr);
    }
    auto ca = cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
    auto* cell = ca->get_cell_of(0);
    AssertInfo(cell != nullptr, "pk index cache is corrupted, segment {}", id_);
    return cachinglayer::PinWrapper<const storagev2translator::PkIndexCell*>(
        ca, cell);
}

bool
ChunkedSegmentSealedImpl::HasPkIndex(
    const std::shared_ptr<const RuntimeResourceState>& runtime) const {
    if (runtime == nullptr) {
        return false;
    }
    return has_pk_lookup_index(runtime->indexes, primary_key_field_id_);
}

index::IIndexReaderBasePtr
ChunkedSegmentSealedImpl::CreatePkIndexReader(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    int64_t* selected_id) const {
    if (runtime == nullptr) {
        return nullptr;
    }
    for (const auto& registration :
         runtime->indexes.Entries(primary_key_field_id_)) {
        if (!is_pk_lookup_registration(registration)) {
            continue;
        }
        if (selected_id != nullptr) {
            const auto* id = registration.key.identity.prebuilt_id();
            *selected_id = id == nullptr ? 0 : *id;
        }
        return runtime->indexes.CreateIndexReader(op_ctx, registration.key);
    }
    return nullptr;
}

FieldIndexCapability
ChunkedSegmentSealedImpl::ResolveIndexCapability(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    CapabilityResolveOption option) const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr
               ? runtime->indexes.ResolveCapability(op_ctx, field_id, option)
               : FieldIndexCapability(field_id);
}

std::vector<IndexRegistration>
ChunkedSegmentSealedImpl::IndexRegistrations(FieldId field_id) const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr ? runtime->indexes.Entries(field_id)
                              : std::vector<IndexRegistration>{};
}

std::vector<std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>
ChunkedSegmentSealedImpl::PeekIndexCapabilities(FieldId field_id) const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr
               ? runtime->indexes.PeekCapabilities(field_id)
               : std::vector<std::pair<IndexRegistration,
                                       std::optional<StaticIndexCapability>>>{};
}

index::IIndexReaderBasePtr
ChunkedSegmentSealedImpl::CreateIndexReader(milvus::OpContext* op_ctx,
                                            const IndexKey& key) const {
    // Search/Retrieve holds the segment read lease across metadata selection
    // and reader creation, so publication cannot change the runtime generation
    // between the two calls.
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr ? runtime->indexes.CreateIndexReader(op_ctx, key)
                              : index::IIndexReaderBasePtr{};
}

bool
ChunkedSegmentSealedImpl::Contain(const PkType& pk,
                                  milvus::OpContext* op_ctx) const {
    auto snapshot = CapturePublishedState();
    auto runtime = snapshot->runtime;
    // Zero-storage pk2offset (VirtualPKOffsetMap) resolves PKs by bit-extract.
    // Skips PinPkIndex + sorted-pk binary search on the virtual PK column.
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        return runtime->virtual_pk2offset->contain(pk);
    }
    // DataSorted takes priority over PKIndexed: column binary search is cheaper
    // and costs no index memory (design 20261119).
    if (is_sorted_by_pk_) {
        auto pk_field_id = primary_key_field_id_;
        AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
        auto pk_column = get_chunk_column(runtime, pk_field_id);
        if (pk_column != nullptr) {
            auto num_chunks = pk_column->num_chunks();
            auto all_chunks = pk_column->GetAllChunks(nullptr);
            switch (primary_key_type_) {
                case DataType::INT64: {
                    auto target = std::get<int64_t>(pk);
                    for (int64_t i = 0; i < num_chunks; ++i) {
                        auto* src = reinterpret_cast<const int64_t*>(
                            all_chunks[i].get()->RawData());
                        auto rows = pk_column->chunk_row_nums(i);
                        auto it = std::lower_bound(src, src + rows, target);
                        if (it != src + rows && *it == target) {
                            return true;
                        }
                    }
                    return false;
                }
                case DataType::VARCHAR: {
                    auto& target = std::get<std::string>(pk);
                    for (int64_t i = 0; i < num_chunks; ++i) {
                        auto* chunk =
                            static_cast<StringChunk*>(all_chunks[i].get());
                        auto offset = chunk->binary_search_string(target);
                        if (offset != -1 && offset < chunk->RowNums() &&
                            chunk->operator[](offset) == target) {
                            return true;
                        }
                    }
                    return false;
                }
                default:
                    break;
            }
        }
        return false;
    }
    // PKIndexed (STL_SORT): in-repo scalar-index point lookup. Cross-casting to
    // IPkLookupReader selects only the DataCoord-declared PK lookup index; a
    // user INVERTED/Trie index satisfies IScalarPredicateReader but never
    // IPkLookupReader (design 20261119, review #56179). CreatePkIndexReader
    // returns nullptr when no PK lookup registration exists, so one
    // registration scan serves as both the gate and the reader construction
    // (review #4830549032); the threaded op_ctx makes a first synchronous load
    // cancellable.
    if (auto pk_reader = CreatePkIndexReader(op_ctx, runtime);
        pk_reader != nullptr) {
        switch (primary_key_type_) {
            case DataType::INT64: {
                auto* reader =
                    dynamic_cast<const index::IPkLookupReader<int64_t>*>(
                        pk_reader.get());
                if (reader != nullptr) {
                    return reader->Contain(std::get<int64_t>(pk));
                }
                break;
            }
            case DataType::VARCHAR: {
                auto* reader = dynamic_cast<
                    const index::IPkLookupReader<std::string_view>*>(
                    pk_reader.get());
                if (reader != nullptr) {
                    std::string_view value(std::get<std::string>(pk));
                    return reader->Contain(value);
                }
                break;
            }
            default:
                break;
        }
    }
    // Lazy pk2offset (unsorted segments without a PK lookup index).
    auto pk_index = PinPkIndex(runtime, nullptr);
    if (pk_index.get() != nullptr && pk_index.get()->has_pk2offset()) {
        return pk_index.get()->contain(pk);
    }
    return false;
}

void
ChunkedSegmentSealedImpl::init_storage_v2_timestamp_index(
    const std::shared_ptr<ChunkStorage>& column,
    size_t num_rows,
    const std::string& warmup_policy) {
    auto runtime = CloneMutableRuntimeResourceState();
    init_storage_v2_timestamp_index(
        column, num_rows, warmup_policy, runtime.get());
    PublishRuntimeStateLocked(ToConstRuntimeState(std::move(runtime)));
}

void
ChunkedSegmentSealedImpl::init_storage_v2_timestamp_index(
    const std::shared_ptr<ChunkStorage>& column,
    size_t num_rows,
    const std::string& warmup_policy,
    RuntimeResourceState* runtime) {
    std::unique_ptr<
        cachinglayer::Translator<storagev2translator::TimestampIndexCell>>
        translator =
            std::make_unique<storagev2translator::TimestampIndexTranslator>(
                id_, column, num_rows, warmup_policy);
    auto slot = Manager::GetInstance()
                    .CreateCacheSlot<storagev2translator::TimestampIndexCell>(
                        std::move(translator));
    auto cell_holder = SemiInlineGet(slot->PinCells(nullptr, {0}));
    auto* cell = cell_holder->get_cell_of(0);
    AssertInfo(
        cell != nullptr, "timestamp index cache is corrupted, segment {}", id_);

    auto timestamps = std::make_shared<TimestampData>();
    auto pins = column->GetAllChunks(nullptr);
    timestamps->InitFromPinnedChunks(column, std::move(pins));

    auto target_runtime = runtime;
    std::shared_ptr<RuntimeResourceState> owned_runtime;
    if (target_runtime == nullptr) {
        owned_runtime = CloneMutableRuntimeResourceState();
        target_runtime = owned_runtime.get();
    }
    target_runtime->timestamps = std::move(timestamps);
    target_runtime->timestamp_index =
        std::make_shared<const TimestampIndex>(cell->timestamp_index());
    target_runtime->timestamp_index_slot = std::move(slot);

    if (owned_runtime != nullptr) {
        PublishRuntimeStateLocked(
            ToConstRuntimeState(std::move(owned_runtime)));
    }
}

std::shared_ptr<cachinglayer::CacheSlot<storagev2translator::PkIndexCell>>
ChunkedSegmentSealedImpl::BuildPkIndexSlot(
    const std::shared_ptr<ColumnInterface>& column,
    DataType data_type,
    bool eager,
    const std::string& warmup,
    milvus::OpContext* op_ctx) const {
    std::unique_ptr<cachinglayer::Translator<storagev2translator::PkIndexCell>>
        translator = std::make_unique<storagev2translator::PkIndexTranslator>(
            id_, column, data_type, is_sorted_by_pk_, warmup);
    auto slot = Manager::GetInstance()
                    .CreateCacheSlot<storagev2translator::PkIndexCell>(
                        std::move(translator), op_ctx);
    if (eager) {
        auto cell_holder =
            cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
        AssertInfo(cell_holder->get_cell_of(0) != nullptr,
                   "primary key index cache is corrupted, segment {}",
                   id_);
    }
    return slot;
}

bool
ChunkedSegmentSealedImpl::StagedStateCommitter::BindColumnLocked(
    FieldId id,
    const std::shared_ptr<ColumnInterface>& column,
    bool is_replace) {
    const auto old = runtime_->fields.find(id);
    // A projection can rebind an inherited column, never a second binding
    // from this staged load.
    if (is_replace ||
        (old != runtime_->fields.end() &&
         (staged_state_->fields->is_external_collection() ||
          dynamic_cast<const VortexColumn*>(old->second.get()) != nullptr ||
          dynamic_cast<const VortexColumn*>(column.get()) != nullptr))) {
        AssertInfo(
            old == runtime_->fields.end() ||
                old->second.get() == BorrowColumn(previous_->runtime, id),
            "field {} column already exists",
            id.get());
        runtime_->ReleaseColumnMemory(id);
        runtime_->fields.insert_or_assign(id, column);
        return true;
    }
    AssertInfo(SystemProperty::Instance().IsSystem(id) ||
                   !get_bit(staged_state_->field_data_ready_bitset, id),
               "field {} data already loaded",
               id.get());
    AssertInfo(old == runtime_->fields.end(),
               "field {} column already exists",
               id.get());
    runtime_->fields.emplace(id, column);
    return false;
}

void
ChunkedSegmentSealedImpl::StagedStateCommitter::StageVectorIndexMutationLocked(
    std::shared_ptr<IndexInventory::Entry> entry, bool drop_existing) {
    const auto field_id = entry->registration().key.field_id;
    if (drop_existing) {
        RetireVectorIndexingLocked(field_id);
        runtime_->vec_binlog_config.erase(field_id);
    }
    RetireCacheIndexingLocked(runtime_->indexes.Register(std::move(entry)));
}

void
ChunkedSegmentSealedImpl::LoadIndex(LoadIndexInfo& info) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    LoadIndex(info, false);
}

void
ChunkedSegmentSealedImpl::LoadIndex(LoadIndexInfo& info, bool is_replace) {
    LoadIndex(info, CaptureFieldLayout(), is_replace, nullptr);
}

void
ChunkedSegmentSealedImpl::LoadIndex(LoadIndexInfo& info,
                                    const SealedFieldLayoutPtr& schema_snapshot,
                                    bool is_replace,
                                    RuntimeResourceState* runtime,
                                    PublishedSegmentState* staged_state,
                                    StagedStateCommitter* committer) {
    // print(info);
    // NOTE: lock only when data is ready to avoid starvation
    auto field_id = FieldId(info.field_id);
    auto& field_meta = schema_snapshot->operator[](field_id);

    if (field_meta.is_vector()) {
        LoadVecIndex(
            info, schema_snapshot, is_replace, staged_state, committer);
    } else {
        LoadScalarIndex(info,
                        schema_snapshot,
                        is_replace,
                        runtime,
                        staged_state,
                        committer);
    }
}

void
ChunkedSegmentSealedImpl::LoadIndex(LoadIndexInfo& info,
                                    bool is_replace,
                                    RuntimeResourceState* runtime,
                                    PublishedSegmentState* staged_state,
                                    StagedStateCommitter* committer) {
    LoadIndex(info,
              CaptureFieldLayout(),
              is_replace,
              runtime,
              staged_state,
              committer);
}

void
ChunkedSegmentSealedImpl::LoadVecIndex(
    LoadIndexInfo& info,
    const SealedFieldLayoutPtr& schema_snapshot,
    bool is_replace,
    PublishedSegmentState* staged_state,
    StagedStateCommitter* committer) {
    // NOTE: lock only when data is ready to avoid starvation
    auto field_id = FieldId(info.field_id);
    auto snapshot = CapturePublishedState();

    if (!(info.index_params.count("metric_type"))) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Can't get metric_type in index_params");
    }
    const auto& visible_state =
        staged_state != nullptr ? *staged_state : *snapshot;
    bool has_index =
        get_bit_if_present(visible_state.index_ready_bitset, field_id);
    bool has_binlog_index =
        get_bit_if_present(visible_state.binlog_index_bitset, field_id);

    if (is_replace) {
        LOG_INFO("Replacing vector index for field {} in segment {}",
                 field_id.get(),
                 id_);
    } else {
        AssertInfo(
            !has_index,
            "vector index has been exist at " + std::to_string(field_id.get()));
    }
    LOG_INFO(
        "Before setting field_bit for field index, fieldID:{}. "
        "segmentID:{}, ",
        info.field_id,
        id_);
    auto& field_meta = schema_snapshot->operator[](field_id);
    LoadResourceRequest request{};
    if (info.load_resource_request.has_value()) {
        request = *info.load_resource_request;
    } else {
        request =
            milvus::index::VecIndexLoadResource(field_meta.get_data_type(),
                                                info.element_type,
                                                info.index_engine_version,
                                                info.index_size,
                                                info.index_params,
                                                info.enable_mmap,
                                                info.num_rows,
                                                info.dim);
    }
    request.has_raw_data = milvus::index::CanUseIndexRawDataForField(
        field_meta.get_data_type(), request.has_raw_data);

    // Note: raw data lifecycle (eviction/drop) is handled by LoadDiff + ApplyLoadDiff,
    // not here. This avoids unsafe ManualEvictCache on column groups.

    bool drop_existing = (is_replace && has_index) || has_binlog_index;
    auto entry = make_persisted_index_entry(info);
    if (staged_state != nullptr) {
        AssertInfo(committer != nullptr,
                   "staged vector index load requires committer");
        committer->StageVectorIndexMutationLocked(std::move(entry),
                                                  drop_existing);
        LOG_INFO("Has staged vec index load, fieldID:{}. segmentID:{}, ",
                 info.field_id,
                 id_);

        clear_bit_if_present(staged_state->published_binlog_index_ready_bitset,
                             field_id);
        set_bit(staged_state->published_index_ready_bitset, field_id, true);
        SetPublishedIndexRawDataInState(
            *staged_state, field_id, request.has_raw_data);
        NormalizePublishedState(*staged_state);
    } else {
        auto next_runtime = CloneRuntimeResourceState(snapshot->runtime);
        std::vector<std::shared_ptr<IndexInventory::Entry>> retired_indexings;
        if (drop_existing) {
            retired_indexings = erase_index_entries(
                next_runtime->indexes, field_id, is_vector_registration);
            next_runtime->vec_binlog_config.erase(field_id);
        }
        if (auto replaced = next_runtime->indexes.Register(std::move(entry));
            replaced != nullptr) {
            retired_indexings.push_back(std::move(replaced));
        }
        LOG_INFO("Has load vec index done, fieldID:{}. segmentID:{}, ",
                 info.field_id,
                 id_);
        PublishIndexReadyLocked(field_id,
                                request.has_raw_data,
                                ToConstRuntimeState(std::move(next_runtime)));
        for (const auto& retired : retired_indexings) {
            cancel_warmup(retired);
        }
    }
}

void
ChunkedSegmentSealedImpl::LoadScalarIndex(
    LoadIndexInfo& info,
    const SealedFieldLayoutPtr& schema_snapshot,
    bool is_replace,
    RuntimeResourceState* runtime,
    PublishedSegmentState* staged_state,
    StagedStateCommitter* committer) {
    // This function does not take mutex_. It writes only to target_runtime
    // (a private clone, or the batch-private runtime of the committer) and to
    // staged_state. Readers cannot see these objects before publication, and
    // the callers serialize the writes (reopen_mutex_ or
    // StagedStateCommitter::Commit). An exclusive lock on mutex_ here would
    // wait for the readers that hold the shared lock during Search and
    // Retrieve, and std::shared_mutex does not stop new readers while a
    // writer waits.
    auto field_id = FieldId(info.field_id);
    auto snapshot = CapturePublishedState();
    auto& field_meta = schema_snapshot->operator[](field_id);

    auto is_pk = field_id ==
                 schema_snapshot->get_primary_field_id().value_or(FieldId(-1));

    RuntimeResourceState* target_runtime = runtime;
    std::shared_ptr<RuntimeResourceState> owned_runtime;
    std::vector<std::shared_ptr<IndexInventory::Entry>> retired_indexings;

    auto retire_indexing =
        [&](std::shared_ptr<IndexInventory::Entry> indexing) {
            if (indexing == nullptr) {
                return;
            }
            if (committer != nullptr) {
                committer->RetireCacheIndexingLocked(std::move(indexing));
            } else if (owned_runtime != nullptr) {
                retired_indexings.push_back(std::move(indexing));
            }
        };

    auto cancel_retired_indexings = [&] {
        for (auto& indexing : retired_indexings) {
            if (indexing != nullptr) {
                indexing->CancelWarmup();
            }
        }
    };

    LOG_INFO("LoadScalarIndex, fieldID:{}. segmentID:{}, is_pk:{}",
             info.field_id,
             id_,
             is_pk);
    // A field may carry several scalar indexes now, so a load never displaces a
    // sibling: the entry is keyed by its own indexID. Both system PK lookup
    // indexes and user scalar indexes on the PK field coexist under distinct
    // indexIDs.
    const IndexKey key{field_id, IndexIdentity::PreBuiltIndex(info.index_id)};

    if (info.skipped) {
        LOG_INFO(
            "skip incompatible legacy nested scalar index, fieldID:{}, "
            "segmentID:{}",
            info.field_id,
            id_);
        return;
    }

    // Idempotent per index identity: a reopen that re-lists an index, or a retried
    // load, is a no-op. Check staged target_runtime first when batching.
    const auto* active_runtime =
        target_runtime != nullptr ? target_runtime : snapshot->runtime.get();
    if (!is_replace && active_runtime != nullptr &&
        active_runtime->indexes.Contains(key)) {
        LOG_INFO(
            "scalar index {} already loaded for field {} in segment {}, "
            "skipping",
            info.index_id,
            field_id.get(),
            id_);
        return;
    }
    if (field_meta.get_data_type() == DataType::JSON) {
        if (target_runtime == nullptr) {
            owned_runtime = CloneRuntimeResourceState(snapshot->runtime);
            target_runtime = owned_runtime.get();
        }
        retire_indexing(
            target_runtime->indexes.Register(make_persisted_index_entry(info)));
        if (staged_state != nullptr) {
            SyncJsonIndexState(*staged_state, *target_runtime, field_id);
            if (committer == nullptr) {
                NormalizePublishedState(*staged_state);
            }
        } else if (owned_runtime != nullptr) {
            auto published_runtime =
                ToConstRuntimeState(std::move(owned_runtime));
            MutatePublishedStateLocked([&](PublishedSegmentState& state) {
                state.runtime = published_runtime;
                SyncJsonIndexState(state, *published_runtime, field_id);
            });
            cancel_retired_indexings();
        }
        return;
    }

    if (target_runtime == nullptr) {
        owned_runtime = CloneRuntimeResourceState(snapshot->runtime);
        target_runtime = owned_runtime.get();
    }
    LoadResourceRequest request{};
    if (info.load_resource_request.has_value()) {
        request = *info.load_resource_request;
    } else {
        request =
            milvus::index::ScalarIndexLoadResource(field_meta.get_data_type(),
                                                   info.index_engine_version,
                                                   info.index_size,
                                                   info.index_params,
                                                   info.enable_mmap,
                                                   target_runtime->row_count);
    }

    request.has_raw_data = milvus::index::CanUseIndexRawDataForField(
        field_meta.get_data_type(), request.has_raw_data);

    retire_indexing(target_runtime->indexes.Register(
        make_persisted_index_entry(info, request.has_raw_data)));

    // Note: raw data lifecycle (eviction/drop) is handled by LoadDiff + ApplyLoadDiff,
    // not here. This avoids unsafe ManualEvictCache on column groups.
    LOG_INFO(
        "Has load scalar index done, fieldID:{}. segmentID:{}, has_raw_data:{}",
        info.field_id,
        id_,
        request.has_raw_data);
    if (staged_state != nullptr) {
        clear_bit_if_present(staged_state->published_binlog_index_ready_bitset,
                             field_id);
        set_bit(staged_state->published_index_ready_bitset, field_id, true);
        if (committer == nullptr) {
            NormalizePublishedState(*staged_state);
        }
    } else if (owned_runtime != nullptr) {
        auto published_runtime = ToConstRuntimeState(std::move(owned_runtime));
        MutatePublishedStateLocked([&](PublishedSegmentState& state) {
            state.runtime = published_runtime;
            clear_bit_if_present(state.published_binlog_index_ready_bitset,
                                 field_id);
            set_bit(state.published_index_ready_bitset, field_id, true);
        });
        cancel_retired_indexings();
    }
}

void
ChunkedSegmentSealedImpl::LoadFieldData(const LoadFieldDataInfo& load_info,
                                        milvus::OpContext* op_ctx) {
    LoadFieldData(load_info, op_ctx, false);
}

SealedFieldLayoutPtr
ChunkedSegmentSealedImpl::CaptureFieldLayout() const {
    return CapturePublishedState()->fields;
}

void
ChunkedSegmentSealedImpl::ValidateLogicalFields(
    const std::vector<FieldId>& fields) const {
    ValidateLogicalFieldsFromState(*CapturePublishedState(), fields);
}

void
ChunkedSegmentSealedImpl::ValidateLogicalFieldsFromState(
    const PublishedSegmentState& state,
    const std::vector<FieldId>& fields) const {
    if (!read_state_fork_) {
        return;
    }
    const auto& layout = state.fields;
    if (!layout->HasExplicitLoadScope()) {
        return;
    }
    for (auto id : fields) {
        AssertInfo(
            layout->AllowsLogicalField(id),
            "field {} is outside the QueryView load scope for segment {}",
            id.get(),
            id_);
    }
}

void
ChunkedSegmentSealedImpl::ValidateSchemaCompatibility(
    const SchemaPtr& plan_schema) const {
    ValidateSchemaCompatibilityFromState(*CapturePublishedState(), plan_schema);
}

void
ChunkedSegmentSealedImpl::ValidateSchemaCompatibilityFromState(
    const PublishedSegmentState& state, const SchemaPtr& plan_schema) const {
    if (plan_schema == nullptr) {
        return;
    }

    const auto& published_schema = state.fields;
    AssertInfo(published_schema != nullptr,
               "published schema is null for segment {}",
               id_);
    auto plan_primary = plan_schema->get_primary_field_id();
    auto published_primary = published_schema->get_primary_field_id();
    if (plan_primary.has_value() && published_primary.has_value() &&
        plan_primary.value() != published_primary.value()) {
        ThrowInfo(UnexpectedError,
                  "primary field changed from {} to {} across schema "
                  "versions for segment {}",
                  plan_primary.value().get(),
                  published_primary.value().get(),
                  id_);
    }

    for (const auto& [field_id, plan_field] : plan_schema->get_fields()) {
        if (!published_schema->has_field(field_id)) {
            continue;
        }
        const auto& published_field = published_schema->operator[](field_id);
        if (plan_field.get_data_type() != published_field.get_data_type() ||
            plan_field.get_element_type() !=
                published_field.get_element_type()) {
            ThrowInfo(UnexpectedError,
                      "field {} type changed across schema versions for "
                      "segment {}",
                      field_id.get(),
                      id_);
        }
        if (plan_field.is_vector() &&
            !IsSparseFloatVectorDataType(plan_field.get_data_type()) &&
            plan_field.get_dim() != published_field.get_dim()) {
            ThrowInfo(UnexpectedError,
                      "field {} dimension changed from {} to {} across "
                      "schema versions for segment {}",
                      field_id.get(),
                      plan_field.get_dim(),
                      published_field.get_dim(),
                      id_);
        }
    }
}

std::shared_ptr<const SegmentLoadInfo>
ChunkedSegmentSealedImpl::CaptureLoadInfoSnapshot() const {
    return CapturePublishedState()->load_info;
}

ManifestFieldMetadata
ChunkedSegmentSealedImpl::GetCachedMetadataForManifest(
    const std::string& manifest_path) const {
    auto info = CaptureLoadInfoSnapshot();
    if (info == nullptr || !info->HasManifestPath() ||
        !::IsSameLoonManifestPath(info->GetManifestPath(), manifest_path)) {
        return {};
    }
    return info->GetCachedManifestMetadata();
}

std::shared_ptr<const ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::CapturePublishedState() const {
    return std::atomic_load(&published_state_);
}

std::shared_ptr<const ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::CaptureRuntimeResourceState() const {
    auto state = CapturePublishedState();
    if (state == nullptr || state->runtime == nullptr) {
        return BuildRuntimeResourceState();
    }
    return state->runtime;
}

std::shared_ptr<const IStructElementOffsets>
ChunkedSegmentSealedImpl::GetStructElementOffsets(FieldId field_id) const {
    return GetStructElementOffsetsFromState(*CapturePublishedState(), field_id);
}

std::shared_ptr<const IStructElementOffsets>
ChunkedSegmentSealedImpl::GetStructElementOffsetsFromState(
    const PublishedSegmentState& state, FieldId field_id) {
    if (state.runtime == nullptr) {
        return nullptr;
    }
    const auto& runtime = *state.runtime;
    auto it = runtime.struct_element_offsets_map.find(field_id);
    if (it == runtime.struct_element_offsets_map.end()) {
        return nullptr;
    }
    AssertInfo(it->second != nullptr,
               "struct element offsets for field {} must be built before "
               "publication",
               field_id.get());
    return it->second;
}

void
ChunkedSegmentSealedImpl::PrepareStructElementOffsets(
    const SealedFieldLayout& schema,
    const SegmentLoadInfo& load_info,
    RuntimeResourceState& runtime,
    milvus::OpContext* op_ctx) {
    try {
        for (auto& [struct_name, offsets] : runtime.struct_to_element_offsets) {
            if (offsets) {
                continue;
            }
            auto source = SelectStructElementOffsetsSource(
                runtime, schema, load_info, struct_name, {}, {});
            AssertInfo(source.has_value(),
                       "no column available to build struct element offsets "
                       "for struct {}",
                       struct_name);
            offsets = StructElementOffsetsSealed::BuildFromColumn(
                *runtime.fields.at(*source),
                schema[*source],
                runtime.row_count,
                op_ctx);
            for (auto& [field_id, alias] : runtime.struct_element_offsets_map) {
                if (schema.has_field(field_id) &&
                    GetStructNameForArrayField(schema[field_id]) ==
                        struct_name) {
                    alias = offsets;
                }
            }
        }
    } catch (const std::bad_alloc&) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "failed to allocate struct element offsets metadata");
    }
}

static FieldSkipMetricsView
ColumnSkipMetrics(const std::shared_ptr<ColumnInterface>& column) {
    return FieldSkipMetricsView::FromProvider(
        std::dynamic_pointer_cast<FieldChunkMetricsProvider>(column));
}

// Columns, row visibility and struct offsets all belong to the captured generation.
class ChunkedSegmentSealedImpl::SealedReadSnapshot
    : public SegmentReadSnapshot {
 public:
    exec::ExprCacheGenerationPtr
    GetExprCacheGeneration() const override {
        return state_->expr_cache_generation;
    }

    explicit SealedReadSnapshot(
        std::shared_ptr<const PublishedSegmentState> state)
        : state_(std::move(state)) {
        AssertInfo(state_ != nullptr && state_->fields != nullptr &&
                       state_->runtime != nullptr,
                   "sealed read snapshot must hold a published state with a "
                   "non-null field layout and runtime");
    }

    bool
    HasPkIndex() const override {
        const auto pk = state_->fields->get_primary_field_id();
        return pk && has_pk_lookup_index(state_->runtime->indexes, *pk);
    }

    bool
    IsPrimaryField(FieldId field_id) const override {
        return state_->fields->get_primary_field_id() == field_id;
    }

    bool
    HasIndex(FieldId field_id) const override {
        return HasIndexFromState(*state_, field_id);
    }

    std::vector<IndexRegistration>
    IndexRegistrations(FieldId field_id) const override {
        return state_->runtime->indexes.Entries(field_id);
    }

    std::vector<
        std::pair<IndexRegistration, std::optional<StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const override {
        return state_->runtime->indexes.PeekCapabilities(field_id);
    }

    const FieldMeta&
    GetFieldMeta(FieldId field_id) const override {
        return (*state_->fields)[field_id];
    }

    bool
    HasFieldData(FieldId field_id) const override {
        return HasFieldDataFromState(*state_, field_id);
    }

    FieldIndexCapability
    ResolveIndexCapability(OpContext* op_ctx,
                           FieldId field_id,
                           CapabilityResolveOption option = {}) const override {
        return state_->runtime->indexes.ResolveCapability(
            op_ctx, field_id, option);
    }

    index::IIndexReaderBasePtr
    CreateIndexReader(OpContext* op_ctx, const IndexKey& key) const override {
        return state_->runtime->indexes.CreateIndexReader(op_ctx, key);
    }

    int64_t
    get_row_count() const override {
        return state_->runtime ? state_->runtime->row_count : 0;
    }

    std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId field_id) const override {
        auto column = get_column(state_->runtime, field_id);
        auto view = ColumnSkipMetrics(column);
        return {std::move(column), std::move(view)};
    }

    // Hot-loop column accessor: borrowed pointer straight out of the frozen
    // published state, no shared_ptr copies and no skip-metrics construction.
    const ColumnInterface*
    GetColumn(FieldId field_id) const override {
        return BorrowColumn(state_->runtime, field_id);
    }

    std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId field_id) const override {
        return GetStructElementOffsetsFromState(*state_, field_id);
    }

    static const SealedReadSnapshot*
    Checked(const SegmentReadSnapshot* snapshot) {
        auto* sealed = dynamic_cast<const SealedReadSnapshot*>(snapshot);
        AssertInfo(sealed != nullptr,
                   "read_snapshot_ is not a sealed segment read snapshot");
        return sealed;
    }

    // Plain (non-virtual) accessor so the enclosing segment's ToPublishedState
    // can rebind the concrete published state. The facade itself stays opaque.
    const std::shared_ptr<const PublishedSegmentState>&
    GetPublishedState() const {
        return state_;
    }

 private:
    std::shared_ptr<const PublishedSegmentState> state_;
};

std::shared_ptr<const SegmentReadSnapshot>
ChunkedSegmentSealedImpl::CaptureReadSnapshot() const {
    return std::make_shared<SealedReadSnapshot>(CapturePublishedState());
}

std::shared_ptr<const ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::StateForRead(
    const SegmentReadSnapshot* snapshot) const {
    return snapshot ? SealedReadSnapshot::Checked(snapshot)->GetPublishedState()
                    : CapturePublishedState();
}

std::shared_ptr<const ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::ToPublishedState(
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot) {
    if (!snapshot) {
        return nullptr;
    }
    auto* sealed = SealedReadSnapshot::Checked(snapshot.get());
    // Alias constructor: shares the snapshot's shared_ptr control block (one
    // ref-count bump), so the concrete state stays owned by
    // SealedReadSnapshot::state_ for the request lifetime — no separate
    // ownership of the published state and no atomic ref-count traffic on the
    // shared published_state_ control block.
    return std::shared_ptr<const PublishedSegmentState>(
        snapshot, sealed->GetPublishedState().get());
}

static const SourceLocationMap&
RequireSourceLocationMap(
    const ChunkedSegmentSealedImpl::PublishedSegmentState& state) {
    if (state.runtime == nullptr ||
        state.runtime->source_location_map == nullptr) {
        ThrowInfo(FieldNotLoaded, "source location map is not loaded");
    }
    return *state.runtime->source_location_map;
}

int64_t
GetFieldAvgSizeWithSnapshot(
    const SegmentInternalInterface& segment,
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
    FieldId field_id) {
    if (snapshot && dynamic_cast<const ChunkedSegmentSealedImpl*>(&segment)) {
        return ChunkedSegmentSealedImpl::GetFieldAvgSizeFromState(
            *ChunkedSegmentSealedImpl::ToPublishedState(snapshot), field_id);
    }
    return segment.get_field_avg_size(field_id);
}

std::unique_ptr<DataArray>
BulkSubscriptWithSnapshot(
    const SegmentInternalInterface* segment,
    const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const FieldMeta& field_meta,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>* dynamic_field_names) {
    auto* chunked = dynamic_cast<const ChunkedSegmentSealedImpl*>(segment);
    auto pinned =
        chunked ? ChunkedSegmentSealedImpl::ToPublishedState(
                      snapshot ? snapshot : chunked->CaptureReadSnapshot())
                : std::shared_ptr<
                      const ChunkedSegmentSealedImpl::PublishedSegmentState>();
    if (pinned && pinned->fields->IsSourceLocationField(field_id)) {
        return chunked->bulk_subscript_from_state(
            pinned, op_ctx, field_id, seg_offsets, count);
    }
    // Dynamic-field extraction bypasses the field-exists gate: the requested
    // sub-fields are read from the JSON column even when the field is absent
    // from the schema (matching the pre-helper dispatch).
    if (dynamic_field_names == nullptr) {
        bool field_exists = pinned ? pinned->fields->has_field(field_id)
                                   : segment->is_field_exist(field_id);
        if (!field_exists) {
            return segment->bulk_subscript_not_exist_field(
                field_meta, seg_offsets, count);
        }
    }
    if (pinned) {
        if (dynamic_field_names != nullptr) {
            return chunked->bulk_subscript_from_state(pinned,
                                                      op_ctx,
                                                      field_id,
                                                      seg_offsets,
                                                      count,
                                                      *dynamic_field_names);
        }
        return chunked->bulk_subscript_from_state(
            pinned, op_ctx, field_id, seg_offsets, count);
    }
    if (dynamic_field_names != nullptr) {
        return segment->bulk_subscript(
            op_ctx, field_id, seg_offsets, count, *dynamic_field_names);
    }
    return segment->bulk_subscript(op_ctx, field_id, seg_offsets, count);
}

FieldDataPtr
BulkSubscriptWithSnapshot(
    const SegmentInternalInterface* segment,
    const std::shared_ptr<const SegmentReadSnapshot>& read_snapshot,
    milvus::OpContext* op_ctx,
    FieldId fieldId,
    DataType dataType,
    const int64_t* seg_offsets,
    int64_t count,
    TargetBitmap& valid_view) {
    auto* sealed = dynamic_cast<const ChunkedSegmentSealedImpl*>(segment);
    auto state = sealed
                     ? ChunkedSegmentSealedImpl::ToPublishedState(read_snapshot)
                     : nullptr;
    bool field_exists = state ? state->fields->has_field(fieldId)
                              : segment->is_field_exist(fieldId);
    if (!field_exists) {
        valid_view.reset();
        return InitScalarFieldDataWithLength(dataType, count);
    }
    auto read = [&](void* output) {
        if (state) {
            sealed->bulk_subscript_from_state(state,
                                              op_ctx,
                                              fieldId,
                                              dataType,
                                              seg_offsets,
                                              count,
                                              output,
                                              valid_view,
                                              true);
        } else {
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    output,
                                    valid_view,
                                    true);
        }
    };
    // ProjectNode's typed path supports primitive and STRING/VARCHAR/TEXT fields,
    // including TIMESTAMPTZ; JSON, GEOMETRY and ARRAY are not supported here.
    FieldDataPtr ret = nullptr;
    switch (dataType) {
        case milvus::DataType::BOOL: {
            FixedVector<bool> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<bool, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT8: {
            FixedVector<int8_t> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<int8_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT16: {
            FixedVector<int16_t> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<int16_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT32: {
            FixedVector<int32_t> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<int32_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::TIMESTAMPTZ:
        case milvus::DataType::INT64: {
            FixedVector<int64_t> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<int64_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::FLOAT: {
            FixedVector<float> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<float, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::DOUBLE: {
            FixedVector<double> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<double, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::STRING:
        case milvus::DataType::VARCHAR:
        case milvus::DataType::TEXT: {
            FixedVector<std::string> vec(count);
            read(vec.data());
            ret = std::make_shared<FieldDataImpl<std::string, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        default: {
            // The only caller is ProjectNode. dataType comes from the
            // internally constructed projection schema, so reaching an
            // unsupported type here is an execution capability / plan
            // contract failure, not invalid caller data.
            ThrowInfo(UnexpectedError,
                      fmt::format("unsupported data type {}", dataType));
        }
    }

    return ret;
}

bool
IsNoRawDataExternalField(const SegmentInternalInterface& segment,
                         FieldId field_id) {
    const auto* chunked =
        dynamic_cast<const ChunkedSegmentSealedImpl*>(&segment);
    return chunked != nullptr && chunked->IsNoRawDataExternalField(field_id);
}

void
ThrowIfNoRawDataExternalField(const SegmentInternalInterface& segment,
                              FieldId field_id) {
    const auto* chunked =
        dynamic_cast<const ChunkedSegmentSealedImpl*>(&segment);
    if (chunked != nullptr) {
        chunked->ThrowIfNoRawDataExternalField(field_id);
    }
}

std::shared_ptr<const ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::BuildRuntimeResourceState() {
    return ToConstRuntimeState(std::make_shared<RuntimeResourceState>());
}

// Release only needs the identity: asking a lazy group for its size opens it.
static const void*
ColumnMemoryOwner(const ColumnInterface& column, size_t* bytes = nullptr) {
    if (const auto* vortex = dynamic_cast<const VortexColumn*>(&column)) {
        if (bytes) {
            *bytes = vortex->Group().file_size();
        }
        return &vortex->Group();
    }
    if (const auto* raw = dynamic_cast<const ProxyChunkColumn*>(&column)) {
        if (bytes) {
            *bytes = raw->Group().memory_size();
        }
        return &raw->Group();
    }
    if (bytes) {
        *bytes = column.DataByteSize();
    }
    return &column;
}

void
RuntimeResourceState::ChargeColumnMemory(const ColumnInterface& column) {
    size_t bytes;
    auto& charge = memory_charges[ColumnMemoryOwner(column, &bytes)];
    if (++charge.fields == 1) {
        charge.bytes = bytes;
        memory_size += charge.bytes;
    }
}

void
RuntimeResourceState::ReleaseColumnMemory(FieldId id) {
    const auto it = fields.find(id);
    if (it == fields.end()) {
        return;
    }
    const auto charge = memory_charges.find(ColumnMemoryOwner(*it->second));
    if (charge == memory_charges.end()) {
        return;
    }
    if (--charge->second.fields == 0) {
        memory_size -= charge->second.bytes;
        memory_charges.erase(charge);
    }
}

size_t
ChunkedSegmentSealedImpl::GetMemoryUsageInBytes() const {
    const auto state = CapturePublishedState();
    const auto& runtime = state->runtime;
    return deleted_record_->mem_size() +
           (runtime ? runtime->memory_size +
                          (runtime->timestamps
                               ? runtime->timestamps->OwnedByteSize()
                               : 0)
                    : 0);
}

std::shared_ptr<ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::CloneRuntimeResourceState(
    const std::shared_ptr<const RuntimeResourceState>& current) {
    if (!current) {
        return std::make_shared<RuntimeResourceState>();
    }
    return std::make_shared<RuntimeResourceState>(*current);
}

bool
ChunkedSegmentSealedImpl::IsSystemFieldReadyFromState(
    const PublishedSegmentState& state,
    const SegmentLoadInfo* load_info) const {
    if (state.commit_ts != 0) {
        return true;
    }

    if (state.runtime != nullptr) {
        if (state.runtime->timestamps != nullptr &&
            !state.runtime->timestamps->empty()) {
            return true;
        }
        auto it = state.runtime->fields.find(TimestampFieldID);
        if (it != state.runtime->fields.end() && it->second != nullptr) {
            return true;
        }
    }

    return false;
}

std::shared_ptr<const ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::BuildPublishedState(
    const SealedFieldLayoutPtr& schema,
    const std::shared_ptr<const SegmentLoadInfo>& load_info,
    Timestamp commit_ts) const {
    auto state = std::make_shared<PublishedSegmentState>();
    state->fields = schema;
    state->load_info = load_info;
    state->runtime = BuildRuntimeResourceState();
    state->commit_ts = commit_ts;
    NormalizePublishedState(*state);
    return state;
}

std::shared_ptr<ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::CloneMutableRuntimeResourceState() const {
    return CloneRuntimeResourceState(CaptureRuntimeResourceState());
}

std::shared_ptr<milvus_storage::api::Reader>
ChunkedSegmentSealedImpl::CaptureReaderSnapshot() const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr ? runtime->reader : nullptr;
}

bool
ChunkedSegmentSealedImpl::RuntimeVectorIndexReady(
    const RuntimeResourceState* runtime, FieldId field_id) {
    if (runtime == nullptr) {
        return false;
    }
    auto entries = runtime->indexes.Entries(field_id);
    return std::any_of(entries.begin(), entries.end(), is_vector_registration);
}

index::IIndexReaderBasePtr
ChunkedSegmentSealedImpl::CreateIndexReader(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    FieldId field_id) {
    if (runtime == nullptr) {
        return {};
    }
    std::optional<IndexKey> result;
    auto entries = runtime->indexes.Entries(field_id);
    for (const auto& entry : entries) {
        if (!is_vector_registration(entry)) {
            continue;
        }
        AssertInfo(!result.has_value(),
                   "multiple vector indexes are installed for field {}",
                   field_id.get());
        result = entry.key;
    }
    return result.has_value()
               ? runtime->indexes.CreateIndexReader(op_ctx, *result)
               : index::IIndexReaderBasePtr{};
}

void
ChunkedSegmentSealedImpl::SyncJsonIndexState(
    PublishedSegmentState& state,
    const RuntimeResourceState& runtime,
    FieldId field_id) {
    auto entries = runtime.indexes.Entries(field_id);
    const bool has_ngram = std::any_of(
        entries.begin(), entries.end(), [](const IndexRegistration& entry) {
            return entry.kind == IndexKind::Ngram &&
                   entry.json_cast_type.data_type() !=
                       JsonCastType::DataType::UNKNOWN;
        });
    if (has_ngram) {
        set_bit(state.published_index_ready_bitset, field_id, true);
        return;
    }

    DropIndexFromState(state, field_id);
}

IndexKey
ChunkedSegmentSealedImpl::AllocateLocalIndexKey(RuntimeResourceState& runtime,
                                                FieldId field_id) {
    AssertInfo(runtime.next_local_index_registration_id !=
                   std::numeric_limits<uint64_t>::max(),
               "local index registration id exhausted for segment");
    return IndexKey{field_id,
                    IndexIdentity::SegmentLocal(
                        runtime.next_local_index_registration_id++)};
}

std::shared_ptr<ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::ClonePublishedState(
    const std::shared_ptr<const PublishedSegmentState>& current) const {
    auto state = std::make_shared<PublishedSegmentState>();
    if (!current) {
        state->runtime = BuildRuntimeResourceState();
        return state;
    }
    state->fields = current->fields;
    state->load_info = current->load_info;
    state->runtime =
        current->runtime ? current->runtime : BuildRuntimeResourceState();
    state->commit_ts = current->commit_ts;
    state->use_take_for_output = current->use_take_for_output;
    state->system_field_ready = current->system_field_ready;
    state->published_index_ready_bitset =
        current->published_index_ready_bitset.clone();
    state->published_binlog_index_ready_bitset =
        current->published_binlog_index_ready_bitset.clone();
    state->published_index_has_raw_data = current->published_index_has_raw_data;
    state->field_data_ready_bitset = current->field_data_ready_bitset.clone();
    state->index_ready_bitset = current->index_ready_bitset.clone();
    state->binlog_index_bitset = current->binlog_index_bitset.clone();
    state->index_has_raw_data = current->index_has_raw_data;
    return state;
}

void
ChunkedSegmentSealedImpl::ApplyDeltaToState(PublishedSegmentState& state,
                                            const StateDelta& delta) const {
    if (delta.fields.has_value()) {
        state.fields = *delta.fields;
    }
    if (delta.load_info.has_value()) {
        state.load_info = *delta.load_info;
    }
    if (delta.runtime.has_value()) {
        state.runtime = *delta.runtime;
    }
    if (delta.commit_ts.has_value()) {
        state.commit_ts = *delta.commit_ts;
    }
    if (delta.published_index_ready_bitset.has_value()) {
        state.published_index_ready_bitset =
            delta.published_index_ready_bitset->clone();
    }
    if (delta.published_binlog_index_ready_bitset.has_value()) {
        state.published_binlog_index_ready_bitset =
            delta.published_binlog_index_ready_bitset->clone();
    }
    if (delta.published_index_has_raw_data.has_value()) {
        state.published_index_has_raw_data =
            *delta.published_index_has_raw_data;
    }
}

void
ChunkedSegmentSealedImpl::NormalizePublishedState(
    PublishedSegmentState& state) const {
    state.use_take_for_output =
        state.load_info != nullptr && state.load_info->GetUseTakeForOutput();

    state.system_field_ready = false;
    state.field_data_ready_bitset.reset();
    state.index_ready_bitset.reset();
    state.binlog_index_bitset.reset();
    state.index_has_raw_data.clear();

    if (state.fields) {
        ResizeStateBitsets(state, *state.fields);
        std::unordered_map<FieldId, bool> scalar_raw_data;
        if (state.runtime != nullptr) {
            for (const auto& [field_id, column] : state.runtime->fields) {
                if (column == nullptr ||
                    SystemProperty::Instance().IsSystem(field_id) ||
                    !field_exists_in_schema(state.fields, field_id)) {
                    continue;
                }
                set_bit(state.field_data_ready_bitset, field_id, true);
            }

            const auto pk_fid = state.fields->get_primary_field_id();
            for (const auto& entry : state.runtime->indexes.Entries()) {
                const auto field_id = entry.key.field_id;
                if (!field_exists_in_schema(state.fields, field_id) ||
                    !is_scalar_or_ngram_registration(entry)) {
                    continue;
                }
                if (!pk_fid.has_value() || field_id != *pk_fid) {
                    auto [it, inserted] =
                        scalar_raw_data.emplace(field_id, entry.has_raw_data);
                    if (!inserted) {
                        it->second = false;
                    }
                }
                const bool is_json_entry = entry.json_cast_type.data_type() !=
                                           JsonCastType::DataType::UNKNOWN;
                if (is_json_entry && entry.kind != IndexKind::Ngram) {
                    continue;
                }
                set_bit(state.index_ready_bitset, field_id, true);
            }
        }

        for (size_t i = 0; i < state.published_index_ready_bitset.size(); ++i) {
            auto field_id =
                FieldId(START_USER_FIELDID + static_cast<int64_t>(i));
            if (!field_exists_in_schema(state.fields, field_id) ||
                !state.published_index_ready_bitset[i]) {
                continue;
            }
            set_bit(state.index_ready_bitset, field_id, true);
            auto raw_it = state.published_index_has_raw_data.find(field_id);
            if (raw_it != state.published_index_has_raw_data.end()) {
                state.index_has_raw_data[field_id] = raw_it->second;
            }
        }

        for (size_t i = 0; i < state.published_binlog_index_ready_bitset.size();
             ++i) {
            auto field_id =
                FieldId(START_USER_FIELDID + static_cast<int64_t>(i));
            if (!field_exists_in_schema(state.fields, field_id) ||
                !state.published_binlog_index_ready_bitset[i]) {
                continue;
            }
            set_bit(state.binlog_index_bitset, field_id, true);
            auto raw_it = state.published_index_has_raw_data.find(field_id);
            if (raw_it != state.published_index_has_raw_data.end()) {
                state.index_has_raw_data[field_id] = raw_it->second;
            }
        }

        for (const auto& [field_id, single_carries_raw] : scalar_raw_data) {
            if (get_bit_if_present(state.index_ready_bitset, field_id) ||
                get_bit_if_present(state.binlog_index_bitset, field_id)) {
                state.index_has_raw_data[field_id] = single_carries_raw;
            }
        }
    }
    ClearFieldBitsForAbsentLoadInfo(state);
    SetSystemFieldReadyInState(state, state.load_info.get());
}

std::shared_ptr<ChunkedSegmentSealedImpl::PublishedSegmentState>
ChunkedSegmentSealedImpl::BuildNextPublishedState(
    const std::shared_ptr<const PublishedSegmentState>& current,
    const StateDelta& delta) const {
    auto next = ClonePublishedState(current);
    ApplyDeltaToState(*next, delta);
    NormalizePublishedState(*next);
    return next;
}

ChunkedSegmentSealedImpl::StateDelta
ChunkedSegmentSealedImpl::MakeStateDelta(
    const SealedFieldLayoutPtr& schema_snapshot,
    const std::shared_ptr<const SegmentLoadInfo>& load_info,
    Timestamp commit_ts) {
    StateDelta delta;
    delta.fields = schema_snapshot;
    delta.load_info = load_info;
    delta.commit_ts = commit_ts;
    return delta;
}

ChunkedSegmentSealedImpl::StateDelta
ChunkedSegmentSealedImpl::MakeStateDelta(
    const SealedFieldLayoutPtr& schema_snapshot,
    const std::shared_ptr<const SegmentLoadInfo>& load_info,
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    Timestamp commit_ts) {
    StateDelta delta;
    delta.fields = schema_snapshot;
    delta.load_info = load_info;
    delta.runtime = runtime;
    delta.commit_ts = commit_ts;
    return delta;
}

std::shared_ptr<const ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::ToConstRuntimeState(
    std::shared_ptr<RuntimeResourceState> runtime) {
    return std::const_pointer_cast<const RuntimeResourceState>(
        std::move(runtime));
}

std::shared_ptr<const ChunkedSegmentSealedImpl::RuntimeResourceState>
ChunkedSegmentSealedImpl::FreezeRuntimeResourceState(
    const RuntimeResourceState& current) {
    return std::make_shared<const RuntimeResourceState>(current);
}

std::shared_ptr<const SegmentLoadInfo>
ChunkedSegmentSealedImpl::CloneLoadInfoWithDefaultFilled(
    const std::shared_ptr<const SegmentLoadInfo>& current,
    const std::vector<FieldId>& field_ids) {
    auto load_info_copy = std::make_shared<SegmentLoadInfo>(*current);
    for (auto field_id : field_ids) {
        load_info_copy->SetFieldFilledWithDefault(field_id);
    }
    return std::const_pointer_cast<const SegmentLoadInfo>(load_info_copy);
}

std::shared_ptr<const SegmentLoadInfo>
ChunkedSegmentSealedImpl::CloneLoadInfoWithTextIndexCreated(
    const std::shared_ptr<const SegmentLoadInfo>& current, FieldId field_id) {
    auto load_info_copy = std::make_shared<SegmentLoadInfo>(*current);
    load_info_copy->SetTextIndexCreated(field_id);
    return std::const_pointer_cast<const SegmentLoadInfo>(load_info_copy);
}

bool
ChunkedSegmentSealedImpl::HasIndexRawDataFromState(
    const PublishedSegmentState& state, FieldId field_id) {
    auto it = state.index_has_raw_data.find(field_id);
    return it != state.index_has_raw_data.end() && it->second;
}

void
ChunkedSegmentSealedImpl::SetPublishedIndexRawDataInState(
    PublishedSegmentState& state, FieldId field_id, bool has_raw_data) {
    state.published_index_has_raw_data[field_id] = has_raw_data;
}

void
ChunkedSegmentSealedImpl::ClearIndexRawDataInState(PublishedSegmentState& state,
                                                   FieldId field_id) {
    state.index_has_raw_data.erase(field_id);
}

void
ChunkedSegmentSealedImpl::ClearPublishedIndexRawDataInState(
    PublishedSegmentState& state, FieldId field_id) {
    state.published_index_has_raw_data.erase(field_id);
}

void
ChunkedSegmentSealedImpl::ClearFieldBitsForAbsentLoadInfo(
    PublishedSegmentState& state) {
    if (!state.load_info) {
        state.published_index_ready_bitset.reset();
        state.published_binlog_index_ready_bitset.reset();
        state.published_index_has_raw_data.clear();
        state.field_data_ready_bitset.reset();
        state.index_ready_bitset.reset();
        state.binlog_index_bitset.reset();
        state.index_has_raw_data.clear();
        return;
    }

    for (size_t i = 0; i < state.field_data_ready_bitset.size(); ++i) {
        auto field_id = FieldId(START_USER_FIELDID + static_cast<int64_t>(i));
        if (state.load_info->HasFieldInSchema(field_id)) {
            continue;
        }
        state.published_index_ready_bitset[i] = false;
        state.published_binlog_index_ready_bitset[i] = false;
        state.field_data_ready_bitset[i] = false;
        state.index_ready_bitset[i] = false;
        state.binlog_index_bitset[i] = false;
        state.published_index_has_raw_data.erase(field_id);
        state.index_has_raw_data.erase(field_id);
    }
}

void
ChunkedSegmentSealedImpl::ResizeStateBitsets(PublishedSegmentState& state,
                                             const SealedFieldLayout& schema) {
    auto size = schema.get_field_id_bitset_size();
    state.published_index_ready_bitset.resize(size);
    state.published_binlog_index_ready_bitset.resize(size);
    state.field_data_ready_bitset.resize(size);
    state.index_ready_bitset.resize(size);
    state.binlog_index_bitset.resize(size);
}

void
ChunkedSegmentSealedImpl::SetSystemFieldReadyInState(
    PublishedSegmentState& state, const SegmentLoadInfo* load_info) const {
    state.system_field_ready = IsSystemFieldReadyFromState(state, load_info);
}

void
ChunkedSegmentSealedImpl::DropFieldFromState(PublishedSegmentState& state,
                                             FieldId field_id) {
    clear_bit_if_present(state.field_data_ready_bitset, field_id);
    clear_bit_if_present(state.published_binlog_index_ready_bitset, field_id);
    clear_bit_if_present(state.binlog_index_bitset, field_id);
    if (!get_bit_if_present(state.index_ready_bitset, field_id) &&
        !get_bit_if_present(state.binlog_index_bitset, field_id)) {
        ClearPublishedIndexRawDataInState(state, field_id);
        ClearIndexRawDataInState(state, field_id);
    }
}

void
ChunkedSegmentSealedImpl::DropIndexFromState(PublishedSegmentState& state,
                                             FieldId field_id) {
    clear_bit_if_present(state.published_index_ready_bitset, field_id);
    clear_bit_if_present(state.index_ready_bitset, field_id);
    if (!get_bit_if_present(state.index_ready_bitset, field_id) &&
        !get_bit_if_present(state.binlog_index_bitset, field_id)) {
        ClearPublishedIndexRawDataInState(state, field_id);
        ClearIndexRawDataInState(state, field_id);
    }
}

void
ChunkedSegmentSealedImpl::ClearState(PublishedSegmentState& state) {
    state.system_field_ready = false;
    state.runtime = nullptr;
    state.published_index_ready_bitset.reset();
    state.published_binlog_index_ready_bitset.reset();
    state.published_index_has_raw_data.clear();
    state.field_data_ready_bitset.reset();
    state.index_ready_bitset.reset();
    state.binlog_index_bitset.reset();
    state.index_has_raw_data.clear();
}

bool
ChunkedSegmentSealedImpl::HasFieldInLoadedManifest(FieldId field_id) const {
    return HasFieldInLoadedManifestFromState(*CapturePublishedState(),
                                             field_id);
}

bool
ChunkedSegmentSealedImpl::HasFieldInLoadedManifestFromState(
    const PublishedSegmentState& state, FieldId field_id) {
    if (!state.load_info || !state.load_info->HasManifestPath()) {
        return true;
    }
    return state.fields->HasManifestBinding(field_id) &&
           state.load_info->HasManifestColumn(
               state.fields->get_storage_column_name(field_id));
}

bool
ChunkedSegmentSealedImpl::HasRawDataFromState(
    const PublishedSegmentState& state, FieldId field_id) const {
    if (state.fields->IsSourceLocationField(field_id)) {
        return false;
    }
    const bool is_no_raw_data_external =
        state.fields->is_no_raw_data_mode() &&
        state.fields->IsExternalDataField(field_id);
    const auto& field_meta = state.fields->operator[](field_id);
    if (IsVectorDataType(field_meta.get_data_type())) {
        if (get_bit(state.index_ready_bitset, field_id)) {
            return HasIndexRawDataFromState(state, field_id);
        }
        if (get_bit(state.binlog_index_bitset, field_id)) {
            return HasIndexRawDataFromState(state, field_id) ||
                   get_bit(state.field_data_ready_bitset, field_id);
        }
        return !is_no_raw_data_external;
    }
    if (IsJsonDataType(field_meta.get_data_type())) {
        return get_bit(state.field_data_ready_bitset, field_id);
    }
    if (get_bit(state.index_ready_bitset, field_id) ||
        get_bit(state.binlog_index_bitset, field_id)) {
        return HasIndexRawDataFromState(state, field_id) ||
               get_bit(state.field_data_ready_bitset, field_id);
    }
    return !is_no_raw_data_external;
}

bool
ChunkedSegmentSealedImpl::IndexHasRawDataFromState(
    const PublishedSegmentState& state, FieldId field_id) const {
    if (!get_bit_if_present(state.index_ready_bitset, field_id) &&
        !get_bit_if_present(state.binlog_index_bitset, field_id)) {
        return false;
    }
    return HasIndexRawDataFromState(state, field_id);
}

void
ChunkedSegmentSealedImpl::SetUseTakeForOutputForTestingLocked(bool val) {
    auto current = CapturePublishedState();
    auto next = ClonePublishedState(current);
    next->use_take_for_output = val;
    PublishStateOnline(std::move(next));
}

void
ChunkedSegmentSealedImpl::SetUseTakeForOutputForTestingImpl(bool val) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    SetUseTakeForOutputForTestingLocked(val);
}

void
ChunkedSegmentSealedImpl::MarkSystemFieldReadyLocked(bool value) {
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        state.system_field_ready = value;
        SetSystemFieldReadyInState(state, state.load_info.get());
    });
}

void
ChunkedSegmentSealedImpl::ClearPublishedStateLocked() {
    MutatePublishedStateLocked(
        [&](PublishedSegmentState& state) { ClearState(state); });
}

void
ChunkedSegmentSealedImpl::PublishSystemFieldStateLocked() {
    MarkSystemFieldReadyLocked(true);
}

void
ChunkedSegmentSealedImpl::PublishIndexReadyLocked(
    FieldId field_id,
    bool has_raw_data,
    const std::shared_ptr<const RuntimeResourceState>& runtime) {
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        if (runtime != nullptr) {
            state.runtime = runtime;
        }
        clear_bit_if_present(state.published_binlog_index_ready_bitset,
                             field_id);
        set_bit(state.published_index_ready_bitset, field_id, true);
        SetPublishedIndexRawDataInState(state, field_id, has_raw_data);
    });
}

void
ChunkedSegmentSealedImpl::PublishBinlogIndexReadyLocked(
    FieldId field_id,
    bool has_raw_data,
    const std::shared_ptr<const RuntimeResourceState>& runtime) {
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        if (runtime != nullptr) {
            state.runtime = runtime;
        }
        clear_bit_if_present(state.published_index_ready_bitset, field_id);
        set_bit(state.published_binlog_index_ready_bitset, field_id, true);
        SetPublishedIndexRawDataInState(state, field_id, has_raw_data);
    });
}

void
ChunkedSegmentSealedImpl::PublishVectorIndexFactsLocked(
    FieldId field_id,
    bool ready,
    bool binlog_ready,
    std::optional<bool> has_raw_data) {
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        if (ready) {
            set_bit(state.published_index_ready_bitset, field_id, true);
        } else {
            clear_bit_if_present(state.published_index_ready_bitset, field_id);
        }
        if (binlog_ready) {
            set_bit(state.published_binlog_index_ready_bitset, field_id, true);
        } else {
            clear_bit_if_present(state.published_binlog_index_ready_bitset,
                                 field_id);
        }
        if (has_raw_data.has_value()) {
            SetPublishedIndexRawDataInState(state, field_id, *has_raw_data);
        } else if (!ready && !binlog_ready) {
            ClearPublishedIndexRawDataInState(state, field_id);
        }
    });
}

void
ChunkedSegmentSealedImpl::PublishFieldDroppedLocked(
    FieldId field_id,
    const std::shared_ptr<const RuntimeResourceState>& runtime) {
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        if (runtime != nullptr) {
            state.runtime = runtime;
        }
        DropFieldFromState(state, field_id);
    });
}

void
ChunkedSegmentSealedImpl::PublishRuntimeStateLocked(
    const std::shared_ptr<const RuntimeResourceState>& runtime) {
    if (runtime == nullptr) {
        return;
    }
    auto current = CapturePublishedState();
    PublishStateOnline(BuildNextPublishedState(
        current,
        MakeStateDelta(
            current->fields, current->load_info, runtime, current->commit_ts)));
}
std::shared_ptr<index::JsonKeyStats>
ChunkedSegmentSealedImpl::GetJsonStats(milvus::OpContext* op_ctx,
                                       FieldId field_id) const {
    auto runtime = CaptureRuntimeResourceState();
    if (runtime == nullptr) {
        return nullptr;
    }
    auto iter = runtime->json_stats.find(field_id);
    if (iter == runtime->json_stats.end() || iter->second == nullptr) {
        return nullptr;
    }
    auto slot = iter->second;
    runtime.reset();

    auto accessor = SemiInlineGet(slot->PinCells(op_ctx, {0}));
    auto* stats = accessor->get_cell_of(0);
    AssertInfo(stats != nullptr,
               "JSON stats cache returned an empty cell, segment {}, field {}",
               id_,
               field_id.get());
    return std::shared_ptr<index::JsonKeyStats>(std::move(accessor), stats);
}

bool
ChunkedSegmentSealedImpl::HasJsonStats(FieldId field_id) const {
    auto runtime = CaptureRuntimeResourceState();
    if (runtime == nullptr) {
        return false;
    }
    auto iter = runtime->json_stats.find(field_id);
    return iter != runtime->json_stats.end() && iter->second != nullptr;
}

void
ChunkedSegmentSealedImpl::PublishState(
    PublishLease& publish_lease,
    const std::shared_ptr<const PublishedSegmentState>& state) {
    if (!state) {
        return;
    }
    AssertInfo(publish_lease.valid(), "online publication requires a lease");
    std::atomic_store(&published_state_, state);
    publish_lease.MarkPublished();
}

void
ChunkedSegmentSealedImpl::PublishState(
    PublishLease& publish_lease, std::shared_ptr<PublishedSegmentState> state) {
    PublishState(
        publish_lease,
        std::const_pointer_cast<const PublishedSegmentState>(std::move(state)));
}

void
ChunkedSegmentSealedImpl::PublishStateOnline(
    const std::shared_ptr<const PublishedSegmentState>& state,
    milvus::OpContext* op_ctx,
    PublishMode publish_mode) {
    if (!state) {
        return;
    }
    // Keep the old state alive outside the lease as well as its cache entries.
    // Only logical retirement belongs in the publication critical section:
    // backend detachment can wait for unrelated cache I/O on the global lock.
    std::shared_ptr<const PublishedSegmentState> current;
    {
        auto publish_lease =
            publish_mode == PublishMode::FailFast
                ? operation_gate_.AcquirePublishFailFast(op_ctx, id_)
                : operation_gate_.AcquirePublish(op_ctx, id_);
        current = CapturePublishedState();
        current->expr_cache_generation->Retire();
        PublishState(publish_lease, state);
    }
    // Publication is committed; optional cache cleanup must not report failure.
    exec::RunExprCacheBestEffort([&] {
        auto retired = exec::ExprResCacheManager::Instance().RetireGeneration(
            id_, current->expr_cache_generation);
    });
}

void
ChunkedSegmentSealedImpl::PublishStateOnline(
    std::shared_ptr<PublishedSegmentState> state,
    milvus::OpContext* op_ctx,
    PublishMode publish_mode) {
    PublishStateOnline(
        std::const_pointer_cast<const PublishedSegmentState>(std::move(state)),
        op_ctx,
        publish_mode);
}

void
ChunkedSegmentSealedImpl::LoadFieldData(
    const LoadFieldDataInfo& load_info,
    const SegmentLoadInfo& segment_load_info,
    milvus::OpContext* op_ctx,
    bool is_replace,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer) {
    switch (load_info.storage_version) {
        case 2: {
            load_column_group_data_internal(load_info,
                                            segment_load_info,
                                            schema_snapshot,
                                            op_ctx,
                                            is_replace,
                                            committer);
            break;
        }
        default:
            load_field_data_internal(load_info,
                                     segment_load_info,
                                     schema_snapshot,
                                     op_ctx,
                                     is_replace,
                                     committer);
            break;
    }
}

void
ChunkedSegmentSealedImpl::LoadFieldData(const LoadFieldDataInfo& load_info,
                                        milvus::OpContext* op_ctx,
                                        bool is_replace) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto snapshot = CapturePublishedState();
    std::optional<LoadFieldDataInfo> resolved_load_info;
    ArrowSchemaPtr planning_schema;
    std::unordered_set<FieldId> loaded_fields;
    for (const auto& [id, info] : load_info.field_infos) {
        if (load_info.storage_version == STORAGE_V2 &&
            !info.child_field_ids.empty()) {
            for (const auto field_id : info.child_field_ids) {
                loaded_fields.emplace(field_id);
            }
        } else if (load_info.storage_version == STORAGE_V2 &&
                   id < START_USER_FIELDID) {
            // Multi-field legacy groups need the same footer lookup as the loader.
            // Resolve once before planning and reuse the IDs during execution.
            AssertInfo(info.row_count > 0,
                       "[StorageV2] The row count of field data is 0");
            if (!resolved_load_info) {
                resolved_load_info.emplace(load_info);
                planning_schema = snapshot->fields->ConvertToArrowSchema();
            }
            auto files = info.insert_files;
            storage::SortByPath(files);
            AssertInfo(!files.empty(), "column group {} has no files", id);
            auto ids = storage::GetFieldIDList(
                FieldId(id),
                files.front(),
                planning_schema,
                milvus::segcore::GetDefaultArrowFileSystem());
            auto& child_fields =
                resolved_load_info->field_infos.at(id).child_field_ids;
            child_fields.reserve(ids.size());
            for (size_t i = 0; i < ids.size(); ++i) {
                child_fields.push_back(ids.Get(i));
                loaded_fields.emplace(ids.Get(i));
            }
        } else {
            // GetFieldIDList returns the group ID without I/O for single fields.
            loaded_fields.emplace(id);
        }
    }
    if (!resolved_load_info) {
        resolved_load_info.emplace(load_info);
    }
    for (auto& [id, info] : resolved_load_info->field_infos) {
        std::vector<FieldId> ids;
        ids.reserve(info.child_field_ids.size());
        if (load_info.storage_version == STORAGE_V2) {
            for (const auto child : info.child_field_ids) {
                if (snapshot->fields->has_field(FieldId(child))) {
                    ids.emplace_back(child);
                }
            }
        }
        if (ids.empty()) {
            ids.emplace_back(id);
        }
        const bool eager = load_info.storage_version == STORAGE_V2 ||
                           snapshot->fields->ShouldLoadField(FieldId(id));
        auto policy = PrepareFieldLoadPolicy(
            ids,
            *snapshot->load_info,
            snapshot->fields,
            storage::MmapManager::GetInstance().GetMmapConfig(),
            eager,
            false,
            info.warmup_policy);
        policy.enable_mmap = info.enable_mmap;
        policy.timestamp_warmup_policy = WarmupPolicyToString(
            getCacheWarmupPolicy(info.warmup_policy, false, false));
        if (load_info.storage_version != STORAGE_V2 &&
            !SystemProperty::Instance().IsSystem(FieldId(id))) {
            policy.warmup_policy = WarmupPolicyToString(getCacheWarmupPolicy(
                info.warmup_policy,
                IsVectorDataType(
                    (*snapshot->fields)[FieldId(id)].get_data_type()),
                false,
                eager));
        }
        info.load_policy = std::move(policy);
    }
    const auto interim_indexes =
        PlanDirectInterimIndexes(*snapshot, snapshot->fields, loaded_fields);
    auto runtime = CloneRuntimeResourceState(snapshot->runtime);
    auto staged = ClonePublishedState(snapshot);
    staged->runtime = ToConstRuntimeState(runtime);
    StagedStateCommitter committer(
        *this, snapshot, runtime.get(), staged.get());
    LoadFieldData(*resolved_load_info,
                  *snapshot->load_info,
                  op_ctx,
                  is_replace,
                  snapshot->fields,
                  committer);
    BuildInterimIndexes(interim_indexes, snapshot->fields, op_ctx, committer);
    auto delta = MakeStateDelta(snapshot->fields,
                                snapshot->load_info,
                                ToConstRuntimeState(std::move(runtime)),
                                snapshot->commit_ts);
    delta.published_index_ready_bitset =
        staged->published_index_ready_bitset.clone();
    delta.published_binlog_index_ready_bitset =
        staged->published_binlog_index_ready_bitset.clone();
    delta.published_index_has_raw_data = staged->published_index_has_raw_data;
    committer.Publish(delta, op_ctx);
}

// A same-source rebind can keep a field estimate, not a share of an old group.
static void
DropStaleRawEstimate(RuntimeResourceState& runtime,
                     FieldId id,
                     bool is_replace,
                     const SealedFieldLayout& previous,
                     const SealedFieldLayout& next) {
    auto& estimates = runtime.variable_fields_avg_size;
    const auto it = estimates.find(id);
    if (it != estimates.end() &&
        (it->second.group_share || is_replace || !previous.has_field(id) ||
         previous[id].get_data_type() != next[id].get_data_type() ||
         previous[id].get_external_field() != next[id].get_external_field() ||
         previous.get_storage_column_name(id) !=
             next.get_storage_column_name(id))) {
        estimates.erase(it);
    }
}

void
ChunkedSegmentSealedImpl::AttachLazyColumnGroup(
    const std::shared_ptr<milvus_storage::api::Reader>& reader,
    const std::shared_ptr<const std::vector<std::string>>& column_group_columns,
    const ManifestLoadTask& task,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    bool enable_async_load,
    bool is_replace,
    StagedStateCommitter& committer) {
    const auto index = task.action.group_id;
    const auto& milvus_field_ids = task.action.field_ids;
    const auto& field_metas = task.field_metas;
    const auto& policy = task.action.policy.fields;
    const bool use_mmap = policy.enable_mmap;
    AssertInfo(reader != nullptr,
               "lazy manifest reader context is not ready, segment {}, cg {}",
               id_,
               index);

    auto needed_columns =
        GetStorageColumnNames(schema_snapshot, milvus_field_ids);
    auto struct_projections =
        GetStructProjections(schema_snapshot, field_metas);
    auto physical_column_field_ids = GetStorageColumnFieldIds(
        schema_snapshot, milvus_field_ids, struct_projections);

    ColumnGroupMaterializationParams build_context{
        .segment_id = id_,
        .original_column_group_index = index,
        .reader = reader,
        .size_estimate_state = task.size_estimate_state,
        .column_group_columns = column_group_columns,
        .needed_columns = needed_columns,
        .field_metas = field_metas,
        .physical_column_field_ids = std::move(physical_column_field_ids),
        .struct_projections = std::move(struct_projections),
        .use_mmap = use_mmap,
        .enable_async_load = enable_async_load,
        .mmap_populate = policy.mmap_populate,
        .writeback_mode =
            (policy.mmap_writeback ? MmapChunkWritebackMode::FdatasyncOnFinish
                                   : MmapChunkWritebackMode::Disabled),
        .mmap_dir_path = policy.mmap_dir_path,
        .load_priority = segment_load_info.GetPriority(),
        .cache_key_suffix = std::to_string(milvus_field_ids.front().get()),
        .fallback_bytes_per_row = segment_load_info.GetEstimatedBytesPerRow(),
        .insert_channel = segment_load_info.GetInsertChannel(),
    };
    auto lazy_group = std::make_shared<ChunkedColumnGroup>(
        segment_load_info.GetNumOfRows(),
        milvus_field_ids.size(),
        [context = std::move(build_context)](milvus::OpContext* op_ctx) {
            return CreateColumnGroupTranslator(context, op_ctx);
        });

    std::vector<std::pair<FieldId, std::shared_ptr<ColumnInterface>>> columns;
    columns.reserve(milvus_field_ids.size());

    for (const auto& field_id : milvus_field_ids) {
        const auto& field_meta = field_metas.at(field_id);
        auto column = std::make_shared<ProxyChunkColumn>(
            lazy_group, field_id, field_meta);
        columns.emplace_back(field_id, column);
    }

    committer.Commit(
        [&](RuntimeResourceState& target_runtime, PublishedSegmentState&) {
            std::unique_lock lck(mutex_);
            for (const auto& [field_id, column] : columns) {
                RegisterStructElementOffsetsForField(
                    field_metas.at(field_id), target_runtime, is_replace);
                committer.BindColumnLocked(field_id, column, is_replace);
                if (is_replace || use_mmap ||
                    target_runtime.mmap_field_ids.contains(field_id)) {
                    DropStaleRawEstimate(target_runtime,
                                         field_id,
                                         is_replace,
                                         *committer.previous()->fields,
                                         *schema_snapshot);
                }
                if (use_mmap) {
                    target_runtime.mmap_field_ids.insert(field_id);
                } else {
                    target_runtime.mmap_field_ids.erase(field_id);
                }
            }

            update_row_count(target_runtime, segment_load_info.GetNumOfRows());
        });

    LOG_DEBUG(
        "[StorageV3] attached lazy manifest task, segment {}, cg {}, fields "
        "{}",
        id_,
        index,
        FormatFieldIds(milvus_field_ids));
}

void
ChunkedSegmentSealedImpl::LoadColumnGroups(
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer,
    const LoadDiff& diff) {
    milvus::monitor::QueryStageTimer batch_timer(
        milvus::monitor::QueryStage::LoadColumnGroupsBatch);
    const auto load_cg_start = std::chrono::high_resolution_clock::now();
    CheckCancellation(
        op_ctx, id_, "ChunkedSegmentSealedImpl::LoadColumnGroups()");
    const auto& storage_properties =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance();
    auto properties = storage_properties.GetProperties(
        {.talon_stage = milvus::storage::kTalonStageLoadOpen});
    const auto column_groups = segment_load_info.GetColumnGroups();

    // No-raw-data segments skip every external data column below; any loaded
    // column groups belong to Milvus internal storage and must not depend on
    // external storage credentials or broker policies during cold Load/Reopen.
    if (schema_snapshot->is_external_collection() &&
        !schema_snapshot->is_no_raw_data_mode()) {
        auto external_properties =
            std::make_shared<milvus_storage::api::Properties>(*properties);
        InjectExternalSpecProperties(*external_properties,
                                     segment_load_info.GetCollectionID(),
                                     schema_snapshot->get_external_source(),
                                     schema_snapshot->get_external_spec());
        properties = std::move(external_properties);
    }

    if (schema_snapshot->is_no_raw_data_mode() &&
        diff.column_groups_to_load.empty() &&
        diff.column_groups_to_lazyload.empty()) {
        committer.Commit(
            [&](RuntimeResourceState& runtime, PublishedSegmentState&) {
                if (is_replace) {
                    runtime.reader.reset();
                }
                SynthesizeExternalSystemFields(
                    segment_load_info, schema_snapshot, &runtime);
            });
        return;
    }

    const auto needed_columns = schema_snapshot->GetExternalColumnNames();
    const auto reader = std::shared_ptr<milvus_storage::api::Reader>(
        milvus_storage::api::Reader::create(column_groups,
                                            /*arrow_schema=*/nullptr,
                                            needed_columns,
                                            properties));
    storage::SetManifestKeyRetriever(
        *reader, schema_snapshot->NeedsManifestKeyRetriever());
    committer.Commit([reader](RuntimeResourceState& runtime,
                              PublishedSegmentState&) mutable {
        runtime.reader = std::move(reader);
    });

    const auto reader_create_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::high_resolution_clock::now() - load_cg_start)
            .count();
    LOG_INFO(
        "[LoadColumnGroups] segment {} reader created in {}ms, {} column "
        "groups",
        id_,
        reader_create_ms,
        column_groups->size());

    LoadColumnGroups(column_groups,
                     properties,
                     diff.column_groups_to_load,
                     diff.column_groups_to_lazyload,
                     diff.column_group_formats,
                     segment_load_info,
                     schema_snapshot,
                     op_ctx,
                     is_replace,
                     committer);
    if (schema_snapshot->is_external_collection()) {
        // New aliases lack a prior field ID. Struct siblings share the
        // physical column but not the external child path.
        using AliasKey = std::tuple<std::string, std::string_view, DataType>;
        const auto key = [](const SealedFieldLayout& layout, FieldId id) {
            const auto& meta = layout[id];
            return AliasKey{layout.get_storage_column_name(id),
                            std::string_view(meta.get_external_field()),
                            meta.get_data_type()};
        };
        std::map<AliasKey, RuntimeResourceState::VariableFieldSize> aliases;
        const auto& old = committer.previous();
        const bool can_restore =
            !is_replace && old->runtime &&
            !old->runtime->variable_fields_avg_size.empty();
        std::vector<FieldId> stored;
        if (can_restore) {
            const auto& ids = schema_snapshot->get_field_ids();
            stored.assign(ids.begin(), ids.end());
            const auto& staged = *committer.runtime();
            const auto& sizes = staged.variable_fields_avg_size;
            std::erase_if(stored, [&](FieldId id) {
                const auto it = sizes.find(id);
                return (it != sizes.end() && !it->second.group_share &&
                        it->second.avg_bytes > 0) ||
                       !staged.fields.contains(id) ||
                       !schema_snapshot->IsExternalDataField(id) ||
                       !IsVariableDataType(
                           (*schema_snapshot)[id].get_data_type());
            });
        }
        if (can_restore && !stored.empty()) {
            const auto& sizes = old->runtime->variable_fields_avg_size;
            for (auto id : old->fields->get_field_ids()) {
                const auto it = sizes.find(id);
                if (it != sizes.end() && !it->second.group_share &&
                    it->second.avg_bytes > 0 &&
                    it->second.rows == segment_load_info.GetNumOfRows() &&
                    old->fields->IsExternalDataField(id)) {
                    aliases.try_emplace(key(*old->fields, id), it->second);
                }
            }
        }
        committer.Commit(
            [&](RuntimeResourceState& runtime, PublishedSegmentState&) {
                SynthesizeExternalSystemFields(
                    segment_load_info, schema_snapshot, &runtime);
                if (aliases.empty()) {
                    return;
                }
                auto& sizes = runtime.variable_fields_avg_size;
                for (auto id : stored) {
                    const auto it = aliases.find(key(*schema_snapshot, id));
                    if (it != aliases.end() && runtime.fields.contains(id)) {
                        // New mmap and lazy bindings can have no entry at all.
                        auto& estimate = sizes[id];
                        estimate = it->second;
                        estimate.indirect = true;
                    }
                }
            });
    }
}

void
ChunkedSegmentSealedImpl::SynthesizeExternalSystemFields(
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    RuntimeResourceState* runtime) {
    AssertInfo(runtime != nullptr,
               "runtime must not be null when synthesizing external system "
               "fields for segment {}",
               id_);

    auto get_runtime_column =
        [&](FieldId field_id) -> std::shared_ptr<ColumnInterface> {
        auto it = runtime->fields.find(field_id);
        if (it != runtime->fields.end()) {
            return it->second;
        }
        return nullptr;
    };
    auto pk_field_id = schema_snapshot->get_primary_field_id().value();
    int64_t num_rows = segment_load_info.GetNumOfRows();
    if (num_rows == 0) {
        runtime->ReleaseColumnMemory(pk_field_id);
        runtime->fields.erase(pk_field_id);
        runtime->pk_index_slot.reset();
        runtime->virtual_pk2offset.reset();
        if (!schema_snapshot->IsExternalDataField(pk_field_id)) {
            runtime->virtual_pk2offset =
                std::make_shared<const VirtualPKOffsetMap>(id_, 0);
        }
        auto timestamps = std::make_shared<TimestampData>();
        timestamps->InitFromOwnedData({});
        runtime->timestamps = std::move(timestamps);
        runtime->timestamp_index = std::make_shared<const TimestampIndex>();
        runtime->timestamp_index_slot.reset();
        {
            std::unique_lock lck(mutex_);
            update_row_count(*runtime, 0);
        }
        return;
    }

    if (!schema_snapshot->IsExternalDataField(pk_field_id)) {
        // 1. VirtualPKChunkedColumn for the synthetic primary key.
        //    This is lazy; data is only materialized if DataOfChunk/Span is called.
        auto virtual_pk =
            std::make_shared<VirtualPKChunkedColumn>(id_, num_rows);
        runtime->ReleaseColumnMemory(pk_field_id);
        runtime->fields.insert_or_assign(pk_field_id, virtual_pk);

        // 2. PK to offset index using VirtualPKOffsetMap (zero storage).
        //    Virtual PK = (seg_id << 32) | offset, so pk to offset is a simple
        //    bit-extract. This replaces the OffsetOrderedArray that would
        //    otherwise store num_rows (pk, offset) pairs (~17 GB for 1B rows).
        runtime->virtual_pk2offset =
            std::make_shared<const VirtualPKOffsetMap>(id_, num_rows);
        runtime->pk_index_slot.reset();
    } else {
        AssertInfo(
            get_runtime_column(pk_field_id) != nullptr,
            "external primary key column {} is not loaded for segment {}",
            pk_field_id.get(),
            id_);
    }

    if (schema_snapshot->RequiresSourceInsertTimestamps()) {
        // Real-PK milvus-table segments load source deltalogs. Those deltas use
        // source delete timestamps, so the insert side must keep source row
        // timestamps too; otherwise a delete-before-reinsert sequence would
        // incorrectly hide the reinserted row.
        AssertInfo(
            get_runtime_column(TimestampFieldID) != nullptr,
            "source timestamp column is not loaded for milvus-table segment {}",
            id_);
    } else {
        // Synthetic timestamps: constant mode (all 0; rows always visible).
        // No data is materialized, saving ~8 GB for 1B-row external tables.
        auto timestamps = std::make_shared<TimestampData>();
        timestamps->InitConstant(num_rows, 0);
        runtime->timestamps = timestamps;
        runtime->timestamp_index = std::make_shared<const TimestampIndex>();
        runtime->timestamp_index_slot.reset();
    }

    // Row count
    {
        std::unique_lock lck(mutex_);
        update_row_count(*runtime, num_rows);
    }
}

void
ChunkedSegmentSealedImpl::SynthesizeExternalSystemFields(
    RuntimeResourceState* runtime) {
    AssertInfo(runtime != nullptr,
               "runtime must not be null when synthesizing external system "
               "fields for segment {}",
               id_);
    auto snapshot = CapturePublishedState();
    SynthesizeExternalSystemFields(
        *snapshot->load_info, snapshot->fields, runtime);
}

namespace {

// A column group or field-binlog group may contain multiple fields but has only
// one translator warmup policy. Accumulate per-field policies into the most
// aggressive group policy: sync > async > disable. Empty means no field has
// provided an explicit warmup setting yet, so downstream logic may still fall
// back to global config.
void
AccumulateWarmupPolicyForGroup(const std::string& policy,
                               std::string& aggregated_warmup_policy) {
    if (policy.empty()) {
        return;
    }

    if (policy == "sync") {
        aggregated_warmup_policy = "sync";
    } else if (policy == "async" && aggregated_warmup_policy != "sync") {
        aggregated_warmup_policy = "async";
    } else if (policy == "disable" && aggregated_warmup_policy.empty()) {
        aggregated_warmup_policy = "disable";
    }
}

struct FileMetadataLoadResult {
    milvus_storage::RowGroupMetadataVector row_group_meta;
    // per field_id → one deep-owning skip metric per row group (positional; a
    // row group with no usable statistics carries a NoneFieldChunkMetrics that
    // never skips). Built here, while the reader is alive, so the BYTE_ARRAY
    // min/max views inside parquet::Statistics never outlive the reader.
    std::map<int64_t,
             std::vector<std::shared_ptr<const index::FieldChunkMetrics>>>
        per_field_row_group_metrics;
};

struct SkipStatsFieldSelection {
    bool skip_index_enabled = false;
    std::vector<std::pair<FieldId, DataType>> fields_for_stats;
};

// Exactly the data types SkipIndexStatsBuilder::Build produces real (non-NONE)
// metrics for. Kept in lock-step with that switch: a type outside this list
// yields NONE metrics (never skips), so collecting it would add metadata
// without pruning benefit. Notably STRING
// and TEXT are string types that Build does NOT handle (only VARCHAR does), and
// TIMESTAMPTZ has no case either.
inline bool
IsStatsSkippableType(DataType data_type) {
    switch (data_type) {
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
        case DataType::FLOAT:
        case DataType::DOUBLE:
        case DataType::VARCHAR:
            return true;
        default:
            return false;
    }
}

// Decide which fields get a footer-statistics skip index for this load. Only
// when the flag is on, and only for types the stats skip index can actually
// prune (IsStatsSkippableType) -- everything else would build NONE metrics.
SkipStatsFieldSelection
CollectSkipStatsFields(
    const std::vector<FieldId>& milvus_field_ids,
    const std::unordered_map<FieldId, FieldMeta>& field_metas) {
    SkipStatsFieldSelection selection;
    selection.skip_index_enabled = ENABLE_PARQUET_STATS_SKIP_INDEX;
    if (!selection.skip_index_enabled) {
        return selection;
    }
    for (auto field_id : milvus_field_ids) {
        auto data_type = field_metas.at(field_id).get_data_type();
        if (!IsStatsSkippableType(data_type)) {
            continue;
        }
        selection.fields_for_stats.emplace_back(field_id, data_type);
    }
    return selection;
}

}  // namespace

LoadedGroupChunkMetadata
LoadGroupChunkMetadata(
    const std::vector<std::string>& insert_files,
    const std::vector<std::pair<FieldId, DataType>>& fields_for_stats,
    const std::string& debug_key) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::HIGH);

    std::vector<folly::SemiFuture<FileMetadataLoadResult>> futures;
    futures.reserve(insert_files.size());
    for (const auto& file : insert_files) {
        // Futures are always joined below before this function returns, so
        // capturing loader inputs by reference is safe here.
        futures.push_back(
            folly::via(&pool, [&fs, file, &fields_for_stats, &debug_key]() {
                auto result = milvus_storage::FileRowGroupReader::Make(
                    fs,
                    file,
                    milvus_storage::DEFAULT_READ_BUFFER_SIZE,
                    storage::GetReaderProperties(),
                    storage::GetArrowReaderProperties());
                if (!result.ok()) {
                    ThrowInfo(
                        milvus::storage::ArrowStatusToErrorCode(
                            result.status()),
                        "[StorageV2] Failed to create file row group reader: " +
                            result.status().ToString());
                }

                auto reader = result.ValueOrDie();
                FileMetadataLoadResult load_result;
                auto file_metadata = reader->file_metadata();
                load_result.row_group_meta =
                    file_metadata->GetRowGroupMetadataVector();

                if (!fields_for_stats.empty()) {
                    auto field_id_mapping = file_metadata->GetFieldIDMapping();
                    auto parquet_metadata = file_metadata->GetParquetMetadata();
                    auto num_row_groups = parquet_metadata->num_row_groups();
                    // The metrics are positional (one entry per row group) and get
                    // mapped 1:1 onto cells downstream. But the cell layout is
                    // derived from the private ROW_GROUP_META_KEY vector
                    // (load_result.row_group_meta), while num_row_groups comes from
                    // the parquet footer: two independent sources that can disagree
                    // on a malformed/truncated footer. If they disagree here, any
                    // metric we build would land on the wrong cell and prune a row
                    // that actually matches. Leave no metrics for this file; the
                    // aggregate metrics-vs-cells count check in GroupChunkTranslator
                    // then disables pruning for the whole field (fail open), rather
                    // than risk a misaligned bound.
                    if (num_row_groups ==
                        static_cast<int>(load_result.row_group_meta.size())) {
                        // Build the deep-owning skip metrics HERE, while `reader`
                        // (and so its parquet FileMetaData) is alive: for BYTE_ARRAY
                        // columns parquet::Statistics exposes min/max as
                        // string_views aliasing the thrift metadata owned by the
                        // FileMetaData. Letting a Statistics escape this lambda and
                        // reading min()/max() later is a use-after-free that yields
                        // garbage skip bounds. Build() deep-copies everything it
                        // needs, so the metrics are safe to hand out after the
                        // reader closes.
                        index::SkipIndexStatsBuilder skip_builder;
                        for (const auto& [field_id, data_type] :
                             fields_for_stats) {
                            auto it = field_id_mapping.find(field_id.get());
                            AssertInfo(
                                it != field_id_mapping.end(),
                                "field id {} not found in field id mapping",
                                field_id.get());
                            auto& per_rg =
                                load_result.per_field_row_group_metrics
                                    [field_id.get()];
                            per_rg.reserve(num_row_groups);
                            for (int i = 0; i < num_row_groups; ++i) {
                                auto column_chunk =
                                    parquet_metadata->RowGroup(i)->ColumnChunk(
                                        it->second.col_index);
                                per_rg.emplace_back(skip_builder.Build(
                                    data_type,
                                    column_chunk->is_stats_set()
                                        ? column_chunk->statistics()
                                        : nullptr));
                            }
                        }
                    }
                }

                auto status = reader->Close();
                if (!status.ok()) {
                    ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                              "[StorageV2] metadata loader {} failed to close "
                              "file reader for {} with error {}",
                              debug_key,
                              file,
                              status.ToString());
                }
                return load_result;
            }).semi());
    }

    auto futures_guard = folly::makeGuard([&futures]() {
        for (auto& future : futures) {
            if (future.valid()) {
                try {
                    std::move(future).get();
                } catch (...) {
                }
            }
        }
    });

    LoadedGroupChunkMetadata metadata;
    metadata.row_group_meta_list.reserve(insert_files.size());

    for (auto& future : futures) {
        auto load_result = std::move(future).get();
        metadata.row_group_meta_list.push_back(
            std::move(load_result.row_group_meta));
        // Keep the metrics positional: one entry per row group in file order,
        // a NoneFieldChunkMetrics (never skipped) where the footer carried no
        // usable statistics. The caller maps them 1:1 onto cells (it forces one
        // row group per cell), so holes cannot shift later metrics onto the
        // wrong cell and the aligned cells still prune.
        for (const auto& [field_id, data_type] : fields_for_stats) {
            auto& metrics_vec = metadata.skip_metrics_by_field[field_id.get()];
            auto it =
                load_result.per_field_row_group_metrics.find(field_id.get());
            if (it == load_result.per_field_row_group_metrics.end()) {
                continue;
            }
            for (auto& metrics : it->second) {
                metrics_vec.push_back(std::move(metrics));
            }
        }
    }

    return metadata;
}

namespace {

// Everything both storage-v2 column-group load overloads must decide before
// constructing a GroupChunkTranslator. Kept in one place so the force-packing
// rationale cannot drift between the two otherwise identical call sites.
struct GroupChunkPackingPlan {
    std::vector<milvus_storage::RowGroupMetadataVector> row_group_meta_list;
    storagev2translator::SkipMetricsByField skip_metrics_by_field;
    // The startup flag alone controls packing, independently of whether
    // footer statistics are available. Disabled allows target-size packing.
    bool force_one_row_group_per_cell = true;
};

GroupChunkPackingPlan
PlanGroupChunkPacking(const std::vector<FieldId>& milvus_field_ids,
                      const std::unordered_map<FieldId, FieldMeta>& field_metas,
                      const std::vector<std::string>& insert_files,
                      const std::string& debug_key) {
    const auto selection =
        CollectSkipStatsFields(milvus_field_ids, field_metas);
    auto metadata = LoadGroupChunkMetadata(
        insert_files, selection.fields_for_stats, debug_key);

    GroupChunkPackingPlan plan;
    plan.force_one_row_group_per_cell = selection.skip_index_enabled;
    plan.row_group_meta_list = std::move(metadata.row_group_meta_list);
    plan.skip_metrics_by_field = std::move(metadata.skip_metrics_by_field);
    if (plan.skip_metrics_by_field.empty()) {
        return plan;
    }
    size_t total_row_groups = 0;
    for (const auto& file_metadata : plan.row_group_meta_list) {
        total_row_groups += file_metadata.size();
    }
    for (auto it = plan.skip_metrics_by_field.begin();
         it != plan.skip_metrics_by_field.end();) {
        const auto& metrics = it->second;
        const bool can_prune =
            metrics.size() == total_row_groups &&
            std::any_of(metrics.begin(), metrics.end(), [](const auto& metric) {
                return metric != nullptr &&
                       (metric->HasUsableStats() ||
                        metric->GetNullState() ==
                            index::FieldChunkMetrics::NullState::AllNulls);
            });
        if (!can_prune) {
            it = plan.skip_metrics_by_field.erase(it);
        } else {
            ++it;
        }
    }
    return plan;
}

}  // namespace

void
ChunkedSegmentSealedImpl::load_column_group_data_internal(
    const LoadFieldDataInfo& load_info,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    size_t num_rows = storage::GetNumRowsForLoadInfo(load_info);
    ArrowSchemaPtr arrow_schema = schema_snapshot->ConvertToArrowSchema();

    for (auto& [id, info] : load_info.field_infos) {
        const auto& policy = info.load_policy.value();
        const auto writeback_mode =
            policy.mmap_writeback ? MmapChunkWritebackMode::FdatasyncOnFinish
                                  : MmapChunkWritebackMode::Disabled;
        AssertInfo(info.row_count > 0,
                   "[StorageV2] The row count of field data is 0");

        auto column_group_id = FieldId(id);
        auto insert_files = info.insert_files;
        storage::SortByPath(insert_files);
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();

        milvus_storage::FieldIDList field_id_list;
        if (info.child_field_ids.size() == 0) {
            field_id_list = storage::GetFieldIDList(
                column_group_id, insert_files[0], arrow_schema, fs);
        } else {
            field_id_list = milvus_storage::FieldIDList(info.child_field_ids);
        }

        bool merged_in_load_list = false;
        std::vector<FieldId> milvus_field_ids;
        milvus_field_ids.reserve(field_id_list.size());
        for (int i = 0; i < field_id_list.size(); ++i) {
            auto fid = FieldId(field_id_list.Get(i));
            if (!schema_snapshot->has_field(fid)) {
                continue;
            }
            milvus_field_ids.emplace_back(fid);
            merged_in_load_list =
                merged_in_load_list || schema_snapshot->ShouldLoadField(fid);
        }
        if (milvus_field_ids.empty()) {
            continue;
        }

        const auto& mmap_dir_path = policy.mmap_dir_path;
        auto column_group_info = FieldDataInfo(column_group_id.get(),
                                               num_rows,
                                               mmap_dir_path,
                                               merged_in_load_list,
                                               load_info.shard);
        LOG_INFO(
            "[StorageV2] segment {} loads column group {} with field ids "
            "{} "
            "with "
            "num_rows "
            "{} mmap_dir_path={}",
            this->get_segment_id(),
            column_group_id.get(),
            field_id_list.ToString(),
            num_rows,
            mmap_dir_path);

        auto field_metas = schema_snapshot->get_field_metas(milvus_field_ids);
        const auto& warmup_policy = policy.warmup_policy;

        auto packing = PlanGroupChunkPacking(
            milvus_field_ids,
            field_metas,
            insert_files,
            fmt::format(
                "seg_{}_cg_{}", get_segment_id(), column_group_id.get()));

        auto translator =
            std::make_unique<storagev2translator::GroupChunkTranslator>(
                get_segment_id(),
                GroupChunkType::DEFAULT,
                field_metas,
                column_group_info,
                fs,
                std::move(insert_files),
                std::move(packing.row_group_meta_list),
                policy.enable_mmap,
                policy.mmap_populate,
                milvus_field_ids.size(),
                load_info.load_priority,
                warmup_policy,
                writeback_mode,
                packing.force_one_row_group_per_cell,
                std::move(packing.skip_metrics_by_field));
        auto chunked_column_group =
            std::make_shared<ChunkedColumnGroup>(std::move(translator), op_ctx);

        BindRawColumnGroup(chunked_column_group,
                           milvus_field_ids,
                           field_metas,
                           num_rows,
                           policy.enable_mmap,
                           policy.timestamp_warmup_policy,
                           segment_load_info,
                           schema_snapshot,
                           op_ctx,
                           is_replace,
                           committer);
    }
}

void
ChunkedSegmentSealedImpl::load_field_data_internal(
    const LoadFieldDataInfo& load_info,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    SCOPE_CGO_CALL_METRIC();

    size_t num_rows = storage::GetNumRowsForLoadInfo(load_info);
    committer.Commit([num_rows](RuntimeResourceState& runtime,
                                PublishedSegmentState&) {
        AssertInfo(
            runtime.row_count == 0 || runtime.row_count == num_rows,
            "staged row count is not equal to num_rows of LoadFieldDataInfo");
    });

    for (auto& [id, info] : load_info.field_infos) {
        const auto& policy = info.load_policy.value();
        const auto writeback_mode =
            policy.mmap_writeback ? MmapChunkWritebackMode::FdatasyncOnFinish
                                  : MmapChunkWritebackMode::Disabled;
        AssertInfo(info.row_count > 0, "The row count of field data is 0");

        auto field_id = FieldId(id);

        const auto& mmap_dir_path = policy.mmap_dir_path;
        auto field_data_info =
            FieldDataInfo(field_id.get(),
                          num_rows,
                          mmap_dir_path,
                          schema_snapshot->ShouldLoadField(field_id),
                          load_info.shard);
        LOG_INFO("segment {} loads field {} with num_rows {}, sorted by pk {}",
                 this->get_segment_id(),
                 field_id.get(),
                 num_rows,
                 is_sorted_by_pk_);

        if (SystemProperty::Instance().IsSystem(field_id)) {
            auto insert_files = info.insert_files;
            storage::SortByPath(insert_files);
            LoadArrowReaderFromRemote(insert_files,
                                      field_data_info.arrow_reader_channel,
                                      load_info.load_priority);

            LOG_INFO("segment {} submits load field {} task to thread pool",
                     this->get_segment_id(),
                     field_id.get());
            auto system_field_type =
                SystemProperty::Instance().GetSystemFieldType(field_id);
            if (system_field_type == SystemFieldType::Timestamp) {
                std::vector<Timestamp> timestamps(num_rows);
                int64_t offset = 0;
                FieldMeta field_meta(FieldName(""),
                                     FieldId(0),
                                     DataType::INT64,
                                     false,
                                     std::nullopt);
                std::shared_ptr<milvus::ArrowDataWrapper> r;
                while (field_data_info.arrow_reader_channel->pop(r)) {
                    auto array_vec = read_single_column_batches(r->reader);
                    auto chunk = create_chunk(field_meta, array_vec);
                    auto chunk_ptr = static_cast<FixedWidthChunk*>(chunk.get());
                    milvus::fastmem::FastMemcpy(
                        timestamps.data() + offset,
                        static_cast<const Timestamp*>(chunk_ptr->Span().data()),
                        chunk_ptr->Span().row_count() *
                            sizeof(*timestamps.data()));
                    offset += chunk_ptr->Span().row_count();
                }

                if (commit_ts_ != 0) {
                    std::fill(timestamps.begin(), timestamps.end(), commit_ts_);
                }
                auto timestamp_index = std::make_shared<const TimestampIndex>(
                    BuildTimestampIndex(timestamps.data(), num_rows));
                auto timestamp_data = std::make_shared<TimestampData>();
                timestamp_data->InitFromOwnedData(std::move(timestamps));
                committer.Commit([this,
                                  timestamp_data = std::move(timestamp_data),
                                  timestamp_index = std::move(timestamp_index),
                                  num_rows](RuntimeResourceState& runtime,
                                            PublishedSegmentState&) mutable {
                    runtime.timestamps = std::move(timestamp_data);
                    runtime.timestamp_index = std::move(timestamp_index);
                    runtime.timestamp_index_slot.reset();
                    std::unique_lock lck(mutex_);
                    update_row_count(runtime, num_rows);
                });
            } else {
                AssertInfo(system_field_type == SystemFieldType::RowId,
                           "System field type of id column is not RowId");
                std::shared_ptr<milvus::ArrowDataWrapper> r;
                while (field_data_info.arrow_reader_channel->pop(r)) {
                }
                committer.Commit([this, num_rows](RuntimeResourceState& runtime,
                                                  PublishedSegmentState&) {
                    std::unique_lock lck(mutex_);
                    update_row_count(runtime, num_rows);
                });
            }
            LOG_INFO("segment {} loads system field {} mmap false done",
                     this->get_segment_id(),
                     field_id.get());
        } else {
            std::vector<storagev1translator::ChunkTranslator::FileInfo>
                file_infos;
            file_infos.reserve(info.insert_files.size());
            for (int i = 0; i < info.insert_files.size(); i++) {
                file_infos.emplace_back(
                    storagev1translator::ChunkTranslator::FileInfo{
                        info.insert_files[i],
                        info.entries_nums[i],
                        info.memory_sizes[i]});
            }

            storage::SortByPath(file_infos);

            const auto& field_meta = schema_snapshot->operator[](field_id);
            if (field_meta.is_native_list_array() &&
                load_info.storage_version < STORAGE_V2) {
                ThrowInfo(
                    ErrorCode::Unsupported,
                    "native-list ARRAY field {} is supported only by Storage "
                    "V2/V3",
                    field_id.get());
            }
            std::unique_ptr<cachinglayer::Translator<milvus::Chunk>>
                translator =
                    std::make_unique<storagev1translator::ChunkTranslator>(
                        this->get_segment_id(),
                        field_meta,
                        field_data_info,
                        std::move(file_infos),
                        policy.enable_mmap,
                        policy.mmap_populate,
                        load_info.load_priority,
                        policy.warmup_policy,
                        writeback_mode);

            auto data_type = field_meta.get_data_type();
            auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot(
                std::move(translator), op_ctx);
            auto column =
                MakeChunkedColumnBase(data_type, std::move(slot), field_meta);

            FieldBinding binding{field_meta, column};
            load_field_data_common({&binding, 1},
                                   num_rows,
                                   policy.enable_mmap,
                                   segment_load_info,
                                   schema_snapshot,
                                   op_ctx,
                                   is_replace,
                                   committer);
        }
    }
}

void
ChunkedSegmentSealedImpl::LoadDeletedRecord(const LoadDeletedRecordInfo& info) {
    SCOPE_CGO_CALL_METRIC();

    AssertInfo(info.row_count > 0, "The row count of deleted record is 0");
    AssertInfo(info.primary_keys, "Deleted primary keys is null");
    AssertInfo(info.timestamps, "Deleted timestamps is null");
    // step 1: get pks and timestamps
    auto field_id = primary_key_field_id_;
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    int64_t size = info.row_count;
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, primary_key_type_, *info.primary_keys);
    auto timestamps = reinterpret_cast<const Timestamp*>(info.timestamps);

    // step 2: push delete info to delete_record
    deleted_record_->LoadPush(std::move(pks), timestamps);
}

void
ChunkedSegmentSealedImpl::AddFieldDataInfoForSealed(
    const LoadFieldDataInfo& field_data_info) {
    // copy assignment
    field_data_info_ = field_data_info;
}

int64_t
ChunkedSegmentSealedImpl::num_chunk_data(FieldId field_id,
                                         OpContext* op_ctx) const {
    auto snapshot = CapturePublishedState();
    if (!get_bit(snapshot->field_data_ready_bitset, field_id)) {
        return 0;
    }
    auto column = get_chunk_column(snapshot->runtime, field_id);
    if (column) {
        column->Prepare(op_ctx);
    }
    return column ? column->num_chunks() : 1;
}

int64_t
ChunkedSegmentSealedImpl::num_chunk(FieldId field_id) const {
    auto snapshot = CapturePublishedState();
    if (!get_bit(snapshot->field_data_ready_bitset, field_id)) {
        return 1;
    }
    auto column = get_chunk_column(snapshot->runtime, field_id);
    return column ? column->num_chunks() : 1;
}

int64_t
ChunkedSegmentSealedImpl::size_per_chunk() const {
    return get_row_count();
}

int64_t
ChunkedSegmentSealedImpl::chunk_size(FieldId field_id,
                                     int64_t chunk_id,
                                     OpContext* op_ctx) const {
    auto snapshot = CapturePublishedState();
    if (!get_bit(snapshot->field_data_ready_bitset, field_id)) {
        return 0;
    }
    auto column = get_chunk_column(snapshot->runtime, field_id);
    if (column) {
        column->Prepare(op_ctx);
    }
    return column ? column->chunk_row_nums(chunk_id)
                  : snapshot->runtime->row_count;
}

std::pair<int64_t, int64_t>
ChunkedSegmentSealedImpl::get_chunk_by_offset(FieldId field_id,
                                              int64_t offset,
                                              OpContext* op_ctx) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireChunkColumn(
        *snapshot, field_id, "must exist when getting chunk by offset");
    column->Prepare(op_ctx);
    return column->GetChunkIDByOffset(offset);
}

int64_t
ChunkedSegmentSealedImpl::num_rows_until_chunk(FieldId field_id,
                                               int64_t chunk_id,
                                               OpContext* op_ctx) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireChunkColumn(
        *snapshot, field_id, "must exist when getting rows until chunk");
    column->Prepare(op_ctx);
    return column->GetNumRowsUntilChunk(chunk_id);
}

bool
ChunkedSegmentSealedImpl::is_mmap_field(FieldId field_id) const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr && runtime->mmap_field_ids.find(field_id) !=
                                     runtime->mmap_field_ids.end();
}

void
ChunkedSegmentSealedImpl::prefetch_chunks_locked(milvus::OpContext* op_ctx,
                                                 FieldId field_id) const {
    auto snapshot = CapturePublishedState();
    if (auto field = get_column(snapshot->runtime, field_id)) {
        const auto* column = dynamic_cast<const ChunkStorage*>(field.get());
        if (!column) {
            if (field->NumRows() != 0) {
                auto options = ScanOptions::ForData(0, TargetType::None);
                options.prefetch = true;
                field->Scan(op_ctx, options);
            }
            return;
        }
        // num_chunks may synchronously open a cold manifest reader.
        milvus::monitor::QueryStageTimer prepare_timer(
            milvus::monitor::QueryStage::FieldPrefetchPrepare);
        auto num_chunks = column->num_chunks();
        std::vector<int64_t> ids(num_chunks);
        std::iota(ids.begin(), ids.end(), 0);
        prepare_timer.End();
        // Includes cache admission, storage I/O, conversion and publication.
        milvus::monitor::QueryStageTimer load_timer(
            milvus::monitor::QueryStage::FieldPrefetchLoad);
        column->PrefetchChunks(op_ctx, ids);
    }
}

void
ChunkedSegmentSealedImpl::PrefetchTimestamps(milvus::OpContext* op_ctx) const {
    std::shared_lock lck(mutex_);
    prefetch_chunks_locked(op_ctx, TimestampFieldID);
}

std::shared_ptr<milvus::exec::SimpleGeometryCache>
ChunkedSegmentSealedImpl::GetGeometryCache(FieldId field_id) const {
    auto snapshot = CapturePublishedState();
    if (snapshot == nullptr || snapshot->runtime == nullptr) {
        return nullptr;
    }
    auto it = snapshot->runtime->geometry_caches.find(field_id);
    return it != snapshot->runtime->geometry_caches.end() ? it->second
                                                          : nullptr;
}

void
ChunkedSegmentSealedImpl::ApplyFieldValidData(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    int64_t offset,
    int64_t size,
    TargetBitmapView valid_result) const {
    if (size == 0) {
        return;
    }

    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot, field_id, "column must exist when validity is requested");
    if (!column->IsNullable()) {
        return;
    }

    column->ApplyValidDataInChunk(op_ctx, chunk_id, offset, size, valid_result);
}

void
ChunkedSegmentSealedImpl::ApplyFieldValidDataByRange(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t logical_offset,
    int64_t count,
    TargetBitmapView valid_result,
    const SegmentReadSnapshot* read_snapshot) const {
    if (count == 0) {
        return;
    }

    auto snapshot = StateForRead(read_snapshot);
    auto& field_meta = snapshot->fields->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    if (IsOrdinaryVectorDataType(field_meta.get_data_type())) {
        auto index_reader =
            CreateIndexReader(op_ctx, snapshot->runtime, field_id);
        if (index_reader) {
            const auto* vec_index =
                dynamic_cast<const index::IVectorReader*>(index_reader.get());
            AssertInfo(vec_index != nullptr, "invalid vector reader");
            if (vec_index->HasValidData()) {
                vec_index->ApplyValidDataByRange(
                    logical_offset, count, valid_result);
                return;
            }
        }
    }

    auto column = RequireReadyColumn(
        *snapshot, field_id, "column must exist when validity is requested");
    if (!column->IsNullable()) {
        return;
    }

    std::vector<int64_t> offsets(count);
    for (int64_t i = 0; i < count; ++i) {
        offsets[i] = logical_offset + i;
    }
    TakeOptions options;
    options.offsets = OffsetView::From(offsets.data(), count);
    options.pin_policy = TakePinPolicy::Batch;
    auto result = column->Take(op_ctx, options);
    AssertInfo(result != nullptr,
               "field {} does not support validity take",
               field_id.get());
    for (int64_t i = 0; i < count; ++i) {
        if (!result->IsValid(i)) {
            valid_result[i] = false;
        }
    }
}

void
ChunkedSegmentSealedImpl::ApplyFieldValidDataByOffsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* offsets,
    int64_t count,
    TargetBitmapView valid_result,
    const SegmentReadSnapshot* read_snapshot) const {
    if (count == 0) {
        return;
    }

    auto snapshot = StateForRead(read_snapshot);
    auto& field_meta = snapshot->fields->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    if (IsOrdinaryVectorDataType(field_meta.get_data_type())) {
        auto index_reader =
            CreateIndexReader(op_ctx, snapshot->runtime, field_id);
        if (index_reader) {
            const auto* vec_index =
                dynamic_cast<const index::IVectorReader*>(index_reader.get());
            AssertInfo(vec_index != nullptr, "invalid vector reader");
            if (vec_index->HasValidData()) {
                vec_index->ApplyValidDataByOffsets(
                    offsets, count, valid_result);
                return;
            }
        }
    }

    auto column = RequireReadyColumn(
        *snapshot, field_id, "column must exist when validity is requested");
    if (!column->IsNullable()) {
        return;
    }

    TakeOptions options;
    options.offsets = OffsetView::From(offsets, count);
    options.pin_policy = TakePinPolicy::Batch;
    auto result = column->Take(op_ctx, options);
    AssertInfo(result != nullptr,
               "field {} does not support validity take",
               field_id.get());
    for (int64_t i = 0; i < count; ++i) {
        if (!result->IsValid(i)) {
            valid_result[i] = false;
        }
    }
}

cachinglayer::PinWrapper<SpanBase>
ChunkedSegmentSealedImpl::chunk_data_impl(milvus::OpContext* op_ctx,
                                          FieldId field_id,
                                          int64_t chunk_id) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_data_impl only used for chunk column field ");
    return column->Span(op_ctx, chunk_id);
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
ChunkedSegmentSealedImpl::chunk_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_array_view_impl only used for chunk column field ");
    return column->ArrayViews(op_ctx, chunk_id, offset_len);
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
ChunkedSegmentSealedImpl::chunk_array_value_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_array_value_view_impl only used for chunk column field ");
    return column->ArrayValueViews(op_ctx, chunk_id, offset_len);
}

cachinglayer::PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
ChunkedSegmentSealedImpl::chunk_vector_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_vector_array_view_impl only used for chunk column field ");
    return column->VectorArrayViews(op_ctx, chunk_id, offset_len);
}

cachinglayer::PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
ChunkedSegmentSealedImpl::chunk_string_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_string_view_impl only used for variable column field ");
    return column->StringViews(op_ctx, chunk_id, offset_len);
}

cachinglayer::PinWrapper<
    std::pair<std::vector<std::string_view>, FixedVector<bool>>>
ChunkedSegmentSealedImpl::chunk_string_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_view_by_offsets only used for variable column field ");
    return column->StringViewsByOffsets(op_ctx, chunk_id, offsets);
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
ChunkedSegmentSealedImpl::chunk_array_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_array_views_by_offsets only used for variable column field ");
    return column->ArrayViewsByOffsets(op_ctx, chunk_id, offsets);
}

cachinglayer::PinWrapper<
    std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
ChunkedSegmentSealedImpl::chunk_array_value_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    auto snapshot = CapturePublishedState();
    auto column = RequireReadyChunkColumn(
        *snapshot,
        field_id,
        "chunk_array_value_views_by_offsets only used for recursive ARRAY "
        "column field ");
    return column->ArrayValueViewsByOffsets(op_ctx, chunk_id, offsets);
}

int64_t
ChunkedSegmentSealedImpl::get_row_count() const {
    auto runtime = CaptureRuntimeResourceState();
    return runtime != nullptr ? runtime->row_count : 0;
}

size_t
ChunkedSegmentSealedImpl::GetMemoryUsageInBytes() const {
    const auto runtime = CaptureRuntimeResourceState();
    const auto map_bytes = runtime && runtime->source_location_map
                               ? runtime->source_location_map->MemoryUsage()
                               : 0;
    return stats_.mem_size.load() + deleted_record_->mem_size() + map_bytes;
}

int64_t
ChunkedSegmentSealedImpl::get_field_avg_size(FieldId field_id) const {
    return EstimateFieldSize(field_id).avg_bytes;
}

ChunkedSegmentSealedImpl::FieldSizeEstimate
ChunkedSegmentSealedImpl::EstimateFieldSize(FieldId field_id) const {
    return EstimateFieldSizeFromState(*CapturePublishedState(), field_id);
}

ChunkedSegmentSealedImpl::FieldSizeEstimate
ChunkedSegmentSealedImpl::EstimateFieldSizeFromState(
    const PublishedSegmentState& state, FieldId field_id) {
    AssertInfo(field_id.get() >= 0,
               "invalid field id, should be greater than or equal to 0");
    if (SystemProperty::Instance().IsSystem(field_id)) {
        if (field_id == TimestampFieldID || field_id == RowFieldID) {
            return {sizeof(int64_t), false};
        }
        ThrowInfo(FieldIDInvalid, "unsupported system field id");
    }
    if (state.fields->IsSourceLocationField(field_id)) {
        return {RequireSourceLocationMap(state).MaxLocationBytes(), false};
    }
    auto& field_meta = (*state.fields)[field_id];
    // Even fixed-width values can grow on the wire (e.g. INT8 as a varint).
    // A Raw alias can change the backing, but not the output limit.
    bool check_decoded_size =
        field_meta.get_local_format() == LOCAL_FORMAT_VORTEX;
    if (!IsVariableDataType(field_meta.get_data_type())) {
        return {static_cast<int64_t>(field_meta.get_sizeof()),
                check_decoded_size};
    }
    const auto& runtime = state.runtime;
    if (runtime == nullptr) {
        return {0, true};
    }
    const auto it = runtime->variable_fields_avg_size.find(field_id);
    const bool estimated = it != runtime->variable_fields_avg_size.end();
    const bool indirect = estimated && it->second.indirect;
    check_decoded_size |= indirect || (estimated && it->second.group_share);
    int64_t avg = estimated ? it->second.avg_bytes : 0;
    const auto field = runtime->fields.find(field_id);
    if (field != runtime->fields.end() &&
        !runtime->mmap_field_ids.contains(field_id)) {
        const auto* proxy =
            dynamic_cast<const ProxyChunkColumn*>(field->second.get());
        const bool grouped = proxy && proxy->IsInMultiFieldColumnGroup();
        check_decoded_size |= grouped;
        if (proxy && proxy->IsLazy() &&
            (!indirect || (proxy->IsMaterialized() && !grouped))) {
            const auto rows = proxy->NumRows();
            avg = rows == 0
                      ? 0
                      : static_cast<int64_t>(proxy->DataByteSize() / rows);
        }
    }
    return {avg, check_decoded_size || avg == 0};
}

void
ChunkedSegmentSealedImpl::set_field_avg_size(FieldId field_id,
                                             int64_t num_rows,
                                             int64_t field_size) {
    AssertInfo(field_id.get() >= 0,
               "invalid field id, should be greater than or equal to 0");
    AssertInfo(num_rows > 0,
               "The num rows of field data should be greater than 0");
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto current = CapturePublishedState();
    auto& field_meta = current->fields->operator[](field_id);
    if (!IsVariableDataType(field_meta.get_data_type())) {
        return;
    }
    auto runtime = CloneRuntimeResourceState(current->runtime);
    auto& field_info = runtime->variable_fields_avg_size[field_id];
    auto size = field_info.rows * field_info.avg_bytes + field_size;
    field_info.rows += num_rows;
    field_info.avg_bytes = size / field_info.rows;
    auto next = ClonePublishedState(current);
    next->runtime = ToConstRuntimeState(std::move(runtime));
    PublishStateOnline(std::move(next));
}

FieldSkipMetricsView
ChunkedSegmentSealedImpl::GetFieldSkipMetrics(FieldId field_id) const {
    return ColumnSkipMetrics(get_column(field_id));
}

std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
ChunkedSegmentSealedImpl::GetDataScanResources(FieldId field_id) const {
    auto column = get_column(field_id);
    auto view = ColumnSkipMetrics(column);
    return {std::move(column), std::move(view)};
}

int64_t
ChunkedSegmentSealedImpl::get_deleted_count() const {
    std::shared_lock lck(mutex_);
    return deleted_record_->deleted_row_count();
}

int64_t
ChunkedSegmentSealedImpl::get_real_count() const {
    // Physical statistics have no query Schema/TTL. Public count(*) executes
    // through the plan and applies the View's visibility semantics.
    auto rows = get_row_count();
    if (rows == 0) {
        return 0;
    }
    // Sealed row offsets are immutable. Serialized delete writers deduplicate
    // offsets before adding records, so this is a row count, not a message
    // count. The container maintains its size atomically; no bitmap scan or
    // timestamped query snapshot is needed, including after deltalog replay.
    return rows - get_deleted_count();
}

void
ChunkedSegmentSealedImpl::mask_with_delete(BitsetTypeView& bitset,
                                           int64_t ins_barrier,
                                           Timestamp timestamp) const {
    deleted_record_->Query(bitset, ins_barrier, timestamp);
}

void
ChunkedSegmentSealedImpl::vector_search(SearchInfo& search_info,
                                        const void* query_data,
                                        const size_t* query_offsets,
                                        int64_t query_count,
                                        Timestamp timestamp,
                                        const BitsetView& bitset,
                                        milvus::OpContext* op_context,
                                        SearchResult& output) const {
    std::shared_lock vector_state_lck(mutex_);
    auto snapshot = CapturePublishedState();
    AssertInfo(snapshot->system_field_ready, "System field is not ready");
    auto field_id = search_info.field_id_;
    auto runtime = snapshot->runtime;
    auto& field_meta = snapshot->fields->operator[](field_id);

    AssertInfo(field_meta.is_vector(),
               "The meta type of vector field is not vector type");

    // PK accessor for SearchIterator v2 tie continuation: resolves the primary
    // key of a candidate row (segment offset) so equal-distance rows can be
    // resumed across pages. Only needed on the iterator path; plain searches
    // keep the default null accessor.
    query::PkAccessor pk_accessor = nullptr;
    if (search_info.iterator_v2_info_.has_value()) {
        auto pk_field_id_opt = snapshot->fields->get_primary_field_id();
        if (pk_field_id_opt.has_value()) {
            pk_accessor = [this,
                           pk_field_id = pk_field_id_opt.value(),
                           op_context,
                           &output](int64_t offset) -> std::optional<PkType> {
                return LookupSegmentPk(
                    *this, pk_field_id, offset, op_context, output);
            };
        }
    }

    if (snapshot->fields->is_no_raw_data_mode() &&
        (!get_bit(snapshot->index_ready_bitset, field_id) ||
         get_bit(snapshot->binlog_index_bitset, field_id))) {
        ThrowNoRawDataUnsupported(field_meta);
    }
    if (get_bit(snapshot->binlog_index_bitset, field_id)) {
        auto config_it = runtime->vec_binlog_config.find(field_id);
        AssertInfo(config_it != runtime->vec_binlog_config.end(),
                   "The binlog params is not generate.");
        auto binlog_search_info = config_it->second->GetSearchConf(search_info);

        auto index_reader = CreateIndexReader(op_context, runtime, field_id);
        AssertInfo(index_reader,
                   "vector indexes isn't ready for field " +
                       std::to_string(field_id.get()));
        auto* reader =
            dynamic_cast<const index::IVectorReader*>(index_reader.get());
        AssertInfo(reader != nullptr,
                   "vector reader capabilities are incomplete for field {}",
                   field_id.get());
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   binlog_search_info,
                                   query_data,
                                   query_offsets,
                                   query_count,
                                   bitset,
                                   output,
                                   pk_accessor);
        if (output.vector_iterators_.has_value()) {
            output.resource_pins_.emplace_back(std::move(index_reader));
        }
        output.used_interim_index_ = true;
        milvus::tracer::AddEvent(
            "finish_searching_vector_temperate_binlog_index");
    } else if (get_bit(snapshot->index_ready_bitset, field_id)) {
        if (search_info.global_refine_enable_ &&
            IsIndexRefineEnabledLocked(op_context, field_id, runtime)) {
            search_info.topk_ =
                bitset.is_bitmap()
                    ? GetEffectiveSearchTopk(search_info)
                    : std::max<int64_t>(search_info.topk_,
                                        static_cast<int64_t>(std::ceil(
                                            search_info.search_topk_ratio_ *
                                            search_info.topk_)));
        }
        auto index_reader = CreateIndexReader(op_context, runtime, field_id);
        AssertInfo(index_reader,
                   "vector indexes isn't ready for field " +
                       std::to_string(field_id.get()));
        auto* reader =
            dynamic_cast<const index::IVectorReader*>(index_reader.get());
        AssertInfo(reader != nullptr,
                   "vector reader capabilities are incomplete for field {}",
                   field_id.get());
        query::SearchOnSealedIndex(field_meta,
                                   *reader,
                                   search_info,
                                   query_data,
                                   query_offsets,
                                   query_count,
                                   bitset,
                                   output,
                                   pk_accessor);
        if (output.vector_iterators_.has_value()) {
            output.resource_pins_.emplace_back(std::move(index_reader));
        }
        milvus::tracer::AddEvent("finish_searching_vector_index");
    } else {
        AssertInfo(
            get_bit(snapshot->field_data_ready_bitset, field_id),
            "Field Data is not loaded: " + std::to_string(field_id.get()));
        auto row_count = runtime != nullptr ? runtime->row_count : 0;
        AssertInfo(row_count > 0, "Can't get row count value");
        auto vec_data = get_chunk_column(snapshot->runtime, field_id);
        AssertInfo(
            vec_data != nullptr, "vector field {} not loaded", field_id.get());

        // Use the metadata owned by this read generation, including after a
        // base adopts a new View's preparation result.
        const auto& index_meta = snapshot->fields->index_meta();
        std::map<std::string, std::string> index_info;
        if ((search_info.metric_type_ == knowhere::metric::BM25 ||
             search_info.metric_type_ == knowhere::metric::MHJACCARD) &&
            index_meta != nullptr && index_meta->HasField(field_id)) {
            index_info =
                index_meta->GetFieldIndexMeta(field_id).GetIndexParams();
        }

        query::SearchOnSealedColumn(field_meta,
                                    vec_data.get(),
                                    search_info,
                                    index_info,
                                    query_data,
                                    query_offsets,
                                    query_count,
                                    row_count,
                                    bitset,
                                    op_context,
                                    output,
                                    pk_accessor);
        milvus::tracer::AddEvent("finish_searching_vector_data");
    }
}

ChunkedSegmentSealedImpl::ValidResult
ChunkedSegmentSealedImpl::FilterVectorValidOffsetsFromIndex(
    const index::IVectorReader& reader,
    const int64_t* seg_offsets,
    int64_t count) const {
    ValidResult result;
    result.valid_count = count;

    AssertInfo(reader.HasValidData(),
               "nullable vector index does not contain valid data");

    // Knowhere's IdMap owns the nullable mapping (#50524), so the surviving
    // offsets stay in logical row space and only null rows are dropped.
    result.valid_data = std::make_unique<bool[]>(count);
    result.valid_offsets.reserve(count);
    TargetBitmap valid(count, true);
    reader.ApplyValidDataByOffsets(seg_offsets, count, valid.view());
    for (int64_t i = 0; i < count; ++i) {
        result.valid_data[i] = valid[i];
        if (result.valid_data[i]) {
            result.valid_offsets.push_back(seg_offsets[i]);
        }
    }
    result.valid_count = result.valid_offsets.size();
    return result;
}

ChunkedSegmentSealedImpl::ValidResult
ChunkedSegmentSealedImpl::FilterVectorValidOffsetsFromColumn(
    milvus::OpContext* op_ctx,
    const ColumnInterface* column,
    const int64_t* seg_offsets,
    int64_t count) const {
    ValidResult result;
    result.valid_data = std::make_unique<bool[]>(count);
    result.valid_offsets.reserve(count);

    auto take = TakeColumnData(op_ctx,
                               column,
                               TargetType::None,
                               seg_offsets,
                               count,
                               TakePinPolicy::Batch);
    for (int64_t i = 0; i < count; ++i) {
        result.valid_data[i] = take->IsValid(i);
        if (result.valid_data[i]) {
            result.valid_offsets.push_back(seg_offsets[i]);
        }
    }
    result.valid_count = result.valid_offsets.size();
    return result;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_vector_from_state(
    const PublishedSegmentState& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* ids,
    int64_t count) const {
    std::shared_lock vector_state_lck(mutex_);
    auto& field_meta = snapshot.fields->operator[](field_id);
    AssertInfo(field_meta.is_vector(), "vector field is not vector type");

    if (!get_bit(snapshot.index_ready_bitset, field_id) &&
        !get_bit(snapshot.binlog_index_bitset, field_id)) {
        return fill_with_empty(field_meta, count);
    }

    auto index_reader = CreateIndexReader(op_ctx, snapshot.runtime, field_id);
    AssertInfo(index_reader, "vector index is not ready");
    auto* reader =
        dynamic_cast<const index::IVectorReader*>(index_reader.get());
    AssertInfo(reader != nullptr,
               "vector value reader capabilities are incomplete");

    auto has_raw_data = reader->HasRawData();

    if (has_raw_data) {
        // If index has raw data, get vector from memory.
        ValidResult filter_result;
        knowhere::DataSetPtr ids_ds;
        int64_t valid_count = count;
        const bool* valid_data = nullptr;
        if (field_meta.is_nullable()) {
            if (!reader->HasValidData()) {
                auto column = get_column(snapshot.runtime, field_id);
                if (column != nullptr) {
                    CheckVectorOutputCellsLoaded(
                        id_, field_id, field_meta, column.get(), ids, count);
                    return get_raw_data_from_state(
                        snapshot, op_ctx, field_id, field_meta, ids, count);
                }
                ThrowInfo(ErrorCode::UnexpectedError,
                          "nullable vector index has raw data but no valid "
                          "data, and field data is unavailable");
            }
            filter_result =
                FilterVectorValidOffsetsFromIndex(*reader, ids, count);
            ids_ds = GenIdsDataset(filter_result.valid_count,
                                   filter_result.valid_offsets.data());
            valid_count = filter_result.valid_count;
            valid_data = filter_result.valid_data.get();
        } else {
            ids_ds = GenIdsDataset(count, ids);
        }
        if (field_meta.get_data_type() == DataType::VECTOR_SPARSE_U32_F32) {
            auto res = reader->GetSparseVector(ids_ds);
            return segcore::CreateVectorDataArrayFrom(
                res.get(), valid_data, count, valid_count, field_meta);
        } else {
            // dense vector:
            auto vector = reader->GetVector(ids_ds);
            return segcore::CreateVectorDataArrayFrom(
                vector.data(), valid_data, count, valid_count, field_meta);
        }
    }

    AssertInfo(false, "get_vector called on vector index without raw data");
    return nullptr;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_vector(milvus::OpContext* op_ctx,
                                     FieldId field_id,
                                     const int64_t* ids,
                                     int64_t count) const {
    return get_vector_from_state(
        *CapturePublishedState(), op_ctx, field_id, ids, count);
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_emb_list_from_state(
    const PublishedSegmentState& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const FieldMeta& field_meta,
    const int64_t* seg_offsets,
    int64_t count) const {
    std::shared_lock vector_state_lck(mutex_);
    AssertInfo(field_meta.get_data_type() == DataType::VECTOR_ARRAY,
               "get_emb_list only supports VECTOR_ARRAY");

    if (!get_bit(snapshot.index_ready_bitset, field_id) &&
        !get_bit(snapshot.binlog_index_bitset, field_id)) {
        return fill_with_empty(field_meta, count);
    }

    auto index_reader = CreateIndexReader(op_ctx, snapshot.runtime, field_id);
    AssertInfo(index_reader, "vector index is not ready");
    auto* reader =
        dynamic_cast<const index::IVectorReader*>(index_reader.get());
    AssertInfo(reader != nullptr,
               "embedding-list reader capabilities are incomplete");
    auto has_raw_data = reader->HasRawData();
    AssertInfo(has_raw_data,
               "get_emb_list called on vector index without raw data");

    auto metric_type = reader->Metric();

    ValidResult filter_result;
    int64_t valid_count = count;
    const bool* valid_data = nullptr;
    const int64_t* valid_offsets = seg_offsets;
    if (field_meta.is_nullable()) {
        if (!reader->HasValidData()) {
            auto column = get_column(snapshot.runtime, field_id);
            if (column != nullptr) {
                CheckVectorOutputCellsLoaded(id_,
                                             field_id,
                                             field_meta,
                                             column.get(),
                                             seg_offsets,
                                             count);
                return get_raw_data_from_state(
                    snapshot, op_ctx, field_id, field_meta, seg_offsets, count);
            }
            ThrowInfo(ErrorCode::UnexpectedError,
                      "nullable vector index has raw data but no valid "
                      "data, and field data is unavailable");
        }
        filter_result =
            FilterVectorValidOffsetsFromIndex(*reader, seg_offsets, count);
        valid_count = filter_result.valid_count;
        valid_data = filter_result.valid_data.get();
        valid_offsets = filter_result.valid_offsets.data();
    }

    auto data_array =
        CreateEmptyVectorDataArray(count, valid_count, valid_data, field_meta);
    if (valid_count == 0) {
        return data_array;
    }

    // Knowhere IdMap maps nullable list ids internally, so ids stay logical at
    // the Milvus/VectorIndex boundary.
    auto ids_ds = GenIdsDataset(valid_count, valid_offsets);

    auto [raw_data, offsets] = reader->GetEmbListByIds(ids_ds, metric_type);
    AssertInfo(offsets.size() == static_cast<size_t>(valid_count + 1),
               "GetEmbListByIds returned invalid offsets size {}, expected {}",
               offsets.size(),
               valid_count + 1);

    auto dim = field_meta.get_dim();
    auto element_type = field_meta.get_element_type();
    const size_t vec_size_per_element =
        milvus::vector_bytes_per_element(element_type, dim);

    auto vector_array = data_array->mutable_vectors();
    auto obj = vector_array->mutable_vector_array();

    std::vector<int64_t> valid_logical_offsets;
    if (valid_data != nullptr) {
        valid_logical_offsets.reserve(valid_count);
        for (int64_t i = 0; i < count; ++i) {
            if (valid_data[i]) {
                valid_logical_offsets.push_back(i);
            }
        }
    }

    // Build a VectorFieldProto for each embedding list
    for (int64_t i = 0; i < valid_count; i++) {
        auto dst_index = valid_data != nullptr ? valid_logical_offsets[i] : i;
        auto* entry = obj->mutable_data()->Mutable(dst_index);
        entry->set_dim(dim);
        size_t vec_start = offsets[i];
        size_t vec_count = offsets[i + 1] - offsets[i];
        if (vec_count == 0) {
            continue;
        }
        size_t byte_offset = vec_start * vec_size_per_element;
        size_t byte_len = vec_count * vec_size_per_element;

        switch (element_type) {
            case DataType::VECTOR_FLOAT: {
                auto* src = reinterpret_cast<const float*>(raw_data.data() +
                                                           byte_offset);
                entry->mutable_float_vector()->mutable_data()->Add(
                    src, src + vec_count * dim);
                break;
            }
            case DataType::VECTOR_BINARY: {
                auto* src = reinterpret_cast<const char*>(raw_data.data() +
                                                          byte_offset);
                entry->mutable_binary_vector()->assign(src, byte_len);
                break;
            }
            case DataType::VECTOR_FLOAT16: {
                auto* src = reinterpret_cast<const char*>(raw_data.data() +
                                                          byte_offset);
                entry->mutable_float16_vector()->assign(src, byte_len);
                break;
            }
            case DataType::VECTOR_BFLOAT16: {
                auto* src = reinterpret_cast<const char*>(raw_data.data() +
                                                          byte_offset);
                entry->mutable_bfloat16_vector()->assign(src, byte_len);
                break;
            }
            case DataType::VECTOR_INT8: {
                auto* src = reinterpret_cast<const char*>(raw_data.data() +
                                                          byte_offset);
                entry->mutable_int8_vector()->assign(src, byte_len);
                break;
            }
            default:
                break;
        }
    }

    return data_array;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_emb_list(milvus::OpContext* op_ctx,
                                       FieldId field_id,
                                       const FieldMeta& field_meta,
                                       const int64_t* seg_offsets,
                                       int64_t count) const {
    return get_emb_list_from_state(*CapturePublishedState(),
                                   op_ctx,
                                   field_id,
                                   field_meta,
                                   seg_offsets,
                                   count);
}

void
ChunkedSegmentSealedImpl::DropFieldData(const FieldId field_id) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto current = CapturePublishedState();
    DropFieldData(field_id, current->fields, nullptr, current);
}

void
ChunkedSegmentSealedImpl::DropFieldData(
    const FieldId field_id,
    const SealedFieldLayoutPtr& schema_snapshot,
    RuntimeResourceState* runtime,
    const std::shared_ptr<const PublishedSegmentState>& current_snapshot) {
    AssertInfo(!SystemProperty::Instance().IsSystem(field_id),
               "Dropping system field is not supported, field id: {}",
               field_id.get());
    auto snapshot = current_snapshot;
    if (snapshot == nullptr && runtime == nullptr) {
        snapshot = CapturePublishedState();
    }
    bool has_binlog_index =
        snapshot != nullptr &&
        has_bit_position(snapshot->binlog_index_bitset, field_id) &&
        get_bit(snapshot->binlog_index_bitset, field_id);
    auto schema_has_field = field_exists_in_schema(schema_snapshot, field_id);
    bool is_pk_field =
        schema_has_field &&
        schema_snapshot->get_primary_field_id().has_value() &&
        schema_snapshot->get_primary_field_id().value() == field_id;

    if (is_pk_field) {
        LOG_INFO(
            "Skip dropping pk field {} in segment {}", field_id.get(), id_);
        if (runtime == nullptr && has_binlog_index) {
            auto next_runtime = CloneRuntimeResourceState(snapshot->runtime);
            auto retired = erase_index_entries(
                next_runtime->indexes, field_id, is_vector_registration);
            next_runtime->vec_binlog_config.erase(field_id);
            auto published_runtime =
                ToConstRuntimeState(std::move(next_runtime));
            MutatePublishedStateLocked([&](PublishedSegmentState& state) {
                state.runtime = published_runtime;
                clear_bit_if_present(state.published_binlog_index_ready_bitset,
                                     field_id);
                clear_bit_if_present(state.binlog_index_bitset, field_id);
                if (!get_bit_if_present(state.index_ready_bitset, field_id)) {
                    ClearPublishedIndexRawDataInState(state, field_id);
                    ClearIndexRawDataInState(state, field_id);
                }
            });
            for (const auto& slot : retired) {
                cancel_warmup(slot);
            }
        }
        return;
    }

    auto next_runtime =
        runtime ? nullptr : CloneRuntimeResourceState(snapshot->runtime);
    auto& target = runtime ? *runtime : *next_runtime;
    auto it = target.fields.find(field_id);
    if (it != target.fields.end()) {
        // A staged drop can roll back. Only the final owner cancels warmup.
        target.ReleaseColumnMemory(field_id);
        target.fields.erase(it);
    }
    target.geometry_caches.erase(field_id);
    target.struct_element_offsets_map.erase(field_id);
    std::unordered_set<std::string> active_structs;
    for (auto id : schema_snapshot->get_field_ids()) {
        if (auto name = GetStructNameForArrayField((*schema_snapshot)[id])) {
            active_structs.insert(std::move(*name));
        }
    }
    std::erase_if(target.struct_to_element_offsets, [&](const auto& entry) {
        return !active_structs.contains(entry.first);
    });
    target.mmap_field_ids.erase(field_id);
    // An index can still provide the value after the row column is dropped.
    if (!schema_has_field) {
        target.variable_fields_avg_size.erase(field_id);
    }
    if (next_runtime) {
        if (has_binlog_index) {
            auto retired = erase_index_entries(
                next_runtime->indexes, field_id, is_vector_registration);
            next_runtime->vec_binlog_config.erase(field_id);
            PublishFieldDroppedLocked(
                field_id, ToConstRuntimeState(std::move(next_runtime)));
            for (const auto& slot : retired) {
                cancel_warmup(slot);
            }
            return;
        }
        PublishFieldDroppedLocked(field_id,
                                  ToConstRuntimeState(std::move(next_runtime)));
    }
}

void
ChunkedSegmentSealedImpl::check_search(const query::Plan* plan,
                                       bool filter_only) const {
    CheckSearchFromState(*CapturePublishedState(), plan, filter_only);
}

void
ChunkedSegmentSealedImpl::CheckSearchFromState(
    const PublishedSegmentState& state,
    const query::Plan* plan,
    bool filter_only) const {
    AssertInfo(plan, "Search plan is null");
    AssertInfo(plan->extra_info_opt_.has_value(),
               "Extra info of search plan doesn't have value");

    if (!state.system_field_ready) {
        ThrowInfo(FieldNotLoaded,
                  "failed to load row ID or timestamp, potential missing "
                  "bin logs or "
                  "empty segments. Segment ID = " +
                      std::to_string(this->id_));
    }

    auto& request_fields = plan->extra_info_opt_.value().involved_fields_;
    auto field_ready_bitset = state.field_data_ready_bitset |
                              state.index_ready_bitset |
                              state.binlog_index_bitset;

    // A retained view can plan against an older schema while this segment
    // already has additional columns prepared for the next view. Readiness
    // outside the plan's field range is irrelevant to that request. Conversely,
    // newer requested fields must remain absent until they are prepared.
    field_ready_bitset.resize(request_fields.size(), false);
    auto locator = state.fields->get_source_location_field_id();
    if (!filter_only && locator &&
        get_bit_if_present(request_fields, *locator)) {
        RequireSourceLocationMap(state);
        field_ready_bitset.set(locator->get() - START_USER_FIELDID);
    }

    auto absent_fields = request_fields - field_ready_bitset;
    if (filter_only) {
        auto clear_if_present = [&](FieldId field_id) {
            if (field_id.get() >= START_USER_FIELDID) {
                const auto bit =
                    static_cast<size_t>(field_id.get() - START_USER_FIELDID);
                if (bit < absent_fields.size()) {
                    absent_fields.reset(bit);
                }
            }
        };
        if (plan->plan_node_ != nullptr) {
            clear_if_present(plan->plan_node_->search_info_.field_id_);
        }
        if (locator) {
            clear_if_present(*locator);
        }
        for (auto field_id : plan->target_entries_) {
            clear_if_present(field_id);
        }
    }

    if (absent_fields.any()) {
        if (state.fields->is_no_raw_data_mode()) {
            for (size_t bit = 0; bit < absent_fields.size(); ++bit) {
                if (!absent_fields[bit]) {
                    continue;
                }
                auto field_id = FieldId(bit + START_USER_FIELDID);
                if (!plan->schema_->has_field(field_id) ||
                    !plan->schema_->IsExternalDataField(field_id)) {
                    continue;
                }
                auto& field_meta = plan->schema_->operator[](field_id);
                const bool has_alt_index =
                    !field_meta.is_vector() && state.runtime != nullptr &&
                    (!state.runtime->indexes.Entries(field_id).empty() ||
                     state.runtime->json_stats.count(field_id) > 0);
                if (!has_alt_index) {
                    ThrowNoRawDataUnsupported(field_meta);
                }
                absent_fields.reset(bit);
            }
        }
        if (!absent_fields.any()) {
            return;
        }
        // absent_fields.find_first() returns std::optional<>
        auto field_id =
            FieldId(absent_fields.find_first().value() + START_USER_FIELDID);
        auto& field_meta = plan->schema_->operator[](field_id);
        // request field may has added field
        if (!field_meta.is_nullable()) {
            ThrowInfo(FieldNotLoaded,
                      "User Field(" + field_meta.get_name().get() +
                          ") is not loaded");
        }
    }
}

void
ChunkedSegmentSealedImpl::search_pks(
    BitsetType& bitset,
    const std::vector<PkType>& pks,
    milvus::OpContext* op_ctx,
    const SegmentReadSnapshot* read_snapshot) const {
    if (pks.empty()) {
        return;
    }
    auto snapshot = StateForRead(read_snapshot);
    auto runtime = snapshot->runtime;
    BitsetTypeView bitset_view(bitset);

    // See Contain() — same zero-storage pk2offset fast path.
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        for (auto& pk : pks) {
            runtime->virtual_pk2offset->find_range(
                pk, proto::plan::OpType::Equal, bitset_view, [](int64_t) {
                    return true;
                });
        }
        return;
    }

    if (!is_sorted_by_pk_) {
        // PKIndexed (STL_SORT): in-repo scalar-index membership, one OR into
        // the request bitset (design 20261119).
        if (HasPkIndex(runtime)) {
            auto pk_reader = CreatePkIndexReader(op_ctx, runtime);
            if (pk_reader != nullptr) {
                bool used = false;
                switch (primary_key_type_) {
                    case DataType::INT64: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<int64_t>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            std::vector<int64_t> values;
                            values.reserve(pks.size());
                            for (const auto& pk : pks) {
                                values.push_back(std::get<int64_t>(pk));
                            }
                            used = SearchPksViaIndex<int64_t>(
                                reader, values, bitset_view);
                        }
                        break;
                    }
                    case DataType::VARCHAR: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<std::string_view>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            std::vector<std::string_view> values;
                            values.reserve(pks.size());
                            for (const auto& pk : pks) {
                                values.emplace_back(std::get<std::string>(pk));
                            }
                            used = SearchPksViaIndex<std::string_view>(
                                reader, values, bitset_view);
                        }
                        break;
                    }
                    default:
                        break;
                }
                if (used) {
                    return;
                }
            }
        }
        auto pk_index = PinPkIndex(runtime, op_ctx);
        auto* pk_cell = pk_index.get();
        AssertInfo(pk_cell != nullptr && pk_cell->has_pk2offset(),
                   "primary key index is not ready");
        for (auto& pk : pks) {
            pk_cell->pk2offset().find_range(
                pk,
                proto::plan::OpType::Equal,
                bitset_view,
                [](int64_t offset) { return true; });
        }
        return;
    }

    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(snapshot->runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");

    switch (primary_key_type_) {
        case DataType::INT64:
            search_pks_with_two_pointers_impl<int64_t>(
                bitset_view, pks, pk_column);
            break;
        case DataType::VARCHAR:
            search_pks_with_two_pointers_impl<std::string>(
                bitset_view, pks, pk_column);
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
    }
}

// Reports a row's matches in ascending timestamp order, which is their
// input order for the timestamp-sorted batches DeletedRecord pushes;
// DeletedRecord relies on it.
void
ChunkedSegmentSealedImpl::search_batch_pks(
    const std::vector<PkType>& pks,
    const std::function<Timestamp(const size_t idx)>& get_timestamp,
    bool include_same_ts,
    const std::function<void(const SegOffset offset, const Timestamp ts)>&
        callback) const {
    // Helper to read a single timestamp by segment offset.
    // For import/CDC segments with commit_ts_ set: every row carries commit_ts_,
    // so short-circuit without touching the raw timestamp column.
    // For StorageV2: pins the timestamp column and indexes into chunks.
    // PK lookup and timestamp data come from the same published runtime.
    auto snapshot = CapturePublishedState();
    auto runtime = snapshot->runtime;
    auto effective_commit_ts =
        snapshot->commit_ts != 0 ? std::optional<Timestamp>{snapshot->commit_ts}
                                 : std::nullopt;
    // Resolve matched-row timestamps by lazily pinning the timestamp column
    // ONE chunk at a time and reusing that pin for all offsets that fall in
    // it, instead of the per-row ReadTimestamp() path (a fresh cachinglayer
    // pin per matched row). Under the delete-replay amplification of issue
    // #49435 (tens of millions of matched rows per LoadDeletedRecord call)
    // the per-row pin dominated the whole call. A single group chunk stays
    // pinned at a time (same peak residency as the per-row path, not the
    // whole column group), and nothing is pinned for zero-hit calls (empty
    // pks, bloom-filter false positives) because the pin is created on first
    // use inside read_ts. Pins are refcounts on the snapshot's cells, so
    // reopen's atomic publication is not blocked, and per-call snapshot
    // consistency is identical to the per-row variant.
    auto runtime_ts_data = runtime != nullptr ? runtime->timestamps : nullptr;
    bool ts_from_array =
        runtime_ts_data != nullptr && !runtime_ts_data->empty();
    std::shared_ptr<ChunkStorage> ts_column;
    cachinglayer::PinWrapper<Chunk*> ts_chunk_pin{nullptr};
    const Timestamp* ts_chunk_data = nullptr;
    int64_t ts_chunk_base = 0;
    int64_t ts_chunk_limit = -1;  // pinned chunk covers offsets [base, limit)
    auto read_ts = [&](int64_t offset) -> Timestamp {
        if (effective_commit_ts) {
            return *effective_commit_ts;
        }
        if (ts_from_array) {
            return (*runtime_ts_data)[offset];
        }
        if (offset < ts_chunk_base || offset >= ts_chunk_limit) {
            if (!ts_column) {
                ts_column = get_chunk_column(runtime, TimestampFieldID);
                AssertInfo(ts_column != nullptr, "timestamp data is not ready");
            }
            auto [cid, off_in_chunk] = ts_column->GetChunkIDByOffset(offset);
            ts_chunk_pin = ts_column->GetChunk(nullptr, cid);
            // Data() (not RawData()) skips a nullable field's leading null
            // bitmap; the timestamp system field is non-nullable today so the
            // two coincide, but Data() is the layout-correct accessor.
            ts_chunk_data =
                reinterpret_cast<const Timestamp*>(ts_chunk_pin.get()->Data());
            ts_chunk_base = offset - static_cast<int64_t>(off_in_chunk);
            ts_chunk_limit = ts_chunk_base + ts_column->chunk_row_nums(cid);
        }
        return ts_chunk_data[offset - ts_chunk_base];
    };

    // Virtual PK offset maps can resolve pk -> offset directly by bit-extract.
    // Avoid the sorted-PK column scan below: external segments synthesize PKs
    // with VirtualPKChunkedColumn, which intentionally does not support
    // GetAllChunks().
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        auto timestamp_hit =
            include_same_ts
                ? [](Timestamp lhs, Timestamp rhs) { return lhs <= rhs; }
                : [](Timestamp lhs, Timestamp rhs) { return lhs < rhs; };
        for (size_t i = 0; i < pks.size(); i++) {
            auto timestamp = get_timestamp(i);
            for (auto offset : runtime->virtual_pk2offset->find(pks[i])) {
                auto insert_ts = read_ts(offset);
                if (timestamp_hit(insert_ts, timestamp)) {
                    callback(SegOffset(offset), timestamp);
                }
            }
        }
        return;
    }

    // handle unsorted case
    if (!is_sorted_by_pk_) {
        // PKIndexed (STL_SORT): one In() for the whole batch instead of one
        // In(1) per key, so a single row-domain bitmap is constructed and
        // scanned (review #56179). Equal keys (one pk deleted at several
        // timestamps) form one group; each row matches at most one distinct pk
        // value, so the offset is resolved once via value lookup and its
        // group's deletions are reported in ascending timestamp order — their
        // batch input order, same contract as the sorted path below.
        if (HasPkIndex(runtime)) {
            auto pk_reader = CreatePkIndexReader(nullptr, runtime);
            if (pk_reader != nullptr) {
                bool used = false;
                auto timestamp_hit =
                    include_same_ts ? [](Timestamp lhs,
                                         Timestamp rhs) { return lhs <= rhs; }
                                    : [](Timestamp lhs, Timestamp rhs) {
                                          return lhs < rhs;
                                      };
                switch (primary_key_type_) {
                    case DataType::INT64: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<int64_t>*>(
                            pk_reader.get());
                        auto* value_reader = dynamic_cast<
                            const index::IScalarValueReader<int64_t>*>(
                            pk_reader.get());
                        // Gate on the live storage state, not the reader's
                        // static Caps(): Lookup nulls out when the storage
                        // lacks value lookup, and a Caps()/state disagreement
                        // would silently drop deletes (review #4830549341).
                        if (reader != nullptr && value_reader != nullptr &&
                            value_reader->HasValueLookup()) {
                            std::vector<int64_t> unique;
                            std::unordered_map<int64_t, std::vector<size_t>>
                                groups;
                            unique.reserve(pks.size());
                            for (size_t i = 0; i < pks.size(); i++) {
                                auto value = std::get<int64_t>(pks[i]);
                                auto [it, inserted] = groups.try_emplace(value);
                                if (inserted) {
                                    unique.push_back(value);
                                }
                                it->second.push_back(i);
                            }
                            auto bitmap =
                                reader->In(unique.size(), unique.data());
                            if (bitmap.size() ==
                                static_cast<size_t>(runtime->row_count)) {
                                auto hit = bitmap.find_first();
                                while (hit.has_value()) {
                                    auto offset = static_cast<int64_t>(*hit);
                                    auto insert_ts = read_ts(offset);
                                    auto value = value_reader->Lookup(offset);
                                    if (value.has_value()) {
                                        auto group = groups.find(*value);
                                        if (group != groups.end()) {
                                            for (auto i : group->second) {
                                                auto timestamp =
                                                    get_timestamp(i);
                                                if (timestamp_hit(insert_ts,
                                                                  timestamp)) {
                                                    callback(SegOffset(offset),
                                                             timestamp);
                                                }
                                            }
                                        }
                                    }
                                    hit = bitmap.find_next(*hit);
                                }
                                used = true;
                            }
                        }
                        break;
                    }
                    case DataType::VARCHAR: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<std::string_view>*>(
                            pk_reader.get());
                        auto* value_reader = dynamic_cast<
                            const index::IScalarValueReader<std::string_view>*>(
                            pk_reader.get());
                        // Gate on the live storage state, not the reader's
                        // static Caps(): Lookup nulls out when the storage
                        // lacks value lookup, and a Caps()/state disagreement
                        // would silently drop deletes (review #4830549341).
                        if (reader != nullptr && value_reader != nullptr &&
                            value_reader->HasValueLookup()) {
                            std::vector<std::string_view> unique;
                            std::unordered_map<std::string_view,
                                               std::vector<size_t>>
                                groups;
                            unique.reserve(pks.size());
                            for (size_t i = 0; i < pks.size(); i++) {
                                std::string_view value(
                                    std::get<std::string>(pks[i]));
                                auto [it, inserted] = groups.try_emplace(value);
                                if (inserted) {
                                    unique.push_back(value);
                                }
                                it->second.push_back(i);
                            }
                            auto bitmap =
                                reader->In(unique.size(), unique.data());
                            if (bitmap.size() ==
                                static_cast<size_t>(runtime->row_count)) {
                                auto hit = bitmap.find_first();
                                while (hit.has_value()) {
                                    auto offset = static_cast<int64_t>(*hit);
                                    auto insert_ts = read_ts(offset);
                                    auto value = value_reader->Lookup(offset);
                                    if (value.has_value()) {
                                        auto group = groups.find(*value);
                                        if (group != groups.end()) {
                                            for (auto i : group->second) {
                                                auto timestamp =
                                                    get_timestamp(i);
                                                if (timestamp_hit(insert_ts,
                                                                  timestamp)) {
                                                    callback(SegOffset(offset),
                                                             timestamp);
                                                }
                                            }
                                        }
                                    }
                                    hit = bitmap.find_next(*hit);
                                }
                                used = true;
                            }
                        }
                        break;
                    }
                    default:
                        break;
                }
                if (used) {
                    return;
                }
            }
        }
        auto pk_index = PinPkIndex(runtime, nullptr);
        auto* pk_cell = pk_index.get();
        if (pk_cell == nullptr || !pk_cell->has_pk2offset()) {
            return;
        }
        auto timestamp_hit =
            include_same_ts
                ? [](Timestamp lhs, Timestamp rhs) { return lhs <= rhs; }
                : [](Timestamp lhs, Timestamp rhs) { return lhs < rhs; };
        for (size_t i = 0; i < pks.size(); i++) {
            auto timestamp = get_timestamp(i);
            auto offsets = pk_cell->pk2offset().find(pks[i]);
            for (auto offset : offsets) {
                auto insert_ts = read_ts(offset);
                if (timestamp_hit(insert_ts, timestamp)) {
                    callback(SegOffset(offset), timestamp);
                }
            }
        }
        return;
    }

    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(snapshot->runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");

    auto all_chunk_pins = pk_column->GetAllChunks(nullptr);

    auto timestamp_hit = include_same_ts
                             ? [](const Timestamp& ts1,
                                  const Timestamp& ts2) { return ts1 <= ts2; }
                             : [](const Timestamp& ts1, const Timestamp& ts2) {
                                   return ts1 < ts2;
                               };

    // Merge the batch against the sorted primary-key column. The batch is
    // visited through a permutation ordered by (pk, ts, input index), so
    // each chunk is scanned once: the batch keys that fall in the chunk's
    // [first, last] range are located by VisitOrderedMatches, which advances
    // a cursor by galloping search from the previous hit instead of a binary
    // search from the start for every key. Equal keys (one pk deleted at
    // several timestamps) form one group. A row's matches are reported in
    // ascending timestamp order, which for the timestamp-sorted batches that
    // DeletedRecord pushes is their input order.
    auto merge_sorted = [&](auto key_of, auto chunk_view) {
        using Key = decltype(key_of(pks[0]));
        std::vector<Timestamp> batch_ts(pks.size());
        for (size_t j = 0; j < pks.size(); ++j) {
            batch_ts[j] = get_timestamp(j);
        }
        std::vector<size_t> order(pks.size());
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
            auto ka = key_of(pks[a]);
            auto kb = key_of(pks[b]);
            if (ka != kb) {
                return ka < kb;
            }
            return std::tie(batch_ts[a], a) < std::tie(batch_ts[b], b);
        });
        // distinct keys and, for each, the range of `order` it covers
        std::vector<Key> keys;
        std::vector<size_t> group_begin;
        keys.reserve(pks.size());
        group_begin.reserve(pks.size() + 1);
        for (size_t j = 0; j < order.size(); ++j) {
            auto k = key_of(pks[order[j]]);
            if (keys.empty() || keys.back() != k) {
                keys.push_back(k);
                group_begin.push_back(j);
            }
        }
        group_begin.push_back(order.size());

        size_t qlo = 0;
        auto num_chunk = pk_column->num_chunks();
        for (int i = 0; i < num_chunk && qlo < keys.size(); ++i) {
            auto [n, value_at] = chunk_view(i);
            if (n == 0) {
                continue;
            }
            auto first = value_at(0);
            auto last = value_at(n - 1);
            qlo = std::lower_bound(keys.begin() + qlo, keys.end(), first) -
                  keys.begin();
            size_t qhi =
                std::upper_bound(keys.begin() + qlo, keys.end(), last) -
                keys.begin();
            if (qlo == qhi) {
                continue;
            }
            auto rows_until_chunk = pk_column->GetNumRowsUntilChunk(i);
            size_t g = qlo;
            milvus::index::detail::VisitOrderedMatches(
                static_cast<size_t>(n),
                std::span<const Key>(keys.data() + qlo, qhi - qlo),
                value_at,
                [&](size_t cursor, const Key& value) {
                    while (keys[g] < value) {
                        ++g;
                    }
                    auto offset =
                        static_cast<int64_t>(cursor) + rows_until_chunk;
                    auto insert_ts = read_ts(offset);
                    for (size_t j = group_begin[g]; j < group_begin[g + 1];
                         ++j) {
                        auto timestamp = batch_ts[order[j]];
                        if (timestamp_hit(insert_ts, timestamp)) {
                            callback(SegOffset(offset), timestamp);
                        }
                    }
                });
            // keys equal to `last` may continue in the next chunk
        }
    };

    switch (primary_key_type_) {
        case DataType::INT64: {
            merge_sorted([](const PkType& pk) { return std::get<int64_t>(pk); },
                         [&](int i) {
                             auto src = reinterpret_cast<const int64_t*>(
                                 all_chunk_pins[i].get()->RawData());
                             return std::make_pair(
                                 pk_column->chunk_row_nums(i),
                                 [src](size_t r) { return src[r]; });
                         });
            break;
        }
        case DataType::VARCHAR: {
            merge_sorted(
                [](const PkType& pk) {
                    return std::string_view(std::get<std::string>(pk));
                },
                [&](int i) {
                    auto string_chunk =
                        static_cast<StringChunk*>(all_chunk_pins[i].get());
                    return std::make_pair(
                        string_chunk->RowNums(), [string_chunk](size_t r) {
                            return string_chunk->operator[](r);
                        });
                });
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
        }
    }
}

void
ChunkedSegmentSealedImpl::pk_range(
    milvus::OpContext* op_ctx,
    proto::plan::OpType op,
    const PkType& pk,
    BitsetTypeView& bitset,
    const SegmentReadSnapshot* read_snapshot) const {
    auto snapshot = StateForRead(read_snapshot);
    auto runtime = snapshot->runtime;
    // See Contain() — same zero-storage pk2offset fast path.
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        runtime->virtual_pk2offset->find_range(
            pk, op, bitset, [](int64_t) { return true; });
        return;
    }
    if (!is_sorted_by_pk_) {
        // PKIndexed (STL_SORT): in-repo scalar-index range operator (design
        // 20261119). Size mismatch falls back to the lazy path below.
        if (HasPkIndex(runtime)) {
            auto pk_reader = CreatePkIndexReader(op_ctx, runtime);
            if (pk_reader != nullptr) {
                bool used = false;
                switch (primary_key_type_) {
                    case DataType::INT64: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<int64_t>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            used = SearchPkRangeViaIndex<int64_t>(
                                reader,
                                std::get<int64_t>(pk),
                                ToIndexCompareOp(op),
                                bitset);
                        }
                        break;
                    }
                    case DataType::VARCHAR: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<std::string_view>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            std::string_view value(std::get<std::string>(pk));
                            used = SearchPkRangeViaIndex<std::string_view>(
                                reader, value, ToIndexCompareOp(op), bitset);
                        }
                        break;
                    }
                    default:
                        break;
                }
                if (used) {
                    return;
                }
            }
        }
        auto pk_index = PinPkIndex(runtime, op_ctx);
        auto* pk_cell = pk_index.get();
        AssertInfo(pk_cell != nullptr && pk_cell->has_pk2offset(),
                   "primary key index is not ready");
        pk_cell->pk2offset().find_range(
            pk, op, bitset, [](int64_t offset) { return true; });
        return;
    }

    search_sorted_pk_range(op_ctx, op, pk, bitset, snapshot);
}

void
ChunkedSegmentSealedImpl::search_sorted_pk_range(
    milvus::OpContext* op_ctx,
    proto::plan::OpType op,
    const PkType& pk,
    BitsetTypeView& bitset,
    const std::shared_ptr<const PublishedSegmentState>& snapshot) const {
    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(snapshot->runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");

    switch (primary_key_type_) {
        case DataType::INT64:
            search_sorted_pk_range_impl<int64_t>(
                op, std::get<int64_t>(pk), pk_column, bitset);
            break;
        case DataType::VARCHAR:
            search_sorted_pk_range_impl<std::string>(
                op, std::get<std::string>(pk), pk_column, bitset);
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
    }
}

void
ChunkedSegmentSealedImpl::pk_binary_range(
    milvus::OpContext* op_ctx,
    const PkType& lower_pk,
    bool lower_inclusive,
    const PkType& upper_pk,
    bool upper_inclusive,
    BitsetTypeView& bitset,
    const SegmentReadSnapshot* read_snapshot) const {
    auto snapshot = StateForRead(read_snapshot);
    auto runtime = snapshot->runtime;
    // See Contain() — same zero-storage pk2offset fast path.
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        auto lower_op = lower_inclusive ? proto::plan::OpType::GreaterEqual
                                        : proto::plan::OpType::GreaterThan;
        auto upper_op = upper_inclusive ? proto::plan::OpType::LessEqual
                                        : proto::plan::OpType::LessThan;
        BitsetType upper_result(bitset.size());
        auto upper_view = upper_result.view();
        runtime->virtual_pk2offset->find_range(
            lower_pk, lower_op, bitset, [](int64_t) { return true; });
        runtime->virtual_pk2offset->find_range(
            upper_pk, upper_op, upper_view, [](int64_t) { return true; });
        bitset &= upper_result;
        return;
    }
    if (!is_sorted_by_pk_) {
        // PKIndexed (STL_SORT): single two-sided Range() for the whole span
        // (design 20261119). Size mismatch falls back to the lazy path below.
        if (HasPkIndex(runtime)) {
            auto pk_reader = CreatePkIndexReader(op_ctx, runtime);
            if (pk_reader != nullptr) {
                bool used = false;
                switch (primary_key_type_) {
                    case DataType::INT64: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<int64_t>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            used = SearchPkBinaryRangeViaIndex<int64_t>(
                                reader,
                                std::get<int64_t>(lower_pk),
                                lower_inclusive,
                                std::get<int64_t>(upper_pk),
                                upper_inclusive,
                                bitset);
                        }
                        break;
                    }
                    case DataType::VARCHAR: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<std::string_view>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            std::string_view lo(
                                std::get<std::string>(lower_pk));
                            std::string_view hi(
                                std::get<std::string>(upper_pk));
                            used =
                                SearchPkBinaryRangeViaIndex<std::string_view>(
                                    reader,
                                    lo,
                                    lower_inclusive,
                                    hi,
                                    upper_inclusive,
                                    bitset);
                        }
                        break;
                    }
                    default:
                        break;
                }
                if (used) {
                    return;
                }
            }
        }
        auto pk_index = PinPkIndex(runtime, op_ctx);
        auto* pk_cell = pk_index.get();
        AssertInfo(pk_cell != nullptr && pk_cell->has_pk2offset(),
                   "primary key index is not ready");
        auto lower_op = lower_inclusive ? proto::plan::OpType::GreaterEqual
                                        : proto::plan::OpType::GreaterThan;
        auto upper_op = upper_inclusive ? proto::plan::OpType::LessEqual
                                        : proto::plan::OpType::LessThan;
        BitsetType upper_result(bitset.size());
        auto upper_view = upper_result.view();
        pk_cell->pk2offset().find_range(
            lower_pk, lower_op, bitset, [](int64_t offset) { return true; });
        pk_cell->pk2offset().find_range(
            upper_pk, upper_op, upper_view, [](int64_t offset) {
                return true;
            });
        bitset &= upper_result;
        return;
    }

    // For sorted segments, use binary search
    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");

    switch (primary_key_type_) {
        case DataType::INT64:
            search_sorted_pk_binary_range_impl<int64_t>(
                std::get<int64_t>(lower_pk),
                lower_inclusive,
                std::get<int64_t>(upper_pk),
                upper_inclusive,
                pk_column,
                bitset);
            break;
        case DataType::VARCHAR:
            search_sorted_pk_binary_range_impl<std::string>(
                std::get<std::string>(lower_pk),
                lower_inclusive,
                std::get<std::string>(upper_pk),
                upper_inclusive,
                pk_column,
                bitset);
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
    }
}

std::pair<std::vector<OffsetMap::OffsetType>, bool>
ChunkedSegmentSealedImpl::find_first_n(int64_t limit,
                                       const BitsetTypeView& bitset) const {
    auto runtime = CaptureRuntimeResourceState();
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        return runtime->virtual_pk2offset->find_first_n(limit, bitset);
    }
    // PKIndexed (STL_SORT): the PK lookup reader's order-by operator returns
    // PK-ordered offsets directly, equivalent to the sorted path (design
    // 20261119). Unlimited/NoLimit (-1/0) both map to "all" inside the index
    // implementation (limit <= 0).
    // Record only completed calls. A registered index can still fall
    // back to pk2offset when a compatible reader is unavailable.
    const auto record_path =
        [&](const char* path, int64_t returned, int64_t index_id = 0) {
            if (!tracer::IsTraceEnabled()) {
                return;
            }
            auto span = tracer::GetRootSpan();
            if (!span || !span->IsRecording()) {
                return;
            }
            span->SetAttribute("segment_id", get_segment_id());
            span->SetAttribute("pk_lookup.path", path);
            span->SetAttribute("pk_lookup.index_id", index_id);
            span->SetAttribute("pk_lookup.returned", returned);
            // Avoid reporting a newer publication's version for this read.
            auto state = CapturePublishedState();
            if (state && state->runtime == runtime && state->load_info) {
                const auto& info = *state->load_info;
                if (auto revision =
                        ::ParseLoonManifestPath(info.GetManifestPath())) {
                    span->SetAttribute("manifest_version", revision->version);
                }
            }
        };
    if (!is_sorted_by_pk_) {
        if (HasPkIndex(runtime)) {
            int64_t selected_id = 0;
            auto pk_reader =
                CreatePkIndexReader(nullptr, runtime, &selected_id);
            if (pk_reader != nullptr) {
                switch (primary_key_type_) {
                    case DataType::INT64: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<int64_t>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            auto result = reader->FindFirstN(limit, bitset);
                            record_path("system_reader",
                                        result.first.size(),
                                        selected_id);
                            return {std::move(result.first), result.second};
                        }
                        break;
                    }
                    case DataType::VARCHAR: {
                        auto* reader = dynamic_cast<
                            const index::IPkLookupReader<std::string_view>*>(
                            pk_reader.get());
                        if (reader != nullptr) {
                            auto result = reader->FindFirstN(limit, bitset);
                            record_path("system_reader",
                                        result.first.size(),
                                        selected_id);
                            return {std::move(result.first), result.second};
                        }
                        break;
                    }
                    default:
                        break;
                }
            }
        }
        auto pk_index = PinPkIndex(runtime, nullptr);
        auto* pk_cell = pk_index.get();
        AssertInfo(pk_cell != nullptr && pk_cell->has_pk2offset(),
                   "primary key index is not ready");
        auto result = pk_cell->pk2offset().find_first_n(limit, bitset);
        record_path("pk2offset", result.first.size());
        return result;
    }
    if (limit == Unlimited || limit == NoLimit) {
        limit = runtime != nullptr ? runtime->row_count : 0;
    }

    auto size = bitset.size();
    std::vector<int64_t> seg_offsets;
    seg_offsets.reserve(limit > 0 && limit < static_cast<int64_t>(size)
                            ? limit
                            : static_cast<int64_t>(size));

    // The sorted column's row order IS the PK order. Dedup by PK: only the
    // largest unfiltered offset per PK group is returned, matching pk2offset's
    // latest-per-key find_first_n (design 20261119, review #4830548202). A
    // PK's rows are adjacent in the sorted column, so consecutive passing rows
    // with the same key belong to one group; the last passing row of the group
    // supersedes the earlier ones.
    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");
    auto all_chunk_pins = pk_column->GetAllChunks(nullptr);

    auto collect_latest_per_pk = [&](auto value_at) {
        using Key = decltype(value_at(int64_t{}));
        std::vector<int64_t> offsets;
        offsets.reserve(limit > 0 && limit < static_cast<int64_t>(size)
                            ? limit
                            : static_cast<int64_t>(size));
        int64_t emitted = 0;
        std::optional<Key> group_key;
        int64_t group_latest = -1;
        std::optional<size_t> result = bitset.find_first(false);
        while (result.has_value()) {
            const auto offset = static_cast<int64_t>(*result);
            const auto key = value_at(offset);
            if (group_key.has_value() && key == *group_key) {
                // Same PK: this row supersedes the previous one in the group.
                group_latest = offset;
            } else {
                if (group_latest >= 0) {
                    if (emitted < limit) {
                        offsets.push_back(group_latest);
                        ++emitted;
                    } else {
                        // A passing group exists beyond the filled limit.
                        record_path("sorted", offsets.size());
                        return std::pair{std::move(offsets), true};
                    }
                }
                group_key = key;
                group_latest = offset;
            }
            result = bitset.find_next(offset, false);
        }
        if (group_latest >= 0) {
            if (emitted < limit) {
                offsets.push_back(group_latest);
                ++emitted;
            } else {
                record_path("sorted", offsets.size());
                return std::pair{std::move(offsets), true};
            }
        }
        record_path("sorted", offsets.size());
        return std::pair{std::move(offsets), false};
    };

    switch (primary_key_type_) {
        case DataType::INT64:
            return collect_latest_per_pk([&](int64_t offset) {
                auto [cid, off_in_chunk] =
                    pk_column->GetChunkIDByOffset(offset);
                auto src = reinterpret_cast<const int64_t*>(
                    all_chunk_pins[cid].get()->RawData());
                return src[off_in_chunk];
            });
        case DataType::VARCHAR:
            return collect_latest_per_pk([&](int64_t offset) {
                auto [cid, off_in_chunk] =
                    pk_column->GetChunkIDByOffset(offset);
                auto string_chunk =
                    static_cast<StringChunk*>(all_chunk_pins[cid].get());
                return string_chunk->operator[](off_in_chunk);
            });
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
    }
}

std::tuple<std::vector<int64_t>, std::vector<std::vector<int32_t>>, bool>
ChunkedSegmentSealedImpl::find_first_n_element(
    int64_t limit,
    const BitsetTypeView& element_bitset,
    const IStructElementOffsets* struct_element_offsets,
    const std::optional<QueryIteratorCursor>& cursor) const {
    auto snapshot = CapturePublishedState();
    auto runtime = snapshot->runtime;
    if (runtime != nullptr && runtime->virtual_pk2offset != nullptr) {
        return runtime->virtual_pk2offset->find_first_n_element(
            limit, element_bitset, struct_element_offsets, cursor);
    }
    // PKIndexed segments (physically unsorted, PK lookup index registered)
    // share the lazy pk2offset path here: the STL_SORT reader surface has no
    // order-by operator, and the lazily built pk2offset already yields
    // PK-ordered (doc, element) iterations, so results are equivalent (design
    // 20261119).
    if (!is_sorted_by_pk_) {
        auto pk_index = PinPkIndex(runtime, nullptr);
        auto* pk_cell = pk_index.get();
        AssertInfo(pk_cell != nullptr && pk_cell->has_pk2offset(),
                   "primary key index is not ready");
        return pk_cell->pk2offset().find_first_n_element(
            limit, element_bitset, struct_element_offsets, cursor);
    }

    // Sorted by PK, element_id order = (PK, element_index) order. Dedup by PK
    // (design 20261119, review #4830548202): only the LAST doc of each PK
    // group contributes its elements, matching pk2offset's latest-doc-per-key
    // find_first_n_element. Docs of the same PK are adjacent in the sorted
    // element order, so the last doc of a group supersedes the earlier ones.
    if (limit == Unlimited || limit == NoLimit) {
        limit = static_cast<int64_t>(element_bitset.size());
    }

    // We iterate matching elements by global element id, which maps back
    // to (doc_offset, element_offset). The cursor, however, only tells us the
    // last returned PK and element offset. Find the LAST row for that PK first
    // (the only one the deduped scan can have returned); the scan can then skip
    // only elements from that row whose element offset has already been
    // returned, and never re-visits a superseded older duplicate row.
    std::optional<int64_t> cursor_doc_offset;
    if (cursor.has_value()) {
        auto pk_field_id = primary_key_field_id_;
        AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
        auto pk_column = get_chunk_column(runtime, pk_field_id);
        AssertInfo(pk_column != nullptr, "primary key column not loaded");
        switch (primary_key_type_) {
            case DataType::INT64:
                cursor_doc_offset = find_sorted_pk_last_doc_offset<int64_t>(
                    std::get<int64_t>(cursor->last_pk), pk_column);
                break;
            case DataType::VARCHAR:
                cursor_doc_offset = find_sorted_pk_last_doc_offset<std::string>(
                    std::get<std::string>(cursor->last_pk), pk_column);
                break;
            default:
                ThrowInfo(
                    DataTypeInvalid,
                    fmt::format("unsupported type {}", primary_key_type_));
        }
    }

    std::vector<int64_t> doc_offsets;
    std::vector<std::vector<int32_t>> element_indices;

    auto pk_field_id = primary_key_field_id_;
    AssertInfo(pk_field_id.get() != -1, "Primary key is -1");
    auto pk_column = get_chunk_column(runtime, pk_field_id);
    AssertInfo(pk_column != nullptr, "primary key column not loaded");
    auto all_chunk_pins = pk_column->GetAllChunks(nullptr);

    auto dedup_elements = [&](auto value_at) {
        using Key = decltype(value_at(int64_t{}));
        int64_t hit_num = 0;  // emitted element count
        int64_t current_doc_id = -1;
        std::optional<Key> group_key;
        std::vector<int32_t> pending;  // current doc's buffered elements
        // Emit the current doc's buffered elements, up to the remaining limit.
        // Returns whether more matching elements exist beyond the emission.
        auto emit_doc = [&]() -> bool {
            if (pending.empty()) {
                return false;
            }
            if (hit_num >= limit) {
                return true;  // limit already full; this doc lies beyond it
            }
            const int64_t take =
                std::min<int64_t>(pending.size(), limit - hit_num);
            doc_offsets.push_back(current_doc_id);
            element_indices.push_back(
                {pending.begin(), pending.begin() + take});
            hit_num += take;
            return take < static_cast<int64_t>(pending.size());
        };
        std::optional<size_t> elem_opt = element_bitset.find_first(false);
        while (elem_opt.has_value()) {
            if (hit_num >= limit) {
                // Limit exactly filled by an earlier flush: any further passing
                // element lies beyond it.
                return std::tuple{
                    std::move(doc_offsets), std::move(element_indices), true};
            }
            const int64_t elem_id = static_cast<int64_t>(*elem_opt);
            const auto [doc_id, elem_idx] =
                struct_element_offsets->ElementIDToRowID(elem_id);
            if (cursor_doc_offset.has_value() &&
                doc_id == cursor_doc_offset.value() &&
                elem_idx <= cursor->last_element_offset) {
                elem_opt = element_bitset.find_next(elem_id, false);
                continue;
            }
            if (doc_id != current_doc_id) {
                const auto key = value_at(doc_id);
                const bool new_group =
                    !group_key.has_value() || key != *group_key;
                if (new_group && current_doc_id >= 0) {
                    // Flush the previous group's last doc.
                    if (emit_doc()) {
                        return std::tuple{std::move(doc_offsets),
                                          std::move(element_indices),
                                          true};
                    }
                }
                group_key = key;
                current_doc_id = doc_id;
                pending.clear();
            }
            pending.push_back(static_cast<int32_t>(elem_idx));
            elem_opt = element_bitset.find_next(elem_id, false);
        }
        const bool more = emit_doc();
        return std::tuple{
            std::move(doc_offsets), std::move(element_indices), more};
    };

    switch (primary_key_type_) {
        case DataType::INT64:
            return dedup_elements([&](int64_t doc_offset) {
                auto [cid, off_in_chunk] =
                    pk_column->GetChunkIDByOffset(doc_offset);
                auto src = reinterpret_cast<const int64_t*>(
                    all_chunk_pins[cid].get()->RawData());
                return src[off_in_chunk];
            });
        case DataType::VARCHAR:
            return dedup_elements([&](int64_t doc_offset) {
                auto [cid, off_in_chunk] =
                    pk_column->GetChunkIDByOffset(doc_offset);
                auto string_chunk =
                    static_cast<StringChunk*>(all_chunk_pins[cid].get());
                return string_chunk->operator[](off_in_chunk);
            });
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported type {}", primary_key_type_));
    }
}

ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl(
    SealedFieldLayoutPtr schema,
    IndexMetaPtr index_meta,
    const SegcoreConfig& segcore_config,
    int64_t segment_id,
    bool is_sorted_by_pk)
    : segcore_config_(segcore_config),
      mmap_descriptor_(storage::MmapManager::GetInstance()
                           .GetMmapChunkManager()
                           ->Register()),
      id_(segment_id),
      primary_key_field_id_(
          schema->get_primary_field_id().value_or(FieldId(-1))),
      primary_key_type_(schema->get_primary_field_type()),
      is_sorted_by_pk_(is_sorted_by_pk),
      // Every branch reports a row's matches in input order; DeletedRecord
      // relies on it.
      deleted_record_(std::make_shared<DeletedRecord<true>>(
          nullptr,
          [this](const std::vector<PkType>& pks,
                 const Timestamp* timestamps,
                 const std::function<void(const SegOffset offset,
                                          const Timestamp ts)>& callback) {
              auto snapshot = CapturePublishedState();
              auto runtime = snapshot->runtime;
              if (snapshot->commit_ts != 0) {
                  // For import segments with commit_ts, row timestamps are
                  // overwritten to commit_ts. Filter with the same published
                  // snapshot used for PK lookup, so pre-commit and
                  // same-timestamp deletes never reach DeletedRecord.
                  auto delete_is_after_insert = [&](size_t i) {
                      return timestamps[i] > snapshot->commit_ts;
                  };
                  // PKIndexed segments (physically unsorted, PK lookup index
                  // registered) share the lazy pk2offset path here: delete
                  // replay needs per-key offsets + timestamps, which the
                  // STL_SORT reader surface does not expose; the lazily built
                  // pk2offset is functionally equivalent (design 20261119).
                  if (!is_sorted_by_pk_) {
                      if (runtime != nullptr &&
                          runtime->virtual_pk2offset != nullptr) {
                          for (size_t i = 0; i < pks.size(); i++) {
                              if (!delete_is_after_insert(i)) {
                                  continue;
                              }
                              for (auto offset :
                                   runtime->virtual_pk2offset->find(pks[i])) {
                                  callback(SegOffset(offset), timestamps[i]);
                              }
                          }
                          return;
                      }
                      auto pk_index = PinPkIndex(runtime, nullptr);
                      auto* pk_cell = pk_index.get();
                      if (pk_cell == nullptr || !pk_cell->has_pk2offset()) {
                          return;
                      }
                      for (size_t i = 0; i < pks.size(); i++) {
                          if (!delete_is_after_insert(i)) {
                              continue;
                          }
                          auto offsets = pk_cell->pk2offset().find(pks[i]);
                          for (auto offset : offsets) {
                              callback(SegOffset(offset), timestamps[i]);
                          }
                      }
                  } else {
                      // read_ts() inside search_batch_pks yields commit_ts for
                      // these segments, so insert_ts < delete_ts with
                      // include_same_ts=false is delete_is_after_insert.
                      this->search_batch_pks(
                          pks,
                          [&](const size_t idx) { return timestamps[idx]; },
                          false,
                          callback);
                  }
              } else {
                  this->search_batch_pks(
                      pks,
                      [&](const size_t idx) { return timestamps[idx]; },
                      false,
                      callback);
              }
          },
          segment_id)) {
    if (schema->index_meta() != index_meta) {
        schema = schema->WithIndexMeta(index_meta);
    }
    auto load_info = std::make_shared<const SegmentLoadInfo>(
        milvus::proto::segcore::SegmentLoadInfo(), schema);
    std::atomic_store(&published_state_,
                      BuildPublishedState(schema, load_info, commit_ts_));
}

ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl(
    const ChunkedSegmentSealedImpl& source,
    std::shared_ptr<const PublishedSegmentState> state)
    : read_state_fork_(true),
      deleted_record_(source.deleted_record_),
      published_state_(std::move(state)),
      id_(source.id_),
      primary_key_field_id_(source.primary_key_field_id_),
      primary_key_type_(source.primary_key_type_),
      commit_ts_(published_state_->commit_ts),
      segcore_config_(source.segcore_config_),
      is_sorted_by_pk_(source.is_sorted_by_pk_),
      reader_mutex_(source.reader_mutex_) {
}

std::unique_ptr<ChunkedSegmentSealedImpl>
ChunkedSegmentSealedImpl::PinReadState() const {
    // Share column, index and reader handles, but give this independently
    // published/destructed instance its own expression-cache generation.
    return std::unique_ptr<ChunkedSegmentSealedImpl>(
        new ChunkedSegmentSealedImpl(
            *this, ClonePublishedState(CapturePublishedState())));
}

void
ChunkedSegmentSealedImpl::AdoptReadState(const ChunkedSegmentSealedImpl& read) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    AssertInfo(id_ == read.id_ && read.read_state_fork_,
               "adopting a read state requires a fork of the same segment");
    PublishStateOnline(ClonePublishedState(read.CapturePublishedState()));
}

ChunkedSegmentSealedImpl::~ChunkedSegmentSealedImpl() {
    // The token scopes cleanup to this incarnation even if another segment
    // with the same ID has already been loaded in this process.
    exec::RunExprCacheBestEffort([&] {
        auto retired = exec::ExprResCacheManager::Instance().RetireGeneration(
            id_, CapturePublishedState()->expr_cache_generation);
    });
    if (mmap_descriptor_ != nullptr) {
        auto mm = storage::MmapManager::GetInstance().GetMmapChunkManager();
        mm->UnRegister(mmap_descriptor_);
    }
}

void
ChunkedSegmentSealedImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                         SystemFieldType system_type,
                                         const int64_t* seg_offsets,
                                         int64_t count,
                                         void* output) const {
    auto snapshot = CapturePublishedState();
    AssertInfo(snapshot->system_field_ready,
               "System field isn't ready when do bulk_insert, segID:{}",
               id_);
    switch (system_type) {
        case SystemFieldType::Timestamp: {
            auto* dst = static_cast<Timestamp*>(output);
            // Import/CDC segments: every row carries commit_ts_, including
            // v2/v3 column-group segments where the raw timestamp column is
            // published in runtime but never overwritten. Short-circuit
            // before consulting the column.
            auto runtime = snapshot->runtime;
            auto effective_commit_ts =
                snapshot->commit_ts != 0
                    ? std::optional<Timestamp>{snapshot->commit_ts}
                    : std::nullopt;
            for (int64_t i = 0; i < count; ++i) {
                dst[i] =
                    ReadTimestamp(seg_offsets[i], runtime, effective_commit_ts);
            }
            break;
        }
        case SystemFieldType::RowId:
            ThrowInfo(ErrorCode::Unsupported, "RowId retrieve not supported");
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unknown subscript fields", system_type));
    }
}

void
ChunkedSegmentSealedImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                         FieldId field_id,
                                         DataType data_type,
                                         const int64_t* seg_offsets,
                                         int64_t count,
                                         void* data,
                                         TargetBitmap& valid_map,
                                         bool small_int_raw_type) const {
    bulk_subscript_from_state(CapturePublishedState(),
                              op_ctx,
                              field_id,
                              data_type,
                              seg_offsets,
                              count,
                              data,
                              valid_map,
                              small_int_raw_type);
}

void
ChunkedSegmentSealedImpl::bulk_subscript_from_state(
    const std::shared_ptr<const PublishedSegmentState>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    DataType data_type,
    const int64_t* seg_offsets,
    int64_t count,
    void* data,
    TargetBitmap& valid_map,
    bool small_int_raw_type) const {
    if (count == 0) {
        return;
    }
    auto& field_meta = snapshot->fields->operator[](field_id);
    bool use_field_data =
        SegcoreConfig::default_config()
            .get_prefer_field_data_when_index_has_raw_data() &&
        HasFieldDataFromState(*snapshot, field_id);
    if (!use_field_data) {
        auto reader =
            CreateScalarValueReaderFromState(*snapshot, op_ctx, field_id);
        if (reader) {
            auto gather = [&]<typename Input,
                              typename Output = index::owned_t<Input>>() {
                auto* values =
                    dynamic_cast<const index::IScalarValueReader<Input>*>(
                        reader.get());
                AssertInfo(values != nullptr,
                           "index reader for field {} does not support value "
                           "lookup",
                           field_id.get());
                auto* output = static_cast<Output*>(data);
                valid_map.reset();
                values->Gather(seg_offsets,
                               count,
                               [&](int64_t i, const Input* value, bool valid) {
                                   valid_map.set(i, valid);
                                   if (valid) {
                                       AssertInfo(value != nullptr,
                                                  "index reader returned a "
                                                  "null value for valid row {}",
                                                  i);
                                       output[i] = *value;
                                   }
                               });
            };
            switch (data_type) {
                case DataType::BOOL:
                    gather.operator()<bool>();
                    return;
                case DataType::INT8:
                    if (small_int_raw_type) {
                        gather.operator()<int8_t>();
                    } else {
                        gather.operator()<int8_t, int32_t>();
                    }
                    return;
                case DataType::INT16:
                    if (small_int_raw_type) {
                        gather.operator()<int16_t>();
                    } else {
                        gather.operator()<int16_t, int32_t>();
                    }
                    return;
                case DataType::INT32:
                    gather.operator()<int32_t>();
                    return;
                case DataType::TIMESTAMPTZ:
                case DataType::INT64:
                    gather.operator()<int64_t>();
                    return;
                case DataType::FLOAT:
                    gather.operator()<float>();
                    return;
                case DataType::DOUBLE:
                    gather.operator()<double>();
                    return;
                case DataType::STRING:
                case DataType::VARCHAR:
                case DataType::TEXT:
                    gather.operator()<std::string_view>();
                    return;
                default:
                    break;
            }
        }
    }
    // Keep a shared column owner from the captured runtime instead of reading
    // through a mutable live map.
    // we have to clone the shared pointer, to make sure it won't get released
    // if segment released
    auto column =
        RequireReadyColumn(*snapshot,
                           field_id,
                           "field must exist and be ready for bulk_subscript");
    if (data_type == DataType::ARRAY && field_meta.is_native_list_array()) {
        ThrowInfo(ErrorCode::Unsupported,
                  "raw Array* API does not support native-list ARRAY field "
                  "{}; use protobuf retrieve output",
                  field_id.get());
    }
    auto take = TakeColumnData(op_ctx,
                               column.get(),
                               TakeTargetType(field_meta),
                               seg_offsets,
                               count,
                               TakePinPolicy::Batch);
    if (column->IsNullable()) {
        valid_map.set(0, count, true);
    } else {
        valid_map.set();
    }
    const auto set_validity = [&valid_map](int64_t i, bool valid) {
        if (!valid) {
            valid_map.reset(i);
        }
    };
    switch (data_type) {
        case DataType::BOOL: {
            bulk_subscript_impl<bool>(
                *take, static_cast<bool*>(data), set_validity);
            break;
        }
        case DataType::INT8: {
            if (small_int_raw_type) {
                bulk_subscript_impl<int8_t, int8_t>(
                    *take, static_cast<int8_t*>(data), set_validity);
            } else {
                bulk_subscript_impl<int8_t, int32_t>(
                    *take, static_cast<int32_t*>(data), set_validity);
            }
            break;
        }
        case DataType::INT16: {
            if (small_int_raw_type) {
                bulk_subscript_impl<int16_t, int16_t>(
                    *take, static_cast<int16_t*>(data), set_validity);
            } else {
                bulk_subscript_impl<int16_t, int32_t>(
                    *take, static_cast<int32_t*>(data), set_validity);
            }
            break;
        }
        case DataType::INT32: {
            bulk_subscript_impl<int32_t>(
                *take, static_cast<int32_t*>(data), set_validity);
            break;
        }
        case DataType::TIMESTAMPTZ:
        case DataType::INT64: {
            bulk_subscript_impl<int64_t>(
                *take, static_cast<int64_t*>(data), set_validity);
            break;
        }
        case DataType::FLOAT: {
            bulk_subscript_impl<float>(
                *take, static_cast<float*>(data), set_validity);
            break;
        }
        case DataType::DOUBLE: {
            bulk_subscript_impl<double>(
                *take, static_cast<double*>(data), set_validity);
            break;
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT: {
            bulk_subscript_ptr_impl<std::string>(
                *take, static_cast<std::string*>(data), set_validity);
            break;
        }
        case DataType::JSON: {
            bulk_subscript_ptr_impl<Json>(
                *take, static_cast<Json*>(data), set_validity);
            break;
        }
        case DataType::GEOMETRY: {
            bulk_subscript_ptr_impl<std::string>(
                *take, static_cast<std::string*>(data), set_validity);
            break;
        }
        case DataType::ARRAY: {
            auto dst = static_cast<Array*>(data);
            CopyTakenValues<ArrayView>(
                *take,
                [dst](int64_t i, const ArrayView& value) {
                    value.output_data(dst[i]);
                },
                set_validity);
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported data type {}",
                                  field_meta.get_data_type()));
        }
    }
}

template <typename S, typename T, typename SetValidity>
void
ChunkedSegmentSealedImpl::bulk_subscript_impl(
    const ColumnInterface::TakeResult& take,
    T* dst,
    SetValidity&& set_validity) {
    static_assert(std::is_fundamental_v<S> && std::is_fundamental_v<T>);
    CopyTakenValues<S>(
        take,
        [dst](int64_t i, S value) { dst[i] = static_cast<T>(value); },
        std::forward<SetValidity>(set_validity));
}

// for dense vector
void
ChunkedSegmentSealedImpl::bulk_subscript_impl(milvus::OpContext* op_ctx,
                                              int64_t element_sizeof,
                                              ChunkStorage* field,
                                              const int64_t* seg_offsets,
                                              int64_t count,
                                              void* dst_raw) {
    auto dst_vec = reinterpret_cast<char*>(dst_raw);
    field->BulkVectorValueAt(
        op_ctx, dst_vec, seg_offsets, element_sizeof, count);
}

template <typename S, typename SetValidity>
void
ChunkedSegmentSealedImpl::bulk_subscript_ptr_impl(
    const ColumnInterface::TakeResult& take,
    google::protobuf::RepeatedPtrField<std::string>* dst,
    SetValidity&& set_validity) {
    static_assert(std::is_same_v<S, Json> || std::is_same_v<S, std::string>);
    using Value =
        std::conditional_t<std::is_same_v<S, Json>, Json, std::string_view>;
    CopyTakenValues<Value>(
        take,
        [dst](int64_t i, const Value& value) {
            if constexpr (std::is_same_v<S, Json>) {
                dst->at(i) = std::string(value.data());
            } else {
                dst->at(i) = std::string(value);
            }
        },
        std::forward<SetValidity>(set_validity));
}

template <typename S, typename T, typename SetValidity>
void
ChunkedSegmentSealedImpl::bulk_subscript_ptr_impl(
    const ColumnInterface::TakeResult& take,
    T* dst,
    SetValidity&& set_validity) {
    static_assert(std::is_same_v<S, Json> || std::is_same_v<S, std::string>);
    if constexpr (std::is_same_v<S, Json>) {
        CopyTakenValues<Json>(
            take,
            [dst](int64_t i, const Json& json) {
                dst[i] = CopyJsonForOutput(json);
            },
            [&](int64_t i, bool valid) {
                set_validity(i, valid);
                if (!valid) {
                    dst[i] = Json{};
                }
            });
    } else {
        CopyTakenValues<std::string_view>(
            take,
            [dst](int64_t i, std::string_view value) { dst[i] = T(value); },
            std::forward<SetValidity>(set_validity));
    }
}

template <typename T, typename SetValidity>
void
ChunkedSegmentSealedImpl::bulk_subscript_array_impl(
    const ColumnInterface::TakeResult& take,
    google::protobuf::RepeatedPtrField<T>* dst,
    SetValidity&& set_validity) {
    CopyTakenValues<ArrayView>(
        take,
        [dst](int64_t i, const ArrayView& value) {
            value.output_data(dst->at(i));
        },
        std::forward<SetValidity>(set_validity));
}

template <typename T>
void
ChunkedSegmentSealedImpl::bulk_subscript_vector_array_impl(
    milvus::OpContext* op_ctx,
    const ChunkStorage* column,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<T>* dst) {
    column->BulkVectorArrayAt(
        op_ctx,
        [dst](VectorFieldProto&& array, size_t i) {
            dst->at(i) = std::move(array);
        },
        seg_offsets,
        count);
}

static std::vector<std::string>
ReadTextLobBatch(
    const std::string& lob_base_path,
    const std::vector<milvus_storage::lob_column::EncodedRef>& encoded_refs) {
    if (encoded_refs.empty()) {
        return {};
    }

    auto properties = milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                          .GetProperties();
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();

    auto& cache = GetGlobalTextColumnCache();
    return cache.ReadBatch(lob_base_path, fs, properties, encoded_refs);
}

void
ChunkedSegmentSealedImpl::bulk_subscript_text_impl(
    FieldId field_id,
    const std::shared_ptr<const RuntimeResourceState>& runtime,
    const ColumnInterface::TakeResult& take,
    google::protobuf::RepeatedPtrField<std::string>* dst,
    bool* validity) const {
    auto runtime_snapshot =
        runtime != nullptr ? runtime : BuildRuntimeResourceState();
    auto it = runtime_snapshot->text_lob_paths.find(field_id);
    AssertInfo(it != runtime_snapshot->text_lob_paths.end(),
               "TEXT field {} has no LOB path. TEXT type requires StorageV3 "
               "with manifest. segment_id={}",
               field_id.get(),
               id_);
    const auto& lob_base_path = it->second;

    std::vector<milvus_storage::lob_column::EncodedRef> encoded_refs;
    std::vector<int64_t> valid_indices;
    encoded_refs.reserve(take.Size());
    valid_indices.reserve(take.Size());
    CopyTakenValues<std::string_view>(
        take,
        [&encoded_refs, &valid_indices](int64_t i, std::string_view value) {
            encoded_refs.push_back(
                MakeTextLobEncodedRef(value.data(), value.size()));
            valid_indices.push_back(i);
        },
        [validity](int64_t i, bool valid) {
            if (validity != nullptr) {
                validity[i] = valid;
            }
        });

    if (encoded_refs.empty()) {
        return;
    }

    auto texts = ReadTextLobBatch(lob_base_path, encoded_refs);
    AssertInfo(texts.size() == valid_indices.size(),
               "TEXT batch returned an unexpected row count");
    for (size_t i = 0; i < valid_indices.size(); ++i) {
        *dst->Mutable(valid_indices[i]) = std::move(texts[i]);
    }
}

folly::SemiFuture<TextReadBatch>
ChunkedSegmentSealedImpl::bulk_subscript_text_views_async_from_state(
    const std::shared_ptr<const PublishedSegmentState>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count,
    TextReadWindow* window) const {
    AssertInfo(snapshot->fields->has_field(field_id),
               "async TEXT field must exist in the pinned snapshot");
    const auto& meta = snapshot->fields->operator[](field_id);
    AssertInfo(meta.get_data_type() == DataType::TEXT,
               "async TEXT read requires a TEXT field");
    AssertInfo(!window || window->max_lob_rows > 0,
               "TEXT read window requires positive max_lob_rows");
    TextReadBatch result;
    if (count == 0 || meta.is_external_field() ||
        !HasFieldDataFromState(*snapshot, field_id) ||
        IndexHasRawDataFromState(*snapshot, field_id)) {
        if (window) {
            count = std::min(count, window->max_lob_rows);
            window->rows_read = count;
            window->lob_rows_read = 0;
        }
        std::shared_ptr<DataArray> owner = bulk_subscript_from_state(
            snapshot, op_ctx, field_id, seg_offsets, count);
        const auto& validity = GetFieldDataRowValidData(*owner);
        result.validity.assign(validity.begin(), validity.end());
        for (const auto& text : owner->scalars().string_data().data())
            result.payload.values.emplace_back(text);
        result.payload.owners.push_back(std::move(owner));
        return folly::makeSemiFuture(std::move(result));
    }
    auto column = get_column(snapshot->runtime, field_id);
    AssertInfo(column != nullptr,
               "field {} must exist when reading TEXT views",
               field_id.get());
    auto take = TakeColumnData(op_ctx,
                               column.get(),
                               TakeTargetType(meta),
                               seg_offsets,
                               count,
                               TakePinPolicy::Batch);
    // Bound speculative ownership separately for inline bytes and external
    // values. LOB references do not encode the uncompressed payload size.
    constexpr size_t kMaxInlineBytes = 8 << 20;
    size_t inline_bytes = 0;
    int64_t lob_rows = 0;
    std::vector<milvus_storage::lob_column::EncodedRef> refs;
    std::vector<int64_t> positions;
    refs.reserve(count);
    positions.reserve(count);
    const bool nullable = column->IsNullable();
    if (nullable)
        result.validity.reserve(count);
    const auto items = take->Access<std::string_view>();
    int64_t consumed = 0;
    for (; consumed < count; ++consumed) {
        const auto item = items[consumed];
        if (item.is_valid) {
            const auto value = *item.value;
            auto ref = MakeTextLobEncodedRef(value.data(), value.size());
            if (ref.size > 0) {
                if (milvus_storage::lob_column::IsInlineData(ref.data)) {
                    if (window && consumed > 0 &&
                        inline_bytes + ref.size > kMaxInlineBytes)
                        break;
                    inline_bytes += ref.size;
                } else {
                    if (window && lob_rows == window->max_lob_rows)
                        break;
                    ++lob_rows;
                }
            }
            refs.push_back(ref);
            positions.push_back(consumed);
        }
        if (nullable)
            result.validity.push_back(item.is_valid);
    }
    if (window) {
        window->rows_read = consumed;
        window->lob_rows_read = lob_rows;
    }
    if (refs.empty()) {
        result.payload.values.resize(consumed);
        return folly::makeSemiFuture(std::move(result));
    }
    if (lob_rows == 0) {
        result.payload.values.resize(consumed);
        bool has_borrowed_view = false;
        for (size_t i = 0; i < refs.size(); ++i) {
            if (refs[i].data != nullptr && refs[i].size > 0) {
                const uint8_t* payload = nullptr;
                size_t payload_size = 0;
                milvus_storage::lob_column::DecodeInlineData(
                    refs[i].data, refs[i].size, &payload, &payload_size);
                if (payload_size > 0) {
                    result.payload.values[positions[i]] = std::string_view(
                        reinterpret_cast<const char*>(payload), payload_size);
                    has_borrowed_view = true;
                }
            }
        }
        if (has_borrowed_view) {
            if (take->IsOwned()) {
                result.payload.owners.push_back(take->GetOwn().owner);
            } else {
                result.payload.owners.push_back(
                    std::shared_ptr<ColumnInterface::TakeResult>(
                        std::move(take)));
            }
        }
        return folly::makeSemiFuture(std::move(result));
    }
    // Legacy segments can have default-filled TEXT columns without a manifest.
    // Only batches containing LOB references require a LOB path.
    auto it = snapshot->runtime->text_lob_paths.find(field_id);
    AssertInfo(it != snapshot->runtime->text_lob_paths.end(),
               "TEXT field {} has no LOB path",
               field_id.get());
    result.payload.values.resize(consumed);
    // The cache consumes refs before returning. Neither take, offsets nor
    // op_ctx escapes; the future owns inline strings and LOB Arrow buffers.
    auto pending = GetGlobalTextColumnCache().ReadBatchViewsAsync(
        it->second,
        GetDefaultArrowFileSystem(),
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .GetProperties(),
        refs);
    return std::move(pending).deferValue(
        [result = std::move(result),
         positions = std::move(positions),
         snapshot](milvus_storage::lob_column::LobBatchViews&& texts) mutable {
            AssertInfo(texts.values.size() == positions.size(),
                       "TEXT batch returned an unexpected row count");
            for (size_t i = 0; i < positions.size(); ++i)
                result.payload.values[positions[i]] = texts.values[i];
            result.payload.owners = std::move(texts.owners);
            return std::move(result);
        });
}

void
ChunkedSegmentSealedImpl::ClearData() {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto runtime_snapshot = CaptureRuntimeResourceState();
    auto retired_indexings =
        runtime_snapshot != nullptr
            ? runtime_snapshot->indexes.SnapshotEntries()
            : std::vector<std::shared_ptr<IndexInventory::Entry>>{};
    ClearPublishedStateLocked();
    for (const auto& slot : retired_indexings) {
        cancel_warmup(slot);
    }
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::fill_with_empty(const FieldMeta& field_meta,
                                          int64_t count,
                                          int64_t valid_count,
                                          const void* valid_data) {
    if (IsVectorDataType(field_meta.get_data_type())) {
        return CreateEmptyVectorDataArray(
            count, valid_count, valid_data, field_meta);
    }
    return CreateEmptyScalarDataArray(count, field_meta);
}

void
ChunkedSegmentSealedImpl::CreateTextIndex(FieldId field_id,
                                          milvus::OpContext* op_ctx) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    const auto fields = CaptureFieldLayout();
    CreateTextIndexWithSchema(field_id,
                              fields,
                              TextIndexBuildInfo::Prepare(*fields, field_id),
                              op_ctx,
                              true,
                              nullptr);
}

void
ChunkedSegmentSealedImpl::ScopedTextIndexBuildGuard::Register() {
    std::unique_lock lck(segment_.mutex_);

    AssertInfo(segment_.pending_text_index_fields_.count(field_id_) == 0,
               "text index for field {} is already being built",
               field_id_.get());

    segment_.pending_text_index_fields_.insert(field_id_);
    registered_ = true;
}

void
ChunkedSegmentSealedImpl::ScopedTextIndexBuildGuard::Commit() {
    std::unique_lock lck(segment_.mutex_);

    AssertInfo(segment_.pending_text_index_fields_.count(field_id_) == 1,
               "text index for field {} lost pending build state",
               field_id_.get());

    segment_.pending_text_index_fields_.erase(field_id_);
    committed_ = true;
}

ChunkedSegmentSealedImpl::ScopedTextIndexBuildGuard::
    ~ScopedTextIndexBuildGuard() {
    if (!registered_ || committed_) {
        return;
    }
    std::unique_lock lck(segment_.mutex_);
    segment_.pending_text_index_fields_.erase(field_id_);
}

void
ChunkedSegmentSealedImpl::CreateTextIndexWithSchema(
    FieldId field_id,
    const SealedFieldLayoutPtr& schema_snapshot,
    const TextIndexBuildInfo& build,
    milvus::OpContext* op_ctx,
    bool publish_marker,
    RuntimeResourceState* runtime) {
    CheckCancellation(op_ctx,
                      id_,
                      field_id.get(),
                      "ChunkedSegmentSealedImpl::CreateTextIndex()");

    std::shared_ptr<RuntimeResourceState> owned_runtime;
    auto* target_runtime = runtime;
    if (target_runtime == nullptr) {
        owned_runtime = CloneMutableRuntimeResourceState();
        target_runtime = owned_runtime.get();
    }
    auto existing = target_runtime->indexes.Entries(field_id);
    AssertInfo(
        std::none_of(existing.begin(), existing.end(), is_text_registration),
        "text index for field {} already exists, refusing to rebuild",
        field_id.get());

    ScopedTextIndexBuildGuard build_guard(*this, field_id);
    build_guard.Register();

    const auto& field_meta = schema_snapshot->operator[](field_id);
    std::string unique_id = GetUniqueFieldId(field_meta.get_id().get());
    const auto row_count = target_runtime->row_count;
    AssertInfo(row_count >= 0,
               "text index field {} has negative row count",
               field_id.get());
    const auto declared_row_count = static_cast<size_t>(row_count);
    const bool elements = field_meta.uses_element_text_domain();
    size_t document_count = elements ? 0 : declared_row_count;
    index::TextIndexBuildParams params{
        .field_name = unique_id,
        .value_type = elements ? DataType::VARCHAR : field_meta.get_data_type(),
        .analyzer_name = "milvus_tokenizer",
        .analyzer_params = field_meta.get_analyzer_params(),
        .tantivy_index_version = index::TANTIVY_INDEX_LATEST_VERSION,
        .unique_id = unique_id,
        .local_dir = build.mmap_dir_path};
    index::TextIndexBuilder builder(std::move(params));
    // Release source cursors and pins before finalizing the index.
    {
        auto it = target_runtime->fields.find(field_id);
        std::shared_ptr<ColumnInterface> column =
            it != target_runtime->fields.end() ? it->second : nullptr;
        // TODO(plan): Plan the text-index source (raw column or scalar index) from target capabilities.
        if (column) {
            // Preserve V1's former bulk pin set; grouped Raw and Vortex keep
            // their current-source pins. Neither policy retains old batches.
            const auto scan_options = ScanOptions::ForData(
                0,
                elements ? (field_meta.is_native_list_array()
                                ? TargetType::ArrayValueView
                                : TargetType::ArrayView)
                         : TargetType::StringView,
                dynamic_cast<const ChunkedColumnBase*>(column.get()) != nullptr
                    ? ScanPinPolicy::AllCells
                    : ScanPinPolicy::CursorOwned);
            // Check for cancellation before bulk operation
            CheckCancellation(op_ctx,
                              id_,
                              field_id.get(),
                              "ChunkedSegmentSealedImpl::CreateTextIndex()");
            if (elements) {
                auto cursor = column->Scan(op_ctx, scan_options);
                AssertInfo(cursor != nullptr,
                           "struct text scan is unsupported");
                ScanBatch batch;
                StructTextValues documents;
                size_t rows = 0;
                while (cursor->Next(kTextLobIndexBuildBatchSize,
                                    ScanReadMode::DataAndValidity,
                                    &batch)) {
                    CheckCancellation(
                        op_ctx, id_, field_id.get(), "build struct text index");
                    AssertInfo(batch.row_id_start == rows && batch.size > 0 &&
                                   batch.size <= declared_row_count - rows,
                               "invalid struct text scan range");
                    documents.Clear();
                    for (int64_t i = 0; i < batch.size; ++i) {
                        if (batch.validity && !batch.validity[i]) {
                            continue;
                        }
                        if (field_meta.is_native_list_array()) {
                            documents.Append(
                                batch.values.data_as<ArrayValueView>()[i]);
                        } else {
                            documents.Append(
                                batch.values.data_as<ArrayView>()[i]);
                        }
                    }
                    builder.AddBatch(
                        {documents.values,
                         ValidityView::FromExpanded(documents.Validity())});
                    document_count += documents.values.size();
                    rows += batch.size;
                }
                AssertInfo(rows == declared_row_count,
                           "incomplete struct text scan");
            } else if (field_meta.get_data_type() == DataType::TEXT) {
                const auto* path_map = &target_runtime->text_lob_paths;
                auto it = path_map->find(field_id);
                AssertInfo(it != path_map->end(),
                           "TEXT field {} has no LOB path. TEXT type "
                           "requires StorageV3 with manifest. segment_id={}",
                           field_id.get(),
                           id_);

                const auto& lob_base_path = it->second;

                struct TextIndexEntry {
                    size_t offset;
                    bool is_valid;
                    size_t text_index;
                };
                std::vector<TextIndexEntry> entries;
                std::vector<std::string> encoded_ref_storage;
                std::vector<milvus_storage::lob_column::EncodedRef>
                    encoded_refs;
                entries.reserve(kTextLobIndexBuildBatchSize);
                encoded_ref_storage.reserve(kTextLobIndexBuildBatchSize);
                encoded_refs.reserve(kTextLobIndexBuildBatchSize);
                size_t expected_offset = 0;
                auto flush_text_entries = [&]() {
                    if (entries.empty()) {
                        return;
                    }
                    auto texts = ReadTextLobBatch(lob_base_path, encoded_refs);
                    AssertInfo(texts.size() == encoded_refs.size(),
                               "TEXT field {} LOB batch read returned {} "
                               "texts for {} refs. segment_id={}",
                               field_id.get(),
                               texts.size(),
                               encoded_refs.size(),
                               id_);
                    std::vector<std::string_view> views(entries.size());
                    FixedVector<bool> validity(entries.size(), false);
                    for (size_t i = 0; i < entries.size(); ++i) {
                        const auto& entry = entries[i];
                        if (!entry.is_valid) {
                            AssertInfo(field_meta.is_nullable(),
                                       "non-nullable text field {} produced a "
                                       "null row at offset {}",
                                       field_id.get(),
                                       entry.offset);
                            continue;
                        }
                        AssertInfo(entry.text_index < texts.size(),
                                   "TEXT field {} LOB batch is missing text "
                                   "{} for row {}",
                                   field_id.get(),
                                   entry.text_index,
                                   entry.offset);
                        views[i] = texts[entry.text_index];
                        validity[i] = true;
                    }
                    builder.AddBatch(index::ScalarBuildBatch<std::string_view>{
                        views,
                        field_meta.is_nullable()
                            ? ValidityView::FromExpanded(validity.data())
                            : ValidityView{}});
                    entries.clear();
                    encoded_ref_storage.clear();
                    encoded_refs.clear();
                    CheckCancellation(
                        op_ctx,
                        id_,
                        field_id.get(),
                        "ChunkedSegmentSealedImpl::CreateTextIndex()");
                };
                auto cursor = column->Scan(op_ctx, scan_options);
                AssertInfo(cursor != nullptr,
                           "text column scan is unsupported");
                ScanBatch batch;
                while (cursor->Next(kTextLobIndexBuildBatchSize,
                                    ScanReadMode::DataAndValidity,
                                    &batch)) {
                    AssertInfo(
                        batch.row_id_start == expected_offset &&
                            batch.size > 0 &&
                            batch.size <= declared_row_count - expected_offset,
                        "invalid text scan batch at row {} for field {}",
                        expected_offset,
                        field_id.get());
                    const auto* values =
                        batch.values.data_as<std::string_view>();
                    for (int64_t i = 0; i < batch.size; ++i) {
                        const auto offset = expected_offset++;
                        const auto is_valid =
                            !batch.validity || batch.validity[i];
                        if (!is_valid) {
                            entries.push_back({offset, false, 0});
                            if (entries.size() >= kTextLobIndexBuildBatchSize) {
                                flush_text_entries();
                            }
                            continue;
                        }
                        entries.push_back({offset, true, encoded_refs.size()});
                        encoded_ref_storage.emplace_back(values[i]);
                        encoded_refs.push_back(MakeTextLobEncodedRef(
                            encoded_ref_storage.back().data(),
                            encoded_ref_storage.back().size()));
                        if (encoded_refs.size() >=
                                kTextLobIndexBuildBatchSize ||
                            entries.size() >= kTextLobIndexBuildBatchSize) {
                            flush_text_entries();
                        }
                    }
                }
                flush_text_entries();
                AssertInfo(expected_offset == declared_row_count,
                           "text column for field {} declared {} rows but "
                           "produced {}",
                           field_id.get(),
                           declared_row_count,
                           expected_offset);
            } else {
                size_t expected_offset = 0;
                auto cursor = column->Scan(op_ctx, scan_options);
                AssertInfo(cursor != nullptr,
                           "text column scan is unsupported");
                ScanBatch batch;
                while (cursor->Next(kTextLobIndexBuildBatchSize,
                                    ScanReadMode::DataAndValidity,
                                    &batch)) {
                    AssertInfo(
                        batch.row_id_start == expected_offset &&
                            batch.size > 0 &&
                            batch.size <= declared_row_count - expected_offset,
                        "invalid text scan batch at row {} for field {}",
                        expected_offset,
                        field_id.get());
                    if (!field_meta.is_nullable() && batch.validity) {
                        for (int64_t i = 0; i < batch.size; ++i) {
                            AssertInfo(batch.validity[i],
                                       "non-nullable text field {} produced a "
                                       "null row at offset {}",
                                       field_id.get(),
                                       expected_offset + i);
                        }
                    }
                    builder.AddBatch(index::ScalarBuildBatch<std::string_view>{
                        {batch.values.data_as<std::string_view>(),
                         static_cast<size_t>(batch.size)},
                        field_meta.is_nullable() ? batch.validity
                                                 : ValidityView{}});
                    expected_offset += batch.size;
                }
                AssertInfo(expected_offset == declared_row_count,
                           "text column for field {} declared {} rows but "
                           "produced {}",
                           field_id.get(),
                           declared_row_count,
                           expected_offset);
            }
        } else {  // fetch raw data from index.
            std::optional<IndexKey> value_key;
            const auto capability =
                target_runtime->indexes.ResolveCapability(op_ctx, field_id);
            for (const auto& entry : capability.entries()) {
                if (entry.caps.value_lookup &&
                    IsStringDataType(entry.value_type) &&
                    !is_text_entry(entry)) {
                    value_key = entry.key;
                    if (entry.caps.cheap_value_lookup) {
                        break;
                    }
                }
            }
            AssertInfo(value_key.has_value(),
                       "failed to create text index, neither raw data nor "
                       "index are found");
            auto index_reader =
                target_runtime->indexes.CreateIndexReader(op_ctx, *value_key);
            auto* value_reader = dynamic_cast<
                const index::IScalarValueReader<std::string_view>*>(
                index_reader.get());
            AssertInfo(value_reader != nullptr,
                       "failed to create text index, field index cannot be "
                       "converted to a string value reader");
            if (elements) {
                const auto it =
                    target_runtime->struct_element_offsets_map.find(field_id);
                AssertInfo(
                    it != target_runtime->struct_element_offsets_map.end(),
                    "missing struct element offsets");
                document_count = it->second->GetTotalElementCount();
            }
            AssertInfo(
                index_reader->CoordDomain() == (elements
                                                    ? index::Domain::Element
                                                    : index::Domain::Row) &&
                    index_reader->Count() == document_count,
                "text source index for field {} has unexpected coordinates "
                "or document count: expected {}, got {}",
                field_id.get(),
                document_count,
                index_reader->Count());

            std::vector<int64_t> offsets(kTextLobIndexBuildBatchSize);
            std::vector<std::string> values(kTextLobIndexBuildBatchSize);
            std::vector<std::string_view> views(kTextLobIndexBuildBatchSize);
            FixedVector<bool> validity(kTextLobIndexBuildBatchSize, false);
            std::vector<uint8_t> seen(kTextLobIndexBuildBatchSize, 0);
            for (size_t batch_start = 0; batch_start < document_count;
                 batch_start += kTextLobIndexBuildBatchSize) {
                const auto batch_size = std::min(kTextLobIndexBuildBatchSize,
                                                 document_count - batch_start);
                for (size_t i = 0; i < batch_size; ++i) {
                    offsets[i] = static_cast<int64_t>(batch_start + i);
                    values[i].clear();
                    views[i] = {};
                    validity[i] = false;
                    seen[i] = 0;
                }
                value_reader->Gather(
                    offsets.data(),
                    static_cast<int64_t>(batch_size),
                    [&](int64_t i, const std::string_view* value, bool valid) {
                        AssertInfo(
                            i >= 0 && static_cast<size_t>(i) < batch_size,
                            "text gather output {} exceeds batch size "
                            "{}",
                            i,
                            batch_size);
                        const auto pos = static_cast<size_t>(i);
                        AssertInfo(seen[pos] == 0,
                                   "text gather produced output {} twice",
                                   i);
                        seen[pos] = 1;
                        AssertInfo(
                            valid ||
                                (elements ? field_meta.is_element_nullable()
                                          : field_meta.is_nullable()),
                            "non-nullable text field {} produced a "
                            "null row at offset {}",
                            field_id.get(),
                            offsets[pos]);
                        validity[pos] = valid;
                        if (valid) {
                            AssertInfo(
                                value != nullptr,
                                "text value reader returned a null value");
                            values[pos].assign(value->data(), value->size());
                        }
                    });
                for (size_t i = 0; i < batch_size; ++i) {
                    AssertInfo(
                        seen[i] != 0, "text gather omitted row {}", offsets[i]);
                    if (validity[i]) {
                        views[i] = values[i];
                    }
                }
                builder.AddBatch(index::ScalarBuildBatch<std::string_view>{
                    std::span<const std::string_view>(views.data(), batch_size),
                    (elements ? field_meta.is_element_nullable()
                              : field_meta.is_nullable())
                        ? ValidityView::FromExpanded(validity.data())
                        : ValidityView{}});
                CheckCancellation(
                    op_ctx,
                    id_,
                    field_id.get(),
                    "ChunkedSegmentSealedImpl::CreateTextIndex()");
            }
        }
    }

    // Check for cancellation before finalizing
    CheckCancellation(op_ctx,
                      id_,
                      field_id.get(),
                      "ChunkedSegmentSealedImpl::CreateTextIndex()");

    auto artifact = std::move(builder).Finish(document_count);
    auto storage = std::move(*artifact).IntoStorage();
    const index::IndexMetadata metadata{
        index::ReaderCaps{.text_match = true, .nested = elements},
        elements ? index::Domain::Element : index::Domain::Row,
        storage->value_type_,
        storage->count_};
    auto load_info = CaptureLoadInfoSnapshot();
    auto translator = std::make_unique<CompletedTextStorageTranslator>(
        std::move(storage),
        fmt::format("seg_{}_local_text_{}", id_, field_id.get()),
        id_,
        build.enable_mmap,
        load_info != nullptr ? load_info->GetInsertChannel() : std::string{});
    auto slot = cachinglayer::Manager::GetInstance()
                    .CreateCacheSlot<index::TextIndexStorage>(
                        std::move(translator), op_ctx);
    auto index = std::make_shared<index::TextIndex>(std::move(slot), metadata);

    CheckCancellation(op_ctx,
                      id_,
                      field_id.get(),
                      "ChunkedSegmentSealedImpl::CreateTextIndex()");
    IndexCapabilityEntry meta{AllocateLocalIndexKey(*target_runtime, field_id)};
    meta.family = index::families::kText;
    meta.value_type = metadata.value_type;
    meta.caps = metadata.caps;
    auto replaced = target_runtime->indexes.Register(
        std::make_shared<IndexInventory::Entry>(std::move(meta),
                                                std::move(index)));
    AssertInfo(replaced == nullptr,
               "local text index unexpectedly replaced another generation");
    build_guard.Commit();

    if (owned_runtime != nullptr) {
        auto current = CapturePublishedState();
        auto next = ClonePublishedState(current);
        next->runtime = ToConstRuntimeState(std::move(owned_runtime));
        if (publish_marker) {
            next->load_info =
                CloneLoadInfoWithTextIndexCreated(next->load_info, field_id);
        }
        NormalizePublishedState(*next);
        PublishStateOnline(std::move(next));
    }
}

void
ChunkedSegmentSealedImpl::CreateTextIndexWithSchema(
    FieldId field_id,
    const SealedFieldLayoutPtr& schema_snapshot,
    const TextIndexBuildInfo& build,
    milvus::OpContext* op_ctx,
    StagedStateCommitter& committer) {
    // Removed stats can leave a persisted reader in the cloned runtime.
    committer.Commit([&](RuntimeResourceState&, PublishedSegmentState&) {
        committer.StageTextIndexDropLocked(field_id);
    });
    CreateTextIndexWithSchema(
        field_id, schema_snapshot, build, op_ctx, false, committer.runtime());
}

void
ChunkedSegmentSealedImpl::RecordDefaultFieldsFilledLocked(
    const std::vector<FieldId>& field_ids) {
    if (field_ids.empty()) {
        return;
    }
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        state.load_info =
            CloneLoadInfoWithDefaultFilled(state.load_info, field_ids);
        state.use_take_for_output = state.load_info != nullptr &&
                                    state.load_info->GetUseTakeForOutput();
        ClearFieldBitsForAbsentLoadInfo(state);
        SetSystemFieldReadyInState(state, state.load_info.get());
    });
}

void
ChunkedSegmentSealedImpl::RecordTextIndexCreated(
    SegmentLoadInfo& segment_load_info, FieldId field_id) {
    segment_load_info.SetTextIndexCreated(field_id);
}
namespace {

IndexInventory::ResolvedData
CreateTextIndexCacheSlot(milvus::OpContext* op_ctx,
                         const proto::indexcgo::LoadTextIndexInfo& info_proto,
                         int64_t segment_id,
                         int64_t num_rows,
                         const std::string& shard) {
    // Check for cancellation before starting
    CheckCancellation(op_ctx,
                      segment_id,
                      "ChunkedSegmentSealedImpl::BuildTextIndexFromFiles()");

    milvus::storage::FieldDataMeta field_data_meta{info_proto.collectionid(),
                                                   info_proto.partitionid(),
                                                   segment_id,
                                                   info_proto.fieldid(),
                                                   info_proto.schema()};
    milvus::storage::IndexMeta index_meta{segment_id,
                                          info_proto.fieldid(),
                                          info_proto.buildid(),
                                          info_proto.version()};
    auto field_meta = milvus::FieldMeta::ParseFrom(info_proto.schema());
    auto remote_chunk_manager =
        milvus::storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    AssertInfo(fs != nullptr, "arrow file system is null");

    milvus::Config config;
    std::vector<std::string> files;
    for (const auto& f : info_proto.files()) {
        files.push_back(f);
    }
    config[milvus::index::INDEX_FILES] = files;
    config[milvus::LOAD_PRIORITY] = info_proto.load_priority();
    config[milvus::index::ENABLE_MMAP] = info_proto.enable_mmap();
    config[milvus::index::COLLECTION_ID] = info_proto.collectionid();
    if (info_proto.warmup_policy() != "") {
        config[milvus::index::WARMUP] = info_proto.warmup_policy();
    }
    if (!info_proto.base_path().empty()) {
        config[STATS_BASE_PATH_KEY] = info_proto.base_path();
    }
    milvus::storage::FileManagerContext file_ctx(
        field_data_meta, index_meta, remote_chunk_manager, fs);
    if (!info_proto.base_path().empty()) {
        file_ctx.set_stats_base_path(info_proto.base_path());
    }

    // const auto& field_meta = schema_->operator[](field_id);
    milvus::segcore::TextMatchIndexLoadInfo load_info{
        info_proto.enable_mmap(),
        segment_id,
        info_proto.fieldid(),
        field_meta.get_analyzer_params(),
        info_proto.index_size(),
        num_rows,
        info_proto.warmup_policy(),
        shard};

    auto translator = std::make_unique<milvus::segcore::TextMatchIndexLoader>(
        load_info, file_ctx, config, op_ctx);
    IndexInventory::ResolvedData resolved{translator->Family(),
                                          translator->ValueType(),
                                          translator->Caps(),
                                          nullptr};
    resolved.index = translator->CreateIndex(op_ctx);

    CheckCancellation(op_ctx,
                      segment_id,
                      "ChunkedSegmentSealedImpl::BuildTextIndexFromFiles()");
    return resolved;
}

}  // namespace

std::shared_ptr<IndexInventory::Entry>
ChunkedSegmentSealedImpl::BuildTextIndexFromFiles(
    milvus::OpContext* op_ctx,
    const PreparedTextIndexLoad& action,
    const SegmentLoadInfo& segment_load_info) {
    const auto& info_proto = action.info;
    CheckCancellation(
        op_ctx, id_, "ChunkedSegmentSealedImpl::BuildTextIndexFromFiles()");
    auto field_meta = FieldMeta::ParseFrom(info_proto->schema());
    AssertInfo(info_proto->buildid() >= 0,
               "text index field {} has negative build id {}",
               info_proto->fieldid(),
               info_proto->buildid());
    const IndexKey key{field_meta.get_id(),
                       IndexIdentity::PreBuiltIndex(info_proto->buildid())};
    const auto num_rows = segment_load_info.GetNumOfRows();
    const auto& shard = segment_load_info.GetInsertChannel();
    if (!action.lazy) {
        auto resolved =
            CreateTextIndexCacheSlot(op_ctx, *info_proto, id_, num_rows, shard);
        IndexCapabilityEntry meta{key};
        meta.family = std::move(resolved.family);
        meta.value_type = resolved.value_type;
        meta.caps = resolved.caps;
        return std::make_shared<IndexInventory::Entry>(
            std::move(meta), std::move(resolved.index));
    }
    IndexRegistration registration{key, IndexKind::Text};
    auto static_capability =
        TextMatchIndexLoader::DeriveStaticCapability(info_proto->schema());
    IndexInventory::Factory factory = [metadata = info_proto,
                                       segment_id = id_,
                                       num_rows,
                                       shard](milvus::OpContext* ctx) {
        return CreateTextIndexCacheSlot(
            ctx, *metadata, segment_id, num_rows, shard);
    };
    return std::make_shared<IndexInventory::Entry>(
        std::move(registration),
        std::move(factory),
        std::move(static_capability));
}

std::shared_ptr<cachinglayer::CacheSlot<index::JsonKeyStats>>
ChunkedSegmentSealedImpl::BuildJsonKeyStatsIndex(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<milvus::proto::indexcgo::LoadJsonKeyIndexInfo>&
        info_proto,
    const std::string& shard) {
    auto field_id = milvus::FieldId(info_proto->fieldid());
    CheckCancellation(op_ctx,
                      id_,
                      field_id.get(),
                      "ChunkedSegmentSealedImpl::BuildJsonKeyStatsIndex()");

    if (!JSON_KEY_STATS_ENABLED.load()) {
        LOG_WARN(
            "skip load json key stats because json key stats is disabled, "
            "segment:{}, field:{}, build:{}, version:{}",
            id_,
            info_proto->fieldid(),
            info_proto->buildid(),
            info_proto->version());
        return nullptr;
    }

    LOG_INFO(
        "start register json key stats, segment:{}, field:{}, build:{}, "
        "version:{}, "
        "file_count:{}, base_path:{}, enable_mmap:{}, stats_size:{}",
        id_,
        info_proto->fieldid(),
        info_proto->buildid(),
        info_proto->version(),
        info_proto->files_size(),
        info_proto->base_path(),
        info_proto->enable_mmap(),
        info_proto->stats_size());

    auto remote_chunk_manager =
        milvus::storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    AssertInfo(fs != nullptr, "arrow file system is null");

    milvus::segcore::storagev2translator::JsonStatsLoadInfo load_info{
        segment_instance_uid(), id_, shard};
    std::unique_ptr<
        milvus::cachinglayer::Translator<milvus::index::JsonKeyStats>>
        translator = std::make_unique<
            milvus::segcore::storagev2translator::JsonStatsTranslator>(
            std::move(load_info),
            info_proto,
            std::move(remote_chunk_manager),
            std::move(fs));
    auto cache_slot =
        milvus::cachinglayer::Manager::GetInstance().CreateCacheSlot(
            std::move(translator), op_ctx);

    CheckCancellation(
        op_ctx, id_, "ChunkedSegmentSealedImpl::BuildJsonKeyStatsIndex()");
    return cache_slot;
}

void
ChunkedSegmentSealedImpl::LoadBatchJsonKeyIndexes(
    milvus::OpContext* op_ctx,
    const std::unordered_map<
        FieldId,
        std::shared_ptr<milvus::proto::indexcgo::LoadJsonKeyIndexInfo>>& infos,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer) {
    auto pool = ThreadPools::GetMiddleLoadExecutor(
        op_ctx, segment_load_info.GetPriority());
    std::vector<folly::SemiFuture<folly::Unit>> load_index_futures;
    load_index_futures.reserve(infos.size());
    auto futures_guard = folly::makeGuard(
        [&load_index_futures]() { storage::DrainFutures(load_index_futures); });

    for (const auto& [field_id, info_proto] : infos) {
        AssertInfo(field_exists_in_schema(schema_snapshot, field_id),
                   "field {} not found in schema when loading json stats",
                   field_id.get());
        auto future =
            folly::via(
                pool.get(),
                [this,
                 op_ctx,
                 field_id = field_id,
                 info = info_proto,
                 &segment_load_info,
                 &committer]() {
                    auto slot = BuildJsonKeyStatsIndex(
                        op_ctx, info, segment_load_info.GetInsertChannel());
                    if (slot == nullptr) {
                        return;
                    }
                    committer.Commit([field_id, slot = std::move(slot)](
                                         RuntimeResourceState& runtime,
                                         PublishedSegmentState&) mutable {
                        runtime.json_stats[field_id] = std::move(slot);
                    });
                })
                .semi();
        load_index_futures.emplace_back(std::move(future));
    }

    storage::WaitAllFutures(load_index_futures);
}

void
ChunkedSegmentSealedImpl::FillPrimaryKeys(const query::Plan* plan,
                                          SearchResult& results,
                                          milvus::OpContext* op_ctx) const {
    {
        std::shared_lock lck(mutex_);
        AssertInfo(plan, "empty plan");
        auto size = results.distances_.size();
        AssertInfo(results.seg_offsets_.size() == size,
                   "Size of result distances is not equal to size of ids");

        auto snapshot = CapturePublishedState();
        const auto* schema_snapshot = plan->schema_.get();
        auto pk_field_id_opt = schema_snapshot->get_primary_field_id();
        AssertInfo(pk_field_id_opt.has_value(),
                   "Cannot get primary key offset from schema");
        auto pk_field_id = pk_field_id_opt.value();
        auto pk_type = schema_snapshot->operator[](pk_field_id).get_data_type();
        AssertInfo(IsPrimaryKeyDataType(pk_type),
                   "Primary key field is not INT64 or VARCHAR type");
        if (pk_type == DataType::VARCHAR) {
            auto column = get_column(snapshot->runtime, pk_field_id);
            if (column != nullptr) {
                Assert(results.primary_keys_.size() == 0);
                results.primary_keys_.resize(size);
                results.pk_type_ = pk_type;
                if (size == 0) {
                    return;
                }

                segcore::CheckCancellation(
                    op_ctx, get_segment_id(), "FillPrimaryKeys");
                storage::LoadContext read(op_ctx);
                auto& local_ctx = read.ctx;
                // Intentionally bypass bulk_subscript's scalar-index raw-data
                // routing here: the sealed VARCHAR PK fast path reads the
                // loaded column directly to avoid DataArray materialization
                // and index reverse-lookup overhead. Storage-cost accounting
                // can differ if both index raw data and the column are
                // resident, but returned PK values are identical.
                auto take = TakeColumnData(&local_ctx,
                                           column.get(),
                                           TargetType::StringView,
                                           results.seg_offsets_.data(),
                                           size,
                                           TakePinPolicy::Batch);
                CopyTakenValues<std::string_view>(
                    *take,
                    [&results](int64_t i, std::string_view value) {
                        results.primary_keys_[i] = std::string(value);
                    },
                    [](int64_t, bool valid) {
                        AssertInfo(valid, "primary key must not be null");
                    });
                results.search_storage_cost_.scanned_remote_bytes +=
                    local_ctx.storage_usage.scanned_cold_bytes.load();
                results.search_storage_cost_.scanned_total_bytes +=
                    local_ctx.storage_usage.scanned_total_bytes.load();
                return;
            }
        }
    }

    SegmentInternalInterface::FillPrimaryKeys(plan, results, op_ctx);
}

void
ChunkedSegmentSealedImpl::ThrowIfNoRawDataMissingColumn(
    const PublishedSegmentState& snapshot, FieldId field_id) const {
    if (snapshot.fields != nullptr && snapshot.fields->is_no_raw_data_mode() &&
        snapshot.fields->IsExternalDataField(field_id)) {
        ThrowNoRawDataUnsupported(snapshot.fields->operator[](field_id));
    }
}

std::shared_ptr<ColumnInterface>
ChunkedSegmentSealedImpl::RequireColumn(const PublishedSegmentState& snapshot,
                                        FieldId field_id,
                                        const char* context) const {
    auto column = get_column(snapshot.runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(column != nullptr, "field {} {}", field_id.get(), context);
    return column;
}

std::shared_ptr<ColumnInterface>
ChunkedSegmentSealedImpl::RequireReadyColumn(
    const PublishedSegmentState& snapshot,
    FieldId field_id,
    const char* missing_column_msg) const {
    if (!get_bit_if_present(snapshot.field_data_ready_bitset, field_id)) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(get_bit_if_present(snapshot.field_data_ready_bitset, field_id),
               "Can't get bitset element at {}",
               field_id.get());
    auto column = get_column(snapshot.runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(column != nullptr, "{}", missing_column_msg);
    return column;
}

std::shared_ptr<ChunkStorage>
ChunkedSegmentSealedImpl::RequireChunkColumn(
    const PublishedSegmentState& snapshot,
    FieldId field_id,
    const char* context) const {
    auto column = get_chunk_column(snapshot.runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(column != nullptr, "field {} {}", field_id.get(), context);
    return column;
}

std::shared_ptr<ChunkStorage>
ChunkedSegmentSealedImpl::RequireReadyChunkColumn(
    const PublishedSegmentState& snapshot,
    FieldId field_id,
    const char* missing_column_msg) const {
    if (!get_bit_if_present(snapshot.field_data_ready_bitset, field_id)) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(get_bit_if_present(snapshot.field_data_ready_bitset, field_id),
               "Can't get bitset element at {}",
               field_id.get());
    auto column = get_chunk_column(snapshot.runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    }
    AssertInfo(column != nullptr, "{}", missing_column_msg);
    return column;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_raw_data_from_state(
    const PublishedSegmentState& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const FieldMeta& field_meta,
    const int64_t* seg_offsets,
    int64_t count) const {
    ThrowIfNoRawDataMissingColumn(snapshot, field_id);
    // The caller's pinned snapshot keeps the column alive for the request
    // lifetime (shared ownership lives in the published runtime).
    const auto chunks = field_meta.is_vector()
                            ? get_chunk_column(snapshot.runtime, field_id)
                            : nullptr;
    const auto* column = field_meta.is_vector()
                             ? chunks.get()
                             : BorrowColumn(snapshot.runtime, field_id);
    AssertInfo(column != nullptr,
               "field {} must exist when getting raw data",
               field_id.get());
    int64_t valid_count = count;
    const bool* valid_data = nullptr;
    const int64_t* valid_offsets = seg_offsets;
    ValidResult filter_result;

    const bool nullable_vector =
        field_meta.is_vector() && field_meta.is_nullable();
    if (nullable_vector) {
        filter_result = FilterVectorValidOffsetsFromColumn(
            op_ctx, column, seg_offsets, count);
        valid_count = filter_result.valid_count;
        valid_data = filter_result.valid_data.get();
        valid_offsets = filter_result.valid_offsets.data();
    }
    auto ret = fill_with_empty(field_meta, count, valid_count, valid_data);
    if (field_meta.is_vector() && valid_count == 0) {
        return ret;
    }

    ColumnInterface::TakeResultPtr take;
    bool* validity = nullptr;
    const bool native_array_output = field_meta.is_native_list_array();
    if (!field_meta.is_vector()) {
        take = TakeColumnData(op_ctx,
                              column,
                              TakeTargetType(field_meta),
                              seg_offsets,
                              count,
                              TakePinPolicy::Batch);
        if (column->IsNullable()) {
            validity = MutableFieldDataRowValidData(ret.get())->mutable_data();
        }
    }
    const auto set_validity = [validity](int64_t i, bool valid) {
        if (validity != nullptr) {
            validity[i] = valid;
        }
    };

    switch (field_meta.get_data_type()) {
        case DataType::VARCHAR:
        case DataType::STRING: {
            bulk_subscript_ptr_impl<std::string>(
                *take,
                ret->mutable_scalars()->mutable_string_data()->mutable_data(),
                set_validity);
            break;
        }

        case DataType::TEXT: {
            // External TEXT columns store their source values directly,
            // while internal StorageV3 TEXT columns store encoded LOB refs.
            if (field_meta.is_external_field()) {
                bulk_subscript_ptr_impl<std::string>(*take,
                                                     ret->mutable_scalars()
                                                         ->mutable_string_data()
                                                         ->mutable_data(),
                                                     set_validity);
                break;
            }

            bulk_subscript_text_impl(
                field_id,
                snapshot.runtime,
                *take,
                ret->mutable_scalars()->mutable_string_data()->mutable_data(),
                validity);
            break;
        }

        case DataType::JSON: {
            bulk_subscript_ptr_impl<Json>(
                *take,
                ret->mutable_scalars()->mutable_json_data()->mutable_data(),
                set_validity);
            break;
        }

        case DataType::GEOMETRY: {
            bulk_subscript_ptr_impl<std::string>(
                *take,
                ret->mutable_scalars()->mutable_geometry_data()->mutable_data(),
                set_validity);
            break;
        }

        case DataType::ARRAY: {
            // Carry the element type into the response so the caller (and
            // SDK) can dispatch on it. Without this, callers parse a
            // headless ScalarField_ArrayData and reject it with
            // "unsupported element type None". Regression fix for #48619.
            ret->mutable_scalars()->mutable_array_data()->set_element_type(
                static_cast<milvus::proto::schema::DataType>(
                    field_meta.get_element_type()));
            auto* dst =
                ret->mutable_scalars()->mutable_array_data()->mutable_data();
            if (native_array_output) {
                CopyTakenValues<ArrayValueView>(
                    *take,
                    [dst](int64_t i, const ArrayValueView& value) {
                        dst->at(i) = value.output_data();
                    },
                    set_validity);
            } else {
                bulk_subscript_array_impl(*take, dst, set_validity);
            }
            break;
        }

        case DataType::BOOL: {
            bulk_subscript_impl<bool, bool>(*take,
                                            ret->mutable_scalars()
                                                ->mutable_bool_data()
                                                ->mutable_data()
                                                ->mutable_data(),
                                            set_validity);
            break;
        }
        case DataType::INT8: {
            bulk_subscript_impl<int8_t, int32_t>(*take,
                                                 ret->mutable_scalars()
                                                     ->mutable_int_data()
                                                     ->mutable_data()
                                                     ->mutable_data(),
                                                 set_validity);
            break;
        }
        case DataType::INT16: {
            bulk_subscript_impl<int16_t, int32_t>(*take,
                                                  ret->mutable_scalars()
                                                      ->mutable_int_data()
                                                      ->mutable_data()
                                                      ->mutable_data(),
                                                  set_validity);
            break;
        }
        case DataType::INT32: {
            bulk_subscript_impl<int32_t, int32_t>(*take,
                                                  ret->mutable_scalars()
                                                      ->mutable_int_data()
                                                      ->mutable_data()
                                                      ->mutable_data(),
                                                  set_validity);
            break;
        }
        case DataType::INT64: {
            bulk_subscript_impl<int64_t, int64_t>(*take,
                                                  ret->mutable_scalars()
                                                      ->mutable_long_data()
                                                      ->mutable_data()
                                                      ->mutable_data(),
                                                  set_validity);
            break;
        }
        case DataType::FLOAT: {
            bulk_subscript_impl<float, float>(*take,
                                              ret->mutable_scalars()
                                                  ->mutable_float_data()
                                                  ->mutable_data()
                                                  ->mutable_data(),
                                              set_validity);
            break;
        }
        case DataType::DOUBLE: {
            bulk_subscript_impl<double, double>(*take,
                                                ret->mutable_scalars()
                                                    ->mutable_double_data()
                                                    ->mutable_data()
                                                    ->mutable_data(),
                                                set_validity);
            break;
        }
        case DataType::TIMESTAMPTZ: {
            bulk_subscript_impl<int64_t, int64_t>(
                *take,
                ret->mutable_scalars()
                    ->mutable_timestamptz_data()
                    ->mutable_data()
                    ->mutable_data(),
                set_validity);
            break;
        }
        case DataType::VECTOR_FLOAT: {
            bulk_subscript_impl(op_ctx,
                                field_meta.get_sizeof(),
                                chunks.get(),
                                valid_offsets,
                                valid_count,
                                ret->mutable_vectors()
                                    ->mutable_float_vector()
                                    ->mutable_data()
                                    ->mutable_data());
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            bulk_subscript_impl(
                op_ctx,
                field_meta.get_sizeof(),
                chunks.get(),
                valid_offsets,
                valid_count,
                ret->mutable_vectors()->mutable_float16_vector()->data());
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            bulk_subscript_impl(
                op_ctx,
                field_meta.get_sizeof(),
                chunks.get(),
                valid_offsets,
                valid_count,
                ret->mutable_vectors()->mutable_bfloat16_vector()->data());
            break;
        }
        case DataType::VECTOR_BINARY: {
            bulk_subscript_impl(
                op_ctx,
                field_meta.get_sizeof(),
                chunks.get(),
                valid_offsets,
                valid_count,
                ret->mutable_vectors()->mutable_binary_vector()->data());
            break;
        }
        case DataType::VECTOR_INT8: {
            bulk_subscript_impl(
                op_ctx,
                field_meta.get_sizeof(),
                chunks.get(),
                valid_offsets,
                valid_count,
                ret->mutable_vectors()->mutable_int8_vector()->data());
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            auto dst = ret->mutable_vectors()->mutable_sparse_float_vector();
            int64_t max_dim = 0;
            chunks->BulkValueAt(
                op_ctx,
                [&](const char* value, size_t i) mutable {
                    auto offset = valid_offsets[i];
                    auto row =
                        offset != INVALID_SEG_OFFSET
                            ? static_cast<const knowhere::sparse::SparseRow<
                                  SparseValueType>*>(
                                  static_cast<const void*>(value))
                            : nullptr;
                    if (row == nullptr) {
                        dst->add_contents();
                        return;
                    }
                    max_dim = std::max(max_dim, row->dim());
                    dst->add_contents(row->data(), row->data_byte_size());
                },
                valid_offsets,
                valid_count);
            dst->set_dim(max_dim);
            ret->mutable_vectors()->set_dim(dst->dim());
            break;
        }
        case DataType::VECTOR_ARRAY: {
            auto dst =
                ret->mutable_vectors()->mutable_vector_array()->mutable_data();
            if (nullable_vector) {
                if (valid_count == 0) {
                    break;
                }
                std::vector<int64_t> valid_logical_offsets;
                valid_logical_offsets.reserve(valid_count);
                for (int64_t i = 0; i < count; ++i) {
                    if (valid_data[i]) {
                        valid_logical_offsets.push_back(i);
                    }
                }
                chunks->BulkVectorArrayAt(
                    op_ctx,
                    [dst, &valid_logical_offsets](VectorFieldProto&& array,
                                                  size_t i) {
                        dst->at(valid_logical_offsets[i]) = std::move(array);
                    },
                    valid_offsets,
                    valid_count);
            } else {
                bulk_subscript_vector_array_impl(
                    op_ctx, chunks.get(), seg_offsets, count, dst);
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported data type {}",
                                  field_meta.get_data_type()));
        }
    }
    return ret;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::get_raw_data(milvus::OpContext* op_ctx,
                                       FieldId field_id,
                                       const FieldMeta& field_meta,
                                       const int64_t* seg_offsets,
                                       int64_t count) const {
    return get_raw_data_from_state(*CapturePublishedState(),
                                   op_ctx,
                                   field_id,
                                   field_meta,
                                   seg_offsets,
                                   count);
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                         FieldId field_id,
                                         const int64_t* seg_offsets,
                                         int64_t count) const {
    return bulk_subscript_from_state(
        CapturePublishedState(), op_ctx, field_id, seg_offsets, count);
}

index::IIndexReaderBasePtr
ChunkedSegmentSealedImpl::CreateScalarValueReaderFromState(
    const PublishedSegmentState& state,
    milvus::OpContext* op_ctx,
    FieldId field_id) const {
    if (!IndexHasRawDataFromState(state, field_id)) {
        return nullptr;
    }
    AssertInfo(state.runtime != nullptr,
               "field {} index has raw data but runtime is missing",
               field_id.get());
    // Select from one runtime generation, excluding text and JSON-path indexes.
    std::optional<IndexKey> value_key;
    auto capability =
        state.runtime->indexes.ResolveCapability(op_ctx, field_id);
    for (const auto& entry : capability.entries()) {
        if (!entry.caps.value_lookup || is_vector_entry(entry) ||
            is_text_entry(entry) ||
            entry.json_cast_type.data_type() !=
                JsonCastType::DataType::UNKNOWN) {
            continue;
        }
        value_key = entry.key;
        if (entry.caps.cheap_value_lookup) {
            break;
        }
    }
    AssertInfo(value_key.has_value(),
               "field {} index has raw data but no scalar value reader is "
               "available",
               field_id.get());
    auto reader = state.runtime->indexes.CreateIndexReader(op_ctx, *value_key);
    AssertInfo(reader != nullptr,
               "field {} index has raw data but failed to create a scalar "
               "value reader",
               field_id.get());
    return reader;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::bulk_subscript_from_state(
    const std::shared_ptr<const PublishedSegmentState>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count) const {
    if (snapshot->fields->IsSourceLocationField(field_id)) {
        CheckCancellation(op_ctx, id_, field_id.get(), "source location");
        const auto& map = RequireSourceLocationMap(*snapshot);
        const auto max_bytes = SegcoreConfig::get_max_output_size();
        if (max_bytes < 0 || (count > 0 && max_bytes == 0)) {
            ThrowInfo(ConfigInvalid,
                      "source location byte limit must be positive");
        }
        auto locations = map.Resolve(
            seg_offsets,
            count,
            max_bytes,
            op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{});
        auto data = std::make_unique<DataArray>();
        data->set_field_id(field_id.get());
        data->set_type(milvus::proto::schema::DataType::VarChar);
        auto* strings = data->mutable_scalars()->mutable_string_data();
        for (size_t i = 0; i < locations.size(); ++i) {
            if (i % 1024 == 0) {
                CheckCancellation(
                    op_ctx, id_, field_id.get(), "source location");
            }
            strings->add_data(std::move(locations[i]));
        }
        CheckCancellation(op_ctx, id_, field_id.get(), "source location");
        return data;
    }

    auto& field_meta = snapshot->fields->operator[](field_id);
    // if count == 0, return empty data array
    if (count == 0) {
        return fill_with_empty(field_meta, count);
    }

    // Fast path for int64 PK field: use compressed offset2pk index
    auto pk_field_id = snapshot->fields->get_primary_field_id();
    auto pk_index = PinPkIndex(snapshot->runtime, op_ctx);
    if (pk_field_id.has_value() && pk_field_id.value() == field_id &&
        field_meta.get_data_type() == DataType::INT64 &&
        pk_index.get() != nullptr && pk_index.get()->has_int64_pk_index()) {
        auto ret = fill_with_empty(field_meta, count);
        auto* output = ret->mutable_scalars()
                           ->mutable_long_data()
                           ->mutable_data()
                           ->mutable_data();
        pk_index.get()->bulk_get_int64_pks_by_offsets(
            seg_offsets, count, output);
        return ret;
    }

    // Decide once whether to serve this retrieve from column data instead of
    // the index-backed raw data. The flag is off by default, so short-circuit
    // before touching HasFieldDataFromState — that call reads the pinned
    // snapshot and would otherwise be paid on every retrieve regardless of the
    // flag.
    bool use_field_data =
        !snapshot->fields->is_no_raw_data_mode() &&
        SegcoreConfig::default_config()
            .get_prefer_field_data_when_index_has_raw_data() &&
        HasFieldDataFromState(*snapshot, field_id);

    if (!IsVectorDataType(field_meta.get_data_type())) {
        // === Scalar field ===
        if (!use_field_data) {
            auto reader =
                CreateScalarValueReaderFromState(*snapshot, op_ctx, field_id);
            if (reader) {
                return ReverseDataFromIndex(
                    reader.get(), seg_offsets, count, field_meta);
            }
        }
        return get_raw_data_from_state(
            *snapshot, op_ctx, field_id, field_meta, seg_offsets, count);
    }

    // === Vector field ===
    std::chrono::high_resolution_clock::time_point get_vector_start =
        std::chrono::high_resolution_clock::now();

    std::unique_ptr<DataArray> vector{nullptr};
    // Try index first: if vector index exists and has raw data, read from index
    if (!use_field_data && IndexHasRawDataFromState(*snapshot, field_id)) {
        if (IsVectorArrayDataType(field_meta.get_data_type())) {
            vector = get_emb_list_from_state(
                *snapshot, op_ctx, field_id, field_meta, seg_offsets, count);
        } else {
            vector = get_vector_from_state(
                *snapshot, op_ctx, field_id, seg_offsets, count);
        }
    } else {
        // retrieve data from column data instead of index
        // we could reject remote vector output if the vector is not loaded in local cache
        // for performance needs
        if (SegcoreConfig::default_config().get_reject_remote_vector_output()) {
            auto column = get_column(snapshot->runtime, field_id);
            if (column == nullptr) {
                ThrowIfNoRawDataMissingColumn(*snapshot, field_id);
            }
            AssertInfo(column != nullptr,
                       "field {} must exist when getting raw data",
                       field_id.get());
            CheckVectorOutputCellsLoaded(
                id_, field_id, field_meta, column.get(), seg_offsets, count);
        }
        vector = get_raw_data_from_state(
            *snapshot, op_ctx, field_id, field_meta, seg_offsets, count);
    }

    std::chrono::high_resolution_clock::time_point get_vector_end =
        std::chrono::high_resolution_clock::now();
    double get_vector_cost = std::chrono::duration<double, std::micro>(
                                 get_vector_end - get_vector_start)
                                 .count();
    milvus::monitor::internal_core_get_vector_latency.Observe(get_vector_cost /
                                                              1000);

    return vector;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::bulk_subscript(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>& dynamic_field_names) const {
    return bulk_subscript_from_state(CapturePublishedState(),
                                     op_ctx,
                                     field_id,
                                     seg_offsets,
                                     count,
                                     dynamic_field_names);
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::bulk_subscript_from_state(
    const std::shared_ptr<const PublishedSegmentState>& snapshot,
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>& dynamic_field_names) const {
    const auto& field_meta = snapshot->fields->operator[](field_id);
    Assert(!dynamic_field_names.empty());
    if (count == 0) {
        return CreateEmptyScalarDataArray(0, field_meta);
    }

    auto column = get_column(snapshot->runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(*snapshot, field_id);
    }
    AssertInfo(column != nullptr,
               "json field {} must exist when bulk_subscript",
               field_id.get());
    auto ret = CreateEmptyScalarDataArray(count, field_meta);
    auto dst = ret->mutable_scalars()->mutable_json_data()->mutable_data();
    auto* validity =
        column->IsNullable()
            ? MutableFieldDataRowValidData(ret.get())->mutable_data()
            : nullptr;
    auto take = TakeColumnData(op_ctx,
                               column.get(),
                               TargetType::Json,
                               seg_offsets,
                               count,
                               TakePinPolicy::Batch);
    const auto items = take->Access<Json>();
    for (int64_t i = 0; i < count; ++i) {
        const auto item = items[i];
        if (validity != nullptr) {
            validity[i] = item.is_valid;
        }
        if (item.is_valid) {
            dst->at(i) =
                ExtractSubJson(item.value->data(), dynamic_field_names);
        }
    }
    return ret;
}

void
ChunkedSegmentSealedImpl::BulkGetJsonData(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const std::function<void(milvus::Json, size_t, bool)>& fn,
    const int64_t* offsets,
    int64_t count) const {
    auto snapshot = CapturePublishedState();
    auto column = get_column(snapshot->runtime, field_id);
    if (column == nullptr) {
        ThrowIfNoRawDataMissingColumn(*snapshot, field_id);
    }
    AssertInfo(column != nullptr,
               "json field {} must exist when bulk reading raw data",
               field_id.get());
    if (count == 0) {
        return;
    }
    auto take = TakeColumnData(op_ctx,
                               column.get(),
                               TargetType::Json,
                               offsets,
                               count,
                               TakePinPolicy::Batch);
    if (take->IsOwned()) {
        // Preserve the legacy callback's owning JSON values on reader backends.
        const auto owned = take->GetOwn();
        const auto* values = owned.values.data_as<Json>();
        for (int64_t i = 0; i < count; ++i) {
            const auto valid = TakeRowIsValid(owned, i);
            fn(valid ? CopyJsonForOutput(values[i]) : Json{}, i, valid);
        }
        return;
    }
    const auto items = take->Access<Json>();
    for (int64_t i = 0; i < count; ++i) {
        auto item = items[i];
        fn(item.is_valid ? std::move(*item.value) : Json{}, i, item.is_valid);
    }
}

bool
ChunkedSegmentSealedImpl::FieldAccessibleFromState(
    const PublishedSegmentState& state, FieldId field_id) const {
    return HasFieldDataFromState(state, field_id) ||
           HasIndexFromState(state, field_id);
}

bool
ChunkedSegmentSealedImpl::HasIndex(FieldId field_id) const {
    return HasIndexFromState(*CapturePublishedState(), field_id);
}

bool
ChunkedSegmentSealedImpl::HasIndexFromState(const PublishedSegmentState& state,
                                            FieldId field_id) {
    if (!SystemProperty::Instance().IsSystem(field_id) &&
        !field_exists_in_schema(state.fields, field_id)) {
        return false;
    }
    return get_bit(state.index_ready_bitset, field_id) ||
           get_bit(state.binlog_index_bitset, field_id);
}

bool
ChunkedSegmentSealedImpl::HasJsonIndex(FieldId field_id) const {
    // Typed JSON-path indexes remain distinct from the
    // scalar/vector/binlog readiness bitsets, but their ownership now follows
    // the published runtime snapshot.
    auto runtime = CaptureRuntimeResourceState();
    if (runtime == nullptr) {
        return false;
    }
    auto entries = runtime->indexes.Entries(field_id);
    return std::any_of(
        entries.begin(), entries.end(), [](const IndexRegistration& entry) {
            return entry.json_cast_type.data_type() !=
                   JsonCastType::DataType::UNKNOWN;
        });
}

bool
ChunkedSegmentSealedImpl::HasFieldDataFromState(
    const PublishedSegmentState& snapshot, FieldId field_id) {
    if (SystemProperty::Instance().IsSystem(field_id)) {
        return snapshot.system_field_ready;
    }
    if (!field_exists_in_schema(snapshot.fields, field_id)) {
        return false;
    }
    if (get_bit(snapshot.field_data_ready_bitset, field_id)) {
        return true;
    }
    return snapshot.load_info != nullptr &&
           snapshot.load_info->IsFieldFilledWithDefault(field_id);
}

bool
ChunkedSegmentSealedImpl::HasFieldData(FieldId field_id) const {
    return HasFieldDataFromState(*CapturePublishedState(), field_id);
}

// Checks the cached loaded manifest instead of field-data/index bitsets.
bool
ChunkedSegmentSealedImpl::HasColumnInLoadedManifest(
    const std::string& column_name) const {
    auto load_info = CaptureLoadInfoSnapshot();
    if (load_info == nullptr || !load_info->HasManifestPath()) {
        return true;
    }
    return load_info->HasManifestColumn(column_name);
}

bool
ChunkedSegmentSealedImpl::HasRawData(int64_t field_id) const {
    std::shared_lock lck(mutex_);
    auto snapshot = CapturePublishedState();
    auto fieldID = FieldId(field_id);
    const auto& field_meta = snapshot->fields->operator[](fieldID);

    if (IsVectorDataType(field_meta.get_data_type())) {
        if (get_bit(snapshot->index_ready_bitset, fieldID)) {
            AssertInfo(
                RuntimeVectorIndexReady(snapshot->runtime.get(), fieldID),
                "vector index is not ready");
        } else if (get_bit(snapshot->binlog_index_bitset, fieldID)) {
            AssertInfo(
                RuntimeVectorIndexReady(snapshot->runtime.get(), fieldID),
                "interim index is not ready");
        }
    }
    return HasRawDataFromState(*snapshot, fieldID);
}

bool
ChunkedSegmentSealedImpl::IndexHasRawData(FieldId field_id) const {
    auto snapshot = CapturePublishedState();
    return IndexHasRawDataFromState(*snapshot, field_id);
}

bool
ChunkedSegmentSealedImpl::CalcDistByIDs(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const knowhere::DataSetPtr& query_dataset,
    const int64_t* seg_offsets,
    size_t count,
    bool is_cosine,
    float* distances) const {
    std::shared_lock vector_state_lck(mutex_);
    auto runtime = CaptureRuntimeResourceState();
    auto index_reader = CreateIndexReader(op_ctx, runtime, field_id);
    if (!index_reader) {
        return false;
    }
    auto* reader =
        dynamic_cast<const index::IVectorReader*>(index_reader.get());
    if (reader == nullptr) {
        return false;
    }
    // Callers pass logical offsets, and knowhere's IdMap compacts them to
    // storage ids inside CalcDistByIDs (#50524).
    auto res = reader->CalcDistByIDs(
        query_dataset, BitsetView(), seg_offsets, count, is_cosine);
    if (!res.has_value()) {
        return false;
    }
    auto result_distances = res.value()->GetDistance();
    if (result_distances == nullptr) {
        return false;
    }
    milvus::fastmem::FastMemcpy(
        distances, result_distances, count * sizeof(float));
    return true;
}

bool
ChunkedSegmentSealedImpl::IsIndexRefineEnabledLocked(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const std::shared_ptr<const RuntimeResourceState>& runtime) const {
    auto index_reader = CreateIndexReader(op_ctx, runtime, field_id);
    if (!index_reader) {
        return false;
    }
    auto* reader =
        dynamic_cast<const index::IVectorReader*>(index_reader.get());
    return reader != nullptr && reader->RefineEnabled();
}

bool
ChunkedSegmentSealedImpl::IsIndexRefineEnabled(milvus::OpContext* op_ctx,
                                               FieldId field_id) const {
    std::shared_lock vector_state_lck(mutex_);
    return IsIndexRefineEnabledLocked(
        op_ctx, field_id, CaptureRuntimeResourceState());
}

bool
ChunkedSegmentSealedImpl::SupportsFilterStrategy(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    knowhere::FilterStrategy strategy,
    bool* out_is_disk_index) const {
    if (strategy == knowhere::FilterStrategy::Pre) {
        return true;
    }
    auto snapshot = CapturePublishedState();
    if (!snapshot->system_field_ready ||
        get_bit(snapshot->binlog_index_bitset, field_id) ||
        !get_bit(snapshot->index_ready_bitset, field_id)) {
        return false;
    }
    auto index_reader = CreateIndexReader(op_ctx, snapshot->runtime, field_id);
    if (index_reader == nullptr) {
        return false;
    }
    const auto* reader =
        dynamic_cast<const index::IVectorReader*>(index_reader.get());
    if (reader == nullptr || !reader->SupportsFilterStrategy(strategy)) {
        return false;
    }
    if (out_is_disk_index != nullptr) {
        *out_is_disk_index = reader->IsDiskIndex();
    }
    return true;
}

DataType
ChunkedSegmentSealedImpl::GetFieldDataType(milvus::FieldId field_id) const {
    auto schema_snapshot = CaptureFieldLayout();
    auto& field_meta = schema_snapshot->operator[](field_id);
    return field_meta.get_data_type();
}

void
ChunkedSegmentSealedImpl::search_ids(
    BitsetType& bitset,
    const IdArray& id_array,
    milvus::OpContext* op_ctx,
    const SegmentReadSnapshot* read_snapshot) const {
    auto field_id = primary_key_field_id_;
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    auto data_type = primary_key_type_;
    auto ids_size = GetSizeOfIdArray(id_array);
    std::vector<PkType> pks(ids_size);
    ParsePksFromIDs(pks, data_type, id_array);

    this->search_pks(bitset, pks, op_ctx, read_snapshot);
}

SegcoreError
ChunkedSegmentSealedImpl::Delete(int64_t size,
                                 const IdArray* ids,
                                 const Timestamp* timestamps_raw) {
    auto snapshot = CapturePublishedState();
    auto runtime = snapshot->runtime;
    auto field_id = primary_key_field_id_;
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, primary_key_type_, *ids);

    // filter out the deletions that the primary key not exists
    std::vector<std::tuple<Timestamp, PkType>> ordering(size);
    for (int i = 0; i < size; i++) {
        ordering[i] = std::make_tuple(timestamps_raw[i], pks[i]);
    }
    // If PK state is unavailable (for example, only metadata is loaded by the
    // Go-side cache), filtering could lose deletions, so preserve them all.
    auto pk_index = PinPkIndex(runtime, nullptr);
    auto virtual_pk2offset =
        runtime != nullptr ? runtime->virtual_pk2offset : nullptr;
    auto has_pk_index =
        virtual_pk2offset != nullptr ||
        (pk_index.get() != nullptr && !pk_index.get()->empty_pks());
    if (has_pk_index) {
        auto end = std::remove_if(
            ordering.begin(),
            ordering.end(),
            [&](const std::tuple<Timestamp, PkType>& record) {
                if (virtual_pk2offset != nullptr) {
                    return !virtual_pk2offset->contain(std::get<1>(record));
                }
                return !pk_index.get()->contain(std::get<1>(record));
            });
        size = end - ordering.begin();
        ordering.resize(size);
    }
    if (size == 0) {
        return SegcoreError::success();
    }

    // step 1: sort timestamp
    std::sort(ordering.begin(), ordering.end());
    std::vector<PkType> sort_pks(size);
    std::vector<Timestamp> sort_timestamps(size);

    for (int i = 0; i < size; i++) {
        auto [t, pk] = ordering[i];
        sort_timestamps[i] = t;
        sort_pks[i] = pk;
    }

    deleted_record_->StreamPush(std::move(sort_pks), sort_timestamps.data());
    return SegcoreError::success();
}

void
ChunkedSegmentSealedImpl::LoadSegmentMeta(
    const proto::segcore::LoadSegmentMeta& segment_meta) {
    ThrowInfo(NotImplemented, "unimplemented");
}

int64_t
ChunkedSegmentSealedImpl::get_active_count(Timestamp ts) const {
    // TODO optimize here to reduce expr search range
    return this->get_row_count();
}

void
ChunkedSegmentSealedImpl::mask_with_timestamps(BitsetTypeView& bitset_chunk,
                                               Timestamp timestamp,
                                               Timestamp collection_ttl) const {
    auto snapshot = CapturePublishedState();
    auto schema_snapshot = snapshot->fields;
    // External collections have no timestamps; all data is always visible
    if (schema_snapshot->is_external_collection()) {
        return;
    }
    auto runtime = snapshot->runtime;
    AssertInfo(runtime != nullptr && runtime->timestamp_index != nullptr,
               "timestamp index is not ready");
    auto total_size = runtime->row_count;
    if (total_size == 0) {
        return;
    }
    const auto* timestamps = runtime->timestamps.get();
    if (snapshot->commit_ts != 0 ||
        (timestamps != nullptr && timestamps->is_constant_mode())) {
        auto value =
            snapshot->commit_ts != 0 ? snapshot->commit_ts : (*timestamps)[0];
        if (value > timestamp ||
            (collection_ttl > 0 && value <= collection_ttl)) {
            bitset_chunk.set();
        }
        return;
    }
    AssertInfo(timestamps != nullptr && !timestamps->empty(),
               "timestamp data is not ready");
    auto& ts_index_data = *runtime->timestamp_index;

    auto do_scan = [&](int64_t beg,
                       int64_t end,
                       BitsetType& mask,
                       Timestamp bound,
                       bitset::CompareOpType op) {
        if (beg >= end) {
            return;
        }
        for (int64_t c = 0; c < timestamps->num_chunks(); ++c) {
            auto chunk_start = timestamps->chunk_start_offset(c);
            if (chunk_start >= end) {
                break;
            }
            auto overlap_beg = std::max(beg, chunk_start);
            auto overlap_end =
                std::min(end, chunk_start + timestamps->chunk_row_count(c));
            if (overlap_beg >= overlap_end) {
                continue;
            }
            auto count = overlap_end - overlap_beg;
            auto view = mask.view(overlap_beg, count);
            view.inplace_compare_val<Timestamp>(
                timestamps->chunk_data(c) + overlap_beg - chunk_start,
                count,
                bound,
                op);
        }
    };

    if (collection_ttl > 0) {
        auto range = ts_index_data.get_active_range(collection_ttl);
        if (range.first == range.second && range.first == total_size) {
            bitset_chunk.set();
            return;
        } else {
            // TTL bitset: [0, beg) = true, [beg, end) = check, [end, size) = false
            BitsetType ttl_mask;
            ttl_mask.reserve(total_size);
            ttl_mask.resize(range.first, true);
            ttl_mask.resize(total_size, false);
            do_scan(range.first,
                    range.second,
                    ttl_mask,
                    collection_ttl,
                    bitset::CompareOpType::LE);
            bitset_chunk |= ttl_mask;
        }
    }

    auto range = ts_index_data.get_active_range(timestamp);

    // range == (size_, size_): all data is useful, no filtering needed.
    if (range.first == range.second && range.first == total_size) {
        return;
    }
    // range == (0, 0): all data is too new, mask everything out.
    if (range.first == range.second && range.first == 0) {
        bitset_chunk.set();
        return;
    }
    // [0, beg) = false, [beg, end) = check, [end, size) = true
    BitsetType mask;
    mask.reserve(total_size);
    mask.resize(range.first, false);
    mask.resize(total_size, true);
    do_scan(
        range.first, range.second, mask, timestamp, bitset::CompareOpType::GT);
    bitset_chunk |= mask;
}

std::string
ChunkedSegmentSealedImpl::resolve_field_data_warmup_policy(
    FieldId field_id,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    const std::string& explicit_warmup_policy) const {
    // System fields do not carry user-field warmup settings and are not
    // represented in user-field bitsets. They should not affect group warmup
    // aggregation.
    if (SystemProperty::Instance().IsSystem(field_id)) {
        return explicit_warmup_policy;
    }
    if (!schema_snapshot->ShouldPreload(field_id)) {
        return "disable";
    }

    // External projections can rebind a vector and retire its interim index.
    // Only a persisted index is independent of the old column.
    const auto& field_meta = (*schema_snapshot)[field_id];
    const bool is_vector = IsVectorDataType(field_meta.get_data_type());
    bool has_index = is_vector && segment_load_info.HasPersistedIndex(field_id);
    if (is_vector && !has_index && !schema_snapshot->is_external_collection()) {
        const auto snapshot = CapturePublishedState();
        has_index = snapshot &&
                    get_bit_if_present(snapshot->binlog_index_bitset, field_id);
    }

    // explicit_warmup_policy is the field-data override carried by the current
    // load request. It is normally authoritative. The only exception is vector
    // raw data without a usable index: QueryCoord may have propagated
    // warmup.vectorField=disable into the field TypeParams, but in this state
    // the raw vector column is effectively the index/search path and must use
    // vector-index warmup instead.
    if (!explicit_warmup_policy.empty() && (!is_vector || has_index)) {
        return explicit_warmup_policy;
    }

    if (is_vector && !has_index) {
        auto [has_index_warmup, index_warmup_policy] =
            schema_snapshot->CollectionWarmupPolicy(/*is_vector=*/true,
                                                    /*is_index=*/true);
        if (has_index_warmup) {
            return index_warmup_policy;
        }

        switch (milvus::cachinglayer::Manager::GetInstance()
                    .getVectorIndexCacheWarmupPolicy()) {
            case CacheWarmupPolicy::CacheWarmupPolicy_Sync:
                return "sync";
            case CacheWarmupPolicy::CacheWarmupPolicy_Async:
                return "async";
            case CacheWarmupPolicy::CacheWarmupPolicy_Disable:
                return "disable";
            default:
                return "";
        }
    }

    auto [has_field_warmup, field_warmup_policy] =
        schema_snapshot->WarmupPolicy(field_id, is_vector, /*is_index=*/false);
    return has_field_warmup ? field_warmup_policy : "";
}

std::shared_ptr<milvus::exec::SimpleGeometryCache>
ChunkedSegmentSealedImpl::ReusableGeometryCache(
    const PublishedSegmentState& prior,
    const SealedFieldLayout& target,
    FieldId id,
    bool vortex) {
    // Decoded geometry follows the source field, not its local format.
    const auto* previous = BorrowColumn(prior.runtime, id);
    if (!previous) {
        return nullptr;
    }
    if (target.is_external_collection()) {
        if (prior.fields->get_storage_column_name(id) !=
            target.get_storage_column_name(id)) {
            return nullptr;
        }
    } else if (!vortex && !dynamic_cast<const VortexColumn*>(previous)) {
        return nullptr;
    }
    const auto& caches = prior.runtime->geometry_caches;
    const auto it = caches.find(id);
    return it != caches.end() ? it->second : nullptr;
}

bool
ChunkedSegmentSealedImpl::CanUseLazyManifestField(
    FieldId field_id,
    bool vortex,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    const PublishedSegmentState* rebind) const {
    auto primary_field_id = schema_snapshot->get_primary_field_id();
    if (SystemProperty::Instance().IsSystem(field_id) ||
        (primary_field_id.has_value() &&
         primary_field_id.value() == field_id)) {
        // System fields and PK stay on the regular load path, including
        // any other fields in the same Task.
        return false;
    }

    const auto& field_meta = (*schema_snapshot)[field_id];
    if (field_meta.get_data_type() == DataType::GEOMETRY &&
        segcore_config_.get_enable_geometry_cache() &&
        !(rebind &&
          ReusableGeometryCache(*rebind, *schema_snapshot, field_id, vortex))) {
        return false;
    }
    if (field_meta.enable_match() &&
        !segment_load_info.HasTextStatsLog(field_id.get()) &&
        !segment_load_info.HasTextIndexCreated(field_id)) {
        return false;
    }
    return true;
}

bool
ChunkedSegmentSealedImpl::ShouldBuildInterimIndexes() const {
    return segcore_config_.get_enable_interim_segment_index() &&
           !storage::MmapManager::GetInstance()
                .GetMmapConfig()
                .GetEnableGrowingMmap();
}

// Direct loads previously built each field inline, so keep one serial group.
std::vector<std::vector<FieldId>>
ChunkedSegmentSealedImpl::PlanDirectInterimIndexes(
    const PublishedSegmentState& current,
    const SealedFieldLayoutPtr& layout,
    const std::unordered_set<FieldId>& fields) const {
    if (!ShouldBuildInterimIndexes() ||
        (layout && layout->is_no_raw_data_mode())) {
        return {};
    }
    std::vector<std::vector<FieldId>> planned(1);
    auto& selected = planned.front();
    selected.reserve(fields.size());
    for (const auto field : fields) {
        const auto& index_meta = layout->index_meta();
        if (!layout->has_field(field) || !index_meta ||
            !index_meta->HasField(field) ||
            !VecIndexConfig::SupportsInterimIndex(
                (*layout)[field].get_data_type(),
                index_meta->GetFieldIndexMeta(field))) {
            continue;
        }
        // A retained segment-local interim index binds the column it was
        // built from. When the column is replaced the index must be rebuilt,
        // so it must not exempt the field from planning. Only a persisted
        // vector index skips the rebuild.
        bool has_persisted_vector_index = false;
        if (current.runtime != nullptr) {
            for (const auto& entry : current.runtime->indexes.Entries(field)) {
                if (is_vector_registration(entry) &&
                    entry.key.identity.kind() !=
                        IndexIdentity::Kind::SegmentLocal) {
                    has_persisted_vector_index = true;
                    break;
                }
            }
        }
        if (!has_persisted_vector_index) {
            selected.push_back(field);
        }
    }
    if (selected.empty()) {
        planned.clear();
    }
    return planned;
}

// Preserve the raw-load groups' serial field builds while allowing groups to overlap.
void
ChunkedSegmentSealedImpl::BuildInterimIndexes(
    const std::vector<std::vector<FieldId>>& groups,
    const SealedFieldLayoutPtr& layout,
    milvus::OpContext* op_ctx,
    StagedStateCommitter& committer) {
    if (groups.empty()) {
        return;
    }
    auto& pool = ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    std::vector<folly::SemiFuture<folly::Unit>> futures;
    futures.reserve(groups.size());
    try {
        for (const auto& fields : groups) {
            std::vector<std::pair<FieldId, std::shared_ptr<ChunkStorage>>>
                columns;
            columns.reserve(fields.size());
            for (const auto field : fields) {
                auto column = committer.runtime()->GetChunkColumn(field);
                AssertInfo(column != nullptr,
                           "planned interim index field {} is not loaded",
                           field.get());
                // Nullable interim preparation scans valid rows and opens lazy columns.
                if (!IsLazyColumn(column) || !(*layout)[field].is_nullable()) {
                    columns.emplace_back(field, std::move(column));
                }
            }
            if (columns.empty()) {
                continue;
            }
            auto build = [this,
                          layout,
                          columns = std::move(columns),
                          op_ctx,
                          &committer]() {
                for (const auto& [field, column] : columns) {
                    CheckCancellation(
                        op_ctx, id_, field.get(), "BuildInterimIndex");
                    generate_interim_index((*layout)[field],
                                           layout,
                                           column->NumRows(),
                                           column,
                                           op_ctx,
                                           &committer);
                }
            };
            futures.push_back(folly::via(&pool, std::move(build)).semi());
        }
    } catch (...) {
        const auto error = std::current_exception();
        // Submitted tasks borrow the staged state even if later submission fails.
        try {
            storage::WaitAllFutures(futures);
        } catch (...) {
        }
        std::rethrow_exception(error);
    }
    storage::WaitAllFutures(futures);
}

bool
ChunkedSegmentSealedImpl::generate_interim_index(
    const FieldMeta& field_meta,
    const SealedFieldLayoutPtr& layout,
    int64_t num_rows,
    const std::shared_ptr<ChunkStorage>& loaded_column,
    milvus::OpContext* op_ctx,
    StagedStateCommitter* committer) {
    if (layout->is_no_raw_data_mode()) {
        return false;
    }
    const auto field_id = field_meta.get_id();
    const auto& index_meta = layout->index_meta();
    // Static eligibility was checked by the planner using this target layout.
    // Reopen may be preparing a field absent from the published layout. Its
    // metadata belongs to the target state supplied by the loading operation.
    auto& field_index_meta = index_meta->GetFieldIndexMeta(field_id);

    bool is_sparse =
        field_meta.get_data_type() == DataType::VECTOR_SPARSE_U32_F32;

    // TODO(plan): Use trustworthy planned row counts to decide the initial build threshold.
    if (num_rows < VecIndexConfig::GetMinBuildRows(segcore_config_)) {
        return false;
    }
    try {
        const auto& vec_data = loaded_column;
        AssertInfo(
            vec_data != nullptr, "vector field {} not loaded", field_id.get());
        int64_t row_count = num_rows;
        // TODO(plan): Provide per-field non-null counts in planning metadata to decide interim eligibility.
        if (field_meta.is_nullable()) {
            vec_data->BuildValidRowIds(op_ctx);
            const auto& offset_mapping = vec_data->GetOffsetMapping();
            if (!offset_mapping.IsEnabled()) {
                return false;
            }
            row_count = offset_mapping.GetValidCount();
        }

        // generate index params
        auto field_binlog_config = std::unique_ptr<VecIndexConfig>(
            new VecIndexConfig(row_count,
                               field_index_meta,
                               segcore_config_,
                               SegmentType::Sealed,
                               is_sparse));
        // TODO(plan): Freeze the threshold/config and valid-row decision in the plan once metadata is available.
        if (row_count < field_binlog_config->GetBuildThreshold()) {
            return false;
        }
        auto dim = is_sparse ? std::numeric_limits<uint32_t>::max()
                             : field_meta.get_dim();
        auto interim_index_type = field_binlog_config->GetIndexType();
        auto build_config =
            field_binlog_config->GetBuildBaseParams(field_meta.get_data_type());
        build_config[knowhere::meta::DIM] = std::to_string(dim);
        build_config[knowhere::meta::NUM_BUILD_THREAD] = std::to_string(1);
        auto index_metric = field_binlog_config->GetMetricType();

        const auto index_version = segcore_config_.get_interim_index_version();
        auto translator =
            std::make_unique<milvus::segcore::InterimSealedIndexTranslator>(
                vec_data,
                id_,
                field_id.get(),
                interim_index_type,
                index_metric,
                index_version,
                build_config,
                dim,
                is_sparse,
                field_meta.get_data_type(),
                field_binlog_config->GetBuildThreshold());
        index::IndexFamily family{index::families::kVectorMem};
        const auto value_type = field_meta.get_data_type();
        const index::ReaderCaps caps{};
        auto engine_slot =
            milvus::cachinglayer::Manager::GetInstance()
                .CreateCacheSlot<index::KnowhereEngine>(std::move(translator));
        auto interim_index =
            std::make_shared<index::VectorIndex>(std::move(engine_slot),
                                                 value_type,
                                                 interim_index_type,
                                                 index_metric);
        bool has_raw_data = false;
        if (is_sparse || field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
            has_raw_data = knowhere::IndexStaticFaced<float>::HasRawData(
                interim_index_type, index_version, build_config);
        } else if (field_meta.get_data_type() == DataType::VECTOR_FLOAT16) {
            has_raw_data = knowhere::IndexStaticFaced<float16>::HasRawData(
                interim_index_type, index_version, build_config);
        } else if (field_meta.get_data_type() == DataType::VECTOR_BFLOAT16) {
            has_raw_data = knowhere::IndexStaticFaced<bfloat16>::HasRawData(
                interim_index_type, index_version, build_config);
        }

        if (committer != nullptr) {
            committer->Commit(
                [&,
                 interim_index = std::move(interim_index),
                 field_binlog_config = std::move(field_binlog_config),
                 family = std::move(family),
                 value_type,
                 caps,
                 has_raw_data](RuntimeResourceState& runtime,
                               PublishedSegmentState& staged_state) mutable {
                    IndexCapabilityEntry meta{
                        AllocateLocalIndexKey(runtime, field_id)};
                    meta.family = std::move(family);
                    meta.value_type = value_type;
                    meta.caps = caps;
                    committer->StageInterimVectorIndexMutationLocked(
                        std::make_shared<IndexInventory::Entry>(
                            std::move(meta), std::move(interim_index)),
                        std::move(field_binlog_config));
                    clear_bit_if_present(
                        staged_state.published_index_ready_bitset, field_id);
                    set_bit(staged_state.published_binlog_index_ready_bitset,
                            field_id,
                            true);
                    SetPublishedIndexRawDataInState(
                        staged_state, field_id, has_raw_data);
                });
        } else {
            auto next_runtime = CloneMutableRuntimeResourceState();
            auto retired = erase_index_entries(
                next_runtime->indexes, field_id, is_vector_registration);
            IndexCapabilityEntry meta{
                AllocateLocalIndexKey(*next_runtime, field_id)};
            meta.family = std::move(family);
            meta.value_type = value_type;
            meta.caps = caps;
            if (auto replaced = next_runtime->indexes.Register(
                    std::make_shared<IndexInventory::Entry>(
                        std::move(meta), std::move(interim_index)));
                replaced != nullptr) {
                retired.push_back(std::move(replaced));
            }
            next_runtime->vec_binlog_config[field_id] =
                std::shared_ptr<const VecIndexConfig>(
                    std::move(field_binlog_config));
            PublishBinlogIndexReadyLocked(
                field_id,
                has_raw_data,
                ToConstRuntimeState(std::move(next_runtime)));
            for (const auto& slot : retired) {
                cancel_warmup(slot);
            }
        }

        LOG_INFO(
            "replace binlog with intermin index in segment {}, "
            "field {}.",
            this->get_segment_id(),
            field_id.get());

        return true;
    } catch (std::exception& e) {
        LOG_WARN("fail to generate intermin index, because {}", e.what());
        return false;
    }
}
void
ChunkedSegmentSealedImpl::RemoveFieldFile(const FieldId field_id) {
}

void
ChunkedSegmentSealedImpl::LazyCheckSchema(SchemaPtr query_schema,
                                          milvus::OpContext* op_ctx) {
    if (!query_schema || read_state_fork_) {
        return;
    }
    auto sch = std::make_shared<const SealedFieldLayout>(
        query_schema, LoadScope::FromLegacySchema(*query_schema));

    auto current_schema = CaptureFieldLayout();
    auto current_schema_version = current_schema->get_schema_version();

    if (sch->get_schema_version() <= current_schema_version) {
        return;
    }

    if (op_ctx != nullptr &&
        op_ctx->cancellation_token.isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel,
                  "lazy schema reopen cancelled for segment {}",
                  id_);
    }

    std::unique_lock<std::mutex> reopen_guard(reopen_mutex_, std::try_to_lock);
    if (!reopen_guard.owns_lock()) {
        ThrowInfo(ErrorCode::FollyOtherException,
                  "segment read gate busy for segment {} while another "
                  "schema reopen is in progress",
                  id_);
    }

    current_schema = CaptureFieldLayout();
    current_schema_version = current_schema->get_schema_version();
    if (sch->get_schema_version() <= current_schema_version) {
        return;
    }

    // Avoid preparing a new snapshot while an old SearchResult is known to
    // hold a lease. This is only a preflight optimization; the final
    // fail-fast publish check is the linearization point.
    if (!operation_gate_.CanAcquirePublishImmediately()) {
        ThrowInfo(ErrorCode::FollyOtherException,
                  "segment read gate busy for segment {} during lazy schema "
                  "reopen",
                  id_);
    }

    LOG_INFO(
        "lazy check schema segment {} found newer schema version, current "
        "schema version {}, new schema version {}",
        id_,
        current_schema_version,
        sch->get_schema_version());
    ReopenSchemaLocked(op_ctx, std::move(sch), PublishMode::FailFast);
}

void
ChunkedSegmentSealedImpl::load_field_data_common(
    std::span<FieldBinding> bindings,
    size_t num_rows,
    bool enable_mmap,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    std::shared_ptr<cachinglayer::CacheSlot<storagev2translator::PkIndexCell>>
        pk_index_slot;
    const auto primary_id =
        schema_snapshot->get_primary_field_id().value_or(FieldId(-1));
    for (auto& [field_meta, column, staged_geometry_cache] : bindings) {
        const auto field_id = field_meta.get_id();
        const auto data_type = field_meta.get_data_type();
        if (field_id == primary_id) {
            pk_index_slot = BuildPkIndexSlot(
                column,
                data_type,
                segment_load_info.GetStorageVersion() < STORAGE_V2,
                committer.pk_index_warmup(),
                op_ctx);
        }

        // Build the geometry cache OUTSIDE the publish lock (it decodes the whole
        // column), then stage it in the same immutable runtime snapshot as the
        // column. Publishing the snapshot makes both visible with one atomic state
        // swap; a cancelled/failed reopen simply discards the staged pair.
        // TODO(plan): Budget decoded GEOS heap even for mmap columns. WKB bytes
        // alone do not predict the per-geometry allocations.
        if (!SystemProperty::Instance().IsSystem(field_id) &&
            data_type == DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache()) {
            if (!is_replace) {
                staged_geometry_cache = ReusableGeometryCache(
                    *committer.previous(),
                    *schema_snapshot,
                    field_id,
                    dynamic_cast<const VortexColumn*>(column.get()) != nullptr);
            }
            if (!staged_geometry_cache) {
                staged_geometry_cache =
                    BuildGeometryCacheDetached(op_ctx, field_id, column);
            }
        }
    }
    // Rebuild segment readiness once for the entire projection.
    size_t replacements = 0;
    committer.Commit([&](RuntimeResourceState& target_runtime,
                         PublishedSegmentState&) {
        std::unique_lock lck(mutex_);
        for (const auto& [field_meta, column, staged_geometry_cache] :
             bindings) {
            const auto field_id = field_meta.get_id();
            const auto data_type = field_meta.get_data_type();
            const bool is_system =
                SystemProperty::Instance().IsSystem(field_id);
            const bool replace_binding =
                committer.BindColumnLocked(field_id, column, is_replace);
            RegisterStructElementOffsetsForField(
                field_meta, target_runtime, is_replace);

            if (data_type == DataType::GEOMETRY) {
                if (staged_geometry_cache != nullptr) {
                    target_runtime.geometry_caches.insert_or_assign(
                        field_id, staged_geometry_cache);
                } else {
                    target_runtime.geometry_caches.erase(field_id);
                }
            }

            if (IsVariableDataType(data_type)) {
                const auto* vortex =
                    dynamic_cast<const VortexColumn*>(column.get());
                const bool group_share =
                    !vortex && column->IsInMultiFieldColumnGroup();
                auto& estimates = target_runtime.variable_fields_avg_size;
                // A backend change can rebind a field without replacing its
                // source. A per-field estimate beats a share of a Raw group.
                const bool rebind = group_share && replace_binding;
                if (!vortex && (enable_mmap || rebind)) {
                    DropStaleRawEstimate(target_runtime,
                                         field_id,
                                         is_replace,
                                         *committer.previous()->fields,
                                         *schema_snapshot);
                }
                const auto old = estimates.find(field_id);
                const bool keep =
                    rebind && old != estimates.end() &&
                    old->second.avg_bytes > 0 &&
                    old->second.rows == static_cast<int64_t>(num_rows);
                if (num_rows == 0) {
                    estimates.erase(field_id);
                } else if ((vortex || !enable_mmap) && !keep) {
                    auto& field_info = estimates[field_id];
                    if (replace_binding) {
                        // A replacement describes the whole column, not more rows.
                        field_info = {};
                    }
                    const auto field_bytes = vortex
                                                 ? vortex->EstimatedFieldBytes()
                                                 : column->DataByteSize();
                    const auto total_size =
                        field_info.rows * field_info.avg_bytes + field_bytes;
                    field_info.rows += num_rows;
                    field_info.avg_bytes = total_size / field_info.rows;
                    field_info.indirect |= vortex != nullptr;
                    field_info.group_share |= group_share;
                    if (vortex && field_info.avg_bytes == 0) {
                        field_info.avg_bytes = 1;
                    }
                }
            }

            if (field_id == primary_id) {
                target_runtime.pk_index_slot = pk_index_slot;
                target_runtime.virtual_pk2offset.reset();
            }

            replacements += replace_binding;
            if (enable_mmap) {
                target_runtime.mmap_field_ids.insert(field_id);
            } else {
                target_runtime.mmap_field_ids.erase(field_id);
            }

            if (!enable_mmap) {
                target_runtime.ChargeColumnMemory(*column);
            }
            if (!is_system) {
                update_row_count(target_runtime, num_rows);
            }
        }
    });
    if (replacements != 0) {
        LOG_INFO(
            "Staged {} field replacements in segment {}", replacements, id_);
    }
}

namespace {
std::unordered_set<std::string>
StaleStructOffsets(const SealedFieldLayoutPtr& current_schema,
                   const SealedFieldLayoutPtr& target_schema) {
    std::unordered_set<std::string> affected_structs;
    for (auto field_id : current_schema->get_field_ids()) {
        const auto current_name =
            GetStructNameForArrayField((*current_schema)[field_id]);
        if (!current_name) {
            continue;
        }
        const auto target_name =
            target_schema->has_field(field_id)
                ? GetStructNameForArrayField((*target_schema)[field_id])
                : std::nullopt;
        if (current_name != target_name) {
            affected_structs.insert(*current_name);
            if (target_name) {
                affected_structs.insert(*target_name);
            }
        }
    }
    for (auto field_id : target_schema->get_field_ids()) {
        const auto target_name =
            GetStructNameForArrayField((*target_schema)[field_id]);
        if (target_name && !current_schema->has_field(field_id)) {
            affected_structs.insert(*target_name);
        }
    }
    return affected_structs;
}

StructOffsetBuilds
PlanStructOffsets(const SealedFieldLayoutPtr& schema,
                  const auto& affected,
                  const auto& reusable) {
    StructOffsetBuilds builds;
    for (auto id : schema->get_field_ids()) {
        if (auto name = GetStructNameForArrayField((*schema)[id])) {
            builds[*name].children.push_back(id);
        }
    }
    std::erase_if(builds, [&](const auto& entry) {
        const auto& [name, build] = entry;
        const auto& children = build.children;
        return reusable(name) &&
               std::none_of(children.begin(), children.end(), affected);
    });
    return builds;
}
}  // namespace

void
ChunkedSegmentSealedImpl::InvalidateStaleStructElementOffsets(
    const SealedFieldLayoutPtr& current_schema,
    const SealedFieldLayoutPtr& target_schema,
    RuntimeResourceState& runtime) {
    if (runtime.struct_to_element_offsets.empty() &&
        runtime.struct_element_offsets_map.empty()) {
        return;
    }

    const auto affected_structs =
        StaleStructOffsets(current_schema, target_schema);
    for (const auto& name : affected_structs) {
        runtime.struct_to_element_offsets.erase(name);
    }
    for (auto it = runtime.struct_element_offsets_map.begin();
         it != runtime.struct_element_offsets_map.end();) {
        const auto field_id = it->first;
        const auto name =
            current_schema->has_field(field_id)
                ? GetStructNameForArrayField((*current_schema)[field_id])
                : std::nullopt;
        if (!target_schema->has_field(field_id) ||
            !target_schema->IsFieldInLoadScope(field_id) ||
            (name && affected_structs.count(*name) > 0)) {
            it = runtime.struct_element_offsets_map.erase(it);
        } else {
            ++it;
        }
    }
}

namespace {
std::optional<FieldId>
ChooseStructOffsetSource(const SealedFieldLayout& schema,
                         const SegmentLoadInfo& load_info,
                         const std::unordered_set<FieldId>& newly_loaded_fields,
                         const auto& children,
                         const auto& available) {
    // Children with real data come first. Among them a scalar ARRAY beats a
    // VECTOR_ARRAY, whose raw read is expensive, then the lowest field ID, so
    // loading or commit order never picks a cold vector column. A child filled
    // with defaults is used only when no child has real data: a dropped
    // provider can leave only backfilled children, and their materialized rows
    // still carry the original element counts.
    std::optional<FieldId> real_source;
    std::optional<FieldId> filled_source;
    auto prefer = [&](const std::optional<FieldId>& current,
                      FieldId candidate) {
        if (!current.has_value()) {
            return true;
        }
        const bool candidate_vector =
            schema[candidate].get_data_type() == DataType::VECTOR_ARRAY;
        const bool current_vector =
            schema[*current].get_data_type() == DataType::VECTOR_ARRAY;
        if (candidate_vector != current_vector) {
            return !candidate_vector;
        }
        return candidate.get() < current->get();
    };
    for (const auto field_id : children) {
        if (!available(field_id)) {
            continue;
        }
        auto& source = load_info.IsFieldFilledWithDefault(field_id) &&
                               newly_loaded_fields.count(field_id) == 0
                           ? filled_source
                           : real_source;
        if (prefer(source, field_id)) {
            source = field_id;
        }
    }
    return real_source.has_value() ? real_source : filled_source;
}
}  // namespace

std::optional<FieldId>
ChunkedSegmentSealedImpl::SelectStructElementOffsetsSource(
    const RuntimeResourceState& runtime,
    const SealedFieldLayout& schema,
    const SegmentLoadInfo& load_info,
    const std::string& struct_name,
    const std::unordered_set<FieldId>& newly_loaded_fields,
    const std::unordered_set<FieldId>& excluded_fields) {
    return ChooseStructOffsetSource(
        schema,
        load_info,
        newly_loaded_fields,
        schema.get_field_ids(),
        [&](FieldId id) {
            const auto it = runtime.fields.find(id);
            return it != runtime.fields.end() && it->second &&
                   !excluded_fields.contains(id) &&
                   GetStructNameForArrayField(schema[id]) == struct_name;
        });
}

void
ChunkedSegmentSealedImpl::BuildStructElementOffsets(
    RuntimeResourceState& runtime,
    const SealedFieldLayoutPtr& schema_snapshot,
    const SegmentLoadInfo& segment_load_info,
    const StructOffsetBuilds& builds,
    milvus::OpContext* op_ctx,
    const std::unordered_set<FieldId>& newly_loaded_fields,
    const std::unordered_set<FieldId>& excluded_fields) {
    try {
        for (const auto& [name, build] : builds) {
            const auto& field_ids = build.children;
            std::shared_ptr<StructElementOffsetsSealed> offsets;
            auto source = build.source;
            if (!source) {
                source = ChooseStructOffsetSource(
                    *schema_snapshot,
                    segment_load_info,
                    newly_loaded_fields,
                    field_ids,
                    [&](FieldId id) {
                        const auto it = runtime.fields.find(id);
                        return it != runtime.fields.end() && it->second &&
                               !excluded_fields.contains(id);
                    });
            }
            // Without a real source the offsets come from a backfilled
            // sub-field or are all zeros; both are only correct when the
            // segment predates the struct.
            const bool real_source =
                source.has_value() &&
                !(segment_load_info.IsFieldFilledWithDefault(*source) &&
                  newly_loaded_fields.count(*source) == 0);
            if (!real_source) {
                CheckStructProviderNotDropped(*schema_snapshot,
                                              segment_load_info,
                                              name,
                                              segment_load_info.GetSegmentID());
            }
            if (source) {
                offsets = StructElementOffsetsSealed::BuildFromColumn(
                    *runtime.fields.at(*source),
                    (*schema_snapshot)[*source],
                    runtime.row_count,
                    op_ctx);
            } else {
                auto existing = runtime.struct_to_element_offsets.find(name);
                bool filling_default = false;
                for (auto field_id : field_ids) {
                    filling_default |= excluded_fields.count(field_id) > 0;
                }
                if (existing != runtime.struct_to_element_offsets.end() &&
                    existing->second != nullptr && !filling_default) {
                    offsets = existing->second;
                } else {
                    // The children share the struct's nullable flag.
                    offsets = StructElementOffsetsSealed::BuildAllZeros(
                        runtime.row_count,
                        !(*schema_snapshot)[field_ids.front()].is_nullable());
                }
            }
            runtime.struct_to_element_offsets[name] = offsets;
            for (auto field_id : field_ids) {
                if (runtime.fields.count(field_id) > 0) {
                    runtime.struct_element_offsets_map[field_id] = offsets;
                }
            }
        }
    } catch (const std::bad_alloc&) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "failed to allocate struct element offsets metadata");
    }
}

static void
SetLoadStorageSettings(FieldLoadPolicy& policy,
                       const storage::MmapConfig& config) {
    policy.mmap_populate = config.GetMmapPopulate();
    policy.mmap_writeback = config.GetMmapWriteback();
    policy.mmap_dir_path = storage::LocalChunkManagerSingleton::GetInstance()
                               .GetChunkManager()
                               ->GetRootPath();
}

void
ChunkedSegmentSealedImpl::PrepareExternalColumnGroups(
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    const LoadDiffInputState& existing,
    const storage::MmapConfig& config,
    LoadDiff& diff) const {
    const auto column_groups = segment_load_info.GetColumnGroups();

    // Resolve the selected physical bindings once, including table remaps and
    // aliases, instead of resolving each manifest name against the full schema.
    std::vector<FieldId> stored;
    stored.reserve(schema_snapshot->get_field_ids().size());
    for (const auto id : schema_snapshot->get_field_ids()) {
        if (schema_snapshot->IsExternalManifestStoredField(id)) {
            stored.push_back(id);
        }
    }
    auto struct_projections =
        schema_snapshot->GetOrdinaryStructProjections(stored);
    auto selected =
        GetStorageColumnFieldIds(schema_snapshot, stored, struct_projections);
    for (auto& [name, projection] : struct_projections) {
        selected.emplace(name, std::move(projection.child_field_ids));
    }

    diff.column_groups_to_load.reserve(column_groups->size());
    diff.column_groups_to_lazyload.reserve(column_groups->size());
    FieldWarmups resolved_fields;
    resolved_fields.reserve(stored.size());
    std::vector<FieldId> lazy_projection;
    for (size_t i = 0; i < column_groups->size(); ++i) {
        const auto& cg = column_groups->at(i);
        std::vector<FieldId> all_fields;
        std::vector<int64_t> dropped_fields;
        std::unordered_set<FieldId> seen_field_ids;
        all_fields.reserve(cg->columns.size());
        for (const auto& column : cg->columns) {
            // Numeric strings may also be retired names, not Milvus field IDs.
            const auto it = selected.find(column);
            if (it == selected.end() ||
                (schema_snapshot->IsOrdinaryExternalStruct(column) &&
                 !struct_projections.contains(column))) {
                continue;
            }
            for (const auto field_id : it->second) {
                if (!segment_load_info.HasFieldInSchema(field_id)) {
                    dropped_fields.push_back(field_id.get());
                } else if (schema_snapshot->is_no_raw_data_mode() &&
                           schema_snapshot->IsExternalDataField(field_id)) {
                    // In no-raw-data mode, external data fields (vector and
                    // scalar) are served exclusively from persisted indexes;
                    // skip loading raw source columns entirely.
                    continue;
                } else if (seen_field_ids.emplace(field_id).second) {
                    all_fields.emplace_back(field_id);
                }
            }
        }
        if (!dropped_fields.empty()) {
            LOG_INFO(
                "segment {} skips dropped fields {} of column group {} on "
                "load",
                id_,
                fmt::format("{}", dropped_fields),
                i);
        }

        const auto cg_index = static_cast<int>(i);
        const bool is_vortex_group = diff.column_group_formats[cg_index] ==
                                     VortexColumnGroupLocalFormat::Vortex;
        const bool raw_fallback =
            !is_vortex_group && cg->format == LOON_FORMAT_VORTEX;
        if (!diff.manifest_updated && !raw_fallback) {
            // A Vortex projection shares one backing and one aggregate policy.
            if (is_vortex_group) {
                if (std::all_of(
                        all_fields.begin(), all_fields.end(), [&](FieldId id) {
                            const auto it = existing.vortex_sources.find(id);
                            return it != existing.vortex_sources.end() &&
                                   it->second.field_count ==
                                       all_fields.size() &&
                                   existing.fields->SameVortexLoadPolicy(
                                       id, *schema_snapshot);
                        })) {
                    continue;
                }
            } else {
                std::erase_if(all_fields, [&](FieldId id) {
                    return existing.stored_fields.contains(id) &&
                           !existing.vortex_sources.contains(id);
                });
            }
        }

        std::vector<FieldId> eager_fields;
        std::vector<FieldId> lazy_fields;

        for (const auto& field_id : all_fields) {
            const auto& field_meta = (*schema_snapshot)[field_id];
            const bool field_is_vector =
                IsVectorDataType(field_meta.get_data_type());
            auto [it, inserted] = resolved_fields.try_emplace(field_id);
            if (inserted) {
                it->second = resolve_field_data_warmup_policy(
                    field_id, segment_load_info, schema_snapshot);
            }
            const auto pk_field_id = schema_snapshot->get_primary_field_id();
            if (pk_field_id.has_value() &&
                pk_field_id.value().get() == field_id.get() &&
                schema_snapshot->IsExternalDataField(field_id)) {
                eager_fields.push_back(field_id);
                continue;
            }
            const auto resolved = getCacheWarmupPolicy(it->second,
                                                       field_is_vector,
                                                       /*is_index=*/false,
                                                       /*in_load_list=*/true);
            if (resolved != CacheWarmupPolicy::CacheWarmupPolicy_Disable) {
                eager_fields.push_back(field_id);
            } else {
                lazy_fields.push_back(field_id);
            }
        }

        LOG_INFO(
            "[LoadColumnGroups] segment {} cg {} fields={} eager_fields={} "
            "lazy_fields={}",
            get_segment_id(),
            cg_index,
            FormatFieldIds(all_fields),
            FormatFieldIds(eager_fields),
            FormatFieldIds(lazy_fields));

        auto add = [&](std::vector<FieldId>& ids, bool eager) {
            if (ids.empty()) {
                return;
            }
            auto policy = PrepareFieldLoadPolicy(ids,
                                                 segment_load_info,
                                                 schema_snapshot,
                                                 config,
                                                 eager,
                                                 is_vortex_group,
                                                 {},
                                                 &resolved_fields);
            if (raw_fallback && !diff.manifest_updated &&
                !existing.raw_proxies.empty() && existing.fields &&
                existing.fields->is_external_collection()) {
                // Keep complete compatible Raw projections, not a subset that
                // would keep decoding the removed siblings.
                const auto compatible = [&](FieldId id) {
                    const auto it = existing.raw_proxies.find(id);
                    const bool matches =
                        it != existing.raw_proxies.end() &&
                        it->second.mmap == policy.enable_mmap &&
                        it->second.warmup == policy.warmup_policy &&
                        existing.fields->has_field(id) &&
                        existing.fields->get_storage_column_name(id) ==
                            schema_snapshot->get_storage_column_name(id);
                    return matches ? &it->second : nullptr;
                };
                if (ids.size() == 1) {
                    const auto* proxy = compatible(ids.front());
                    if (proxy && proxy->field_count == 1) {
                        return;
                    }
                } else {
                    std::unordered_map<FieldId, size_t> matches;
                    for (const auto id : ids) {
                        if (const auto* proxy = compatible(id)) {
                            ++matches[proxy->group_key];
                        }
                    }
                    std::erase_if(ids, [&](FieldId id) {
                        const auto it = existing.raw_proxies.find(id);
                        if (it == existing.raw_proxies.end()) {
                            return false;
                        }
                        const auto count = matches.find(it->second.group_key);
                        return count != matches.end() &&
                               count->second == it->second.field_count;
                    });
                    if (ids.empty()) {
                        return;
                    }
                }
            }
            // Retained siblings still contribute to the original group policy.
            SetLoadStorageSettings(policy, config);
            auto& target = eager ? diff.column_groups_to_load
                                 : diff.column_groups_to_lazyload;
            auto& action = target.emplace_back(cg_index, std::move(ids));
            action.policy.fields = std::move(policy);
        };
        if (is_vortex_group) {
            add(all_fields, !eager_fields.empty());
        } else {
            add(eager_fields, true);
            for (const auto id : lazy_fields) {
                // Only scheduled actions take ownership of this buffer.
                lazy_projection.assign(1, id);
                add(lazy_projection, false);
            }
        }
    }

    // Refresh resolves a policy even for cold fields. Only new fields may
    // be missing; a retained field must not keep serving the old manifest.
    if (diff.manifest_updated && resolved_fields.size() < stored.size()) {
        for (const auto id : stored) {
            if (!resolved_fields.contains(id) &&
                segment_load_info.HasFieldInSchema(id) &&
                existing.stored_fields.contains(id)) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "replacement manifest for segment {} lacks column {} "
                          "for field {}",
                          id_,
                          schema_snapshot->get_storage_column_name(id),
                          id.get());
            }
        }
    }
}

FieldLoadPolicy
ChunkedSegmentSealedImpl::PrepareFieldLoadPolicy(
    const std::vector<FieldId>& ids,
    const SegmentLoadInfo& info,
    const SealedFieldLayoutPtr& fields,
    const storage::MmapConfig& config,
    bool eager,
    bool vortex,
    const std::string& warmup_override,
    const FieldWarmups* external_warmups) const {
    bool vector = false;
    bool has_setting = false;
    bool enabled = false;
    std::string warmup;
    for (const auto id : ids) {
        vector = vector || (fields->has_field(id) &&
                            IsVectorDataType((*fields)[id].get_data_type()));
        const auto [has, mmap] = fields->MmapEnabled(id);
        has_setting = has_setting || has;
        enabled = enabled || mmap;
        if (external_warmups) {
            AccumulateWarmupPolicyForGroup(external_warmups->at(id), warmup);
        } else {
            AccumulateWarmupPolicyForGroup(
                resolve_field_data_warmup_policy(
                    id, info, fields, warmup_override),
                warmup);
        }
    }
    FieldLoadPolicy policy;
    policy.enable_mmap = has_setting
                             ? enabled
                             : (vector ? config.GetVectorFieldEnableMmap()
                                       : config.GetScalarFieldEnableMmap());
    policy.warmup_policy = WarmupPolicyToString(
        getCacheWarmupPolicy(warmup, vector && !vortex, false, eager));
    if (!external_warmups) {
        SetLoadStorageSettings(policy, config);
        policy.timestamp_warmup_policy =
            WarmupPolicyToString(getCacheWarmupPolicy(warmup, false, false));
    }
    return policy;
}

void
ChunkedSegmentSealedImpl::PrepareLoadActions(
    const SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    const LoadDiffInputState& existing,
    const PublishedSegmentState* prior,
    milvus::OpContext* op_ctx) const {
    const auto config = storage::MmapManager::GetInstance().GetMmapConfig();
    diff.field_mmap_defaults = {config.GetScalarFieldEnableMmap(),
                                config.GetVectorFieldEnableMmap()};
    const auto pk = schema_snapshot->get_primary_field_id();
    // Sorted or PK-indexed INT64 PK queries use the built-in PK access path;
    // keep user scalar indexes on the INT64 PK cold until explicitly requested.
    if (pk.has_value()) {
        if (auto it = diff.indexes_to_load.find(*pk);
            it != diff.indexes_to_load.end()) {
            const auto pk_infos = segment_load_info.GetFieldIndexInfos(*pk);
            const bool has_pk_lookup = std::any_of(
                pk_infos.begin(), pk_infos.end(), is_pk_lookup_index_load);
            if (is_sorted_by_pk_ || has_pk_lookup) {
                for (auto& action : it->second) {
                    if (action.field_type == DataType::INT64 &&
                        !is_pk_lookup_index_load(action)) {
                        action.use_lazy_slot = true;
                    }
                }
            }
        }
    }
    // New or dropped indexes use the capability computed from the target load
    // info. Untouched retained indexes reflect the captured generation.
    struct IndexState {
        bool ready;
        bool has_raw;
    };
    const auto target_index = [&](FieldId field) -> IndexState {
        if (diff.indexes_to_load.contains(field) ||
            diff.indexes_to_replace.contains(field) ||
            diff.indexes_to_drop.contains(field)) {
            // Legacy nested scalar indexes can be skipped after inspection.
            // Their ARRAY fields cannot supply raw values through the index.
            return {segment_load_info.HasPersistedIndex(field),
                    segment_load_info.FieldIndexHasRawData(field)};
        }
        const auto it = existing.ready_index_raw_data.find(field);
        return {it != existing.ready_index_raw_data.end(),
                it != existing.ready_index_raw_data.end() && it->second};
    };
    const bool prefer_field_data =
        SegcoreConfig::default_config()
            .get_prefer_field_data_when_index_has_raw_data();
    const auto capture_pk = [&](const auto& ids) {
        if (pk && std::find(ids.begin(), ids.end(), *pk) != ids.end()) {
            diff.pk_index_sorted = is_sorted_by_pk_;
            diff.pk_index_warmup =
                WarmupPolicyToString(getCacheWarmupPolicy("", false, true));
        }
    };
    auto prepare_binlogs = [&](auto& binlogs, bool replace) {
        std::erase_if(binlogs, [&](const auto& entry) {
            const auto& ids = entry.first;
            AssertInfo(!ids.empty(), "load field data with empty field list");
            // Preserve the logical projection for struct-offset bookkeeping.
            diff.loaded_column_fields.insert(ids.begin(), ids.end());
            const auto can_skip = [&](FieldId field) {
                if (SystemProperty::Instance().IsSystem(field) ||
                    (pk && field == *pk)) {
                    return false;
                }
                // An interim index cannot supply a replacement for its own column.
                const auto index = target_index(field);
                if (index.ready) {
                    return index.has_raw ||
                           schema_snapshot->IsBM25FunctionOutput(field);
                }
                return !replace && existing.interim_raw_fields.contains(field);
            };
            if (!prefer_field_data &&
                std::all_of(ids.begin(), ids.end(), can_skip)) {
                return true;
            }
            const bool eager =
                segment_load_info.GetStorageVersion() == STORAGE_V2 ||
                schema_snapshot->ShouldLoadField(ids.front());
            capture_pk(ids);
            diff.binlog_policies.emplace(
                ids,
                PrepareFieldLoadPolicy(
                    ids, segment_load_info, schema_snapshot, config, eager));
            return false;
        });
    };
    prepare_binlogs(diff.binlogs_to_load, false);
    prepare_binlogs(diff.binlogs_to_replace, true);
    // Text builds run before drops. A retained column or a surviving binlog
    // projection takes precedence over the scalar index, even when mmap'd.
    if (!diff.text_indexes_to_create.empty()) {
        for (auto& [id, build] : diff.text_indexes_to_create) {
            if (const auto it = existing.raw_proxies.find(id);
                it != existing.raw_proxies.end()) {
                build.retained_source_mmap = it->second.mmap;
            } else if (const auto source = existing.vortex_sources.find(id);
                       source != existing.vortex_sources.end()) {
                build.retained_vortex = source->second;
            } else if (!segment_load_info.HasManifestPath()) {
                build.reads_scalar_index =
                    !existing.stored_fields.contains(id) &&
                    target_index(id).has_raw;
            }
        }
        for (const auto& [ids, policy] : diff.binlog_policies) {
            for (const auto id : ids) {
                auto it = diff.text_indexes_to_create.find(id);
                if (it != diff.text_indexes_to_create.end()) {
                    it->second.reads_scalar_index = false;
                    it->second.retained_source_mmap.reset();
                    it->second.retained_vortex.reset();
                }
            }
        }
    }
    const bool build_interim = ShouldBuildInterimIndexes();
    if (!build_interim || diff.load_external_manifest) {
        diff.interim_indexes_to_build.clear();
    }
    if (diff.column_group_formats.empty() &&
        (diff.load_external_manifest || diff.HasColumnGroupActions())) {
        diff.column_group_formats = ResolveVortexColumnGroupLocalFormats(
            segment_load_info.GetColumnGroups(), schema_snapshot);
    }
    if (diff.load_external_manifest) {
        PrepareExternalColumnGroups(
            segment_load_info, schema_snapshot, existing, config, diff);
        // The actual projection can rebind a vector without a manifest change.
        // Group builds by their new reader before estimating or admitting work.
        diff.ForEachColumnGroup([&](const auto& action) {
            std::vector<FieldId> builds;
            for (const auto id : action.field_ids) {
                if (existing.interim_index_fields.contains(id)) {
                    diff.interim_indexes_to_retire.insert(id);
                }
                if (build_interim && segment_load_info.IsInterimIndexCandidate(
                                         id, schema_snapshot, diff)) {
                    builds.push_back(id);
                }
            }
            if (!builds.empty()) {
                diff.interim_indexes_to_build.emplace_back(std::move(builds));
            }
        });
    } else if (diff.HasColumnGroupActions()) {
        PrepareNativeColumnGroups(
            segment_load_info, diff, schema_snapshot, existing);
    }

    // Default fills and mark-only fields both affect offsets, so plan before
    // partitioning them. Re-adding a same-name struct invalidates the old table.
    const bool rebuild_all =
        diff.load_external_manifest && diff.manifest_updated;
    std::unordered_set<std::string> stale;
    if (!rebuild_all && !existing.struct_element_counts.empty() &&
        existing.fields && existing.fields != schema_snapshot) {
        stale = StaleStructOffsets(existing.fields, schema_snapshot);
    }
    const std::unordered_set<FieldId> defaults(
        diff.fields_to_fill_default.begin(), diff.fields_to_fill_default.end());
    diff.struct_offsets_to_build = PlanStructOffsets(
        schema_snapshot,
        [&](FieldId id) {
            return diff.loaded_column_fields.contains(id) ||
                   diff.field_data_to_drop.contains(id) ||
                   defaults.contains(id);
        },
        [&](const std::string& name) {
            return !rebuild_all &&
                   existing.struct_element_counts.contains(name) &&
                   !stale.contains(name);
        });

    // Whole-group expansion may supply fields outside the logical projection.
    // Both offset source selection and default planning use that same set.
    const bool select_sources = segment_load_info.HasManifestPath() &&
                                !diff.struct_offsets_to_build.empty();
    std::unordered_set<FieldId> projected;
    if (select_sources || !defaults.empty()) {
        diff.ForEachColumnGroup([&](const auto& action) {
            projected.insert(action.field_ids.begin(), action.field_ids.end());
        });
    }
    if (select_sources) {
        for (auto& [name, build] : diff.struct_offsets_to_build) {
            build.source = ChooseStructOffsetSource(
                *schema_snapshot,
                segment_load_info,
                diff.loaded_column_fields,
                build.children,
                [&](FieldId id) {
                    return !defaults.contains(id) &&
                           (projected.contains(id) ||
                            existing.stored_fields.contains(id));
                });
            if (build.source && !projected.contains(*build.source)) {
                const auto it = existing.raw_proxies.find(*build.source);
                if (it != existing.raw_proxies.end()) {
                    build.retained_source_mmap = it->second.mmap;
                } else if (const auto vortex =
                               existing.vortex_sources.find(*build.source);
                           vortex != existing.vortex_sources.end()) {
                    build.retained_vortex = vortex->second;
                }
            }
        }
    }

    PrepareColumnGroupPolicies(segment_load_info,
                               diff,
                               schema_snapshot,
                               config,
                               existing,
                               prior,
                               op_ctx);
    diff.ForEachColumnGroup([&](const auto& action) {
        if (!diff.text_indexes_to_create.empty()) {
            for (const auto id : action.field_ids) {
                if (auto it = diff.text_indexes_to_create.find(id);
                    it != diff.text_indexes_to_create.end()) {
                    it->second.retained_source_mmap.reset();
                    it->second.retained_vortex.reset();
                }
            }
        }
        if (!action.policy.lazy_materialization) {
            capture_pk(action.field_ids);
        }
    });
    // A text-only reopen can reuse a published element domain even when
    // there is no default fill. Rebuilt parents are handled separately below.
    for (auto& [id, build] : diff.text_indexes_to_create) {
        const auto& field = (*schema_snapshot)[id];
        if (!field.uses_element_text_domain()) {
            continue;
        }
        const auto name = GetStructNameForArrayField(field);
        if (!name || diff.struct_offsets_to_build.contains(*name)) {
            continue;
        }
        const auto counts = existing.struct_element_counts.find(*name);
        if (counts != existing.struct_element_counts.end() &&
            counts->second.rows == segment_load_info.GetNumOfRows()) {
            build.element_count = counts->second.elements;
        }
    }
    if (diff.fields_to_fill_default.empty()) {
        return;
    }
    std::erase_if(diff.fields_to_fill_default, [&](FieldId field) {
        if (existing.raw_ready_fields.contains(field) ||
            projected.contains(field) || target_index(field).has_raw ||
            schema_snapshot->is_function_output(field)) {
            diff.default_fields_to_mark_only.push_back(field);
            return true;
        }
        diff.default_field_policies.emplace(
            field,
            PrepareFieldLoadPolicy(
                {field}, segment_load_info, schema_snapshot, config, false));
        return false;
    });
    if (diff.text_indexes_to_create.empty() ||
        diff.default_field_policies.empty()) {
        return;
    }
    // Decide once per parent. BuildStructElementOffsets excludes all
    // backfilled children, including mark-only fields, from source selection.
    for (const auto& [name, offsets] : diff.struct_offsets_to_build) {
        int64_t elements = 0;
        if (!offsets.source) {
            if (!std::all_of(
                    offsets.children.begin(),
                    offsets.children.end(),
                    [&](FieldId id) { return defaults.contains(id); })) {
                continue;
            }
            // The entire struct is new. BuildAllZeros produces no elements.
        } else {
            // Adding a child rebuilds the table, but a retained sibling
            // still describes the same element domain for these rows.
            const auto source = *offsets.source;
            const auto counts = existing.struct_element_counts.find(name);
            if (rebuild_all || !existing.fields ||
                counts == existing.struct_element_counts.end() ||
                counts->second.rows != segment_load_info.GetNumOfRows() ||
                projected.contains(source) ||
                !existing.fields->has_field(source) ||
                GetStructNameForArrayField((*existing.fields)[source]) !=
                    name) {
                continue;
            }
            elements = counts->second.elements;
        }
        for (const auto id : offsets.children) {
            if (auto it = diff.text_indexes_to_create.find(id);
                it != diff.text_indexes_to_create.end() &&
                diff.default_field_policies.contains(id)) {
                it->second.element_count = elements;
            }
        }
    }
}

void
ChunkedSegmentSealedImpl::PrepareNativeColumnGroups(
    const SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    const LoadDiffInputState& existing) const {
    const auto column_groups = segment_load_info.GetColumnGroups();
    auto& column_groups_to_load = diff.column_groups_to_load;
    auto& column_groups_to_lazyload = diff.column_groups_to_lazyload;
    auto& column_groups_to_replace = diff.column_groups_to_replace;
    auto& column_groups_to_lazyreplace = diff.column_groups_to_lazyreplace;
    struct VortexGroupLoadTask {
        bool eager_load = false;
        bool is_replace = false;
    };
    std::map<int, VortexGroupLoadTask> vortex_group_tasks;
    auto collect_vortex_groups =
        [&](std::vector<ColumnGroupLoadAction>& entries,
            bool eager_load,
            bool is_replace) {
            std::erase_if(entries, [&](const auto& entry) {
                const auto cg_index = entry.group_id;
                AssertInfo(cg_index >= 0 && cg_index < column_groups->size(),
                           "vortex column group index {} out of range {}",
                           cg_index,
                           column_groups->size());
                // Rebinding a column to a new backend or policy does not
                // change its rows. File and slice changes are replacements.
                for (const auto id : entry.field_ids) {
                    if (is_replace || !existing.stored_fields.contains(id)) {
                        diff.loaded_column_fields.insert(id);
                    }
                }
                if (diff.column_group_formats[cg_index] !=
                    VortexColumnGroupLocalFormat::Vortex) {
                    return false;
                }
                auto& task = vortex_group_tasks[cg_index];
                task.eager_load = task.eager_load || eager_load;
                task.is_replace = task.is_replace || is_replace;
                return true;
            });
        };
    collect_vortex_groups(column_groups_to_load, true, false);
    collect_vortex_groups(column_groups_to_lazyload, false, false);
    collect_vortex_groups(column_groups_to_replace, true, true);
    collect_vortex_groups(column_groups_to_lazyreplace, false, true);
    if (vortex_group_tasks.empty()) {
        return;
    }

    std::unordered_set<FieldId> excluded(diff.schema_fields_to_drop.begin(),
                                         diff.schema_fields_to_drop.end());
    const bool prefer_field_data =
        SegcoreConfig::default_config()
            .get_prefer_field_data_when_index_has_raw_data();
    for (const auto& [cg_index, task] : vortex_group_tasks) {
        std::vector<FieldId> all_fields;
        std::unordered_set<FieldId> seen_field_ids;
        for (const auto& column : column_groups->at(cg_index)->columns) {
            for (const auto id :
                 schema_snapshot->ResolveColumnFieldIds(column)) {
                if (!schema_snapshot->has_field(id) ||
                    !seen_field_ids.emplace(id).second) {
                    continue;
                }
                all_fields.emplace_back(id);
                // Only expanding a physical group can add fields outside this View.
                if (!segment_load_info.HasFieldInSchema(id) &&
                    !diff.field_data_to_drop.contains(id) &&
                    excluded.insert(id).second) {
                    diff.schema_fields_to_drop.push_back(id);
                }
            }
        }
        if (all_fields.empty()) {
            continue;
        }
        // The new slot also serves retained fields absent from the diff.
        const bool eager =
            task.eager_load ||
            std::any_of(all_fields.begin(), all_fields.end(), [&](FieldId id) {
                return segment_load_info.ShouldEagerLoadManifestField(
                    id, schema_snapshot, prefer_field_data);
            });
        // Replacing a Vortex group invalidates offsets for every physical
        // sibling, even if only one field changed in the logical diff.
        if (task.is_replace) {
            diff.loaded_column_fields.insert(all_fields.begin(),
                                             all_fields.end());
        }
        auto& target = task.is_replace ? (eager ? column_groups_to_replace
                                                : column_groups_to_lazyreplace)
                                       : (eager ? column_groups_to_load
                                                : column_groups_to_lazyload);
        target.emplace_back(cg_index, std::move(all_fields));
    }
}

static VortexColumnGroup::Options
VortexOptions(int64_t segment_id,
              int64_t index,
              const FieldLoadPolicy& policy) {
    VortexColumnGroup::Options vortex_options;
    vortex_options.segment_id = segment_id;
    vortex_options.column_group_index = index;
    if (policy.enable_mmap) {
        vortex_options.sparse_file_backing = SparseVortexFileBacking::Mmap;
        vortex_options.mmap_populate = policy.mmap_populate;
        vortex_options.mmap_dir_path = policy.mmap_dir_path;
    }
    return vortex_options;
}

void
ChunkedSegmentSealedImpl::PrepareColumnGroupPolicies(
    const SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    const storage::MmapConfig& config,
    const LoadDiffInputState& existing,
    const PublishedSegmentState* prior,
    milvus::OpContext* op_ctx) const {
    std::unordered_set<FieldId> interim_fields;
    for (const auto& ids : diff.interim_indexes_to_build) {
        interim_fields.insert(ids.begin(), ids.end());
    }
    // Resolve names before admission, even when the new scope drops every
    // old alias. The plan retains only metadata, not the previous generation.
    std::unordered_map<std::string, FieldId> previous_vortex;
    bool check_group_identity = false;
    bool has_vortex_action = false;
    if (prior && prior->runtime && !existing.vortex_sources.empty()) {
        diff.ForEachColumnGroup([&](const auto& action) {
            has_vortex_action = has_vortex_action ||
                                diff.column_group_formats.at(action.group_id) ==
                                    VortexColumnGroupLocalFormat::Vortex;
        });
    }
    if (has_vortex_action && prior->load_info &&
        prior->load_info->HasManifestPath() &&
        prior->fields->get_external_source() ==
            schema_snapshot->get_external_source() &&
        prior->fields->get_external_spec() ==
            schema_snapshot->get_external_spec()) {
        const auto& old_path = prior->load_info->GetManifestPath();
        const auto& new_path = segment_load_info.GetManifestPath();
        const bool same_revision = ::IsSameLoonManifestPath(old_path, new_path);
        if (!same_revision && !schema_snapshot->is_external_collection()) {
            const auto from = ::ParseLoonManifestPath(old_path);
            const auto to = ::ParseLoonManifestPath(new_path);
            check_group_identity =
                from && to && from->base_path == to->base_path;
        }
        if (same_revision || check_group_identity) {
            for (const auto& [id, _] : existing.vortex_sources) {
                if (prior->fields->has_field(id)) {
                    previous_vortex.try_emplace(
                        prior->fields->get_storage_column_name(id), id);
                }
            }
        }
    }

    auto reusable_source =
        [&](int group,
            const FieldLoadPolicy& policy,
            bool eager) -> std::optional<RetainedVortexSource> {
        if (previous_vortex.empty()) {
            return std::nullopt;
        }
        const auto& cg = segment_load_info.GetColumnGroups()->at(group);
        for (const auto& name : cg->columns) {
            const auto it = previous_vortex.find(name);
            if (it == previous_vortex.end()) {
                continue;
            }
            const auto& old = static_cast<const VortexColumn&>(
                                  *prior->runtime->fields.at(it->second))
                                  .Group();
            if (!old.CanReproject(
                    getCacheWarmupPolicy(
                        policy.warmup_policy, false, false, eager),
                    VortexOptions(id_, group, policy))) {
                return std::nullopt;
            }
            // Only native files are immutable across manifest revisions.
            if (check_group_identity) {
                const auto& fields = old.files().front().field_plans;
                bool matches = fields.size() == cg->columns.size() &&
                               std::all_of(cg->columns.begin(),
                                           cg->columns.end(),
                                           [&](const auto& name) {
                                               return fields.contains(name);
                                           }) &&
                               old.slices().size() == cg->files.size();
                for (size_t i = 0; matches && i < cg->files.size(); ++i) {
                    if (i % 4096 == 0) {
                        CheckCancellation(
                            op_ctx, id_, "comparing Vortex manifest slices");
                    }
                    const auto& file = cg->files[i];
                    const auto& source = old.FileForSlice(i);
                    const auto& rows = old.num_rows_until_chunk();
                    const auto start = old.slices()[i].file_row_start;
                    const auto bytes = file.Get<uint64_t>(
                        milvus_storage::api::kPropertyFileSize, 0);
                    matches =
                        file.path == source.path && file.start_index == start &&
                        file.end_index == start + (rows[i + 1] - rows[i]) &&
                        (!bytes || bytes == source.footer_reader->file_size());
                }
                if (!matches) {
                    return std::nullopt;
                }
            }
            return RetainedVortexSource{it->second,
                                        old.file_size(),
                                        policy.enable_mmap,
                                        old.num_fields(),
                                        old.files().size()};
        }
        return std::nullopt;
    };
    auto prepare_policies = [&](auto& groups, bool eager, bool replace) {
        for (auto& action : groups) {
            const auto group = action.group_id;
            const auto& ids = action.field_ids;
            const bool vortex = diff.column_group_formats.at(group) ==
                                VortexColumnGroupLocalFormat::Vortex;
            auto policy = diff.load_external_manifest
                              ? std::move(action.policy.fields)
                              : PrepareFieldLoadPolicy(ids,
                                                       segment_load_info,
                                                       schema_snapshot,
                                                       config,
                                                       eager,
                                                       vortex);
            policy.timestamp_warmup_policy =
                WarmupPolicyToString(getCacheWarmupPolicy("", false, false));
            const bool allow_proxy =
                !vortex && segcore_config_.get_lazy_column_group_enabled() &&
                segment_load_info.GetStorageVersion() == STORAGE_V3 &&
                segment_load_info.HasManifestPath();
            // External readers can stay cold without an internal lazy proxy.
            const bool external_cold = diff.load_external_manifest && !eager;
            const auto reuse =
                vortex ? reusable_source(group, policy, eager) : std::nullopt;
            const bool can_defer =
                (reuse || ((allow_proxy || external_cold) &&
                           policy.warmup_policy == "disable")) &&
                std::all_of(ids.begin(), ids.end(), [&](auto id) {
                    return CanUseLazyManifestField(id,
                                                   vortex,
                                                   segment_load_info,
                                                   schema_snapshot,
                                                   replace ? nullptr : prior);
                });
            const bool lazy = allow_proxy && can_defer;
            // Nullable interim builds would force the proxy to scan valid rows.
            if (lazy && !interim_fields.empty()) {
                for (const auto id : ids) {
                    if ((*schema_snapshot)[id].is_nullable()) {
                        interim_fields.erase(id);
                    }
                }
            }
            // Reprojection does not warm the backing again, but index and
            // offset builds can still read evicted cells.
            const bool deferred =
                can_defer &&
                (reuse || !diff.load_external_manifest || external_cold);
            action.defer_payload =
                deferred && std::none_of(ids.begin(), ids.end(), [&](auto id) {
                    if (diff.text_indexes_to_create.contains(id) ||
                        interim_fields.contains(id)) {
                        return true;
                    }
                    const auto parent =
                        GetStructNameForArrayField((*schema_snapshot)[id]);
                    if (!parent) {
                        return false;
                    }
                    const auto build =
                        diff.struct_offsets_to_build.find(*parent);
                    return build != diff.struct_offsets_to_build.end() &&
                           (!build->second.source ||
                            build->second.source->get() == id.get());
                });
            action.policy = {std::move(policy), lazy, reuse};
        }
    };
    const bool refresh = diff.load_external_manifest && diff.manifest_updated;
    prepare_policies(diff.column_groups_to_load, true, refresh);
    prepare_policies(diff.column_groups_to_replace, true, true);
    prepare_policies(diff.column_groups_to_lazyload, false, refresh);
    prepare_policies(diff.column_groups_to_lazyreplace, false, true);
    for (auto& fields : diff.interim_indexes_to_build) {
        std::erase_if(fields,
                      [&](auto id) { return !interim_fields.contains(id); });
    }
    std::erase_if(diff.interim_indexes_to_build,
                  [](const auto& fields) { return fields.empty(); });
}

void
ChunkedSegmentSealedImpl::StageLoadDiff(
    milvus::OpContext* op_ctx,
    SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer,
    milvus::monitor::SegmentLoadTiming* timing) {
    milvus::tracer::TraceContext trace_ctx;

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::Indexes);

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    // Reopen shares deletes by offset. External refresh matches immutable
    // fragments in the old segment's order; a change in PK or timestamp at
    // any offset requires a new physical segment, even at equal row count.
    const auto rows = committer.runtime()->row_count;
    if (segment_load_info.HasManifestPath() &&
        (rows != 0 || read_state_fork_) &&
        segment_load_info.GetNumOfRows() != rows) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "manifest reopen for segment {} cannot change row count from "
                  "{} to {}",
                  id_,
                  rows,
                  segment_load_info.GetNumOfRows());
    }

    // Prepare provenance before scheduling loads. The runtime is still private
    // and will publish together with this manifest and field layout.
    if (schema_snapshot->is_no_raw_data_mode()) {
        const auto current_published = CapturePublishedState();
        const bool can_reuse_source_location_map =
            !diff.manifest_updated && !diff.load_external_manifest &&
            committer.runtime()->source_location_map != nullptr &&
            current_published != nullptr &&
            current_published->load_info != nullptr &&
            current_published->load_info->GetManifestPath() ==
                segment_load_info.GetManifestPath() &&
            current_published->load_info->GetNumOfRows() ==
                segment_load_info.GetNumOfRows() &&
            current_published->fields != nullptr &&
            current_published->fields->is_no_raw_data_mode() &&
            current_published->fields->logical_schema().get_schema_version() ==
                schema_snapshot->logical_schema().get_schema_version();
        if (!can_reuse_source_location_map) {
            const auto groups = segment_load_info.GetColumnGroups();
            if (groups == nullptr) {
                ThrowInfo(
                    DataFormatBroken,
                    "no-raw-data segment {} has no manifest column groups",
                    id_);
            }
            committer.runtime()->source_location_map =
                std::make_shared<const SourceLocationMap>(
                    SourceLocationMap::Build(schema_snapshot->logical_schema(),
                                             *groups,
                                             segment_load_info.GetNumOfRows()));
        }
    } else {
        committer.runtime()->source_location_map.reset();
    }
    if (!diff.indexes_to_load.empty()) {
        LoadBatchIndexes(trace_ctx,
                         diff.indexes_to_load,
                         schema_snapshot,
                         op_ctx,
                         false,
                         committer);
    }

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.indexes_to_replace.empty()) {
        LoadBatchIndexes(trace_ctx,
                         diff.indexes_to_replace,
                         schema_snapshot,
                         op_ctx,
                         true,
                         committer);
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::ColumnGroups);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (diff.load_external_manifest) {
        LoadColumnGroups(segment_load_info,
                         schema_snapshot,
                         op_ctx,
                         /*is_replace=*/diff.manifest_updated,
                         committer,
                         diff);
    } else {
        if (diff.HasColumnGroupActions()) {
            const auto& storage_properties =
                milvus::storage::LoonFFIPropertiesSingleton::GetInstance();
            auto properties = storage_properties.GetProperties(
                {.talon_stage = milvus::storage::kTalonStageLoadOpen});
            auto column_groups = segment_load_info.GetColumnGroups();
            auto arrow_schema = schema_snapshot->ConvertToLoonArrowSchema(
                /*text_lob_as_binary=*/true);
            auto needed_columns = std::make_shared<std::vector<std::string>>();
            for (const auto& field_id : schema_snapshot->get_field_ids()) {
                needed_columns->push_back(std::to_string(field_id.get()));
            }
            auto reader = std::shared_ptr<milvus_storage::api::Reader>(
                milvus_storage::api::Reader::create(
                    column_groups, arrow_schema, needed_columns, properties)
                    .release());
            storage::SetManifestKeyRetriever(
                *reader, schema_snapshot->NeedsManifestKeyRetriever());
            committer.Commit(
                [reader = std::move(reader)](RuntimeResourceState& runtime,
                                             PublishedSegmentState&) mutable {
                    runtime.reader = std::move(reader);
                });

            const auto& column_groups_to_load = diff.column_groups_to_load;
            const auto& column_groups_to_lazyload =
                diff.column_groups_to_lazyload;
            const auto& column_groups_to_replace =
                diff.column_groups_to_replace;
            const auto& column_groups_to_lazyreplace =
                diff.column_groups_to_lazyreplace;
            const auto& local_formats = diff.column_group_formats;

            // The external overload times its entire operation, including
            // system-field synthesis. Internal loads time each batch here.
            using Groups = decltype(diff.column_groups_to_load);
            auto load_batch =
                [&](const Groups& eager, const Groups& lazy, bool replace) {
                    if (eager.empty() && lazy.empty()) {
                        return;
                    }
                    milvus::monitor::QueryStageTimer batch_timer(
                        milvus::monitor::QueryStage::LoadColumnGroupsBatch);
                    LoadColumnGroups(column_groups,
                                     properties,
                                     eager,
                                     lazy,
                                     local_formats,
                                     segment_load_info,
                                     schema_snapshot,
                                     op_ctx,
                                     replace,
                                     committer);
                };
            load_batch(column_groups_to_load, column_groups_to_lazyload, false);
            load_batch(column_groups_to_replace, {}, true);
            load_batch({}, column_groups_to_lazyreplace, true);
        }
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::TextLob);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (segment_load_info.HasManifestPath()) {
        InitTextLobPaths(
            segment_load_info.GetManifestPath(), schema_snapshot, committer);
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::FieldData);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.binlogs_to_load.empty()) {
        LoadBatchFieldData(trace_ctx,
                           diff.binlogs_to_load,
                           segment_load_info,
                           schema_snapshot,
                           op_ctx,
                           false,
                           committer,
                           diff.binlog_policies);
    }

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.binlogs_to_replace.empty()) {
        LoadBatchFieldData(trace_ctx,
                           diff.binlogs_to_replace,
                           segment_load_info,
                           schema_snapshot,
                           op_ctx,
                           true,
                           committer,
                           diff.binlog_policies);
    }

    if (!diff.struct_offsets_to_build.empty()) {
        std::unordered_set<FieldId> excluded_fields(
            diff.fields_to_fill_default.begin(),
            diff.fields_to_fill_default.end());
        excluded_fields.insert(diff.default_fields_to_mark_only.begin(),
                               diff.default_fields_to_mark_only.end());
        committer.Commit(
            [&](RuntimeResourceState& runtime, PublishedSegmentState&) {
                BuildStructElementOffsets(runtime,
                                          schema_snapshot,
                                          segment_load_info,
                                          diff.struct_offsets_to_build,
                                          op_ctx,
                                          diff.loaded_column_fields,
                                          excluded_fields);
            });
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::TextIndexes);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.text_indexes_to_load.empty()) {
        LoadBatchTextIndexes(op_ctx,
                             diff.text_indexes_to_load,
                             schema_snapshot,
                             segment_load_info,
                             committer);
        for (const auto& [field_id, _] : diff.text_indexes_to_load) {
            segment_load_info.ClearTextIndexCreated(field_id);
        }
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::JsonStats);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.json_stats_to_load.empty()) {
        LoadBatchJsonKeyIndexes(op_ctx,
                                diff.json_stats_to_load,
                                segment_load_info,
                                schema_snapshot,
                                committer);
    }
    if (!diff.json_stats_to_replace.empty()) {
        LoadBatchJsonKeyIndexes(op_ctx,
                                diff.json_stats_to_replace,
                                segment_load_info,
                                schema_snapshot,
                                committer);
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::DefaultFields);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.fields_to_fill_default.empty()) {
        FillDefaultValueFields(diff.fields_to_fill_default,
                               segment_load_info,
                               schema_snapshot,
                               committer,
                               diff.default_field_policies);
    }

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::CreateTextIndexes);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.text_indexes_to_create.empty()) {
        for (const auto& [field_id, build] : diff.text_indexes_to_create) {
            if (schema_snapshot->is_no_raw_data_mode() &&
                schema_snapshot->IsExternalDataField(field_id)) {
                ThrowInfo(DataFormatBroken,
                          "no-raw-data enable_match field {} requires a "
                          "persisted text index and cannot build from raw data",
                          field_id.get());
            }
            CreateTextIndexWithSchema(
                field_id, schema_snapshot, build, op_ctx, committer);
            RecordTextIndexCreated(segment_load_info, field_id);
            committer.Commit([&](RuntimeResourceState&,
                                 PublishedSegmentState& staged_state) {
                staged_state.load_info =
                    std::make_shared<const SegmentLoadInfo>(segment_load_info);
            });
        }
    }
}

namespace {
struct RequiredServingArtifact {
    IndexKey key;
    IndexKind kind;
    std::string type;
    CacheWarmupPolicy warmup_policy{
        CacheWarmupPolicy::CacheWarmupPolicy_Disable};
};

bool
IsSupportedNoRawDataVectorIndex(const std::string& type) {
    if (type.empty() || type == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR ||
        (type.size() >= 3 && type.compare(type.size() - 3, 3, "_CC") == 0)) {
        return false;
    }
    const auto& features =
        knowhere::IndexFactory::Instance().GetIndexFeatures();
    const auto it = features.find(type);
    if (it == features.end()) {
        return false;
    }
    return (it->second & knowhere::feature::NO_TRAIN) == 0;
}

std::vector<RequiredServingArtifact>
ValidateRequiredServingArtifactMetadata(const SegmentLoadInfo& load_info,
                                        const SealedFieldLayout& fields) {
    std::vector<RequiredServingArtifact> required;
    if (!fields.is_no_raw_data_mode()) {
        return required;
    }
    for (auto field : fields.logical_schema().get_field_ids()) {
        if (!IsVectorDataType(fields.logical_schema()[field].get_data_type())) {
            continue;
        }
        const auto& selected = load_info.GetRequiredANNIndexes(field);
        if (selected.empty()) {
            ThrowInfo(DataFormatBroken,
                      "no-raw-data vector field {} requires a persisted ANN "
                      "index",
                      field.get());
        }
        if (selected.size() > 1) {
            ThrowInfo(DataFormatBroken,
                      "no-raw-data field {} requires at most one persisted ANN "
                      "index",
                      field.get());
        }
        const auto& expected = selected.front();
        if (!IsSupportedNoRawDataVectorIndex(expected.type)) {
            ThrowInfo(DataFormatBroken,
                      "unsupported persisted ANN index type {} for field {}",
                      expected.type,
                      field.get());
        }
        const auto warmup = ResolveIndexWarmupPolicy(
            expected.index_warmup_policy, /*is_vector=*/true, fields, field);
        required.push_back(
            {{field, IndexIdentity::PreBuiltIndex(expected.index_id)},
             IndexKind::Vector,
             expected.type,
             getCacheWarmupPolicy(warmup,
                                  /*is_vector=*/true,
                                  /*is_index=*/true)});
    }
    if (auto ttl_field = fields.logical_schema().get_ttl_field_id();
        ttl_field.has_value() && fields.IsExternalDataField(*ttl_field)) {
        const auto& ttl_indexes = load_info.GetRequiredTTLIndexes(*ttl_field);
        const auto before = required.size();
        for (const auto& expected : ttl_indexes) {
            if (expected.type == index::ASCENDING_SORT) {
                const auto warmup =
                    ResolveIndexWarmupPolicy(expected.index_warmup_policy,
                                             /*is_vector=*/false,
                                             fields,
                                             *ttl_field);
                required.push_back(
                    {{*ttl_field,
                      IndexIdentity::PreBuiltIndex(expected.index_id)},
                     IndexKind::Scalar,
                     index::families::kSort,
                     getCacheWarmupPolicy(warmup,
                                          /*is_vector=*/false,
                                          /*is_index=*/true)});
            }
        }
        if (required.size() == before) {
            ThrowInfo(DataFormatBroken,
                      "no-raw-data ttl_field {} requires a persisted STL_SORT "
                      "scalar index",
                      ttl_field->get());
        }
    }
    for (auto field : fields.logical_schema().get_field_ids()) {
        if (!load_info.HasFieldInSchema(field) ||
            !fields.RequiresPersistedTextIndex(field)) {
            continue;
        }
        const auto* text_stats = load_info.GetTextStatsLog(field.get());
        if (text_stats == nullptr || text_stats->files_size() == 0) {
            ThrowInfo(DataFormatBroken,
                      "no-raw-data enable_match field {} requires a persisted "
                      "text index",
                      field.get());
        }
        std::string text_warmup;
        if (auto [has_warmup, policy] = fields.WarmupPolicy(
                field, /*is_vector=*/false, /*is_index=*/false);
            has_warmup) {
            text_warmup = std::move(policy);
        }
        required.push_back(
            {{field, IndexIdentity::PreBuiltIndex(text_stats->buildid())},
             IndexKind::Text,
             index::families::kText,
             getCacheWarmupPolicy(text_warmup,
                                  /*is_vector=*/false,
                                  /*is_index=*/true)});
    }
    return required;
}

void
ValidateRequiredServingArtifacts(
    milvus::OpContext* op_ctx,
    int64_t segment_id,
    const std::vector<RequiredServingArtifact>& required,
    const IndexInventory& indexes) {
    for (const auto& artifact : required) {
        const auto& key = artifact.key;
        const auto& type = artifact.type;
        CheckCancellation(
            op_ctx, segment_id, "validate required serving artifact");
        const auto entry = indexes.FindEntry(key);
        if (!entry) {
            ThrowInfo(FieldNotLoaded,
                      "persisted {} index is not ready for field {}",
                      type,
                      key.field_id.get());
        }
        if (entry->registration().kind != artifact.kind) {
            ThrowInfo(
                DataFormatBroken,
                "persisted {} index registration kind mismatch for field {}",
                type,
                key.field_id.get());
        }
        entry->RequireServingArtifact(type);
        // Respect warmup policy: only synchronously prefetch/pin serving
        // artifacts before publication when the effective warmup policy is
        // Sync. For Disable/Async, keep slots cold/non-blocking during Load
        // and Reopen; IndexInventory::CreateIndexReader validates lazily on
        // first reader open.
        if (artifact.warmup_policy !=
            CacheWarmupPolicy::CacheWarmupPolicy_Sync) {
            continue;
        }
        if (entry->IsServingArtifactValidated()) {
            continue;
        }
        auto reader = indexes.CreateIndexReader(op_ctx, key);
        if (!reader) {
            ThrowInfo(FieldNotLoaded,
                      "persisted {} index has no reader for field {}",
                      type,
                      key.field_id.get());
        }
        CheckCancellation(
            op_ctx, segment_id, "validate required serving artifact");
    }
}
}  // namespace

void
ChunkedSegmentSealedImpl::ExecuteLoadDiff(
    milvus::OpContext* op_ctx,
    SegmentLoadInfo& load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& fields,
    StagedStateCommitter& committer,
    milvus::monitor::SegmentLoadTiming* timing) {
    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::Indexes);
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    const auto required =
        ValidateRequiredServingArtifactMetadata(load_info, *fields);
    StageLoadDiff(op_ctx, load_info, diff, fields, committer, timing);
    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::Finalize);
    FinalizeLoadDiff(op_ctx, load_info, diff, fields, committer);
    ValidateRequiredServingArtifacts(
        op_ctx, id_, required, committer.runtime()->indexes);
}

void
ChunkedSegmentSealedImpl::DropIndex(const IndexKey& key,
                                    const SealedFieldLayoutPtr& schema_snapshot,
                                    RuntimeResourceState& runtime,
                                    PublishedSegmentState& staged_state,
                                    StagedStateCommitter& committer) {
    const auto field_id = key.field_id;
    auto retired = runtime.indexes.Drop(key);
    if (retired == nullptr) {
        return;
    }
    const bool is_vector = retired->registration().kind == IndexKind::Vector;
    committer.RetireCacheIndexingLocked(std::move(retired));

    if (is_vector) {
        runtime.vec_binlog_config.erase(field_id);
        DropIndexFromState(staged_state, field_id);
        return;
    }

    if (!field_exists_in_schema(schema_snapshot, field_id)) {
        // The field is being removed from the schema: every indexID of it lands in
        // indexes_to_drop and this runs once per index against a layout that no
        // longer knows the field. Finish the field-level cleanup instead of
        // indexing into it (which asserts).
        DropIndexFromState(staged_state, field_id);
        return;
    }

    if (schema_snapshot->operator[](field_id).get_data_type() ==
        DataType::JSON) {
        // A JSON field's readiness bit belongs to an NGRAM entry only, so it -- and
        // the raw-data flag with it -- has to be re-derived from what the field
        // still carries.
        SyncJsonIndexState(staged_state, runtime, field_id);
        return;
    }

    if (!has_scalar_index(runtime.indexes, field_id)) {
        // The field's last index is gone: run the field-level cleanup.
        DropIndexFromState(staged_state, field_id);
    }
}

void
ChunkedSegmentSealedImpl::FinalizeLoadDiff(
    milvus::OpContext* op_ctx,
    SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer) {
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.indexes_to_drop.empty()) {
        for (const auto& [field_id, index_ids] : diff.indexes_to_drop) {
            for (auto index_id : index_ids) {
                committer.Commit([&, field_id = field_id, index_id = index_id](
                                     RuntimeResourceState& runtime,
                                     PublishedSegmentState& staged_state) {
                    DropIndex(IndexKey{field_id,
                                       IndexIdentity::PreBuiltIndex(index_id)},
                              schema_snapshot,
                              runtime,
                              staged_state,
                              committer);
                });
            }
        }
    }

    // Retire old column bindings before installing planned interim indexes.
    if (!diff.interim_indexes_to_retire.empty()) {
        committer.Commit([&](RuntimeResourceState& runtime,
                             PublishedSegmentState& staged_state) {
            for (const auto field_id : diff.interim_indexes_to_retire) {
                if (!runtime.vec_binlog_config.contains(field_id)) {
                    continue;
                }
                committer.RetireInterimVectorIndexingLocked(field_id);
                clear_bit_if_present(
                    staged_state.published_binlog_index_ready_bitset, field_id);
                // Keep raw-data flags when a persisted vector index is (or is
                // being) installed for the field; otherwise the flags would
                // describe the retired interim index.
                if (!get_bit_if_present(
                        staged_state.published_index_ready_bitset, field_id)) {
                    ClearPublishedIndexRawDataInState(staged_state, field_id);
                    ClearIndexRawDataInState(staged_state, field_id);
                }
            }
        });
    }

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.json_stats_to_drop.empty()) {
        for (auto field_id : diff.json_stats_to_drop) {
            LOG_INFO("drop json key stats, segment:{}, field:{}",
                     id_,
                     field_id.get());
            committer.Commit([field_id](RuntimeResourceState& runtime,
                                        PublishedSegmentState&) {
                runtime.json_stats.erase(field_id);
            });
        }
    }

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    for (const auto* fields :
         {&diff.fields_to_fill_default, &diff.default_fields_to_mark_only}) {
        for (const auto field : *fields) {
            segment_load_info.SetFieldFilledWithDefault(field);
        }
    }

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::ApplyLoadDiff()");
    if (!diff.field_data_to_drop.empty()) {
        for (auto field_id : diff.field_data_to_drop) {
            committer.Commit([&](RuntimeResourceState& runtime,
                                 PublishedSegmentState& staged_state) {
                bool drop_binlog_index = get_bit_if_present(
                    staged_state.binlog_index_bitset, field_id);
                DropFieldData(field_id, schema_snapshot, &runtime);
                if (drop_binlog_index) {
                    committer.StageVectorIndexDropLocked(field_id);
                }
                DropFieldFromState(staged_state, field_id);
            });
        }
    }
    committer.Commit([&](RuntimeResourceState& runtime,
                         PublishedSegmentState& staged_state) {
        for (const auto field_id : diff.schema_fields_to_drop) {
            DropFieldData(field_id, schema_snapshot, &runtime);
            DropFieldFromState(staged_state, field_id);
        }
        for (const auto& key : diff.schema_text_indexes_to_drop) {
            committer.RetireCacheIndexingLocked(runtime.indexes.Drop(key));
        }
    });
    BuildInterimIndexes(
        diff.interim_indexes_to_build, schema_snapshot, op_ctx, committer);
}

void
ChunkedSegmentSealedImpl::Reopen(SchemaPtr schema) {
    if (schema) {
        Reopen(std::make_shared<const SealedFieldLayout>(
            schema,
            LoadScope::FromLegacySchema(*schema),
            CaptureFieldLayout()->index_meta()));
    }
}

void
ChunkedSegmentSealedImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& info,
    SchemaPtr schema) {
    Reopen(op_ctx,
           info,
           schema ? std::make_shared<const SealedFieldLayout>(
                        schema,
                        LoadScope::FromLegacySchema(*schema),
                        CaptureFieldLayout()->index_meta())
                  : SealedFieldLayoutPtr{});
}

void
ChunkedSegmentSealedImpl::Reopen(SealedFieldLayoutPtr sch) {
    milvus::OpContext op_ctx;
    Reopen(&op_ctx, std::move(sch));
}

void
ChunkedSegmentSealedImpl::Reopen(milvus::OpContext* op_ctx,
                                 SealedFieldLayoutPtr sch) {
    if (!sch) {
        return;
    }

    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    ReopenSchemaLocked(op_ctx, std::move(sch), PublishMode::Drain);
}

void
ChunkedSegmentSealedImpl::ReopenSchemaLocked(milvus::OpContext* op_ctx,
                                             SealedFieldLayoutPtr sch,
                                             PublishMode publish_mode) {
    if (!sch) {
        return;
    }

    auto current = CapturePublishedState();
    auto current_schema = current->fields;
    if (sch == current_schema) {
        return;
    }
    if (!read_state_fork_ &&
        sch->get_schema_version() < current_schema->get_schema_version()) {
        ThrowInfo(kCollectionSchemaVersionNotReady,
                  "stale schema-only reopen segment {}",
                  id_);
    }

    SegmentLoadInfo current_mutable(*current->load_info);
    SegmentLoadInfo new_local(*current->load_info);
    sch = new_local.BindManifestFields(sch);
    new_local.ReplaceSchemaForReopen(sch);

    const auto existing = LoadDiffInputState::Capture(current.get());
    auto diff = current_mutable.ComputeDiffFromState(new_local, sch, existing);
    new_local.SetFieldsFilledWithDefault(
        current_mutable.GetDefaultFilledFieldsForNewInfo(new_local));
    // Populate manifest cache before publishing; readers do not take
    // reopen_mutex_.
    if (new_local.HasManifestPath() && sch->is_external_collection()) {
        CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::Reopen()");
        (void)new_local.LoadPlanningMetadata();
    }
    LOG_INFO(
        "Schema-only reopen segment {} with diff {}", id_, diff.ToString());

    auto next_runtime = CloneMutableRuntimeResourceState();
    InvalidateStaleStructElementOffsets(current_schema, sch, *next_runtime);
    auto staged = ClonePublishedState(current);
    staged->fields = sch;
    staged->load_info = std::make_shared<const SegmentLoadInfo>(new_local);
    staged->runtime = ToConstRuntimeState(next_runtime);
    staged->commit_ts = current->commit_ts;
    NormalizePublishedState(*staged);
    PrepareLoadActions(new_local, diff, sch, existing, current.get(), op_ctx);
    StagedStateCommitter committer(
        *this, current, next_runtime.get(), staged.get(), diff.pk_index_warmup);
    ExecuteLoadDiff(op_ctx, new_local, diff, sch, committer);
    new_local.CompactRuntimeInfoForManifest();
    auto published = std::make_shared<const SegmentLoadInfo>(new_local);
    auto delta = MakeStateDelta(sch,
                                published,
                                ToConstRuntimeState(std::move(next_runtime)),
                                current->commit_ts);
    delta.published_index_ready_bitset =
        staged->published_index_ready_bitset.clone();
    delta.published_binlog_index_ready_bitset =
        staged->published_binlog_index_ready_bitset.clone();
    delta.published_index_has_raw_data = staged->published_index_has_raw_data;
    committer.Publish(delta, op_ctx, publish_mode);

    LOG_INFO("Schema-only reopen segment {} done", id_);
}

void
ChunkedSegmentSealedImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info) {
    Reopen(op_ctx, new_load_info, SealedFieldLayoutPtr{});
}

void
ChunkedSegmentSealedImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
    SealedFieldLayoutPtr new_schema) {
    Reopen(op_ctx, new_load_info, std::move(new_schema), {});
}

void
ChunkedSegmentSealedImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
    SealedFieldLayoutPtr new_schema,
    ManifestFieldMetadata metadata) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);

    auto current = CapturePublishedState();
    auto current_schema = current->fields;
    if (!read_state_fork_ && new_schema &&
        new_schema->get_schema_version() <
            current_schema->get_schema_version()) {
        ThrowInfo(kCollectionSchemaVersionNotReady,
                  "stale reopen segment {}, current schema version {}, "
                  "incoming schema version {}",
                  id_,
                  current_schema->get_schema_version(),
                  new_schema->get_schema_version());
    }

    const bool has_schema_update = new_schema != nullptr;
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::Reopen()");
    auto [new_local, target_schema] = SegmentLoadInfo::PrepareForLoad(
        new_load_info,
        has_schema_update ? std::move(new_schema) : current_schema,
        *current->load_info,
        read_state_fork_,
        std::move(metadata));
    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::Reopen()");
    SegmentLoadInfo current_mutable(*current->load_info);
    current_mutable.ResolveLegacyBinlogChildFields(current_schema, nullptr);
    new_local.ResolveLegacyBinlogChildFields(target_schema, &current_mutable);
    for (auto fid : current->load_info->GetCreatedTextIndexes()) {
        if (field_exists_in_schema(target_schema, fid)) {
            new_local.SetTextIndexCreated(fid);
        }
    }

    const auto existing = LoadDiffInputState::Capture(current.get());
    auto diff = current_mutable.ComputeDiffFromState(
        new_local, target_schema, existing);
    new_local.SetFieldsFilledWithDefault(
        current_mutable.GetDefaultFilledFieldsForNewInfo(new_local));
    // Populate manifest cache before publishing; readers do not take
    // reopen_mutex_.
    if (new_local.HasManifestPath() &&
        target_schema->is_external_collection()) {
        CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::Reopen()");
        (void)new_local.LoadPlanningMetadata();
    }
    LOG_INFO("Reopen segment {} with diff {}", id_, diff.ToString());

    auto next_runtime = CloneMutableRuntimeResourceState();
    if (has_schema_update) {
        InvalidateStaleStructElementOffsets(
            current_schema, target_schema, *next_runtime);
    }
    auto staged = ClonePublishedState(current);
    staged->fields = target_schema;
    staged->load_info = std::make_shared<const SegmentLoadInfo>(new_local);
    staged->runtime = ToConstRuntimeState(next_runtime);
    staged->commit_ts = current->commit_ts;
    NormalizePublishedState(*staged);
    PrepareLoadActions(
        new_local, diff, target_schema, existing, current.get(), op_ctx);
    StagedStateCommitter committer(
        *this, current, next_runtime.get(), staged.get(), diff.pk_index_warmup);
    ExecuteLoadDiff(op_ctx, new_local, diff, target_schema, committer);
    new_local.CompactRuntimeInfoForManifest();
    auto published = std::make_shared<const SegmentLoadInfo>(new_local);
    auto delta = MakeStateDelta(target_schema,
                                published,
                                ToConstRuntimeState(std::move(next_runtime)),
                                current->commit_ts);
    delta.published_index_ready_bitset =
        staged->published_index_ready_bitset.clone();
    delta.published_binlog_index_ready_bitset =
        staged->published_binlog_index_ready_bitset.clone();
    delta.published_index_has_raw_data = staged->published_index_has_raw_data;
    committer.Publish(delta, op_ctx);

    LOG_INFO("Reopen segment {} done", id_);
}

std::unique_ptr<ChunkedSegmentSealedImpl::PreparedLoadPlan>
ChunkedSegmentSealedImpl::PrepareLoadPlan(
    milvus::OpContext* op_ctx,
    const proto::segcore::SegmentLoadInfo* target,
    SealedFieldLayoutPtr fields,
    ManifestFieldMetadata metadata) {
    AssertInfo(target == nullptr || target->segmentid() == id_,
               "load plan target belongs to another segment");
    // Copy only metadata/readiness under the lock. Admission must not keep the
    // published runtime alive, nor hold an update lock during metadata I/O.
    std::weak_ptr<const PublishedSegmentState> base;
    std::shared_ptr<const SegmentLoadInfo> current_info;
    SealedFieldLayoutPtr current_fields;
    LoadDiffInputState existing;
    {
        std::lock_guard<std::mutex> guard(reopen_mutex_);
        const auto current = CapturePublishedState();
        base = current;
        current_info = current->load_info;
        current_fields = current->fields;
        existing = LoadDiffInputState::Capture(current.get());
    }
    CheckCancellation(op_ctx, id_, "PrepareLoadPlan");
    if (!read_state_fork_ && fields &&
        fields->get_schema_version() < current_fields->get_schema_version()) {
        ThrowInfo(kCollectionSchemaVersionNotReady,
                  "stale load plan schema for segment {}",
                  id_);
    }
    auto [next, layout] = SegmentLoadInfo::PrepareForLoad(
        target ? *target : current_info->GetProto(),
        fields ? std::move(fields) : current_fields,
        *current_info,
        read_state_fork_,
        std::move(metadata));
    std::optional<SegmentLoadInfo> previous;
    if (target) {
        previous.emplace(*current_info);
        previous->ResolveLegacyBinlogChildFields(current_fields, nullptr);
    }
    next.ResolveLegacyBinlogChildFields(layout,
                                        previous ? &*previous : nullptr);
    for (auto fid : current_info->GetCreatedTextIndexes()) {
        if (field_exists_in_schema(layout, fid)) {
            next.SetTextIndexCreated(fid);
        }
    }
    if (!target) {
        next.SetFieldsFilledWithDefault(
            current_info->GetFieldsFilledWithDefault());
    }
    if (layout->is_no_raw_data_mode() && !next.HasManifestPath()) {
        ThrowInfo(
            DataFormatBroken, "no-raw-data segment {} has no manifest", id_);
    }
    auto diff = target ? previous->ComputeDiffFromState(next, layout, existing)
                       : next.GetLoadDiffFromState(layout, existing);
    if (target) {
        next.SetFieldsFilledWithDefault(
            previous->GetDefaultFilledFieldsForNewInfo(next));
    }
    // Make manifest I/O explicit during planning, including external layouts.
    next.LoadPlanningMetadata();
    PrepareLoadActions(next, diff, layout, existing, base.lock().get(), op_ctx);
    CheckCancellation(op_ctx, id_, "PrepareLoadPlan");
    return std::make_unique<PreparedLoadPlan>(this,
                                              std::move(base),
                                              std::move(next),
                                              std::move(layout),
                                              std::move(diff));
}

bool
ChunkedSegmentSealedImpl::ExecuteLoadPlan(milvus::OpContext* op_ctx,
                                          PreparedLoadPlan& plan) {
    milvus::monitor::SegmentLoadTiming timing;
    std::lock_guard<std::mutex> guard(reopen_mutex_);
    milvus::monitor::SegmentLoadTiming::SwitchTo(
        &timing, milvus::monitor::SegmentLoadPhase::Prepare);
    AssertInfo(plan.owner == this, "load plan belongs to another segment");
    {
        std::lock_guard lock(plan.action_mutex);
        AssertInfo(!plan.consumed, "load plan has already been consumed");
        plan.consumed = true;
    }
    CheckCancellation(op_ctx, id_, "ExecuteLoadPlan");
    const auto current = CapturePublishedState();
    if (plan.base.lock() != current) {
        timing.End(true);
        return false;
    }
    ApplyLoadDiff(op_ctx, plan.load_info, plan.diff, plan.fields, &timing);
    return true;
}

void
ChunkedSegmentSealedImpl::ApplyLoadDiff(
    milvus::OpContext* op_ctx,
    SegmentLoadInfo& segment_load_info,
    LoadDiff& diff,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::monitor::SegmentLoadTiming* timing) {
    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::CloneState);
    auto current = CapturePublishedState();
    auto next_runtime = CloneMutableRuntimeResourceState();
    InvalidateStaleStructElementOffsets(
        current->fields, schema_snapshot, *next_runtime);
    auto staged = ClonePublishedState(current);
    staged->fields = schema_snapshot;
    staged->load_info =
        std::make_shared<const SegmentLoadInfo>(segment_load_info);
    staged->runtime = ToConstRuntimeState(next_runtime);
    staged->commit_ts = current->commit_ts;
    NormalizePublishedState(*staged);
    StagedStateCommitter committer(
        *this, current, next_runtime.get(), staged.get(), diff.pk_index_warmup);
    ExecuteLoadDiff(
        op_ctx, segment_load_info, diff, schema_snapshot, committer, timing);
    milvus::monitor::SegmentLoadTiming::SwitchTo(
        timing, milvus::monitor::SegmentLoadPhase::Publish);
    segment_load_info.CompactRuntimeInfoForManifest();
    auto published = std::make_shared<const SegmentLoadInfo>(segment_load_info);
    auto delta = MakeStateDelta(schema_snapshot,
                                published,
                                ToConstRuntimeState(std::move(next_runtime)),
                                current->commit_ts);
    delta.published_index_ready_bitset =
        staged->published_index_ready_bitset.clone();
    delta.published_binlog_index_ready_bitset =
        staged->published_binlog_index_ready_bitset.clone();
    delta.published_index_has_raw_data = staged->published_index_has_raw_data;
    committer.Publish(delta, op_ctx);
}

void
ChunkedSegmentSealedImpl::fill_empty_field(
    const FieldMeta& field_meta,
    const SealedFieldLayoutPtr& schema_snapshot,
    const SegmentLoadInfo& segment_load_info,
    RuntimeResourceState& runtime,
    const FieldLoadPolicy& policy) {
    auto field_id = field_meta.get_id();
    auto data_type = field_meta.get_data_type();
    LOG_INFO(
        "start fill empty field {} (data type {}) for sealed segment "
        "{}",
        data_type,
        field_id.get(),
        id_);
    const bool use_mmap = policy.enable_mmap;
    const auto& mmap_dir_path = policy.mmap_dir_path;
    const auto writeback_mode = policy.mmap_writeback
                                    ? MmapChunkWritebackMode::FdatasyncOnFinish
                                    : MmapChunkWritebackMode::Disabled;
    int64_t size = runtime.row_count;
    AssertInfo(size > 0, "Chunked Sealed segment must have more than 0 row");
    auto field_data_info = FieldDataInfo(field_id.get(),
                                         size,
                                         mmap_dir_path,
                                         false,
                                         segment_load_info.GetInsertChannel());

    const auto& warmup_policy = policy.warmup_policy;
    std::shared_ptr<const IStructElementOffsets> struct_offsets;
    if (auto name = field_meta.is_element_nullable()
                        ? GetStructNameForArrayField(field_meta)
                        : std::nullopt) {
        auto it = runtime.struct_to_element_offsets.find(*name);
        if (it != runtime.struct_to_element_offsets.end()) {
            AssertInfo(it->second != nullptr,
                       "struct element offsets for struct {} must be built "
                       "before filling sub-field {}",
                       *name,
                       field_id.get());
            struct_offsets = it->second;
        } else {
            CheckStructProviderNotDropped(
                *schema_snapshot, segment_load_info, *name, id_);
            auto zeros = StructElementOffsetsSealed::BuildAllZeros(
                size, !field_meta.is_nullable());
            runtime.struct_to_element_offsets[*name] = zeros;
            struct_offsets = zeros;
        }
    }
    std::unique_ptr<cachinglayer::Translator<milvus::Chunk>> translator =
        std::make_unique<storagev1translator::DefaultValueChunkTranslator>(
            get_segment_id(),
            field_meta,
            field_data_info,
            use_mmap,
            policy.mmap_populate,
            warmup_policy,
            writeback_mode,
            struct_offsets);
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot(
        std::move(translator), nullptr);
    auto column = MakeChunkedColumnBase(data_type, std::move(slot), field_meta);

    runtime.fields.emplace(field_id, column);
    if (use_mmap) {
        runtime.mmap_field_ids.insert(field_id);
    } else {
        runtime.mmap_field_ids.erase(field_id);
    }
    LOG_INFO(
        "fill empty field {} (data type {}) for growing segment {} "
        "done",
        field_meta.get_data_type(),
        field_id.get(),
        id_);
}

void
ChunkedSegmentSealedImpl::RegisterStructElementOffsetsForField(
    const FieldMeta& field_meta,
    RuntimeResourceState& runtime,
    bool is_replace) {
    auto struct_name = GetStructNameForArrayField(field_meta);
    if (!struct_name.has_value()) {
        return;
    }
    auto& entry = runtime.struct_to_element_offsets[*struct_name];
    if (is_replace && entry) {
        auto previous = std::move(entry);
        // Invalidate only the staged generation. Old snapshots retain the
        // already-built immutable mapping until their queries finish.
        for (auto& [field_id, alias] : runtime.struct_element_offsets_map) {
            if (alias == previous) {
                alias.reset();
            }
        }
    }
    runtime.struct_element_offsets_map[field_meta.get_id()] = entry;
}

void
ChunkedSegmentSealedImpl::EnsureStructElementOffsetsForField(
    const FieldMeta& field_meta,
    int64_t row_count,
    RuntimeResourceState& runtime) {
    auto struct_name = GetStructNameForArrayField(field_meta);
    if (!struct_name.has_value()) {
        return;
    }

    auto it = runtime.struct_to_element_offsets.find(*struct_name);
    if (it == runtime.struct_to_element_offsets.end()) {
        auto struct_element_offsets = StructElementOffsetsSealed::BuildAllZeros(
            row_count, !field_meta.is_nullable());
        it = runtime.struct_to_element_offsets
                 .emplace(*struct_name, std::move(struct_element_offsets))
                 .first;
    }

    runtime.struct_element_offsets_map[field_meta.get_id()] = it->second;
}

void
ChunkedSegmentSealedImpl::FillDefaultValueFields(
    const std::vector<FieldId>& field_ids,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    RuntimeResourceState* runtime,
    PublishedSegmentState* staged_state) {
    auto snapshot = CapturePublishedState();
    const auto& visible_state =
        staged_state != nullptr ? *staged_state : *snapshot;
    RuntimeResourceState* target_runtime = runtime;
    std::shared_ptr<RuntimeResourceState> owned_runtime;
    if (target_runtime == nullptr) {
        owned_runtime = CloneMutableRuntimeResourceState();
        target_runtime = owned_runtime.get();
    }

    std::unordered_set<FieldId> fields_to_fill(field_ids.begin(),
                                               field_ids.end());
    const auto builds = PlanStructOffsets(
        schema_snapshot,
        [&](FieldId id) { return fields_to_fill.contains(id); },
        [&](const std::string& name) {
            return target_runtime->struct_to_element_offsets.contains(name);
        });
    BuildStructElementOffsets(*target_runtime,
                              schema_snapshot,
                              segment_load_info,
                              builds,
                              nullptr,
                              {},
                              fields_to_fill);

    // TODO(plan): Filter default fills using target readiness and index capabilities before execution.
    std::vector<FieldId> filled_fields;
    for (const auto& field_id : field_ids) {
        if (get_bit_if_present(visible_state.field_data_ready_bitset,
                               field_id)) {
            continue;
        }
        if (get_bit_if_present(visible_state.index_ready_bitset, field_id) &&
            HasIndexRawDataFromState(visible_state, field_id)) {
            continue;
        }
        if (schema_snapshot->is_function_output(field_id)) {
            continue;
        }
        const auto& field_meta = schema_snapshot->operator[](field_id);
        const auto policy = PrepareFieldLoadPolicy(
            {field_id},
            segment_load_info,
            schema_snapshot,
            storage::MmapManager::GetInstance().GetMmapConfig(),
            false);
        fill_empty_field(field_meta,
                         schema_snapshot,
                         segment_load_info,
                         *target_runtime,
                         policy);
        EnsureStructElementOffsetsForField(
            field_meta, target_runtime->row_count, *target_runtime);
        filled_fields.push_back(field_id);
    }

    if (filled_fields.empty()) {
        return;
    }

    if (owned_runtime != nullptr) {
        auto published_runtime = ToConstRuntimeState(std::move(owned_runtime));
        MutatePublishedStateLocked([&](PublishedSegmentState& state) {
            state.runtime = published_runtime;
            for (const auto& field_id : filled_fields) {
                set_bit(state.field_data_ready_bitset, field_id, true);
            }
        });
    }
}

void
ChunkedSegmentSealedImpl::FillDefaultValueFields(
    const std::vector<FieldId>& field_ids) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto snapshot = CapturePublishedState();
    FillDefaultValueFields(
        field_ids, *snapshot->load_info, snapshot->fields, nullptr);
}

void
ChunkedSegmentSealedImpl::FillDefaultValueFields(
    const std::vector<FieldId>& field_ids,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer,
    const DefaultFieldLoadPolicies& policies) {
    std::vector<std::pair<FieldMeta, std::shared_ptr<ColumnInterface>>>
        fields_to_commit;
    fields_to_commit.reserve(field_ids.size());
    for (const auto field_id : field_ids) {
        const auto& field_meta = schema_snapshot->operator[](field_id);
        auto data_type = field_meta.get_data_type();
        LOG_INFO(
            "start fill empty field {} (data type {}) for sealed segment "
            "{}",
            data_type,
            field_id.get(),
            id_);
        const auto& policy = policies.at(field_id);
        const bool use_mmap = policy.enable_mmap;
        const auto& mmap_dir_path = policy.mmap_dir_path;
        const auto writeback_mode =
            policy.mmap_writeback ? MmapChunkWritebackMode::FdatasyncOnFinish
                                  : MmapChunkWritebackMode::Disabled;
        int64_t size = committer.runtime()->row_count;
        AssertInfo(size > 0,
                   "Chunked Sealed segment must have more than 0 row");
        auto field_data_info =
            FieldDataInfo(field_id.get(),
                          size,
                          mmap_dir_path,
                          false,
                          segment_load_info.GetInsertChannel());

        const auto& warmup_policy = policy.warmup_policy;
        std::shared_ptr<const IStructElementOffsets> struct_offsets;
        if (auto name = field_meta.is_element_nullable()
                            ? GetStructNameForArrayField(field_meta)
                            : std::nullopt) {
            auto it =
                committer.runtime()->struct_to_element_offsets.find(*name);
            if (it != committer.runtime()->struct_to_element_offsets.end()) {
                AssertInfo(it->second != nullptr,
                           "struct element offsets for struct {} must be "
                           "built before filling sub-field {}",
                           *name,
                           field_id.get());
                struct_offsets = it->second;
            } else {
                CheckStructProviderNotDropped(
                    *schema_snapshot, segment_load_info, *name, id_);
                auto zeros = StructElementOffsetsSealed::BuildAllZeros(
                    size, !field_meta.is_nullable());
                committer.runtime()->struct_to_element_offsets[*name] = zeros;
                struct_offsets = zeros;
            }
        }
        std::unique_ptr<cachinglayer::Translator<milvus::Chunk>> translator =
            std::make_unique<storagev1translator::DefaultValueChunkTranslator>(
                get_segment_id(),
                field_meta,
                field_data_info,
                use_mmap,
                policy.mmap_populate,
                warmup_policy,
                writeback_mode,
                struct_offsets);
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot(
            std::move(translator), nullptr);
        auto column =
            MakeChunkedColumnBase(data_type, std::move(slot), field_meta);
        fields_to_commit.emplace_back(field_meta, std::move(column));
    }

    if (fields_to_commit.empty()) {
        return;
    }

    committer.Commit(
        [&](RuntimeResourceState& runtime, PublishedSegmentState&) {
            for (auto& [field_meta, column] : fields_to_commit) {
                auto field_id = field_meta.get_id();
                runtime.fields.emplace(field_id, std::move(column));
                const bool use_mmap = policies.at(field_id).enable_mmap;
                if (use_mmap) {
                    runtime.mmap_field_ids.insert(field_id);
                } else {
                    runtime.mmap_field_ids.erase(field_id);
                }
                EnsureStructElementOffsetsForField(
                    field_meta, runtime.row_count, runtime);
                LOG_INFO(
                    "fill empty field {} (data type {}) for growing segment {} "
                    "done",
                    field_meta.get_data_type(),
                    field_id.get(),
                    id_);
            }
        });
}

std::shared_ptr<milvus::exec::SimpleGeometryCache>
ChunkedSegmentSealedImpl::BuildGeometryCacheDetached(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const std::shared_ptr<ColumnInterface>& column) {
    try {
        // Build into a DETACHED cache -- deliberately NOT the live one from
        // the manager. A load can be a REPLACE on this same object (a
        // default-filled column later replaced by the real one:
        // is_replace_field = was_default_filled || files_changed), where the
        // contents genuinely change, and segment_instance_uid() is unchanged
        // for an in-place reopen. Writing through the live cache would let
        // concurrent queries observe a half-replaced mixture -- overwritten
        // rows evaluated against not-yet-published geometry, untouched rows
        // read as gaps and judged non-matching -- and a throw partway would
        // strand that contaminated cache in the manager map forever, since
        // caches are only ever built at load time. The caller stages this one
        // beside the replacement column in the next published runtime state.
        auto geometry_cache =
            std::make_shared<milvus::exec::SimpleGeometryCache>();

        // Rows are written at their absolute segment offsets (see
        // SimpleGeometryCache::AppendDataAt).
        auto cursor = column->Scan(
            op_ctx,
            ScanOptions::ForData(
                0, TargetType::StringView, ScanPinPolicy::CursorOwned));
        AssertInfo(cursor != nullptr, "geometry column scan is unsupported");
        const auto num_rows = column->NumRows();
        size_t absolute_offset = 0;
        ScanBatch batch;
        while (cursor->Next(num_rows - absolute_offset,
                            ScanReadMode::DataAndValidity,
                            &batch)) {
            AssertInfo(batch.row_id_start == absolute_offset &&
                           batch.size > 0 &&
                           batch.size <= num_rows - absolute_offset,
                       "invalid geometry scan batch at row {} for field {}",
                       absolute_offset,
                       field_id.get());
            const auto* string_views = batch.values.data_as<std::string_view>();
            for (int64_t i = 0; i < batch.size; ++i, ++absolute_offset) {
                if (!batch.validity || batch.validity[i]) {
                    // Valid geometry data
                    const auto& wkb_data = string_views[i];
                    geometry_cache->AppendDataAt(
                        absolute_offset, wkb_data.data(), wkb_data.size());
                } else {
                    // Null/invalid geometry
                    geometry_cache->AppendDataAt(absolute_offset, nullptr, 0);
                }
            }
        }
        AssertInfo(absolute_offset == num_rows,
                   "geometry scan returned {} rows, expected {}",
                   absolute_offset,
                   num_rows);

        LOG_INFO(
            "Successfully built geometry cache for segment {} field {} "
            "with "
            "{} geometries",
            get_segment_id(),
            field_id.get(),
            geometry_cache->Size());
        return geometry_cache;

    } catch (const SegcoreError&) {
        // Already typed (e.g. a retriable MemAllocateFailed from a transient
        // GEOS allocation failure) -- rethrow as-is; re-wrapping would collapse
        // the code into a non-retriable UnexpectedError.
        throw;
    } catch (const std::bad_alloc&) {
        // Container/std allocation OOM (e.g. the cache's geometries_.resize)
        // is the same transient resource failure as a GEOS allocation failure
        // and must stay retriable -- the generic handler below would collapse
        // it into a non-retriable UnexpectedError.
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "out of memory building geometry cache for segment {} field "
                  "{}",
                  get_segment_id(),
                  field_id.get());
    } catch (const std::exception& e) {
        ThrowInfo(UnexpectedError,
                  "Failed to build geometry cache for segment {} field {}: {}",
                  get_segment_id(),
                  field_id.get(),
                  e.what());
    }
}

void
ChunkedSegmentSealedImpl::SetCommitTimestamp(uint64_t ts) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    {
        std::unique_lock lck(mutex_);
        commit_ts_ = ts;
    }
    MutatePublishedStateLocked([&](PublishedSegmentState& state) {
        state.commit_ts = static_cast<Timestamp>(ts);
    });
}

uint64_t
ChunkedSegmentSealedImpl::GetCommitTimestamp() const {
    return CapturePublishedState()->commit_ts;
}

void
ChunkedSegmentSealedImpl::SetLoadInfo(
    proto::segcore::SegmentLoadInfo load_info) {
    SetLoadInfo(std::move(load_info), {});
}

void
ChunkedSegmentSealedImpl::SetLoadInfo(proto::segcore::SegmentLoadInfo load_info,
                                      ManifestFieldMetadata metadata) {
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);
    auto current = CapturePublishedState();
    auto schema_snapshot = current->fields;
    auto commit_ts =
        static_cast<milvus::Timestamp>(load_info.commit_timestamp());
    {
        std::unique_lock lck(mutex_);
        commit_ts_ = commit_ts;
    }
    // Do not parse manifest here: Load() must be able to observe a
    // pre-cancelled OpContext before any storage/manifest IO happens.
    auto published = std::make_shared<SegmentLoadInfo>(std::move(load_info),
                                                       schema_snapshot);
    published->SetCachedManifestMetadata(std::move(metadata));
    PublishStateOnline(BuildNextPublishedState(
        current,
        MakeStateDelta(
            schema_snapshot, published, static_cast<Timestamp>(commit_ts))));
    LOG_DEBUG(
        "SetLoadInfo for segment {}, num_rows: {}, index count: {}, "
        "storage_version: {}, use_take_for_output: {}, commit_ts: {}",
        id_,
        published->GetNumOfRows(),
        published->GetIndexInfoCount(),
        published->GetStorageVersion(),
        published->GetUseTakeForOutput(),
        commit_ts);
}

void
ChunkedSegmentSealedImpl::InitTextLobPaths(
    const std::string& manifest_path,
    const SealedFieldLayoutPtr& schema_snapshot,
    RuntimeResourceState* runtime) {
    AssertInfo(runtime != nullptr,
               "runtime must not be null when initializing TEXT LOB paths for "
               "segment {}",
               id_);

    std::vector<FieldId> text_field_ids;
    for (auto field_id : schema_snapshot->get_field_ids()) {
        const auto& field_meta = (*schema_snapshot)[field_id];
        if (field_meta.get_data_type() == DataType::TEXT) {
            text_field_ids.push_back(field_id);
        }
    }

    if (text_field_ids.empty()) {
        return;
    }

    std::string segment_base_path;
    try {
        nlohmann::json j = nlohmann::json::parse(manifest_path);
        segment_base_path = j.at("base_path").get<std::string>();
    } catch (const std::exception& e) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Failed to parse manifest path for TEXT columns: {}",
                  e.what());
    }

    // segment_base_path format: {root}/{collectionID}/{partitionID}/{segmentID}
    // lob_base_path format: {root}/{collectionID}/{partitionID}/lobs/{field_id}
    std::filesystem::path segment_fs_path(segment_base_path);
    std::filesystem::path partition_path = segment_fs_path.parent_path();

    for (auto field_id : text_field_ids) {
        std::filesystem::path lob_base_path =
            partition_path / "lobs" / std::to_string(field_id.get());
        runtime->text_lob_paths[field_id] = lob_base_path.string();
        LOG_INFO("Initialized TEXT LOB path for segment {} field {}: {}",
                 id_,
                 field_id.get(),
                 lob_base_path.string());
    }
}

void
ChunkedSegmentSealedImpl::InitTextLobPaths(
    const std::string& manifest_path,
    const SealedFieldLayoutPtr& schema_snapshot,
    StagedStateCommitter& committer) {
    std::vector<FieldId> text_field_ids;
    for (auto field_id : schema_snapshot->get_field_ids()) {
        const auto& field_meta = (*schema_snapshot)[field_id];
        if (field_meta.get_data_type() == DataType::TEXT) {
            text_field_ids.push_back(field_id);
        }
    }

    if (text_field_ids.empty()) {
        return;
    }

    std::string segment_base_path;
    try {
        nlohmann::json j = nlohmann::json::parse(manifest_path);
        segment_base_path = j.at("base_path").get<std::string>();
    } catch (const std::exception& e) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Failed to parse manifest path for TEXT columns: {}",
                  e.what());
    }

    std::filesystem::path segment_fs_path(segment_base_path);
    std::filesystem::path partition_path = segment_fs_path.parent_path();
    std::vector<std::pair<FieldId, std::string>> lob_paths;
    lob_paths.reserve(text_field_ids.size());
    for (auto field_id : text_field_ids) {
        std::filesystem::path lob_base_path =
            partition_path / "lobs" / std::to_string(field_id.get());
        lob_paths.emplace_back(field_id, lob_base_path.string());
    }

    committer.Commit([&](RuntimeResourceState& runtime,
                         PublishedSegmentState&) {
        for (const auto& [field_id, lob_path] : lob_paths) {
            runtime.text_lob_paths[field_id] = lob_path;
            LOG_INFO("Initialized TEXT LOB path for segment {} field {}: {}",
                     id_,
                     field_id.get(),
                     lob_path);
        }
    });
}

std::vector<VortexColumnGroupLocalFormat>
ResolveVortexColumnGroupLocalFormats(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const SealedFieldLayoutPtr& schema_snapshot) {
    const auto primary_field_id = schema_snapshot->get_primary_field_id();
    const auto primary_column =
        primary_field_id.has_value()
            ? schema_snapshot->get_storage_column_name(*primary_field_id)
            : std::string{};
    std::vector<VortexColumnGroupLocalFormat> local_formats(
        column_groups->size(), VortexColumnGroupLocalFormat::Default);
    for (size_t i = 0; i < column_groups->size(); ++i) {
        const auto& column_group = column_groups->at(i);
        if (!column_group) {
            continue;
        }
        if (primary_field_id.has_value() &&
            std::find(column_group->columns.begin(),
                      column_group->columns.end(),
                      primary_column) != column_group->columns.end()) {
            // PK groups remain explicitly Raw even if the default changes.
            local_formats[i] = VortexColumnGroupLocalFormat::Raw;
            continue;
        }
        if (column_group->format != LOON_FORMAT_VORTEX ||
            column_group->columns.empty()) {
            continue;
        }
        if (std::all_of(column_group->columns.begin(),
                        column_group->columns.end(),
                        [&](const std::string& column_name) {
                            return schema_snapshot->IsVortexColumn(column_name);
                        })) {
            local_formats[i] = VortexColumnGroupLocalFormat::Vortex;
        }
    }
    return local_formats;
}

void
ChunkedSegmentSealedImpl::LoadVortexColumnGroup(
    const std::shared_ptr<milvus_storage::api::ColumnGroup>& column_group,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const ManifestLoadTask& task,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    const auto index = task.action.group_id;
    const auto& milvus_field_ids = task.action.field_ids;
    const auto& field_metas = task.field_metas;
    const auto& policy = task.action.policy.fields;
    const bool use_mmap = policy.enable_mmap;
    for (const auto& field_id : milvus_field_ids) {
        const auto& field_meta = field_metas.at(field_id);
        AssertInfo(!SystemProperty::Instance().IsSystem(field_id),
                   "vortex local_format is not supported for system field {}",
                   field_id.get());
        AssertInfo(!IsVectorDataType(field_meta.get_data_type()),
                   "vortex local_format is not supported for vector field {}",
                   field_id.get());
    }
    if (segment_load_info.GetStorageVersion() != STORAGE_V3) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex local_format requires storage v3, segment {}, "
                  "column group {}, storage version {}",
                  get_segment_id(),
                  index,
                  segment_load_info.GetStorageVersion());
    }
    if (column_group->files.empty()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex column group {} has no files, segment {}",
                  index,
                  get_segment_id());
    }

    std::shared_ptr<VortexColumnGroup> vortex_column_group;
    if (const auto& source = task.action.policy.reuse_vortex) {
        const auto& previous =
            committer.previous()->runtime->fields.at(source->group_key);
        vortex_column_group =
            static_cast<const VortexColumn&>(*previous).Group().Reproject(
                milvus_field_ids.size());
    } else {
        vortex_column_group = std::make_shared<VortexColumnGroup>(
            column_group->files,
            properties,
            column_group->columns,
            milvus_field_ids.size(),
            getCacheWarmupPolicy(
                policy.warmup_policy, false, false, task.eager_load),
            op_ctx,
            VortexOptions(get_segment_id(), index, policy));
    }

    const auto expected_num_rows = segment_load_info.GetNumOfRows();
    if (vortex_column_group->num_rows() != expected_num_rows) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex column group {} rows {} does not match segment {} "
                  "manifest rows {}",
                  index,
                  vortex_column_group->num_rows(),
                  get_segment_id(),
                  expected_num_rows);
    }

    // Vortex keeps the physical files instead of materializing decoded field
    // buffers. Give each projected column a share; the segment separately
    // charges the physical group while any non-mmap proxy retains it.
    // TODO(local-format): Storage does not yet expose per-field decoded
    // logical sizes. Add that metadata as a separate estimate for retrieve
    // guards; keep DataByteSize as attributed physical file bytes.
    const auto vortex_group_file_size = vortex_column_group->file_size();
    const auto vortex_group_field_count = milvus_field_ids.size();
    const auto base_data_byte_size =
        vortex_group_file_size / vortex_group_field_count;
    const auto data_byte_size_remainder =
        vortex_group_file_size % vortex_group_field_count;

    std::vector<FieldBinding> bindings;
    bindings.reserve(milvus_field_ids.size());
    for (size_t field_index = 0; field_index < milvus_field_ids.size();
         ++field_index) {
        const auto field_id = milvus_field_ids[field_index];
        const auto& field_meta = field_metas.at(field_id);
        const auto data_byte_size =
            base_data_byte_size +
            (field_index < data_byte_size_remainder ? 1 : 0);
        auto physical_name = schema_snapshot->get_storage_column_name(field_id);
        const bool from_struct_parent =
            schema_snapshot->is_external_collection() &&
            schema_snapshot->IsOrdinaryExternalStruct(physical_name);
        auto column = std::make_shared<VortexColumn>(field_id,
                                                     field_meta,
                                                     std::move(physical_name),
                                                     vortex_column_group,
                                                     data_byte_size,
                                                     from_struct_parent,
                                                     op_ctx);
        bindings.push_back({field_meta, std::move(column)});
    }
    load_field_data_common(bindings,
                           expected_num_rows,
                           use_mmap,
                           segment_load_info,
                           schema_snapshot,
                           op_ctx,
                           is_replace,
                           committer);

    LOG_INFO(
        "[StorageV3] segment {} loaded vortex column group {} with {} fields "
        "and {} files",
        get_segment_id(),
        index,
        milvus_field_ids.size(),
        column_group->files.size());
}

void
ChunkedSegmentSealedImpl::LoadColumnGroup(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer,
    bool enable_async_load,
    ManifestLoadTask task) {
    const auto index = task.action.group_id;
    const auto& milvus_field_ids = task.action.field_ids;
    const auto& field_metas = task.field_metas;
    const auto column_group = column_groups->at(index);
    const auto& policy = task.action.policy.fields;
    const bool use_mmap = policy.enable_mmap;

    if (task.use_vortex) {
        LoadVortexColumnGroup(column_group,
                              properties,
                              task,
                              segment_load_info,
                              schema_snapshot,
                              op_ctx,
                              is_replace,
                              committer);
        return;
    }

    const auto writeback_mode = policy.mmap_writeback
                                    ? MmapChunkWritebackMode::FdatasyncOnFinish
                                    : MmapChunkWritebackMode::Disabled;
    if (task.action.policy.lazy_materialization) {
        const std::shared_ptr<const std::vector<std::string>>
            column_group_columns(column_group, &column_group->columns);
        AttachLazyColumnGroup(committer.runtime()->reader,
                              column_group_columns,
                              task,
                              segment_load_info,
                              schema_snapshot,
                              enable_async_load,
                              is_replace,
                              committer);
        return;
    }

    const auto needed_columns =
        GetStorageColumnNames(schema_snapshot, milvus_field_ids);
    auto struct_projections =
        GetStructProjections(schema_snapshot, field_metas);
    auto physical_column_field_ids = GetStorageColumnFieldIds(
        schema_snapshot, milvus_field_ids, struct_projections);
    auto chunk_reader = std::move(task.preopened_chunk_reader);
    if (chunk_reader == nullptr) {
        const auto reader = committer.runtime()->reader;
        AssertInfo(reader != nullptr,
                   "reader must exist before loading manifest column group, "
                   "segment {}",
                   get_segment_id());
        chunk_reader = OpenChunkReaderSync(
            *reader, index, needed_columns, get_segment_id());
    }

    std::optional<storagev2translator::ColumnSizeEstimateResult>
        column_size_estimate;
    if (task.size_estimate_state != nullptr) {
        column_size_estimate = task.size_estimate_state->Get(*chunk_reader);
    }

    LOG_INFO("[StorageV2] segment {} loads manifest cg index {}",
             this->get_segment_id(),
             index);
    const auto& mmap_dir_path = policy.mmap_dir_path;

    std::string cache_key_suffix;
    if (!task.eager_load) {
        cache_key_suffix = std::to_string(milvus_field_ids.front().get());
    }

    auto translator =
        std::make_unique<storagev2translator::ManifestGroupTranslator>(
            get_segment_id(),
            GroupChunkType::DEFAULT,
            index,
            std::move(chunk_reader),
            field_metas,
            std::move(physical_column_field_ids),
            column_group->columns,
            *needed_columns,
            use_mmap,
            policy.mmap_populate,
            mmap_dir_path,
            milvus_field_ids.size(),
            segment_load_info.GetPriority(),
            task.eager_load,
            policy.warmup_policy,
            cache_key_suffix,
            segment_load_info.GetEstimatedBytesPerRow(),
            segment_load_info.GetInsertChannel(),
            /*column_size_estimate=*/std::move(column_size_estimate),
            /*writeback_mode=*/writeback_mode,
            /*enable_async_load=*/enable_async_load,
            std::move(struct_projections));
    const auto chunked_column_group =
        std::make_shared<ChunkedColumnGroup>(std::move(translator), op_ctx);
    const auto num_rows = segment_load_info.GetNumOfRows();
    if (chunked_column_group->NumRows() != num_rows) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "column group {} rows {} does not match segment {} manifest "
                  "rows {}",
                  index,
                  chunked_column_group->NumRows(),
                  get_segment_id(),
                  num_rows);
    }

    BindRawColumnGroup(chunked_column_group,
                       milvus_field_ids,
                       field_metas,
                       num_rows,
                       use_mmap,
                       policy.timestamp_warmup_policy,
                       segment_load_info,
                       schema_snapshot,
                       op_ctx,
                       is_replace,
                       committer);
}

void
ChunkedSegmentSealedImpl::BindRawColumnGroup(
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
    StagedStateCommitter& committer) {
    // The proxies retain the group even when commit_ts overrides its timestamps.
    std::vector<FieldBinding> bindings;
    bindings.reserve(field_ids.size());
    std::shared_ptr<ProxyChunkColumn> timestamp_column;
    for (const auto field_id : field_ids) {
        const auto& field_meta = field_metas.at(field_id);
        auto column =
            std::make_shared<ProxyChunkColumn>(group, field_id, field_meta);
        if (field_id == TimestampFieldID) {
            timestamp_column = column;
        }
        bindings.push_back({field_meta, std::move(column)});
    }
    load_field_data_common(bindings,
                           num_rows,
                           enable_mmap,
                           segment_load_info,
                           schema_snapshot,
                           op_ctx,
                           is_replace,
                           committer);
    if (!timestamp_column) {
        return;
    }
    CheckCancellation(
        op_ctx, id_, "ChunkedSegmentSealedImpl::BindRawColumnGroup()");
    if (commit_ts_ != 0) {
        auto timestamp_index = std::make_shared<const TimestampIndex>(
            TimestampIndex::Constant(num_rows, commit_ts_));
        auto timestamp_data = std::make_shared<TimestampData>();
        timestamp_data->InitConstant(num_rows, commit_ts_);
        committer.Commit(
            [timestamp_data = std::move(timestamp_data),
             timestamp_index = std::move(timestamp_index)](
                RuntimeResourceState& runtime, PublishedSegmentState&) mutable {
                runtime.timestamps = std::move(timestamp_data);
                runtime.timestamp_index = std::move(timestamp_index);
                runtime.timestamp_index_slot.reset();
            });
    } else {
        std::unique_ptr<
            cachinglayer::Translator<storagev2translator::TimestampIndexCell>>
            translator =
                std::make_unique<storagev2translator::TimestampIndexTranslator>(
                    id_, timestamp_column, num_rows, timestamp_warmup);
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot(
            std::move(translator), op_ctx);
        auto cell_holder =
            cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
        auto* cell = cell_holder->get_cell_of(0);
        AssertInfo(cell != nullptr,
                   "timestamp index cache is corrupted, segment {}",
                   id_);

        auto timestamps = std::make_shared<TimestampData>();
        auto pins = timestamp_column->GetAllChunks(op_ctx);
        timestamps->InitFromPinnedChunks(timestamp_column, std::move(pins));
        auto timestamp_index =
            std::make_shared<const TimestampIndex>(cell->timestamp_index());
        committer.Commit(
            [timestamps = std::move(timestamps),
             timestamp_index = std::move(timestamp_index),
             slot = std::move(slot)](RuntimeResourceState& runtime,
                                     PublishedSegmentState&) mutable {
                runtime.timestamps = std::move(timestamps);
                runtime.timestamp_index = std::move(timestamp_index);
                runtime.timestamp_index_slot = std::move(slot);
            });
    }
}

void
ChunkedSegmentSealedImpl::StagedStateCommitter::StageTextIndexDropLocked(
    FieldId field_id) {
    for (const auto& entry : runtime_->indexes.Entries(field_id)) {
        if (is_text_registration(entry)) {
            RetireCacheIndexingLocked(runtime_->indexes.Drop(entry.key));
        }
    }
}

void
ChunkedSegmentSealedImpl::LoadBatchTextIndexes(
    milvus::OpContext* op_ctx,
    std::unordered_map<FieldId, PreparedTextIndexLoad>& text_indexes_to_load,
    const SealedFieldLayoutPtr& schema_snapshot,
    const SegmentLoadInfo& segment_load_info,
    StagedStateCommitter& committer) {
    auto pool = ThreadPools::GetMiddleLoadExecutor(
        op_ctx, segment_load_info.GetPriority());
    std::vector<folly::SemiFuture<folly::Unit>> load_index_futures;
    load_index_futures.reserve(text_indexes_to_load.size());
    // Submitted tasks borrow the staged state even if a later submission fails.
    auto futures_guard = folly::makeGuard(
        [&load_index_futures]() { storage::DrainFutures(load_index_futures); });

    for (auto& [field_id, load_text_index_info] : text_indexes_to_load) {
        AssertInfo(field_exists_in_schema(schema_snapshot, field_id),
                   "field {} not found in schema when loading text index",
                   field_id.get());
        auto future =
            folly::via(
                pool.get(),
                [this,
                 op_ctx,
                 field_id = field_id,
                 info = std::move(load_text_index_info),
                 &segment_load_info,
                 &committer]() mutable -> void {
                    ScopedTextIndexBuildGuard build_guard(*this, field_id);
                    build_guard.Register();
                    auto text_index = BuildTextIndexFromFiles(
                        op_ctx, info, segment_load_info);
                    committer.Commit([&committer,
                                      field_id,
                                      text_index = std::move(text_index)](
                                         RuntimeResourceState& runtime,
                                         PublishedSegmentState&) mutable {
                        committer.StageTextIndexDropLocked(field_id);
                        auto replaced =
                            runtime.indexes.Register(std::move(text_index));
                        AssertInfo(
                            replaced == nullptr,
                            "text index key unexpectedly replaced another "
                            "generation");
                    });
                    build_guard.Commit();
                })
                .semi();
        load_index_futures.emplace_back(std::move(future));
    }

    storage::WaitAllFutures(load_index_futures);
}

void
ChunkedSegmentSealedImpl::LoadBatchIndexes(
    milvus::tracer::TraceContext& trace_ctx,
    std::unordered_map<FieldId, std::vector<LoadIndexInfo>>&
        field_id_to_index_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer) {
    milvus::monitor::QueryStageTimer batch_timer(
        milvus::monitor::QueryStage::LoadIndexesBatch);
    std::vector<folly::SemiFuture<folly::Unit>> load_index_futures;
    size_t index_count = 0;
    for (const auto& [field_id, indexes] : field_id_to_index_info) {
        index_count += indexes.size();
    }
    load_index_futures.reserve(index_count);
    // Submitted tasks borrow batch metadata and the caller's committer.
    auto futures_guard = folly::makeGuard(
        [&load_index_futures]() { storage::DrainFutures(load_index_futures); });

    for (auto& pair : field_id_to_index_info) {
        auto field_id = pair.first;
        AssertInfo(field_exists_in_schema(schema_snapshot, field_id),
                   "field {} not found in schema when loading index",
                   field_id.get());
        auto& index_infos = pair.second;
        for (auto& load_index_info : index_infos) {
            auto* load_index_info_ptr = &load_index_info;
            const auto submitted = milvus::monitor::QueryStageClock::now();
            const auto priority_it =
                load_index_info.index_params.find(LOAD_PRIORITY);
            auto pool = ThreadPools::GetMiddleLoadExecutor(
                op_ctx,
                priority_it == load_index_info.index_params.end()
                    ? proto::common::LoadPriority::HIGH
                    : PriorityForLoad(priority_it->second));
            auto future =
                folly::via(
                    pool.get(),
                    [this,
                     submitted,
                     trace_ctx,
                     field_id,
                     load_index_info_ptr,
                     schema_snapshot,
                     op_ctx,
                     is_replace,
                     &committer]() mutable -> void {
                        milvus::monitor::QueryStageTaskTimer task_timer(
                            milvus::monitor::QueryStage::LoadIndexQueue,
                            milvus::monitor::QueryStage::LoadIndexRun,
                            submitted);
                        // Early exit if cancelled while queued
                        CheckCancellation(
                            op_ctx, id_, field_id.get(), "LoadIndex");

                        LOG_INFO(
                            "Loading index for segment {} field {} with {} "
                            "files",
                            id_,
                            field_id.get(),
                            load_index_info_ptr->index_files.size());

                        if (load_index_info_ptr->use_lazy_slot) {
                            PrepareLazySealedIndexSlot(*load_index_info_ptr);
                        } else {
                            LoadIndexData(
                                trace_ctx, load_index_info_ptr, op_ctx);
                        }

                        // RuntimeResourceState and staged PublishedSegmentState are
                        // shared batch-private objects. Keep expensive IO/build work
                        // parallel, then serialize the commit into staged state.
                        committer.Commit(
                            [&](RuntimeResourceState& runtime,
                                PublishedSegmentState& staged_state) {
                                LoadIndex(*load_index_info_ptr,
                                          schema_snapshot,
                                          is_replace,
                                          &runtime,
                                          &staged_state,
                                          &committer);
                            });
                    })
                    .semi();

            load_index_futures.push_back(std::move(future));
        }
    }

    milvus::monitor::QueryStageTimer wait_timer(
        milvus::monitor::QueryStage::LoadIndexesWait);
    storage::WaitAllFutures(load_index_futures);
}

void
ChunkedSegmentSealedImpl::LoadBatchFieldData(
    milvus::tracer::TraceContext& trace_ctx,
    std::vector<std::pair<std::vector<FieldId>, proto::segcore::FieldBinlog>>&
        field_binlog_to_load,
    const SegmentLoadInfo& segment_load_info,
    const SealedFieldLayoutPtr& schema_snapshot,
    milvus::OpContext* op_ctx,
    bool is_replace,
    StagedStateCommitter& committer,
    const BinlogLoadPolicies& policies) {
    LOG_INFO("Loading field binlog for {} fields in segment {}",
             field_binlog_to_load.size(),
             id_);

    std::vector<std::pair<FieldId, LoadFieldDataInfo>> field_data_to_load;
    field_data_to_load.reserve(field_binlog_to_load.size());
    for (auto& [field_ids, field_binlog] : field_binlog_to_load) {
        LoadFieldDataInfo load_field_data_info;
        load_field_data_info.storage_version =
            segment_load_info.GetStorageVersion();
        load_field_data_info.load_priority = segment_load_info.GetPriority();
        load_field_data_info.shard = segment_load_info.GetInsertChannel();
        for (const auto& field_id : field_ids) {
            AssertInfo(field_exists_in_schema(schema_snapshot, field_id),
                       "field {} not found in schema when loading field data",
                       field_id.get());
        }

        const auto& policy = policies.at(field_ids);
        const auto group_id = field_binlog.fieldid();

        // Build FieldBinlogInfo
        FieldBinlogInfo field_binlog_info;
        field_binlog_info.field_id = group_id;

        // Calculate total row count and collect binlog paths
        int64_t total_entries = 0;
        auto binlog_count = field_binlog.binlogs().size();
        field_binlog_info.insert_files.reserve(binlog_count);
        field_binlog_info.entries_nums.reserve(binlog_count);
        field_binlog_info.memory_sizes.reserve(binlog_count);
        for (const auto& binlog : field_binlog.binlogs()) {
            field_binlog_info.insert_files.push_back(binlog.log_path());
            field_binlog_info.entries_nums.push_back(binlog.entries_num());
            field_binlog_info.memory_sizes.push_back(binlog.memory_size());
            total_entries += binlog.entries_num();
        }
        field_binlog_info.row_count = total_entries;
        field_binlog_info.child_field_ids.resize(field_ids.size());
        std::transform(field_ids.begin(),
                       field_ids.end(),
                       field_binlog_info.child_field_ids.begin(),
                       [](FieldId field_id) { return field_id.get(); });

        field_binlog_info.load_policy = policy;

        // Store in map
        load_field_data_info.field_infos[group_id] = field_binlog_info;

        field_data_to_load.emplace_back(group_id, load_field_data_info);
    }

    auto pool = ThreadPools::GetMiddleLoadExecutor(
        op_ctx, segment_load_info.GetPriority());
    std::vector<folly::SemiFuture<folly::Unit>> load_field_futures;
    load_field_futures.reserve(field_data_to_load.size());
    auto futures_guard = folly::makeGuard(
        [&load_field_futures]() { storage::DrainFutures(load_field_futures); });

    for (const auto& [field_id, load_field_data_info] : field_data_to_load) {
        // Create local copies to capture in lambda (C++17 compatible)
        const auto field_data = load_field_data_info;
        const auto captured_field_id = field_id;
        auto future =
            folly::via(pool.get(),
                       [this,
                        field_data,
                        captured_field_id,
                        &segment_load_info,
                        schema_snapshot,
                        op_ctx,
                        is_replace,
                        &committer]() -> void {
                           CheckCancellation(
                               op_ctx,
                               id_,
                               captured_field_id.get(),
                               "ChunkedSegmentSealedImpl::LoadFieldData()");
                           LoadFieldData(field_data,
                                         segment_load_info,
                                         op_ctx,
                                         is_replace,
                                         schema_snapshot,
                                         committer);
                       })
                .semi();

        load_field_futures.push_back(std::move(future));
    }

    storage::WaitAllFutures(load_field_futures);
}

void
ChunkedSegmentSealedImpl::Load(milvus::tracer::TraceContext& trace_ctx,
                               milvus::OpContext* op_ctx) {
    milvus::monitor::SegmentLoadTiming timing;
    // Serialize with Reopen(pb)/SetLoadInfo. Runtime-only updates produced by
    // ApplyLoadDiff are committed through COW helpers after the data is loaded.
    std::lock_guard<std::mutex> reopen_guard(reopen_mutex_);

    milvus::monitor::SegmentLoadTiming::SwitchTo(
        &timing, milvus::monitor::SegmentLoadPhase::Prepare);
    auto snapshot = CapturePublishedState();
    auto num_rows = snapshot->load_info->GetNumOfRows();
    LOG_DEBUG("Loading segment {} with {} rows", id_, num_rows);

    CheckCancellation(op_ctx, id_, "ChunkedSegmentSealedImpl::Load()");
    auto [mutable_copy, fields] =
        SegmentLoadInfo::PrepareForLoad(snapshot->load_info->GetProto(),
                                        snapshot->fields,
                                        *snapshot->load_info);
    mutable_copy.SetFieldsFilledWithDefault(
        snapshot->load_info->GetFieldsFilledWithDefault());
    for (auto fid : snapshot->load_info->GetCreatedTextIndexes()) {
        mutable_copy.SetTextIndexCreated(fid);
    }
    mutable_copy.ResolveLegacyBinlogChildFields(fields, nullptr);
    if (fields->is_no_raw_data_mode() && !mutable_copy.HasManifestPath()) {
        ThrowInfo(
            DataFormatBroken, "no-raw-data segment {} has no manifest", id_);
    }
    const auto existing = LoadDiffInputState::Capture(snapshot.get());
    auto diff = mutable_copy.GetLoadDiffFromState(fields, existing);
    LOG_DEBUG("Load segment {} with diff {}", id_, diff.ToString());

    PrepareLoadActions(
        mutable_copy, diff, fields, existing, snapshot.get(), op_ctx);
    ApplyLoadDiff(op_ctx, mutable_copy, diff, fields, &timing);

    LOG_DEBUG("Successfully loaded segment {} with {} rows", id_, num_rows);
}

void
ChunkedSegmentSealedImpl::FillTargetEntry(const query::Plan* plan,
                                          SearchResult& results,
                                          milvus::OpContext* op_ctx) const {
    // Reuse the request-pinned snapshot captured once at search start; fall
    // back to a fresh capture for non-pinned / test paths.
    if (results.read_snapshot_ != nullptr) {
        // The snapshot is only safe to reinterpret here if it was captured by
        // this very segment (alias re-binding in ToPublishedState is a
        // type-erased static_cast). Cross-segment reuse would be silent UB.
        // segment_ is null in test helpers, which never attach a snapshot.
        AssertInfo(results.segment_ == nullptr || results.segment_ == this,
                   "read_snapshot_ was captured by a different segment");
    }
    auto snapshot = ToPublishedState(results.read_snapshot_);
    if (!snapshot) {
        snapshot = CapturePublishedState();
    }
    AssertInfo(plan, "empty plan");
    auto size = results.distances_.size();
    AssertInfo(results.seg_offsets_.size() == size,
               "Size of result distances is not equal to size of ids");

    segcore::CheckCancellation(op_ctx, get_segment_id(), "FillTargetEntry");

    // Try take() for eligible output fields. Fields not filled by take still
    // go through bulk_subscript below.
    bool used_take = TryTakeForSearch(
        plan, results.seg_offsets_.data(), size, results, snapshot, op_ctx);

    std::vector<FieldId> fields_to_fetch;
    fields_to_fetch.reserve(plan->target_entries_.size());
    for (auto field_id : plan->target_entries_) {
        if (used_take && results.output_fields_data_.count(field_id) > 0) {
            continue;
        }
        fields_to_fetch.push_back(field_id);
    }

    auto fetch_one = [this, plan, snapshot, &results, size](
                         FieldId field_id, milvus::OpContext* field_ctx) {
        if (snapshot->fields->IsSourceLocationField(field_id)) {
            return bulk_subscript_from_state(snapshot,
                                             field_ctx,
                                             field_id,
                                             results.seg_offsets_.data(),
                                             size);
        }
        auto& field_meta = plan->schema_->operator[](field_id);
        if (plan->schema_->get_dynamic_field_id().has_value() &&
            plan->schema_->get_dynamic_field_id().value() == field_id &&
            !plan->target_dynamic_fields_.empty()) {
            auto& target_dynamic_fields = plan->target_dynamic_fields_;
            return bulk_subscript_from_state(snapshot,
                                             field_ctx,
                                             field_id,
                                             results.seg_offsets_.data(),
                                             size,
                                             target_dynamic_fields);
        }
        if (!snapshot->fields->has_field(field_id)) {
            return bulk_subscript_not_exist_field(
                field_meta, results.seg_offsets_.data(), size);
        }
        return bulk_subscript_from_state(
            snapshot, field_ctx, field_id, results.seg_offsets_.data(), size);
    };
    auto fetched_fields =
        FetchOutputFields(fields_to_fetch, get_segment_id(), op_ctx, fetch_one);
    for (auto& fetched : fetched_fields) {
        results.output_fields_data_[fetched.field_id] =
            std::move(fetched.field_data);
        results.search_storage_cost_.scanned_remote_bytes +=
            fetched.scanned_remote_bytes;
        results.search_storage_cost_.scanned_total_bytes +=
            fetched.scanned_total_bytes;
    }
}

// ---- Shared helpers for TryTakeForRetrieve / TryTakeForSearch ----

static inline void
LogTakeFallback(const char* caller_tag,
                int64_t segment_id,
                int64_t rows,
                size_t unique_rows,
                size_t field_count,
                std::string_view reason) {
    LOG_INFO(
        "[TakeAPI] {} fallback to bulk_subscript for segment {}: "
        "reason={}, rows={}, unique_rows={}, fields={}",
        caller_tag,
        segment_id,
        reason,
        rows,
        unique_rows,
        field_count);
}

template <typename SchemaLike>
static bool
ShouldProjectInternalTakeDynamicField(
    const SchemaLike& schema,
    FieldId field_id,
    const std::vector<std::string>& target_dynamic_fields) {
    if ((schema.is_external_collection() &&
         !schema.is_milvus_table_external_collection()) ||
        target_dynamic_fields.empty()) {
        return false;
    }
    auto dynamic_field_id = schema.get_dynamic_field_id();
    return dynamic_field_id.has_value() && dynamic_field_id.value() == field_id;
}

static void
CheckVectorOutputCellsLoaded(int64_t segment_id,
                             FieldId field_id,
                             const FieldMeta& field_meta,
                             const ColumnInterface* column,
                             const int64_t* offsets,
                             int64_t count) {
    if (!SegcoreConfig::default_config().get_reject_remote_vector_output() ||
        !IsVectorDataType(field_meta.get_data_type()) || count == 0) {
        return;
    }
    if (column == nullptr || !column->CellsLoaded(offsets, count)) {
        ThrowInfo(
            RetrieveError,
            "vector field '{}' is not loaded in local cache for "
            "output, segment id={}, please notice that vector field is by "
            "default resident in remote storage starting from milvus 3.0 to "
            "reduce local storage overhead, but performance will be degraded, "
            "you could manually set vector field warmup policy to 'sync' to "
            "load the vector data, please refer to "
            "https://milvus.io/docs/warm-up.md for more details",
            field_meta.get_name().get(),
            segment_id);
    }
}

ChunkedSegmentSealedImpl::TakeContext
ChunkedSegmentSealedImpl::BuildTakeContext(const int64_t* offsets,
                                           int64_t size) {
    struct OffsetEntry {
        int64_t offset;
        int64_t orig_pos;
    };
    std::vector<OffsetEntry> entries;
    entries.reserve(size);
    for (int64_t i = 0; i < size; i++) {
        entries.push_back({offsets[i], i});
    }
    std::sort(entries.begin(),
              entries.end(),
              [](const OffsetEntry& a, const OffsetEntry& b) {
                  return a.offset < b.offset;
              });

    TakeContext ctx;
    ctx.unique_offsets.reserve(size);
    ctx.result_mapping.resize(size);
    for (auto& e : entries) {
        if (ctx.unique_offsets.empty() ||
            ctx.unique_offsets.back() != e.offset) {
            ctx.unique_offsets.push_back(e.offset);
        }
        ctx.result_mapping[e.orig_pos] =
            static_cast<int64_t>(ctx.unique_offsets.size() - 1);
    }
    return ctx;
}

std::unique_ptr<DataArray>
ChunkedSegmentSealedImpl::ArrowToDataArray(
    const std::shared_ptr<arrow::Array>& arr,
    const FieldMeta& field_meta,
    const std::vector<int64_t>& result_mapping,
    int64_t size,
    const std::vector<std::string>* dynamic_field_names,
    const std::string* text_lob_path) {
    auto data_array = std::make_unique<DataArray>();
    data_array->set_type(
        static_cast<proto::schema::DataType>(field_meta.get_data_type()));

    switch (field_meta.get_data_type()) {
        case DataType::BOOL: {
            auto typed = std::static_pointer_cast<arrow::BooleanArray>(arr);
            auto obj = data_array->mutable_scalars()->mutable_bool_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::INT8: {
            auto typed = std::static_pointer_cast<arrow::Int8Array>(arr);
            auto obj = data_array->mutable_scalars()->mutable_int_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(
                    static_cast<int32_t>(typed->Value(result_mapping[i])));
            }
            break;
        }
        case DataType::INT16: {
            auto typed = std::static_pointer_cast<arrow::Int16Array>(arr);
            auto obj = data_array->mutable_scalars()->mutable_int_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(
                    static_cast<int32_t>(typed->Value(result_mapping[i])));
            }
            break;
        }
        case DataType::INT32: {
            auto typed = std::static_pointer_cast<arrow::Int32Array>(arr);
            auto obj = data_array->mutable_scalars()->mutable_int_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::INT64: {
            auto typed = std::static_pointer_cast<arrow::Int64Array>(arr);
            auto obj = data_array->mutable_scalars()->mutable_long_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::FLOAT: {
            auto typed = std::static_pointer_cast<arrow::FloatArray>(arr);
            auto obj = data_array->mutable_scalars()->mutable_float_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::DOUBLE: {
            auto typed = std::static_pointer_cast<arrow::DoubleArray>(arr);
            auto obj = data_array->mutable_scalars()->mutable_double_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::TEXT: {
            auto obj = data_array->mutable_scalars()->mutable_string_data();
            if (text_lob_path != nullptr) {
                std::vector<milvus_storage::lob_column::EncodedRef>
                    encoded_refs;
                encoded_refs.reserve(size);
                std::vector<std::string> string_refs;
                string_refs.reserve(size);

                if (arr->type()->id() == arrow::Type::STRING) {
                    auto typed =
                        std::static_pointer_cast<arrow::StringArray>(arr);
                    for (int64_t i = 0; i < size; i++) {
                        auto idx = result_mapping[i];
                        if (typed->IsNull(idx)) {
                            encoded_refs.push_back(
                                MakeTextLobEncodedRef(nullptr, 0));
                            continue;
                        }
                        string_refs.emplace_back(typed->GetString(idx));
                        auto& ref = string_refs.back();
                        encoded_refs.push_back(
                            MakeTextLobEncodedRef(ref.data(), ref.size()));
                    }
                } else if (arr->type()->id() == arrow::Type::BINARY) {
                    auto typed =
                        std::static_pointer_cast<arrow::BinaryArray>(arr);
                    for (int64_t i = 0; i < size; i++) {
                        auto idx = result_mapping[i];
                        if (typed->IsNull(idx)) {
                            encoded_refs.push_back(
                                MakeTextLobEncodedRef(nullptr, 0));
                            continue;
                        }
                        auto val = typed->Value(idx);
                        encoded_refs.push_back(MakeTextLobEncodedRef(
                            val.data(), static_cast<size_t>(val.size())));
                    }
                } else {
                    return nullptr;
                }

                auto texts = ReadTextLobBatch(*text_lob_path, encoded_refs);
                for (auto& text : texts) {
                    obj->add_data(std::move(text));
                }
                break;
            }

            auto typed = std::static_pointer_cast<arrow::StringArray>(arr);
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->GetString(result_mapping[i]));
            }
            break;
        }
        case DataType::VARCHAR:
        case DataType::STRING: {
            auto typed = std::static_pointer_cast<arrow::StringArray>(arr);
            auto obj = data_array->mutable_scalars()->mutable_string_data();
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->GetString(result_mapping[i]));
            }
            break;
        }
        case DataType::JSON: {
            // NormalizeExternalArrow already converted String→Binary.
            auto obj = data_array->mutable_scalars()->mutable_json_data();
            auto typed = std::static_pointer_cast<arrow::BinaryArray>(arr);
            for (int64_t i = 0; i < size; i++) {
                // Preserve the row placeholder; null JSON must not be parsed.
                if (typed->IsNull(result_mapping[i])) {
                    obj->add_data();
                    continue;
                }
                auto val = typed->Value(result_mapping[i]);
                if (dynamic_field_names != nullptr &&
                    !dynamic_field_names->empty()) {
                    auto projected = ExtractSubJson(
                        std::string_view(
                            reinterpret_cast<const char*>(val.data()),
                            val.size()),
                        *dynamic_field_names);
                    obj->add_data(std::move(projected));
                } else {
                    obj->add_data(val.data(), val.size());
                }
            }
            break;
        }
        case DataType::GEOMETRY: {
            // NormalizeExternalArrow already converted WKT→WKB if needed.
            auto obj = data_array->mutable_scalars()->mutable_geometry_data();
            auto typed = std::static_pointer_cast<arrow::BinaryArray>(arr);
            for (int64_t i = 0; i < size; i++) {
                auto val = typed->Value(result_mapping[i]);
                obj->add_data(val.data(), val.size());
            }
            break;
        }
        case DataType::TIMESTAMPTZ: {
            // NormalizeExternalArrow already converted Timestamp→Int64.
            auto obj =
                data_array->mutable_scalars()->mutable_timestamptz_data();
            auto typed = std::static_pointer_cast<arrow::Int64Array>(arr);
            for (int64_t i = 0; i < size; i++) {
                obj->add_data(typed->Value(result_mapping[i]));
            }
            break;
        }
        case DataType::ARRAY: {
            if (field_meta.is_native_list_array()) {
                auto typed = std::dynamic_pointer_cast<arrow::ListArray>(arr);
                AssertInfo(
                    typed != nullptr,
                    "native-list ARRAY field {} expects ListArray, got {}",
                    field_meta.get_name().get(),
                    arr->type()->ToString());
                auto rows = ArrowListToScalarFieldProto(
                    *typed, field_meta.get_array_type_schema());
                auto* obj = data_array->mutable_scalars()->mutable_array_data();
                obj->set_element_type(
                    static_cast<milvus::proto::schema::DataType>(
                        field_meta.get_element_type()));
                for (int64_t i = 0; i < size; ++i) {
                    *obj->add_data() = rows[result_mapping[i]];
                }
                break;
            }
            // NormalizeExternalArrow already converted legacy List→Binary.
            auto obj = data_array->mutable_scalars()->mutable_array_data();
            // Same element_type carry-through as the chunked sealed path
            // above; without it the SDK rejects the response. Fix for #48619.
            obj->set_element_type(static_cast<milvus::proto::schema::DataType>(
                field_meta.get_element_type()));
            auto typed = std::static_pointer_cast<arrow::BinaryArray>(arr);
            for (int64_t i = 0; i < size; i++) {
                if (typed->IsNull(result_mapping[i])) {
                    obj->add_data();
                    continue;
                }
                auto val = typed->Value(result_mapping[i]);
                auto* sf = obj->add_data();
                AssertInfo(
                    sf->ParseFromArray(val.data(),
                                       static_cast<int>(val.size())),
                    "failed to parse ARRAY field {} row {} from Arrow Binary",
                    field_meta.get_id().get(),
                    result_mapping[i]);
            }
            break;
        }
        case DataType::VECTOR_FLOAT: {
            int dim = field_meta.get_dim();
            auto vectors = data_array->mutable_vectors();
            vectors->set_dim(dim);
            auto float_data = vectors->mutable_float_vector();
            int64_t valid_count = size;
            if (field_meta.is_nullable()) {
                valid_count = 0;
                for (int64_t i = 0; i < size; i++) {
                    if (arr->IsValid(result_mapping[i])) {
                        valid_count++;
                    }
                }
            }
            float_data->mutable_data()->Resize(valid_count * dim, 0.0f);
            int64_t data_pos = 0;
            for (int64_t i = 0; i < size; i++) {
                auto idx = result_mapping[i];
                if (arr->IsNull(idx)) {
                    continue;
                }
                const uint8_t* val = nullptr;
                if (arr->type_id() == arrow::Type::FIXED_SIZE_BINARY) {
                    val = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(
                              arr)
                              ->Value(idx);
                } else {
                    auto bin_val =
                        std::static_pointer_cast<arrow::BinaryArray>(arr)
                            ->Value(idx);
                    val = reinterpret_cast<const uint8_t*>(bin_val.data());
                }
                auto floats = reinterpret_cast<const float*>(val);
                milvus::fastmem::FastMemcpy(
                    float_data->mutable_data()->mutable_data() + data_pos * dim,
                    floats,
                    dim * sizeof(float));
                data_pos++;
            }
            break;
        }
        case DataType::VECTOR_BINARY:
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
        case DataType::VECTOR_INT8: {
            int dim = field_meta.get_dim();
            auto byte_width = field_meta.get_sizeof();
            auto vectors = data_array->mutable_vectors();
            vectors->set_dim(dim);
            std::string* vector_data = nullptr;
            switch (field_meta.get_data_type()) {
                case DataType::VECTOR_BINARY:
                    vector_data = vectors->mutable_binary_vector();
                    break;
                case DataType::VECTOR_FLOAT16:
                    vector_data = vectors->mutable_float16_vector();
                    break;
                case DataType::VECTOR_BFLOAT16:
                    vector_data = vectors->mutable_bfloat16_vector();
                    break;
                case DataType::VECTOR_INT8:
                    vector_data = vectors->mutable_int8_vector();
                    break;
                default:
                    break;
            }
            int64_t valid_count = size;
            if (field_meta.is_nullable()) {
                valid_count = 0;
                for (int64_t i = 0; i < size; i++) {
                    if (arr->IsValid(result_mapping[i])) {
                        valid_count++;
                    }
                }
            }
            vector_data->resize(valid_count * byte_width);
            int64_t data_pos = 0;
            for (int64_t i = 0; i < size; i++) {
                auto idx = result_mapping[i];
                if (arr->IsNull(idx)) {
                    continue;
                }
                const uint8_t* val = nullptr;
                if (arr->type_id() == arrow::Type::FIXED_SIZE_BINARY) {
                    val = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(
                              arr)
                              ->Value(idx);
                } else {
                    auto bin_val =
                        std::static_pointer_cast<arrow::BinaryArray>(arr)
                            ->Value(idx);
                    AssertInfo(
                        static_cast<size_t>(bin_val.size()) == byte_width,
                        "vector byte width mismatch, expected {}, actual {}",
                        byte_width,
                        bin_val.size());
                    val = reinterpret_cast<const uint8_t*>(bin_val.data());
                }
                milvus::fastmem::FastMemcpy(
                    vector_data->data() + data_pos * byte_width,
                    val,
                    byte_width);
                data_pos++;
            }
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            auto vectors = data_array->mutable_vectors();
            auto sparse_data = vectors->mutable_sparse_float_vector();
            auto typed = std::static_pointer_cast<arrow::BinaryArray>(arr);
            int64_t max_dim = 0;
            for (int64_t i = 0; i < size; i++) {
                auto idx = result_mapping[i];
                if (arr->IsNull(idx)) {
                    continue;
                }
                auto val = typed->Value(idx);
                sparse_data->add_contents(val.data(), val.size());
                auto row = CopyAndWrapSparseRow(val.data(), val.size(), true);
                max_dim = std::max(max_dim, row.dim());
            }
            sparse_data->set_dim(max_dim);
            vectors->set_dim(sparse_data->dim());
            break;
        }
        case DataType::VECTOR_ARRAY: {
            auto outer_list = std::dynamic_pointer_cast<arrow::ListArray>(arr);
            AssertInfo(outer_list != nullptr,
                       "VECTOR_ARRAY field {} expects ListArray, got {}",
                       field_meta.get_name().get(),
                       arr->type()->ToString());
            auto inner_values =
                std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(
                    outer_list->values());
            auto binary_values = std::dynamic_pointer_cast<arrow::BinaryArray>(
                outer_list->values());
            AssertInfo((field_meta.is_element_nullable() &&
                        binary_values != nullptr) ||
                           (!field_meta.is_element_nullable() &&
                            inner_values != nullptr),
                       "VECTOR_ARRAY field {} has unexpected Arrow type {}",
                       field_meta.get_name().get(),
                       arr->type()->ToString());
            int dim = field_meta.get_dim();
            auto element_type = field_meta.get_element_type();
            const auto width = vector_bytes_per_element(element_type, dim);
            AssertInfo(
                inner_values == nullptr || inner_values->byte_width() == width,
                "VECTOR_ARRAY field {} has unexpected vector width",
                field_meta.get_name().get());
            auto* vectors = data_array->mutable_vectors();
            vectors->set_dim(dim);
            auto* vector_array = vectors->mutable_vector_array();
            vector_array->set_dim(dim);
            vector_array->set_element_type(
                static_cast<proto::schema::DataType>(element_type));
            auto* va = vector_array->mutable_data();
            for (int64_t i = 0; i < size; i++) {
                auto idx = result_mapping[i];
                int64_t start = outer_list->value_offset(idx);
                int64_t end = outer_list->IsNull(idx)
                                  ? start
                                  : outer_list->value_offset(idx + 1);
                int64_t num_vectors = end - start;
                auto* vf = va->Add();
                if (binary_values != nullptr) {
                    // Size the payload by the valid vectors only: a row of
                    // null elements allocates no vector payload.
                    int64_t valid_vectors = 0;
                    for (int64_t j = 0; j < num_vectors; ++j) {
                        valid_vectors += binary_values->IsValid(start + j);
                    }
                    auto payload =
                        valid_vectors > 0
                            ? std::make_unique<char[]>(valid_vectors * width)
                            : nullptr;
                    std::vector<uint8_t> bitmap(
                        (num_vectors + 7) / 8 + sizeof(uint64_t), 0);
                    int64_t physical = 0;
                    for (int64_t j = 0; j < num_vectors; ++j) {
                        if (binary_values->IsNull(start + j))
                            continue;
                        const auto value = binary_values->GetView(start + j);
                        AssertInfo(value.size() == width,
                                   "VECTOR_ARRAY field {} vector width {} "
                                   "does not match {}",
                                   field_meta.get_name().get(),
                                   value.size(),
                                   width);
                        bitmap[j >> 3] |= uint8_t{1} << (j & 7);
                        milvus::fastmem::FastMemcpy(
                            payload.get() + physical * width,
                            value.data(),
                            width);
                        ++physical;
                    }
                    VectorArray vec_arr(
                        std::move(payload),
                        num_vectors,
                        dim,
                        element_type,
                        TargetBitmapView(bitmap.data(), num_vectors),
                        true);
                    *vf = vec_arr.output_data();
                } else {
                    for (int64_t j = start; j < end; ++j) {
                        AssertInfo(inner_values->IsValid(j),
                                   "non-element-nullable VECTOR_ARRAY field {} "
                                   "contains null vector",
                                   field_meta.get_name().get());
                    }
                    VectorArray vec_arr(num_vectors == 0
                                            ? nullptr
                                            : inner_values->GetValue(start),
                                        num_vectors,
                                        dim,
                                        element_type);
                    *vf = vec_arr.output_data();
                }
            }
            break;
        }
        default:
            return nullptr;  // unsupported type
    }

    // Populate valid_data for nullable fields so clients can identify nulls.
    if (field_meta.is_nullable()) {
        auto* vd = MutableFieldDataRowValidData(data_array.get());
        vd->Reserve(size);
        for (int64_t i = 0; i < size; i++) {
            vd->Add(arr->IsValid(result_mapping[i]));
        }
    }

    return data_array;
}

std::shared_ptr<arrow::Table>
ChunkedSegmentSealedImpl::ExecuteTake(
    const std::shared_ptr<const PublishedSegmentState>& snapshot,
    const std::vector<int64_t>& unique_offsets,
    const std::shared_ptr<std::vector<std::string>>& needed_columns,
    const char* caller_tag,
    double& elapsed_ms,
    milvus::OpContext* op_ctx) const {
    // reader_->take() issues remote reads and can take seconds under slow
    // object storage. Bail out if the upstream reduce has already been
    // cancelled so we don't waste IO on a doomed request. caller_tag is a
    // short static string ("search" / "retrieve"); pass it directly to
    // avoid an extra fmt::format allocation on every call.
    segcore::CheckCancellation(op_ctx, id_, caller_tag);

    auto reader = snapshot != nullptr && snapshot->runtime != nullptr
                      ? snapshot->runtime->reader
                      : nullptr;
    if (!reader) {
        LOG_WARN("[TakeAPI] {} reader is null for segment {}", caller_tag, id_);
        return nullptr;
    }

    // Reader::take() itself is not thread-safe, so serialize only the call,
    // while the reader object lifetime is owned by the captured runtime snapshot.
    std::lock_guard<std::mutex> lock(*reader_mutex_);
    auto take_start = std::chrono::high_resolution_clock::now();
    auto result = reader->take(unique_offsets, 1, needed_columns);
    elapsed_ms = std::chrono::duration<double, std::milli>(
                     std::chrono::high_resolution_clock::now() - take_start)
                     .count();
    if (!result.ok()) {
        if (snapshot->fields->is_no_raw_data_mode()) {
            throw milvus_storage::ToSegcoreError(result.status());
        }
        LOG_WARN("[TakeAPI] {} take() failed for segment {}: {}",
                 caller_tag,
                 id_,
                 result.status().ToString());
        return nullptr;
    }
    return *result;
}

// ---- End shared helpers ----

bool
ChunkedSegmentSealedImpl::TryTakeForRetrieve(
    const query::RetrievePlan* plan,
    const std::unique_ptr<proto::segcore::RetrieveResults>& results,
    const int64_t* offsets,
    int64_t size,
    bool ignore_non_pk,
    bool fill_ids,
    std::shared_ptr<const PublishedSegmentState> snapshot,
    milvus::OpContext* op_ctx) const {
    // Fallback for callers without a pinned snapshot (direct tests).
    if (!snapshot) {
        snapshot = CapturePublishedState();
    }
    // The enclosing query owns the Plan through output materialization.
    // Physical snapshots retain data generations, not logical field metadata.
    const auto* schema_snapshot = plan->schema_.get();
    if (size == 0 || !snapshot->use_take_for_output ||
        !plan->take_for_output_allowed_) {
        return false;
    }
    const bool is_external_collection =
        schema_snapshot->is_external_collection();

    auto pk_field_id = plan->schema_->get_primary_field_id();
    auto is_pk_field = [&](const FieldId& fid) {
        return pk_field_id.has_value() && pk_field_id.value() == fid;
    };

    // Collect manifest-backed columns and their field IDs. Internal storage v2
    // uses field-id strings; external collections may use mapped source column
    // names, while milvus-table source fields use field-id strings.
    std::vector<FieldId> take_field_ids;
    std::vector<std::string> take_column_names;
    bool has_vector_output = false;
    for (auto field_id : plan->field_ids_) {
        if (SystemProperty::Instance().IsSystem(field_id)) {
            continue;
        }
        if (ignore_non_pk && !is_pk_field(field_id)) {
            continue;
        }
        auto& field_meta = schema_snapshot->operator[](field_id);
        if (is_external_collection &&
            !schema_snapshot->IsExternalManifestStoredField(field_id)) {
            continue;
        }
        if (schema_snapshot->is_no_raw_data_mode()) {
            if (IndexHasRawDataFromState(*snapshot, field_id)) {
                return false;
            }
            if (schema_snapshot->IsExternalDataField(field_id)) {
                ThrowNoRawDataUnsupported(field_meta);
            }
        }
        has_vector_output =
            has_vector_output || IsVectorDataType(field_meta.get_data_type());
        if (!snapshot->fields->HasManifestBinding(field_id)) {
            return false;
        }
        auto column_name = snapshot->fields->get_storage_column_name(field_id);
        if (snapshot->load_info && snapshot->load_info->HasManifestPath() &&
            !snapshot->load_info->HasManifestColumn(column_name)) {
            // Default-filled historical columns have no remote projection.
            // Use the regular output path for the entire request so no field
            // disappears from the positional result schema.
            return false;
        }
        take_field_ids.push_back(field_id);
        take_column_names.push_back(std::move(column_name));
    }
    if (take_field_ids.empty()) {
        return false;
    }
    auto needed_columns = std::make_shared<std::vector<std::string>>();
    std::unordered_set<std::string> seen_columns;
    for (const auto& name : take_column_names) {
        if (seen_columns.insert(name).second) {
            needed_columns->push_back(name);
        }
    }

    auto ctx = BuildTakeContext(offsets, size);
    if (SegcoreConfig::default_config().get_reject_remote_vector_output() &&
        has_vector_output) {
        LogTakeFallback("retrieve",
                        id_,
                        size,
                        ctx.unique_offsets.size(),
                        take_field_ids.size(),
                        "reject remote vector output enabled");
        return false;
    }

    double take_elapsed_ms = 0;
    auto table = ExecuteTake(snapshot,
                             ctx.unique_offsets,
                             needed_columns,
                             "retrieve",
                             take_elapsed_ms,
                             op_ctx);
    if (!table) {
        LogTakeFallback("retrieve",
                        id_,
                        size,
                        ctx.unique_offsets.size(),
                        take_field_ids.size(),
                        "take returned no table");
        return false;
    }

    // Cancellation can become observable between reader_->take() returning
    // and the Arrow Concatenate/NormalizeExternalArrow pass below, which
    // can itself be expensive on wide result sets.
    segcore::CheckCancellation(
        op_ctx, id_, "TryTakeForRetrieve(pre-arrow-convert)");

    // Convert Arrow Table columns to DataArray results
    auto fields_data = results->mutable_fields_data();
    auto ids = results->mutable_ids();

    // Build lookup from field_id to index in take_field_ids.
    std::unordered_map<int64_t, size_t> ext_field_idx;
    for (size_t fi = 0; fi < take_field_ids.size(); fi++) {
        ext_field_idx[take_field_ids[fi].get()] = fi;
    }

    // Pre-combine Arrow chunks for each external / function-output column
    std::vector<std::shared_ptr<arrow::Array>> combined_arrays(
        take_field_ids.size());
    // Struct children share the same physical parent, but normalize separately.
    std::unordered_map<std::string, std::shared_ptr<arrow::Array>>
        combined_columns;
    for (size_t fi = 0; fi < take_field_ids.size(); fi++) {
        auto column_name = take_column_names[fi];
        if (auto it = combined_columns.find(column_name);
            it != combined_columns.end()) {
            combined_arrays[fi] = it->second;
            continue;
        }
        auto col = table->GetColumnByName(column_name);
        if (!col || col->num_chunks() == 0) {
            LOG_WARN(
                "[TakeAPI] column '{}' not found in take result for "
                "segment {}",
                column_name,
                id_);
            LogTakeFallback("retrieve",
                            id_,
                            size,
                            ctx.unique_offsets.size(),
                            take_field_ids.size(),
                            fmt::format("missing column '{}'", column_name));
            return false;
        }
        if (col->num_chunks() == 1) {
            combined_arrays[fi] = col->chunk(0);
        } else {
            auto combined_result = arrow::Concatenate(col->chunks());
            if (!combined_result.ok()) {
                LOG_WARN("[TakeAPI] concatenate failed: {}",
                         combined_result.status().ToString());
                LogTakeFallback(
                    "retrieve",
                    id_,
                    size,
                    ctx.unique_offsets.size(),
                    take_field_ids.size(),
                    fmt::format("concatenate failed: {}",
                                combined_result.status().ToString()));
                return false;
            }
            combined_arrays[fi] = *combined_result;
        }
        combined_columns.emplace(column_name, combined_arrays[fi]);
    }

    // Emit fields in plan->field_ids_ order so the positional index
    // matches outputFieldsID in the Proxy's afterReduce.
    for (auto field_id : plan->field_ids_) {
        if (SystemProperty::Instance().IsSystem(field_id)) {
            auto system_type =
                SystemProperty::Instance().GetSystemFieldType(field_id);
            FixedVector<int64_t> output(size);
            milvus::OpContext op_ctx;
            bulk_subscript(&op_ctx, system_type, offsets, size, output.data());
            auto data_array = std::make_unique<DataArray>();
            data_array->set_field_id(field_id.get());
            data_array->set_type(milvus::proto::schema::DataType::Int64);
            auto obj = data_array->mutable_scalars()->mutable_long_data();
            auto data = reinterpret_cast<const int64_t*>(output.data());
            obj->mutable_data()->Add(data, data + size);
            fields_data->AddAllocated(data_array.release());
            continue;
        }

        if (ignore_non_pk && !is_pk_field(field_id)) {
            continue;
        }

        if (snapshot->fields->IsSourceLocationField(field_id)) {
            auto data = bulk_subscript_from_state(
                snapshot, op_ctx, field_id, offsets, size);
            fields_data->AddAllocated(data.release());
            continue;
        }

        auto& field_meta = schema_snapshot->operator[](field_id);

        // External virtual PK field (not manifest-stored, computed on the fly).
        if (is_external_collection &&
            !schema_snapshot->IsExternalManifestStoredField(field_id)) {
            if (is_pk_field(field_id) &&
                field_meta.get_data_type() == DataType::INT64) {
                auto data_array = std::make_unique<DataArray>();
                data_array->set_field_id(field_id.get());
                data_array->set_type(milvus::proto::schema::DataType::Int64);
                auto obj = data_array->mutable_scalars()->mutable_long_data();
                for (int64_t i = 0; i < size; i++) {
                    obj->add_data(GetVirtualPK(id_, offsets[i]));
                }
                if (!ignore_non_pk) {
                    fields_data->AddAllocated(data_array.release());
                }
                if (fill_ids) {
                    auto int_ids = ids->mutable_int_id();
                    for (int64_t i = 0; i < size; i++) {
                        int_ids->add_data(GetVirtualPK(id_, offsets[i]));
                    }
                }
            }
            continue;
        }

        // Convert from take() result
        auto it = ext_field_idx.find(field_id.get());
        if (it == ext_field_idx.end()) {
            continue;
        }
        size_t fi = it->second;
        auto arr = combined_arrays[fi];

        // Normalize external arrow types to Milvus internal format.
        if (is_external_collection) {
            arr = storage::NormalizeExternalArrow(
                arr,
                field_meta,
                false,
                snapshot->fields->get_storage_column_name(field_id));
        }

        auto dynamic_field_names =
            ShouldProjectInternalTakeDynamicField(
                *schema_snapshot, field_id, plan->target_dynamic_fields_)
                ? &plan->target_dynamic_fields_
                : nullptr;
        const std::string* text_lob_path = nullptr;
        if (!is_external_collection &&
            field_meta.get_data_type() == DataType::TEXT) {
            auto path_it = snapshot->runtime->text_lob_paths.find(field_id);
            if (path_it == snapshot->runtime->text_lob_paths.end()) {
                LogTakeFallback(
                    "retrieve",
                    id_,
                    size,
                    ctx.unique_offsets.size(),
                    take_field_ids.size(),
                    fmt::format("missing TEXT LOB path for field {}",
                                field_id.get()));
                results->clear_fields_data();
                results->clear_ids();
                return false;
            }
            text_lob_path = &path_it->second;
        }
        auto data_array = ArrowToDataArray(arr,
                                           field_meta,
                                           ctx.result_mapping,
                                           size,
                                           dynamic_field_names,
                                           text_lob_path);
        if (!data_array) {
            LOG_WARN(
                "[TakeAPI] unsupported data type {} for field '{}', "
                "falling back",
                static_cast<int>(field_meta.get_data_type()),
                take_column_names[fi]);
            LogTakeFallback(
                "retrieve",
                id_,
                size,
                ctx.unique_offsets.size(),
                take_field_ids.size(),
                fmt::format("unsupported data type {} for column '{}'",
                            static_cast<int>(field_meta.get_data_type()),
                            take_column_names[fi]));
            results->clear_fields_data();
            results->clear_ids();
            return false;
        }
        data_array->set_field_id(field_id.get());

        if (fill_ids && is_pk_field(field_id)) {
            switch (field_meta.get_data_type()) {
                case DataType::INT64: {
                    auto int_ids = ids->mutable_int_id();
                    auto& src_data = data_array->scalars().long_data();
                    int_ids->mutable_data()->Add(src_data.data().begin(),
                                                 src_data.data().end());
                    break;
                }
                case DataType::VARCHAR: {
                    auto str_ids = ids->mutable_str_id();
                    auto& src_data = data_array->scalars().string_data();
                    for (auto i = 0; i < src_data.data_size(); ++i) {
                        *(str_ids->mutable_data()->Add()) = src_data.data(i);
                    }
                    break;
                }
                default: {
                    ThrowInfo(DataTypeInvalid,
                              fmt::format("unsupported datatype {}",
                                          field_meta.get_data_type()));
                }
            }
        }

        if (!ignore_non_pk) {
            fields_data->AddAllocated(data_array.release());
        }
    }

    LOG_DEBUG(
        "[TakeAPI] segment {} used take() for {} rows ({} unique), "
        "{} fields, elapsed={:.2f}ms",
        id_,
        size,
        ctx.unique_offsets.size(),
        take_field_ids.size(),
        take_elapsed_ms);
    return true;
}

bool
ChunkedSegmentSealedImpl::TryTakeForSearch(
    const query::Plan* plan,
    const int64_t* seg_offsets,
    int64_t size,
    SearchResult& results,
    std::shared_ptr<const PublishedSegmentState> snapshot,
    milvus::OpContext* op_ctx) const {
    // Fallback for callers without a pinned snapshot (direct tests).
    if (!snapshot) {
        snapshot = CapturePublishedState();
    }
    // The enclosing query owns the Plan through output materialization.
    // Physical snapshots retain data generations, not logical field metadata.
    const auto* schema_snapshot = plan->schema_.get();
    if (size == 0 || !snapshot->use_take_for_output ||
        !plan->take_for_output_allowed_) {
        return false;
    }
    const bool is_external_collection =
        schema_snapshot->is_external_collection();

    // Collect manifest-backed columns. Internal storage v2 uses field-id
    // strings; external collections may use mapped source column names, while
    // milvus-table source fields use field-id strings.
    std::vector<FieldId> take_field_ids;
    std::vector<const FieldMeta*> take_field_metas;
    std::vector<std::string> take_column_names;
    bool has_vector_output = false;
    for (auto field_id : plan->target_entries_) {
        auto& field_meta = schema_snapshot->operator[](field_id);
        if (is_external_collection &&
            !schema_snapshot->IsExternalManifestStoredField(field_id)) {
            continue;
        }
        if (schema_snapshot->is_no_raw_data_mode()) {
            if (IndexHasRawDataFromState(*snapshot, field_id)) {
                continue;
            }
            if (schema_snapshot->IsExternalDataField(field_id)) {
                ThrowNoRawDataUnsupported(field_meta);
            }
        }
        has_vector_output =
            has_vector_output || IsVectorDataType(field_meta.get_data_type());
        if (!snapshot->fields->HasManifestBinding(field_id)) {
            return false;
        }
        auto column_name = snapshot->fields->get_storage_column_name(field_id);
        if (snapshot->load_info && snapshot->load_info->HasManifestPath() &&
            !snapshot->load_info->HasManifestColumn(column_name)) {
            // Default-filled historical columns have no remote projection.
            // Use the regular output path for the entire request so no field
            // disappears from the positional result schema.
            return false;
        }
        take_field_ids.push_back(field_id);
        take_field_metas.push_back(&field_meta);
        take_column_names.push_back(std::move(column_name));
    }
    if (take_field_ids.empty()) {
        return false;
    }
    auto needed_columns = std::make_shared<std::vector<std::string>>();
    std::unordered_set<std::string> seen_columns;
    for (const auto& name : take_column_names) {
        if (seen_columns.insert(name).second) {
            needed_columns->push_back(name);
        }
    }

    auto ctx = BuildTakeContext(seg_offsets, size);
    if (SegcoreConfig::default_config().get_reject_remote_vector_output() &&
        has_vector_output) {
        LogTakeFallback("search",
                        id_,
                        size,
                        ctx.unique_offsets.size(),
                        take_field_ids.size(),
                        "reject remote vector output enabled");
        return false;
    }

    double take_elapsed_ms = 0;
    auto table = ExecuteTake(snapshot,
                             ctx.unique_offsets,
                             needed_columns,
                             "search",
                             take_elapsed_ms,
                             op_ctx);
    if (!table) {
        LogTakeFallback("search",
                        id_,
                        size,
                        ctx.unique_offsets.size(),
                        take_field_ids.size(),
                        "take returned no table");
        return false;
    }

    // Cancellation can become observable between reader_->take() returning
    // and the Arrow Concatenate/NormalizeExternalArrow pass below, which
    // can itself be expensive on wide result sets.
    segcore::CheckCancellation(
        op_ctx, id_, "TryTakeForSearch(pre-arrow-convert)");

    // Convert Arrow Table columns to DataArray and store in SearchResult
    // Cache raw parents only; each child needs its own normalization below.
    std::unordered_map<std::string, std::shared_ptr<arrow::Array>>
        combined_columns;
    std::unordered_map<std::string, size_t> remaining_column_uses;
    for (const auto& name : take_column_names) {
        ++remaining_column_uses[name];
    }
    for (size_t fi = 0; fi < take_field_ids.size(); fi++) {
        auto field_id = take_field_ids[fi];
        auto& field_meta = *take_field_metas[fi];
        auto column_name = take_column_names[fi];
        auto col = table->GetColumnByName(column_name);
        if (!col || col->num_chunks() == 0) {
            LOG_WARN("[TakeAPI] search column '{}' not found for segment {}",
                     column_name,
                     id_);
            LogTakeFallback("search",
                            id_,
                            size,
                            ctx.unique_offsets.size(),
                            take_field_ids.size(),
                            fmt::format("missing column '{}'", column_name));
            return false;
        }

        std::shared_ptr<arrow::Array> arr;
        if (auto it = combined_columns.find(column_name);
            it != combined_columns.end()) {
            arr = it->second;
        } else if (col->num_chunks() == 1) {
            arr = col->chunk(0);
        } else {
            auto combined_result = arrow::Concatenate(col->chunks());
            if (!combined_result.ok()) {
                LogTakeFallback(
                    "search",
                    id_,
                    size,
                    ctx.unique_offsets.size(),
                    take_field_ids.size(),
                    fmt::format("concatenate failed: {}",
                                combined_result.status().ToString()));
                return false;
            }
            arr = *combined_result;
        }
        if (--remaining_column_uses[column_name] > 0) {
            combined_columns.emplace(column_name, arr);
        } else {
            // Do not retain unique columns or parents whose last child is read.
            combined_columns.erase(column_name);
        }

        // Normalize external arrow types to Milvus internal format.
        if (is_external_collection) {
            arr = storage::NormalizeExternalArrow(
                arr,
                field_meta,
                false,
                snapshot->fields->get_storage_column_name(field_id));
        }

        auto dynamic_field_names =
            ShouldProjectInternalTakeDynamicField(
                *schema_snapshot, field_id, plan->target_dynamic_fields_)
                ? &plan->target_dynamic_fields_
                : nullptr;
        const std::string* text_lob_path = nullptr;
        if (!is_external_collection &&
            field_meta.get_data_type() == DataType::TEXT) {
            auto path_it = snapshot->runtime->text_lob_paths.find(field_id);
            if (path_it == snapshot->runtime->text_lob_paths.end()) {
                LogTakeFallback(
                    "search",
                    id_,
                    size,
                    ctx.unique_offsets.size(),
                    take_field_ids.size(),
                    fmt::format("missing TEXT LOB path for field {}",
                                field_id.get()));
                results.output_fields_data_.clear();
                return false;
            }
            text_lob_path = &path_it->second;
        }
        auto data_array = ArrowToDataArray(arr,
                                           field_meta,
                                           ctx.result_mapping,
                                           size,
                                           dynamic_field_names,
                                           text_lob_path);
        if (!data_array) {
            LOG_WARN(
                "[TakeAPI] search: unsupported type {} for '{}', "
                "falling back",
                static_cast<int>(field_meta.get_data_type()),
                column_name);
            LogTakeFallback(
                "search",
                id_,
                size,
                ctx.unique_offsets.size(),
                take_field_ids.size(),
                fmt::format("unsupported data type {} for column '{}'",
                            static_cast<int>(field_meta.get_data_type()),
                            column_name));
            results.output_fields_data_.clear();
            return false;
        }
        data_array->set_field_id(field_id.get());
        results.output_fields_data_[field_id] = std::move(data_array);
    }

    LOG_DEBUG(
        "[TakeAPI] search: segment {} used take() for {} rows ({} unique), "
        "{} fields, elapsed={:.2f}ms",
        id_,
        size,
        ctx.unique_offsets.size(),
        take_field_ids.size(),
        take_elapsed_ms);
    return true;
}

void
ChunkedSegmentSealedImpl::prefetch_vector(milvus::OpContext* op_ctx,
                                          FieldId field_id) const {
    std::shared_lock vector_state_lck(mutex_);
    auto runtime = CaptureRuntimeResourceState();
    auto index_reader = CreateIndexReader(op_ctx, runtime, field_id);
    if (index_reader) {
        const auto* vector =
            dynamic_cast<const index::IVectorReader*>(index_reader.get());
        AssertInfo(vector != nullptr, "invalid vector reader");
        index_reader->Prefetch();
    } else {
        this->prefetch_chunks_locked(op_ctx, field_id);
    }
}
}  // namespace milvus::segcore
