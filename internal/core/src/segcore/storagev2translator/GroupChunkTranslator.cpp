// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#include "storage/LoadScheduling.h"
#include "segcore/storagev2translator/GroupChunkTranslator.h"

#include <assert.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "arrow/api.h"
#include "cachinglayer/Utils.h"
#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/GroupChunk.h"
#include "common/Types.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "mmap/Types.h"
#include "segcore/InsertRecord.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/EntryStreamUtils.h"
#include "storage/KeyRetriever.h"
#include "storage/StatusToErrorCode.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/LoadConfig.h"
#include "storage/Util.h"
#include "storage/LoadContext.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore::storagev2translator {

// Monotonic counter to generate unique mmap file paths across translator
// instances. When a column group is replaced (e.g., via ApplyLoadDiff), the new
// translator must write to a different file path than the old one. Otherwise the
// FileWriter's O_TRUNC truncates the file while the old translator's MAP_SHARED
// mmap is still active, causing SIGBUS on concurrent reads.
static std::atomic<uint64_t> g_mmap_path_generation{0};

GroupChunkTranslator::GroupChunkTranslator(
    int64_t segment_id,
    GroupChunkType group_chunk_type,
    const std::unordered_map<FieldId, FieldMeta>& field_metas,
    FieldDataInfo column_group_info,
    milvus_storage::ArrowFileSystemPtr fs,
    std::vector<std::string> insert_files,
    std::vector<milvus_storage::RowGroupMetadataVector>&& row_group_meta_list,
    bool use_mmap,
    bool mmap_populate,
    int64_t num_fields,
    milvus::proto::common::LoadPriority load_priority,
    const std::string& warmup_policy,
    MmapChunkWritebackMode writeback_mode,
    bool force_one_row_group_per_cell,
    SkipMetricsByField skip_metrics_by_field)
    : segment_id_(segment_id),
      group_chunk_type_(group_chunk_type),
      key_([&]() {
          switch (group_chunk_type) {
              case GroupChunkType::DEFAULT:
                  return fmt::format(
                      "seg_{}_cg_{}", segment_id, column_group_info.field_id);
              case GroupChunkType::JSON_KEY_STATS:
                  AssertInfo(
                      column_group_info.main_field_id != INVALID_FIELD_ID,
                      "main field id is not set for json key stats group "
                      "chunk");
                  return fmt::format("seg_{}_jks_{}_cg_{}",
                                     segment_id,
                                     column_group_info.main_field_id,
                                     column_group_info.field_id);
          }
          ThrowInfo(ErrorCode::UnexpectedError,
                    "unknown group chunk type: {}",
                    static_cast<int>(group_chunk_type));
      }()),
      field_metas_(field_metas),
      column_group_info_(column_group_info),
      fs_(std::move(fs)),
      insert_files_(std::move(insert_files)),
      row_group_meta_list_(std::move(row_group_meta_list)),
      meta_(num_fields,
            use_mmap ? milvus::cachinglayer::StorageType::DISK
                     : milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::IDENTICAL,
            milvus::segcore::getCellDataType(
                /* is_vector */
                [&]() {
                    for (const auto& [fid, field_meta] : field_metas_) {
                        if (IsVectorDataType(field_meta.get_data_type())) {
                            return true;
                        }
                    }
                    return false;
                }(),
                /* is_index */ false),
            // Use getCacheWarmupPolicy to resolve: user setting > global config
            milvus::segcore::getCacheWarmupPolicy(
                warmup_policy,
                /* is_vector */
                [&]() {
                    for (const auto& [fid, field_meta] : field_metas_) {
                        if (IsVectorDataType(field_meta.get_data_type())) {
                            return true;
                        }
                    }
                    return false;
                }(),
                /* is_index */ false),
            /* support_eviction */ true,
            column_group_info.shard),
      use_mmap_(use_mmap),
      mmap_populate_(mmap_populate),
      has_array_field_(std::any_of(field_metas_.begin(),
                                   field_metas_.end(),
                                   [](const auto& field) {
                                       return field.second.get_data_type() ==
                                              DataType::ARRAY;
                                   })),
      writeback_mode_(writeback_mode),
      load_priority_(load_priority) {
    AssertInfo(insert_files_.size() == row_group_meta_list_.size(),
               "[StorageV2] Files must match row group metadata");
    // Build prefix sum for O(1) lookup in get_cid_from_file_and_row_group_index
    file_row_group_prefix_sum_.reserve(row_group_meta_list_.size() + 1);
    file_row_group_prefix_sum_.push_back(
        0);  // Base case: 0 row groups before first file
    size_t total_row_groups = 0;
    for (const auto& file_metas : row_group_meta_list_) {
        total_row_groups += file_metas.size();
        file_row_group_prefix_sum_.push_back(file_row_group_prefix_sum_.back() +
                                             file_metas.size());
    }

    // Collect row group sizes and row counts
    std::vector<int64_t> row_group_row_counts;
    std::vector<int64_t> row_group_sizes;
    row_group_sizes.reserve(total_row_groups);
    row_group_row_counts.reserve(total_row_groups);
    for (const auto& row_group_meta : row_group_meta_list_) {
        for (int i = 0; i < row_group_meta.size(); ++i) {
            row_group_sizes.push_back(row_group_meta.Get(i).memory_size());
            row_group_row_counts.push_back(row_group_meta.Get(i).row_num());
        }
    }

    // Build cell mapping: cells DO NOT span files — each cell's row groups
    // come entirely from one file. Derive row-groups-per-cell from the
    // runtime-configurable target cell byte size so avg cell size ≈ target.
    const int64_t cell_target_size_bytes = GetCellTargetSizeBytes();
    meta_.total_row_groups_ = total_row_groups;
    // force_one_row_group_per_cell is the caller's single snapshot of the
    // stats-skip-index flag for this load. When set, force exactly one row
    // group per cell so the per-row-group footer statistics that back the skip
    // index are 1:1 with cache cells: the skip check (which judges per cell)
    // needs no cross-row-group aggregation and cannot produce a false negative.
    // Trade-off: while enabled, cells are as fine as one row group.
    const size_t rgs_per_cell =
        force_one_row_group_per_cell
            ? 1
            : ComputeRowGroupsPerCell(row_group_sizes, cell_target_size_bytes);
    size_t global_rg_offset = 0;
    for (const auto& rg_meta : row_group_meta_list_) {
        size_t file_rg_count = rg_meta.size();
        for (size_t local_start = 0; local_start < file_rg_count;
             local_start += rgs_per_cell) {
            size_t local_end =
                std::min(local_start + rgs_per_cell, file_rg_count);
            meta_.cell_row_group_ranges_.push_back(
                {global_rg_offset + local_start, global_rg_offset + local_end});
        }
        global_rg_offset += file_rg_count;
    }

    size_t num_cells = meta_.cell_row_group_ranges_.size();

    // GroupCTMeta owns the positional rule; publishing through it keeps a
    // future Storage V3 / Vortex producer from having to restate it.
    meta_.InstallSkipMetrics(std::move(skip_metrics_by_field), num_cells, key_);

    // Merge row groups into group chunks(cache cells)
    meta_.num_rows_until_chunk_.reserve(num_cells + 1);
    meta_.num_rows_until_chunk_.push_back(0);
    meta_.chunk_memory_size_.reserve(num_cells);

    int64_t cumulative_rows = 0;
    for (size_t cell_id = 0; cell_id < num_cells; ++cell_id) {
        auto [start, end] = meta_.get_row_group_range(cell_id);
        int64_t cell_size = 0;
        for (size_t i = start; i < end; ++i) {
            cumulative_rows += row_group_row_counts[i];
            cell_size += row_group_sizes[i];
        }
        meta_.num_rows_until_chunk_.push_back(cumulative_rows);
        meta_.chunk_memory_size_.push_back(cell_size);
    }

    if (!(meta_.num_rows_until_chunk_.back() == column_group_info_.row_count)) {
        ThrowInfo(
            ErrorCode::DataFormatBroken,
            fmt::format(
                "[StorageV2] data lost while loading column group {}: found "
                "num rows {} but expected {}",
                column_group_info_.field_id,
                meta_.num_rows_until_chunk_.back(),
                column_group_info_.row_count));
    }

    LOG_INFO(
        "[StorageV2] translator {} merged {} row groups into {} cells "
        "(cell_target_size_bytes={})",
        key_,
        total_row_groups,
        num_cells,
        cell_target_size_bytes);

    // This legacy loader always uses synchronous workers. In async mode its
    // scratch remains request-local rather than borrowing admission limits.
    if (!milvus::storage::LoadAsyncReadEnabled() &&
        !meta_.chunk_memory_size_.empty()) {
        int64_t max_cell_sz = *std::max_element(
            meta_.chunk_memory_size_.begin(), meta_.chunk_memory_size_.end());
        auto max_overhead_size = loading_overhead_bytes(max_cell_sz);
        auto max_memory_runtime_unit =
            std::max(FieldDataLoadBatchTargetBytes(), max_overhead_size);
        auto max_file_runtime_unit =
            std::max(FieldDataLoadBatchTargetBytes(), max_cell_sz);
        const auto executor_slots =
            milvus::storage::InitialLoadOverheadExecutorSlots();
        auto memory_group =
            milvus::cachinglayer::LoadMemoryOverheadController::GetInstance()
                .GetOrCreate(executor_slots);
        meta_.loading_overhead_config =
            milvus::cachinglayer::LoadingOverheadConfig{
                milvus::cachinglayer::LoadingOverheadGroupBinding{
                    std::move(memory_group), max_memory_runtime_unit},
                use_mmap_
                    ? std::make_optional(
                          milvus::cachinglayer::LoadingOverheadGroupBinding{
                              milvus::cachinglayer::LoadFileOverheadController::
                                  GetInstance()
                                      .GetOrCreate(executor_slots),
                              max_file_runtime_unit})
                    : std::nullopt};
    }
}

GroupChunkTranslator::~GroupChunkTranslator() {
}

size_t
GroupChunkTranslator::num_cells() const {
    return meta_.chunk_memory_size_.size();
}

milvus::cachinglayer::cid_t
GroupChunkTranslator::cell_id_of(milvus::cachinglayer::uid_t uid) const {
    return uid;
}

CellSpec
GroupChunkTranslator::cell_spec(int64_t cid) const {
    auto [rg_start, rg_end] = meta_.get_row_group_range(cid);
    auto [file_idx, local_off] = get_file_and_row_group_offset(rg_start);
    return {cid,
            file_idx,
            static_cast<int64_t>(local_off),
            static_cast<int64_t>(rg_end - rg_start),
            meta_.chunk_memory_size_[cid],
            loading_overhead_bytes(meta_.chunk_memory_size_[cid], false)};
}

milvus::cachinglayer::LoadingResourceUsage
GroupChunkTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    int64_t cell_bytes = 0;
    int64_t overhead_bytes = 0;
    for (const auto cid : cids) {
        assert(cid < meta_.chunk_memory_size_.size());
        const auto size = meta_.chunk_memory_size_[cid];
        cell_bytes += size;
        overhead_bytes += loading_overhead_bytes(size, false);
    }
    if (use_mmap_ && !cids.empty()) {
        constexpr auto scratch = ChunkWritePlan::kMaxBufferBytes;
        const auto sizer =
            CellBatchSizer(FieldDataLoadBatchSplitTargetBytes(), scratch);
        overhead_bytes +=
            scratch * CountCellBatches(cids, sizer, false, [this](auto cid) {
                return cell_spec(cid);
            });
    }
    const cachinglayer::ResourceUsage overhead{overhead_bytes,
                                               use_mmap_ ? cell_bytes : 0};
    return {use_mmap_ ? cachinglayer::ResourceUsage{0, cell_bytes}
                      : cachinglayer::ResourceUsage{cell_bytes, 0},
            meta_.loading_overhead_config ? cachinglayer::ResourceUsage{}
                                          : overhead,
            meta_.loading_overhead_config ? overhead
                                          : cachinglayer::ResourceUsage{}};
}

const std::string&
GroupChunkTranslator::key() const {
    return key_;
}

std::pair<size_t, size_t>
GroupChunkTranslator::get_file_and_row_group_offset(
    size_t global_row_group_idx) const {
    const auto end = std::upper_bound(file_row_group_prefix_sum_.begin(),
                                      file_row_group_prefix_sum_.end(),
                                      global_row_group_idx);
    AssertInfo(end != file_row_group_prefix_sum_.end(),
               "[StorageV2] translator {} global_row_group_idx {} is out "
               "of range. Total row groups across all files: {}",
               key_,
               global_row_group_idx,
               file_row_group_prefix_sum_.back());
    const size_t file_idx = end - file_row_group_prefix_sum_.begin() - 1;
    return {file_idx,
            global_row_group_idx - file_row_group_prefix_sum_[file_idx]};
}

milvus::cachinglayer::cid_t
GroupChunkTranslator::get_global_row_group_idx(size_t file_idx,
                                               size_t row_group_idx) const {
    AssertInfo(file_idx < file_row_group_prefix_sum_.size() - 1,
               fmt::format("[StorageV2] translator {} file_idx {} is out of "
                           "range. Total files: {}",
                           key_,
                           file_idx,
                           file_row_group_prefix_sum_.size() - 1));

    size_t file_start = file_row_group_prefix_sum_[file_idx];
    size_t file_end = file_row_group_prefix_sum_[file_idx + 1];
    AssertInfo(row_group_idx < file_end - file_start,
               fmt::format("[StorageV2] translator {} row_group_idx {} is out "
                           "of range for file {}. "
                           "Total row groups in file: {}",
                           key_,
                           row_group_idx,
                           file_idx,
                           file_end - file_start));

    return file_start + row_group_idx;
}

std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<milvus::GroupChunk>>>
GroupChunkTranslator::get_cells(milvus::OpContext* ctx,
                                const std::vector<cachinglayer::cid_t>& cids) {
    return folly::coro::blockingWait(get_cells_async(ctx, cids));
}

folly::coro::Task<std::vector<
    std::pair<cachinglayer::cid_t, std::unique_ptr<milvus::GroupChunk>>>>
GroupChunkTranslator::get_cells_async(
    milvus::OpContext* ctx, const std::vector<cachinglayer::cid_t>& cids) {
    storage::LoadContext operation(
        ctx,
        load_priority_,
        co_await folly::coro::co_current_cancellation_token);
    ctx = &operation.ctx;
    const auto priority = ResolveLoadPriority(ctx);
    const auto order = storage::GetLoadOrder(
        co_await folly::coro::co_current_executor, ctx, priority);
    CheckCancellation(ctx, segment_id_, "GroupChunkTranslator::get_cells()");

    std::vector<std::pair<milvus::cachinglayer::cid_t,
                          std::unique_ptr<milvus::GroupChunk>>>
        cells;
    cells.reserve(cids.size());

    if (cids.empty()) {
        co_return cells;
    }

    auto max_cid = *std::max_element(cids.begin(), cids.end());
    if (max_cid >= meta_.chunk_memory_size_.size()) {
        ThrowInfo(
            ErrorCode::UnexpectedError,
            "[StorageV2] translator {} cid {} is out of range. Total cells: {}",
            key_,
            max_cid,
            meta_.chunk_memory_size_.size());
    }

    // Build CellSpec for each requested cid
    std::vector<milvus::segcore::CellSpec> cell_specs;
    cell_specs.reserve(cids.size());
    for (auto cid : cids) cell_specs.push_back(cell_spec(cid));

    // Submit cell-batch loading tasks
    // Preserve file_idx while preparing only files touched by this operation.
    // Batch tasks share the contexts, but the translator never retains them.
    auto& pool = ThreadPools::GetExecutor(PriorityForLoad(priority));
    auto prepare =
        folly::via(&pool, [this, ctx, &cell_specs] {
            PreparedParquetFiles prepared_files(insert_files_.size());
            for (const auto& spec : cell_specs) {
                if (prepared_files[spec.file_idx]) {
                    continue;
                }
                CheckCancellation(
                    ctx, segment_id_, "GroupChunkTranslator::prepare");
                const auto& path = insert_files_[spec.file_idx];
                auto result = milvus_storage::PreparedParquetFile::Open(
                    fs_, path, storage::GetReaderProperties());
                if (!result.ok()) {
                    ThrowInfo(storage::ArrowStatusToErrorCode(result.status()),
                              "[StorageV2] Failed to prepare file {}: {}",
                              path,
                              result.status().ToString());
                }
                prepared_files[spec.file_idx] = std::move(result).ValueOrDie();
            }
            return prepared_files;
        }).semi();
    // Issued blocking I/O must finish before the borrowed context/specs unwind.
    auto prepared_files = co_await folly::coro::co_withCancellation(
        folly::CancellationToken{}, std::move(prepare));
    CheckCancellation(ctx, segment_id_, "GroupChunkTranslator::prepare");
    auto factory =
        milvus::segcore::MakeFileReaderFactory(std::move(prepared_files));
    auto finalize_cell =
        [this, priority, order, token = operation.cancellation_token](
            const std::vector<std::shared_ptr<arrow::Table>>& tables,
            int64_t cid) {
            return load_group_chunk(
                tables,
                static_cast<milvus::cachinglayer::cid_t>(cid),
                priority,
                {token, order});
        };
    auto loaded_batches = co_await milvus::segcore::LoadCellBatchesAsync(
        ctx,
        std::move(cell_specs),
        std::move(factory),
        FieldDataLoadBatchSplitTargetBytes(),
        load_priority_,
        std::move(finalize_cell),
        use_mmap_ ? ChunkWritePlan::kMaxBufferBytes : 0);

    LOG_INFO(
        "[StorageV2] translator {} completed {} batch tasks for column group "
        "{}",
        key_,
        loaded_batches.size(),
        column_group_info_.field_id);

    std::unordered_map<cachinglayer::cid_t, std::unique_ptr<milvus::GroupChunk>>
        completed_cells;
    completed_cells.reserve(cids.size());

    for (auto& loaded_cells : loaded_batches) {
        for (auto& loaded_cell : loaded_cells) {
            CheckCancellation(
                ctx, segment_id_, "GroupChunkTranslator::get_cells()");
            AssertInfo(loaded_cell.chunk != nullptr,
                       "[StorageV2] translator {} cell {} is not finalized by "
                       "batch task",
                       key_,
                       loaded_cell.cid);
            completed_cells[loaded_cell.cid] = std::move(loaded_cell.chunk);
        }
    }

    for (auto cid : cids) {
        auto it = completed_cells.find(cid);
        AssertInfo(
            it != completed_cells.end(),
            fmt::format(
                "[StorageV2] translator {} cell {} not loaded", key_, cid));
        cells.emplace_back(cid, std::move(it->second));
    }

    co_return cells;
}

std::unique_ptr<milvus::GroupChunk>
GroupChunkTranslator::load_group_chunk(
    const std::vector<std::shared_ptr<arrow::Table>>& tables,
    const milvus::cachinglayer::cid_t cid,
    milvus::proto::common::LoadPriority priority,
    const ChunkWriteContext& context) {
    assert(!tables.empty());
    // Use the first table's schema as reference for field iteration
    const auto& schema = tables[0]->schema();

    // Collect field info and merge array vectors from all tables
    std::vector<FieldId> field_ids;
    field_ids.reserve(schema->num_fields());
    std::vector<FieldMeta> field_metas;
    field_metas.reserve(schema->num_fields());
    std::vector<arrow::ArrayVector> array_vecs;
    array_vecs.reserve(schema->num_fields());

    for (int i = 0; i < schema->num_fields(); ++i) {
        AssertInfo(schema->field(i)->metadata()->Contains(
                       milvus_storage::ARROW_FIELD_ID_KEY),
                   "[StorageV2] translator {} field id not found in metadata "
                   "for field {}",
                   key_,
                   schema->field(i)->name());
        auto field_id = std::stoll(schema->field(i)
                                       ->metadata()
                                       ->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                       ->data());

        auto fid = milvus::FieldId(field_id);
        if (fid == RowFieldID) {
            // ignore row id field
            continue;
        }
        auto it = field_metas_.find(fid);
        if (it == field_metas_.end()) {
            // Skip fields not in field_metas (e.g., dropped fields)
            LOG_INFO(
                "[StorageV2] translator {} skips field {} not in field_metas",
                key_,
                fid.get());
            continue;
        }
        const auto& field_meta = it->second;

        // Merge array vectors from all tables for this field
        // All tables in a cell come from the same column group with consistent schema
        arrow::ArrayVector merged_array_vec;
        for (const auto& table : tables) {
            const arrow::ArrayVector& array_vec = table->column(i)->chunks();
            merged_array_vec.insert(
                merged_array_vec.end(), array_vec.begin(), array_vec.end());
        }

        field_ids.push_back(fid);
        field_metas.push_back(field_meta);
        array_vecs.push_back(std::move(merged_array_vec));
    }

    std::unordered_map<FieldId, std::shared_ptr<Chunk>> chunks;
    if (!use_mmap_) {
        chunks = create_group_chunk(
            field_ids, field_metas, array_vecs, mmap_populate_);
    } else {
        // Use a unique generation suffix to avoid file path collision when a
        // column group is replaced.  Without this, the new FileWriter would
        // O_TRUNC the same file that the old translator's MAP_SHARED mmap
        // still references, causing SIGBUS on concurrent reads.
        auto gen =
            g_mmap_path_generation.fetch_add(1, std::memory_order_relaxed);
        std::filesystem::path filepath;
        switch (group_chunk_type_) {
            case GroupChunkType::DEFAULT:
                filepath =
                    std::filesystem::path(column_group_info_.mmap_dir_path) /
                    fmt::format("seg_{}_cg_{}_{}_{}",
                                segment_id_,
                                column_group_info_.field_id,
                                cid,
                                gen);
                break;
            case GroupChunkType::JSON_KEY_STATS:
                filepath =
                    std::filesystem::path(column_group_info_.mmap_dir_path) /
                    fmt::format("seg_{}_jks_{}_cg_{}_{}_{}",
                                segment_id_,
                                column_group_info_.main_field_id,
                                column_group_info_.field_id,
                                cid,
                                gen);
                break;
            default:
                ThrowInfo(ErrorCode::UnexpectedError,
                          "unknown group chunk type: {}",
                          static_cast<uint8_t>(group_chunk_type_));
        }
        // Error-code overload: the throwing one escapes this async producer
        // as a plain filesystem_error and lands on the future/CGo boundary as
        // a permanent UnexpectedError, so a transient ENOSPC/EACCES would
        // never be retried or rerouted.
        std::error_code mkdir_ec;
        std::filesystem::create_directories(filepath.parent_path(), mkdir_ec);
        if (mkdir_ec) {
            ThrowInfo(ErrorCode::FileCreateFailed,
                      "failed to create chunk directory {}: {}",
                      filepath.parent_path().string(),
                      mkdir_ec.message());
        }
        chunks = create_group_chunk(field_ids,
                                    field_metas,
                                    array_vecs,
                                    mmap_populate_,
                                    filepath.string(),
                                    priority,
                                    writeback_mode_,
                                    context);
    }
    return std::make_unique<milvus::GroupChunk>(std::move(chunks));
}

int64_t
GroupChunkTranslator::loading_overhead_bytes(int64_t cell_size,
                                             bool include_staging) const {
    const int64_t multiplier = has_array_field_ ? 2 : 1;
    const int64_t write_buffers =
        use_mmap_ && include_staging ? ChunkWritePlan::kMaxBufferBytes : 0;
    // Reserve both staging blocks even when the selected backend uses only one.
    if (cell_size >
        (std::numeric_limits<int64_t>::max() - write_buffers) / multiplier) {
        return std::numeric_limits<int64_t>::max();
    }
    return cell_size * multiplier + write_buffers;
}

}  // namespace milvus::segcore::storagev2translator
