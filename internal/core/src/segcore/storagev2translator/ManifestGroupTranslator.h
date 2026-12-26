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
#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "cachinglayer/StreamingTranslator.h"
#include "cachinglayer/Translator.h"
#include "cachinglayer/Utils.h"
#include "common/ChunkTarget.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/GroupChunk.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "milvus-storage/reader.h"
#include "pb/common.pb.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev2translator/GroupCTMeta.h"

namespace milvus::segcore::storagev2translator {

using ColumnSizeEstimateMatrix = std::vector<std::vector<uint64_t>>;

struct ColumnSizeEstimateResult {
    std::shared_ptr<const ColumnSizeEstimateMatrix> sizes;
    std::string error;
};

/**
 * @brief Fetch the complete column-by-chunk estimate matrix once.
 */
[[nodiscard]] ColumnSizeEstimateResult
FetchColumnSizeEstimates(milvus_storage::api::ChunkReader& chunk_reader);

/**
 * @brief Translator for loading column groups from milvus storage manifest
 *
 * This class implements the Translator interface to load column group data
 * from milvus storage v2 format. It reads chunks from a ChunkReader and
 * translates them into GroupChunk objects for caching.
 */
class ManifestGroupTranslator
    : public milvus::cachinglayer::Translator<milvus::GroupChunk>,
      public milvus::cachinglayer::StreamingTranslator<milvus::GroupChunk> {
    using CellResults = std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<value_type>>>;

 public:
    /**
     * @brief Construct a translator for a column group
     *
     * @param segment_id ID of the segment being loaded
     * @param group_chunk_type Type of the group chunk
     * @param column_group_index Index of the column group within the segment
     * @param chunk_reader Reader for accessing chunks from storage
     * @param field_metas Metadata for all fields in this column group
     * @param physical_column_field_ids Schema-resolved physical-to-logical
     * field mapping
     * @param column_group_columns Logical column-group names in estimate order
     * @param projected_columns Physical column names projected by chunk_reader
     * @param use_mmap Whether to use memory mapping for data loading
     * @param mmap_populate Whether to populate data into memory mapping
     * @param mmap_dir_path Directory path for memory mapping
     * @param num_fields Total number of fields in the column group
     * @param load_priority Priority level for loading operations
     * @param eager_load Whether this translator represents eager loading
     * @param warmup_policy Cache warmup policy for produced chunks
     * @param cache_key_suffix Optional suffix that disambiguates lazy entries
     * @param fallback_bytes_per_row Sampled fallback estimate in bytes per row
     * @param shard Insert channel associated with the loaded data
     * @param column_size_estimate Optional pre-fetched per-column size matrix
     * @param enable_async_load Whether to use the Storage V3 async pipeline
     */
    ManifestGroupTranslator(
        int64_t segment_id,
        GroupChunkType group_chunk_type,
        int64_t column_group_index,
        std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader,
        const std::unordered_map<FieldId, FieldMeta>& field_metas,
        std::unordered_map<std::string, std::vector<FieldId>>
            physical_column_field_ids,
        const std::vector<std::string>& column_group_columns,
        const std::vector<std::string>& projected_columns,
        bool use_mmap,
        bool mmap_populate,
        const std::string& mmap_dir_path,
        int64_t num_fields,
        milvus::proto::common::LoadPriority load_priority,
        bool eager_load,
        const std::string& warmup_policy,
        const std::string& cache_key_suffix = "",
        int64_t fallback_bytes_per_row = 0,
        std::string shard = "",
        std::optional<ColumnSizeEstimateResult> column_size_estimate =
            std::nullopt,
        MmapChunkWritebackMode writeback_mode =
            MmapChunkWritebackMode::Disabled,
        bool enable_async_load = false,
        OrdinaryStructProjections struct_projections = {});
    ~ManifestGroupTranslator() = default;

    /**
     * @brief Get the total number of cells (chunks) in this column group
     *
     * @return Number of chunks available in the chunk reader
     */
    size_t
    num_cells() const override;

    /**
     * @brief Map a unit ID to its corresponding cell ID
     *
     * For this translator, the mapping is identical (uid == cid).
     *
     * @param uid Unit ID to map
     * @return Corresponding cell ID
     */
    milvus::cachinglayer::cid_t
    cell_id_of(milvus::cachinglayer::uid_t uid) const override;

    /**
     * @brief Estimate memory and disk usage for a cell
     *
     * Returns resource usage estimates for loading a specific chunk.
     * For mmap mode, reserves double the disk space for temporary files.
     *
     * @param cid Cell ID to estimate
     * @return Pair of (memory_usage, disk_usage) for loading and storage
     */
    milvus::cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override;

    /**
     * @brief Get the cache key for this translator
     *
     * @return Cache key in format "seg_{segment_id}_cg_{column_group_index}"
     */
    const std::string&
    key() const override;

    /**
     * @brief Load specified cells (chunks) from storage
     *
     * Reads the requested chunks from the chunk reader and converts them
     * to GroupChunk objects containing field data.
     *
     * @param ctx Optional operation context used for cancellation
     * @param cids List of cell IDs to load
     * @return Vector of (cell_id, GroupChunk) pairs
     */
    std::vector<std::pair<milvus::cachinglayer::cid_t,
                          std::unique_ptr<milvus::GroupChunk>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<milvus::cachinglayer::cid_t>& cids) override;

    folly::coro::Task<void>
    load_cells(OpContext* ctx,
               const std::vector<cachinglayer::cid_t>& cids,
               Publish publish,
               bool speculative) override;

    // Borrows ctx/cids and this translator until all issued loading work drains.
    // Synchronous transport may still block; async transport suspends on I/O.
    folly::coro::Task<CellResults>
    get_cells_async(milvus::OpContext* ctx,
                    const std::vector<cachinglayer::cid_t>& cids) override;

    /**
     * @brief Get the metadata object for this translator
     *
     * @return Pointer to the GroupCTMeta metadata
     */
    milvus::cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

    /**
     * @brief Calculate total storage bytes needed for loading cells
     *
     * Sums up the storage size for all requested cells, with a minimum
     * size of 1MB per cell.
     *
     * @param cids List of cell IDs
     * @return Total storage bytes required
     */
    int64_t
    cells_storage_bytes(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override {
        constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
        int64_t total_size = 0;

        for (auto cid : cids) {
            assert(cid < meta_.chunk_memory_size_.size());
            total_size +=
                std::max(meta_.chunk_memory_size_[cid], MIN_STORAGE_BYTES);
        }
        return total_size;
    }

 private:
    using CellResult = std::pair<milvus::cachinglayer::cid_t,
                                 std::unique_ptr<milvus::GroupChunk>>;

    folly::coro::Task<CellResults>
    load_impl(OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids,
              Publish publish,
              bool speculative);

    // Awaits admission and HIGH/LOW tasks while retaining synchronous reads.
    folly::coro::Task<CellResults>
    get_cells_legacy(milvus::OpContext* ctx,
                     const std::vector<milvus::cachinglayer::cid_t>& cids,
                     std::vector<milvus::segcore::CellSpec> cell_specs,
                     const Publish& publish,
                     bool speculative) const;

    // Loads cells through the Storage V3 coroutine pipeline.
    folly::coro::Task<CellResults>
    get_cells_via_async_pipeline(
        milvus::OpContext* ctx,
        std::vector<milvus::segcore::CellSpec> cell_specs,
        Publish publish,
        bool speculative) const;

    /**
     * @brief Load a cell from multiple Arrow Tables
     *
     * Converts multiple Arrow Tables (from row groups) into a single
     * GroupChunk containing merged field data for all columns.
     *
     * @param tables Arrow Tables from row groups
     * @param cid Cell ID of the chunk being loaded
     * @param priority Effective priority for this load, including mmap writes
     * @return GroupChunk containing the loaded field data
     */
    std::unique_ptr<milvus::GroupChunk>
    load_group_chunk(const std::vector<std::shared_ptr<arrow::Table>>& tables,
                     milvus::cachinglayer::cid_t cid,
                     milvus::proto::common::LoadPriority priority) const;

    // Returns peak transient bytes needed to materialize one cell.
    int64_t
    loading_overhead_bytes(int64_t cell_size) const;

    int64_t segment_id_;
    GroupChunkType group_chunk_type_;
    int64_t column_group_index_;
    std::string key_;
    std::unordered_map<FieldId, FieldMeta> field_metas_;
    std::unordered_map<std::string, std::vector<FieldId>>
        physical_column_field_ids_;
    OrdinaryStructProjections struct_projections_;
    std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader_;

    GroupCTMeta meta_;
    bool use_mmap_;
    bool mmap_populate_;
    bool has_array_field_{false};
    std::string mmap_dir_path_;
    MmapChunkWritebackMode writeback_mode_;
    milvus::proto::common::LoadPriority load_priority_{
        milvus::proto::common::LoadPriority::HIGH};
    bool enable_async_load_{false};
    // Estimation and every reload use the same async window size.
    const int64_t async_read_window_bytes_;
};

}  // namespace milvus::segcore::storagev2translator
