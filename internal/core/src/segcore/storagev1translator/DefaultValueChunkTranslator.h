// Copyright (C) 2019-2025 Zilliz. All rights reserved.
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

#include <stdint.h>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cachinglayer/Translator.h"
#include "cachinglayer/Utils.h"
#include "common/Chunk.h"
#include "common/ChunkWriter.h"
#include "common/StructElementOffsets.h"
#include "common/Types.h"
#include "common/FieldMeta.h"
#include "common/OpContext.h"
#include "mmap/Types.h"
#include "segcore/storagev1translator/ChunkTranslator.h"

namespace milvus::segcore::storagev1translator {

/// @brief Peak cell construction, retained buffers and cell mapping costs.
struct DefaultLoadEstimate {
    uint64_t cell_bytes{0};
    uint64_t retained_bytes{0};
    uint64_t metadata_bytes{0};
};

// This is to support add field.
class DefaultValueChunkTranslator
    : public milvus::cachinglayer::Translator<milvus::Chunk> {
    using CellResults = std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<value_type>>>;

 public:
    // Supply the element count only when a local text build scans a struct child.
    static DefaultLoadEstimate
    EstimateLoadCost(
        const FieldMeta& field,
        uint64_t rows,
        std::optional<uint64_t> struct_text_elements = std::nullopt);

    DefaultValueChunkTranslator(
        int64_t segment_id,
        FieldMeta field_meta,
        FieldDataInfo field_data_info,
        bool use_mmap,
        bool mmap_populate,
        const std::string& warmup_policy,
        MmapChunkWritebackMode writeback_mode,
        std::shared_ptr<const IStructElementOffsets> struct_offsets = nullptr);
    ~DefaultValueChunkTranslator() override;
    size_t
    num_cells() const override;
    milvus::cachinglayer::cid_t
    cell_id_of(milvus::cachinglayer::uid_t uid) const override;
    milvus::cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override;
    const std::string&
    key() const override;
    std::vector<
        std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<milvus::cachinglayer::cid_t>& cids) override;

    // Shared buffers complete inline; per-cell mmap construction awaits local I/O.
    // Borrows this translator and cids until completion.
    folly::coro::Task<CellResults>
    get_cells_async(milvus::OpContext* ctx,
                    const std::vector<cachinglayer::cid_t>& cids) override;

    milvus::cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

    int64_t
    cells_storage_bytes(
        const std::vector<milvus::cachinglayer::cid_t>& cids) const override {
        return 0;
    }

    int64_t
    value_size() const;

    // preferred bytes per cell when splitting default-value column
    static constexpr int64_t kTargetCellBytes = 64 * 1024;  // 64KB

 private:
    // Build a ChunkBuffer for the given number of rows
    // Parent struct row validity of a backfilled struct sub-field row.
    bool
    struct_row_is_valid(int64_t row) const;

    milvus::ChunkBuffer
    build_buffer_for_rows(int64_t row_begin,
                          int64_t num_rows,
                          const std::string& suffix) const;

    // total rows of this field in the segment
    int64_t total_rows_{0};

    // Number of rows in the primary cell (all full-sized cells).
    // The last cell may contain fewer rows.
    int64_t primary_cell_rows_{0};

    // Shared chunk buffer for primary cells (all have primary_cell_rows_).
    std::optional<milvus::ChunkBuffer> primary_buffer_;

    // Separate buffer for tail cell if it has different row count.
    // Only used for variable-length types where buffer layout depends on row count.
    std::optional<milvus::ChunkBuffer> tail_buffer_;
    int64_t tail_cell_rows_{0};

    // Whether this field type can share buffers across cells with different
    // row counts. True for fixed-width types, false for variable-length types
    // (String, JSON, Array, etc.) because their buffer layout depends on row count.
    bool can_share_buffer_{true};

    int64_t segment_id_;
    int64_t field_id_;
    std::string key_;
    bool use_mmap_;
    bool mmap_populate_;
    MmapChunkWritebackMode writeback_mode_;
    std::string mmap_dir_path_;
    CTMeta meta_;
    milvus::FieldMeta field_meta_;
    std::shared_ptr<const IStructElementOffsets> struct_offsets_;
};

}  // namespace milvus::segcore::storagev1translator
