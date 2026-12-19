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

#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/FieldMeta.h"

#include "folly/coro/Task.h"
#include "common/Channel.h"
#include "common/FieldData.h"
#include "common/GroupChunk.h"
#include "common/OpContext.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/reader.h"

namespace milvus::segcore {

using PreparedParquetFiles =
    std::vector<std::shared_ptr<milvus_storage::PreparedParquetFile>>;

struct RowGroupBlock {
    int64_t offset;  // Start offset of the row group block
    int64_t count;   // Number of row groups in this block

    bool
    operator==(const RowGroupBlock& other) const {
        return offset == other.offset && count == other.count;
    }
};

// Strategy interface for row group splitting
class RowGroupSplitStrategy {
 public:
    virtual ~RowGroupSplitStrategy() = default;
    virtual std::vector<RowGroupBlock>
    split(const std::vector<int64_t>& input_row_groups) = 0;
};

// Parallel degree based splitting strategy
class ParallelDegreeSplitStrategy : public RowGroupSplitStrategy {
 public:
    explicit ParallelDegreeSplitStrategy(uint64_t parallel_degree);
    std::vector<RowGroupBlock>
    split(const std::vector<int64_t>& input_row_groups) override;

 private:
    uint64_t parallel_degree_;
};

/**
 * Load storage v2 files with specified strategy. The number of row group readers is determined by the strategy.
 *
 * @param remote_files: list of remote files
 * @param channel: channel to store the loaded data
 * @param memory_limit: memory limit for each chunk
 * @param strategy: strategy to split row groups
 * @param row_group_lists: list of row group lists
 * @param schema: schema of the data, if not provided, storage v2 will read all columns of the files.
 * @param prepared_files: contexts from metadata discovery, in remote_files order.
 * If omitted, prepare each file once before splitting it into reader tasks.
 * @param op_ctx: optional operation context for cooperative cancellation.
 */
void
LoadWithStrategy(const std::vector<std::string>& remote_files,
                 std::shared_ptr<ArrowReaderChannel> channel,
                 int64_t memory_limit,
                 std::unique_ptr<RowGroupSplitStrategy> strategy,
                 const std::vector<std::vector<int64_t>>& row_group_lists,
                 const milvus_storage::ArrowFileSystemPtr& fs,
                 const std::shared_ptr<arrow::Schema> schema = nullptr,
                 milvus::proto::common::LoadPriority priority =
                     milvus::proto::common::LoadPriority::HIGH,
                 const PreparedParquetFiles& prepared_files = {},
                 milvus::OpContext* op_ctx = nullptr);

// ---- Cell-batch loading ----

constexpr int64_t kDefaultFieldDataLoadBatchTargetBytes =
    DEFAULT_FIELD_MAX_MEMORY_LIMIT / 4;

constexpr int64_t kDefaultFieldDataReadWindowBytes =
    DEFAULT_INDEX_FILE_SLICE_SIZE;

int64_t
FieldDataLoadBatchTargetBytes();

int64_t
FieldDataLoadBatchSplitTargetBytes();

int64_t
FieldDataReadWindowBytes();

// Cells finalize serially within each batch or window.
size_t
MmapWriteScratchBytes(const std::unordered_map<FieldId, FieldMeta>& fields,
                      int64_t max_rows);

// Includes ARRAY preparation and optionally the per-batch write buffers.
int64_t
CellLoadingOverhead(int64_t bytes, bool has_array, int64_t scratch = 0);

// A cell specification: identifies a cell's location within a specific file.
struct CellSpec {
    int64_t cid;              // cell id
    size_t file_idx;          // index into the remote_files list
    int64_t local_rg_offset;  // file-local row group start offset
    int64_t rg_count;         // number of row groups in this cell
    int64_t memory_size = 0;  // estimated final loaded memory in bytes
    int64_t loading_overhead_size =
        0;  // extra transient bytes during loading; 0 = memory_size
};

// Runtime planning and cache estimates traverse cells in file/row-group order.
// The first cell always fits, even when it exceeds the target by itself.
class CellBatchSizer {
 public:
    explicit CellBatchSizer(size_t limit, size_t scratch = 0)
        : limit_(limit - std::min(limit, scratch)) {
    }

    bool
    StartsBatch(const CellSpec& cell, size_t bytes) {
        const bool start = bytes > remaining_ || cell.file_idx != file_ ||
                           cell.local_rg_offset != end_;
        if (start)
            remaining_ = limit_;
        remaining_ -= std::min(remaining_, bytes);
        file_ = cell.file_idx;
        end_ = cell.local_rg_offset + cell.rg_count;
        return start;
    }

 private:
    const size_t limit_;
    size_t remaining_{0};
    size_t file_{0};
    int64_t end_{-1};
};

// Return loaded and transient bytes. Each mmap batch owns one scratch area.
// Only file-backed requests need the physical order and row-group boundaries.
template <typename GetCell>
std::pair<int64_t, int64_t>
EstimateCellLoadBytes(const std::vector<int64_t>& ids,
                      const std::vector<int64_t>& sizes,
                      bool has_array,
                      size_t scratch,
                      std::optional<size_t> async_window,
                      GetCell get_cell) {
    int64_t data = 0;
    int64_t overhead = 0;
    if (scratch == 0 || ids.empty()) {
        for (const auto id : ids) {
            assert(id >= 0 && static_cast<size_t>(id) < sizes.size());
            data += sizes[id];
            overhead += CellLoadingOverhead(sizes[id], has_array);
        }
        return {data, overhead};
    }

    // Both translators assign cell IDs in physical order.
    std::vector<int64_t> sorted;
    if (!std::is_sorted(ids.begin(), ids.end())) {
        sorted = ids;
        std::sort(sorted.begin(), sorted.end());
    }
    auto sizer =
        async_window
            ? CellBatchSizer(*async_window)
            : CellBatchSizer(FieldDataLoadBatchSplitTargetBytes(), scratch);
    for (const auto id : sorted.empty() ? ids : sorted) {
        assert(id >= 0 && static_cast<size_t>(id) < sizes.size());
        const auto cell = get_cell(id);
        data += cell.memory_size;
        overhead += cell.loading_overhead_size;
        if (sizer.StartsBatch(
                cell,
                async_window ? cell.memory_size : cell.loading_overhead_size))
            overhead += scratch;
    }
    return {data, overhead};
}

// One contiguous batch, shared by sealed loading and growing recovery.
struct CellLoadBatch {
    size_t file_idx;
    int64_t rg_offset;
    int64_t rg_count;
    int64_t batch_loaded_memory_bytes = 0;
    size_t batch_loading_overhead_bytes = 0;
    std::vector<CellSpec> cells;
};

// Sorts cells by file/offset and groups neighbors by estimated transient bytes.
// A cell larger than the positive split target occupies its own batch.
[[nodiscard]] std::vector<CellLoadBatch>
PlanCellLoadBatches(std::vector<CellSpec> cell_specs,
                    int64_t memory_limit,
                    size_t finalization_scratch_bytes = 0);

struct LoadedCell {
    int64_t cid;
    std::unique_ptr<milvus::GroupChunk> chunk;
};

using LoadedCellBatch = std::vector<LoadedCell>;

// Creates a batch reader for a range of contiguous row groups.
// Returns all row groups as a vector of tables in one call.
// batch_key: grouping key (file_idx for files, 0 for single reader)
// rg_offset: start row group index for this batch
// total_rg_count: total row groups across all cells in this batch
// reader_memory_limit: per-reader window size for this batch
using BatchReaderFactory =
    std::function<arrow::Result<std::vector<std::shared_ptr<arrow::Table>>>(
        size_t batch_key,
        int64_t rg_offset,
        int64_t total_rg_count,
        int64_t reader_memory_limit)>;

using CellFinalizeFunc = std::function<std::unique_ptr<milvus::GroupChunk>(
    const std::vector<std::shared_ptr<arrow::Table>>& tables, int64_t cid)>;

/**
 * Sort cells by (file_idx, local_rg_offset) and group contiguous cells into
 * batches using memory_limit as the loading-overhead split target. Await
 * admission and HIGH/LOW worker completion, including cell finalization,
 * for every batch.
 * The reader window is capped by memory_limit, with FieldDataReadWindowBytes()
 * as its minimum.
 * Owns specs and callbacks; op_ctx and references captured by callbacks remain
 * borrowed until completion. On failure or cancellation, drains all issued work
 * before propagating the error. Results preserve planned batch order.
 */
folly::coro::Task<std::vector<LoadedCellBatch>>
LoadCellBatchesAsync(milvus::OpContext* op_ctx,
                     std::vector<CellSpec> cell_specs,
                     BatchReaderFactory reader_factory,
                     int64_t memory_limit,
                     milvus::proto::common::LoadPriority priority,
                     CellFinalizeFunc finalize_cell,
                     size_t finalization_scratch_bytes = 0);

/**
 * Creates a BatchReaderFactory that reads from Parquet files via
 * independent readers from caller-prepared files. The factory retains the file
 * contexts across batch tasks; it shares plaintext footers but no reader state.
 */
BatchReaderFactory
MakeFileReaderFactory(PreparedParquetFiles prepared_files);

/**
 * Creates a BatchReaderFactory that reads from a ChunkReader via batch
 * get_chunks(). Row groups are loaded in a single IO call for IO merging
 * and returned as a vector of tables. The factory captures the shared_ptr
 * by value, extending the ChunkReader's lifetime automatically.
 */
BatchReaderFactory
MakeChunkReaderFactory(
    std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader);

}  // namespace milvus::segcore
