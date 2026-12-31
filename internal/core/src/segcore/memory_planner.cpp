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
#include <cxxabi.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <exception>
#include <future>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "common/Channel.h"
#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/protobuf_utils.h"
#include "folly/ScopeGuard.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "storage/KeyRetriever.h"
#include "storage/LoadContext.h"
#include "storage/LoadSequence.h"
#include "storage/StatusToErrorCode.h"
#include "storage/EntryStreamUtils.h"
#include "storage/ThreadPool.h"
#include "storage/ThreadPools.h"
#include "storage/Util.h"

namespace milvus::segcore {

namespace {

std::atomic<int64_t> FIELD_DATA_LOAD_BATCH_TARGET_BYTES(
    kDefaultFieldDataLoadBatchTargetBytes);
std::atomic<int64_t> FIELD_DATA_READ_WINDOW_BYTES(
    kDefaultFieldDataReadWindowBytes);

int64_t
PositiveBytes(int64_t bytes, int64_t fallback) {
    return bytes > 0 ? bytes : fallback;
}

}  // namespace

int64_t
FieldDataLoadBatchTargetBytes() {
    return PositiveBytes(FIELD_DATA_LOAD_BATCH_TARGET_BYTES.load(),
                         kDefaultFieldDataLoadBatchTargetBytes);
}

int64_t
FieldDataLoadBatchSplitTargetBytes() {
    auto target = FieldDataLoadBatchTargetBytes();
    auto budget_capacity =
        milvus::storage::TransientMemoryBudget::GetLoadTransientBudget()
            .CapacityBytes();
    if (budget_capacity == 0) {
        return target;
    }
    return std::max<int64_t>(
        1, std::min<int64_t>(target, static_cast<int64_t>(budget_capacity)));
}

int64_t
FieldDataReadWindowBytes() {
    return PositiveBytes(FIELD_DATA_READ_WINDOW_BYTES.load(),
                         kDefaultFieldDataReadWindowBytes);
}

namespace {

size_t
CellLoadingOverheadBytes(const CellSpec& cell) {
    auto loading_overhead_size = cell.loading_overhead_size > 0
                                     ? cell.loading_overhead_size
                                     : cell.memory_size;
    AssertInfo(loading_overhead_size > 0,
               "[StorageV2] Cell loading overhead size must be positive, "
               "cid={}, got {}, memory_size={}",
               cell.cid,
               loading_overhead_size,
               cell.memory_size);
    return static_cast<size_t>(loading_overhead_size);
}

int64_t
BatchReaderMemoryLimit(int64_t batch_loaded_memory_bytes,
                       int64_t memory_limit) {
    auto capped = std::min(batch_loaded_memory_bytes, memory_limit);
    return std::max<int64_t>(capped, FieldDataReadWindowBytes());
}

arrow::Result<std::vector<std::shared_ptr<arrow::Table>>>
ReadFileRowGroupBlock(
    const std::shared_ptr<milvus_storage::PreparedParquetFile>& file,
    int64_t rg_offset,
    int64_t rg_count,
    int64_t reader_memory_limit,
    OpContext* ctx = nullptr) {
    ARROW_ASSIGN_OR_RAISE(
        auto reader,
        file->MakeReader(nullptr,
                         reader_memory_limit,
                         milvus::storage::GetArrowReaderProperties()));
    auto close_guard = folly::makeGuard([&reader]() { (void)reader->Close(); });
    ARROW_RETURN_NOT_OK(reader->SetRowGroupOffsetAndCount(rg_offset, rg_count));
    std::vector<std::shared_ptr<arrow::Table>> tables;
    tables.reserve(rg_count);
    for (int64_t i = 0; i < rg_count; ++i) {
        std::shared_ptr<arrow::Table> table;
        if (ctx) {
            static const std::string operation = "ReadFileRowGroupBlock";
            CheckCancellation(ctx, -1, operation);
        }
        ARROW_RETURN_NOT_OK(reader->ReadNextRowGroup(&table));
        tables.push_back(std::move(table));
    }
    return tables;
}

}  // namespace

ParallelDegreeSplitStrategy::ParallelDegreeSplitStrategy(
    uint64_t parallel_degree)
    : parallel_degree_(parallel_degree) {
}

std::vector<RowGroupBlock>
ParallelDegreeSplitStrategy::split(
    const std::vector<int64_t>& input_row_groups) {
    std::vector<RowGroupBlock> blocks;
    if (input_row_groups.empty()) {
        return blocks;
    }

    std::vector<int64_t> sorted_row_groups = input_row_groups;
    std::sort(sorted_row_groups.begin(), sorted_row_groups.end());

    uint64_t actual_parallel_degree = std::min(
        parallel_degree_, static_cast<uint64_t>(sorted_row_groups.size()));
    if (actual_parallel_degree == 0) {
        return blocks;
    }

    // Helper function to create continuous blocks
    auto create_continuous_blocks = [&](size_t max_block_size = SIZE_MAX) {
        std::vector<RowGroupBlock> continuous_blocks;
        int64_t current_start = sorted_row_groups[0];
        int64_t current_count = 1;

        for (size_t i = 1; i < sorted_row_groups.size(); ++i) {
            int64_t next_row_group = sorted_row_groups[i];

            if (next_row_group == current_start + current_count &&
                current_count < max_block_size) {
                current_count++;
                continue;
            }
            continuous_blocks.push_back({current_start, current_count});
            current_start = next_row_group;
            current_count = 1;
        }

        if (current_count > 0) {
            continuous_blocks.push_back({current_start, current_count});
        }
        return continuous_blocks;
    };

    // If row group size is less than parallel degree, split non-continuous groups
    if (sorted_row_groups.size() <= actual_parallel_degree) {
        return create_continuous_blocks();
    }

    // Otherwise, split based on parallel degree
    size_t avg_block_size =
        (sorted_row_groups.size() + actual_parallel_degree - 1) /
        actual_parallel_degree;

    return create_continuous_blocks(avg_block_size);
}

void
LoadWithStrategy(const std::vector<std::string>& remote_files,
                 std::shared_ptr<ArrowReaderChannel> channel,
                 int64_t memory_limit,
                 std::unique_ptr<RowGroupSplitStrategy> strategy,
                 const std::vector<std::vector<int64_t>>& row_group_lists,
                 const milvus_storage::ArrowFileSystemPtr& fs,
                 const std::shared_ptr<arrow::Schema> schema,
                 milvus::proto::common::LoadPriority priority,
                 const PreparedParquetFiles& prepared_files,
                 milvus::OpContext* op_ctx) {
    auto close_channel = folly::makeGuard([&channel] { channel->close(); });
    try {
        CheckCancellation(op_ctx, -1, "LoadWithStrategy");
        AssertInfo(remote_files.size() == row_group_lists.size(),
                   "[StorageV2] Number of remote files must match number of "
                   "row group lists");
        AssertInfo(prepared_files.empty() ||
                       prepared_files.size() == remote_files.size(),
                   "[StorageV2] Prepared files must match remote files");
        auto& pool =
            ThreadPools::GetThreadPool(milvus::PriorityForLoad(priority));

        for (size_t file_idx = 0; file_idx < remote_files.size(); ++file_idx) {
            CheckCancellation(op_ctx, -1, "LoadWithStrategy");
            const auto& file = remote_files[file_idx];
            const auto& row_groups = row_group_lists[file_idx];

            if (row_groups.empty()) {
                continue;
            }

            std::shared_ptr<milvus_storage::PreparedParquetFile> prepared;
            if (prepared_files.empty()) {
                auto result = milvus_storage::PreparedParquetFile::Open(
                    fs, file, milvus::storage::GetReaderProperties());
                if (!result.ok()) {
                    ThrowInfo(milvus::storage::ArrowStatusToErrorCode(
                                  result.status()),
                              "[StorageV2] Failed to prepare file {}: {}",
                              file,
                              result.status().ToString());
                }
                prepared = std::move(result).ValueOrDie();
            } else {
                prepared = prepared_files[file_idx];
            }
            AssertInfo(prepared != nullptr,
                       "[StorageV2] Prepared file {} is null",
                       file);

            // Use provided strategy to split row groups
            auto blocks = strategy->split(row_groups);

            LOG_INFO("[StorageV2] split row groups into blocks: {} for file {}",
                     blocks.size(),
                     file);

            // Create and submit tasks for each block
            std::vector<std::future<std::shared_ptr<milvus::ArrowDataWrapper>>>
                futures;
            futures.reserve(blocks.size());
            auto drain_futures = folly::makeGuard(
                [&futures]() { milvus::storage::DrainFutures(futures); });

            auto reader_memory_limit = std::max<int64_t>(
                memory_limit / blocks.size(), FILE_SLICE_SIZE.load());

            for (const auto& block : blocks) {
                CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                futures.emplace_back(pool.Submit([block,
                                                  prepared,
                                                  file,
                                                  file_idx,
                                                  schema,
                                                  reader_memory_limit,
                                                  op_ctx]() {
                    CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                    auto result = prepared->MakeReader(
                        schema,
                        reader_memory_limit,
                        milvus::storage::GetArrowReaderProperties());
                    if (!result.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(
                                      result.status()),
                                  "[StorageV2] Failed to create row group "
                                  "reader: {}",
                                  result.status().ToString());
                    }
                    auto row_group_reader = result.ValueOrDie();
                    auto close_guard = folly::makeGuard([&row_group_reader]() {
                        (void)row_group_reader->Close();
                    });
                    auto status = row_group_reader->SetRowGroupOffsetAndCount(
                        block.offset, block.count);
                    if (!status.ok()) {
                        ThrowInfo(
                            milvus::storage::ArrowStatusToErrorCode(status),
                            "[StorageV2] Failed to set row group offset "
                            "and count {} and {} with error {}",
                            block.offset,
                            block.count,
                            status.ToString());
                    }
                    auto ret = std::make_shared<ArrowDataWrapper>();
                    for (int64_t i = 0; i < block.count; ++i) {
                        CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                        std::shared_ptr<arrow::Table> table;
                        auto status =
                            row_group_reader->ReadNextRowGroup(&table);
                        if (!status.ok()) {
                            ThrowInfo(
                                milvus::storage::ArrowStatusToErrorCode(status),
                                "[StorageV2] Failed to read row group "
                                "{} from file {} with error {}",
                                block.offset + i,
                                file,
                                status.ToString());
                        }
                        ret->arrow_tables.push_back(
                            {file_idx,
                             static_cast<size_t>(block.offset + i),
                             table});
                    }
                    return ret;
                }));
            }

            for (auto& future : futures) {
                CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                auto field_data = future.get();
                CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                channel->push(field_data);
            }
        }
    } catch (std::exception& e) {
        LOG_INFO("[StorageV2] failed to load data from remote: {}", e.what());
        // Rethrow the original exception object: `throw e;` would copy-construct
        // a plain std::exception (slicing off SegcoreError and its error code),
        // so the cgo boundary's dynamic_cast could no longer recover the typed
        // code and every failure here would collapse to UnexpectedError.
        throw;
    }
}

bool
TryReadGrowingRowGroups(
    const std::vector<std::string>& paths,
    const PreparedParquetFiles& files,
    proto::common::LoadPriority priority,
    OpContext* ctx,
    const std::function<void(size_t, const arrow::Table&)>& consume,
    const std::function<void(size_t)>& finish) {
    if (files.size() < 2) {
        return false;
    }
    AssertInfo(paths.size() == files.size(),
               "[StorageV2] Prepared files must match binlog paths");
    // Keep the existing block splitter for large, unknown or multi-group files.
    for (const auto& file : files) {
        const auto& groups = file->row_group_metadata();
        if (groups.size() != 1 || groups.Get(0).memory_size() == 0 ||
            groups.Get(0).memory_size() >
                kDefaultFieldDataLoadBatchTargetBytes) {
            return false;
        }
    }

    static const std::string operation = "TryReadGrowingRowGroups";
    auto check_cancel = [&] { CheckCancellation(ctx, -1, operation); };
    storage::LoadContext load(ctx, priority);
    auto& pool = ThreadPools::GetThreadPool(
        PriorityForLoad(ResolveLoadPriority(&load.ctx)));
    storage::ScopedLoadSequence sequence(&load.ctx, &pool);
    auto& budget = storage::TransientMemoryBudget::GetLoadTransientBudget();
    folly::CancellationSource failed;
    const auto admission_token = folly::cancellation_token_merge(
        load.ctx.cancellation_token, failed.getToken());
    std::array<std::future<void>, kGrowingReadWindow> pending;
    // Workers borrow the prepared files and conversion callback.
    auto drain = folly::makeGuard([&] { storage::DrainFutures(pending); });
    SCOPE_FAIL {
        failed.requestCancellation();
    };
    size_t next = 0;
    auto collect = [&] {
        pending[next % pending.size()].get();
        if (finish && !failed.isCancellationRequested()) {
            finish(next);
        }
        ++next;
    };
    size_t index = 0;
    for (; index < files.size(); ++index) {
        if (index - next == pending.size()) {
            collect();
        }
        const auto bytes =
            files[index]->row_group_metadata().Get(0).memory_size();
        if (!budget.AcquireUntil(bytes, admission_token)) {
            // Collect the failed future below so admission cancellation cannot
            // mask the worker's original exception.
            if (failed.isCancellationRequested()) {
                break;
            }
            ThrowInfo(ErrorCode::FollyCancel,
                      "Growing row group admission cancelled");
        }
        auto release =
            folly::makeGuard([&budget, bytes] { budget.Release(bytes); });
        // A worker can fail while admission waits for its reservation.
        if (failed.isCancellationRequested()) {
            break;
        }
        auto signal = folly::makeGuard(
            [failed]() mutable { failed.requestCancellation(); });
        auto& slot = pending[index % pending.size()];
        slot = pool.Submit([&,
                            index,
                            bytes,
                            release = std::move(release),
                            signal = std::move(signal)]() mutable {
            // A rejected submission destroys the guard without entering this
            // body. On worker failure, signal before returning the reservation.
            auto worker_release = std::move(release);
            auto failure = std::move(signal);
            if (failed.isCancellationRequested()) {
                return;
            }
            check_cancel();
            auto tables = ReadFileRowGroupBlock(files[index], 0, 1, bytes, ctx);
            if (!tables.ok()) {
                ThrowInfo(storage::ArrowStatusToErrorCode(tables.status()),
                          "[StorageV2] Failed to read growing file {}: {}",
                          paths[index],
                          tables.status().ToString());
            }
            if (failed.isCancellationRequested()) {
                return;
            }
            check_cancel();
            consume(index, *tables.ValueOrDie().front());
            failure.dismiss();
        });
    }
    while (next < index) {
        collect();
    }
    check_cancel();
    return true;
}

std::vector<CellLoadFuture>
LoadCellBatchAsync(milvus::OpContext* op_ctx,
                   std::vector<CellSpec> cell_specs,
                   BatchReaderFactory reader_factory,
                   int64_t memory_limit,
                   CellFinalizeFunc finalize_cell) {
    if (cell_specs.empty()) {
        return {};
    }

    // Sort by (file_idx, local_rg_offset) for IO merging
    std::sort(cell_specs.begin(),
              cell_specs.end(),
              [](const CellSpec& a, const CellSpec& b) {
                  if (a.file_idx != b.file_idx) {
                      return a.file_idx < b.file_idx;
                  }
                  return a.local_rg_offset < b.local_rg_offset;
              });

    for (const auto& spec : cell_specs) {
        AssertInfo(spec.memory_size > 0,
                   "[StorageV2] CellSpec cid={} has memory_size={}, "
                   "callers must provide actual memory size",
                   spec.cid,
                   spec.memory_size);
    }

    // Group consecutive, same-key cells into batches for IO merging
    struct CellBatch {
        size_t file_idx;
        int64_t rg_offset;
        int64_t rg_count;
        int64_t batch_loaded_memory_bytes = 0;
        size_t batch_loading_overhead_bytes = 0;
        std::vector<CellSpec> cells;
    };

    auto batch_limit_bytes =
        static_cast<size_t>(std::max<int64_t>(memory_limit, 1));
    std::vector<CellBatch> batches;
    CellBatch current{};

    for (const auto& spec : cell_specs) {
        auto cell_loading_overhead_bytes = CellLoadingOverheadBytes(spec);
        bool should_split = false;
        if (!current.cells.empty()) {
            bool batch_full =
                current.batch_loading_overhead_bytes > batch_limit_bytes ||
                cell_loading_overhead_bytes >
                    batch_limit_bytes - current.batch_loading_overhead_bytes;
            if (spec.file_idx != current.file_idx ||
                spec.local_rg_offset != current.rg_offset + current.rg_count ||
                batch_full) {
                should_split = true;
            }
        }
        if (should_split) {
            batches.push_back(std::move(current));
            current = {};
        }
        if (current.cells.empty()) {
            current.file_idx = spec.file_idx;
            current.rg_offset = spec.local_rg_offset;
            current.rg_count = 0;
            current.batch_loaded_memory_bytes = 0;
            current.batch_loading_overhead_bytes = 0;
        }
        current.rg_count += spec.rg_count;
        current.batch_loaded_memory_bytes += spec.memory_size;
        if (cell_loading_overhead_bytes >
            std::numeric_limits<size_t>::max() -
                current.batch_loading_overhead_bytes) {
            current.batch_loading_overhead_bytes =
                std::numeric_limits<size_t>::max();
        } else {
            current.batch_loading_overhead_bytes += cell_loading_overhead_bytes;
        }
        current.cells.push_back(spec);
    }
    if (!current.cells.empty()) {
        batches.push_back(std::move(current));
    }

    if (batches.empty()) {
        return {};
    }

    LOG_DEBUG(
        "[StorageV2] LoadCellBatchAsync: {} cells -> {} batches "
        "(memory_limit={}MB, budget_capacity={}MB, read_window={}MB)",
        cell_specs.size(),
        batches.size(),
        memory_limit >> 20,
        milvus::storage::TransientMemoryBudget::GetLoadTransientBudget()
                .CapacityBytes() >>
            20,
        FieldDataReadWindowBytes() >> 20);

    const auto priority =
        cachinglayer::LoadAdmissionController::ResolvePriority(op_ctx);
    auto& pool = ThreadPools::GetThreadPool(milvus::PriorityForLoad(priority));
    storage::ScopedLoadSequence load_sequence(op_ctx, &pool);
    auto shared_factory =
        std::make_shared<BatchReaderFactory>(std::move(reader_factory));
    auto shared_finalizer =
        std::make_shared<CellFinalizeFunc>(std::move(finalize_cell));
    AssertInfo(static_cast<bool>(*shared_finalizer),
               "[StorageV2] LoadCellBatchAsync requires a cell finalizer");

    std::vector<CellLoadFuture> futures;
    futures.reserve(batches.size());
    // Submitted tasks borrow op_ctx and the translator until the caller takes over.
    SCOPE_FAIL {
        storage::DrainFutures(futures);
    };

    auto append_failed_future = [&](std::exception_ptr error) {
        std::promise<LoadedCellBatch> promise;
        futures.emplace_back(promise.get_future());
        promise.set_exception(std::move(error));
    };

    for (auto& batch : batches) {
        auto batch_loading_overhead_bytes = batch.batch_loading_overhead_bytes;
        auto reader_memory_limit = BatchReaderMemoryLimit(
            batch.batch_loaded_memory_bytes, memory_limit);
        auto& budget =
            milvus::storage::TransientMemoryBudget::GetLoadTransientBudget();
        auto cancellation_token =
            op_ctx ? op_ctx->cancellation_token : folly::CancellationToken();
        auto budget_admitted = budget.AcquireUntil(batch_loading_overhead_bytes,
                                                   cancellation_token);
        if (!budget_admitted) {
            // AcquireUntil waits for budget and returns false only when the
            // caller's lifecycle ends before admission.
            append_failed_future(std::make_exception_ptr(SegcoreError(
                ErrorCode::FollyCancel, "LoadCellBatchAsync cancelled")));
            continue;
        }

        auto release_guard =
            folly::makeGuard([&budget, batch_loading_overhead_bytes]() {
                budget.Release(batch_loading_overhead_bytes);
            });
        try {
            futures.emplace_back(pool.Submit([batch = std::move(batch),
                                              shared_factory,
                                              release_guard =
                                                  std::move(release_guard),
                                              reader_memory_limit,
                                              shared_finalizer,
                                              op_ctx]() mutable {
                // This guard is declared before the Arrow table locals below,
                // so their shared backing buffers are destroyed before the
                // batch reservation is released. Moving the captured guard
                // also releases it before the result future is consumed.
                auto worker_release_guard = std::move(release_guard);
                CheckCancellation(op_ctx, -1, "LoadCellBatchAsync");

                auto tables_result = (*shared_factory)(batch.file_idx,
                                                       batch.rg_offset,
                                                       batch.rg_count,
                                                       reader_memory_limit);
                if (!tables_result.ok()) {
                    auto error =
                        milvus_storage::ToSegcoreError(tables_result.status());
                    ThrowInfo(error.get_error_code(),
                              "[StorageV2] Failed to read batch: {}",
                              error.what());
                }
                auto all_tables = std::move(tables_result).ValueOrDie();
                AssertInfo(
                    all_tables.size() == static_cast<size_t>(batch.rg_count),
                    "reader returns less tables than expected, batch rg "
                    "count: {}, result size: {}",
                    batch.rg_count,
                    all_tables.size());
                CheckCancellation(op_ctx, -1, "LoadCellBatchAsync");

                int64_t table_offset = 0;
                LoadedCellBatch loaded_cells;
                loaded_cells.reserve(batch.cells.size());
                for (const auto& cell : batch.cells) {
                    CheckCancellation(op_ctx, -1, "LoadCellBatchAsync");
                    std::vector<std::shared_ptr<arrow::Table>> cell_tables;
                    cell_tables.reserve(cell.rg_count);
                    for (int64_t i = 0; i < cell.rg_count; ++i) {
                        cell_tables.push_back(
                            std::move(all_tables[table_offset + i]));
                    }
                    table_offset += cell.rg_count;
                    auto chunk = (*shared_finalizer)(cell_tables, cell.cid);
                    cell_tables.clear();
                    CheckCancellation(op_ctx, -1, "LoadCellBatchAsync");
                    loaded_cells.push_back({cell.cid, std::move(chunk)});
                }
                return loaded_cells;
            }));
        } catch (...) {
            append_failed_future(std::current_exception());
        }
    }

    return futures;
}

std::vector<std::pair<int64_t, std::unique_ptr<GroupChunk>>>
CollectCellBatches(OpContext* ctx,
                   int64_t segment_id,
                   const std::string& key,
                   const std::string& operation,
                   const std::vector<int64_t>& cids,
                   std::vector<CellLoadFuture>& futures) {
    std::unordered_map<int64_t, std::unique_ptr<GroupChunk>> completed;
    completed.reserve(cids.size());
    for (auto& future : futures) {
        auto batch = future.get();
        for (auto& cell : batch) {
            CheckCancellation(ctx, segment_id, operation);
            AssertInfo(cell.chunk != nullptr,
                       "[StorageV2] translator {} cell {} is not finalized by "
                       "batch task",
                       key,
                       cell.cid);
            completed[cell.cid] = std::move(cell.chunk);
        }
    }

    std::vector<std::pair<int64_t, std::unique_ptr<GroupChunk>>> cells;
    cells.reserve(cids.size());
    for (auto cid : cids) {
        auto it = completed.find(cid);
        AssertInfo(it != completed.end(),
                   "[StorageV2] translator {} cell {} not loaded",
                   key,
                   cid);
        cells.emplace_back(cid, std::move(it->second));
    }
    return cells;
}

BatchReaderFactory
MakeFileReaderFactory(PreparedParquetFiles prepared_files) {
    return [files = std::move(prepared_files)](size_t batch_key,
                                               int64_t rg_offset,
                                               int64_t total_rg_count,
                                               int64_t reader_memory_limit)
               -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        AssertInfo(batch_key < files.size() && files[batch_key] != nullptr,
                   "[StorageV2] Missing prepared file for batch {}",
                   batch_key);
        const auto& file = files[batch_key];
        return ReadFileRowGroupBlock(
            file, rg_offset, total_rg_count, reader_memory_limit);
    };
}

BatchReaderFactory
MakeChunkReaderFactory(
    std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader) {
    return [chunk_reader](size_t /*batch_key*/,
                          int64_t rg_offset,
                          int64_t total_rg_count,
                          int64_t /*reader_memory_limit*/)
               -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        std::vector<int64_t> rg_indices(total_rg_count);
        std::iota(rg_indices.begin(), rg_indices.end(), rg_offset);
        ARROW_ASSIGN_OR_RAISE(
            auto batches,
            chunk_reader->get_chunks(rg_indices, /*parallelism=*/1));
        std::vector<std::shared_ptr<arrow::Table>> tables;
        tables.reserve(batches.size());
        for (auto& batch : batches) {
            ARROW_ASSIGN_OR_RAISE(
                auto table,
                arrow::Table::FromRecordBatches({std::move(batch)}));
            tables.push_back(std::move(table));
        }
        return tables;
    };
}

}  // namespace milvus::segcore
