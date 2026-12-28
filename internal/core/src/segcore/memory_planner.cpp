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
#include <atomic>
#include <cstddef>
#include <exception>
#include <folly/futures/Future.h>
#include <memory>
#include <numeric>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "cachinglayer/StreamingTranslator.h"
#include "common/Channel.h"
#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "folly/ScopeGuard.h"
#include "folly/OperationCancelled.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/WithCancellation.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "monitor/QueryMetrics.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "storage/EntryStreamUtils.h"
#include "storage/KeyRetriever.h"
#include "storage/LoadConfig.h"
#include "storage/LoadScheduling.h"
#include "storage/StatusToErrorCode.h"
#include "storage/ThreadPools.h"
#include "cachinglayer/LoadAdmissionController.h"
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

class ScopedLoadAdmission {
 public:
    ScopedLoadAdmission() = default;
    explicit ScopedLoadAdmission(cachinglayer::LoadAdmissionLease lease)
        : lease_(std::move(lease)) {
    }
    ScopedLoadAdmission(cachinglayer::LoadAdmissionController* controller,
                        cachinglayer::LoadAdmissionRequest request)
        : controller_(controller), request_(request) {
    }
    ScopedLoadAdmission(const ScopedLoadAdmission&) = delete;
    ScopedLoadAdmission&
    operator=(const ScopedLoadAdmission&) = delete;
    ScopedLoadAdmission(ScopedLoadAdmission&& other) noexcept
        : lease_(std::move(other.lease_)),
          controller_(std::exchange(other.controller_, nullptr)),
          request_(other.request_) {
    }
    ScopedLoadAdmission&
    operator=(ScopedLoadAdmission&& other) noexcept {
        if (this != &other) {
            Release();
            lease_ = std::move(other.lease_);
            controller_ = std::exchange(other.controller_, nullptr);
            request_ = other.request_;
        }
        return *this;
    }
    ~ScopedLoadAdmission() {
        Release();
    }

    void
    Release() {
        lease_.Release();
        if (auto* controller = std::exchange(controller_, nullptr)) {
            controller->Release(request_);
        }
    }

 private:
    cachinglayer::LoadAdmissionLease lease_;
    cachinglayer::LoadAdmissionController* controller_{nullptr};
    cachinglayer::LoadAdmissionRequest request_{};
};

std::shared_ptr<milvus_storage::PreparedParquetFile>
OpenParquetFile(const milvus_storage::ArrowFileSystemPtr& fs,
                const std::string& file) {
    auto result = milvus_storage::PreparedParquetFile::Open(
        fs, file, storage::GetReaderProperties());
    if (!result.ok()) {
        ThrowInfo(storage::ArrowStatusToErrorCode(result.status()),
                  "[StorageV2] Failed to prepare file {}: {}",
                  file,
                  result.status().ToString());
    }
    return std::move(result).ValueOrDie();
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
        milvus::cachinglayer::LoadAdmissionController::GetInstance()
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
    int64_t reader_memory_limit) {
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

    // Otherwise, split based on parallel degree
    size_t avg_block_size =
        (sorted_row_groups.size() + actual_parallel_degree - 1) /
        actual_parallel_degree;

    return create_continuous_blocks(avg_block_size);
}

PreparedParquetFiles
PrepareGrowingParquetFiles(const std::vector<std::string>& files,
                           const milvus_storage::ArrowFileSystemPtr& fs,
                           proto::common::LoadPriority priority,
                           OpContext* ctx,
                           int64_t segment_id,
                           int64_t column_group_id) {
    static const std::string operation = "PrepareGrowingParquetFiles";
    auto check_cancel = [&] {
        CheckCancellation(ctx, segment_id, column_group_id, operation);
    };
    if (!storage::LoadAsyncReadEnabled() || files.empty()) {
        PreparedParquetFiles prepared;
        prepared.reserve(files.size());
        for (const auto& file : files) {
            check_cancel();
            prepared.push_back(OpenParquetFile(fs, file));
        }
        return prepared;
    }

    check_cancel();
    priority = ResolveLoadPriority(ctx, priority);
    auto& pool = ThreadPools::GetExecutor(PriorityForLoad(priority));
    auto executor = storage::ResolveLoadExecutor(
        folly::getKeepAliveToken(&pool), ctx, priority);
    auto open = [&](const std::string& file)
        -> folly::coro::Task<PreparedParquetFiles::value_type> {
        // collectAllWindowed keeps iterating after a sibling fails.
        const auto& token = co_await folly::coro::co_current_cancellation_token;
        storage::ThrowIfCancelled(token, operation);
        // Without a yield, the first worker can open every file inline.
        co_await folly::coro::co_reschedule_on_current_executor;
        auto lease = co_await storage::AcquireMetadataLoadSlotAsync(priority);
        storage::ThrowIfCancelled(token, operation);
        co_return OpenParquetFile(fs, file);
    };
    constexpr size_t kMaxConcurrentFooterReads = 4;
    auto tasks = files | std::views::transform(open);
    auto batch = folly::coro::collectAllWindowed(std::move(tasks),
                                                 kMaxConcurrentFooterReads);
    auto token = ctx ? ctx->cancellation_token : folly::CancellationToken{};
    auto prepared = folly::coro::blockingWait(folly::coro::co_withExecutor(
        std::move(executor),
        folly::coro::co_withCancellation(std::move(token), std::move(batch))));
    check_cancel();
    return prepared;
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
            ThreadPools::GetExecutor(milvus::PriorityForLoad(priority));

        for (size_t file_idx = 0; file_idx < remote_files.size(); ++file_idx) {
            CheckCancellation(op_ctx, -1, "LoadWithStrategy");
            const auto& file = remote_files[file_idx];
            const auto& row_groups = row_group_lists[file_idx];

            if (row_groups.empty()) {
                continue;
            }

            auto prepared = prepared_files.empty() ? OpenParquetFile(fs, file)
                                                   : prepared_files[file_idx];
            AssertInfo(prepared != nullptr,
                       "[StorageV2] Prepared file {} is null",
                       file);

            // Use provided strategy to split row groups
            auto blocks = strategy->split(row_groups);

            LOG_INFO("[StorageV2] split row groups into blocks: {} for file {}",
                     blocks.size(),
                     file);

            // Create and submit tasks for each block
            std::vector<
                folly::SemiFuture<std::shared_ptr<milvus::ArrowDataWrapper>>>
                futures;
            futures.reserve(blocks.size());
            // A failed submit/read/get must not leave sibling readers running
            // after the producer future completes or closes its channel.
            auto join_readers = folly::makeGuard(
                [&futures] { milvus::storage::DrainFutures(futures); });

            auto reader_memory_limit = std::max<int64_t>(
                memory_limit / blocks.size(), FILE_SLICE_SIZE.load());

            for (const auto& block : blocks) {
                CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                futures.emplace_back(
                    folly::via(
                        &pool,
                        [block,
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
                                ThrowInfo(
                                    milvus::storage::ArrowStatusToErrorCode(
                                        result.status()),
                                    "[StorageV2] Failed to create row group "
                                    "reader: {}",
                                    result.status().ToString());
                            }
                            auto row_group_reader = result.ValueOrDie();
                            auto close_guard =
                                folly::makeGuard([&row_group_reader]() {
                                    (void)row_group_reader->Close();
                                });
                            auto status =
                                row_group_reader->SetRowGroupOffsetAndCount(
                                    block.offset, block.count);
                            if (!status.ok()) {
                                ThrowInfo(
                                    milvus::storage::ArrowStatusToErrorCode(
                                        status),
                                    "[StorageV2] Failed to set row group "
                                    "offset "
                                    "and count {} and {} with error {}",
                                    block.offset,
                                    block.count,
                                    status.ToString());
                            }
                            auto ret = std::make_shared<ArrowDataWrapper>();
                            for (int64_t i = 0; i < block.count; ++i) {
                                CheckCancellation(
                                    op_ctx, -1, "LoadWithStrategy");
                                std::shared_ptr<arrow::Table> table;
                                auto status =
                                    row_group_reader->ReadNextRowGroup(&table);
                                if (!status.ok()) {
                                    ThrowInfo(
                                        milvus::storage::ArrowStatusToErrorCode(
                                            status),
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
                        })
                        .semi());
            }

            for (auto& future : futures) {
                CheckCancellation(op_ctx, -1, "LoadWithStrategy");
                auto field_data = std::move(future).get();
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

std::vector<CellLoadBatch>
PlanCellLoadBatches(std::vector<CellSpec> cell_specs,
                    const int64_t memory_limit) {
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

    const auto batch_limit_bytes =
        static_cast<size_t>(std::max<int64_t>(memory_limit, 1));
    std::vector<CellLoadBatch> batches;
    CellLoadBatch current{};

    for (const auto& spec : cell_specs) {
        const auto cell_loading_overhead_bytes = CellLoadingOverheadBytes(spec);
        const bool batch_full =
            current.batch_loading_overhead_bytes > batch_limit_bytes ||
            cell_loading_overhead_bytes >
                batch_limit_bytes -
                    std::min(current.batch_loading_overhead_bytes,
                             batch_limit_bytes);
        const bool should_split =
            !current.cells.empty() &&
            (spec.file_idx != current.file_idx ||
             spec.local_rg_offset != current.rg_offset + current.rg_count ||
             batch_full);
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
        current.batch_loading_overhead_bytes = SaturatingAdd(
            current.batch_loading_overhead_bytes, cell_loading_overhead_bytes);
        current.cells.push_back(spec);
    }
    if (!current.cells.empty()) {
        batches.push_back(std::move(current));
    }

    return batches;
}

namespace {

// Destroy temporary Arrow buffers before the caller releases the batch lease.
LoadedCellBatch
ReadCellBatch(OpContext* op_ctx,
              const CellLoadBatch& batch,
              const BatchReaderFactory& reader_factory,
              int64_t reader_memory_limit,
              const CellFinalizeFunc& finalize_cell,
              const CellPublishFunc& publish) {
    CheckCancellation(op_ctx, -1, "LoadCellBatchesAsync");

    auto tables_result = reader_factory(
        batch.file_idx, batch.rg_offset, batch.rg_count, reader_memory_limit);
    if (!tables_result.ok()) {
        if (tables_result.status().IsCancelled()) {
            ThrowInfo(ErrorCode::FollyCancel,
                      "[StorageV2] Batch read cancelled: {}",
                      tables_result.status().ToString());
        }
        auto error = milvus_storage::ToSegcoreError(tables_result.status());
        ThrowInfo(error.get_error_code(),
                  "[StorageV2] Failed to read batch: {}",
                  error.what());
    }
    auto all_tables = std::move(tables_result).ValueOrDie();
    AssertInfo(all_tables.size() == static_cast<size_t>(batch.rg_count),
               "reader returns less tables than expected, "
               "batch rg "
               "count: {}, result size: {}",
               batch.rg_count,
               all_tables.size());
    CheckCancellation(op_ctx, -1, "LoadCellBatchesAsync");

    int64_t table_offset = 0;
    LoadedCellBatch loaded_cells;
    if (!publish) {
        loaded_cells.reserve(batch.cells.size());
    }
    for (const auto& cell : batch.cells) {
        CheckCancellation(op_ctx, -1, "LoadCellBatchesAsync");
        std::vector<std::shared_ptr<arrow::Table>> cell_tables;
        cell_tables.reserve(cell.rg_count);
        for (int64_t i = 0; i < cell.rg_count; ++i) {
            cell_tables.push_back(std::move(all_tables[table_offset + i]));
        }
        table_offset += cell.rg_count;
        auto chunk = finalize_cell(cell_tables, cell.cid);
        cell_tables.clear();
        CheckCancellation(op_ctx, -1, "LoadCellBatchesAsync");
        if (publish) {
            publish(cell.cid, std::move(chunk));
        } else {
            loaded_cells.push_back({cell.cid, std::move(chunk)});
        }
    }
    return loaded_cells;
}

}  // namespace

folly::coro::Task<std::vector<LoadedCellBatch>>
LoadCellBatchesAsync(OpContext* op_ctx,
                     std::vector<CellSpec> cell_specs,
                     BatchReaderFactory reader_factory,
                     int64_t memory_limit,
                     proto::common::LoadPriority priority,
                     CellFinalizeFunc finalize_cell,
                     CellPublishFunc publish,
                     bool speculative,
                     FilePrepareFunc prepare_file) {
    const auto cell_count = cell_specs.size();
    auto batches = PlanCellLoadBatches(std::move(cell_specs), memory_limit);
    if (batches.empty()) {
        co_return std::vector<LoadedCellBatch>{};
    }
    LOG_DEBUG(
        "[StorageV2] LoadCellBatchesAsync: {} cells -> {} batches "
        "(memory_limit={}MB, budget_capacity={}MB, read_window={}MB)",
        cell_count,
        batches.size(),
        memory_limit >> 20,
        cachinglayer::LoadAdmissionController::GetInstance().CapacityBytes() >>
            20,
        FieldDataReadWindowBytes() >> 20);

    AssertInfo(static_cast<bool>(finalize_cell),
               "[StorageV2] LoadCellBatchesAsync requires a cell finalizer");
    const auto caller_token =
        co_await folly::coro::co_current_cancellation_token;
    const auto token = folly::cancellation_token_merge(
        op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{},
        caller_token);
    const auto stop_token =
        op_ctx ? op_ctx->prefetch_stop_token : folly::CancellationToken{};
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto budget_priority =
        cachinglayer::LoadAdmissionController::ResolvePriority(
            op_ctx, ToLoadSchedulingPriority(priority));
    const auto sequence_id = op_ctx ? op_ctx->sequence_id : 0;
    // Only the worker pool is limited to two classes.
    auto& pool =
        ThreadPools::GetExecutor(milvus::PriorityForLoad(budget_priority));
    std::vector<folly::SemiFuture<LoadedCellBatch>> futures;
    std::vector<LoadedCellBatch> results;
    std::vector<bool> prepared_keys;
    futures.reserve(batches.size());
    results.reserve(batches.size());
    std::exception_ptr submission_error;
    try {
        for (auto& batch : batches) {
            if (speculative && stop_token.isCancellationRequested()) {
                throw cachinglayer::PrefetchDeferred{};
            }
            milvus::monitor::QueryStageTimer budget_timer(
                milvus::monitor::QueryStage::LoadBatchBudgetWait);
            const cachinglayer::LoadAdmissionRequest request{
                batch.batch_loading_overhead_bytes, 1};
            ScopedLoadAdmission lease;
            if (speculative) {
                const bool admitted =
                    budget.TryAcquire(request, budget_priority);
                if (admitted) {
                    lease = ScopedLoadAdmission(&budget, request);
                }
                budget_timer.End(!admitted);
                if (!admitted) {
                    throw cachinglayer::PrefetchDeferred{};
                }
            } else {
                lease = ScopedLoadAdmission(co_await budget.AcquireAsync(
                    request, budget_priority, token, sequence_id));
                budget_timer.End();
            }
            if (prepare_file) {
                if (batch.file_idx >= prepared_keys.size()) {
                    prepared_keys.resize(batch.file_idx + 1, false);
                }
                if (!prepared_keys[batch.file_idx]) {
                    if (speculative && stop_token.isCancellationRequested()) {
                        throw cachinglayer::PrefetchDeferred{};
                    }
                    OpContext prepare_ctx(token);
                    CheckCancellation(
                        &prepare_ctx, -1, "LoadCellBatchesAsync::prepare");
                    // Hoist the lambda out of the co_await full-expression:
                    // GCC 12.3 coroutine lowering (PR101367) double-destroys
                    // non-trivial by-value captures of temporary lambdas
                    // constructed inside a co_await operand, corrupting
                    // CancellationToken refcounts.
                    auto prepare_future =
                        folly::via(
                            &pool,
                            [&prepare_file,
                             key = batch.file_idx,
                             speculative,
                             stop_token,
                             token] {
                                if (speculative &&
                                    stop_token.isCancellationRequested()) {
                                    throw cachinglayer::PrefetchDeferred{};
                                }
                                if (token.isCancellationRequested()) {
                                    ThrowInfo(ErrorCode::FollyCancel,
                                              "LoadCellBatchesAsync::prepare "
                                              "cancelled");
                                }
                                prepare_file(key);
                            })
                            .semi();
                    // Issued blocking Open must finish before borrowed state unwinds.
                    co_await folly::coro::co_withCancellation(
                        folly::CancellationToken{}, std::move(prepare_future));
                    prepared_keys[batch.file_idx] = true;
                    CheckCancellation(
                        &prepare_ctx, -1, "LoadCellBatchesAsync::prepare");
                }
            }
            if (speculative && stop_token.isCancellationRequested()) {
                throw cachinglayer::PrefetchDeferred{};
            }
            const auto reader_memory_limit = BatchReaderMemoryLimit(
                batch.batch_loaded_memory_bytes, memory_limit);
            const auto submitted = milvus::monitor::QueryStageClock::now();
            futures.emplace_back(
                folly::via(
                    &pool,
                    [batch = std::move(batch),
                     submitted,
                     &reader_factory,
                     &finalize_cell,
                     &publish,
                     reader_memory_limit,
                     token,
                     lease = std::move(lease)]() mutable {
                        const auto started =
                            milvus::monitor::QueryStageClock::now();
                        // Release before promise completion, after ReadCellBatch's
                        // Arrow buffers and any failed partial results are destroyed.
                        auto admitted = std::move(lease);
                        milvus::monitor::ObserveQueryStage(
                            milvus::monitor::QueryStage::LoadBatchQueue,
                            started - submitted);
                        OpContext context(token);
                        return ReadCellBatch(&context,
                                             batch,
                                             reader_factory,
                                             reader_memory_limit,
                                             finalize_cell,
                                             publish);
                    })
                    .semi());
        }
    } catch (...) {
        submission_error = std::current_exception();
    }
    std::exception_ptr real_error;
    std::exception_ptr cancel_error;
    std::exception_ptr deferred_error;
    auto record_error = [&](std::exception_ptr ep) {
        if (!ep) {
            return;
        }
        try {
            std::rethrow_exception(ep);
        } catch (const cachinglayer::PrefetchDeferred&) {
            if (!deferred_error) {
                deferred_error = std::move(ep);
            }
        } catch (const SegcoreError& e) {
            if (e.get_error_code() == ErrorCode::FollyCancel) {
                if (!cancel_error) {
                    cancel_error = std::move(ep);
                }
            } else if (!real_error) {
                real_error = std::move(ep);
            }
        } catch (const folly::OperationCancelled&) {
            if (!cancel_error) {
                cancel_error = std::move(ep);
            }
        } catch (const folly::FutureCancellation&) {
            if (!cancel_error) {
                cancel_error = std::move(ep);
            }
        } catch (...) {
            if (!real_error) {
                real_error = std::move(ep);
            }
        }
    };
    // Cancellation cannot abandon workers that still borrow the caller's finalizer.
    for (auto& future : futures) {
        auto result =
            co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(
                folly::CancellationToken{}, std::move(future)));
        if (result.hasException()) {
            record_error(result.exception().to_exception_ptr());
        } else {
            results.push_back(std::move(result).value());
        }
    }
    // Earlier batch failures precede later submission/admission failures,
    // and any real error precedes cancellation or deferral.
    record_error(std::move(submission_error));
    std::exception_ptr error = real_error
                                   ? std::move(real_error)
                                   : (cancel_error ? std::move(cancel_error)
                                                   : std::move(deferred_error));
    if (error) {
        try {
            std::rethrow_exception(error);
        } catch (const folly::OperationCancelled&) {
            ThrowInfo(ErrorCode::FollyCancel, "LoadCellBatchesAsync cancelled");
        } catch (const folly::FutureCancellation&) {
            ThrowInfo(ErrorCode::FollyCancel, "LoadCellBatchesAsync cancelled");
        }
    }
    OpContext completed_context(token);
    CheckCancellation(&completed_context, -1, "LoadCellBatchesAsync");
    co_return results;
}

BatchReaderFactory
MakeFileReaderFactory(PreparedParquetFiles prepared_files) {
    return MakeFileReaderFactory(
        std::make_shared<PreparedParquetFiles>(std::move(prepared_files)));
}

BatchReaderFactory
MakeFileReaderFactory(std::shared_ptr<PreparedParquetFiles> prepared_files) {
    return [files = std::move(prepared_files)](size_t batch_key,
                                               int64_t rg_offset,
                                               int64_t total_rg_count,
                                               int64_t reader_memory_limit)
               -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        AssertInfo(files != nullptr && batch_key < files->size() &&
                       (*files)[batch_key] != nullptr,
                   "[StorageV2] Missing prepared file for batch {}",
                   batch_key);
        const auto& file = (*files)[batch_key];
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
        milvus::monitor::QueryStageTimer read_timer(
            milvus::monitor::QueryStage::ManifestReadBatch);
        auto batches_result =
            chunk_reader->get_chunks(rg_indices, /*parallelism=*/1);
        read_timer.End(!batches_result.ok());
        ARROW_ASSIGN_OR_RAISE(auto batches, std::move(batches_result));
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
