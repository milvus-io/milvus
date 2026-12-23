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
#include "storage/LoadConfig.h"
#include <folly/futures/Future.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <future>
#include <stdexcept>
#include <folly/executors/InlineExecutor.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "arrow/api.h"
#include <folly/CancellationToken.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/system/ThreadName.h>
#include "folly/ScopeGuard.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/StreamingTranslator.h"
#include "common/EasyAssert.h"
#include "gtest/gtest.h"
#include "milvus-storage/common/metadata.h"
#include "segcore/memory_planner.h"
#include "storage/EntryStreamUtils.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/ThreadPools.h"

using namespace milvus::segcore;

TEST(ParallelDegreeSplitStrategy, Basic) {
    std::vector<int64_t> input = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    auto strategy = std::make_unique<ParallelDegreeSplitStrategy>(3);
    auto blocks = strategy->split(input);

    EXPECT_EQ(blocks.size(), 3);
    EXPECT_EQ(blocks[0], (RowGroupBlock{0, 4}));
    EXPECT_EQ(blocks[1], (RowGroupBlock{4, 4}));
    EXPECT_EQ(blocks[2], (RowGroupBlock{8, 2}));
}

TEST(ParallelDegreeSplitStrategy, LargerThanInput) {
    std::vector<int64_t> input = {0, 1, 2, 3, 4};
    auto strategy = std::make_unique<ParallelDegreeSplitStrategy>(10);
    auto blocks = strategy->split(input);

    EXPECT_EQ(blocks.size(), 5);
    EXPECT_EQ(blocks[0], (RowGroupBlock{0, 1}));
}

TEST(ParallelDegreeSplitStrategy, Empty) {
    std::vector<int64_t> input;
    auto strategy = std::make_unique<ParallelDegreeSplitStrategy>(3);
    auto blocks = strategy->split(input);
    EXPECT_TRUE(blocks.empty());
}

TEST(ParallelDegreeSplitStrategy, MixedContinuousAndNonContinuous) {
    std::vector<int64_t> input = {1, 2, 3, 5, 6, 7, 9, 10};
    auto strategy = std::make_unique<ParallelDegreeSplitStrategy>(2);
    auto blocks = strategy->split(input);

    EXPECT_EQ(blocks.size(), 3);  // Three continuous blocks
    EXPECT_EQ(blocks[0], (RowGroupBlock{1, 3}));
    EXPECT_EQ(blocks[1], (RowGroupBlock{5, 3}));
    EXPECT_EQ(blocks[2], (RowGroupBlock{9, 2}));
}

TEST(ParallelDegreeSplitStrategy, ContinuousExceedingAvgSize) {
    std::vector<int64_t> input = {1, 2, 3, 4, 5, 6, 7, 8};
    auto strategy = std::make_unique<ParallelDegreeSplitStrategy>(2);
    auto blocks = strategy->split(input);

    EXPECT_EQ(blocks.size(), 2);
    EXPECT_EQ(blocks[0], (RowGroupBlock{1, 4}));
    EXPECT_EQ(blocks[1], (RowGroupBlock{5, 4}));
}

TEST(FieldDataLoadBatchSplitTargetBytes, UsesBatchTargetByDefault) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    auto cleanup = folly::makeGuard(
        [&budget, old_capacity]() { budget.SetCapacityBytes(old_capacity); });

    budget.SetCapacityBytes(kDefaultFieldDataLoadBatchTargetBytes * 4);

    EXPECT_EQ(FieldDataLoadBatchSplitTargetBytes(),
              kDefaultFieldDataLoadBatchTargetBytes);
}

TEST(FieldDataLoadBatchSplitTargetBytes, CapsTargetByConfiguredBudget) {
    constexpr int64_t MB = 1 << 20;
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    auto cleanup = folly::makeGuard(
        [&budget, old_capacity]() { budget.SetCapacityBytes(old_capacity); });

    budget.SetCapacityBytes(8 * MB);

    EXPECT_EQ(FieldDataLoadBatchSplitTargetBytes(), 8 * MB);
}

TEST(LoadMemoryOverheadControllerTest, KeepsHandleAcrossPolicySwitches) {
    auto& owner =
        milvus::cachinglayer::LoadMemoryOverheadController::GetInstance();
    auto& admission =
        milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto slots = admission.CapacitySlots();
    auto budget_bytes =
        milvus::cachinglayer::LoadAdmissionController::GetInstance()
            .CapacityBytes();
    auto cleanup =
        folly::makeGuard([&owner, &admission, slots, budget_bytes]() {
            EXPECT_TRUE(owner.UpdateBudgetBytes(budget_bytes));
            admission.SetCapacitySlots(slots);
        });

    admission.SetCapacitySlots(slots);
    EXPECT_TRUE(owner.UpdateBudgetBytes(/*bytes=*/512));
    auto group =
        owner.GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots());
    ASSERT_NE(group, nullptr);

    EXPECT_TRUE(owner.UpdateBudgetBytes(/*bytes=*/0));
    admission.SetCapacitySlots(8);
    EXPECT_EQ(
        group,
        owner.GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots()));

    EXPECT_TRUE(owner.UpdateBudgetBytes(/*bytes=*/1024));
    EXPECT_EQ(
        group,
        owner.GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots()));
}

// ---- LoadCellBatchesAsync tests ----

namespace {

// Helper: create a BatchReaderFactory that returns empty Arrow tables.
// Records (batch_key, rg_offset, total_rg_count) for each call.
BatchReaderFactory
MakeMockReaderFactory() {
    return [](size_t /*batch_key*/,
              int64_t /*rg_offset*/,
              int64_t total_rg_count,
              int64_t /*reader_memory_limit*/)
               -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        // Return one empty table per row group
        auto schema = arrow::schema({arrow::field("x", arrow::int64())});
        std::vector<std::shared_ptr<arrow::Table>> tables;
        for (int64_t i = 0; i < total_rg_count; ++i) {
            tables.push_back(arrow::Table::MakeEmpty(schema).ValueOrDie());
        }
        return tables;
    };
}

CellFinalizeFunc
MakeMockCellFinalizer() {
    return
        [](const std::vector<std::shared_ptr<arrow::Table>>& /*tables*/,
           int64_t /*cid*/) { return std::make_unique<milvus::GroupChunk>(); };
}

// Helper to run LoadCellBatchesAsync and return the completed batch count.
size_t
RunAndCountBatches(std::vector<CellSpec> cell_specs, int64_t memory_limit) {
    auto batches = folly::coro::blockingWait(
        LoadCellBatchesAsync(nullptr,
                             std::move(cell_specs),
                             MakeMockReaderFactory(),
                             memory_limit,
                             milvus::proto::common::LoadPriority::HIGH,
                             MakeMockCellFinalizer()));
    return batches.size();
}

}  // namespace

TEST(LoadCellBatchesAsync, MemoryBasedSplit) {
    // 10 cells x 64MB each, limit=128MB -> 5 batches (2 cells each)
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs;
    for (int i = 0; i < 10; ++i) {
        specs.push_back({/*cid=*/i,
                         /*file_idx=*/0,
                         /*local_rg_offset=*/i,
                         /*rg_count=*/1,
                         /*memory_size=*/64 * MB});
    }
    auto batches = RunAndCountBatches(specs, 128 * MB);
    EXPECT_EQ(batches, 5);
}

TEST(LoadCellBatchesAsync, LoadingOverheadBasedSplitKeepsReaderMemoryLimit) {
    constexpr int64_t MB = 1 << 20;

    std::atomic<int> read_calls{0};
    std::atomic<int64_t> reader_memory_limit_sum{0};
    BatchReaderFactory factory = [&read_calls, &reader_memory_limit_sum](
                                     size_t /*batch_key*/,
                                     int64_t /*rg_offset*/,
                                     int64_t total_rg_count,
                                     int64_t reader_memory_limit)
        -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        read_calls.fetch_add(1);
        reader_memory_limit_sum.fetch_add(reader_memory_limit);
        auto schema = arrow::schema({arrow::field("x", arrow::int64())});
        std::vector<std::shared_ptr<arrow::Table>> tables;
        for (int64_t i = 0; i < total_rg_count; ++i) {
            tables.push_back(arrow::Table::MakeEmpty(schema).ValueOrDie());
        }
        return tables;
    };

    std::vector<CellSpec> specs = {
        {/*cid=*/0,
         /*file_idx=*/0,
         /*local_rg_offset=*/0,
         /*rg_count=*/1,
         /*memory_size=*/32 * MB,
         /*loading_overhead_size=*/64 * MB},
        {/*cid=*/1,
         /*file_idx=*/0,
         /*local_rg_offset=*/1,
         /*rg_count=*/1,
         /*memory_size=*/32 * MB,
         /*loading_overhead_size=*/64 * MB},
    };

    auto batches = folly::coro::blockingWait(
        LoadCellBatchesAsync(nullptr,
                             std::move(specs),
                             std::move(factory),
                             96 * MB,
                             milvus::proto::common::LoadPriority::HIGH,
                             MakeMockCellFinalizer()));

    EXPECT_EQ(batches.size(), 2);
    EXPECT_EQ(read_calls.load(), 2);
    EXPECT_EQ(reader_memory_limit_sum.load(), 64 * MB);
}

TEST(LoadCellBatchesAsync, ZeroMemorySizeAsserts) {
    // memory_size=0 must trigger assertion failure
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {{/*cid=*/0,
                                    /*file_idx=*/0,
                                    /*local_rg_offset=*/0,
                                    /*rg_count=*/1,
                                    /*memory_size=*/0}};
    EXPECT_ANY_THROW(RunAndCountBatches(specs, 128 * MB));
}

TEST(LoadCellBatchesAsync, UnevenCellSizes) {
    // Cells with different memory sizes are batched by memory limit
    // 2 small cells (16MB each) fit in one batch, 1 large cell (96MB) alone
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 16 * MB},
        {1, 0, 1, 1, 16 * MB},
        {2, 0, 2, 1, 96 * MB},
        {3, 0, 3, 1, 16 * MB},
        {4, 0, 4, 1, 16 * MB},
    };
    // limit=48MB: first batch [0,1]=32MB, second [2]=96MB (single cell > limit),
    // third [3,4]=32MB -> 3 batches
    auto batches = RunAndCountBatches(specs, 48 * MB);
    EXPECT_EQ(batches, 3);
}

TEST(LoadCellBatchesAsync, SingleCellExceedsLimit) {
    // 1 cell of 256MB with limit=128MB -> 1 batch (can't split a cell)
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {{/*cid=*/0,
                                    /*file_idx=*/0,
                                    /*local_rg_offset=*/0,
                                    /*rg_count=*/1,
                                    /*memory_size=*/256 * MB}};
    auto batches = RunAndCountBatches(specs, 128 * MB);
    EXPECT_EQ(batches, 1);
}

TEST(LoadCellBatchesAsync, ReaderMemoryLimitUsesReadWindowFloor) {
    std::atomic<int64_t> observed_reader_memory_limit{0};
    BatchReaderFactory factory = [&observed_reader_memory_limit](
                                     size_t /*batch_key*/,
                                     int64_t /*rg_offset*/,
                                     int64_t total_rg_count,
                                     int64_t reader_memory_limit)
        -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        observed_reader_memory_limit.store(reader_memory_limit);
        auto schema = arrow::schema({arrow::field("x", arrow::int64())});
        std::vector<std::shared_ptr<arrow::Table>> tables;
        for (int64_t i = 0; i < total_rg_count; ++i) {
            tables.push_back(arrow::Table::MakeEmpty(schema).ValueOrDie());
        }
        return tables;
    };

    std::vector<CellSpec> specs = {{/*cid=*/0,
                                    /*file_idx=*/0,
                                    /*local_rg_offset=*/0,
                                    /*rg_count=*/1,
                                    /*memory_size=*/1}};

    auto batches = folly::coro::blockingWait(
        LoadCellBatchesAsync(nullptr,
                             std::move(specs),
                             std::move(factory),
                             1,
                             milvus::proto::common::LoadPriority::HIGH,
                             MakeMockCellFinalizer()));

    EXPECT_EQ(observed_reader_memory_limit.load(), FieldDataReadWindowBytes());
}

TEST(LoadCellBatchesAsync, FinalizesCellsBeforeCompletion) {
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 8 * MB},
        {1, 0, 1, 1, 8 * MB},
    };

    std::atomic<int> finalized{0};
    auto batches = folly::coro::blockingWait(LoadCellBatchesAsync(
        nullptr,
        std::move(specs),
        MakeMockReaderFactory(),
        32 * MB,
        milvus::proto::common::LoadPriority::HIGH,
        [&finalized](const std::vector<std::shared_ptr<arrow::Table>>& tables,
                     int64_t /*cid*/) {
            EXPECT_EQ(tables.size(), 1);
            finalized.fetch_add(1);
            return std::make_unique<milvus::GroupChunk>();
        }));

    ASSERT_EQ(batches.size(), 1);
    const auto& loaded_cells = batches.front();
    for (const auto& loaded_cell : loaded_cells) {
        EXPECT_NE(loaded_cell.chunk, nullptr);
    }

    EXPECT_EQ(loaded_cells.size(), 2);
    EXPECT_EQ(finalized.load(), 2);
}

TEST(LoadCellBatchesAsync, PublishesEarlierCellBeforeLaterFailure) {
    std::vector<CellSpec> specs{{0, 0, 0, 1, 1}, {1, 0, 1, 1, 1}};
    std::atomic<int> published{0};

    EXPECT_THROW(
        folly::coro::blockingWait(LoadCellBatchesAsync(
            nullptr,
            std::move(specs),
            MakeMockReaderFactory(),
            8,
            milvus::proto::common::LoadPriority::HIGH,
            [&published](const std::vector<std::shared_ptr<arrow::Table>>&,
                         int64_t cid) {
                if (cid == 1) {
                    EXPECT_EQ(published.load(), 1);
                    throw std::runtime_error("second cell failed");
                }
                return std::make_unique<milvus::GroupChunk>();
            },
            [&published](int64_t cid,
                         std::unique_ptr<milvus::GroupChunk> cell) {
                EXPECT_EQ(cid, 0);
                EXPECT_NE(cell, nullptr);
                ++published;
            })),
        std::runtime_error);
    EXPECT_EQ(published.load(), 1);
}

TEST(LoadCellBatchesAsync, ReleasesBatchBudgetBeforeResultConsumption) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    const auto old_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(2);
    budget.SetCapacitySlots(1);
    auto cleanup = folly::makeGuard([&budget, old_capacity, old_slots]() {
        budget.SetCapacityBytes(old_capacity);
        budget.SetCapacitySlots(old_slots);
    });

    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 1},
        {1, 0, 1, 1, 1},
    };

    std::atomic<int> finalized{0};
    auto operation =
        folly::coro::co_withExecutor(
            &folly::InlineExecutor::instance(),
            LoadCellBatchesAsync(
                nullptr,
                std::move(specs),
                MakeMockReaderFactory(),
                2,
                milvus::proto::common::LoadPriority::HIGH,
                [&finalized](const std::vector<std::shared_ptr<arrow::Table>>&,
                             int64_t) {
                    finalized.fetch_add(1);
                    return std::make_unique<milvus::GroupChunk>();
                }))
            .start();
    auto drain = folly::makeGuard([&] {
        if (operation.valid()) {
            operation.wait();
        }
    });

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (finalized.load() < 2 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(finalized.load(), 2);

    folly::CancellationSource cancel_source;
    auto acquire_future = std::async(
        std::launch::async, [&budget, token = cancel_source.getToken()] {
            return budget.AcquireUntil(
                {2, 1}, milvus::LoadSchedulingPriority::High, token);
        });
    bool acquired = false;
    if (acquire_future.wait_for(std::chrono::seconds(2)) ==
        std::future_status::ready) {
        acquired = acquire_future.get();
    } else {
        cancel_source.requestCancellation();
        ASSERT_EQ(acquire_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        acquired = acquire_future.get();
    }
    if (acquired) {
        budget.Release({2, 1});
    }

    auto batches = std::move(operation).get();
    ASSERT_EQ(batches.size(), 1);
    auto& loaded_cells = batches.front();
    EXPECT_EQ(loaded_cells.size(), 2);
    EXPECT_TRUE(acquired) << "budget stayed held after cells were finalized";
}

TEST(LoadCellBatchesAsync, KeepsBudgetWhileSharedBatchTablesRemain) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(2);
    auto budget_cleanup = folly::makeGuard(
        [&budget, old_capacity]() { budget.SetCapacityBytes(old_capacity); });

    std::mutex mutex;
    std::condition_variable cv;
    bool second_cell_started = false;
    bool finish_second_cell = false;

    BatchReaderFactory shared_buffer_reader =
        [](size_t /*batch_key*/,
           int64_t /*rg_offset*/,
           int64_t total_rg_count,
           int64_t /*reader_memory_limit*/)
        -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        AssertInfo(total_rg_count == 2,
                   "shared buffer test requires two row groups");
        arrow::Int64Builder builder;
        ARROW_RETURN_NOT_OK(builder.AppendValues(std::vector<int64_t>{1, 2}));
        ARROW_ASSIGN_OR_RAISE(auto array, builder.Finish());
        auto table = arrow::Table::Make(
            arrow::schema({arrow::field("x", arrow::int64())}), {array});
        return std::vector<std::shared_ptr<arrow::Table>>{table->Slice(0, 1),
                                                          table->Slice(1, 1)};
    };

    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 1},
        {1, 0, 1, 1, 1},
    };
    auto operation =
        folly::coro::co_withExecutor(
            &folly::InlineExecutor::instance(),
            LoadCellBatchesAsync(
                nullptr,
                std::move(specs),
                std::move(shared_buffer_reader),
                2,
                milvus::proto::common::LoadPriority::HIGH,
                [&](const std::vector<std::shared_ptr<arrow::Table>>&,
                    int64_t cid) {
                    if (cid == 1) {
                        std::unique_lock<std::mutex> lock(mutex);
                        second_cell_started = true;
                        cv.notify_all();
                        cv.wait(lock, [&]() { return finish_second_cell; });
                    }
                    return std::make_unique<milvus::GroupChunk>();
                }))
            .start();
    auto unblock_second_cell = folly::makeGuard([&]() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            finish_second_cell = true;
        }
        cv.notify_all();
        if (operation.valid()) {
            operation.wait();
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&]() {
            return second_cell_started;
        }));
    }

    auto acquired =
        budget.TryAcquire({1, 1}, milvus::LoadSchedulingPriority::High);
    EXPECT_FALSE(acquired)
        << "batch budget was released while a shared Arrow buffer remained";
    if (acquired) {
        budget.Release({1, 1});
    }

    {
        std::lock_guard<std::mutex> lock(mutex);
        finish_second_cell = true;
    }
    cv.notify_all();
    auto batches = std::move(operation).get();
    ASSERT_EQ(batches.size(), 1);
    EXPECT_EQ(batches.front().size(), 2);
}

TEST(LoadCellBatchesAsync, CompletedBatchDoesNotRequireResultConsumer) {
    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 1},
        {1, 0, 1, 1, 1},
    };

    auto operation =
        folly::coro::co_withExecutor(
            &folly::InlineExecutor::instance(),
            LoadCellBatchesAsync(nullptr,
                                 std::move(specs),
                                 MakeMockReaderFactory(),
                                 2,
                                 milvus::proto::common::LoadPriority::HIGH,
                                 MakeMockCellFinalizer()))
            .start();

    auto completion =
        std::move(operation).via(&folly::InlineExecutor::instance());
    auto completion_status =
        completion.wait(std::chrono::milliseconds(100)).isReady();

    EXPECT_TRUE(completion_status);
    auto batches = std::move(completion).get();
    ASSERT_EQ(batches.size(), 1);
    auto& loaded_cells = batches.front();
    EXPECT_EQ(loaded_cells.size(), 2);
}

TEST(LoadCellBatchesAsync, FileBoundarySplit) {
    // 4 cells x 32MB across 2 files, limit=128MB
    // File boundary forces a split even though memory fits
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {
        {0, /*file_idx=*/0, 0, 1, 32 * MB},
        {1, /*file_idx=*/0, 1, 1, 32 * MB},
        {2, /*file_idx=*/1, 0, 1, 32 * MB},
        {3, /*file_idx=*/1, 1, 1, 32 * MB},
    };
    auto batches = RunAndCountBatches(specs, 128 * MB);
    // Should be at least 2 batches (one per file)
    EXPECT_GE(batches, 2);
}

TEST(LoadCellBatchesAsync, ContiguityBreak) {
    // Cells with rg_offset gap -> split at gap
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {
        {0, 0, /*local_rg_offset=*/0, 1, 32 * MB},
        {1, 0, /*local_rg_offset=*/1, 1, 32 * MB},
        // gap: offset 3 instead of 2
        {2, 0, /*local_rg_offset=*/3, 1, 32 * MB},
        {3, 0, /*local_rg_offset=*/4, 1, 32 * MB},
    };
    auto batches = RunAndCountBatches(specs, 256 * MB);
    // Should split at the contiguity break
    EXPECT_EQ(batches, 2);
}

TEST(LoadCellBatchesAsync, EmptyCells) {
    auto batches = folly::coro::blockingWait(
        LoadCellBatchesAsync(nullptr,
                             {},
                             MakeMockReaderFactory(),
                             128 << 20,
                             milvus::proto::common::LoadPriority::HIGH,
                             MakeMockCellFinalizer()));
    EXPECT_EQ(batches.size(), 0);
}

TEST(LoadCellBatchesAsync, CancellationStopsMidBatchFinalize) {
    constexpr int64_t MB = 1 << 20;
    std::vector<CellSpec> specs = {
        {0, 0, 0, 1, 8 * MB},
        {1, 0, 1, 1, 8 * MB},
        {2, 0, 2, 1, 8 * MB},
        {3, 0, 3, 1, 8 * MB},
    };

    folly::CancellationSource source;
    milvus::OpContext op_ctx(source.getToken());
    std::atomic<size_t> finalized{0};
    auto operation =
        folly::coro::co_withExecutor(
            &folly::InlineExecutor::instance(),
            LoadCellBatchesAsync(
                &op_ctx,
                specs,
                MakeMockReaderFactory(),
                128 * MB,
                milvus::proto::common::LoadPriority::HIGH,
                [&source, &finalized](
                    const std::vector<std::shared_ptr<arrow::Table>>&,
                    int64_t) {
                    if (finalized.fetch_add(1) == 0) {
                        source.requestCancellation();
                    }
                    return std::make_unique<milvus::GroupChunk>();
                }))
            .start();

    try {
        std::move(operation).get();
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_LT(finalized.load(), specs.size());
}

TEST(LoadCellBatchesAsync, SpeculationDeclinesAnOccupiedSlot) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_slots = budget.CapacitySlots();
    budget.SetCapacitySlots(1);
    auto restore =
        folly::makeGuard([&] { budget.SetCapacitySlots(old_slots); });
    ASSERT_TRUE(
        budget.TryAcquire({1, 1}, milvus::LoadSchedulingPriority::High));
    auto release_lease = folly::makeGuard([&] { budget.Release({1, 1}); });
    std::vector<CellSpec> cells{{0, 0, 0, 1, 1}};
    EXPECT_THROW(folly::coro::blockingWait(LoadCellBatchesAsync(
                     nullptr,
                     cells,
                     MakeMockReaderFactory(),
                     8,
                     milvus::proto::common::LoadPriority::HIGH,
                     MakeMockCellFinalizer(),
                     {},
                     true)),
                 milvus::cachinglayer::PrefetchDeferred);
    release_lease.dismiss();
    budget.Release({1, 1});
    auto demand = folly::coro::blockingWait(
        LoadCellBatchesAsync(nullptr,
                             cells,
                             MakeMockReaderFactory(),
                             8,
                             milvus::proto::common::LoadPriority::HIGH,
                             MakeMockCellFinalizer()));
    ASSERT_EQ(demand.size(), 1);
    EXPECT_EQ(demand.front().size(), 1);
}

TEST(LoadCellBatchesAsync, CancellationWhileWaitingForBudgetSkipsRead) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(1);
    budget.Acquire({1, 1}, milvus::LoadSchedulingPriority::High);
    auto cleanup = folly::makeGuard([&budget, old_capacity]() {
        budget.Release({1, 1});
        budget.SetCapacityBytes(old_capacity);
    });

    std::atomic<int> read_calls{0};
    BatchReaderFactory factory = [&read_calls](size_t /*batch_key*/,
                                               int64_t /*rg_offset*/,
                                               int64_t total_rg_count,
                                               int64_t /*reader_memory_limit*/)
        -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        read_calls.fetch_add(1);
        auto schema = arrow::schema({arrow::field("x", arrow::int64())});
        std::vector<std::shared_ptr<arrow::Table>> tables;
        for (int64_t i = 0; i < total_rg_count; ++i) {
            tables.push_back(arrow::Table::MakeEmpty(schema).ValueOrDie());
        }
        return tables;
    };

    folly::CancellationSource source;
    milvus::OpContext op_ctx(source.getToken());
    std::vector<CellSpec> specs = {{/*cid=*/0,
                                    /*file_idx=*/0,
                                    /*local_rg_offset=*/0,
                                    /*rg_count=*/1,
                                    /*memory_size=*/1}};
    auto load_future = std::async(
        std::launch::async,
        [&op_ctx,
         specs = std::move(specs),
         factory = std::move(factory)]() mutable {
            return folly::coro::blockingWait(LoadCellBatchesAsync(
                &op_ctx,
                std::move(specs),
                std::move(factory),
                1,
                milvus::proto::common::LoadPriority::HIGH,
                [](const std::vector<std::shared_ptr<arrow::Table>>&, int64_t) {
                    return std::make_unique<milvus::GroupChunk>();
                }));
        });

    EXPECT_EQ(load_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    EXPECT_EQ(read_calls.load(), 0);

    source.requestCancellation();

    ASSERT_EQ(load_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    try {
        load_future.get();
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(read_calls.load(), 0);
}

TEST(LoadCellBatchesAsync, WaitingForBudgetDoesNotOccupyLoadPoolWorker) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(1);
    budget.Acquire({1, 1}, milvus::LoadSchedulingPriority::High);
    auto budget_cleanup = folly::makeGuard([&budget, old_capacity]() {
        budget.Release({1, 1});
        budget.SetCapacityBytes(old_capacity);
    });

    auto priority = milvus::proto::common::LoadPriority::LOW;
    auto pool_priority = milvus::PriorityForLoad(priority);
    auto& pool = milvus::ThreadPools::GetExecutor(pool_priority);
    auto old_max_threads = pool.numThreads();
    auto cpu_num = std::max(1, milvus::CPU_NUM);
    milvus::ThreadPools::ResizeThreadPool(pool_priority,
                                          1.0F / static_cast<float>(cpu_num));
    auto pool_cleanup =
        folly::makeGuard([pool_priority, old_max_threads, cpu_num]() {
            milvus::ThreadPools::ResizeThreadPool(
                pool_priority,
                static_cast<float>(old_max_threads) /
                    static_cast<float>(cpu_num));
        });
    ASSERT_EQ(pool.numThreads(), 1);
    if (pool.numActiveThreads() > 1) {
        GTEST_SKIP() << "load pool already has more than one worker";
    }

    std::atomic<int> read_calls{0};
    BatchReaderFactory factory = [&read_calls](size_t /*batch_key*/,
                                               int64_t /*rg_offset*/,
                                               int64_t total_rg_count,
                                               int64_t /*reader_memory_limit*/)
        -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
        read_calls.fetch_add(1);
        auto schema = arrow::schema({arrow::field("x", arrow::int64())});
        std::vector<std::shared_ptr<arrow::Table>> tables;
        for (int64_t i = 0; i < total_rg_count; ++i) {
            tables.push_back(arrow::Table::MakeEmpty(schema).ValueOrDie());
        }
        return tables;
    };

    folly::CancellationSource source;
    milvus::OpContext op_ctx(source.getToken());
    std::vector<CellSpec> specs = {{/*cid=*/0,
                                    /*file_idx=*/0,
                                    /*local_rg_offset=*/0,
                                    /*rg_count=*/1,
                                    /*memory_size=*/1}};
    auto load_future = std::async(
        std::launch::async,
        [&op_ctx,
         specs = std::move(specs),
         factory = std::move(factory),
         priority]() mutable {
            return folly::coro::blockingWait(LoadCellBatchesAsync(
                &op_ctx,
                std::move(specs),
                std::move(factory),
                1,
                priority,
                [](const std::vector<std::shared_ptr<arrow::Table>>&, int64_t) {
                    return std::make_unique<milvus::GroupChunk>();
                }));
        });

    ASSERT_EQ(load_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    EXPECT_EQ(read_calls.load(), 0);

    auto marker = folly::via(&pool, []() { return 42; }).semi();
    EXPECT_EQ(std::move(marker).get(std::chrono::seconds(2)), 42);

    source.requestCancellation();

    ASSERT_EQ(load_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    try {
        load_future.get();
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(read_calls.load(), 0);
}

TEST(LoadCellBatchesAsync, SearchKeepsUrgentPriorityForBatchAdmission) {
    using milvus::LoadSchedulingPriority;
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto slots = budget.CapacitySlots();
    auto restore = folly::makeGuard([&] { budget.SetCapacitySlots(slots); });
    budget.SetCapacitySlots(1);
    auto blocker = folly::coro::blockingWait(
        budget.AcquireAsync({0, 1}, LoadSchedulingPriority::High));
    auto earlier =
        budget.AcquireAsync({0, 1}, LoadSchedulingPriority::High, {}, 1);
    milvus::OpContext search({}, 2);
    search.runtime_load_priority = LoadSchedulingPriority::Urgent;
    folly::ManualExecutor executor;
    auto load = LoadCellBatchesAsync(&search,
                                     {{0, 0, 0, 1, 1}},
                                     MakeMockReaderFactory(),
                                     1,
                                     milvus::proto::common::LoadPriority::HIGH,
                                     MakeMockCellFinalizer())
                    .semi()
                    .via(&executor);
    executor.drain();
    blocker.Release();
    const bool high_first = earlier.isReady();
    EXPECT_FALSE(high_first);
    if (high_first) {
        folly::coro::blockingWait(std::move(earlier)).Release();
    }
    EXPECT_EQ(std::move(load).getVia(&executor).size(), 1);
    if (!high_first) {
        folly::coro::blockingWait(std::move(earlier)).Release();
    }
}

TEST(LoadCellBatchesAsync, BudgetWaitLeavesSingleExecutorWorkerResponsive) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(1);
    budget.Acquire({1, 1}, milvus::LoadSchedulingPriority::High);
    bool budget_held = true;
    auto restore = folly::makeGuard([&] {
        if (budget_held) {
            budget.Release({1, 1});
        }
        budget.SetCapacityBytes(previous_capacity);
    });
    folly::CPUThreadPoolExecutor executor(1);
    folly::CancellationSource source;
    milvus::OpContext ctx(source.getToken());
    std::promise<void> started;
    auto started_future = started.get_future();
    std::atomic<int> reads{0};
    auto load = [&]() -> folly::coro::Task<std::vector<LoadedCellBatch>> {
        started.set_value();
        std::vector<CellSpec> specs{{0, 0, 0, 1, 1}};
        co_return co_await LoadCellBatchesAsync(
            &ctx,
            std::move(specs),
            [&](size_t key, int64_t offset, int64_t count, int64_t limit) {
                ++reads;
                return MakeMockReaderFactory()(key, offset, count, limit);
            },
            1,
            milvus::proto::common::LoadPriority::HIGH,
            MakeMockCellFinalizer());
    };
    auto operation = std::async(std::launch::async, [&] {
        return folly::coro::blockingWait(folly::coro::co_withExecutor(
            folly::getKeepAliveToken(&executor), load()));
    });
    // Cancel before joining on every assertion-failure path.
    auto cancel = folly::makeGuard([&] {
        source.requestCancellation();
        // A broken cancellation path must still unblock before future destruction.
        budget.Release({1, 1});
        budget_held = false;
    });
    ASSERT_EQ(started_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    auto marker = std::make_shared<std::promise<void>>();
    auto marker_future = marker->get_future();
    executor.add([marker] { marker->set_value(); });
    EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(reads.load(), 0);
    EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    source.requestCancellation();
    ASSERT_EQ(operation.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    try {
        operation.get();
        FAIL() << "expected cancellation while awaiting admission";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(reads.load(), 0);
}

TEST(LoadCellBatchesAsync,
     ReaderAndFinalizerUseLoadPriorityWithoutBlockingExecutor) {
    for (const auto priority : {milvus::proto::common::LoadPriority::HIGH,
                                milvus::proto::common::LoadPriority::LOW}) {
        SCOPED_TRACE(static_cast<int>(priority));
        folly::CPUThreadPoolExecutor executor(1);
        std::promise<std::string> started;
        auto started_future = started.get_future();
        std::promise<void> release;
        auto released = release.get_future().share();
        const std::string prefix =
            priority == milvus::proto::common::LoadPriority::HIGH
                ? "HIGH_SEGC_POOL"
                : "LOW_SEGC_POOL";
        auto operation = std::async(std::launch::async, [&] {
            std::vector<CellSpec> specs{{1, 0, 1, 1, 1}, {0, 0, 0, 1, 1}};
            return folly::coro::blockingWait(folly::coro::co_withExecutor(
                folly::getKeepAliveToken(&executor),
                LoadCellBatchesAsync(
                    nullptr,
                    std::move(specs),
                    [&](size_t key,
                        int64_t offset,
                        int64_t count,
                        int64_t limit) {
                        started.set_value(
                            folly::getCurrentThreadName().value_or(""));
                        released.wait();
                        return MakeMockReaderFactory()(
                            key, offset, count, limit);
                    },
                    2,
                    priority,
                    [&](const std::vector<std::shared_ptr<arrow::Table>>&,
                        int64_t) {
                        EXPECT_TRUE(folly::getCurrentThreadName()
                                        .value_or("")
                                        .starts_with(prefix));
                        return std::make_unique<milvus::GroupChunk>();
                    })));
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        ASSERT_EQ(started_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        EXPECT_TRUE(started_future.get().starts_with(prefix));
        auto marker = std::make_shared<std::promise<void>>();
        auto marker_future = marker->get_future();
        executor.add([marker] { marker->set_value(); });
        EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        release.set_value();
        unblock.dismiss();
        ASSERT_EQ(operation.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        auto batches = operation.get();
        ASSERT_EQ(batches.size(), 1);
        ASSERT_EQ(batches.front().size(), 2);
        EXPECT_EQ(batches.front()[0].cid, 0);
        EXPECT_EQ(batches.front()[1].cid, 1);
    }
}

TEST(LoadCellBatchesAsync, DrainsStartedReadersBeforeFailureOrCancellation) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_bytes = budget.CapacityBytes();
    const auto previous_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(0);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(previous_bytes);
        budget.SetCapacitySlots(previous_slots);
    });
    auto& pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::HIGH);
    const auto previous_threads = pool.numThreads();
    pool.setNumThreads(2);
    auto restore_pool =
        folly::makeGuard([&] { pool.setNumThreads(previous_threads); });
    for (const bool cancel : {false, true}) {
        SCOPED_TRACE(cancel);
        folly::CPUThreadPoolExecutor executor(1);
        folly::CancellationSource source;
        milvus::OpContext ctx(source.getToken());
        std::promise<void> second_started;
        auto second_start = second_started.get_future().share();
        std::promise<void> failed;
        auto failure = failed.get_future();
        std::promise<void> release;
        auto released = release.get_future().share();
        std::atomic<bool> second_finished{false};
        std::promise<void> second_done;
        auto second_completion = second_done.get_future();
        auto operation = std::async(std::launch::async, [&] {
            std::vector<CellSpec> specs{{0, 0, 0, 1, 1}, {1, 1, 0, 1, 1}};
            return folly::coro::blockingWait(folly::coro::co_withExecutor(
                folly::getKeepAliveToken(&executor),
                LoadCellBatchesAsync(
                    &ctx,
                    std::move(specs),
                    [&](size_t key,
                        int64_t offset,
                        int64_t count,
                        int64_t limit)
                        -> arrow::Result<
                            std::vector<std::shared_ptr<arrow::Table>>> {
                        if (key == 0) {
                            EXPECT_EQ(
                                second_start.wait_for(std::chrono::seconds(2)),
                                std::future_status::ready);
                            if (cancel) {
                                source.requestCancellation();
                            }
                            failed.set_value();
                            if (!cancel) {
                                ThrowInfo(
                                    milvus::ErrorCode::StorageTransientError,
                                    "injected batch read failure");
                            }
                        } else {
                            second_started.set_value();
                            released.wait();
                            second_finished = true;
                        }
                        auto result =
                            MakeMockReaderFactory()(key, offset, count, limit);
                        if (key == 1) {
                            second_done.set_value();
                        }
                        return result;
                    },
                    1,
                    milvus::proto::common::LoadPriority::HIGH,
                    MakeMockCellFinalizer())));
        });
        bool blocker_released = false;
        auto unblock = folly::makeGuard([&] {
            if (!blocker_released) {
                release.set_value();
            }
            if (operation.valid()) {
                operation.wait();
            }
            if (second_start.wait_for(std::chrono::milliseconds(0)) ==
                std::future_status::ready) {
                second_completion.wait();
            }
        });
        ASSERT_EQ(failure.wait_for(std::chrono::seconds(3)),
                  std::future_status::ready);
        EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        EXPECT_FALSE(second_finished.load());
        release.set_value();
        blocker_released = true;
        ASSERT_EQ(operation.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        try {
            operation.get();
            FAIL() << "expected batch failure";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      cancel ? milvus::ErrorCode::FollyCancel
                             : milvus::ErrorCode::StorageTransientError);
        }
        EXPECT_EQ(second_completion.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        EXPECT_TRUE(second_finished.load());
    }
}

TEST(LoadCellBatchesAsync, RealReadErrorWinsOverEarlierBatchCancellation) {
    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_bytes = budget.CapacityBytes();
    const auto previous_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(0);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(previous_bytes);
        budget.SetCapacitySlots(previous_slots);
    });
    auto& pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::HIGH);
    const auto previous_threads = pool.numThreads();
    pool.setNumThreads(2);
    auto restore_pool =
        folly::makeGuard([&] { pool.setNumThreads(previous_threads); });

    for (const bool storage_cancel_status : {false, true}) {
        SCOPED_TRACE(storage_cancel_status);
        folly::CPUThreadPoolExecutor executor(1);
        folly::CancellationSource source;
        milvus::OpContext ctx(source.getToken());

        std::promise<void> a_entered, b_entered, b_failed;
        auto a_in = a_entered.get_future().share();
        auto b_in = b_entered.get_future().share();
        auto b_done = b_failed.get_future().share();

        std::vector<CellSpec> specs{{0, 0, 0, 1, 1}, {1, 1, 0, 1, 1}};
        auto op = folly::coro::blockingWait(
            folly::coro::co_awaitTry(folly::coro::co_withExecutor(
                folly::getKeepAliveToken(&executor),
                LoadCellBatchesAsync(
                    &ctx,
                    std::move(specs),
                    [&](size_t key,
                        int64_t offset,
                        int64_t count,
                        int64_t limit)
                        -> arrow::Result<
                            std::vector<std::shared_ptr<arrow::Table>>> {
                        if (key == 0) {
                            a_entered.set_value();
                            EXPECT_EQ(b_in.wait_for(std::chrono::seconds(3)),
                                      std::future_status::ready);
                            EXPECT_EQ(b_done.wait_for(std::chrono::seconds(3)),
                                      std::future_status::ready);
                            source.requestCancellation();
                            if (storage_cancel_status) {
                                return arrow::Status::Cancelled(
                                    "storage cancelled batch 0");
                            }
                            return MakeMockReaderFactory()(
                                key, offset, count, limit);
                        }
                        b_entered.set_value();
                        EXPECT_EQ(a_in.wait_for(std::chrono::seconds(3)),
                                  std::future_status::ready);
                        b_failed.set_value();
                        return arrow::Status::IOError(
                            "v2-batch1-unique-io-failure");
                    },
                    1,
                    milvus::proto::common::LoadPriority::HIGH,
                    MakeMockCellFinalizer()))));
        ASSERT_TRUE(op.hasException());
        try {
            op.throwUnlessValue();
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::StorageError);
            EXPECT_NE(
                std::string(error.what()).find("v2-batch1-unique-io-failure"),
                std::string::npos)
                << error.what();
        }
    }
}

TEST(LoadCellBatchesAsync,
     CacheSlotForegroundTakeoverPropagatesRealErrorWithoutRetry) {
    using namespace std::chrono_literals;
    namespace cache = milvus::cachinglayer;

    auto& budget = milvus::cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_bytes = budget.CapacityBytes();
    const auto previous_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(0);
    auto restore_budget = folly::makeGuard([&] {
        budget.SetCapacityBytes(previous_bytes);
        budget.SetCapacitySlots(previous_slots);
    });
    auto& pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::HIGH);
    const auto previous_threads = pool.numThreads();
    pool.setNumThreads(2);
    auto restore_pool =
        folly::makeGuard([&] { pool.setNumThreads(previous_threads); });

    class DualBatchTranslator final
        : public cache::Translator<milvus::GroupChunk>,
          public cache::StreamingTranslator<milvus::GroupChunk> {
     public:
        DualBatchTranslator(BatchReaderFactory factory,
                            std::function<void()> on_speculative)
            : factory_(std::move(factory)),
              on_speculative_(std::move(on_speculative)) {
        }

        size_t
        num_cells() const override {
            return 2;
        }
        cache::cid_t
        cell_id_of(cache::uid_t uid) const override {
            return uid;
        }
        const std::string&
        key() const override {
            return key_;
        }
        cache::Meta*
        meta() override {
            return &meta_;
        }
        int64_t
        cells_storage_bytes(
            const std::vector<cache::cid_t>& ids) const override {
            return static_cast<int64_t>(ids.size());
        }
        cache::LoadingResourceUsage
        estimated_loading_usage(
            const std::vector<cache::cid_t>& ids) const override {
            const auto bytes = cells_storage_bytes(ids);
            return {{bytes, 0}, {bytes, 0}, {}};
        }
        std::vector<
            std::pair<cache::cid_t, std::unique_ptr<milvus::GroupChunk>>>
        get_cells(milvus::OpContext*,
                  const std::vector<cache::cid_t>&) override {
            ADD_FAILURE() << "expected streaming load_cells";
            return {};
        }
        folly::coro::Task<void>
        load_cells(milvus::OpContext* ctx,
                   const std::vector<cache::cid_t>& ids,
                   Publish publish,
                   bool speculative) override {
            if (speculative) {
                on_speculative_();
                throw cache::PrefetchDeferred{};
            }
            std::vector<CellSpec> specs;
            specs.reserve(ids.size());
            for (auto cid : ids) {
                specs.push_back({cid, static_cast<size_t>(cid), 0, 1, 1});
            }
            co_await LoadCellBatchesAsync(
                ctx,
                std::move(specs),
                factory_,
                1,
                milvus::proto::common::LoadPriority::HIGH,
                MakeMockCellFinalizer(),
                [&](int64_t cid, std::unique_ptr<milvus::GroupChunk> chunk) {
                    publish(static_cast<cache::cid_t>(cid), std::move(chunk));
                },
                speculative);
        }

     private:
        BatchReaderFactory factory_;
        std::function<void()> on_speculative_;
        std::string key_{"v2-takeover-real-error"};
        cache::Meta meta_{cache::StorageType::MEMORY,
                          cache::CellIdMappingMode::IDENTICAL,
                          cache::CellDataType::OTHER,
                          CacheWarmupPolicy_Disable,
                          true};
    };

    const cache::ResourceUsage limit{16, 0};
    auto dlist = std::make_shared<cache::internal::DList>(
        true, limit, limit, limit, cache::EvictionConfig{});

    struct Signal {
        std::promise<void> promise;
        std::shared_future<void> future{promise.get_future().share()};
        std::once_flag once;

        void
        Set() {
            std::call_once(once, [&] { promise.set_value(); });
        }

        std::future_status
        WaitFor(std::chrono::milliseconds timeout) const {
            return future.wait_for(timeout);
        }
    };

    const std::string unique_b_error = "v2-cell-b-unique-io-error-56190";
    std::atomic<int> b_reads{0};
    Signal hint_entered, release_hint, a_entered, b_entered, waiter_joined,
        b_failed;
    folly::CancellationSource owner_cancel;

    auto translator = std::make_unique<DualBatchTranslator>(
        [&](size_t key, int64_t offset, int64_t count, int64_t limit)
            -> arrow::Result<std::vector<std::shared_ptr<arrow::Table>>> {
            if (key == 0) {
                a_entered.Set();
                EXPECT_EQ(b_entered.WaitFor(3s), std::future_status::ready);
                EXPECT_EQ(b_failed.WaitFor(3s), std::future_status::ready);
                owner_cancel.requestCancellation();
                return arrow::Status::Cancelled("v2-batch-a-cancelled");
            }
            ++b_reads;
            b_entered.Set();
            EXPECT_EQ(a_entered.WaitFor(3s), std::future_status::ready);
            EXPECT_EQ(waiter_joined.WaitFor(3s), std::future_status::ready);
            b_failed.Set();
            return arrow::Status::IOError(unique_b_error);
        },
        [&] {
            hint_entered.Set();
            EXPECT_EQ(release_hint.WaitFor(3s), std::future_status::ready);
        });
    auto slot = std::make_shared<cache::CacheSlot<milvus::GroupChunk>>(
        std::move(translator), dlist.get(), true, true, true, 3s, 0ms);

    // Exercise the full hint -> PrefetchDeferred -> foreground takeover path.
    milvus::OpContext hint_ctx;
    auto hint_future = std::async(std::launch::async, [&] {
        slot->PrefetchCells(&hint_ctx, {0, 1});
    });
    auto unblock_hint = folly::makeGuard([&] {
        release_hint.Set();
        if (hint_future.valid()) {
            try {
                hint_future.get();
            } catch (...) {
            }
        }
    });
    ASSERT_EQ(hint_entered.WaitFor(3s), std::future_status::ready);

    milvus::OpContext owner(owner_cancel.getToken()), peer;
    folly::ManualExecutor owner_exec, peer_exec;
    auto owner_future = slot->PinCells(&owner, {0, 1}).via(&owner_exec);
    auto peer_future = slot->PinCells(&peer, {1}).via(&peer_exec);
    // Declared after both executors and futures so reverse destruction unblocks
    // all gates and drives owner -> peer to completion before ~peer_exec().
    auto drain_executors = folly::makeGuard([&] {
        release_hint.Set();
        if (hint_future.valid()) {
            try {
                hint_future.get();
            } catch (...) {
            }
        }
        owner_cancel.requestCancellation();
        a_entered.Set();
        b_entered.Set();
        waiter_joined.Set();
        b_failed.Set();
        if (owner_future.valid()) {
            owner_exec.waitFor(owner_future);
            try {
                (void)std::move(owner_future).get();
            } catch (...) {
            }
        }
        if (peer_future.valid()) {
            peer_exec.waitFor(peer_future);
            try {
                (void)std::move(peer_future).get();
            } catch (...) {
            }
        }
        owner_exec.drain();
        peer_exec.drain();
    });
    owner_exec.drain();
    peer_exec.drain();
    EXPECT_FALSE(owner_future.isReady());
    EXPECT_FALSE(peer_future.isReady());

    // Defer the hint so owner deterministically retries and takes over {0, 1}
    // as foreground demand, then drain peer_exec so peer joins owner on cell B.
    release_hint.Set();
    EXPECT_THROW(hint_future.get(), cache::PrefetchDeferred);

    owner_exec.drain();
    EXPECT_FALSE(owner_future.isReady());
    const auto a_status = a_entered.WaitFor(3s);
    const auto b_status = b_entered.WaitFor(3s);
    EXPECT_EQ(a_status, std::future_status::ready);
    EXPECT_EQ(b_status, std::future_status::ready);
    if (a_status != std::future_status::ready ||
        b_status != std::future_status::ready) {
        return;
    }
    peer_exec.drain();
    EXPECT_FALSE(peer_future.isReady());
    waiter_joined.Set();

    owner_exec.waitFor(owner_future);
    try {
        std::move(owner_future).get();
        FAIL() << "expected StorageError for owner";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::StorageError);
        EXPECT_NE(std::string(error.what()).find(unique_b_error),
                  std::string::npos)
            << error.what();
    }
    peer_exec.waitFor(peer_future);
    try {
        std::move(peer_future).get();
        FAIL() << "expected StorageError for peer waiter";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::StorageError);
        EXPECT_NE(std::string(error.what()).find(unique_b_error),
                  std::string::npos)
            << error.what();
    }
    drain_executors.dismiss();
    unblock_hint.dismiss();
    EXPECT_EQ(b_reads.load(), 1);
    EXPECT_FALSE(slot->IsCached(1));
    ASSERT_TRUE(cache::SemiInlineGet(
        dlist->ReserveLoadingResourceWithTimeout(limit, 0ms)));
    dlist->ReleaseLoadingResource(limit);
}
