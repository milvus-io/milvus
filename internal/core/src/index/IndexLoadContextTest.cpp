// Copyright(C) 2019 - 2020 Zilliz.All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>
#include <thread>

#include "index/IndexLoadContext.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "folly/coro/Baton.h"
#include "folly/executors/ManualExecutor.h"

namespace milvus::index {
namespace {

TEST(IndexLoadContextTest, PriorityOverridePreservesCallerStateAndAccounting) {
    folly::CancellationSource cancel;
    OpContext parent(cancel.getToken());
    parent.coload_fields = {101, 102};
    parent.pinned_segment_state = std::make_shared<const int>(7);
    parent.pinned_state_owner = &parent;
    for (const auto runtime : {std::optional<int32_t>{},
                               std::optional<int32_t>{0},
                               std::optional<int32_t>{1}}) {
        parent.runtime_load_priority = runtime;
        {
            IndexLoadContext load(&parent, 1);
            EXPECT_EQ(load.ctx.sequence_id, parent.sequence_id);
            EXPECT_EQ(load.ctx.runtime_load_priority, runtime.value_or(1));
            EXPECT_EQ(load.ctx.coload_fields, parent.coload_fields);
            EXPECT_EQ(load.ctx.pinned_segment_state,
                      parent.pinned_segment_state);
            EXPECT_EQ(load.ctx.pinned_state_owner, &parent);
            cancel.requestCancellation();
            EXPECT_TRUE(load.ctx.cancellation_token.isCancellationRequested());
            load.ctx.storage_usage.scanned_cold_bytes = 3;
            load.ctx.storage_usage.scanned_total_bytes = 5;
        }
        EXPECT_EQ(parent.runtime_load_priority, runtime);
    }
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 9);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 15);
    IndexLoadContext warmup(nullptr, 1);
    EXPECT_GT(warmup.ctx.sequence_id, parent.sequence_id);
    EXPECT_EQ(warmup.ctx.runtime_load_priority, 1);
}

TEST(IndexLoadContextTest,
     SingleCellAsyncEntrySuspendsAndPreservesFailureAccounting) {
    for (const bool cancel : {false, true}) {
        folly::ManualExecutor executor;
        folly::coro::Baton gate;
        folly::CancellationSource cancellation;
        OpContext parent(cancellation.getToken());
        parent.runtime_load_priority = 1;
        parent.pinned_segment_state = std::make_shared<const int>(7);
        bool entered = false;
        bool fail = true;
        auto load =
            [&](OpContext* ctx) -> folly::coro::Task<std::unique_ptr<int>> {
            // Fail immediately if the async entry falls back to blockingWait.
            if ((co_await folly::coro::co_current_executor) != &executor)
                throw std::runtime_error("loader lost the awaiting executor");
            entered = true;
            EXPECT_EQ(ctx->runtime_load_priority, 1);
            EXPECT_EQ(ctx->pinned_segment_state, parent.pinned_segment_state);
            ctx->storage_usage.scanned_cold_bytes += 3;
            ctx->storage_usage.scanned_total_bytes += 5;
            co_await gate;
            if (fail) {
                if (ctx->cancellation_token.isCancellationRequested())
                    ThrowInfo(FollyCancel, "injected cancelled load");
                throw std::runtime_error("injected load failure");
            }
            co_return std::make_unique<int>(42);
        };
        SingleCellIndexStorageTranslator<int> translator(
            test::TestIndexCacheConfig(), false, std::move(load));
        cachinglayer::Translator<int>& interface = translator;
        const std::vector<cachinglayer::cid_t> cids{0};
        auto pending =
            interface.get_cells_async(&parent, cids).semi().via(&executor);
        executor.drain();
        ASSERT_TRUE(entered);
        EXPECT_FALSE(pending.isReady());
        bool other_work = false;
        executor.add([&] { other_work = true; });
        executor.drain();
        EXPECT_TRUE(other_work);
        if (cancel)
            cancellation.requestCancellation();
        gate.post();
        if (cancel) {
            try {
                (void)std::move(pending).getVia(&executor);
                FAIL() << "cancelled load succeeded";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), FollyCancel);
            }
        } else {
            EXPECT_THROW(std::move(pending).getVia(&executor),
                         std::runtime_error);
        }
        EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 3);
        EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 5);
        fail = false;
        parent.cancellation_token = {};
        auto retry =
            interface.get_cells_async(&parent, cids).semi().via(&executor);
        auto cells = std::move(retry).getVia(&executor);
        ASSERT_EQ(cells.size(), 1);
        EXPECT_EQ(cells[0].first, 0);
        ASSERT_NE(cells[0].second, nullptr);
        EXPECT_EQ(*cells[0].second, 42);
        EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 6);
        EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 10);
        EXPECT_EQ(parent.runtime_load_priority, 1);
        EXPECT_THROW(interface.get_cells(&parent, {1}), SegcoreError);
    }
}

TEST(IndexLoadContextTest, AsyncEstimateSuspendsAndPreservesFailureAccounting) {
    for (const bool cancel : {false, true}) {
        folly::ManualExecutor executor;
        folly::coro::Baton gate;
        folly::CancellationSource cancellation;
        OpContext parent(cancellation.getToken());
        parent.pinned_segment_state = std::make_shared<const int>(7);
        auto config = test::TestIndexCacheConfig();
        config.load_priority = 1;
        bool entered = false;
        bool fail = true;
        SingleCellIndexStorageTranslator<int> translator(
            config,
            false,
            [](OpContext*) -> folly::coro::Task<std::unique_ptr<int>> {
                ADD_FAILURE() << "estimating must not load this cell";
                co_return nullptr;
            },
            [&](OpContext* ctx)
                -> folly::coro::Task<cachinglayer::LoadingResourceUsage> {
                EXPECT_EQ(co_await folly::coro::co_current_executor, &executor);
                EXPECT_EQ(ctx->runtime_load_priority, 1);
                EXPECT_EQ(ctx->pinned_segment_state,
                          parent.pinned_segment_state);
                entered = true;
                ctx->storage_usage.scanned_cold_bytes += 3;
                ctx->storage_usage.scanned_total_bytes += 5;
                co_await gate;
                if (fail) {
                    if (ctx->cancellation_token.isCancellationRequested())
                        ThrowInfo(FollyCancel, "injected cancelled estimate");
                    throw std::runtime_error("injected estimate failure");
                }
                co_return cachinglayer::LoadingResourceUsage{
                    {100, 200}, {30, 40}, {50, 60}};
            });
        const cachinglayer::AsyncLoadingEstimator& estimator = translator;
        const std::vector<cachinglayer::cid_t> cids{0};
        auto pending = estimator.estimated_loading_usage_async(&parent, cids)
                           .semi()
                           .via(&executor);
        executor.drain();
        ASSERT_TRUE(entered);
        EXPECT_FALSE(pending.isReady());
        bool other_work = false;
        executor.add([&] { other_work = true; });
        executor.drain();
        EXPECT_TRUE(other_work);
        if (cancel)
            cancellation.requestCancellation();
        gate.post();
        if (cancel) {
            try {
                (void)std::move(pending).getVia(&executor);
                FAIL() << "cancelled estimate succeeded";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), FollyCancel);
            }
        } else {
            EXPECT_THROW(std::move(pending).getVia(&executor),
                         std::runtime_error);
        }
        EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 3);
        EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 5);
        fail = false;
        parent.cancellation_token = {};
        auto retry = estimator.estimated_loading_usage_async(&parent, cids)
                         .semi()
                         .via(&executor);
        const auto usage = std::move(retry).getVia(&executor);
        EXPECT_EQ(usage.resident, (cachinglayer::ResourceUsage{100, 200}));
        EXPECT_EQ(usage.private_overhead,
                  (cachinglayer::ResourceUsage{30, 40}));
        EXPECT_EQ(usage.shared_overhead, (cachinglayer::ResourceUsage{50, 60}));
        EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 6);
        EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 10);
        EXPECT_FALSE(parent.runtime_load_priority.has_value());
        const auto empty = folly::coro::blockingWait(
            estimator.estimated_loading_usage_async(&parent, {}));
        EXPECT_EQ(empty.resident, cachinglayer::ResourceUsage{});
        EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 10);
    }
}

TEST(IndexLoadContextTest,
     AsyncEstimateUsesConfiguredExecutorAndFixedFallback) {
    auto config = test::TestIndexCacheConfig();
    config.loaded_usage = {100, 200};
    config.loading_overhead = {30, 40};
    config.shared_loading_overhead = {50, 60};
    const auto caller_thread = std::this_thread::get_id();
    for (const bool dynamic : {false, true}) {
        for (const int priority : {0, 1}) {
            OpContext parent;
            parent.runtime_load_priority = priority;
            SingleCellIndexStorageTranslator<int>::EstimateFn estimate;
            if (dynamic) {
                estimate = [&](OpContext* ctx)
                    -> folly::coro::Task<cachinglayer::LoadingResourceUsage> {
                    EXPECT_EQ(ctx->runtime_load_priority, priority);
                    EXPECT_NE(std::this_thread::get_id(), caller_thread);
                    co_return cachinglayer::LoadingResourceUsage{
                        config.loaded_usage,
                        config.loading_overhead,
                        config.shared_loading_overhead};
                };
            }
            SingleCellIndexStorageTranslator<int> translator(
                config,
                true,
                [](OpContext*) -> folly::coro::Task<std::unique_ptr<int>> {
                    ADD_FAILURE() << "estimating must not load this cell";
                    co_return nullptr;
                },
                std::move(estimate));
            const auto usage = folly::coro::blockingWait(
                translator.estimated_loading_usage_async(&parent, {0}));
            EXPECT_EQ(usage.resident, config.loaded_usage);
            EXPECT_EQ(usage.private_overhead, config.loading_overhead);
            EXPECT_EQ(usage.shared_overhead, config.shared_loading_overhead);
        }
    }
}

}  // namespace
}  // namespace milvus::index
