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

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <utility>

#include <folly/executors/ManualExecutor.h>
#include <gtest/gtest.h>

#include "index/SingleCellIndexStorageTranslator.h"
#include "mmap/ChunkPrefetch.h"

namespace milvus {
namespace {

using namespace std::chrono_literals;

struct IndexTestCell {
    int value;

    cachinglayer::ResourceUsage
    CellByteSize() const {
        return {sizeof(value), 0};
    }
};

class ChunkPrefetchTest : public ::testing::Test {
 protected:
    using Slot = cachinglayer::CacheSlot<IndexTestCell>;
    using Loader = index::SingleCellIndexStorageTranslator<IndexTestCell>;
    using Load = folly::coro::Task<std::unique_ptr<IndexTestCell>>;

    std::shared_ptr<Slot>
    MakeSlot(std::string name, Loader::LoadFn load, bool use_async = false) {
        index::IndexCacheConfig config{
            std::move(name),
            cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                               cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy_Disable,
                               true},
            {sizeof(int), 0},
            {},
            64};
        return std::make_shared<Slot>(
            std::make_unique<Loader>(
                std::move(config), use_async, std::move(load)),
            &list_,
            true,
            true,
            true,
            5s,
            5s);
    }

    const cachinglayer::ResourceUsage limit_{1024, 0};
    cachinglayer::internal::DList list_{
        false, limit_, limit_, limit_, cachinglayer::EvictionConfig{}};
};

TEST_F(ChunkPrefetchTest, RetainedReaderClaimsItsOwnColdProbeOnlyOnce) {
    folly::CancellationSource stop;
    OpContext request(stop.getToken());
    int loads = 0;
    auto slot = MakeSlot("probe", [&](OpContext* ctx) -> Load {
        ++loads;
        EXPECT_TRUE(ctx->speculative);
        EXPECT_EQ(ctx->sequence_id, request.sequence_id);
        EXPECT_FALSE(ctx->retain_prefetch_pin);
        co_return std::make_unique<IndexTestCell>(42);
    });
    {
        ScopedPrefetchOpContext hint(&request);
        // The FM cost probe releases its temporary reader before the
        // evaluator acquires a retained pin on the same storage.
        cachinglayer::SemiInlineGet(slot->PinCells(hint.get(), {0}));
        EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 0);
        auto retained = cachinglayer::SemiInlineGet(
            slot->PinCells(hint.BeginRetainedPin(), {0}));
        hint.AccountRetainedPin();
        EXPECT_EQ(retained->get_ith_cell(0)->value, 42);
        EXPECT_EQ(hint.get()->storage_usage.scanned_cold_bytes.load(), 64);
    }
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 64);
    EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 64);
    cachinglayer::SemiInlineGet(slot->PinAllCells(&request));
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 128);
    EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 64);
    EXPECT_EQ(loads, 1);
}

TEST_F(ChunkPrefetchTest, CancellingAnIndexHintLeavesJoinedDemandAlive) {
    folly::CancellationSource stop;
    OpContext request(stop.getToken());
    OpContext demand;
    std::promise<void> entered, release;
    int loads = 0;
    auto load = [&](OpContext* ctx) -> Load {
        ++loads;
        EXPECT_TRUE(ctx->speculative);
        EXPECT_EQ(ctx->sequence_id, request.sequence_id);
        entered.set_value();
        EXPECT_EQ(release.get_future().wait_for(15s),
                  std::future_status::ready);
        EXPECT_FALSE(ctx->cancellation_token.isCancellationRequested());
        co_return std::make_unique<IndexTestCell>(42);
    };
    // Exercise cancellation across the actual index executor handoff.
    auto slot = MakeSlot("shared", std::move(load), /*use_async=*/true);
    auto hint = std::async(std::launch::async, [&] {
        ScopedPrefetchOpContext prefetch(&request);
        slot->PrefetchCells(prefetch.get(), {0});
    });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    folly::ManualExecutor executor;
    auto joined = slot->PinCells(&demand, {0}).via(&executor);
    executor.drain();
    EXPECT_FALSE(joined.isReady());
    stop.requestCancellation();
    release.set_value();
    hint.get();
    executor.drain();
    ASSERT_TRUE(joined.isReady());
    EXPECT_EQ(std::move(joined).get()->get_ith_cell(0)->value, 42);
    EXPECT_EQ(loads, 1);
    EXPECT_EQ(demand.storage_usage.scanned_total_bytes.load(), 64);
    EXPECT_EQ(demand.storage_usage.scanned_cold_bytes.load(), 0);
}

TEST_F(ChunkPrefetchTest, ConcurrentHintDoesNotMaskDemandOwnerFailure) {
    std::promise<void> entered, release;
    int loads = 0;
    auto slot = MakeSlot("foreground", [&](OpContext* ctx) -> Load {
        ++loads;
        EXPECT_FALSE(ctx->speculative);
        entered.set_value();
        EXPECT_EQ(release.get_future().wait_for(15s),
                  std::future_status::ready);
        throw SegcoreError(ErrorCode::DataFormatBroken, "invalid index");
        co_return nullptr;
    });
    OpContext first, second;
    auto owner = std::async(std::launch::async, [&] {
        cachinglayer::SemiInlineGet(slot->PinAllCells(&first));
    });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    folly::ManualExecutor executor;
    auto joined = slot->PinCells(&second, {0}).via(&executor);
    executor.drain();
    EXPECT_FALSE(joined.isReady());
    auto hint = std::async(std::launch::async,
                           [&] { PrefetchColdChunks(*slot, &first, {0}); });
    const auto status = hint.wait_for(5s);
    release.set_value();
    hint.get();
    EXPECT_EQ(status, std::future_status::ready);
    auto check_error = [](auto&& future) {
        try {
            std::move(future).get();
            FAIL() << "expected the foreground read error";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
    };
    check_error(owner);
    executor.drain();
    ASSERT_TRUE(joined.isReady());
    check_error(joined);
    EXPECT_EQ(loads, 1);
    EXPECT_FALSE(first.speculative);
    EXPECT_FALSE(slot->IsCached(0));
}

TEST_F(ChunkPrefetchTest, NestedIndexReadDefersInsteadOfWaitingForDemand) {
    std::promise<void> entered, release;
    auto inner = MakeSlot("raw", [&](OpContext* ctx) -> Load {
        EXPECT_FALSE(ctx->speculative);
        entered.set_value();
        EXPECT_EQ(release.get_future().wait_for(15s),
                  std::future_status::ready);
        co_return std::make_unique<IndexTestCell>(42);
    });
    OpContext request;
    int attempts = 0;
    auto outer = MakeSlot("index", [&](OpContext* ctx) -> Load {
        EXPECT_EQ(ctx->sequence_id, request.sequence_id);
        ++attempts;
        EXPECT_EQ(ctx->speculative, attempts == 1);
        // An index build needs every raw cell, even when it is speculative.
        auto raw = cachinglayer::SemiInlineGet(inner->PinAllCells(ctx));
        co_return std::make_unique<IndexTestCell>(*raw->get_ith_cell(0));
    });
    auto owner = std::async(std::launch::async, [&] {
        OpContext demand;
        cachinglayer::SemiInlineGet(inner->PinCells(&demand, {0}));
    });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    auto hint = std::async(std::launch::async, [&] {
        ScopedPrefetchOpContext prefetch(&request);
        return TryPrefetch([&] {
            cachinglayer::SemiInlineGet(
                outer->PinCells(prefetch.BeginRetainedPin(), {0}));
        });
    });
    const auto status = hint.wait_for(5s);
    release.set_value();
    owner.get();
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_FALSE(hint.get());
    EXPECT_FALSE(outer->IsCached(0));
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 0);
    auto pin = cachinglayer::SemiInlineGet(outer->PinCells(&request, {0}));
    EXPECT_EQ(pin->get_ith_cell(0)->value, 42);
    EXPECT_EQ(attempts, 2);
}

TEST_F(ChunkPrefetchTest, NestedFailureIsRetriedOnlyByActiveDemand) {
    enum class Outcome { Success, Cancelled, ReadFailure };
    for (auto outcome :
         {Outcome::Success, Outcome::Cancelled, Outcome::ReadFailure}) {
        SCOPED_TRACE(static_cast<int>(outcome));
        std::promise<void> entered, release;
        int loads = 0;
        auto inner = MakeSlot("raw", [&](OpContext* ctx) -> Load {
            if (++loads == 1) {
                EXPECT_TRUE(ctx->speculative);
                entered.set_value();
                EXPECT_EQ(release.get_future().wait_for(15s),
                          std::future_status::ready);
                throw SegcoreError(ErrorCode::FileReadFailed, "hint failed");
            }
            EXPECT_FALSE(ctx->speculative);
            if (outcome == Outcome::ReadFailure) {
                throw SegcoreError(ErrorCode::DataFormatBroken,
                                   "demand failed");
            }
            co_return std::make_unique<IndexTestCell>(42);
        });
        auto outer = MakeSlot("index", [&](OpContext* ctx) -> Load {
            auto raw = cachinglayer::SemiInlineGet(inner->PinCells(ctx, {0}));
            co_return std::make_unique<IndexTestCell>(*raw->get_ith_cell(0));
        });
        folly::CancellationSource stop;
        OpContext demand(stop.getToken());
        // Synchronous hints also accept a null parent and mapped chunk IDs.
        auto hint = std::async(std::launch::async, [&] {
            PrefetchColdChunks(*outer, nullptr, {3, 5});
        });
        ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
        folly::ManualExecutor executor;
        auto joined = inner->PinCells(&demand, {0}).via(&executor);
        executor.drain();
        EXPECT_FALSE(joined.isReady());
        if (outcome == Outcome::Cancelled) {
            stop.requestCancellation();
            executor.drain();
            EXPECT_TRUE(joined.isReady());
        }
        release.set_value();
        hint.get();
        executor.drain();
        ASSERT_TRUE(joined.isReady());
        if (outcome == Outcome::Success) {
            EXPECT_EQ(std::move(joined).get()->get_ith_cell(0)->value, 42);
        } else {
            try {
                std::move(joined).get();
                FAIL() << "expected the demand error";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(),
                          outcome == Outcome::Cancelled
                              ? ErrorCode::FollyCancel
                              : ErrorCode::DataFormatBroken);
            }
        }
        EXPECT_EQ(loads, outcome == Outcome::Cancelled ? 1 : 2);
        EXPECT_FALSE(outer->IsCached(0));
    }
}

}  // namespace
}  // namespace milvus
