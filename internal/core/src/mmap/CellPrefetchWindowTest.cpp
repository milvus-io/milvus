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
#include <optional>
#include <vector>

#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>

#include "cachinglayer/CacheSlot.h"
#include "common/Chunk.h"
#include "common/PrometheusClient.h"
#include <folly/executors/ManualExecutor.h>
#include "mmap/CellPrefetchWindow.h"
#include "storage/PrefetchThreadPool.h"

namespace milvus {
namespace {
using namespace std::chrono_literals;
using cachinglayer::PinWrapper;

TEST(CellPrefetchWindowTest, DispatchesOneBatchPerActiveRequest) {
    auto pool = GetPrefetchThreadPool();
    auto threads = pool->numThreads();
    SetPrefetchThreadPoolSize(1);
    auto restore =
        folly::makeGuard([&] { SetPrefetchThreadPoolSize(threads); });
    std::promise<void> entered, release;
    auto gate = release.get_future();
    pool->add([&] {
        entered.set_value();
        gate.wait();
    });
    entered.get_future().wait();
    auto a = PrefetchExecutor::ForRequest(1);
    auto b = PrefetchExecutor::ForRequest(2);
    std::vector<int> seen;
    std::vector<folly::Future<folly::Unit>> futures;
    for (auto id : {11, 12, 13, 21, 22}) {
        futures.push_back(
            (id < 20 ? a : b).Submit([&, id] { seen.push_back(id); }));
    }
    release.set_value();
    for (auto& done : futures) std::move(done).get();
    EXPECT_EQ(seen, (std::vector<int>{11, 21, 12, 22, 13}));
}

TEST(CellPrefetchWindowTest, DemandBypassesQueuedReadAndSeekRetractsIt) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    std::promise<void> release;
    auto gate = release.get_future();
    pool->add([&] { gate.wait(); });
    std::vector<int64_t> warm, pins;
    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext*, const auto& ids) {
            warm.insert(warm.end(), ids.begin(), ids.end());
        },
        [&](OpContext*, int64_t id, bool* waited) {
            pins.push_back(id);
            *waited = true;
            return PinWrapper<Chunk*>{};
        }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        32,
        [](int64_t id) { return id; },
        2);
    auto demand = std::async(std::launch::async, [&] {
        window.Prime(0);
        window.Pin(0, 0);
        window.Seek(20);
    });
    auto ready = demand.wait_for(2s);
    release.set_value();
    demand.get();
    executor.Submit([] {}).get();
    EXPECT_EQ(ready, std::future_status::ready);
    EXPECT_EQ(pins, (std::vector<int64_t>{0}));
    EXPECT_TRUE(warm.empty());
}

TEST(CellPrefetchWindowTest, DemandWaitGrowsOnlyUnsubmittedBatches) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    std::vector<std::vector<int64_t>> reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext*, const auto& ids) { reads.push_back(ids); },
        [](OpContext*, int64_t, bool* waited) {
            *waited = true;
            return PinWrapper<Chunk*>{};
        }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        40,
        [](int64_t id) { return id; },
        2);
    for (auto id : {0, 1, 2, 3, 5, 9}) {
        window.Pin(id, id);
        executor.Submit([] {}).get();
    }
    EXPECT_EQ(
        reads,
        (std::vector<std::vector<int64_t>>{{1, 2},
                                           {3, 4},
                                           {5, 6, 7, 8},
                                           {9, 10, 11, 12, 13, 14, 15, 16},
                                           {17, 18, 19, 20, 21, 22, 23, 24}}));
}

TEST(CellPrefetchWindowTest, FirstPrimedBatchCanSignalAnIoWait) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    std::vector<std::vector<int64_t>> reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext*, const auto& ids) { reads.push_back(ids); },
        [](OpContext*, int64_t id, bool* waited) {
            *waited = id == 0;
            return PinWrapper<Chunk*>{};
        }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        12,
        [](int64_t id) { return id; },
        2);
    window.Prime(0);
    executor.Submit([] {}).get();
    window.Pin(0, 0);
    executor.Submit([] {}).get();
    window.Pin(2, 2);
    executor.Submit([] {}).get();
    EXPECT_EQ(
        reads,
        (std::vector<std::vector<int64_t>>{{0, 1}, {2, 3}, {4, 5, 6, 7}}));
}

TEST(CellPrefetchWindowTest, TakeLooksPastRepeatedOffsetsAndAllowsRevisits) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    const std::vector<int64_t> cells{0, 0, 1, 1, -1, 2, 2, 0, 0};
    std::vector<int64_t> reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 4; },
        [&](OpContext*, const auto& ids) {
            reads.insert(reads.end(), ids.begin(), ids.end());
        },
        [](OpContext*, int64_t, bool*) { return PinWrapper<Chunk*>{}; }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        cells.size(),
        [&](int64_t i) { return cells.at(i); },
        4);
    // Only transitions pin a new cell. The queue barrier lets each assertion
    // observe exactly the hints submitted before the next transition.
    for (auto i : {0, 2, 5, 7}) {
        window.Pin(i, cells[i]);
        executor.Submit([] {}).get(5s);
        if (i == 0) {
            EXPECT_EQ(reads, (std::vector<int64_t>{1}));
        } else if (i == 2) {
            EXPECT_EQ(reads, (std::vector<int64_t>{1, 2}));
        } else {
            EXPECT_EQ(reads, (std::vector<int64_t>{1, 2, 0}));
        }
    }
}

TEST(CellPrefetchWindowTest, TakeSkipsTheTailOfAMultiCellBatch) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    const std::vector<int64_t> cells{0, 1, 2, 2, -1, 3, 4};
    std::vector<std::vector<int64_t>> reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext*, const auto& ids) { reads.push_back(ids); },
        [](OpContext*, int64_t, bool*) { return PinWrapper<Chunk*>{}; }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        cells.size(),
        [&](int64_t i) { return cells.at(i); },
        2);
    window.Pin(0, 0);
    executor.Submit([] {}).get(5s);
    window.Pin(1, 1);
    executor.Submit([] {}).get(5s);
    EXPECT_EQ(reads, (std::vector<std::vector<int64_t>>{{1, 2}, {3, 4}}));
}

TEST(CellPrefetchWindowTest, TakeResumesBoundedPlanningWithoutRepinning) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    int inspected = 0;
    std::vector<int64_t> pins, reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 8; },
        [&](OpContext*, const auto& ids) {
            reads.insert(reads.end(), ids.begin(), ids.end());
        },
        [&](OpContext*, int64_t id, bool*) {
            pins.push_back(id);
            return PinWrapper<Chunk*>{};
        }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        802,
        [&](int64_t i) {
            ++inspected;
            return i >= 800 ? 1 : (i > 0 && i % 3 == 0 ? -1 : 0);
        },
        4);
    window.Pin(0, 0);
    EXPECT_EQ(inspected, 256);
    for (int i = 1; i < 800; ++i) {
        if (i % 3 == 0) {
            continue;
        }
        const int before = inspected;
        window.AdvanceRun(i + 1);
        ASSERT_LE(inspected - before, 256);
    }
    executor.Submit([] {}).get(5s);
    EXPECT_EQ(inspected, 800);
    EXPECT_EQ(pins, (std::vector<int64_t>{0}));
    EXPECT_EQ(reads, (std::vector<int64_t>{1}));
}

TEST(CellPrefetchWindowTest, TakeJumpsPastQueuedRangeWithoutRepinning) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);
    const std::vector<int64_t> cells{0, 1, 0, 2};
    std::vector<int64_t> pins, reads;
    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext*, const auto& ids) {
            reads.insert(reads.end(), ids.begin(), ids.end());
        },
        [&](OpContext*, int64_t id, bool*) {
            pins.push_back(id);
            return PinWrapper<Chunk*>{};
        }};
    detail::CellPrefetchWindow window(
        std::move(source),
        nullptr,
        executor,
        cells.size(),
        [&](int64_t i) { return cells.at(i); },
        1);
    std::promise<void> release;
    pool->add([gate = release.get_future()] { gate.wait_for(5s); });
    window.Pin(0, 0);
    // Jump to the second occurrence of 0. Its successor is 2, and the
    // outstanding hint for 1 must be retracted before the worker starts.
    window.AdvanceRun(3);
    release.set_value();
    executor.Submit([] {}).get(5s);
    EXPECT_EQ(pins, (std::vector<int64_t>{0}));
    EXPECT_EQ(reads, (std::vector<int64_t>{2}));
}

double
ReadPrefetchColdBytes() {
    for (const auto& family :
         monitor::getPrometheusClient().GetRegistry().Collect()) {
        if (family.name == "internal_core_prefetch_cold_bytes_total") {
            return family.metric.at(0).counter.value;
        }
    }
    return 0;
}

TEST(CellPrefetchWindowTest, RollingLookaheadSurvivesExpiredOpContext) {
    const auto before = ReadPrefetchColdBytes();
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    PrefetchExecutor executor(pool);

    folly::CancellationSource stop;
    auto caller_ctx = std::make_unique<OpContext>(stop.getToken());
    // Mark speculative so a stale parent_ dereference would both UAF and divert
    // cold bytes away from ObservePrefetchColdBytes().
    caller_ctx->speculative = true;
    caller_ctx->build_id = 42;
    caller_ctx->runtime_load_priority = milvus::LoadSchedulingPriority::Low;
    caller_ctx->coload_fields = {101, 102};
    auto pinned = std::make_shared<int>(7);
    caller_ctx->pinned_segment_state = pinned;
    caller_ctx->pinned_state_owner = pinned.get();
    const auto expected_seq = caller_ctx->sequence_id;

    std::promise<void> entered, release;
    auto gate = release.get_future();
    uint64_t observed_seq = 0;
    int64_t observed_build_id = 0;
    std::optional<milvus::LoadSchedulingPriority> observed_priority;
    std::vector<int64_t> observed_coload_fields;
    std::shared_ptr<const void> observed_pinned_state;
    const void* observed_pinned_owner = nullptr;
    bool observed_speculative = false;
    bool observed_cancellable = true;

    detail::CellPrefetchSource source{
        [](int64_t) { return 1; },
        [&](OpContext* task_ctx, const auto&) {
            ASSERT_NE(task_ctx, nullptr);
            observed_seq = task_ctx->sequence_id;
            observed_build_id = task_ctx->build_id;
            observed_priority = task_ctx->runtime_load_priority;
            observed_coload_fields = task_ctx->coload_fields;
            observed_pinned_state = task_ctx->pinned_segment_state;
            observed_pinned_owner = task_ctx->pinned_state_owner;
            observed_speculative = task_ctx->speculative;
            observed_cancellable =
                task_ctx->cancellation_token.canBeCancelled();
            entered.set_value();
            gate.wait();
            task_ctx->storage_usage.scanned_cold_bytes.fetch_add(
                4096, std::memory_order_relaxed);
        },
        [](OpContext*, int64_t, bool*) { return PinWrapper<Chunk*>{}; }};

    std::optional<detail::CellPrefetchWindow> window;
    window.emplace(
        std::move(source),
        caller_ctx.get(),
        executor,
        8,
        [](int64_t id) { return id; },
        1);
    auto release_gate = folly::makeGuard([&] {
        try {
            release.set_value();
        } catch (const std::future_error&) {
        }
    });
    window->Prime(0);
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    // Destroy the caller's OpContext while the lookahead task is still running.
    stop.requestCancellation();
    caller_ctx.reset();

    release.set_value();
    release_gate.dismiss();
    // Window destructor joins the task so ScopedPrefetchOpContext destroys and
    // publishes physical cold bytes before assertions run.
    window.reset();

    EXPECT_EQ(observed_seq, expected_seq);
    EXPECT_EQ(observed_build_id, 42);
    EXPECT_EQ(observed_priority,
              std::optional<milvus::LoadSchedulingPriority>{
                  milvus::LoadSchedulingPriority::Low});
    EXPECT_EQ(observed_coload_fields, (std::vector<int64_t>{101, 102}));
    EXPECT_EQ(observed_pinned_state, pinned);
    EXPECT_EQ(observed_pinned_owner, pinned.get());
    EXPECT_TRUE(observed_speculative);
    EXPECT_FALSE(observed_cancellable);
    EXPECT_EQ(ReadPrefetchColdBytes(), before + 4096);
}

TEST(CellPrefetchWindowTest,
     RollingLookaheadMergesStopTokenIntoPrefetchStopToken) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);

    for (const bool cancel_via_existing_stop : {false, true}) {
        SCOPED_TRACE(cancel_via_existing_stop);
        folly::CancellationSource request_cancel;
        folly::CancellationSource existing_stop;
        PrefetchExecutor executor(pool, request_cancel.getToken());

        OpContext caller_ctx(request_cancel.getToken());
        caller_ctx.prefetch_stop_token = existing_stop.getToken();

        std::promise<void> entered, release;
        auto gate = release.get_future();
        bool observed_cancel_cancellable = true;
        bool observed_stop_before = true;
        bool observed_stop_after = false;

        detail::CellPrefetchSource source{
            [](int64_t) { return 1; },
            [&](OpContext* task_ctx, const auto&) {
                ASSERT_NE(task_ctx, nullptr);
                observed_cancel_cancellable =
                    task_ctx->cancellation_token.canBeCancelled();
                observed_stop_before =
                    task_ctx->prefetch_stop_token.isCancellationRequested();
                entered.set_value();
                gate.wait();
                observed_stop_after =
                    task_ctx->prefetch_stop_token.isCancellationRequested();
            },
            [](OpContext*, int64_t, bool*) { return PinWrapper<Chunk*>{}; }};

        std::optional<detail::CellPrefetchWindow> window;
        window.emplace(
            std::move(source),
            &caller_ctx,
            executor,
            8,
            [](int64_t id) { return id; },
            1);
        auto release_gate = folly::makeGuard([&] {
            try {
                release.set_value();
            } catch (const std::future_error&) {
            }
        });
        window->Prime(0);
        ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

        if (cancel_via_existing_stop) {
            existing_stop.requestCancellation();
        } else {
            request_cancel.requestCancellation();
        }

        release.set_value();
        release_gate.dismiss();
        window.reset();

        EXPECT_FALSE(observed_cancel_cancellable);
        EXPECT_FALSE(observed_stop_before);
        EXPECT_TRUE(observed_stop_after);
    }
}

struct TestCell {
    cachinglayer::ResourceUsage
    CellByteSize() const {
        return {1, 0};
    }
};

class StreamingTestTranslator final
    : public cachinglayer::Translator<TestCell>,
      public cachinglayer::StreamingTranslator<TestCell> {
 public:
    using Id = cachinglayer::cid_t;
    using Results = std::vector<std::pair<Id, std::unique_ptr<TestCell>>>;
    size_t
    num_cells() const override {
        return 2;
    }
    Id
    cell_id_of(cachinglayer::uid_t id) const override {
        return id;
    }
    const std::string&
    key() const override {
        return key_;
    }
    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }
    int64_t
    cells_storage_bytes(const std::vector<Id>& ids) const override {
        return ids.size();
    }
    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(const std::vector<Id>& ids) const override {
        return {{cells_storage_bytes(ids), 0}, {}, {}};
    }
    Results
    get_cells(OpContext*, const std::vector<Id>&) override {
        ADD_FAILURE() << "cache bypassed streaming translator";
        return {};
    }
    folly::coro::Task<void>
    load_cells(OpContext*,
               const std::vector<Id>& ids,
               Publish publish,
               bool speculative) override {
        if (speculative) {
            ++attempts;
            if (!defer && publish_first) {
                publish(0, std::make_unique<TestCell>());
            }
            entered.set_value();
            gate.wait();
            if (defer)
                throw cachinglayer::PrefetchDeferred();
            throw SegcoreError(ErrorCode::FileReadFailed,
                               "injected tail read failure");
        }
        for (auto id : ids) {
            demand_ids.push_back(id);
            publish(id, std::make_unique<TestCell>());
        }
        co_return;
    }

    std::promise<void> entered, release;
    std::future<void> gate{release.get_future()};
    bool defer{false};
    bool publish_first{true};
    std::atomic<int> attempts{0};
    std::vector<Id> demand_ids;

 private:
    std::string key_{"streamed-test"};
    cachinglayer::Meta meta_{cachinglayer::StorageType::MEMORY,
                             cachinglayer::CellIdMappingMode::IDENTICAL,
                             cachinglayer::CellDataType::OTHER,
                             CacheWarmupPolicy_Disable,
                             true};
};

class StreamingPinTest : public ::testing::Test {
 protected:
    using Slot = cachinglayer::CacheSlot<TestCell>;
    const cachinglayer::ResourceUsage limit{1024, 0};
    cachinglayer::internal::DList list{
        false, limit, limit, limit, cachinglayer::EvictionConfig{}};
    StreamingTestTranslator* translator;
    std::shared_ptr<Slot> slot;
    void
    SetUp() override {
        auto t = std::make_unique<StreamingTestTranslator>();
        translator = t.get();
        slot = std::make_shared<Slot>(
            std::move(t), &list, true, true, true, 5s, 5s);
    }
};

TEST_F(StreamingPinTest, PublishedCellSurvivesFailureOfTheOtherCell) {
    OpContext ctx;
    auto batch = std::async(std::launch::async, [&] {
        return cachinglayer::SemiInlineGet(
            slot->PinCells(&ctx, {0, 1}, nullptr, true));
    });
    translator->entered.get_future().wait();
    bool waited = true;
    auto single = std::async(std::launch::async, [&] {
        return cachinglayer::SemiInlineGet(
            slot->PinCells(nullptr, {0}, &waited));
    });
    auto early = single.wait_for(2s);
    auto pending = batch.wait_for(0s);
    translator->release.set_value();
    ASSERT_NE(single.get()->get_cell_of(0), nullptr);
    EXPECT_FALSE(waited);
    EXPECT_EQ(early, std::future_status::ready);
    EXPECT_EQ(pending, std::future_status::timeout);
    EXPECT_THROW(batch.get(), SegcoreError);
    EXPECT_EQ(ctx.storage_usage.scanned_cold_bytes.load(), 1);
    EXPECT_EQ(ctx.storage_usage.scanned_total_bytes.load(), 0);
    EXPECT_TRUE(slot->IsCached(0));
    EXPECT_FALSE(slot->IsCached(1));
    cachinglayer::SemiInlineGet(slot->PinCells(nullptr, {0, 1}, &waited));
    EXPECT_TRUE(waited);
    EXPECT_EQ(translator->demand_ids, (std::vector<cachinglayer::cid_t>{1}));
}

TEST_F(StreamingPinTest, CancellationReleasesOnlyTheJoinedWaiter) {
    auto hint = std::async(std::launch::async, [&] {
        return cachinglayer::SemiInlineGet(
            slot->PinCells(nullptr, {0, 1}, nullptr, true));
    });
    translator->entered.get_future().wait();
    folly::ManualExecutor executor;
    folly::CancellationSource stop;
    OpContext ctx(stop.getToken());
    auto joined = slot->PinCells(&ctx, {1}).via(&executor);
    executor.drain();
    EXPECT_FALSE(joined.isReady());
    stop.requestCancellation();
    executor.drain();
    bool cancelled_before_release = joined.isReady();
    translator->release.set_value();
    EXPECT_THROW(hint.get(), SegcoreError);
    executor.waitFor(joined);
    try {
        std::move(joined).get();
        FAIL() << "expected a cancelled foreground waiter";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_TRUE(cancelled_before_release);
    EXPECT_TRUE(slot->IsCached(0));
}

TEST_F(StreamingPinTest, ForegroundRetriesUnadmittedHint) {
    translator->defer = true;
    auto hint = std::async(std::launch::async, [&] {
        return cachinglayer::SemiInlineGet(
            slot->PinCells(nullptr, {1}, nullptr, true));
    });
    translator->entered.get_future().wait();
    // Drive the demand coroutine until it suspends on the speculative claim.
    folly::ManualExecutor executor;
    auto demand = slot->PinCells(nullptr, {1}).via(&executor);
    executor.drain();
    EXPECT_FALSE(demand.isReady());
    translator->release.set_value();
    EXPECT_THROW(hint.get(), cachinglayer::PrefetchDeferred);
    executor.waitFor(demand);
    EXPECT_NE(std::move(demand).get()->get_cell_of(1), nullptr);
    EXPECT_EQ(translator->attempts, 1);
    EXPECT_EQ(translator->demand_ids, (std::vector<cachinglayer::cid_t>{1}));
}

TEST_F(StreamingPinTest, ForegroundRetriesAfterAnotherSpeculativeCellFails) {
    translator->publish_first = false;
    auto hint = std::async(std::launch::async, [&] {
        return cachinglayer::SemiInlineGet(
            slot->PinCells(nullptr, {0, 1}, nullptr, true));
    });
    translator->entered.get_future().wait();

    folly::ManualExecutor executor;
    auto demand = slot->PinCells(nullptr, {1}).via(&executor);
    executor.drain();
    EXPECT_FALSE(demand.isReady());
    translator->release.set_value();

    try {
        hint.get();
        FAIL() << "expected the original speculative read error";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    executor.waitFor(demand);
    EXPECT_NE(std::move(demand).get()->get_cell_of(1), nullptr);
    EXPECT_EQ(translator->demand_ids, (std::vector<cachinglayer::cid_t>{1}));
}

}  // namespace
}  // namespace milvus
