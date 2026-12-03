// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/FileWriter.h"
#include "storage/LocalFileIOPool.h"

#include <barrier>
#include <chrono>
#include <future>
#include <thread>

#include "folly/OperationCancelled.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/InlineExecutor.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"

namespace milvus::storage::io {

// Seed tokens without real-time sleeps, keeping the real shared grant path.
class WriteRateLimiterTestAccessor {
 public:
    static void
    Seed(WriteRateLimiter& limiter, size_t bytes) {
        std::lock_guard lock(limiter.mutex_);
        limiter.available_bytes_ = bytes;
        limiter.last_refill_time_ = std::chrono::steady_clock::now();
    }
};

}  // namespace milvus::storage::io

namespace milvus::storage {
namespace {

using namespace std::chrono_literals;
using folly::coro::blockingWait;
using io::Priority;
using io::WriteRateLimiter;
using io::WriteRateLimiterTestAccessor;

class WriteAdmissionTest : public testing::Test {
 protected:
    void
    TearDown() override {
        pool_.Configure(0);
        limiter_.Configure(100000, 81920, 327680, -1, -1, -1);
    }

    LocalFileIOPool& pool_ = LocalFileIOPool::GetInstance();
    WriteRateLimiter& limiter_ = WriteRateLimiter::GetInstance();
};

TEST_F(WriteAdmissionTest, RateFastPathSharesTokensAndPreservesWaitHistory) {
    limiter_.Configure(60000000, 8192, 8192, 2, 1, 1);
    WriteRateLimiterTestAccessor::Seed(limiter_, 8192);
    WriteRateLimiter::WaitState state{7, 12345};
    EXPECT_EQ(blockingWait(limiter_.AcquireAsync(4097, state, 4096)), 4096);
    EXPECT_EQ(state.empty_loops, 7);
    EXPECT_EQ(state.total_wait_us, 12345);
    EXPECT_EQ(limiter_.Acquire(8192, 4096, Priority::HIGH), 8192);
    EXPECT_EQ(limiter_.Acquire(4096, 4096), 0);

    // A previous synchronous grant also leaves no separate async allowance.
    folly::ManualExecutor executor;
    folly::CancellationSource cancel;
    auto waiting =
        folly::coro::co_withExecutor(
            &executor,
            limiter_.AcquireAsync(
                4096, state, 4096, Priority::MIDDLE, cancel.getToken()))
            .start();
    executor.drain();
    EXPECT_FALSE(waiting.isReady());
    cancel.requestCancellation();
    executor.drain();
    EXPECT_THROW(std::move(waiting).get(), folly::OperationCancelled);
}

TEST_F(WriteAdmissionTest, RateWaitLeavesExecutorFreeAndCancelsPromptly) {
    limiter_.Configure(60000000, 8192, 8192, 1, 1, 1);
    folly::ManualExecutor executor;
    folly::CancellationSource cancel;
    WriteRateLimiter::WaitState state;
    auto waiting =
        folly::coro::co_withExecutor(
            &executor,
            folly::coro::co_withCancellation(
                cancel.getToken(), limiter_.AcquireAsync(4096, state, 4096)))
            .start();
    executor.drain();
    EXPECT_FALSE(waiting.isReady());
    bool ran = false;
    executor.add([&] { ran = true; });
    executor.drain();
    EXPECT_TRUE(ran);
    cancel.requestCancellation();
    executor.drain();
    EXPECT_TRUE(waiting.isReady());
    EXPECT_THROW(std::move(waiting).get(), folly::OperationCancelled);
    EXPECT_EQ(limiter_.Acquire(4096, 4096), 0);
}

TEST_F(WriteAdmissionTest, RateTimerRefillsAndReturnsAlignedPartialGrant) {
    limiter_.Configure(10000, 409600, 409600, 1, 1, 1);
    WriteRateLimiter::WaitState state;
    EXPECT_EQ(blockingWait(limiter_.AcquireAsync(8192, state, 4096)), 4096);
}

TEST_F(WriteAdmissionTest, RateRetryExhaustionAllowsOversizedAlignedWrite) {
    // Even a full bucket cannot supply an aligned block. Both paths must
    // eventually force progress rather than wait forever for an impossible grant.
    limiter_.Configure(1000, 1, 1, 1, 1, 1);
    for (const bool asynchronous : {false, true}) {
        WriteRateLimiter::WaitState state;
        const auto granted =
            asynchronous
                ? blockingWait(limiter_.AcquireAsync(8192, state, 4096))
                : limiter_.AcquireWithWait(8192, state, 4096);
        EXPECT_EQ(granted, 8192);
        EXPECT_EQ(state.empty_loops, 0);
        EXPECT_EQ(state.total_wait_us, 0);
    }
}

TEST_F(WriteAdmissionTest,
       RatePartialGrantDoesNotResetForcedProgressThreshold) {
    limiter_.Configure(60000000, 8192, 8192, 1, 1, 1);
    for (const bool asynchronous : {false, true}) {
        for (auto state : {WriteRateLimiter::WaitState{20, 0},
                           WriteRateLimiter::WaitState{0, 5000001}}) {
            WriteRateLimiterTestAccessor::Seed(limiter_, 4096);
            const auto acquire = [&](size_t bytes) {
                return asynchronous
                           ? blockingWait(
                                 limiter_.AcquireAsync(bytes, state, 4096))
                           : limiter_.AcquireWithWait(bytes, state, 4096);
            };
            EXPECT_EQ(acquire(8192), 4096);
            EXPECT_EQ(acquire(8192), 8192);
            EXPECT_EQ(state.empty_loops, 0);
            EXPECT_EQ(state.total_wait_us, 0);
        }
    }
}

TEST_F(WriteAdmissionTest, PreCancelledRequestsDoNotConsumeAvailableResources) {
    limiter_.Configure(60000000, 8192, 8192, 1, 1, 1);
    WriteRateLimiterTestAccessor::Seed(limiter_, 4096);
    pool_.Configure(1);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    WriteRateLimiter::WaitState state;
    EXPECT_THROW(blockingWait(limiter_.AcquireAsync(
                     4096, state, 4096, Priority::MIDDLE, cancel.getToken())),
                 folly::OperationCancelled);
    EXPECT_EQ(limiter_.Acquire(4096, 4096), 4096);
    EXPECT_THROW(blockingWait(pool_.AcquireWritePermitAsync(cancel.getToken())),
                 folly::OperationCancelled);
    auto permit = blockingWait(pool_.AcquireWritePermitAsync());
}

TEST_F(WriteAdmissionTest, UnlimitedAndEmptyRateRequestsDoNotWait) {
    limiter_.Configure(60000000, 8192, 8192, -1, 1, 1);
    WriteRateLimiter::WaitState state;
    EXPECT_EQ(
        blockingWait(limiter_.AcquireAsync(17, state, 4096, Priority::HIGH)),
        17);
    EXPECT_EQ(blockingWait(limiter_.AcquireAsync(0, state)), 0);
    EXPECT_EQ(state.empty_loops, 0);
    EXPECT_EQ(state.total_wait_us, 0);
    pool_.Configure(0);
    auto first = blockingWait(pool_.AcquireWritePermitAsync());
    auto second = blockingWait(pool_.AcquireWritePermitAsync());
}

TEST_F(WriteAdmissionTest, SyncAndAsyncPermitsShareLimitInBothDirections) {
    pool_.Configure(1);
    auto first = pool_.AcquireWritePermit();
    folly::ManualExecutor executor;
    auto waiting =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    EXPECT_FALSE(waiting.isReady());
    bool ran = false;
    executor.add([&] { ran = true; });
    executor.drain();
    EXPECT_TRUE(ran);
    first = {};
    executor.drain();
    EXPECT_TRUE(waiting.isReady());
    auto second = std::move(waiting).get();

    auto sync = std::async(std::launch::async,
                           [&] { return pool_.AcquireWritePermit(); });
    auto unblock = folly::makeGuard([&] { pool_.Configure(0); });
    EXPECT_EQ(sync.wait_for(20ms), std::future_status::timeout);
    second = {};
    EXPECT_EQ(sync.wait_for(2s), std::future_status::ready);
    auto third = sync.get();
}

TEST_F(WriteAdmissionTest, CancellationRemovesQueueHeadAndPreservesFifo) {
    pool_.Configure(1);
    auto first = pool_.AcquireWritePermit();
    folly::ManualExecutor executor;
    folly::CancellationSource cancel;
    auto cancelled =
        folly::coro::co_withExecutor(
            &executor,
            folly::coro::co_withCancellation(cancel.getToken(),
                                             pool_.AcquireWritePermitAsync()))
            .start();
    auto next =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    auto last =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    cancel.requestCancellation();
    executor.drain();
    EXPECT_TRUE(cancelled.isReady());
    EXPECT_THROW(std::move(cancelled).get(), folly::OperationCancelled);
    EXPECT_FALSE(next.isReady());
    first = {};
    executor.drain();
    EXPECT_TRUE(next.isReady());
    EXPECT_FALSE(last.isReady());
    auto second = std::move(next).get();
    second = {};
    executor.drain();
    EXPECT_TRUE(last.isReady());
    auto third = std::move(last).get();
}

TEST_F(WriteAdmissionTest,
       ResizeAndDisableWakeAsyncWaitersWithoutLosingOldPermits) {
    if (std::thread::hardware_concurrency() < 2) {
        GTEST_SKIP() << "needs two configured workers";
    }
    pool_.Configure(1);
    auto first = pool_.AcquireWritePermit();
    folly::ManualExecutor executor;
    auto next =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    EXPECT_FALSE(next.isReady());
    pool_.Configure(2);
    executor.drain();
    EXPECT_TRUE(next.isReady());
    auto second = std::move(next).get();
    pool_.Configure(1);
    auto blocked =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    first = {};
    executor.drain();
    EXPECT_FALSE(blocked.isReady());
    pool_.Configure(0);
    executor.drain();
    EXPECT_TRUE(blocked.isReady());
    auto unlimited = std::move(blocked).get();
    pool_.Configure(1);
    auto after_enable =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    unlimited = {};
    executor.drain();
    EXPECT_FALSE(after_enable.isReady());
    second = {};
    executor.drain();
    EXPECT_TRUE(after_enable.isReady());
    auto final = std::move(after_enable).get();
}

TEST_F(WriteAdmissionTest, UnconsumedGrantReturnsPermit) {
    pool_.Configure(1);
    auto first = pool_.AcquireWritePermit();
    folly::ManualExecutor executor;
    {
        auto granted = folly::coro::co_withExecutor(
                           &executor, pool_.AcquireWritePermitAsync())
                           .start();
        executor.drain();
        first = {};
        executor.drain();
        EXPECT_TRUE(granted.isReady());
    }
    auto next =
        folly::coro::co_withExecutor(&executor, pool_.AcquireWritePermitAsync())
            .start();
    executor.drain();
    EXPECT_TRUE(next.isReady());
    auto permit = std::move(next).get();
}

TEST_F(WriteAdmissionTest, GrantResumesContinuationOutsidePoolLocks) {
    if (std::thread::hardware_concurrency() < 2) {
        GTEST_SKIP() << "needs two configured workers";
    }
    for (const bool resize : {false, true}) {
        pool_.Configure(1);
        auto first = pool_.AcquireWritePermit();
        auto reconfigure = [&]() -> folly::coro::Task<void> {
            auto permit = co_await pool_.AcquireWritePermitAsync();
            pool_.Configure(resize ? 2 : 1);
        };
        auto waiting = folly::coro::co_withExecutor(
                           &folly::InlineExecutor::instance(), reconfigure())
                           .start();
        EXPECT_FALSE(waiting.isReady());
        if (resize) {
            pool_.Configure(2);
        } else {
            first = {};
        }
        EXPECT_TRUE(waiting.isReady());
        EXPECT_NO_THROW(std::move(waiting).get());
    }
}

TEST_F(WriteAdmissionTest, CancellationRacingReleaseDoesNotLeakPermit) {
    pool_.Configure(1);
    folly::ManualExecutor executor;
    for (int iteration = 0; iteration < 100; ++iteration) {
        auto first = pool_.AcquireWritePermit();
        folly::CancellationSource cancel;
        auto waiting =
            folly::coro::co_withExecutor(
                &executor, pool_.AcquireWritePermitAsync(cancel.getToken()))
                .start();
        executor.drain();
        std::barrier start(2);
        std::thread cancel_thread([&] {
            start.arrive_and_wait();
            cancel.requestCancellation();
        });
        start.arrive_and_wait();
        first = {};
        cancel_thread.join();
        executor.drain();
        EXPECT_TRUE(waiting.isReady());
        try {
            auto acquired = std::move(waiting).get();
        } catch (const folly::OperationCancelled&) {
        }
        auto next = folly::coro::co_withExecutor(
                        &executor, pool_.AcquireWritePermitAsync())
                        .start();
        executor.drain();
        EXPECT_TRUE(next.isReady());
        auto permit = std::move(next).get();
    }
}

}  // namespace
}  // namespace milvus::storage
