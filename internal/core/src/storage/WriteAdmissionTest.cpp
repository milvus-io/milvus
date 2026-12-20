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
#include "storage/storage_c.h"
#include "folly/ScopeGuard.h"

#include <chrono>

#include "folly/OperationCancelled.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"

namespace milvus::storage::io {

// Seed tokens without real-time sleeps, keeping the real shared grant path.
class WriteRateLimiterTestAccessor {
 public:
    static auto
    Wait(WriteRateLimiter& limiter,
         WriteRateLimiter::WaitState& state,
         int misses) {
        return limiter.NextWait(state, misses);
    }

    static void
    Seed(WriteRateLimiter& limiter,
         size_t bytes,
         std::chrono::milliseconds idle = {}) {
        std::lock_guard lock(limiter.mutex_);
        limiter.available_bytes_ = bytes;
        limiter.advance_bytes_ = 0;
        limiter.last_refill_time_ = std::chrono::steady_clock::now() - idle;
    }
};

}  // namespace milvus::storage::io

namespace milvus::storage {
namespace {

using folly::coro::blockingWait;
using io::Priority;
using io::WriteRateLimiter;
using io::WriteRateLimiterTestAccessor;

class WriteAdmissionTest : public testing::Test {
 protected:
    void
    TearDown() override {
        limiter_.Configure(100000, 81920, 327680, -1, -1, -1);
    }

    WriteRateLimiter& limiter_ = WriteRateLimiter::GetInstance();
};

TEST_F(WriteAdmissionTest, AsyncSettingsPreserveAvailableTokens) {
    const auto previous = AsyncFileIO::GetBackend();
    SCOPE_EXIT {
        AsyncFileIO::SetBackend(previous);
        AsyncFileIO::SetLowPriorityIdle(true);
    };
    const auto mode = FileWriter::GetMode();
    const auto size = FileWriter::GetBufferSize();
    const auto workers = LocalFileIOPool::GetInstance().GetWorkerCount();
    SCOPE_EXIT {
        FileWriter::Configure(mode, size);
        LocalFileIOPool::GetInstance().Configure(workers);
    };
    CDiskWriteConfig config{
        "buffered", 64, 0, {60000000, 8192, 8192, 1, 1, 1}, "pool"};
    ASSERT_EQ(InitDiskFileWriterConfig(config).error_code, 0);
    WriteRateLimiterTestAccessor::Seed(limiter_, 8192);
    config.backend = "io_uring";
    config.disable_io_uring_low_priority_idle = true;
    ASSERT_EQ(InitDiskFileWriterConfig(config).error_code, 0);
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::IoUring);
    config.backend = "invalid";
    auto invalid = InitDiskFileWriterConfig(config);
    EXPECT_EQ(invalid.error_code, ErrorCode::ConfigInvalid);
    free(const_cast<char*>(invalid.error_msg));
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::IoUring);
    config.backend = "pool";
    config.disable_io_uring_low_priority_idle = false;
    ASSERT_EQ(InitDiskFileWriterConfig(config).error_code, 0);
    EXPECT_EQ(AsyncFileIO::GetBackend(), AsyncFileIO::Backend::Pool);
    EXPECT_EQ(limiter_.Acquire(16384, 4096), 8192);
    EXPECT_EQ(limiter_.Acquire(4096, 4096), 0);
}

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

TEST_F(WriteAdmissionTest, DirectCreditAccumulatesAcrossShortAndLongIdle) {
    limiter_.Configure(1000, 1 << 20, 1 << 20, 1, 1, 1);
    for (auto idle : {std::chrono::milliseconds(4),
                      std::chrono::milliseconds(std::chrono::hours(25 * 24))}) {
        WriteRateLimiterTestAccessor::Seed(limiter_, 0, idle);
        EXPECT_EQ(limiter_.Acquire(8192, 4096), 4096);
    }
}

TEST_F(WriteAdmissionTest, BufferedRefillPreservesDirectCredit) {
    limiter_.Configure(1000000, 1048, 1048, 1, 1, 1);
    EXPECT_EQ(limiter_.Acquire(8192, 4096, Priority::LOW), 0);
    WriteRateLimiterTestAccessor::Seed(limiter_, 0, std::chrono::seconds(4));
    EXPECT_EQ(limiter_.Acquire(128, 1, Priority::HIGH), 128);
    EXPECT_EQ(limiter_.Acquire(8192, 1, Priority::HIGH), 4096 - 128);
}

TEST_F(WriteAdmissionTest, BackoffCountsOnlyConsecutiveMisses) {
    limiter_.Configure(1000, 1048576, 1048576, 1, 1, 1);
    WriteRateLimiter::WaitState state{9, 0};
    EXPECT_EQ(WriteRateLimiterTestAccessor::Wait(limiter_, state, 1),
              std::chrono::microseconds(1000));
    EXPECT_EQ(WriteRateLimiterTestAccessor::Wait(limiter_, state, 10),
              std::chrono::microseconds(2000));
}

TEST_F(WriteAdmissionTest, RateTimerRefillsAndReturnsAlignedPartialGrant) {
    limiter_.Configure(10000, 409600, 409600, 1, 1, 1);
    WriteRateLimiter::WaitState state;
    EXPECT_EQ(blockingWait(limiter_.AcquireAsync(8192, state, 4096)), 4096);
}

TEST_F(WriteAdmissionTest, RateRetryExhaustionAllowsOversizedAlignedWrite) {
    // Even a full bucket cannot supply an aligned block. Both paths must
    // eventually force progress rather than wait forever for an impossible grant.
    for (const bool asynchronous : {false, true}) {
        limiter_.Configure(1000, 1, 1, 1, 1, 1);
        WriteRateLimiter::WaitState state;
        const auto granted =
            asynchronous
                ? blockingWait(limiter_.AcquireAsync(8192, state, 4096))
                : limiter_.AcquireWithWait(8192, state, 4096);
        EXPECT_EQ(granted, 4096);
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

TEST_F(WriteAdmissionTest, ConcurrentWaitersShareOneRateAdvance) {
    limiter_.Configure(60000000, 4096, 4096, 1, 1, 1);
    WriteRateLimiter::WaitState state{20, 0};
    EXPECT_EQ(limiter_.AcquireWithWait(1 << 20, state, 4096), 60 * 4096);
    folly::CancellationSource cancel;
    folly::ManualExecutor worker;
    state = {20, 0};
    auto next =
        folly::coro::co_withExecutor(
            &worker,
            limiter_.AcquireAsync(
                1 << 20, state, 4096, Priority::MIDDLE, cancel.getToken()))
            .start();
    worker.drain();
    EXPECT_FALSE(next.isReady());
    cancel.requestCancellation();
    worker.drain();
    EXPECT_THROW(std::move(next).get(), folly::OperationCancelled);
}

TEST_F(WriteAdmissionTest, PreCancelledRequestsDoNotConsumeRateTokens) {
    limiter_.Configure(60000000, 8192, 8192, 1, 1, 1);
    WriteRateLimiterTestAccessor::Seed(limiter_, 4096);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    WriteRateLimiter::WaitState state;
    EXPECT_THROW(blockingWait(limiter_.AcquireAsync(
                     4096, state, 4096, Priority::MIDDLE, cancel.getToken())),
                 folly::OperationCancelled);
    EXPECT_EQ(limiter_.Acquire(4096, 4096), 4096);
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
}

}  // namespace
}  // namespace milvus::storage
