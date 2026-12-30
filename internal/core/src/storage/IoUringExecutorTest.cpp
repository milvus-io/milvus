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

#include "storage/IoUringExecutor.h"

#ifdef __linux__
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fcntl.h>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <poll.h>
#include <linux/ioprio.h>
#include <string>
#include <sys/eventfd.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/InlineExecutor.h"
#include "folly/executors/ManualExecutor.h"
#include "folly/io/async/EventBaseManager.h"
#include "folly/io/async/IoUringBackend.h"
#include "folly/system/ThreadName.h"
#include "gtest/gtest.h"

namespace milvus::storage {
namespace {
using folly::coro::blockingWait;
using folly::coro::co_withCancellation;
using std::chrono::seconds;
using Result = IoUringExecutor::Result;
using Request = folly::coro::Task<Result>;

}  // namespace

class IoUringExecutorTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        ring = IoUringExecutor::TryCreate();
        if (!ring)
            GTEST_SKIP() << "io_uring unavailable";
    }

    void
    TearDown() override {
        IoUringExecutor::SetMaxInflight(0);
    }

    // A cancellation on the full ring confirms all previous arrivals ran.
    void
    DrainArrivals(folly::ManualExecutor& worker) {
        io_uring_sqe nop{};
        io_uring_prep_nop(&nop);
        folly::CancellationSource barrier;
        auto marker =
            folly::coro::co_withExecutor(
                &worker,
                co_withCancellation(barrier.getToken(), ring->Submit(nop)))
                .start();
        worker.drain();
        barrier.requestCancellation();
        while (!marker.isReady()) worker.drive();
        EXPECT_EQ(std::move(marker).get().res, -ECANCELED);
    }

    // Resume on the ring thread after the only request completes. All the
    // follow-up requests then arrive before the next scheduling decision.
    void
    SubmitAfterIdle(std::vector<Request> jobs,
                    std::optional<size_t> cancel_index = std::nullopt) {
        auto run = [&]() -> folly::coro::Task<void> {
            io_uring_sqe seed{};
            io_uring_prep_nop(&seed);
            const auto first = co_await ring->Submit(seed);
            EXPECT_EQ(first.res, 0);
            if (cancel_index) {
                folly::CancellationSource cancel;
                auto& job = jobs.at(*cancel_index);
                job = co_withCancellation(cancel.getToken(), std::move(job));
                // Enqueue and admission run in consecutive loop callbacks.
                // Cancel before admission, ahead of the cancellation sweep.
                auto* base =
                    folly::EventBaseManager::get()->getExistingEventBase();
                base->runInLoop([base, cancel] {
                    base->runInLoop([cancel] { cancel.requestCancellation(); });
                });
            }
            auto results =
                co_await folly::coro::collectAllRange(std::move(jobs));
            for (size_t i = 0; i < results.size(); ++i) {
                EXPECT_EQ(results[i].res, cancel_index == i ? -ECANCELED : 0);
                EXPECT_EQ(results[i].received_cqe, cancel_index != i);
            }
        };
        folly::coro::co_withExecutor(&folly::InlineExecutor::instance(), run())
            .start()
            .get();
    }

    // Inspect the SQE after admission, before Folly installs user_data.
    void
    OnPrepare(std::function<void(io_uring_sqe&)> hook) {
        ring->SetPrepareHookForTest(std::move(hook));
    }

    std::unique_ptr<IoUringExecutor> ring;
};

namespace {
TEST_F(IoUringExecutorTest, SubmitsOnNamedEventBaseThread) {
    const auto caller = std::this_thread::get_id();
    OnPrepare([&](io_uring_sqe&) {
        EXPECT_NE(std::this_thread::get_id(), caller);
        EXPECT_EQ(folly::getCurrentThreadName().value_or(""), "MILVUS_URING");
        auto* base = folly::EventBaseManager::get()->getExistingEventBase();
        ASSERT_NE(base, nullptr);
        EXPECT_TRUE(base->isInEventBaseThread());
        EXPECT_NE(dynamic_cast<folly::IoUringBackend*>(base->getBackend()),
                  nullptr);
    });
    io_uring_sqe nop{};
    io_uring_prep_nop(&nop);
    EXPECT_EQ(blockingWait(ring->Submit(nop)).res, 0);
}

TEST_F(IoUringExecutorTest, PreservesWritePriorityAndOffset) {
    auto* file = std::tmpfile();
    ASSERT_NE(file, nullptr);
    SCOPE_EXIT {
        std::fclose(file);
    };
    constexpr auto idle = IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0);
    OnPrepare([](io_uring_sqe& entry) {
        EXPECT_EQ(entry.opcode, IORING_OP_WRITE);
        EXPECT_EQ(entry.ioprio, IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0));
        EXPECT_EQ(entry.off, 4096);
    });
    const char byte = 'x';
    io_uring_sqe sqe{};
    io_uring_prep_write(&sqe, fileno(file), &byte, 1, 4096);
    sqe.ioprio = idle;
    const auto result =
        blockingWait(ring->Submit(sqe, {LoadSchedulingPriority::Low, 1}));
    EXPECT_EQ(result.res, 1);
    EXPECT_TRUE(result.received_cqe);
    char actual{};
    ASSERT_EQ(pread(fileno(file), &actual, 1, 4096), 1);
    EXPECT_EQ(actual, byte);
}

TEST_F(IoUringExecutorTest, CompletionErrorsDoNotStopTheRing) {
    io_uring_sqe sqe{};
    io_uring_prep_close(&sqe, -1);
    const auto bad = blockingWait(ring->Submit(sqe));
    EXPECT_EQ(bad.res, -EBADF);
    EXPECT_TRUE(bad.received_cqe);

    auto* file = std::tmpfile();
    ASSERT_NE(file, nullptr);
    SCOPE_EXIT {
        std::fclose(file);
    };
    const int fd = fileno(file);
    const std::string bytes = "eventbase-owned ring";
    io_uring_prep_write(&sqe, fd, bytes.data(), bytes.size(), 0);
    EXPECT_EQ(blockingWait(ring->Submit(sqe)).res, bytes.size());
    io_uring_prep_fsync(&sqe, fd, 0);
    EXPECT_EQ(blockingWait(ring->Submit(sqe)).res, 0);
    std::string read(bytes.size(), '\0');
    io_uring_prep_read(&sqe, fd, read.data(), read.size(), 0);
    EXPECT_EQ(blockingWait(ring->Submit(sqe)).res, read.size());
    EXPECT_EQ(read, bytes);
}

TEST_F(IoUringExecutorTest, RejectsUnsupportedEntriesBeforeSubmission) {
    OnPrepare([](io_uring_sqe&) {
        ADD_FAILURE() << "invalid request reached the kernel submission path";
    });
    auto rejected = [&](io_uring_sqe sqe) {
        const auto result = blockingWait(ring->Submit(sqe));
        EXPECT_EQ(result.res, -EINVAL);
        EXPECT_FALSE(result.received_cqe);
    };
    io_uring_sqe sqe{};
    io_uring_prep_nop(&sqe);
    sqe.flags = IOSQE_CQE_SKIP_SUCCESS;
    rejected(sqe);
    sqe.flags = IOSQE_IO_LINK;
    rejected(sqe);
    sqe = {};
    io_uring_prep_poll_multishot(&sqe, 0, POLLIN);
    rejected(sqe);
    sqe = {};
    sqe.opcode = IORING_OP_READ_MULTISHOT;
    rejected(sqe);

    auto* file = std::tmpfile();
    ASSERT_NE(file, nullptr);
    SCOPE_EXIT {
        std::fclose(file);
    };
    sqe = {};
    io_uring_prep_close(&sqe, fileno(file));
    sqe.len = 1;
    rejected(sqe);
    sqe.len = 0;
    sqe.file_index = 1;
    rejected(sqe);
    EXPECT_NE(fcntl(fileno(file), F_GETFD), -1);
}

TEST_F(IoUringExecutorTest, InheritsCancellationUnlessShielded) {
    folly::CancellationSource source;
    source.requestCancellation();
    auto submit = [&]() -> folly::coro::Task<void> {
        io_uring_sqe sqe{};
        io_uring_prep_nop(&sqe);
        const auto cancelled = co_await ring->Submit(sqe);
        EXPECT_EQ(cancelled.res, -ECANCELED);
        EXPECT_FALSE(cancelled.received_cqe);

        // Cleanup operations such as close must run after caller cancellation.
        const auto cleanup = co_await co_withCancellation(
            folly::CancellationToken{}, ring->Submit(sqe));
        EXPECT_EQ(cleanup.res, 0);
        EXPECT_TRUE(cleanup.received_cqe);
    };
    blockingWait(co_withCancellation(source.getToken(), submit()));
}

TEST_F(IoUringExecutorTest, ConcurrentCallers) {
    std::vector<std::future<void>> callers;
    callers.reserve(8);
    for (size_t i = 0; i < 8; ++i) {
        callers.push_back(std::async(std::launch::async, [&] {
            io_uring_sqe sqe{};
            io_uring_prep_nop(&sqe);
            std::vector<Request> requests;
            requests.reserve(80);
            for (size_t j = 0; j < 80; ++j)
                requests.push_back(ring->Submit(sqe));
            for (auto result : blockingWait(
                     folly::coro::collectAllRange(std::move(requests)))) {
                EXPECT_EQ(result.res, 0);
                EXPECT_TRUE(result.received_cqe);
            }
        }));
    }
    for (auto& caller : callers) caller.get();
}

TEST_F(IoUringExecutorTest, SyncLimitLeavesSpaceForOtherRequests) {
    const auto weights = GetLoadSchedulingWeights();
    SCOPE_EXIT {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
    };
    SetLoadSchedulingWeights(32, 16, 1);
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        close(gate);
    };
    // Delay sync completions in the kernel until an ordinary request passes.
    std::atomic<int> syncs{0};
    std::promise<void> full;
    OnPrepare([&](io_uring_sqe& sqe) {
        if (sqe.opcode == IORING_OP_FSYNC) {
            // The first 16 HIGH syncs exhaust their quota. The ordinary
            // request can pass, but LOW still owns the next sync slot.
            if (sqe.off == 1)
                EXPECT_EQ(syncs.load(), 16);
            io_uring_prep_poll_add(&sqe, gate, POLLIN);
            if (++syncs == 16)
                full.set_value();
        }
    });
    io_uring_sqe sqe{};
    io_uring_prep_fsync(&sqe, gate, IORING_FSYNC_DATASYNC);
    folly::ManualExecutor worker;
    std::vector<Request> jobs;
    jobs.reserve(32);
    for (int i = 0; i < 31; ++i) jobs.push_back(ring->Submit(sqe));
    sqe.off = 1;  // Identify the LOW request in the preparation hook.
    jobs.push_back(ring->Submit(sqe, {LoadSchedulingPriority::Low, 1}));
    auto pending = folly::coro::co_withExecutor(
                       &worker, folly::coro::collectAllRange(std::move(jobs)))
                       .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(seconds(3)),
              std::future_status::ready);
    sqe = {};
    io_uring_prep_nop(&sqe);
    auto other = std::async(std::launch::async, [&] {
        // Neither a HIGH request nor a newer LOW request should consume
        // the turn reserved for the older LOW sync.
        EXPECT_EQ(blockingWait(ring->Submit(sqe)).res, 0);
        return blockingWait(
            ring->Submit(sqe, {LoadSchedulingPriority::Low, 2}));
    });
    EXPECT_EQ(other.wait_for(seconds(3)), std::future_status::ready);
    EXPECT_EQ(syncs.load(), 16);
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    while (!pending.isReady()) worker.drive();
    EXPECT_EQ(other.get().res, 0);
    for (auto result : std::move(pending).get()) EXPECT_GT(result.res, 0);
    EXPECT_EQ(syncs.load(), 32);
}

TEST_F(IoUringExecutorTest, IdleRingStartsNextBurstWithUrgent) {
    IoUringExecutor::SetMaxInflight(2);
    std::vector<int> issued;
    issued.reserve(4);
    OnPrepare([&](io_uring_sqe& sqe) {
        issued.push_back(sqe.off);
        sqe.off = 0;
    });
    std::vector<Request> jobs;
    jobs.reserve(3);
    io_uring_sqe nop{};
    io_uring_prep_nop(&nop);
    nop.off = 1;
    jobs.push_back(ring->Submit(nop, {LoadSchedulingPriority::Urgent, 0}));
    nop.off = 2;
    jobs.push_back(ring->Submit(nop));
    jobs.push_back(ring->Submit(nop));
    SubmitAfterIdle(std::move(jobs));
    EXPECT_EQ(issued, (std::vector<int>{0, 1, 2, 2}));
}

TEST_F(IoUringExecutorTest, SyncPreferenceScalesWithAvailableSlots) {
    auto* file = std::tmpfile();
    ASSERT_NE(file, nullptr);
    SCOPE_EXIT {
        std::fclose(file);
    };
    std::vector<int> issued;
    issued.reserve(6);
    OnPrepare([&](io_uring_sqe& sqe) { issued.push_back(sqe.opcode); });
    auto run = [&](size_t limit) {
        IoUringExecutor::SetMaxInflight(limit);
        issued.clear();
        std::vector<Request> jobs;
        jobs.reserve(5);
        for (int i = 0; i < 2; ++i) {
            const int fd = dup(fileno(file));
            ASSERT_GE(fd, 0);
            io_uring_sqe close_sqe{};
            io_uring_prep_close(&close_sqe, fd);
            jobs.push_back(ring->Submit(close_sqe));
        }
        io_uring_sqe sync{};
        io_uring_prep_fsync(&sync, fileno(file), 0);
        for (int i = 0; i < 3; ++i) jobs.push_back(ring->Submit(sync));
        SubmitAfterIdle(std::move(jobs));
    };
    run(1);
    EXPECT_EQ(issued,
              (std::vector<int>{IORING_OP_NOP,
                                IORING_OP_FSYNC,
                                IORING_OP_CLOSE,
                                IORING_OP_FSYNC,
                                IORING_OP_CLOSE,
                                IORING_OP_FSYNC}));
    run(64);
    EXPECT_EQ(issued,
              (std::vector<int>{IORING_OP_NOP,
                                IORING_OP_FSYNC,
                                IORING_OP_FSYNC,
                                IORING_OP_FSYNC,
                                IORING_OP_CLOSE,
                                IORING_OP_CLOSE}));
}

TEST_F(IoUringExecutorTest, LowCloseGetsATurnUnderSustainedHighLoad) {
    const int fd = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(fd, 0);
    int syncs = 0;
    int before_close = -1;
    OnPrepare([&](io_uring_sqe& sqe) {
        if (sqe.opcode == IORING_OP_FSYNC) {
            // Keep slow disks from filling all sync slots.
            sqe.opcode = IORING_OP_NOP;
            ++syncs;
        } else if (sqe.opcode == IORING_OP_CLOSE) {
            before_close = syncs;
        }
    });
    // At 8 High requests per Low turn, a 64-slot batch admits at most
    // eight Low syncs. The 16-sync concurrency cap alone cannot help.
    const LoadOrder low{LoadSchedulingPriority::Low, 1};
    io_uring_sqe close_sqe{}, sync{}, nop{};
    io_uring_prep_close(&close_sqe, fd);
    io_uring_prep_fsync(&sync, -1, 0);
    io_uring_prep_nop(&nop);
    std::vector<Request> jobs;
    jobs.reserve(1 + 17 * 9);
    jobs.push_back(ring->Submit(close_sqe, low));
    for (int i = 0; i < 17; ++i) {
        jobs.push_back(ring->Submit(sync, low));
        for (int j = 0; j < 8; ++j) jobs.push_back(ring->Submit(nop));
    }
    SubmitAfterIdle(std::move(jobs));
    EXPECT_EQ(before_close, 16);
}

TEST_F(IoUringExecutorTest, BlockedSyncKeepsItsTurnAcrossEmptyClasses) {
    using P = LoadSchedulingPriority;
    IoUringExecutor::SetMaxInflight(2);
    const int sync_gate = eventfd(0, EFD_CLOEXEC);
    const int io_gate = eventfd(0, EFD_CLOEXEC);
    SCOPE_EXIT {
        close(sync_gate);
        close(io_gate);
    };
    ASSERT_GE(sync_gate, 0);
    ASSERT_GE(io_gate, 0);
    std::promise<void> full;
    std::vector<int> issued;
    issued.reserve(4);
    OnPrepare([&](io_uring_sqe& sqe) {
        issued.push_back(sqe.opcode);
        if (sqe.opcode == IORING_OP_FSYNC) {
            io_uring_prep_poll_add(&sqe, sync_gate, POLLIN);
        }
        if (issued.size() == 2)
            full.set_value();
    });
    io_uring_sqe sync{}, poll{}, nop{};
    io_uring_prep_fsync(&sync, sync_gate, 0);
    io_uring_prep_poll_add(&poll, io_gate, POLLIN);
    io_uring_prep_nop(&nop);
    folly::ManualExecutor worker;
    // Urgent runs out of work before its quota expires. High owns the next
    // sync slot while Low occupies the second slot with an ordinary poll.
    auto busy = folly::coro::co_withExecutor(
                    &worker,
                    folly::coro::collectAll(ring->Submit(sync, {P::Urgent, 1}),
                                            ring->Submit(sync, {P::High, 1}),
                                            ring->Submit(poll, {P::Low, 1})))
                    .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(seconds(3)),
              std::future_status::ready);

    auto urgent =
        folly::coro::co_withExecutor(&worker, ring->Submit(nop, {P::Urgent, 2}))
            .start();
    worker.drain();
    DrainArrivals(worker);
    EXPECT_EQ(eventfd_write(sync_gate, 1), 0);
    while (!urgent.isReady()) worker.drive();
    EXPECT_EQ(std::move(urgent).get().res, 0);
    EXPECT_EQ(eventfd_write(io_gate, 1), 0);
    while (!busy.isReady()) worker.drive();
    std::move(busy).get();
    EXPECT_EQ(issued,
              (std::vector<int>{IORING_OP_FSYNC,
                                IORING_OP_POLL_ADD,
                                IORING_OP_FSYNC,
                                IORING_OP_NOP}));
}

TEST_F(IoUringExecutorTest, CancelledBlockedSyncDoesNotRedirectAdmission) {
    using P = LoadSchedulingPriority;
    IoUringExecutor::SetMaxInflight(2);
    const auto weights = GetLoadSchedulingWeights();
    SCOPE_EXIT {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
    };
    SetLoadSchedulingWeights(1, 1, 1);
    std::vector<int> issued;
    issued.reserve(2);
    OnPrepare([&](io_uring_sqe& sqe) {
        if (sqe.off)
            issued.push_back(sqe.off);
        io_uring_prep_nop(&sqe);
    });

    io_uring_sqe nop{}, sync{};
    io_uring_prep_nop(&nop);
    io_uring_prep_fsync(&sync, -1, 0);
    std::vector<Request> jobs;
    jobs.reserve(4);
    jobs.push_back(ring->Submit(sync, {P::Urgent, 1}));
    nop.off = 1;
    jobs.push_back(ring->Submit(nop, {P::Urgent, 2}));
    jobs.push_back(ring->Submit(sync, {P::High, 1}));
    nop.off = 2;
    jobs.push_back(ring->Submit(nop, {P::High, 2}));
    SubmitAfterIdle(std::move(jobs), /*cancel_index=*/2);
    // The first sync exhausted Urgent's quota. High owns the next slot.
    EXPECT_EQ(issued, (std::vector<int>{2, 1}));
}

TEST_F(IoUringExecutorTest, CancelledIoDoesNotUseSyncTieBreak) {
    using P = LoadSchedulingPriority;
    IoUringExecutor::SetMaxInflight(1);
    std::vector<int> issued;
    issued.reserve(4);
    OnPrepare([&](io_uring_sqe& sqe) {
        issued.push_back(sqe.opcode);
        io_uring_prep_nop(&sqe);
    });
    io_uring_sqe nop{}, sync{};
    io_uring_prep_nop(&nop);
    io_uring_prep_fsync(&sync, -1, 0);
    std::vector<Request> jobs;
    jobs.reserve(4);
    for (uint64_t sequence : {1, 2}) {
        jobs.push_back(ring->Submit(nop, {P::High, sequence}));
        jobs.push_back(ring->Submit(sync, {P::High, sequence}));
    }
    SubmitAfterIdle(std::move(jobs), /*cancel_index=*/0);
    // Only sequence 2 has two live requests, so its sync goes first.
    EXPECT_EQ(
        issued,
        (std::vector<int>{
            IORING_OP_NOP, IORING_OP_FSYNC, IORING_OP_FSYNC, IORING_OP_NOP}));
}

TEST_F(IoUringExecutorTest, FullRingHonorsCancellationWeightsAndSequence) {
    constexpr int kLimit = 128;
    IoUringExecutor::SetMaxInflight(kLimit);
    using P = LoadSchedulingPriority;
    const auto weights = GetLoadSchedulingWeights();
    SetLoadSchedulingWeights(32, 8, 1);
    const int gate = eventfd(0, EFD_CLOEXEC);
    SCOPE_EXIT {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
        close(gate);
    };
    ASSERT_GE(gate, 0);
    std::promise<void> full;
    int polls = 0;
    std::vector<int> issued;
    issued.reserve(12);
    OnPrepare([&](io_uring_sqe& sqe) {
        if (sqe.opcode == IORING_OP_POLL_ADD && ++polls == kLimit)
            full.set_value();
        if (sqe.opcode == IORING_OP_NOP) {
            issued.push_back(sqe.off);
            sqe.off = 0;
        }
    });
    folly::ManualExecutor worker;
    folly::CancellationSource accepted;
    io_uring_sqe sqe{};
    io_uring_prep_poll_add(&sqe, gate, POLLIN);
    std::vector<Request> blockers;
    blockers.reserve(kLimit);
    for (int i = 0; i < kLimit; ++i)
        blockers.push_back(
            co_withCancellation(accepted.getToken(), ring->Submit(sqe)));
    auto busy = folly::coro::co_withExecutor(
                    &worker, folly::coro::collectAllRange(std::move(blockers)))
                    .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(seconds(3)),
              std::future_status::ready);

    // Put all three classes in the queues before releasing any slots.
    const std::array<LoadOrder, 12> inputs{{{P::Low, 77},
                                            {P::High, 0},
                                            {P::Urgent, 7},
                                            {P::High, 2},
                                            {P::High, 2},
                                            {P::Low, 1},
                                            {P::Urgent, 0},
                                            {P::Urgent, 1},
                                            {P::Urgent, 2},
                                            {P::High, 3},
                                            {P::Urgent, 5},
                                            {P::Urgent, 2}}};
    std::vector<Request> jobs;
    jobs.reserve(inputs.size());
    sqe = {};
    io_uring_prep_nop(&sqe);
    folly::CancellationSource last_minute;
    auto first_low = folly::coro::co_withExecutor(
                         &worker,
                         co_withCancellation(last_minute.getToken(),
                                             ring->Submit(sqe, {P::Low, 1})))
                         .start();
    worker.drain();
    for (size_t i = 0; i < inputs.size(); ++i) {
        sqe.off = i;
        jobs.push_back(ring->Submit(sqe, inputs[i]));
    }
    auto queued = folly::coro::co_withExecutor(
                      &worker, folly::coro::collectAllRange(std::move(jobs)))
                      .start();
    folly::CancellationSource waiting;
    auto cancelled =
        folly::coro::co_withExecutor(
            &worker, co_withCancellation(waiting.getToken(), ring->Submit(sqe)))
            .start();
    worker.drain();
    accepted.requestCancellation();
    waiting.requestCancellation();
    const auto deadline = std::chrono::steady_clock::now() + seconds(3);
    while (!cancelled.isReady() &&
           std::chrono::steady_clock::now() < deadline) {
        worker.drain();
        std::this_thread::yield();
    }
    EXPECT_TRUE(cancelled.isReady());
    EXPECT_FALSE(busy.isReady());
    EXPECT_FALSE(queued.isReady());
    SetLoadSchedulingWeights(3, 2, 1);
    // Folly invokes the newest callback first. Release the gate before the
    // cancellation sweep so admission sees the cancelled Low at the front.
    folly::CancellationCallback release(last_minute.getToken(), [&] {
        EXPECT_EQ(eventfd_write(gate, 1), 0);
        while (!first_low.isReady()) worker.drive();
    });
    last_minute.requestCancellation();
    EXPECT_EQ(std::move(first_low).get().res, -ECANCELED);
    while (!busy.isReady() || !queued.isReady() || !cancelled.isReady())
        worker.drive();
    auto rejection = std::move(cancelled).get();
    EXPECT_EQ(rejection.res, -ECANCELED);
    EXPECT_FALSE(rejection.received_cqe);
    for (auto result : std::move(busy).get()) EXPECT_GT(result.res, 0);
    for (auto result : std::move(queued).get()) EXPECT_EQ(result.res, 0);
    EXPECT_EQ(issued, (std::vector<int>{7, 8, 11, 3, 4, 5, 10, 2, 6, 9, 1, 0}));
}

}  // namespace
}  // namespace milvus::storage
#endif
