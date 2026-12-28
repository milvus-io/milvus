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
#include <poll.h>
#include <string>
#include <sys/eventfd.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/InlineExecutor.h"
#include "folly/executors/ManualExecutor.h"
#include "folly/io/async/EventBaseManager.h"
#include "folly/system/ThreadName.h"
#include "gtest/gtest.h"

namespace milvus::storage {
namespace {
using folly::coro::blockingWait;
using namespace std::chrono_literals;
using Result = IoUringExecutor::Result;
using Request = folly::coro::Task<Result>;

class IoUringExecutorTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        submit = io_uring_submit;
        const int rc = ring.Init();
        if (rc == -ENOSYS || rc == -EPERM || rc == -EACCES || rc == -EOPNOTSUPP)
            GTEST_SKIP() << "io_uring unavailable: " << rc;
        ASSERT_EQ(rc, 0);
    }

    void
    TearDown() override {
        submit = {};
        IoUringExecutor::SetMaxInflight(0);
    }

    // A cancellation on the full ring confirms all previous arrivals ran.
    void
    DrainArrivals(folly::ManualExecutor& worker) {
        io_uring_sqe nop{};
        io_uring_prep_nop(&nop);
        folly::CancellationSource barrier;
        auto marker = folly::coro::co_withExecutor(
                          &worker, ring.Submit(nop, barrier.getToken()))
                          .start();
        worker.drain();
        barrier.requestCancellation();
        while (!marker.isReady()) worker.drive();
        EXPECT_EQ(std::move(marker).get().value, -ECANCELED);
    }

    // Resume on the ring thread after the only request completes. All the
    // follow-up requests then arrive before the next scheduling decision.
    void
    SubmitAfterIdle(std::vector<Request> jobs) {
        auto run = [&]() -> folly::coro::Task<void> {
            io_uring_sqe seed{};
            io_uring_prep_nop(&seed);
            const auto first = co_await ring.Submit(seed, {});
            EXPECT_EQ(first.value, 0);
            auto results =
                co_await folly::coro::collectAllRange(std::move(jobs));
            for (auto result : results) {
                EXPECT_EQ(result.value, 0);
                EXPECT_TRUE(result.received_cqe);
            }
        };
        folly::coro::co_withExecutor(&folly::InlineExecutor::instance(), run())
            .start()
            .get();
    }

    void
    CheckPartialSubmission(int error);

    void
    CheckRetryWithPendingPoll(bool exhaust_retries);

    // Inspect or fault-inject submissions on the ring thread. Tests install
    // the hook before starting any requests and drain them before teardown.
    inline static std::function<int(io_uring*)> submit;
    IoUringExecutor ring{[](io_uring* r) { return submit(r); }};
};

TEST_F(IoUringExecutorTest, SubmitsOnNamedEventBaseThread) {
    const auto caller = std::this_thread::get_id();
    submit = [&](io_uring* r) {
        EXPECT_NE(std::this_thread::get_id(), caller);
        EXPECT_EQ(folly::getCurrentThreadName().value_or(""), "MILVUS_URING");
        auto* base = folly::EventBaseManager::get()->getExistingEventBase();
        EXPECT_TRUE(base && base->isInEventBaseThread());
        return io_uring_submit(r);
    };
    io_uring_sqe nop{};
    io_uring_prep_nop(&nop);
    EXPECT_EQ(blockingWait(ring.Submit(nop, {})).value, 0);
}

TEST_F(IoUringExecutorTest, CompletionErrorsDoNotStopTheRing) {
    io_uring_sqe sqe{};
    io_uring_prep_close(&sqe, -1);
    const auto bad = blockingWait(ring.Submit(sqe, {}));
    EXPECT_EQ(bad.value, -EBADF);
    EXPECT_TRUE(bad.received_cqe);

    auto* file = std::tmpfile();
    ASSERT_NE(file, nullptr);
    SCOPE_EXIT {
        std::fclose(file);
    };
    const int fd = fileno(file);
    const std::string bytes = "eventbase-owned ring";
    io_uring_prep_write(&sqe, fd, bytes.data(), bytes.size(), 0);
    EXPECT_EQ(blockingWait(ring.Submit(sqe, {})).value, bytes.size());
    io_uring_prep_fsync(&sqe, fd, 0);
    EXPECT_EQ(blockingWait(ring.Submit(sqe, {})).value, 0);
    std::string read(bytes.size(), '\0');
    io_uring_prep_read(&sqe, fd, read.data(), read.size(), 0);
    EXPECT_EQ(blockingWait(ring.Submit(sqe, {})).value, read.size());
    EXPECT_EQ(read, bytes);
}

TEST_F(IoUringExecutorTest, RejectsUnsupportedEntriesBeforeSubmission) {
    submit = [](io_uring*) {
        ADD_FAILURE() << "invalid request reached the kernel submission path";
        return -EIO;
    };
    auto rejected = [&](io_uring_sqe sqe) {
        const auto result = blockingWait(ring.Submit(sqe, {}));
        EXPECT_EQ(result.value, -EINVAL);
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

TEST_F(IoUringExecutorTest, CancellationBeforeSubmission) {
    folly::CancellationSource source;
    source.requestCancellation();
    io_uring_sqe sqe{};
    io_uring_prep_nop(&sqe);
    auto check = [](Request request) {
        const auto result = blockingWait(std::move(request));
        EXPECT_EQ(result.value, -ECANCELED);
        EXPECT_FALSE(result.received_cqe);
    };
    check(ring.Submit(sqe, source.getToken()));
    using folly::coro::co_withCancellation;
    folly::CancellationSource other;
    check(co_withCancellation(source.getToken(),
                              ring.Submit(sqe, source.getToken())));
    check(co_withCancellation(source.getToken(),
                              ring.Submit(sqe, other.getToken())));
    check(co_withCancellation(other.getToken(),
                              ring.Submit(sqe, source.getToken())));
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
                requests.push_back(ring.Submit(sqe, {}));
            for (auto result : blockingWait(
                     folly::coro::collectAllRange(std::move(requests)))) {
                EXPECT_EQ(result.value, 0);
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
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            if (sqe.opcode == IORING_OP_FSYNC) {
                // The first 16 HIGH syncs exhaust their quota. The ordinary
                // request can pass, but LOW still owns the next sync slot.
                if (sqe.off == 1)
                    EXPECT_EQ(syncs.load(), 16);
                const auto data = sqe.user_data;
                io_uring_prep_poll_add(&sqe, gate, POLLIN);
                sqe.user_data = data;
                if (++syncs == 16)
                    full.set_value();
            }
        }
        return io_uring_submit(r);
    };
    io_uring_sqe sqe{};
    io_uring_prep_fsync(&sqe, gate, IORING_FSYNC_DATASYNC);
    folly::ManualExecutor worker;
    std::vector<Request> jobs;
    jobs.reserve(32);
    for (int i = 0; i < 31; ++i) jobs.push_back(ring.Submit(sqe, {}));
    sqe.off = 1;  // Identify the LOW request in the submit hook.
    jobs.push_back(ring.Submit(sqe, {}, {LoadSchedulingPriority::Low, 1}));
    auto pending = folly::coro::co_withExecutor(
                       &worker, folly::coro::collectAllRange(std::move(jobs)))
                       .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(3s), std::future_status::ready);
    sqe = {};
    io_uring_prep_nop(&sqe);
    auto other = std::async(std::launch::async, [&] {
        // Neither a HIGH request nor a newer LOW request should consume
        // the turn reserved for the older LOW sync.
        EXPECT_EQ(blockingWait(ring.Submit(sqe, {})).value, 0);
        return blockingWait(
            ring.Submit(sqe, {}, {LoadSchedulingPriority::Low, 2}));
    });
    EXPECT_EQ(other.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(syncs.load(), 16);
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    while (!pending.isReady()) worker.drive();
    EXPECT_EQ(other.get().value, 0);
    for (auto result : std::move(pending).get()) EXPECT_GT(result.value, 0);
    EXPECT_EQ(syncs.load(), 32);
}

TEST_F(IoUringExecutorTest, IdleRingStartsNextBurstWithUrgent) {
    IoUringExecutor::SetMaxInflight(2);
    std::vector<int> issued;
    issued.reserve(4);
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            issued.push_back(sqe.off);
            sqe.off = 0;
        }
        return io_uring_submit(r);
    };
    std::vector<Request> jobs;
    jobs.reserve(3);
    io_uring_sqe nop{};
    io_uring_prep_nop(&nop);
    nop.off = 1;
    jobs.push_back(ring.Submit(nop, {}, {LoadSchedulingPriority::Urgent, 0}));
    nop.off = 2;
    jobs.push_back(ring.Submit(nop, {}));
    jobs.push_back(ring.Submit(nop, {}));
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
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i)
            issued.push_back(r->sq.sqes[i & r->sq.ring_mask].opcode);
        return io_uring_submit(r);
    };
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
            jobs.push_back(ring.Submit(close_sqe, {}));
        }
        io_uring_sqe sync{};
        io_uring_prep_fsync(&sync, fileno(file), 0);
        for (int i = 0; i < 3; ++i) jobs.push_back(ring.Submit(sync, {}));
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
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            if (sqe.opcode == IORING_OP_FSYNC) {
                // Keep slow disks from filling all sync slots.
                sqe.opcode = IORING_OP_NOP;
                ++syncs;
            } else if (sqe.opcode == IORING_OP_CLOSE) {
                before_close = syncs;
            }
        }
        return io_uring_submit(r);
    };
    // At 8 High requests per Low turn, a 64-slot batch admits at most
    // eight Low syncs. The 16-sync concurrency cap alone cannot help.
    const LoadOrder low{LoadSchedulingPriority::Low, 1};
    io_uring_sqe close_sqe{}, sync{}, nop{};
    io_uring_prep_close(&close_sqe, fd);
    io_uring_prep_fsync(&sync, -1, 0);
    io_uring_prep_nop(&nop);
    std::vector<Request> jobs;
    jobs.reserve(1 + 17 * 9);
    jobs.push_back(ring.Submit(close_sqe, {}, low));
    for (int i = 0; i < 17; ++i) {
        jobs.push_back(ring.Submit(sync, {}, low));
        for (int j = 0; j < 8; ++j) jobs.push_back(ring.Submit(nop, {}));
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
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            issued.push_back(sqe.opcode);
            if (sqe.opcode == IORING_OP_FSYNC) {
                const auto data = sqe.user_data;
                io_uring_prep_poll_add(&sqe, sync_gate, POLLIN);
                sqe.user_data = data;
            }
            if (issued.size() == 2)
                full.set_value();
        }
        return io_uring_submit(r);
    };
    io_uring_sqe sync{}, poll{}, nop{};
    io_uring_prep_fsync(&sync, sync_gate, 0);
    io_uring_prep_poll_add(&poll, io_gate, POLLIN);
    io_uring_prep_nop(&nop);
    folly::ManualExecutor worker;
    // Urgent runs out of work before its quota expires. High owns the next
    // sync slot while Low occupies the second slot with an ordinary poll.
    auto busy =
        folly::coro::co_withExecutor(
            &worker,
            folly::coro::collectAll(ring.Submit(sync, {}, {P::Urgent, 1}),
                                    ring.Submit(sync, {}, {P::High, 1}),
                                    ring.Submit(poll, {}, {P::Low, 1})))
            .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(3s), std::future_status::ready);

    auto urgent = folly::coro::co_withExecutor(
                      &worker, ring.Submit(nop, {}, {P::Urgent, 2}))
                      .start();
    worker.drain();
    DrainArrivals(worker);
    EXPECT_EQ(eventfd_write(sync_gate, 1), 0);
    while (!urgent.isReady()) worker.drive();
    EXPECT_EQ(std::move(urgent).get().value, 0);
    EXPECT_EQ(eventfd_write(io_gate, 1), 0);
    while (!busy.isReady()) worker.drive();
    std::move(busy).get();
    EXPECT_EQ(issued,
              (std::vector<int>{IORING_OP_FSYNC,
                                IORING_OP_POLL_ADD,
                                IORING_OP_FSYNC,
                                IORING_OP_NOP}));
}

TEST_F(IoUringExecutorTest, FullRingHonorsCancellationWeightsAndSequence) {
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
    submit = [&](io_uring* r) {
        for (auto i = r->sq.sqe_head; i != r->sq.sqe_tail; ++i) {
            auto& sqe = r->sq.sqes[i & r->sq.ring_mask];
            if (sqe.opcode == IORING_OP_POLL_ADD && ++polls == 64)
                full.set_value();
            if (sqe.opcode == IORING_OP_NOP) {
                issued.push_back(sqe.off);
                sqe.off = 0;
            }
        }
        return io_uring_submit(r);
    };
    folly::ManualExecutor worker;
    folly::CancellationSource accepted;
    io_uring_sqe sqe{};
    io_uring_prep_poll_add(&sqe, gate, POLLIN);
    std::vector<Request> blockers;
    blockers.reserve(64);
    for (int i = 0; i < 64; ++i)
        blockers.push_back(ring.Submit(sqe, accepted.getToken()));
    auto busy = folly::coro::co_withExecutor(
                    &worker, folly::coro::collectAllRange(std::move(blockers)))
                    .start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(3s), std::future_status::ready);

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
    auto first_low =
        folly::coro::co_withExecutor(
            &worker, ring.Submit(sqe, last_minute.getToken(), {P::Low, 1}))
            .start();
    worker.drain();
    for (size_t i = 0; i < inputs.size(); ++i) {
        sqe.off = i;
        jobs.push_back(ring.Submit(sqe, {}, inputs[i]));
    }
    auto queued = folly::coro::co_withExecutor(
                      &worker, folly::coro::collectAllRange(std::move(jobs)))
                      .start();
    folly::CancellationSource waiting;
    auto cancelled = folly::coro::co_withExecutor(
                         &worker, ring.Submit(sqe, waiting.getToken()))
                         .start();
    worker.drain();
    accepted.requestCancellation();
    waiting.requestCancellation();
    const auto deadline = std::chrono::steady_clock::now() + 3s;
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
    EXPECT_EQ(std::move(first_low).get().value, -ECANCELED);
    while (!busy.isReady() || !queued.isReady() || !cancelled.isReady())
        worker.drive();
    auto rejection = std::move(cancelled).get();
    EXPECT_EQ(rejection.value, -ECANCELED);
    EXPECT_FALSE(rejection.received_cqe);
    for (auto result : std::move(busy).get()) EXPECT_GT(result.value, 0);
    for (auto result : std::move(queued).get()) EXPECT_EQ(result.value, 0);
    EXPECT_EQ(issued, (std::vector<int>{7, 8, 11, 3, 4, 5, 10, 2, 6, 9, 1, 0}));
}

void
IoUringExecutorTest::CheckPartialSubmission(int error) {
    // Hold one slot to collect a batch. Accept one entry and fail the suffix.
    IoUringExecutor::SetMaxInflight(1);
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        close(gate);
    };
    std::promise<void> full;
    int calls = 0;
    folly::CancellationSource admitted;
    folly::CancellationSource waiting;
    submit = [&](io_uring* r) {
        switch (++calls) {
            case 1:
                full.set_value();
                return io_uring_submit(r);
            case 2:
                return -EINTR;
            case 3: {
                const auto tail = r->sq.sqe_tail;
                EXPECT_EQ(tail - r->sq.sqe_head, 3);
                r->sq.sqe_tail = r->sq.sqe_head + 1;
                const auto rc = io_uring_submit(r);
                r->sq.sqe_tail = tail;
                return rc;
            }
            case 4:
                // A cancellation after admission cannot withdraw the suffix.
                admitted.requestCancellation();
                // The cancellation sweep cannot run until this hook returns.
                waiting.requestCancellation();
                return error;
            case 5:
                // The poll and the accepted NOP must have been reaped.
                EXPECT_EQ(*r->cq.khead, 2);
                EXPECT_EQ(io_uring_sq_ready(r), 2);
                return io_uring_submit(r);
            default:
                return io_uring_submit(r);
        }
    };
    io_uring_sqe sqe{};
    io_uring_prep_poll_add(&sqe, gate, POLLIN);
    folly::ManualExecutor worker;
    auto poll =
        folly::coro::co_withExecutor(&worker, ring.Submit(sqe, {})).start();
    worker.drain();
    EXPECT_EQ(full.get_future().wait_for(3s), std::future_status::ready);

    sqe = {};
    io_uring_prep_nop(&sqe);
    std::vector<Request> jobs;
    jobs.reserve(5);
    for (int i = 0; i < 3; ++i)
        jobs.push_back(ring.Submit(sqe, admitted.getToken()));
    jobs.push_back(ring.Submit(sqe, {}));
    jobs.push_back(ring.Submit(sqe, waiting.getToken()));
    auto queued = folly::coro::co_withExecutor(
                      &worker, folly::coro::collectAllRange(std::move(jobs)))
                      .start();
    worker.drain();
    DrainArrivals(worker);
    IoUringExecutor::SetMaxInflight(3);
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    while (!poll.isReady() || !queued.isReady()) worker.drive();
    EXPECT_GT(std::move(poll).get().value, 0);
    const auto results = std::move(queued).get();
    ASSERT_EQ(results.size(), 5);
    EXPECT_EQ(results.back().value, -ECANCELED);
    EXPECT_FALSE(results.back().received_cqe);
    EXPECT_EQ(results[0].value, 0);
    EXPECT_TRUE(results[0].received_cqe);
    const bool recovered = error == -EAGAIN;
    for (size_t i = 1; i + 1 < results.size(); ++i) {
        EXPECT_EQ(results[i].value, recovered ? 0 : error);
        EXPECT_EQ(results[i].received_cqe, recovered);
    }
    const auto next = blockingWait(ring.Submit(sqe, {}));
    EXPECT_EQ(next.value, recovered ? 0 : error);
    EXPECT_EQ(next.received_cqe, recovered);
    EXPECT_EQ(calls, recovered ? 7 : 4);
}

TEST_F(IoUringExecutorTest, PartialSubmissionDrainsAcceptedRequestsOnce) {
    CheckPartialSubmission(-EIO);
}

TEST_F(IoUringExecutorTest, PartialSubmissionRetriesOnlyTheSuffix) {
    CheckPartialSubmission(-EAGAIN);
}

void
IoUringExecutorTest::CheckRetryWithPendingPoll(bool exhaust_retries) {
    const int gate = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(gate, 0);
    SCOPE_EXIT {
        close(gate);
    };
    int calls = 0;
    bool restored = false;
    std::promise<void> started;
    submit = [&](io_uring* r) {
        if (++calls == 1)
            started.set_value();
        else if (!restored && (calls == 2 || exhaust_retries))
            return -EAGAIN;
        return io_uring_submit(r);
    };
    io_uring_sqe poll{}, nop{};
    io_uring_prep_poll_add(&poll, gate, POLLIN);
    io_uring_prep_nop(&nop);
    auto pending = std::async(std::launch::async, [&] {
        return blockingWait(ring.Submit(poll, {}));
    });
    EXPECT_EQ(started.get_future().wait_for(3s), std::future_status::ready);
    auto other = std::async(std::launch::async,
                            [&] { return blockingWait(ring.Submit(nop, {})); });
    const auto status = other.wait_for(3s);
    EXPECT_EQ(status, std::future_status::ready);
    if (exhaust_retries && status == std::future_status::ready) {
        // The old poll still owns its ring. No new submission may reach it.
        restored = true;
        const auto blocked = blockingWait(ring.Submit(nop, {}));
        EXPECT_EQ(blocked.value, -EAGAIN);
        EXPECT_FALSE(blocked.received_cqe);
    }
    EXPECT_EQ(eventfd_write(gate, 1), 0);
    EXPECT_GT(pending.get().value, 0);
    const auto result = other.get();
    EXPECT_EQ(result.value, exhaust_retries ? -EAGAIN : 0);
    EXPECT_EQ(result.received_cqe, !exhaust_retries);
    if (exhaust_retries) {
        const auto fresh = blockingWait(ring.Submit(nop, {}));
        EXPECT_EQ(fresh.value, 0);
        EXPECT_TRUE(fresh.received_cqe);
    } else {
        EXPECT_EQ(calls, 3);
    }
}

TEST_F(IoUringExecutorTest, RetriesWhileAnEarlierPollIsStillPending) {
    CheckRetryWithPendingPoll(/*exhaust_retries=*/false);
}

TEST_F(IoUringExecutorTest, ReportsExhaustedRetriesBeforePendingPollCompletes) {
    CheckRetryWithPendingPoll(/*exhaust_retries=*/true);
}

TEST_F(IoUringExecutorTest, RetriesWithoutInflightCompletions) {
    int calls = 0;
    submit = [&](io_uring* r) {
        EXPECT_EQ(io_uring_sq_ready(r), 1);
        return ++calls <= 7 ? -EAGAIN : io_uring_submit(r);
    };
    io_uring_sqe sqe{};
    io_uring_prep_nop(&sqe);
    const auto result = blockingWait(ring.Submit(sqe, {}));
    EXPECT_EQ(result.value, 0);
    EXPECT_TRUE(result.received_cqe);
    EXPECT_EQ(calls, 8);
}

TEST_F(IoUringExecutorTest, RebuildFailureBacksOffAndNeverReplaysExpiredClose) {
    static int registrations;
    registrations = 0;
    IoUringExecutor other([](io_uring* r) {
        if (registrations == 1)
            return -EAGAIN;
        EXPECT_EQ(io_uring_sq_ready(r), 1);
        return io_uring_submit(r);
    });
    ASSERT_EQ(other.Init([](io_uring* r, int fd) {
        if (++registrations == 2)
            return -ENOMEM;
        return io_uring_register_eventfd(r, fd);
    }),
              0);
    const int fd = eventfd(0, EFD_CLOEXEC);
    ASSERT_GE(fd, 0);
    SCOPE_EXIT {
        close(fd);
    };
    io_uring_sqe close_sqe{}, nop{};
    io_uring_prep_close(&close_sqe, fd);
    io_uring_prep_nop(&nop);
    const auto start = std::chrono::steady_clock::now();
    const auto expired = blockingWait(other.Submit(close_sqe, {}));
    EXPECT_EQ(expired.value, -EAGAIN);
    EXPECT_FALSE(expired.received_cqe);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 1s);
    EXPECT_EQ(registrations, 1);

    const auto failed = blockingWait(other.Submit(nop, {}));
    EXPECT_EQ(failed.value, -ENOMEM);
    EXPECT_FALSE(failed.received_cqe);
    EXPECT_EQ(blockingWait(other.Submit(nop, {})).value, -EAGAIN);
    EXPECT_EQ(registrations, 2);

    std::this_thread::sleep_for(1s);
    const auto fresh = blockingWait(other.Submit(nop, {}));
    EXPECT_EQ(fresh.value, 0);
    EXPECT_TRUE(fresh.received_cqe);
    EXPECT_EQ(registrations, 3);
    EXPECT_NE(fcntl(fd, F_GETFD), -1);
}

TEST_F(IoUringExecutorTest, ReportsRegistrationFailure) {
    IoUringExecutor other;
    EXPECT_EQ(other.Init([](io_uring*, int) { return -EACCES; }), -EACCES);
}

}  // namespace
}  // namespace milvus::storage
#endif
