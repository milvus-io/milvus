// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "build/build_workers.h"
#include "base/context.h"
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Future.h>
#include <atomic>
#include <array>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <vector>
#include <future>
#include <iostream>
#include <latch>
#include <thread>
using namespace std::chrono_literals;

namespace {
thread_local bool fail_next_allocation = false;
std::atomic<bool> allocation_injected = false;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_next_allocation) {
        fail_next_allocation = false;
        allocation_injected = true;
        throw std::bad_alloc();
    }
    return __real__Znwm(size);
}

namespace {
using avocet::detail::RunBuildTasks;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "worker changed error code");
        return;
    }
    throw std::runtime_error("expected worker failure");
}

class Executor final : public folly::Executor {
 public:
    folly::CPUThreadPoolExecutor pool{4};
    size_t submitted = 0, reject_at = SIZE_MAX;
    std::latch* first_entered = nullptr;
    bool fail_allocation = false, reject_after_accept = false;

    void
    add(folly::Func action) override {
        if (submitted++ == reject_at)
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "injected submission rejection");
        pool.add(std::move(action));
        if (submitted == 1 && first_entered) {
            first_entered->wait();
            if (reject_after_accept)
                throw milvus::SegcoreError(
                    milvus::InsufficientResource,
                    "injected rejection after acceptance");
            if (fail_allocation)
                fail_next_allocation = true;
        }
    }
};

// Timed startup gate makes a serial implementation fail instead of hanging.
void
Parallel() {
    Executor executor;
    std::array<std::atomic<size_t>, 100> visits{};
    std::atomic<size_t> active = 0, peak = 0;
    std::atomic<bool> concurrent = false;

    RunBuildTasks(&executor, 4, visits.size(), [&](size_t index) {
        ++visits[index];
        const auto running = active.fetch_add(1) + 1;
        auto old = peak.load();
        while (old < running && !peak.compare_exchange_weak(old, running)) {
        }
        const auto deadline = std::chrono::steady_clock::now() + 100ms;
        while (!concurrent && std::chrono::steady_clock::now() < deadline) {
            if (active.load() == 4)
                concurrent = true;
            std::this_thread::yield();
        }
        --active;
    });

    Require(concurrent && peak == 4 && !active,
            "build workers did not execute concurrently");
    Require(executor.submitted == 3,
            "caller was not counted in the concurrency limit");
    for (auto& count : visits)
        Require(count == 1, "partition skipped or executed twice");
}

void
SerialAndNested() {
    Executor executor;
    for (size_t concurrency : {size_t{0}, size_t{1}, size_t{16}}) {
        size_t next = 0;
        RunBuildTasks(concurrency == 16 ? nullptr : &executor,
                      concurrency,
                      31,
                      [&](size_t i) {
                          Require(i == next++, "serial task order differs");
                      });
        Require(next == 31, "serial tasks missing");
    }

    RunBuildTasks(&executor, 16, 0, [](size_t) {
        throw std::runtime_error("empty work ran");
    });
    Require(!executor.submitted, "serial or empty work submitted tasks");

    folly::CPUThreadPoolExecutor single(1);
    auto nested = folly::via(&single, [&] {
        size_t next = 0;
        RunBuildTasks(&single, 4, 37, [&](size_t i) {
            Require(i == next++, "nested serial order differs");
        });
        return next;
    });
    Require(std::move(nested).get(2s) == 37,
            "single pool nested work did not finish");

    auto alias = folly::via(&executor.pool, [&] {
        RunBuildTasks(&executor, 4, 19, [](size_t) {});
    });
    std::move(alias).get(2s);
    Require(!executor.submitted, "tracked pool alias submitted nested work");

    size_t count = 0;
    RunBuildTasks(
        &folly::InlineExecutor::instance(), 4, 19, [&](size_t) { ++count; });
    Require(count == 19, "inline execution differs");
}

// A failed/cancelled worker must not let this call return while a sibling owns input.
void
Drain(bool cancel, bool bad_alloc, bool caller_failure = false) {
    Executor executor;
    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    std::latch entered(2), release(1);
    std::atomic<size_t> alive = 0;

    auto pending = std::async(std::launch::async, [&] {
        const auto caller = std::this_thread::get_id();
        RunBuildTasks(
            &executor,
            2,
            2,
            [&](size_t index) {
                ++alive;
                entered.count_down();
                entered.wait();
                if (caller_failure ? std::this_thread::get_id() == caller
                                   : index == 0) {
                    --alive;
                    if (cancel) {
                        source.requestCancellation();
                        avocet::detail::CheckCancelled(&context);
                    }
                    if (bad_alloc)
                        throw std::bad_alloc();
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected callback failure");
                }
                release.wait();
                --alive;
            },
            &context);
    });

    entered.wait();
    const bool waited = pending.wait_for(30ms) == std::future_status::timeout;
    release.count_down();

    Require(waited, "failure returned before submitted sibling finished");
    if (bad_alloc) {
        bool failed = false;
        try {
            pending.get();
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed, "worker rewrote bad_alloc");
    } else
        Fails([&] { pending.get(); },
              cancel ? milvus::FollyCancel : milvus::FileReadFailed);
    Require(!alive, "worker still uses borrowed state after return");
}

// Reject submission or fail allocation only after the first worker holds borrowed state.
void
SubmissionDrain(bool allocation, bool accepted = false) {
    Executor executor;
    std::latch entered(1), release(1);
    executor.first_entered = &entered;
    executor.fail_allocation = allocation;
    executor.reject_after_accept = accepted;
    if (!allocation && !accepted)
        executor.reject_at = 1;
    allocation_injected = false;
    std::atomic<bool> alive = false;

    auto pending = std::async(std::launch::async, [&] {
        RunBuildTasks(&executor, 4, 4, [&](size_t) {
            alive = true;
            entered.count_down();
            release.wait();
            alive = false;
        });
    });

    entered.wait();
    const bool waited = pending.wait_for(30ms) == std::future_status::timeout;
    release.count_down();

    if (allocation) {
        bool failed = false;
        try {
            pending.get();
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed && allocation_injected,
                "post-submission allocation failure was not preserved");
    } else
        Fails([&] { pending.get(); }, milvus::InsufficientResource);

    Require(waited && !alive,
            "submission failure did not drain borrowed-state worker");
}

// Queue without running: a failed drain must never leave callbacks using destroyed state.
void
AllocationFreeWait() {
    struct Queue final : folly::Executor {
        std::mutex mutex;
        std::condition_variable ready;
        std::vector<folly::Func> actions;

        Queue() {
            actions.reserve(1);
        }

        void
        add(folly::Func action) override {
            std::lock_guard lock(mutex);
            actions.push_back(std::move(action));
            if (actions.size() == 1) {
                fail_next_allocation = true;
                ready.notify_one();
            }
        }
    } executor;

    allocation_injected = false;
    std::atomic<size_t> visits = 0;

    auto pending = std::async(std::launch::async, [&] {
        try {
            RunBuildTasks(&executor, 2, 17, [&](size_t) { ++visits; });
        } catch (...) {
            fail_next_allocation = false;
            throw;
        }
        fail_next_allocation = false;
    });
    {
        std::unique_lock lock(executor.mutex);
        executor.ready.wait(lock, [&] { return executor.actions.size() == 1; });
    }
    const bool waited = pending.wait_for(30ms) == std::future_status::timeout;
    if (waited)
        for (auto& action : executor.actions) action();
    executor.actions.clear();
    bool failed = false;
    try {
        pending.get();
    } catch (const std::bad_alloc&) {
        failed = true;
    }

    Require(waited && !failed && !allocation_injected && visits == 17,
            "draining workers allocated after submission");
}

// Dropping an accepted callback must report broken completion, not success or a hang.
void
DroppedTask() {
    struct Drop final : folly::Executor {
        void
        add(folly::Func) override {
        }
    } executor;

    bool failed = false;
    try {
        RunBuildTasks(&executor, 2, 7, [](size_t) {});
    } catch (const std::future_error& error) {
        failed = error.code() ==
                 std::make_error_code(std::future_errc::broken_promise);
    }
    Require(failed, "dropped task completion was not reported");
}

void
SubmissionAndCancellation() {
    for (size_t reject : {size_t{0}, size_t{1}, size_t{2}}) {
        Executor executor;
        executor.reject_at = reject;
        std::atomic<size_t> visits = 0;
        Fails(
            [&] {
                RunBuildTasks(&executor, 4, 100, [&](size_t) { ++visits; });
            },
            milvus::InsufficientResource);
        const auto finished = visits.load();
        executor.pool.join();
        Require(visits == finished,
                "rejection returned before submitted work drained");
    }

    folly::CancellationSource source;
    source.requestCancellation();
    milvus::OpContext context(source.getToken());
    Executor executor;
    Fails(
        [&] {
            RunBuildTasks(
                &executor, 4, 100, [](size_t) {}, &context);
        },
        milvus::FollyCancel);
    Require(!executor.submitted, "pre-cancelled call submitted work");
}
}  // namespace

TEST(AvocetBuildWorkers, Contracts) {
    Parallel();
    SerialAndNested();
    Drain(false, false);
    Drain(false, true);
    Drain(true, false);
    Drain(false, false, true);
    Drain(false, true, true);
    Drain(true, false, true);
    SubmissionDrain(false);
    SubmissionDrain(true);
    SubmissionDrain(false, true);
    DroppedTask();
    AllocationFreeWait();
    SubmissionAndCancellation();
    std::cout << "build worker execution and draining passed\n";
}
