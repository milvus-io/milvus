// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "build/build_workers.h"
#include "base/context.h"
#include "knowhere/thread_pool.h"
#include <folly/ScopeGuard.h>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <latch>
#include <thread>
using namespace std::chrono_literals;

namespace {
using avocet::detail::RunBuildTasks;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class Predicate>
bool
Wait(Predicate predicate, std::chrono::milliseconds timeout = 2s) {
    const auto end = std::chrono::steady_clock::now() + timeout;
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= end)
            return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

// Observe entry to the real blocking add without changing its keep-alive behavior.
class ObservedExecutor final : public folly::Executor {
 public:
    explicit ObservedExecutor(knowhere::ThreadPool& owner)
        : pool(owner.GetPool()) {
    }

    folly::CPUThreadPoolExecutor& pool;
    std::atomic<size_t> entered = 0, accepted = 0;

    void
    add(folly::Func action) override {
        ++entered;
        pool.add(std::move(action));
        ++accepted;
    }

 protected:
    bool
    keepAliveAcquire() noexcept override {
        return folly::Executor::keepAliveAcquire(&pool);
    }

    void
    keepAliveRelease() noexcept override {
        folly::Executor::keepAliveRelease(&pool);
    }
};

// A queued helper must not prevent the caller from doing useful work and draining.
void
CallerParticipates() {
    std::latch active(2), release(1);
    folly::CPUThreadPoolExecutor pool(2);
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    for (size_t i = 0; i < 2; ++i)
        pool.add([&] {
            active.count_down();
            release.wait();
        });
    Require(Wait([&] { return active.try_wait(); }),
            "caller test workers did not start");

    std::atomic<size_t> visits = 0;
    auto work = std::async(std::launch::async, [&] {
        const auto caller = std::this_thread::get_id();
        RunBuildTasks(&pool, 2, 17, [&](size_t) {
            if (std::this_thread::get_id() == caller)
                ++visits;
        });
    });

    // All pool workers are blocked, so these visits can only come from the caller.
    const bool participated = Wait([&] { return visits == 17; }, 150ms);
    const bool queued = pool.getTaskQueueSize() == 1;
    const bool drained = work.wait_for(30ms) == std::future_status::timeout;

    unblock.dismiss();
    release.count_down();
    work.get();
    pool.join();
    Require(participated && queued && drained,
            "caller did not participate while draining queued work");
}

void
FullQueue(bool cancel) {
    std::latch active(2), release(1);
    knowhere::ThreadPool pool(2, "avocet_queue_test");
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    for (size_t i = 0; i < 2; ++i)
        pool.GetPool().add([&] {
            active.count_down();
            release.wait();
        });
    Require(Wait([&] { return active.try_wait(); }),
            "pool workers did not start");

    std::atomic<size_t> fillers = 0, visits = 0;
    for (size_t i = 0; i < 32; ++i) pool.GetPool().add([&] { ++fillers; });
    Require(pool.GetPool().getTaskQueueSize() == 32,
            "actual host queue was not full");

    ObservedExecutor executor(pool);

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    auto work = std::async(std::launch::async, [&] {
        RunBuildTasks(
            &executor, 2, 17, [&](size_t) { ++visits; }, &context);
    });

    const bool entered = Wait([&] { return executor.entered.load() > 0; });
    const bool blocked = work.wait_for(30ms) == std::future_status::timeout &&
                         !executor.accepted;
    if (cancel)
        source.requestCancellation();
    const bool still_blocked =
        work.wait_for(30ms) == std::future_status::timeout;

    unblock.dismiss();
    release.count_down();

    std::exception_ptr failure;
    try {
        work.get();
    } catch (...) {
        failure = std::current_exception();
    }

    pool.GetPool().join();
    Require(entered && blocked && still_blocked,
            "full queue did not exercise blocking submission");
    Require(fillers == 32, "host queue lost accepted fillers");
    if (cancel) {
        Require(bool(failure) && visits == 0,
                "cancelled blocked build executed work");
        try {
            std::rethrow_exception(failure);
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::FollyCancel,
                    "blocked cancellation changed code");
        }
    } else {
        if (failure)
            std::rethrow_exception(failure);
        Require(visits == 17, "host queue lost build work");
    }
}

// Stop only after the helper is queued: the batch must already own a token.
void
StopQueued(int outcome) {
    std::latch active(2), release(1);

    // Same queue as Knowhere; retain a view solely to clean the pre-fix stopped queue.
    using Queue = folly::LifoSemMPMCQueue<folly::CPUThreadPoolExecutor::CPUTask,
                                          folly::QueueBehaviorIfFull::BLOCK>;
    auto queue = std::make_unique<Queue>(32);
    auto* queue_view = queue.get();
    folly::CPUThreadPoolExecutor pool(2, std::move(queue));
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    for (size_t i = 0; i < 2; ++i)
        pool.add([&] {
            active.count_down();
            release.wait();
        });
    Require(Wait([&] { return active.try_wait(); }),
            "stop test workers did not start");

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    std::atomic<size_t> visits = 0, borrowers = 0;
    auto work = std::async(std::launch::async, [&] {
        RunBuildTasks(
            &pool,
            2,
            17,
            [&](size_t index) {
                ++borrowers;
                auto done = folly::makeGuard([&] { --borrowers; });
                ++visits;
                if (outcome == 2 && index == 0)
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected build failure");
            },
            &context);
    });

    const bool queued = Wait([&] { return pool.getTaskQueueSize() == 1; });
    std::promise<void> entered_stop;
    auto stopping = entered_stop.get_future();
    auto stop = std::async(std::launch::async, [&] {
        entered_stop.set_value();
        pool.stop();
    });
    stopping.get();
    const bool stopped_early =
        Wait([&] { return pool.numThreads() == 0; }, 150ms);
    if (outcome == 1)
        source.requestCancellation();

    unblock.dismiss();
    release.count_down();

    // Old implementation stops workers and leaves queued futures unfinished.
    stop.get();
    const bool completed = work.wait_for(100ms) == std::future_status::ready;
    if (!completed)
        while (queue_view->try_take_for(0ms)) {
        }

    std::exception_ptr failure;
    try {
        work.get();
    } catch (...) {
        failure = std::current_exception();
    }

    Require(queued && !stopped_early && completed,
            "pool stop abandoned the accepted build batch");
    Require(!borrowers, "stop returned while callback borrowed input");
    if (outcome) {
        Require(bool(failure), "stop hid build failure");
        try {
            std::rethrow_exception(failure);
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == (outcome == 1
                                                   ? milvus::FollyCancel
                                                   : milvus::FileReadFailed),
                    "stop changed build error code");
        }

        // The caller may have finished actions before cancellation while waiting for its helper.
    } else {
        if (failure)
            std::rethrow_exception(failure);
        Require(visits == 17, "stop skipped build tasks");
    }
}

void
AliasAndNested() {
    auto owner = std::make_shared<knowhere::ThreadPool>(1, "avocet_alias_test");
    std::weak_ptr<knowhere::ThreadPool> lifetime = owner;
    std::shared_ptr<folly::Executor> executor(owner, &owner->GetPool());
    owner.reset();
    Require(!lifetime.expired(), "executor alias lost pool ownership");

    std::promise<size_t> done;
    auto result = done.get_future();
    executor->add([&] {
        try {
            size_t count = 0;
            RunBuildTasks(executor.get(), 4, 17, [&](size_t) { ++count; });
            done.set_value(count);
        } catch (...) {
            done.set_exception(std::current_exception());
        }
    });

    Require(
        result.wait_for(2s) == std::future_status::ready && result.get() == 17,
        "host pool nested build deadlocked");

    executor.reset();
    Require(lifetime.expired(), "completed build retained host pool");
}
}  // namespace

TEST(AvocetBuildPool, Contracts) {
    CallerParticipates();
    StopQueued(0);
    StopQueued(1);
    StopQueued(2);
    FullQueue(false);
    FullQueue(true);
    AliasAndNested();
    std::cout << "host build pool lifecycle passed\n";
}
