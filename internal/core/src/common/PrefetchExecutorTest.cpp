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

#include "common/PrefetchExecutor.h"

#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <new>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>

#include "exec/PrefetchTask.h"
#include "storage/PrefetchThreadPool.h"

namespace milvus {
namespace {
using namespace std::chrono_literals;

class PrefetchExecutorTest : public ::testing::Test {
 protected:
    void
    TearDown() override {
        detail::PrefetchThreadPool() = std::move(saved_);
    }

 private:
    std::shared_ptr<folly::CPUThreadPoolExecutor> saved_ =
        GetPrefetchThreadPool();
};

TEST_F(PrefetchExecutorTest, CompletedWorkLeavesNoPoolBacklog) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    detail::PrefetchThreadPool() = pool;
    auto a = PrefetchExecutor::ForRequest(1);
    auto b = PrefetchExecutor::ForRequest(2);

    // Submit the successor before releasing its predecessor. At each sample
    // every submitted job has started, so there should be no queued callbacks.
    constexpr int count = 32;
    std::vector<std::promise<void>> started(count), release(count);
    auto submit = [&](int i) {
        return (i % 2 ? a : b)
            .Submit([entered = std::move(started[i]),
                     gate = release[i].get_future()]() mutable {
                entered.set_value();
                gate.wait_for(5s);
            });
    };
    std::vector<std::future<void>> entered;
    for (auto& signal : started) {
        entered.emplace_back(signal.get_future());
    }
    auto current = submit(0);
    for (int i = 0; i < count; ++i) {
        ASSERT_EQ(entered[i].wait_for(5s), std::future_status::ready);
        EXPECT_EQ(pool->getTaskQueueSize(), 0);
        auto next = i + 1 < count ? submit(i + 1) : folly::makeFuture();
        release[i].set_value();
        std::move(current).get(5s);
        current = std::move(next);
    }
}

TEST_F(PrefetchExecutorTest, RejectionCannotStealAnotherJobsCallback) {
    class RejectFirstPool : public folly::CPUThreadPoolExecutor {
     public:
        RejectFirstPool() : folly::CPUThreadPoolExecutor(1) {
        }

        void
        add(folly::Func f) override {
            if (first.exchange(false)) {
                entered.set_value();
                release.get_future().wait_for(5s);
                throw std::bad_alloc();
            }
            folly::CPUThreadPoolExecutor::add(std::move(f));
        }

        std::atomic<bool> first{true};
        std::promise<void> entered, release;
    };

    auto pool = std::make_shared<RejectFirstPool>();
    detail::PrefetchThreadPool() = pool;
    auto request = PrefetchExecutor::ForRequest(3);
    std::atomic<int> rejected_runs{0};
    auto rejected = std::async(std::launch::async, [&] {
        return request.Submit([&] { ++rejected_runs; });
    });
    ASSERT_EQ(pool->entered.get_future().wait_for(5s),
              std::future_status::ready);
    auto accepted = PrefetchExecutor::ForRequest(4).Submit([] {});
    const bool finished = accepted.wait(2s).isReady();
    pool->release.set_value();
    EXPECT_THROW(rejected.get(), std::bad_alloc);
    EXPECT_TRUE(finished);
    EXPECT_EQ(rejected_runs, 0);
    std::move(accepted).get(5s);
}

TEST_F(PrefetchExecutorTest, AddCanThrowBeforeOrAfterItsCallbackStarts) {
    class ControlledPool : public folly::CPUThreadPoolExecutor {
     public:
        ControlledPool() : folly::CPUThreadPoolExecutor(1) {
        }

        void
        add(folly::Func callback) override {
            if (inline_then_throw) {
                callback();
                throw std::bad_alloc();
            }
            callbacks.emplace_back(std::move(callback));
            if (throw_after_enqueue) {
                throw std::bad_alloc();
            }
        }

        bool inline_then_throw{false};
        bool throw_after_enqueue{false};
        std::vector<folly::Func> callbacks;
    };

    auto pool = std::make_shared<ControlledPool>();
    detail::PrefetchThreadPool() = pool;
    auto a = PrefetchExecutor::ForRequest(5);
    auto b = PrefetchExecutor::ForRequest(6);
    std::vector<int> seen;
    auto first = a.Submit([&] { seen.push_back(1); });
    pool->inline_then_throw = true;
    // The second callback takes the first group's turn. Its own submission
    // must stay in the ring for the first callback, despite add() throwing.
    auto second = b.Submit([&] { seen.push_back(2); });
    EXPECT_TRUE(first.isReady());
    EXPECT_FALSE(second.isReady());
    pool->callbacks.at(0)();
    EXPECT_TRUE(second.isReady());

    pool->inline_then_throw = false;
    pool->throw_after_enqueue = true;
    EXPECT_THROW(a.Submit([&] { seen.push_back(3); }), std::bad_alloc);
    pool->throw_after_enqueue = false;
    auto last = b.Submit([&] { seen.push_back(4); });
    pool->callbacks.at(1)();
    EXPECT_FALSE(last.isReady());
    pool->callbacks.at(2)();
    EXPECT_TRUE(last.isReady());
    EXPECT_EQ(seen, (std::vector<int>{1, 2, 4}));

    // A direct submission has no ring, but the same acceptance boundary.
    PrefetchExecutor direct(pool);
    auto held = std::make_shared<int>(5);
    std::weak_ptr<int> weak = held;
    pool->throw_after_enqueue = true;
    EXPECT_THROW(
        direct.Submit([&, value = std::move(held)] { seen.push_back(*value); }),
        std::bad_alloc);
    EXPECT_TRUE(weak.expired());
    pool->callbacks.at(3)();
    pool->inline_then_throw = true;
    EXPECT_NO_THROW(direct.Submit([&] { seen.push_back(6); }).get(5s));
    EXPECT_EQ(seen, (std::vector<int>{1, 2, 4, 6}));
}

TEST_F(PrefetchExecutorTest, ConcurrentProducersShareTheFirstRoundOfWorkers) {
    constexpr int groups = 3;
    constexpr int per_group = 16;
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(groups);
    detail::PrefetchThreadPool() = pool;
    std::promise<void> dispatch, finish;
    auto start = dispatch.get_future().share();
    auto release = finish.get_future().share();
    // Hold the pool while producers enqueue, so all groups are eligible
    // before the first claim. Completion order is intentionally unconstrained.
    for (int i = 0; i < groups; ++i) {
        pool->add([start] { start.wait_for(10s); });
    }
    std::array<std::promise<void>, groups> first;
    std::array<std::atomic<int>, groups * per_group> calls{};
    auto join = folly::makeGuard([&] { pool->join(); });
    std::array<std::vector<folly::Future<folly::Unit>>, groups> jobs;
    std::array<std::future<void>, groups> producers;
    for (int i = 0; i < groups; ++i) {
        producers[i] = std::async(std::launch::async, [&, i] {
            auto request = PrefetchExecutor::ForRequest(10 + i);
            for (int j = 0; j < per_group; ++j) {
                jobs[i].push_back(request.Submit([&, i, j, release] {
                    ++calls[i * per_group + j];
                    if (j == 0) {
                        first[i].set_value();
                    }
                    release.wait_for(10s);
                }));
            }
        });
    }
    for (auto& producer : producers) {
        producer.get();
    }
    dispatch.set_value();
    for (auto& signal : first) {
        EXPECT_EQ(signal.get_future().wait_for(2s), std::future_status::ready);
    }
    EXPECT_EQ(pool->getTaskQueueSize(), groups * (per_group - 1));
    finish.set_value();
    for (auto& group : jobs) {
        for (auto& job : group) {
            std::move(job).get(5s);
        }
    }
    EXPECT_EQ(pool->getTaskQueueSize(), 0);
    for (auto& count : calls) {
        EXPECT_EQ(count.load(), 1);
    }
}

TEST_F(PrefetchExecutorTest, ForegroundAndCancellationLeaveWorkersAvailable) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    detail::PrefetchThreadPool() = pool;
    auto request = PrefetchExecutor::ForRequest(7);
    std::promise<void> entered, release;
    auto gate = release.get_future().share();
    auto blocker = request.Submit([gate, &entered] {
        entered.set_value();
        gate.wait_for(5s);
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    std::atomic<int> calls{0};
    const auto foreground = std::this_thread::get_id();
    exec::BestEffortPrefetchTask task;
    task.Start(request, [&](const auto&) {
        EXPECT_EQ(std::this_thread::get_id(), foreground);
        ++calls;
    });
    task.Wait();
    EXPECT_EQ(calls, 1);

    folly::CancellationSource stop;
    auto cancelled = PrefetchExecutor::ForRequest(8, stop.getToken());
    auto done = cancelled.Submit([&] { ++calls; });
    stop.requestCancellation();
    EXPECT_TRUE(done.isReady());
    SetPrefetchThreadPoolSize(2);
    auto other = request.Submit([] {});
    std::move(other).get(2s);
    EXPECT_FALSE(blocker.isReady());
    unblock.dismiss();
    release.set_value();
    std::move(blocker).get(5s);
    SetPrefetchThreadPoolSize(1);
    request.Submit([] {}).get(5s);
    EXPECT_EQ(calls, 1);
}

TEST_F(PrefetchExecutorTest, CancellationDuringWorkDoesNotRerunOnWait) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(2);
    detail::PrefetchThreadPool() = pool;
    folly::CancellationSource stop;
    auto request = PrefetchExecutor::ForRequest(9, stop.getToken());
    std::promise<void> entered, release;
    auto gate = release.get_future().share();
    std::atomic<int> calls{0};
    std::atomic<bool> observed{false};
    exec::BestEffortPrefetchTask task;
    task.Start(request, [&](const auto& token) {
        ++calls;
        entered.set_value();
        gate.wait_for(5s);
        observed = token.isCancellationRequested();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    stop.requestCancellation();
    EXPECT_FALSE(task.IsReady());
    // A cancelled running task still owns its worker and its captures.
    PrefetchExecutor::ForRequest(10).Submit([] {}).get(2s);
    unblock.dismiss();
    release.set_value();
    task.Wait();
    EXPECT_TRUE(observed);
    EXPECT_EQ(calls, 1);
}

}  // namespace
}  // namespace milvus
