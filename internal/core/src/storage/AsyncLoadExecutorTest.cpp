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

#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"
#include "folly/futures/Future.h"
#include "folly/executors/thread_factory/NamedThreadFactory.h"

#include <atomic>
#include <array>
#include <chrono>
#include <thread>
#include <future>
#include <vector>

#ifdef __linux__
#include <sys/resource.h>
#include <unistd.h>
#include "folly/system/ThreadName.h"
#include "storage/storage_c.h"
#endif

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/Baton.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Task.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "gtest/gtest.h"
#include "folly/executors/ManualExecutor.h"

namespace milvus::storage {
namespace {

#if defined(__linux__) && GTEST_HAS_DEATH_TEST
// Run before other tests create workers. Published query pools are process-wide.
void
CheckQueryLoadRouting() {
    milvus::InitCpuNum(2);
    SetHighPriorityThreadCoreCoefficient(10);
    SetThreadPoolMaxThreadsSize(16);
    EXPECT_FALSE(QueryLoadExecutorsEnabled());
    EXPECT_EQ(RetrieveLoadPriority(), LoadSchedulingPriority::High);
    EXPECT_EQ(GetQueryReadWorkerLimit(), 0);
    auto background = GetDefaultAsyncLoadExecutor();
    auto worker = [](folly::Executor::KeepAlive<> executor) {
        return folly::via(
                   executor.get(),
                   [] { return folly::getCurrentThreadName().value_or(""); })
            .get();
    };
    EXPECT_TRUE(worker(ResolveLoadExecutor(background, RetrieveLoadPriority()))
                    .starts_with("SEGC_ALOAD_"));
    ASSERT_TRUE(InitQueryLoadExecutors());
    auto sync = GetQuerySyncExecutor();
    ASSERT_TRUE(InitQueryLoadExecutors());
    EXPECT_EQ(GetQuerySyncExecutor().get(), sync.get());
    EXPECT_EQ(GetQueryReadWorkerLimit(), 16);
    auto check_readers = [&](size_t expected) {
        EXPECT_EQ(ThreadPools::GetExecutor(HIGH).numThreads(), expected);
        EXPECT_EQ(GetQueryReadWorkerLimit(), expected);
        EXPECT_EQ(GetQuerySyncExecutor().get(), sync.get());
        EXPECT_EQ(ThreadPools::GetLoadExecutorWorkers(),
                  2 * expected + ThreadPools::GetExecutor(LOW).numThreads());
        size_t concurrency = 0;
        auto bound =
            BindLoadWorker(HIGH, RetrieveLoadPriority(), 1, &concurrency);
        EXPECT_EQ(concurrency, expected);
        EXPECT_TRUE(worker(std::move(bound)).starts_with("SEGC_QSLOAD_"));
    };
    // Resize before HIGH is first used, then exercise the cap and rounding.
    ThreadPools::ResizeThreadPool(HIGH, 1.25f);
    check_readers(3);
    SetThreadPoolMaxThreadsSize(6);
    ThreadPools::ResizeThreadPool(HIGH, 10);
    check_readers(6);
    ThreadPools::ResizeThreadPool(LOW, 0.5f);
    (void)ThreadPools::GetExecutor(MIDDLE);
    ThreadPools::ResizeThreadPool(MIDDLE, 1.0f);
    check_readers(6);
    SetThreadPoolMaxThreadsSize(0);
    ThreadPools::ResizeThreadPool(HIGH, 4);
    check_readers(8);
    ThreadPools::ResizeThreadPool(HIGH, 0.5f);
    check_readers(1);
    EXPECT_EQ(GetAsyncLoadWorkerLimit(), GetAsyncLoadThreadPoolSize() + 2);
    OpContext query;
    query.runtime_load_priority = RetrieveLoadPriority();
    ASSERT_EQ(query.runtime_load_priority, LoadSchedulingPriority::Urgent);
    EXPECT_TRUE(worker(ResolveLoadExecutor(background, &query))
                    .starts_with("SEGC_QALOAD_"));
    EXPECT_TRUE(
        worker(BindLoadWorker(
                   ThreadPoolPriority::HIGH, *query.runtime_load_priority, 1))
            .starts_with("SEGC_QSLOAD_"));
    EXPECT_TRUE(worker(ResolveLoadExecutor({}, LoadSchedulingPriority::High))
                    .starts_with("SEGC_ALOAD_"));
    EXPECT_TRUE(worker(ResolveLoadExecutor({}, LoadSchedulingPriority::Low))
                    .starts_with("SEGC_ALOAD_"));
}

TEST(QueryLoadExecutorsDeathTest, RetrieveUsesForegroundPoolsOnlyWhenEnabled) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            CheckQueryLoadRouting();
            _exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0),
        "");
}
#endif

// Freeze one worker so assertions concern pending-queue order, not racing
// completion times. Use the actual MIDDLE factory and operation binding.
TEST(AsyncLoadExecutorTest, MiddleOrdersOlderCompletionBeforeNewFields) {
    auto& pool = ThreadPools::GetExecutor(MIDDLE);
    auto ratio = MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.load();
    auto restore =
        folly::makeGuard([&] { ThreadPools::ResizeThreadPool(MIDDLE, ratio); });
    ThreadPools::ResizeThreadPool(MIDDLE, 1.0F / CPU_NUM);
    ASSERT_EQ(pool.getNumPriorities(), 3);
    std::promise<void> release, started;
    auto gate = release.get_future().share();
    auto blocker = folly::via(&pool, [&] {
        started.set_value();
        gate.wait();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    started.get_future().wait();
    std::vector<int> order;
    std::vector<folly::Future<folly::Unit>> work;
    milvus::OpContext older({}, 10), newer({}, 20), urgent({}, 99);
    newer.runtime_load_priority = LoadSchedulingPriority::High;
    older.runtime_load_priority = LoadSchedulingPriority::High;
    urgent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    auto add = [&](const OpContext* ctx,
                   int id,
                   proto::common::LoadPriority configured =
                       proto::common::LoadPriority::HIGH) {
        auto executor = ThreadPools::GetMiddleLoadExecutor(ctx, configured);
        EXPECT_EQ(GetLoadSequence(executor.get()), ctx ? ctx->sequence_id : 0);
        work.push_back(
            folly::via(executor.get(), [&order, id] { order.push_back(id); }));
    };
    add(&newer, 20);  // New field work arrived before old JSON completion.
    add(nullptr, 0);
    add(&older, 10);
    add(&older, 11);  // Equal sequence stays FIFO.
    older.runtime_load_priority = LoadSchedulingPriority::Low;
    add(&older, 30);  // Explicit LOW must not be promoted by the sequence.
    older.runtime_load_priority.reset();
    add(&older, 31, proto::common::LoadPriority::LOW);
    older.runtime_load_priority = LoadSchedulingPriority::High;
    add(&older, 12, proto::common::LoadPriority::LOW);
    add(&urgent, 5, proto::common::LoadPriority::LOW);
    release.set_value();
    unblock.dismiss();
    std::move(blocker).get();
    for (auto& f : work) std::move(f).get();
    EXPECT_EQ(order, (std::vector<int>{5, 10, 11, 12, 20, 0, 30, 31}));
}

TEST(AsyncLoadExecutorTest, ContextPriorityOverridesConfiguredQueue) {
    using proto::common::LoadPriority;
    auto pool = MakeLoadPriorityExecutor(
        {1, 1}, std::make_shared<folly::NamedThreadFactory>("load-context"));
    std::promise<void> started, release;
    auto gate = release.get_future().share();
    auto blocker = folly::via(pool.get(), [&] {
        started.set_value();
        gate.wait();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    started.get_future().get();

    OpContext low({}, 1), high({}, 2), search({}, 3);
    low.runtime_load_priority = LoadSchedulingPriority::Low;
    high.runtime_load_priority = LoadSchedulingPriority::High;
    search.runtime_load_priority = LoadSchedulingPriority::Urgent;
    std::vector<uint64_t> order;
    auto submit = [&](const OpContext& ctx, LoadPriority configured) {
        auto executor = ResolveLoadExecutor(
            folly::getKeepAliveToken(pool.get()), &ctx, configured);
        const auto sequence = GetLoadSequence(executor.get());
        return folly::via(executor.get(),
                          [&, sequence] { order.push_back(sequence); });
    };
    auto first = submit(low, LoadPriority::HIGH);
    auto second = submit(high, LoadPriority::LOW);
    auto third = submit(search, LoadPriority::LOW);
    release.set_value();
    unblock.dismiss();
    std::move(blocker).get();
    std::move(first).get();
    std::move(second).get();
    std::move(third).get();
    EXPECT_EQ(order, (std::vector<uint64_t>{3, 2, 1}));
}

TEST(AsyncLoadExecutorTest, MiddleUsesIndependentWeightedRoundsAndUpdates) {
    auto& middle = ThreadPools::GetExecutor(MIDDLE);
    auto ratio = MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.load();
    auto restore = folly::makeGuard([&] {
        SetLoadSchedulingWeights(32, 8, 1);
        ThreadPools::ResizeThreadPool(MIDDLE, ratio);
    });
    ThreadPools::ResizeThreadPool(MIDDLE, 1.0F / CPU_NUM);
    for (auto weights :
         {std::array<int, 3>{32, 8, 1}, std::array<int, 3>{2, 1, 1}}) {
        std::promise<void> release, started;
        auto gate = release.get_future().share();
        auto blocker = folly::via(&middle, [&] {
            started.set_value();
            gate.wait();
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        started.get_future().wait();
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
        std::vector<int> order;
        std::vector<folly::Future<folly::Unit>> work;
        for (int cls = 2; cls >= 0; --cls) {
            auto priority = std::array{LoadSchedulingPriority::Urgent,
                                       LoadSchedulingPriority::High,
                                       LoadSchedulingPriority::Low}[cls];
            auto executor = ResolveLoadExecutor(
                folly::getKeepAliveToken(&middle), priority, 7);
            for (int i = 0; i < weights[cls] * 2; ++i) {
                work.push_back(folly::via(
                    executor.get(), [&order, cls] { order.push_back(cls); }));
            }
        }
        // Consume the ASYNC_LOAD queue while MIDDLE is blocked. It must not
        // consume MIDDLE's quotas, even for an identical priority/sequence key.
        folly::via(
            ResolveLoadExecutor({}, LoadSchedulingPriority::Urgent, 7).get(),
            [] {})
            .get();
        release.set_value();
        unblock.dismiss();
        std::move(blocker).get();
        for (auto& f : work) std::move(f).get();
        std::vector<int> expected;
        for (int round = 0; round < 2; ++round)
            for (int cls = 0; cls < 3; ++cls)
                expected.insert(expected.end(), weights[cls], cls);
        EXPECT_EQ(order, expected);
    }
}

TEST(AsyncLoadExecutorTest, MiddleBindingSurvivesForeignThreadAndPoolSwitch) {
    auto& middle = ThreadPools::GetExecutor(MIDDLE);
    auto source = ResolveLoadExecutor({}, LoadSchedulingPriority::Urgent, 123);
    auto destination = ResolveLoadExecutor(
        folly::getKeepAliveToken(&middle),
        ResolveLoadSchedulingPriority(source.get(),
                                      proto::common::LoadPriority::HIGH),
        GetLoadSequence(source.get()));
    auto task =
        []() -> folly::coro::Task<std::pair<uint64_t, LoadSchedulingPriority>> {
        auto* executor = co_await folly::coro::co_current_executor;
        co_return std::make_pair(
            GetLoadSequence(executor),
            ResolveLoadSchedulingPriority(executor,
                                          proto::common::LoadPriority::HIGH));
    };
    auto result = std::async(std::launch::async, [&] {
                      return folly::coro::blockingWait(
                          task().scheduleOn(destination.copy()));
                  }).get();
    EXPECT_EQ(result.first, 123);
    EXPECT_EQ(result.second, LoadSchedulingPriority::Urgent);
    auto back = ResolveLoadExecutor({}, result.second, result.first);
    EXPECT_EQ(GetLoadSequence(back.get()), 123);
    EXPECT_EQ(ResolveLoadSchedulingPriority(back.get(),
                                            proto::common::LoadPriority::LOW),
              LoadSchedulingPriority::Urgent);
}

#ifdef __linux__
TEST(AsyncLoadExecutorTest, LocalPrioritySurvivesLegacyRebinding) {
    folly::ManualExecutor custom;
    auto urgent = ResolveLoadExecutor(
        folly::getKeepAliveToken(&custom), LoadSchedulingPriority::Urgent, 42);
    EXPECT_EQ(ResolveLoadSchedulingPriority(urgent.get(),
                                            proto::common::LoadPriority::LOW),
              LoadSchedulingPriority::Urgent);
    EXPECT_EQ(GetLoadSequence(urgent.get()), 42);
    auto rebound =
        ResolveLoadExecutor(urgent.copy(), proto::common::LoadPriority::HIGH);
    EXPECT_EQ(ResolveLoadSchedulingPriority(rebound.get(),
                                            proto::common::LoadPriority::HIGH),
              LoadSchedulingPriority::Urgent);
    EXPECT_EQ(GetLoadSequence(rebound.get()), 42);
    auto high = ResolveLoadExecutor(folly::getKeepAliveToken(&custom),
                                    LoadSchedulingPriority::High);
    EXPECT_EQ(ResolveLoadSchedulingPriority(high.get(),
                                            proto::common::LoadPriority::HIGH),
              LoadSchedulingPriority::High);
    auto demoted =
        ResolveLoadExecutor(high.copy(), proto::common::LoadPriority::LOW);
    EXPECT_EQ(ResolveLoadSchedulingPriority(demoted.get(),
                                            proto::common::LoadPriority::LOW),
              LoadSchedulingPriority::Low);
    auto explicit_demotion =
        ResolveLoadExecutor(urgent.copy(), LoadSchedulingPriority::Low);
    EXPECT_EQ(ResolveLoadSchedulingPriority(explicit_demotion.get(),
                                            proto::common::LoadPriority::LOW),
              LoadSchedulingPriority::Low);
    EXPECT_EQ(ResolveLoadSchedulingPriority(nullptr,
                                            proto::common::LoadPriority::LOW),
              LoadSchedulingPriority::Low);
}

TEST(AsyncLoadExecutorTest, DefaultWorkersUseNice19ForBothPriorities) {
    const int caller_nice = getpriority(PRIO_PROCESS, 0);
    auto worker_nice = [](folly::Executor::KeepAlive<> executor) {
        std::promise<int> result;
        auto value = result.get_future();
        executor->add(
            [&]() { result.set_value(getpriority(PRIO_PROCESS, 0)); });
        return value.get();
    };
    for (const auto priority : {proto::common::LoadPriority::HIGH,
                                proto::common::LoadPriority::LOW}) {
        EXPECT_EQ(worker_nice(ResolveLoadExecutor({}, priority)), 19);
    }
    EXPECT_EQ(getpriority(PRIO_PROCESS, 0), caller_nice);

    folly::CPUThreadPoolExecutor custom(1);
    EXPECT_EQ(
        worker_nice(ResolveLoadExecutor(folly::getKeepAliveToken(&custom),
                                        proto::common::LoadPriority::HIGH)),
        caller_nice);
}
#endif

TEST(AsyncLoadExecutorTest, ResizesExistingExecutorWithQueuedWork) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&]() { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(1);
    auto executor =
        ResolveLoadExecutor({}, milvus::proto::common::LoadPriority::HIGH);
    std::promise<void> release;
    auto released = release.get_future().share();
    std::promise<void> first_started;
    std::promise<void> second_started;
    std::promise<void> first_done;
    std::promise<void> second_done;
    auto first_completion = first_done.get_future();
    auto second_completion = second_done.get_future();
    bool first_submitted = false;
    bool second_submitted = false;
    auto unblock = folly::makeGuard([&]() {
        release.set_value();
        if (first_submitted && first_completion.valid()) {
            first_completion.wait();
        }
        if (second_submitted && second_completion.valid()) {
            second_completion.wait();
        }
    });
    executor->add([&]() {
#ifdef __linux__
        EXPECT_EQ(getpriority(PRIO_PROCESS, 0), 19);
#endif
        first_started.set_value();
        released.wait();
        first_done.set_value();
    });
    first_submitted = true;
    EXPECT_EQ(first_started.get_future().wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    executor->add([&]() {
#ifdef __linux__
        EXPECT_EQ(getpriority(PRIO_PROCESS, 0), 19);
#endif
        second_started.set_value();
        released.wait();
        second_done.set_value();
    });
    second_submitted = true;
    auto second_start = second_started.get_future();
    EXPECT_EQ(second_start.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);

    SetAsyncLoadThreadPoolSize(2);
    EXPECT_EQ(GetAsyncLoadThreadPoolSize(), 2);
    EXPECT_EQ(second_start.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    release.set_value();
    unblock.dismiss();
    first_completion.get();
    second_completion.get();

    SetAsyncLoadThreadPoolSize(1);
    EXPECT_EQ(GetAsyncLoadThreadPoolSize(), 1);
    // A keep-alive acquired before resizing still submits to the same pool.
    std::promise<void> after_resize;
    auto completion = after_resize.get_future();
    executor->add([&]() { after_resize.set_value(); });
    EXPECT_EQ(completion.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    completion.get();
}

TEST(AsyncLoadExecutorTest, InvalidSizePreservesConfiguration) {
    const int previous = GetAsyncLoadThreadPoolSize();
    for (const int value : {0, -1}) {
        EXPECT_THROW(SetAsyncLoadThreadPoolSize(value), milvus::SegcoreError);
        EXPECT_EQ(GetAsyncLoadThreadPoolSize(), previous);
    }
}

TEST(AsyncLoadExecutorTest, OrdersPriorityThenSequenceWithStableTies) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(1);
    std::promise<void> blocked, release, finished;
    auto released = release.get_future().share();
    auto executor = ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH);
    executor->add([&] {
        blocked.set_value();
        released.wait();
    });
    blocked.get_future().get();
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    std::vector<int> order;
    order.reserve(6);
    const auto record = [&](int id) {
        order.push_back(id);
        if (order.size() == 6) {
            finished.set_value();
        }
    };
    const auto submit =
        [&](proto::common::LoadPriority priority, uint64_t sequence, int id) {
            ResolveLoadExecutor({}, priority, sequence)->add([&, id] {
                record(id);
            });
        };
    const OpContext low;
    const OpContext older;
    const OpContext newer;
    submit(proto::common::LoadPriority::LOW, low.sequence_id, 5);
    auto bound = ResolveLoadExecutor(
        {}, proto::common::LoadPriority::LOW, newer.sequence_id);
    auto rebound = ResolveLoadExecutor(std::move(bound),
                                       proto::common::LoadPriority::HIGH);
    EXPECT_EQ(GetLoadSequence(rebound.get()), newer.sequence_id);
    rebound->add([&] { record(2); });
    submit(proto::common::LoadPriority::HIGH, 0, 4);
    submit(proto::common::LoadPriority::HIGH, older.sequence_id, 1);
    submit(proto::common::LoadPriority::LOW, 0, 6);
    submit(proto::common::LoadPriority::HIGH, newer.sequence_id, 3);
    release.set_value();
    unblock.dismiss();
    finished.get_future().get();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4, 5, 6}));
}

TEST(AsyncLoadExecutorTest, QueuedTaskKeepsBoundExecutorAlive) {
    folly::ManualExecutor base;
    auto bound = ResolveLoadExecutor(
        folly::getKeepAliveToken(&base), LoadSchedulingPriority::High, 42);
    auto* executor = bound.get();
    bool ran = false;
    bound->add([&] {
        EXPECT_EQ(GetLoadSequence(executor), 42);
        ran = true;
    });
    bound.reset();
    base.drain();
    EXPECT_TRUE(ran);
}

// Draining a group must release callable captures even while its adapter lives.
TEST(AsyncLoadExecutorTest, DrainedGroupReleasesTaskCaptures) {
    auto pool = MakeLoadPriorityExecutor(
        {1, 1}, std::make_shared<folly::NamedThreadFactory>("load-lifetime"));
    auto bound = ResolveLoadExecutor(
        folly::getKeepAliveToken(pool.get()), LoadSchedulingPriority::High, 42);
    for (int round = 0; round < 2; ++round) {
        std::promise<void> started, release, drained;
        auto gate = release.get_future().share();
        bound->add([&] {
            started.set_value();
            gate.wait();
        });
        started.get_future().wait();
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        auto payload = std::make_shared<int>(round);
        std::weak_ptr<int> released = payload;
        for (int i = 0; i < 64; ++i) {
            bound->add([payload] {});
        }
        payload.reset();
        EXPECT_FALSE(released.expired());
        bound->add([&] { drained.set_value(); });
        release.set_value();
        unblock.dismiss();
        drained.get_future().wait();
        EXPECT_TRUE(released.expired());
        EXPECT_EQ(GetLoadSequence(bound.get()), 42);
    }
    bound.reset();
    pool->join();
}

// One worker makes task reservations observable in execution order. Keep all
// classes backlogged for two complete rounds, then verify empty-class skipping.
TEST(AsyncLoadExecutorTest, WeightedPrioritiesKeepSequenceAndMakeProgress) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        SetAsyncLoadThreadPoolSize(previous);
        SetLoadSchedulingWeights(32, 8, 1);
    });
    SetAsyncLoadThreadPoolSize(1);
    for (const auto weights : {std::array{1, 1, 1},
                               std::array{32, 8, 1},
                               std::array{8, 2, 1},
                               std::array{0, 1, 1}}) {
        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
        const auto effective = weights[0] > 0 ? weights : std::array{32, 8, 1};
        for (int burst = 0; burst < 2; ++burst) {
            std::promise<void> blocked, release, finished;
            auto released = release.get_future().share();
            ResolveLoadExecutor({}, LoadSchedulingPriority::High)->add([&] {
                blocked.set_value();
                released.wait();
            });
            blocked.get_future().get();
            auto unblock = folly::makeGuard([&] { release.set_value(); });
            std::vector<std::pair<int, int>> order;
            order.reserve(192);
            const std::array priorities{LoadSchedulingPriority::Urgent,
                                        LoadSchedulingPriority::High,
                                        LoadSchedulingPriority::Low};
            // Enqueue later loads first, so sequence ordering is tested separately
            // from both priority selection and enqueue order.
            for (int cls = 2; cls >= 0; --cls) {
                for (int seq : {2, 1}) {
                    auto executor =
                        ResolveLoadExecutor({}, priorities[cls], seq);
                    for (int n = 0; n < 32; ++n) {
                        executor->add([&, cls, seq, n] {
                            order.emplace_back(cls, (seq - 1) * 32 + n);
                            if (order.size() == 192)
                                finished.set_value();
                        });
                    }
                }
            }
            release.set_value();
            unblock.dismiss();
            finished.get_future().get();
            size_t pos = 0;
            for (int round = 0; round < 2; ++round) {
                for (int cls = 0; cls < 3; ++cls) {
                    const int quota = effective[cls];
                    for (int n = 0; n < quota; ++n) {
                        EXPECT_EQ(order[pos++].first, cls);
                    }
                }
            }
            std::array<int, 3> seen{};
            for (const auto& [cls, ordinal] : order) {
                EXPECT_EQ(ordinal, seen[cls]++);
            }
            EXPECT_EQ(seen, (std::array{64, 64, 64}));
        }
    }
}

TEST(AsyncLoadExecutorTest, WeightedPrioritySurvivesCoroutineResumption) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(1);
    folly::coro::Baton resume;
    std::promise<void> suspended, blocked, release, done;
    auto released = release.get_future().share();
    std::vector<int> order;
    auto urgent = [&]() -> folly::coro::Task<void> {
        suspended.set_value();
        co_await resume;
        EXPECT_EQ(GetLoadSequence(co_await folly::coro::co_current_executor),
                  9);
        order.push_back(0);
    };
    auto task = folly::coro::co_withExecutor(
                    ResolveLoadExecutor({}, LoadSchedulingPriority::Urgent, 9),
                    urgent())
                    .start();
    suspended.get_future().get();
    ResolveLoadExecutor({}, LoadSchedulingPriority::High)->add([&] {
        blocked.set_value();
        released.wait();
    });
    blocked.get_future().get();
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ResolveLoadExecutor({}, LoadSchedulingPriority::High, 1)->add([&] {
        order.push_back(1);
        done.set_value();
    });
    resume.post();
    release.set_value();
    unblock.dismiss();
    std::move(task).get();
    done.get_future().get();
    EXPECT_EQ(order, (std::vector<int>{0, 1}));
}

TEST(AsyncLoadExecutorTest, CoroutineResumeAndExecutorSwitchRetainSequence) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(1);
    folly::CPUThreadPoolExecutor other(1);
    folly::coro::Baton resume;
    std::promise<void> suspended, blocked, release, later_done;
    auto released = release.get_future().share();
    std::vector<int> order;
    order.reserve(2);
    auto old_load = [&]() -> folly::coro::Task<void> {
        EXPECT_EQ(GetLoadSequence(co_await folly::coro::co_current_executor),
                  10);
        auto on_other = [&]() -> folly::coro::Task<void> {
            EXPECT_EQ(
                GetLoadSequence(co_await folly::coro::co_current_executor), 10);
            co_return;
        };
        co_await folly::coro::co_withExecutor(
            ResolveLoadExecutor(
                folly::getKeepAliveToken(&other),
                proto::common::LoadPriority::HIGH,
                GetLoadSequence(co_await folly::coro::co_current_executor)),
            on_other());
        suspended.set_value();
        co_await resume;
        order.push_back(1);
    };
    auto old_result = std::async(std::launch::async, [&] {
        folly::coro::blockingWait(folly::coro::co_withExecutor(
            ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 10),
            old_load()));
    });
    suspended.get_future().get();
    auto executor = ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH);
    executor->add([&] {
        blocked.set_value();
        released.wait();
    });
    blocked.get_future().get();
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 20)->add([&] {
        order.push_back(2);
        later_done.set_value();
    });
    // The producer has no load context; the resuming executor must supply it.
    resume.post();
    release.set_value();
    unblock.dismiss();
    old_result.get();
    later_done.get_future().get();
    EXPECT_EQ(order, (std::vector<int>{1, 2}));
}

TEST(AsyncLoadExecutorTest, ConcurrentSubmissionsAndGroupReactivation) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(8);
    constexpr size_t producers = 8;
    constexpr size_t per_producer = 2048;
    constexpr size_t total = producers * per_producer;
    std::vector<folly::Executor::KeepAlive<>> executors;
    executors.reserve(producers);
    // Several independently created adapters share the same load and priority.
    for (size_t i = 0; i < producers; ++i) {
        executors.push_back(
            ResolveLoadExecutor({},
                                i < 4 ? proto::common::LoadPriority::HIGH
                                      : proto::common::LoadPriority::LOW,
                                100 + i % 2));
    }
    for (int round = 0; round < 8; ++round) {
        std::vector<std::atomic<int>> seen(total);
        std::atomic<size_t> remaining{total};
        std::promise<void> done;
        auto completion = done.get_future();
        std::vector<std::thread> threads;
        threads.reserve(producers);
        for (size_t producer = 0; producer < producers; ++producer) {
            threads.emplace_back([&, producer] {
                for (size_t i = 0; i < per_producer; ++i) {
                    const auto id = producer * per_producer + i;
                    executors[producer]->add([&, id] {
                        seen[id].fetch_add(1, std::memory_order_relaxed);
                        if (remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                            1) {
                            done.set_value();
                        }
                    });
                    if (i % 32 == 0) {
                        std::this_thread::yield();
                    }
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        EXPECT_EQ(completion.wait_for(std::chrono::seconds(30)),
                  std::future_status::ready);
        // Keep captured state alive if a failure leaves callbacks running.
        completion.get();
        for (const auto& count : seen) {
            EXPECT_EQ(count.load(std::memory_order_relaxed), 1);
        }
    }
}

TEST(AsyncLoadExecutorTest, RecreatedBindingsKeepEqualSequenceFifo) {
    const int previous = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous); });
    SetAsyncLoadThreadPoolSize(1);
    std::promise<void> started, release, done;
    auto released = release.get_future().share();
    auto first = ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 10);
    first->add([&] {
        started.set_value();
        released.wait();
    });
    started.get_future().get();
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    std::vector<int> seen;
    constexpr int count = 1024;
    seen.reserve(count);
    for (int i = 0; i < count; ++i) {
        ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 10)
            ->add([&, i] {
                seen.push_back(i);
                if (seen.size() == count) {
                    done.set_value();
                }
            });
    }
    first.reset();
    release.set_value();
    unblock.dismiss();
    done.get_future().get();
    ASSERT_EQ(seen.size(), count);
    for (int i = 0; i < count; ++i) {
        EXPECT_EQ(seen[i], i);
    }
}

TEST(AsyncLoadExecutorTest, LocalFileIOPoolOrdersByPriorityAndSequence) {
    auto& pool = LocalFileIOPool::GetInstance();
    pool.Configure(1);
    auto restore = folly::makeGuard([&] { pool.Configure(0); });
    auto io_executor = pool.GetExecutor();
    ASSERT_TRUE(io_executor);

    // A multi-threaded source can enqueue task 21 before task 20.
    folly::CPUThreadPoolExecutor source_pool(1);
    std::promise<void> release, started;
    auto gate = release.get_future().share();
    auto blocker = folly::via(io_executor.get(), [&] {
        started.set_value();
        gate.wait();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    started.get_future().wait();

    std::vector<int> order;
    std::vector<folly::SemiFuture<folly::Unit>> work;
    auto run_io =
        [](std::vector<int>* out,
           int id,
           proto::common::LoadPriority fallback) -> folly::coro::Task<void> {
        co_await RunLocalFileIOAsync([out, id] { out->push_back(id); },
                                     fallback);
    };
    auto submit = [&](LoadSchedulingPriority priority,
                      uint64_t seq,
                      proto::common::LoadPriority fallback,
                      int id) {
        auto source = ResolveLoadExecutor(
            folly::getKeepAliveToken(&source_pool), priority, seq);
        work.push_back(folly::coro::co_withExecutor(
                           source.copy(), run_io(&order, id, fallback))
                           .start());
    };
    submit(
        LoadSchedulingPriority::Low, 5, proto::common::LoadPriority::LOW, 50);
    submit(
        LoadSchedulingPriority::High, 0, proto::common::LoadPriority::HIGH, 40);
    submit(LoadSchedulingPriority::High,
           20,
           proto::common::LoadPriority::HIGH,
           30);
    submit(LoadSchedulingPriority::High,
           10,
           proto::common::LoadPriority::HIGH,
           20);
    submit(LoadSchedulingPriority::High,
           10,
           proto::common::LoadPriority::HIGH,
           21);
    // Bound Urgent must survive RunLocalFileIOAsync even with LOW fallback.
    submit(LoadSchedulingPriority::Urgent,
           99,
           proto::common::LoadPriority::LOW,
           10);

    // Wait for all 6 submissions to be queued behind the blocker.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    auto* cpu_pool =
        dynamic_cast<folly::CPUThreadPoolExecutor*>(io_executor.get());
    ASSERT_NE(cpu_pool, nullptr);
    while (cpu_pool->getPendingTaskCount() < 6 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cpu_pool->getPendingTaskCount(), 6);

    release.set_value();
    unblock.dismiss();
    std::move(blocker).get();
    for (auto& f : work) std::move(f).get();
    EXPECT_EQ(order, (std::vector<int>{10, 20, 21, 30, 40, 50}));
}

TEST(AsyncLoadExecutorTest,
     LocalFileIOPoolUsesIndependentWeightedRoundsAndUpdates) {
    auto& pool = LocalFileIOPool::GetInstance();
    pool.Configure(1);
    auto restore = folly::makeGuard([&] {
        SetLoadSchedulingWeights(32, 8, 1);
        pool.Configure(0);
    });
    auto io_executor = pool.GetExecutor();
    ASSERT_TRUE(io_executor);

    for (auto weights :
         {std::array<int, 3>{32, 8, 1}, std::array<int, 3>{2, 1, 1}}) {
        std::promise<void> release, started;
        auto gate = release.get_future().share();
        auto blocker = folly::via(io_executor.get(), [&] {
            started.set_value();
            gate.wait();
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        started.get_future().wait();

        SetLoadSchedulingWeights(weights[0], weights[1], weights[2]);
        std::vector<int> order;
        std::vector<folly::Future<folly::Unit>> work;
        for (int cls = 2; cls >= 0; --cls) {
            auto priority = std::array{LoadSchedulingPriority::Urgent,
                                       LoadSchedulingPriority::High,
                                       LoadSchedulingPriority::Low}[cls];
            auto executor =
                ResolveLoadExecutor(io_executor.copy(), priority, 7);
            for (int i = 0; i < weights[cls] * 2; ++i) {
                work.push_back(folly::via(
                    executor.get(), [&order, cls] { order.push_back(cls); }));
            }
        }
        // Consuming ASYNC_LOAD must not consume LocalFileIOPool's quotas.
        folly::via(
            ResolveLoadExecutor({}, LoadSchedulingPriority::Urgent, 7).get(),
            [] {})
            .get();
        release.set_value();
        unblock.dismiss();
        std::move(blocker).get();
        for (auto& f : work) std::move(f).get();
        std::vector<int> expected;
        for (int round = 0; round < 2; ++round)
            for (int cls = 0; cls < 3; ++cls)
                expected.insert(expected.end(), weights[cls], cls);
        EXPECT_EQ(order, expected);
    }
}

TEST(AsyncLoadExecutorTest, ReusesMatchingRequestContextAndRebindsOnMismatch) {
    auto exec_same =
        ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 42);
    auto exec_diff_seq =
        ResolveLoadExecutor({}, proto::common::LoadPriority::HIGH, 43);
    milvus::OpContext ctx_same({}, 42);
    auto exec_middle = ThreadPools::GetMiddleLoadExecutor(&ctx_same);

    const folly::RequestContext* initial_ctx = nullptr;
    const folly::RequestContext* reused_ctx = nullptr;
    const folly::RequestContext* diff_seq_ctx = nullptr;
    const folly::RequestContext* diff_pool_ctx = nullptr;

    std::promise<void> initial_done, reused_done, diff_seq_done, diff_pool_done;
    auto initial_future = initial_done.get_future();
    auto reused_future = reused_done.get_future();
    auto diff_seq_future = diff_seq_done.get_future();
    auto diff_pool_future = diff_pool_done.get_future();

    exec_same->add([&] {
        initial_ctx = folly::RequestContext::try_get();
        exec_same->add([&] {
            reused_ctx = folly::RequestContext::try_get();
            reused_done.set_value();
        });
        exec_diff_seq->add([&] {
            diff_seq_ctx = folly::RequestContext::try_get();
            diff_seq_done.set_value();
        });
        exec_middle->add([&] {
            diff_pool_ctx = folly::RequestContext::try_get();
            diff_pool_done.set_value();
        });
        initial_done.set_value();
    });
    initial_future.get();
    reused_future.get();
    diff_seq_future.get();
    diff_pool_future.get();

    ASSERT_NE(initial_ctx, nullptr);
    EXPECT_EQ(reused_ctx, initial_ctx);
    EXPECT_NE(diff_seq_ctx, initial_ctx);
    EXPECT_NE(diff_pool_ctx, initial_ctx);
}

TEST(AsyncLoadExecutorTest, LocalPoolCreationAndWeightUpdatesStayConsistent) {
    auto& pool = LocalFileIOPool::GetInstance();
    pool.Configure(0);
    auto restore = folly::makeGuard([&] {
        SetLoadSchedulingWeights(32, 8, 1);
        pool.Configure(0);
    });
    SetLoadSchedulingWeights(2, 1, 1);
    EXPECT_FALSE(pool.GetExecutor());

    // Exercise both lazy creation and creation racing the shared configuration.
    for (const bool concurrent : {false, true}) {
        if (concurrent) {
            auto creator = std::async(std::launch::async, [&] {
                for (int i = 0; i < 32; ++i) {
                    pool.Configure(0);
                    pool.Configure(1);
                }
            });
            auto updater = std::async(std::launch::async, [] {
                for (int i = 0; i < 32; ++i) {
                    SetLoadSchedulingWeights(1, 1, 1);
                    SetLoadSchedulingWeights(2, 1, 1);
                }
            });
            creator.get();
            updater.get();
        } else {
            pool.Configure(1);
        }
        auto executor = pool.GetExecutor();
        ASSERT_TRUE(executor);
        std::promise<void> started, release;
        auto gate = release.get_future().share();
        auto blocker = folly::via(executor.get(), [&] {
            started.set_value();
            gate.wait();
        });
        auto unblock = folly::makeGuard([&] { release.set_value(); });
        started.get_future().wait();
        std::vector<int> order;
        std::vector<folly::Future<folly::Unit>> work;
        for (int cls = 2; cls >= 0; --cls) {
            const auto priority = std::array{LoadSchedulingPriority::Urgent,
                                             LoadSchedulingPriority::High,
                                             LoadSchedulingPriority::Low}[cls];
            auto bound = ResolveLoadExecutor(executor.copy(), priority, 7);
            for (int i = 0; i < (cls == 0 ? 4 : 2); ++i) {
                work.push_back(folly::via(
                    bound.get(), [&order, cls] { order.push_back(cls); }));
            }
        }
        release.set_value();
        unblock.dismiss();
        std::move(blocker).get();
        for (auto& future : work) {
            std::move(future).get();
        }
        EXPECT_EQ(order, (std::vector<int>{0, 0, 1, 2, 0, 0, 1, 2}));
    }
}

// Freeze the worker so order depends on the selected queue, not execution races.
TEST(AsyncLoadExecutorTest, QueueImplementationIsFixedAtPoolCreation) {
    auto restore = folly::makeGuard([] { SetLoadSequenceQueueEnabled(true); });
    for (const bool enabled : {false, true}) {
        for (const uint8_t priorities : {uint8_t{1}, uint8_t{2}}) {
            SCOPED_TRACE(enabled);
            SCOPED_TRACE(priorities);
            SetLoadSequenceQueueEnabled(enabled);
            auto pool = MakeLoadPriorityExecutor(
                {1, 1},
                std::make_shared<folly::NamedThreadFactory>("queue-choice"),
                priorities);
            EXPECT_EQ(pool->getNumPriorities(), enabled ? 3 : priorities);
            // Changing startup configuration cannot mutate an existing pool.
            SetLoadSequenceQueueEnabled(!enabled);
            SetLoadPriorityExecutorWeights(*pool, {32, 8, 1});
            std::promise<void> started, release;
            auto gate = release.get_future().share();
            auto blocker = folly::via(pool.get(), [&] {
                started.set_value();
                gate.wait();
            });
            auto unblock = folly::makeGuard([&] { release.set_value(); });
            started.get_future().wait();
            std::vector<int> order;
            std::vector<folly::Future<folly::Unit>> work;
            work.reserve(5);
            auto submit = [&](LoadSchedulingPriority priority,
                              uint64_t sequence,
                              int id) {
                auto bound = ResolveLoadExecutor(
                    folly::getKeepAliveToken(pool.get()), priority, sequence);
                EXPECT_EQ(GetLoadSequence(bound.get()), sequence);
                EXPECT_EQ(ResolveLoadSchedulingPriority(
                              bound.get(),
                              priority == LoadSchedulingPriority::Low
                                  ? proto::common::LoadPriority::LOW
                                  : proto::common::LoadPriority::HIGH),
                          priority);
                work.push_back(folly::via(
                    bound.get(), [&order, id] { order.push_back(id); }));
            };
            submit(LoadSchedulingPriority::Low, 10, 1);
            submit(LoadSchedulingPriority::High, 20, 2);
            submit(LoadSchedulingPriority::Urgent, 30, 3);
            submit(LoadSchedulingPriority::High, 10, 4);
            submit(LoadSchedulingPriority::Low, 5, 5);
            release.set_value();
            unblock.dismiss();
            std::move(blocker).get();
            for (auto& task : work) std::move(task).get();
            const auto expected = enabled ? std::vector<int>{3, 4, 2, 5, 1}
                                  : priorities == 1
                                      ? std::vector<int>{1, 2, 3, 4, 5}
                                      : std::vector<int>{2, 3, 4, 1, 5};
            EXPECT_EQ(order, expected);
            pool->join();
        }
    }
}

TEST(AsyncLoadExecutorTest, WeightUpdateRejectsAnUnrelatedQueue) {
    folly::CPUThreadPoolExecutor unrelated(1);
    EXPECT_THROW(SetLoadPriorityExecutorWeights(unrelated, {2, 1, 1}),
                 milvus::SegcoreError);
}

}  // namespace
}  // namespace milvus::storage
