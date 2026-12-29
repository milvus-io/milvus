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

#include <atomic>
#include <chrono>
#include <concepts>
#include <future>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include <folly/ScopeGuard.h>
#include <folly/CancellationToken.h>
#include "gtest/gtest.h"
#include "common/OpContext.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadContext.h"
#include "storage/LoadOverheadController.h"
#include "storage/ThreadPool.h"
#include "storage/LoadSequence.h"
#include "storage/ThreadPools.h"

namespace milvus {

static_assert(
    std::same_as<storage::LoadMemoryOverheadController,
                 storage::LoadOverheadController<
                     cachinglayer::LoadingOverheadDimension::kMemory>>);
static_assert(std::same_as<storage::LoadFileOverheadController,
                           storage::LoadOverheadController<
                               cachinglayer::LoadingOverheadDimension::kFile>>);

template <typename T>
concept SupportsBudgetUpdate =
    requires(T& owner) { owner.UpdateBudgetBytes(size_t{0}); };

static_assert(SupportsBudgetUpdate<storage::LoadMemoryOverheadController>);
static_assert(!SupportsBudgetUpdate<storage::LoadFileOverheadController>);

TEST(LoadOverheadControllerTest, RejectsBudgetBeyondPolicyRange) {
    auto& controller = storage::LoadMemoryOverheadController::GetInstance();
    EXPECT_ANY_THROW(
        controller.UpdateBudgetBytes(std::numeric_limits<size_t>::max()));
}

class ThreadPoolTest : public testing::Test {
 protected:
    void
    SetUp() override {
        // Ensure CPU_NUM is initialized
        InitCpuNum(4);
        // Reset to default max threads size
        SetThreadPoolMaxThreadsSize(16);
    }
};

TEST_F(ThreadPoolTest, UrgentRoundsPreserveLoadProgress) {
    using namespace std::chrono_literals;
    using Priority = proto::common::LoadPriority;
    OpContext low, high, urgent;
    low.runtime_load_priority = LoadSchedulingPriority::Low;
    urgent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    EXPECT_EQ(ResolveLoadPriority(&urgent), Priority::HIGH);
    std::vector<int> order;
    std::promise<void> ready, release;
    auto gate = release.get_future().share();
    ThreadPool pool(0.25, "weighted", true);
    auto blocker = pool.Submit([&] {
        ready.set_value();
        gate.wait();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(ready.get_future().wait_for(5s), std::future_status::ready);
    auto submit = [&](OpContext& ctx, int count, int id) {
        storage::ScopedLoadSequence scope(&ctx, &pool);
        for (int i = 0; i < count; ++i) {
            pool.Submit([&, id] { order.push_back(id); });
        }
    };
    submit(low, 1, 2);
    submit(high, 9, 1);
    submit(urgent, 33, 0);
    unblock.dismiss();
    release.set_value();
    pool.ShutDown();
    blocker.get();
    std::vector<int> expected(32, 0);
    expected.insert(expected.end(), 8, 1);
    expected.insert(expected.end(), {2, 0, 1});
    EXPECT_EQ(order, expected);
}

TEST_F(ThreadPoolTest, LoadContextBindsConfigurationPerTranslator) {
    using Priority = proto::common::LoadPriority;
    folly::CancellationSource cancel;
    OpContext parent(cancel.getToken());
    storage::LoadContext low(&parent, Priority::LOW);
    storage::LoadContext high(&parent, Priority::HIGH);
    EXPECT_EQ(low.ctx.runtime_load_priority, LoadSchedulingPriority::Low);
    EXPECT_EQ(high.ctx.runtime_load_priority, LoadSchedulingPriority::High);
    EXPECT_EQ(low.ctx.sequence_id, parent.sequence_id);
    EXPECT_EQ(high.ctx.sequence_id, parent.sequence_id);
    EXPECT_FALSE(parent.runtime_load_priority.has_value());
    EXPECT_EQ(ResolveLoadPriority(&low.ctx), Priority::LOW);
    EXPECT_EQ(ResolveLoadPriority(&high.ctx), Priority::HIGH);

    parent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    storage::LoadContext demand(&parent, Priority::LOW);
    EXPECT_EQ(demand.ctx.runtime_load_priority, LoadSchedulingPriority::Urgent);
    EXPECT_EQ(ResolveLoadPriority(&demand.ctx), Priority::HIGH);
    cancel.requestCancellation();
    EXPECT_TRUE(low.ctx.cancellation_token.isCancellationRequested());
    EXPECT_TRUE(demand.ctx.cancellation_token.isCancellationRequested());
}

TEST_F(ThreadPoolTest, FieldReadsInheritRequestStateWithIndependentCounters) {
    folly::CancellationSource cancel;
    OpContext parent(cancel.getToken());
    parent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    parent.coload_fields = {100, 101};
    parent.pinned_segment_state = std::make_shared<const int>(42);
    parent.pinned_state_owner = &parent;
    const uint8_t trace_id[16] = {1};
    const uint8_t span_id[8] = {2};
    parent.SetTraceContext({trace_id, span_id, 1});
    parent.trace_span = tracer::StartSpan("field read");
    parent.storage_usage.scanned_cold_bytes = 7;
    parent.storage_usage.scanned_total_bytes = 11;

    storage::LoadContext load(&parent);
    EXPECT_TRUE(load.ctx.coload_fields.empty());
    EXPECT_EQ(load.ctx.pinned_segment_state, nullptr);
    EXPECT_EQ(load.ctx.pinned_state_owner, nullptr);
    EXPECT_FALSE(load.ctx.trace_context.has_value());
    EXPECT_EQ(load.ctx.trace_span, nullptr);

    auto read = storage::LoadContext::ForFieldRead(&parent);
    EXPECT_EQ(read.ctx.sequence_id, parent.sequence_id);
    EXPECT_EQ(read.ctx.runtime_load_priority, parent.runtime_load_priority);
    EXPECT_EQ(read.ctx.cancellation_token, parent.cancellation_token);
    EXPECT_EQ(read.ctx.coload_fields, parent.coload_fields);
    EXPECT_EQ(read.ctx.pinned_segment_state, parent.pinned_segment_state);
    EXPECT_EQ(read.ctx.pinned_state_owner, parent.pinned_state_owner);
    ASSERT_TRUE(read.ctx.trace_context.has_value());
    EXPECT_EQ(read.ctx.trace_context->trace_id, parent.trace_context->trace_id);
    EXPECT_EQ(read.ctx.trace_span, parent.trace_span);
    EXPECT_EQ(read.ctx.storage_usage.scanned_cold_bytes.load(), 0);
    EXPECT_EQ(read.ctx.storage_usage.scanned_total_bytes.load(), 0);
}

TEST_F(ThreadPoolTest, LoadContextPreservesNestedScheduling) {
    using Priority = proto::common::LoadPriority;
    OpContext demand;
    demand.runtime_load_priority = LoadSchedulingPriority::Urgent;
    storage::ScopedLoadSequence parent(&demand);
    OpContext child(demand.cancellation_token, demand.sequence_id);
    for (OpContext* ctx : {static_cast<OpContext*>(nullptr), &child}) {
        storage::LoadContext operation(ctx, Priority::LOW);
        storage::ScopedLoadSequence scope(&operation.ctx);
        const auto key = storage::CurrentLoadSchedulingKey();
        EXPECT_EQ(key.sequence, demand.sequence_id);
        EXPECT_EQ(key.priority, LoadSchedulingPriority::Urgent);
        EXPECT_EQ(ResolveLoadPriority(&operation.ctx), Priority::HIGH);
    }
    child.runtime_load_priority = LoadSchedulingPriority::Low;
    storage::LoadContext warmup(&child, Priority::HIGH);
    EXPECT_EQ(warmup.ctx.runtime_load_priority, LoadSchedulingPriority::Low);
    OpContext independent;
    storage::LoadContext other(&independent, Priority::LOW);
    EXPECT_EQ(other.ctx.sequence_id, independent.sequence_id);
    EXPECT_EQ(other.ctx.runtime_load_priority, LoadSchedulingPriority::Low);

    OpContext unsequenced({}, 0);
    storage::LoadContext read(&unsequenced, Priority::HIGH);
    EXPECT_EQ(read.ctx.sequence_id, 0);
    storage::ScopedLoadSequence scope(&read.ctx);
    EXPECT_EQ(storage::CurrentLoadSchedulingKey().sequence, 0);
}

TEST_F(ThreadPoolTest, NestedLoadsRespectOverridesAndConfiguredPriority) {
    using Priority = proto::common::LoadPriority;
    OpContext demand;
    demand.runtime_load_priority = LoadSchedulingPriority::Urgent;
    storage::ScopedLoadSequence parent(&demand);
    OpContext child(demand.cancellation_token, demand.sequence_id);
    auto check = [&](Priority configured, LoadSchedulingPriority expected) {
        storage::ScopedLoadSequence nested(&child, nullptr, configured);
        const auto key = storage::CurrentLoadSchedulingKey();
        EXPECT_EQ(key.sequence, demand.sequence_id);
        EXPECT_EQ(key.priority, expected);
    };
    check(Priority::LOW, LoadSchedulingPriority::Urgent);
    child.runtime_load_priority = LoadSchedulingPriority::High;
    check(Priority::LOW, LoadSchedulingPriority::High);
    child.runtime_load_priority = LoadSchedulingPriority::Low;
    check(Priority::HIGH, LoadSchedulingPriority::Low);

    OpContext independent;
    storage::ScopedLoadSequence other(&independent, nullptr, Priority::LOW);
    const auto key = storage::CurrentLoadSchedulingKey();
    EXPECT_EQ(key.sequence, independent.sequence_id);
    EXPECT_EQ(key.priority, LoadSchedulingPriority::Low);
}

TEST_F(ThreadPoolTest, ExplicitWarmupPriorityOverridesInheritedUrgent) {
    OpContext demand;
    demand.runtime_load_priority = LoadSchedulingPriority::Urgent;
    storage::ScopedLoadSequence parent(&demand);
    ThreadPool pool(0.25, "prefetch", true);
    auto key = pool.Submit([&] {
                       OpContext background(demand.cancellation_token,
                                            demand.sequence_id);
                       background.runtime_load_priority =
                           LoadSchedulingPriority::Low;
                       storage::ScopedLoadSequence child(&background, &pool);
                       return storage::CurrentLoadSchedulingKey();
                   })
                   .get();
    EXPECT_EQ(key.sequence, demand.sequence_id);
    EXPECT_EQ(key.priority, LoadSchedulingPriority::Low);
    EXPECT_EQ(storage::CurrentLoadSchedulingKey().priority,
              LoadSchedulingPriority::Urgent);
}

TEST_F(ThreadPoolTest, UrgentBindingSurvivesCrossPoolSubmission) {
    ThreadPool read(0.25, "read", true);
    ThreadPool write(0.25, "write", true);
    OpContext ctx;
    ctx.runtime_load_priority = LoadSchedulingPriority::Urgent;
    {
        storage::ScopedLoadSequence bind(&ctx, &read);
        auto key =
            read.Submit([&] {
                    storage::ScopedLoadSequence nested(
                        nullptr, &write, proto::common::LoadPriority::HIGH);
                    return write.Submit(storage::CurrentLoadSchedulingKey)
                        .get();
                })
                .get();
        EXPECT_EQ(key.priority, LoadSchedulingPriority::Urgent);
        EXPECT_EQ(key.sequence, ctx.sequence_id);
    }
    EXPECT_EQ(storage::CurrentLoadSchedulingKey().sequence, 0);
}

namespace storage {
struct TransientMemoryBudgetTestAccess {
    TransientMemoryBudget budget{2};
    bool
    WaitFor(size_t count) {
        using namespace std::chrono_literals;
        auto deadline = std::chrono::steady_clock::now() + 5s;
        do {
            {
                std::lock_guard lock(budget.mu_);
                const auto& q = budget.pending_;
                if (q[0].size() + q[1].size() + q[2].size() == count)
                    return true;
            }
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }
};
}  // namespace storage

TEST_F(ThreadPoolTest, BudgetOrdersByPriorityThenSequence) {
    storage::TransientMemoryBudgetTestAccess test;
    auto& budget = test.budget;
    OpContext low, older, newer, urgent;
    low.runtime_load_priority = LoadSchedulingPriority::Low;
    urgent.runtime_load_priority = LoadSchedulingPriority::Urgent;
    std::vector<int> order;
    budget.Acquire(2);
    std::vector<std::future<void>> tasks;
    auto release = folly::makeGuard([&] { budget.Release(2); });
    auto submit = [&](OpContext& ctx, int id) {
        tasks.emplace_back(std::async(std::launch::async, [&, id] {
            storage::ScopedLoadSequence scope(&ctx);
            budget.Acquire(2);
            order.push_back(id);
            budget.Release(2);
        }));
        return test.WaitFor(tasks.size());
    };
    ASSERT_TRUE(submit(low, 5));
    ASSERT_TRUE(submit(newer, 4));
    ASSERT_TRUE(submit(older, 2));
    ASSERT_TRUE(submit(older, 3));
    ASSERT_TRUE(submit(urgent, 1));
    release.dismiss();
    budget.Release(2);
    for (auto& task : tasks) task.get();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4, 5}));
    EXPECT_TRUE(budget.TryAcquire(2));
    budget.Release(2);
}

TEST_F(ThreadPoolTest, BudgetCancellationWakesNextAndBlocksRefill) {
    storage::TransientMemoryBudgetTestAccess test;
    auto& budget = test.budget;
    folly::CancellationSource cancel;
    budget.Acquire(1);
    std::future<bool> oversized, normal;
    auto release = folly::makeGuard([&] {
        cancel.requestCancellation();
        budget.Release(1);
    });
    oversized = std::async(std::launch::async, [&] {
        return budget.AcquireUntil(3, cancel.getToken());
    });
    ASSERT_TRUE(test.WaitFor(1));
    EXPECT_FALSE(budget.TryAcquire(1));
    normal = std::async(std::launch::async, [&] {
        budget.Acquire(1);
        budget.Release(1);
        return true;
    });
    ASSERT_TRUE(test.WaitFor(2));
    cancel.requestCancellation();
    EXPECT_FALSE(oversized.get());
    ASSERT_EQ(normal.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_TRUE(normal.get());
    release.dismiss();
    budget.Release(1);
    EXPECT_TRUE(budget.TryAcquire(3));
    budget.Release(3);
}

TEST_F(ThreadPoolTest, OrdersPendingLoadsBySequenceAndPreservesFifoTies) {
    using namespace std::chrono_literals;
    OpContext old_load;
    OpContext new_load;
    std::vector<int> order;
    std::promise<void> entered;
    std::promise<void> release;
    auto release_future = release.get_future();
    ThreadPool pool(0.25, "sequence_test", /*order_loads_by_sequence=*/true);
    auto blocker = pool.Submit([&] {
        entered.set_value();
        release_future.wait();
    });
    auto release_worker = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    std::vector<std::future<void>> tasks;
    auto submit = [&](int number, const OpContext* ctx) {
        storage::ScopedLoadSequence sequence(ctx, &pool);
        tasks.push_back(pool.Submit([&, number] { order.push_back(number); }));
    };
    submit(3, &new_load);
    submit(1, &old_load);
    tasks.push_back(pool.Submit([&] { order.push_back(4); }));
    submit(2, &old_load);
    tasks.push_back(pool.Submit([&] { order.push_back(5); }));

    // Ordinary work must not be overtaken by a later load.
    OpContext latest;
    submit(6, &latest);

    release_worker.dismiss();
    release.set_value();
    blocker.get();
    for (auto& task : tasks) {
        task.get();
    }
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4, 5, 6}));
}

TEST_F(ThreadPoolTest, MergesUnboundFifoWithSequenceGroups) {
    using namespace std::chrono_literals;
    std::vector<int> order;
    std::promise<void> entered;
    std::promise<void> release;
    auto gate = release.get_future().share();
    ThreadPool pool(0.25, "mixed_queue", /*order_loads_by_sequence=*/true);
    auto blocker = pool.Submit([&] {
        entered.set_value();
        gate.wait();
    });
    auto unblock = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    auto submit = [&](int id) {
        return pool.Submit([&, id] { order.push_back(id); });
    };
    auto first = submit(1);
    OpContext earlier;
    auto middle = submit(4);
    OpContext later;
    auto last = submit(6);
    {
        storage::ScopedLoadSequence bind(&later, &pool);
        submit(5);
    }
    {
        storage::ScopedLoadSequence bind(&earlier, &pool);
        submit(2);
        submit(3);
    }
    unblock.dismiss();
    release.set_value();
    pool.ShutDown();
    blocker.get();
    first.get();
    middle.get();
    last.get();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3, 4, 5, 6}));
}

TEST_F(ThreadPoolTest, ConcurrentProducersReuseAndDrainSequenceGroups) {
    OpContext older;
    OpContext newer;
    ThreadPool pool(1, "sequence_test", /*order_loads_by_sequence=*/true);
    constexpr int producers = 4;
    constexpr int tasks = 128;
    for (int round = 0; round < 4; ++round) {
        std::vector<std::future<void>> submissions;
        submissions.reserve(producers);
        for (int i = 0; i < producers; ++i) {
            submissions.emplace_back(std::async(std::launch::async, [&, i] {
                storage::ScopedLoadSequence sequence(i % 2 ? &older : &newer,
                                                     &pool);
                std::vector<std::future<int>> results;
                results.reserve(tasks);
                for (int j = 0; j < tasks; ++j) {
                    results.emplace_back(pool.Submit([j] { return j; }));
                }
                for (int j = 0; j < tasks; ++j) {
                    EXPECT_EQ(results[j].get(), j);
                }
            }));
        }
        for (auto& submission : submissions) {
            submission.get();
        }
    }
}

TEST_F(ThreadPoolTest, SequenceFollowsSubmissionsFromAnotherPool) {
    using namespace std::chrono_literals;
    OpContext old_load;
    OpContext new_load;
    std::vector<int> order;
    std::promise<void> entered;
    std::promise<void> release;
    auto release_future = release.get_future();
    ThreadPool reader(0.25, "reader_test", /*order_loads_by_sequence=*/true);
    ThreadPool middle(0.25, "middle_test", /*order_loads_by_sequence=*/true);
    auto blocker = reader.Submit([&] {
        entered.set_value();
        release_future.wait();
    });
    auto release_worker = folly::makeGuard([&] { release.set_value(); });
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);

    std::future<void> newer;
    {
        storage::ScopedLoadSequence sequence(&new_load);
        newer = reader.Submit([&] { order.push_back(2); });
    }
    std::future<std::future<void>> submit_older;
    // Keep the MIDDLE group alive while the reader receives its context.
    // The reader must resolve the same sequence in its own registry.
    std::future<void> older;
    {
        storage::ScopedLoadSequence sequence(&old_load, &middle);
        submit_older = middle.Submit(
            [&] { return reader.Submit([&] { order.push_back(1); }); });
        ASSERT_EQ(submit_older.wait_for(5s), std::future_status::ready);
        older = submit_older.get();
    }

    release_worker.dismiss();
    release.set_value();
    blocker.get();
    older.get();
    newer.get();
    EXPECT_EQ(order, (std::vector<int>{1, 2}));
}

TEST_F(ThreadPoolTest, ShutdownDrainsSequenceGroupsAfterSubmitScopesExit) {
    ThreadPool pool(1, "sequence_test", /*order_loads_by_sequence=*/true);
    std::vector<std::future<int>> results;
    results.reserve(256);
    for (int group = 0; group < 8; ++group) {
        OpContext context;
        storage::ScopedLoadSequence sequence(&context, &pool);
        for (int i = 0; i < 32; ++i) {
            results.emplace_back(
                pool.Submit([group, i] { return 32 * group + i; }));
        }
    }
    pool.ShutDown();
    for (int i = 0; i < 256; ++i) {
        EXPECT_EQ(results[i].get(), i);
    }
}

TEST_F(ThreadPoolTest, RejectedSequenceTaskDoesNotBlockLaterTasks) {
    using namespace std::chrono_literals;
    folly::CancellationSource cancellation;
    OpContext cancelled_load(cancellation.getToken());
    bool ran = false;
    ThreadPool pool(0.25, "sequence_test", /*order_loads_by_sequence=*/true);
    storage::ScopedLoadSequence sequence(&cancelled_load);
    const ThreadPool::SubmitHook reject = [](ThreadPool::SubmitPhase phase) {
        if (phase == ThreadPool::SubmitPhase::kBeforeEnqueue) {
            throw std::runtime_error("inject submission failure");
        }
    };
    {
        ThreadPool::SetSubmitHookForTest(&reject);
        auto reset_hook =
            folly::makeGuard([] { ThreadPool::SetSubmitHookForTest(nullptr); });
        EXPECT_THROW(pool.SubmitOrThrow([&] { ran = true; }),
                     std::runtime_error);
    }
    cancellation.requestCancellation();
    auto cancelled = pool.Submit([&] {
        return cancelled_load.cancellation_token.isCancellationRequested();
    });
    auto next = pool.Submit([] { return 7; });
    ASSERT_EQ(cancelled.wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(cancelled.get());
    ASSERT_EQ(next.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(next.get(), 7);
    EXPECT_FALSE(ran);
}

TEST_F(ThreadPoolTest, ResizeWithinBounds) {
    ThreadPool pool(1.0, "test_pool");

    // Resize to a value within bounds (1-16)
    pool.Resize(8);
    EXPECT_EQ(pool.GetMaxThreadNum(), 8);

    pool.Resize(1);
    EXPECT_EQ(pool.GetMaxThreadNum(), 1);

    pool.Resize(16);
    EXPECT_EQ(pool.GetMaxThreadNum(), 16);
}

TEST_F(ThreadPoolTest, ResizeBelowMinimum) {
    ThreadPool pool(1.0, "test_pool");

    // Resize to values below minimum (should be clamped to 1)
    pool.Resize(0);
    EXPECT_EQ(pool.GetMaxThreadNum(), 1);

    pool.Resize(-1);
    EXPECT_EQ(pool.GetMaxThreadNum(), 1);

    pool.Resize(-100);
    EXPECT_EQ(pool.GetMaxThreadNum(), 1);
}

TEST_F(ThreadPoolTest, ResizeAboveMaximum) {
    ThreadPool pool(1.0, "test_pool");

    // Resize to values above maximum (should be clamped to 16)
    pool.Resize(17);
    EXPECT_EQ(pool.GetMaxThreadNum(), 16);

    pool.Resize(100);
    EXPECT_EQ(pool.GetMaxThreadNum(), 16);

    pool.Resize(1000);
    EXPECT_EQ(pool.GetMaxThreadNum(), 16);
}

TEST_F(ThreadPoolTest, ConfigurableMaxThreadsSize) {
    // Set a custom max threads size
    SetThreadPoolMaxThreadsSize(32);

    ThreadPool pool(10.0, "test_pool");
    // CPU_NUM=4, coefficient=10.0, so computed=40, clamped to 32
    EXPECT_EQ(pool.GetMaxThreadNum(), 32);

    // Resize should also respect the new limit
    pool.Resize(40);
    EXPECT_EQ(pool.GetMaxThreadNum(), 32);

    pool.Resize(20);
    EXPECT_EQ(pool.GetMaxThreadNum(), 20);
}

TEST_F(ThreadPoolTest, DisableMaxThreadsLimit) {
    // Set to 0 to disable the limit
    SetThreadPoolMaxThreadsSize(0);

    ThreadPool pool(10.0, "test_pool");
    // CPU_NUM=4, coefficient=10.0, so computed=40, no limit applied
    EXPECT_EQ(pool.GetMaxThreadNum(), 40);

    // Resize should also have no limit
    pool.Resize(100);
    EXPECT_EQ(pool.GetMaxThreadNum(), 100);
}

TEST_F(ThreadPoolTest, SetThreadPoolMaxThreadsSize) {
    // Default is 16
    EXPECT_EQ(THREAD_POOL_MAX_THREADS_SIZE.load(), 16);

    // Set to a positive value
    SetThreadPoolMaxThreadsSize(64);
    EXPECT_EQ(THREAD_POOL_MAX_THREADS_SIZE.load(), 64);

    // Set to 0 (disable limit)
    SetThreadPoolMaxThreadsSize(0);
    EXPECT_EQ(THREAD_POOL_MAX_THREADS_SIZE.load(), 0);

    // Set to negative (also disables limit)
    SetThreadPoolMaxThreadsSize(-1);
    EXPECT_EQ(THREAD_POOL_MAX_THREADS_SIZE.load(), -1);
}

TEST_F(ThreadPoolTest, DynamicMaxThreadsSizeUpdate) {
    // Start with limit=16, create pool with coefficient that exceeds it
    ThreadPool pool(10.0, "test_pool");
    // CPU_NUM=4, coefficient=10.0, computed=40, clamped to 16
    EXPECT_EQ(pool.GetMaxThreadNum(), 16);

    // Increase limit and resize - should now allow larger size
    SetThreadPoolMaxThreadsSize(64);
    pool.Resize(40);
    EXPECT_EQ(pool.GetMaxThreadNum(), 40);

    // Decrease limit and resize - should clamp to new limit
    SetThreadPoolMaxThreadsSize(8);
    pool.Resize(20);
    EXPECT_EQ(pool.GetMaxThreadNum(), 8);
}

TEST_F(ThreadPoolTest, LoadFileOverheadControllerIsLazyAndStable) {
    auto& file_owner = storage::LoadFileOverheadController::GetInstance();
    auto& memory_owner = storage::LoadMemoryOverheadController::GetInstance();
    auto executor_workers = ThreadPools::GetLoadExecutorWorkers();
    auto cleanup = folly::makeGuard([&file_owner, executor_workers]() {
        EXPECT_TRUE(file_owner.UpdateExecutorWorkers(executor_workers));
    });

    EXPECT_TRUE(file_owner.UpdateExecutorWorkers(/*workers=*/4));
    auto file_group = file_owner.GetOrCreate(/*executor_workers=*/4);
    auto same_file_group = file_owner.GetOrCreate(/*executor_workers=*/4);
    auto memory_group = memory_owner.GetOrCreate(executor_workers);

    ASSERT_NE(file_group, nullptr);
    EXPECT_EQ(file_group, same_file_group);
    ASSERT_NE(memory_group, nullptr);
    EXPECT_NE(file_group, memory_group);

    EXPECT_TRUE(file_owner.UpdateExecutorWorkers(/*workers=*/8));
    EXPECT_EQ(file_group, file_owner.GetOrCreate(/*executor_workers=*/8));
}

TEST_F(ThreadPoolTest, WorkerSpawnFailureDoesNotFailQueuedTask) {
    ThreadPool pool(1.0, "test_pool");

    std::promise<void> blocker_started;
    std::promise<void> unblock_worker;
    auto unblock_future = unblock_worker.get_future().share();
    auto blocker = pool.Submit([&blocker_started, unblock_future]() {
        blocker_started.set_value();
        unblock_future.wait();
    });
    ASSERT_EQ(blocker_started.get_future().wait_for(std::chrono::seconds(2)),
              std::future_status::ready);

    pool.worker_spawn_hook_for_test_ = []() {
        throw std::system_error(
            std::make_error_code(std::errc::resource_unavailable_try_again));
    };

    std::atomic<int> task_runs{0};
    std::future<void> task_future;
    EXPECT_NO_THROW(
        task_future = pool.Submit([&task_runs]() { task_runs.fetch_add(1); }));

    unblock_worker.set_value();
    blocker.get();

    ASSERT_TRUE(task_future.valid());
    ASSERT_EQ(task_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    task_future.get();
    EXPECT_EQ(task_runs.load(), 1);
}

TEST_F(ThreadPoolTest, SubmitPreservesValueVoidReferenceAndException) {
    ThreadPool pool(1.0, "test_pool");
    auto value = pool.Submit([] { return std::make_unique<int>(7); });
    EXPECT_EQ(*value.get(), 7);

    int counter = 0;
    auto nothing = pool.Submit([&counter] { ++counter; });
    EXPECT_NO_THROW(nothing.get());
    EXPECT_EQ(counter, 1);

    auto reference = pool.Submit([&counter]() -> int& { return counter; });
    EXPECT_EQ(&reference.get(), &counter);

    auto failure = pool.Submit([]() -> int {
        throw std::system_error(
            std::make_error_code(std::errc::resource_unavailable_try_again));
    });
    try {
        failure.get();
        FAIL() << "expected original exception";
    } catch (const std::system_error& error) {
        EXPECT_EQ(
            error.code(),
            std::make_error_code(std::errc::resource_unavailable_try_again));
    }
}

}  // namespace milvus
