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

#ifdef __linux__
#include <sys/resource.h>
#endif

#include <atomic>
#include <chrono>
#include <future>
#include <system_error>

#include <gtest/gtest.h>

#include "storage/ThreadPool.h"

namespace milvus {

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

#ifdef __linux__
TEST_F(ThreadPoolTest, NestedSubmissionPreservesWorkerNice) {
    const int baseline = getpriority(PRIO_PROCESS, 0);
    if (baseline < 0 || baseline == 19) {
        GTEST_SKIP();
    }
    ThreadPool middle(0.25, "middle", 19);
    auto high =
        middle
            .Submit([baseline] {
                return std::make_unique<ThreadPool>(0.25, "high", baseline);
            })
            .get();

    std::promise<int> started;
    std::promise<void> release;
    auto gate = release.get_future().share();
    auto blocker = high->Submit([&started, gate] {
        started.set_value(getpriority(PRIO_PROCESS, 0));
        gate.wait();
    });
    EXPECT_EQ(started.get_future().get(), baseline);

    high->Resize(2);
    auto nested = middle.Submit([&] {
        EXPECT_EQ(getpriority(PRIO_PROCESS, 0), 19);
        return high->Submit([] { return getpriority(PRIO_PROCESS, 0); }).get();
    });
    auto status = nested.wait_for(std::chrono::seconds(5));
    release.set_value();
    blocker.get();
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(nested.get(), baseline);
}

TEST_F(ThreadPoolTest, NiceAppliesToInitialAndAdditionalWorkers) {
    const int caller = getpriority(PRIO_PROCESS, 0);
    const int target = std::max(10, caller);
    ThreadPool pool(0.25, "nice_test", target);
    std::promise<int> started;
    std::promise<void> release;
    auto wait = release.get_future();
    auto first = pool.Submit([&]() {
        started.set_value(getpriority(PRIO_PROCESS, 0));
        wait.wait();
    });
    EXPECT_EQ(started.get_future().get(), target);

    pool.Resize(2);
    auto second = pool.Submit([]() { return getpriority(PRIO_PROCESS, 0); });
    auto status = second.wait_for(std::chrono::seconds(5));
    release.set_value();
    first.get();
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(second.get(), target);
    EXPECT_EQ(getpriority(PRIO_PROCESS, 0), caller);
}
#endif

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

}  // namespace milvus
