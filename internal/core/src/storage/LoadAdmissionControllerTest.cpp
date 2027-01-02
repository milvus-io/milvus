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

#include "cachinglayer/LoadAdmissionController.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "folly/OperationCancelled.h"
#include "folly/coro/BlockingWait.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"
#include "monitor/monitor_c.h"
#include "common/init_c.h"
#include "cachinglayer/lrucache/DList.h"
#include "storage/LoadConfig.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadScheduling.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/ThreadPools.h"

namespace milvus::storage {
using cachinglayer::LoadAdmissionController;
using cachinglayer::LoadFileOverheadController;
using cachinglayer::LoadMemoryOverheadController;

namespace {

// Exercises the same text export consumed by the Go metrics registry.
std::string
ScrapeAdmissionMetrics() {
    const std::unique_ptr<char, decltype(&std::free)> text(GetCoreMetrics(),
                                                           &std::free);
    return std::string(text.get());
}

// Finds a sample independently of the serializer's label ordering.
std::optional<double>
FindAdmissionSample(const std::string& text,
                    std::string_view suffix,
                    std::initializer_list<std::string_view> labels = {}) {
    const std::string name = "internal_load_admission_" + std::string(suffix);
    std::istringstream lines(text);
    std::string line;
    while (std::getline(lines, line)) {
        if (!line.starts_with(name) || line.size() <= name.size() ||
            (line[name.size()] != ' ' && line[name.size()] != '{')) {
            continue;
        }
        if (std::all_of(labels.begin(), labels.end(), [&](auto label) {
                return line.find(label) != std::string::npos;
            })) {
            return std::stod(line.substr(line.find_last_of(' ') + 1));
        }
    }
    return std::nullopt;
}

class LoadAdmissionControllerAsyncTest : public testing::Test {
 protected:
    void
    SetUp() override {
        previous_enabled_ = milvus::storage::LoadAsyncReadEnabled();
        milvus::storage::SetLoadAsyncReadEnabled(true);
        budget_.SetCapacityBytes(0);
        budget_.SetCapacitySlots(0);
    }

    void
    TearDown() override {
        budget_.SetCapacityBytes(0);
        budget_.SetCapacitySlots(0);
        milvus::storage::SetLoadAsyncReadEnabled(previous_enabled_);
    }

    bool previous_enabled_;
    LoadAdmissionController& budget_ = LoadAdmissionController::GetInstance();
};

TEST_F(LoadAdmissionControllerAsyncTest, SharedOverheadFollowsAdmissionLimits) {
    using namespace cachinglayer;
    const auto memory = LoadMemoryOverheadController::GetInstance().GetOrCreate(
        milvus::storage::InitialLoadOverheadExecutorSlots());
    const auto file = LoadFileOverheadController::GetInstance().GetOrCreate(
        milvus::storage::InitialLoadOverheadExecutorSlots());
    const LoadingOverheadConfig config{LoadingOverheadGroupBinding{memory, 100},
                                       LoadingOverheadGroupBinding{file, 50}};
    // All operations on these singleton groups are sequential in this test.
    internal::DList list(false, {100000, 100000}, {}, {}, {});
    list.BindLoadingOverheadGroups(config);
    auto unbind =
        folly::makeGuard([&] { list.UnbindLoadingOverheadGroups(config); });
    const ResourceUsage overhead{1000, 500};
    const auto check = [&](ResourceUsage expected) {
        const auto result =
            list.ReserveLoadingResourceWithTimeout(
                    {{}, {}, overhead}, &config, std::chrono::milliseconds(0))
                .get();
        ASSERT_TRUE(result.success);
        EXPECT_EQ(result.reserved, expected);
        EXPECT_EQ(list.ReleaseLoadingResource({{}, {}, overhead}, &config),
                  expected);
        EXPECT_EQ(LoadMemoryOverheadController::GetInstance().GetOrCreate(
                      milvus::storage::InitialLoadOverheadExecutorSlots()),
                  memory);
        EXPECT_EQ(LoadFileOverheadController::GetInstance().GetOrCreate(
                      milvus::storage::InitialLoadOverheadExecutorSlots()),
                  file);
    };

    check(
        {1000, 500});  // Both limits disabled: preserve full request overhead.
    budget_.SetCapacitySlots(3);
    check({300, 150});
    budget_.SetCapacityBytes(400);
    check({400, 150});  // Memory uses bytes; file overhead uses slots.
    budget_.SetCapacityBytes(80);
    check({100, 150});  // One oversized runtime unit must still fit.
    budget_.SetCapacitySlots(2);
    check({100, 100});
    budget_.SetCapacityBytes(0);
    check({200, 100});  // Disabling bytes uses the latest slot capacity.

    const auto previous_workers = GetAsyncLoadThreadPoolSize();
    auto restore =
        folly::makeGuard([&] { SetAsyncLoadThreadPoolSize(previous_workers); });
    SetAsyncLoadThreadPoolSize(1);
    check({200, 100});  // Admitted tasks can outlive CPU workers.
    SetAsyncLoadThreadPoolSize(4);
    check({200, 100});
    budget_.SetCapacitySlots(5);
    check({500, 250});
    auto lease = folly::coro::blockingWait(
        budget_.AcquireAsync({1, 5}, LoadSchedulingPriority::High));
    budget_.SetCapacitySlots(2);
    check({500, 250});  // Shrinking must still cover all five admitted slots.
    budget_.SetCapacitySlots(3);
    check({500, 250});  // Expanding again cannot erase that in-flight bound.
    lease.Release();
    check({300, 150});  // Once drained, the latest configured limit applies.
    budget_.SetCapacitySlots(0);
    check({1000, 500});
    budget_.SetCapacitySlots(std::numeric_limits<size_t>::max());
    check({1000, 500});  // The policy conversion must not overflow.
}

TEST_F(LoadAdmissionControllerAsyncTest, SharedOverheadFollowsActiveMode) {
    using namespace cachinglayer;
    milvus::storage::SetLoadAsyncReadEnabled(false);
    const auto high = ThreadPools::GetExecutor(HIGH).numThreads();
    const auto low = ThreadPools::GetExecutor(LOW).numThreads();
    auto restore = folly::makeGuard([&] {
        ThreadPools::ResizeThreadPool(HIGH, static_cast<float>(high) / CPU_NUM);
        ThreadPools::ResizeThreadPool(LOW, static_cast<float>(low) / CPU_NUM);
    });
    ThreadPools::ResizeThreadPool(HIGH, 1.0f / CPU_NUM);
    ThreadPools::ResizeThreadPool(LOW, 1.0f / CPU_NUM);
    const auto workers = ThreadPools::GetLoadExecutorWorkers();
    ASSERT_EQ(workers, 2);
    auto& memory = LoadMemoryOverheadController::GetInstance();
    auto& file = LoadFileOverheadController::GetInstance();
    const LoadingOverheadConfig sync{
        LoadingOverheadGroupBinding{
            memory.GetOrCreate(
                milvus::storage::InitialLoadOverheadExecutorSlots()),
            100},
        LoadingOverheadGroupBinding{
            file.GetOrCreate(
                milvus::storage::InitialLoadOverheadExecutorSlots()),
            50}};
    internal::DList list(false, {100000, 100000}, {}, {}, {});
    list.BindLoadingOverheadGroups(sync);
    auto unbind =
        folly::makeGuard([&] { list.UnbindLoadingOverheadGroups(sync); });
    const ResourceUsage overhead{10000, 5000};
    const auto check = [&](const LoadingOverheadConfig& config,
                           ResourceUsage expected) {
        const auto result =
            list.ReserveLoadingResourceWithTimeout(
                    {{}, {}, overhead}, &config, std::chrono::milliseconds(0))
                .get();
        ASSERT_TRUE(result.success);
        EXPECT_EQ(result.reserved, expected);
        EXPECT_EQ(list.ReleaseLoadingResource({{}, {}, overhead}, &config),
                  expected);
    };
    budget_.SetCapacitySlots(8);
    budget_.SetCapacityBytes(600);
    check(sync, {200, 100});  // Inactive admission settings do not affect sync.
    // Worker resizing can overlap active loads, unlike a mode change.
    auto lease = folly::coro::blockingWait(
        budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::High));
    ThreadPools::ResizeThreadPool(HIGH, 3.0f / CPU_NUM);
    check(sync, {400, 200});
    lease.Release();
    milvus::storage::SetLoadAsyncReadEnabled(true);
    EXPECT_EQ(
        memory.GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots()),
        sync.memory->group);
    EXPECT_EQ(
        file.GetOrCreate(milvus::storage::InitialLoadOverheadExecutorSlots()),
        sync.file->group);
    check(sync, {600, 400});
    ThreadPools::ResizeThreadPool(LOW, 2.0f / CPU_NUM);
    check(sync, {600, 400});  // Inactive workers do not overwrite admission.
    budget_.SetCapacityBytes(0);
    check(sync, {800, 400});
    milvus::storage::SetLoadAsyncReadEnabled(false);
    check(sync, {500, 250});  // Picks up the latest worker count.
    lease = folly::coro::blockingWait(
        budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::High));
    ThreadPools::ResizeThreadPool(HIGH, 1.0f / CPU_NUM);
    check(sync, {300, 150});
    lease.Release();
    budget_.SetCapacitySlots(0);
    check(sync, {300, 150});
    milvus::storage::SetLoadAsyncReadEnabled(true);
    check(sync, overhead);  // Unlimited async must not inherit worker bounds.
}

TEST_F(LoadAdmissionControllerAsyncTest,
       RejectedModeChangeRestoresBothPolicies) {
    using namespace cachinglayer;
    const LoadingOverheadConfig config{
        LoadingOverheadGroupBinding{
            LoadMemoryOverheadController::GetInstance().GetOrCreate(
                milvus::storage::InitialLoadOverheadExecutorSlots()),
            std::nullopt},
        LoadingOverheadGroupBinding{
            LoadFileOverheadController::GetInstance().GetOrCreate(
                milvus::storage::InitialLoadOverheadExecutorSlots()),
            1}};
    internal::DList list(false, {1000000000, 1000000000}, {}, {}, {});
    list.BindLoadingOverheadGroups(config);
    auto unbind =
        folly::makeGuard([&] { list.UnbindLoadingOverheadGroups(config); });
    // File accepts the executor policy; memory rejects it. The C boundary must
    // return an error and the file policy must be restored to Passthrough.
    auto status = ::SetLoadAsyncReadEnabled(false);
    auto release_error = folly::makeGuard(
        [&] { std::free(const_cast<char*>(status.error_msg)); });
    EXPECT_NE(status.error_code, 0);
    EXPECT_TRUE(milvus::storage::LoadAsyncReadEnabled());
    const ResourceUsage demand{1000000, 1000000};
    const auto result =
        list.ReserveLoadingResourceWithTimeout(
                {{}, {}, demand}, &config, std::chrono::milliseconds(0))
            .get();
    ASSERT_TRUE(result.success);
    EXPECT_EQ(result.reserved, demand);
    EXPECT_EQ(list.ReleaseLoadingResource({{}, {}, demand}, &config), demand);
}

TEST_F(LoadAdmissionControllerAsyncTest, ReconfigurationResetsPendingRound) {
    budget_.SetCapacitySlots(1);
    SetLoadSchedulingWeights(1, 1, 1);
    const auto restore =
        folly::makeGuard([] { SetLoadSchedulingWeights(32, 8, 1); });
    auto running = folly::coro::blockingWait(
        budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::High));
    auto urgent = budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::Urgent);
    auto urgent2 = budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::Urgent);
    auto high = budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::High);
    running.Release();
    running = folly::coro::blockingWait(std::move(urgent));
    // The old round would choose HIGH next; the native setter starts a new one.
    SetLoadSchedulingWeights(0, 1, 1);  // Invalid input restores 32:8:1.
    running.Release();
    EXPECT_TRUE(urgent2.isReady());
    EXPECT_FALSE(high.isReady());
    folly::coro::blockingWait(std::move(urgent2)).Release();
    EXPECT_TRUE(high.isReady());
    folly::coro::blockingWait(std::move(high)).Release();
}

TEST_F(LoadAdmissionControllerAsyncTest,
       MetadataUsesBoundUrgentDespiteHighWireFallback) {
    budget_.SetCapacitySlots(1);
    auto running = folly::coro::blockingWait(
        budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::High));
    folly::ManualExecutor executor;
    auto urgent =
        AcquireMetadataLoadSlotAsync(proto::common::LoadPriority::HIGH, {})
            .scheduleOn(ResolveLoadExecutor(folly::getKeepAliveToken(&executor),
                                            LoadSchedulingPriority::Urgent,
                                            17))
            .start();
    executor.drain();
    auto high =
        budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::High, {}, 1);
    budget_.UpdateMetrics();
    const auto queued = ScrapeAdmissionMetrics();
    EXPECT_EQ(FindAdmissionSample(
                  queued, "pending_requests", {"priority=\"urgent\""}),
              1);
    running.Release();
    executor.drain();
    EXPECT_TRUE(urgent.isReady());
    EXPECT_FALSE(high.isReady());
    std::move(urgent).get().Release();
    EXPECT_TRUE(high.isReady());
    folly::coro::blockingWait(std::move(high)).Release();
}

TEST_F(LoadAdmissionControllerAsyncTest,
       SharedWeightSetterWakesNewlySelectedClass) {
    budget_.SetCapacitySlots(1);
    folly::CancellationSource cancel;
    auto high = budget_.AcquireAsync(
        {0, 2}, LoadSchedulingPriority::High, cancel.getToken());
    budget_.NotifyCapacityUpdated();  // HIGH owns the resource-blocked turn.
    auto urgent = budget_.AcquireAsync({0, 1}, LoadSchedulingPriority::Urgent);
    EXPECT_FALSE(urgent.isReady());
    SetLoadSchedulingWeights(
        32, 8, 1);  // Reset chooses URGENT and must wake it.
    EXPECT_TRUE(urgent.isReady());
    folly::coro::blockingWait(std::move(urgent)).Release();
    cancel.requestCancellation();
    EXPECT_THROW(folly::coro::blockingWait(std::move(high)),
                 folly::OperationCancelled);
}

TEST_F(LoadAdmissionControllerAsyncTest, PressureTracksWaitWithoutScraping) {
    budget_.SetCapacityBytes(10);
    budget_.SetCapacitySlots(4);
    auto running = folly::coro::blockingWait(
        budget_.AcquireAsync({8, 1}, LoadSchedulingPriority::High));
    const auto initial = GetLoadAdmissionPressure();
    ASSERT_TRUE(initial.valid);
    EXPECT_DOUBLE_EQ(initial.utilization, 0.8);
    EXPECT_EQ(initial.oldest_wait_seconds, 0);

    budget_.SetCapacitySlots(1);
    auto queued = budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::Urgent);
    const auto first = GetLoadAdmissionPressure();
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const auto aged = GetLoadAdmissionPressure();
    EXPECT_TRUE(first.valid && aged.valid);
    EXPECT_EQ(aged.utilization, 1);
    EXPECT_GT(aged.oldest_wait_seconds, first.oldest_wait_seconds);

    budget_.SetCapacityBytes(0);
    budget_.SetCapacitySlots(0);
    auto admitted = folly::coro::blockingWait(std::move(queued));
    const auto unlimited = GetLoadAdmissionPressure();
    EXPECT_TRUE(unlimited.valid);
    EXPECT_EQ(unlimited.utilization, 0);
    EXPECT_EQ(unlimited.oldest_wait_seconds, 0);
}

TEST_F(LoadAdmissionControllerAsyncTest, MetricsExposeReservationsAndCapacity) {
    ::SetLoadTransientBudgetBytes(10);
    ::SetLoadAdmissionSlots(3);
    auto lease = folly::coro::blockingWait(
        budget_.AcquireAsync({4, 2}, LoadSchedulingPriority::High));
    auto metrics = ScrapeAdmissionMetrics();
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_bytes"), 4);
    EXPECT_EQ(FindAdmissionSample(metrics, "capacity_bytes"), 10);
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_slots"), 2);
    EXPECT_EQ(FindAdmissionSample(metrics, "capacity_slots"), 3);

    // A shrink does not revoke reservations, and zero is the unlimited value.
    ::SetLoadAdmissionSlots(1);
    ::SetLoadTransientBudgetBytes(0);
    metrics = ScrapeAdmissionMetrics();
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_bytes"), 4);
    EXPECT_EQ(FindAdmissionSample(metrics, "capacity_bytes"), 0);
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_slots"), 2);
    EXPECT_EQ(FindAdmissionSample(metrics, "capacity_slots"), 1);
    lease.Release();
    metrics = ScrapeAdmissionMetrics();
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_bytes"), 0);
    EXPECT_EQ(FindAdmissionSample(metrics, "reserved_slots"), 0);
    EXPECT_EQ(
        FindAdmissionSample(metrics, "pending_requests", {"priority=\"high\""}),
        0);
    EXPECT_EQ(FindAdmissionSample(
                  metrics, "oldest_wait_seconds", {"priority=\"high\""}),
              0);
}

TEST_F(LoadAdmissionControllerAsyncTest, MetricsTrackQueueAgeAndOutcomes) {
    budget_.SetCapacitySlots(1);
    const auto before = ScrapeAdmissionMetrics();
    auto running = folly::coro::blockingWait(
        budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::High));
    folly::CancellationSource cancellation;
    auto high_cancelled = budget_.AcquireAsync(
        {1, 1}, LoadSchedulingPriority::High, cancellation.getToken());
    auto low_cancelled = budget_.AcquireAsync(
        {1, 1}, LoadSchedulingPriority::Low, cancellation.getToken());
    auto high_admitted =
        budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::High);
    auto low_admitted =
        budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::Low);
    const auto queued = ScrapeAdmissionMetrics();
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const auto aged = ScrapeAdmissionMetrics();
    for (const auto priority : {"priority=\"high\"", "priority=\"low\""}) {
        EXPECT_EQ(FindAdmissionSample(queued, "pending_requests", {priority}),
                  2);
        const auto first =
            FindAdmissionSample(queued, "oldest_wait_seconds", {priority});
        const auto second =
            FindAdmissionSample(aged, "oldest_wait_seconds", {priority});
        EXPECT_TRUE(first.has_value() && second.has_value() &&
                    *second > *first);
    }
    cancellation.requestCancellation();
    EXPECT_THROW(folly::coro::blockingWait(std::move(high_cancelled)),
                 folly::OperationCancelled);
    EXPECT_THROW(folly::coro::blockingWait(std::move(low_cancelled)),
                 folly::OperationCancelled);
    running.Release();
    auto high_lease = folly::coro::blockingWait(std::move(high_admitted));
    EXPECT_FALSE(low_admitted.isReady());
    high_lease.Release();
    auto low_lease = folly::coro::blockingWait(std::move(low_admitted));
    low_lease.Release();

    const auto after = ScrapeAdmissionMetrics();
    for (const auto priority : {"priority=\"high\"", "priority=\"low\""}) {
        EXPECT_EQ(FindAdmissionSample(after, "pending_requests", {priority}),
                  0);
        EXPECT_EQ(FindAdmissionSample(after, "oldest_wait_seconds", {priority}),
                  0);
        for (const auto outcome :
             {"outcome=\"admitted\"", "outcome=\"cancelled\""}) {
            const auto start = FindAdmissionSample(
                before, "queue_wait_seconds_count", {priority, outcome});
            const auto end = FindAdmissionSample(
                after, "queue_wait_seconds_count", {priority, outcome});
            EXPECT_TRUE(start.has_value() && end.has_value() &&
                        *end == *start + 1);
            const auto start_sum = FindAdmissionSample(
                before, "queue_wait_seconds_sum", {priority, outcome});
            const auto end_sum = FindAdmissionSample(
                after, "queue_wait_seconds_sum", {priority, outcome});
            EXPECT_TRUE(start_sum.has_value() && end_sum.has_value() &&
                        *end_sum > *start_sum);
            EXPECT_EQ(FindAdmissionSample(after,
                                          "queue_wait_seconds_bucket",
                                          {priority, outcome, "le=\"+Inf\""}),
                      end);
        }
    }
}

TEST_F(LoadAdmissionControllerAsyncTest, MetricsExcludeRequestsThatNeverQueue) {
    budget_.SetCapacitySlots(1);
    const auto before = ScrapeAdmissionMetrics();
    for (const auto priority :
         {LoadSchedulingPriority::High, LoadSchedulingPriority::Low}) {
        budget_.Acquire({1, 1}, priority);
        EXPECT_FALSE(budget_.TryAcquire({1, 1}, priority));
        budget_.Release({1, 1});
        ASSERT_TRUE(budget_.TryAcquire({1, 1}, priority));
        budget_.Release({1, 1});
        auto lease =
            folly::coro::blockingWait(budget_.AcquireAsync({1, 1}, priority));
        folly::CancellationSource cancellation;
        cancellation.requestCancellation();
        EXPECT_FALSE(
            budget_.AcquireUntil({1, 1}, priority, cancellation.getToken()));
        EXPECT_THROW(folly::coro::blockingWait(budget_.AcquireAsync(
                         {1, 1}, priority, cancellation.getToken())),
                     folly::OperationCancelled);
        lease.Release();
    }
    const auto after = ScrapeAdmissionMetrics();
    for (const auto priority : {"priority=\"high\"", "priority=\"low\""}) {
        for (const auto outcome :
             {"outcome=\"admitted\"", "outcome=\"cancelled\""}) {
            const auto start = FindAdmissionSample(
                before, "queue_wait_seconds_count", {priority, outcome});
            ASSERT_TRUE(start.has_value());
            EXPECT_EQ(
                FindAdmissionSample(
                    after, "queue_wait_seconds_count", {priority, outcome}),
                start);
        }
    }
}

TEST_F(LoadAdmissionControllerAsyncTest, MetricsCountBlockingQueueOutcomes) {
    budget_.SetCapacitySlots(1);
    const auto before = ScrapeAdmissionMetrics();
    for (const bool cancel : {false, true}) {
        auto running = folly::coro::blockingWait(
            budget_.AcquireAsync({1, 1}, LoadSchedulingPriority::High));
        folly::CancellationSource cancellation;
        auto waiter = std::async(std::launch::async, [&] {
            const bool admitted = budget_.AcquireUntil(
                {1, 1}, LoadSchedulingPriority::High, cancellation.getToken());
            if (admitted) {
                budget_.Release({1, 1});
            }
            return admitted;
        });
        bool queued = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (FindAdmissionSample(ScrapeAdmissionMetrics(),
                                    "pending_requests",
                                    {"priority=\"high\""}) == 1) {
                queued = true;
                break;
            }
            std::this_thread::yield();
        }
        if (cancel || !queued) {
            cancellation.requestCancellation();
        } else {
            budget_.SetCapacitySlots(2);
        }
        EXPECT_TRUE(queued);
        EXPECT_EQ(waiter.get(), !cancel && queued);
        running.Release();
        budget_.SetCapacitySlots(1);
    }
    const auto after = ScrapeAdmissionMetrics();
    for (const auto outcome :
         {"outcome=\"admitted\"", "outcome=\"cancelled\""}) {
        const auto start = FindAdmissionSample(
            before, "queue_wait_seconds_count", {"priority=\"high\"", outcome});
        const auto end = FindAdmissionSample(
            after, "queue_wait_seconds_count", {"priority=\"high\"", outcome});
        EXPECT_TRUE(start.has_value() && end.has_value() && *end == *start + 1);
    }
}

TEST_F(LoadAdmissionControllerAsyncTest,
       ConcurrentMetricScrapesKeepResourceSnapshotConsistent) {
    budget_.SetCapacitySlots(1);
    std::jthread worker([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            budget_.Acquire({7, 1}, LoadSchedulingPriority::High);
            budget_.Release({7, 1});
        }
    });
    std::vector<std::future<bool>> scrapers;
    scrapers.reserve(4);
    for (size_t i = 0; i < 4; ++i) {
        scrapers.push_back(std::async(std::launch::async, [] {
            for (size_t j = 0; j < 8; ++j) {
                const auto metrics = ScrapeAdmissionMetrics();
                const auto bytes =
                    FindAdmissionSample(metrics, "reserved_bytes");
                const auto slots =
                    FindAdmissionSample(metrics, "reserved_slots");
                if (!bytes || !slots || *bytes != 7 * *slots ||
                    FindAdmissionSample(metrics, "capacity_slots") != 1) {
                    return false;
                }
            }
            return true;
        }));
    }
    for (auto& scraper : scrapers) {
        EXPECT_TRUE(scraper.get());
    }
}

}  // namespace
}  // namespace milvus::storage
