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

#include "storage/LoadCPUCgroupPolicy.h"
#include "storage/storage_c.h"
#ifdef __linux__
#include <fcntl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <unistd.h>
#endif
#include <atomic>
#include <array>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <thread>
#include <folly/ScopeGuard.h>
#include <cstdlib>
#include <fstream>
#include <string>
#include <gtest/gtest.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include "common/OpContext.h"
#include "storage/LoadScheduling.h"
#include "storage/ForegroundReadWindow.h"
#include "storage/EntryStreamUtils.h"
#include <future>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include "storage/AsyncLoadExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"
#include <folly/futures/Future.h>

namespace milvus::storage {
namespace {
TEST(LoadCPUCgroupPolicyTest, DisabledPreservesWorkerNames) {
    auto factory = std::make_shared<folly::NamedThreadFactory>("cgroup");
    for (auto role : {LoadWorker::Background, LoadWorker::Foreground}) {
        auto wrapped = WithLoadCPUCgroupPolicy(factory, role);
        EXPECT_EQ(wrapped->getNamePrefix(), factory->getNamePrefix());
        auto thread = wrapped->newThread(
            [] { EXPECT_FALSE(LoadCPUCgroupPolicyEnabled()); });
        thread.join();
    }
}

TEST(LoadCPUCgroupPolicyTest, RejectsInvalidPolicies) {
    for (const auto* policy : {"off",
                               "cpu.idle=0",
                               "cpu.weight=0",
                               "cpu.weight=10001",
                               "cpu.weight.nice=-21",
                               "cpu.weight.nice=20",
                               "cpu.weight=1,cpu.weight.nice=10",
                               "../cpu.weight=1"}) {
        EXPECT_FALSE(InitLoadCPUCgroupPolicy(policy));
    }
}

#ifdef __linux__
std::string
Membership() {
    std::ifstream file("/proc/thread-self/cgroup");
    std::string line;
    while (std::getline(file, line)) {
        if (line.starts_with("0::/")) {
            return line;
        }
    }
    return {};
}

// Run this test alone in a disposable cgroup. Startup policy is process-wide.
TEST(LoadCPUCgroupPolicyTest, Placement) {
    const char* mode = std::getenv("MILVUS_TEST_LOAD_CPU_CGROUP_POLICY");
    if (!mode) {
        GTEST_SKIP();
    }
    const auto parent = Membership();
    ASSERT_FALSE(parent.empty());
    const bool early = std::string_view(mode) == "early-timeout";
    if (early || std::string_view(mode) == "timeout") {
        const auto root = "/sys/fs/cgroup" + parent.substr(3);
        const auto leaf = root + "/milvus-load";
        const bool reused = std::filesystem::exists(leaf);
        auto read_weight = [&] {
            std::string value;
            EXPECT_TRUE(std::ifstream(leaf + "/cpu.weight") >> value);
            return value;
        };
        const auto previous = reused ? read_weight() : std::string{};
        const auto requested = previous == "10" ? "11" : "10";
        auto controllers = [&] {
            std::ifstream file(root + "/cgroup.subtree_control");
            std::string line;
            std::getline(file, line);
            return line;
        };
        auto before = controllers();
        const int fd = open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        ASSERT_GE(fd, 0);
        auto close_fd = folly::makeGuard([fd] { close(fd); });
        std::promise<void> resume;
        std::promise<void> release_retry;
        const bool busy = !early && !reused;
        using Stage = detail::SetupStage;
        const auto stop = early ? Stage::BeforeChanges : Stage::InChild;
        auto last = std::make_shared<std::atomic<int>>(-1);
        EXPECT_FALSE(detail::EnableWithProbeGate(
            std::string("cpu.weight=") + requested,
            [last,
             stop,
             wait = resume.get_future().share(),
             retry = release_retry.get_future().share()](Stage stage) noexcept {
                last->store(static_cast<int>(stage));
                if (stage == stop) {
                    wait.wait();
                } else if (stage == Stage::RetryRemoval) {
                    retry.wait();
                }
            }));
        EXPECT_EQ(last->load(), static_cast<int>(stop));
        EXPECT_FALSE(LoadCPUCgroupPolicyEnabled());
        EXPECT_EQ(flock(fd, LOCK_EX | LOCK_NB), -1);
        EXPECT_EQ(errno, EWOULDBLOCK);
        if (early) {
            EXPECT_EQ(std::filesystem::exists(leaf), reused);
            EXPECT_EQ(controllers(), before);
        } else {
            std::string tid;
            EXPECT_TRUE(std::ifstream(leaf + "/cgroup.threads") >> tid);
            EXPECT_NE(read_weight(), requested);
        }
        // Hold the newly created child busy after the probe exits. The
        // supervisor must keep its lock across the failed rmdir and retry.
        if (busy) {
            EXPECT_TRUE(std::ofstream(leaf + "/cgroup.threads")
                        << "0" << std::flush);
        }
        resume.set_value();
        if (busy) {
            const auto limit =
                std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (last->load() != static_cast<int>(Stage::RetryRemoval) &&
                   std::chrono::steady_clock::now() < limit) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            EXPECT_EQ(last->load(), static_cast<int>(Stage::RetryRemoval));
            EXPECT_EQ(flock(fd, LOCK_EX | LOCK_NB), -1);
            EXPECT_EQ(errno, EWOULDBLOCK);
            EXPECT_TRUE(std::ofstream(root + "/cgroup.threads")
                        << "0" << std::flush);
        }
        release_retry.set_value();
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (flock(fd, LOCK_EX | LOCK_NB) != 0) {
            ASSERT_EQ(errno, EWOULDBLOCK);
            ASSERT_LT(std::chrono::steady_clock::now(), deadline);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        EXPECT_EQ(std::filesystem::exists(leaf), reused);
        EXPECT_EQ(last->load(),
                  static_cast<int>(busy ? Stage::RetryRemoval : stop));
        if (reused) {
            EXPECT_EQ(read_weight(), previous);
        }
        EXPECT_EQ(controllers(), before);
        EXPECT_FALSE(LoadCPUCgroupPolicyEnabled());
        return;
    }
    // Run pinned to a CPU excluded by the pre-existing child's cpuset.
    if (std::string_view(mode) == "affinity") {
        const auto weight =
            "/sys/fs/cgroup" + parent.substr(3) + "/milvus-load/cpu.weight";
        std::string before;
        ASSERT_TRUE(std::ifstream(weight) >> before);
        auto entered = std::make_shared<std::atomic<bool>>(false);
        EXPECT_FALSE(detail::EnableWithProbeGate(
            before == "10" ? "cpu.weight=11" : "cpu.weight=10",
            [entered](detail::SetupStage stage) {
                if (stage == detail::SetupStage::InChild) {
                    entered->store(true);
                }
            }));
        EXPECT_TRUE(entered->load());
        EXPECT_FALSE(LoadCPUCgroupPolicyEnabled());
        std::string after;
        ASSERT_TRUE(std::ifstream(weight) >> after);
        EXPECT_EQ(after, before);
        return;
    }
    if (std::string(mode) == "fallback") {
        EXPECT_FALSE(InitLoadCPUCgroupPolicy("cpu.weight=10"));
        EXPECT_FALSE(LoadCPUCgroupPolicyEnabled());
        EXPECT_FALSE(QueryLoadExecutorsEnabled());
        EXPECT_EQ(RetrieveLoadPriority(), LoadSchedulingPriority::High);
        EXPECT_EQ(Membership(), parent);
        return;
    }
    if (std::string_view(mode) == "single-worker") {
        milvus::InitCpuNum(1);
        SetHighPriorityThreadCoreCoefficient(1.0f);
        ASSERT_TRUE(InitLoadCPUCgroupPolicy("cpu.weight=10"));
        ASSERT_EQ(GetQueryReadWorkerLimit(), 1);
        // Growing field loaders submit a MIDDLE callback that joins its
        // read before returning. A bounded wait catches same-pool deadlocks.
        milvus::OpContext op;
        op.runtime_load_priority = LoadSchedulingPriority::Urgent;
        auto coordinator = ThreadPools::GetMiddleLoadExecutor(&op);
        auto nested = folly::via(coordinator.get(), [id = op.sequence_id] {
            auto reader =
                BindLoadWorker(HIGH, LoadSchedulingPriority::Urgent, id);
            EXPECT_EQ(GetLoadSequence(reader.get()), id);
            return folly::via(reader.get(), &Membership)
                .get(std::chrono::seconds(3));
        });
        EXPECT_EQ(std::move(nested).get(std::chrono::seconds(5)), parent);
        auto run = []() -> folly::coro::Task<void> {
            auto caller = std::this_thread::get_id();
            auto read = BindLoadWorker(HIGH, LoadSchedulingPriority::Urgent, 1);
            auto sync_executor = ResolveLoadExecutor(
                GetQuerySyncExecutor(), LoadSchedulingPriority::Urgent);
            auto worker = [] { return std::this_thread::get_id(); };
            auto reader = co_await folly::via(read.get(), worker).semi();
            auto second_reader =
                co_await folly::via(sync_executor.get(), worker).semi();
            EXPECT_NE(caller, reader);
            EXPECT_EQ(reader, second_reader);
            EXPECT_EQ(caller, worker());
        };
        folly::coro::blockingWait(folly::coro::co_withExecutor(
            ResolveLoadExecutor({}, LoadSchedulingPriority::Urgent), run()));
        return;
    }
    const std::string requested(mode);
    const auto sep = requested.find('=');
    ASSERT_NE(sep, std::string::npos);
    // Touch background state while the process still has its initial CPU count.
    milvus::InitCpuNum(1);
    EXPECT_GT(GetAsyncLoadThreadPoolSize(), 0);
    milvus::InitCpuNum(2);
    HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.store(1.0f);
    LOW_PRIORITY_THREAD_CORE_COEFFICIENT.store(0.5f);
    for (auto priority : {HIGH, MIDDLE, LOW}) {
        auto& pool = ThreadPools::GetExecutor(priority);
        EXPECT_EQ(folly::via(&pool, &Membership).get(), parent);
    }
    ASSERT_TRUE(InitLoadCPUCgroupPolicy(mode));
    ASSERT_TRUE(LoadCPUCgroupPolicyEnabled());
    ASSERT_TRUE(QueryLoadExecutorsEnabled());
    ASSERT_EQ(RetrieveLoadPriority(), LoadSchedulingPriority::Urgent);
    EXPECT_EQ(Membership(), parent);
    const auto child =
        parent + (parent.ends_with("/") ? "" : "/") + "milvus-load";
    // A second open file description must not be able to take ownership
    // even before any lazy workers have entered the child.
    const auto root = "/sys/fs/cgroup" + parent.substr(3);
    const int fd = open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(flock(fd, LOCK_EX | LOCK_NB), -1);
    EXPECT_EQ(errno, EWOULDBLOCK);
    close(fd);

    // This opt-in test runs in an isolated process. Fail one migration
    // with EMFILE and check the same worker retries after recovery.
    std::thread worker([&] {
        struct rlimit limit {};
        ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &limit), 0);
        auto restore_limit = folly::makeGuard(
            [limit] { EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0); });
        auto exhausted = limit;
        exhausted.rlim_cur = 0;
        ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &exhausted), 0);
        {
            EnsureLoadWorkerPlacement(LoadWorker::Background);
            ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0);
            EXPECT_EQ(Membership(), parent);
        }
        {
            EnsureLoadWorkerPlacement(LoadWorker::Background);
            EXPECT_EQ(Membership(), child);
            std::thread inherited([&] {
                EXPECT_EQ(Membership(), child);
                ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &exhausted), 0);
                detail::EnsureSamplerPlacement();
                ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0);
                EXPECT_EQ(Membership(), child);
                detail::EnsureSamplerPlacement();
                EXPECT_EQ(Membership(), parent);
            });
            inherited.join();
            {
                detail::ScopedPoolInitialization placement;
                EXPECT_EQ(Membership(), parent);
                std::thread sampler([&] { EXPECT_EQ(Membership(), parent); });
                sampler.join();
            }
            EXPECT_EQ(Membership(), child);
        }
        EnsureLoadWorkerPlacement(LoadWorker::Background);
        EXPECT_EQ(Membership(), child);
    });
    worker.join();

    const auto path = "/sys/fs/cgroup" + child.substr(3) + "/";
    std::ifstream policy(path + requested.substr(0, sep));
    std::string value;
    ASSERT_TRUE(policy >> value);
    EXPECT_EQ(value, requested.substr(sep + 1));
    std::ifstream idle(path + "cpu.idle");
    if (idle) {
        ASSERT_TRUE(idle >> value);
        EXPECT_EQ(value, requested == "cpu.idle=1" ? "1" : "0");
    }

    // A second completion must refill the window independently of the
    // first outstanding read. A failed task must stop new submissions.
    {
        ForegroundReadWindow window(LoadSchedulingPriority::Urgent);
        ASSERT_TRUE(window.Enabled());
        ASSERT_EQ(GetQueryReadWorkerLimit(), 2);
        ASSERT_TRUE(folly::coro::blockingWait(window.Acquire()));
        ASSERT_TRUE(folly::coro::blockingWait(window.Acquire()));
        auto first = window.TakePermit().Start();
        auto refill = std::async(std::launch::async, [&] {
            return folly::coro::blockingWait(window.Acquire());
        });
        EXPECT_EQ(refill.wait_for(std::chrono::milliseconds(10)),
                  std::future_status::timeout);
        { auto second = window.TakePermit().Start(); }
        EXPECT_TRUE(refill.get());
        try {
            auto failed = window.TakePermit().Start();
            throw std::bad_alloc();
        } catch (const std::bad_alloc&) {
        }
        EXPECT_FALSE(folly::coro::blockingWait(window.Acquire()));
    }
    {
        ForegroundReadWindow window(LoadSchedulingPriority::Urgent);
        auto token = window.AdmissionToken({});
        ASSERT_TRUE(folly::coro::blockingWait(window.Acquire()));
        ASSERT_TRUE(folly::coro::blockingWait(window.Acquire()));
        auto first = window.TakePermit().Start();
        struct Reject final : folly::Executor {
            void
            add(folly::Func) override {
                throw std::bad_alloc();
            }
        } reject;
        auto result =
            folly::via(&reject, [permit = window.TakePermit()]() mutable {
                auto running = std::move(permit).Start();
                ADD_FAILURE() << "rejected callback ran";
            });
        ASSERT_TRUE(result.isReady());
        // Check before consuming the exceptional future. Otherwise the
        // producer could stall on the next refill and never reach drain.
        EXPECT_TRUE(token.isCancellationRequested());
        if (window.Failed()) {
            EXPECT_FALSE(folly::coro::blockingWait(window.Acquire()));
        }
        EXPECT_THROW(std::move(result).get(), std::bad_alloc);
    }
    const auto extra = GetAsyncLoadWorkerLimit() - GetAsyncLoadThreadPoolSize();
    const auto cpus = static_cast<size_t>(std::max(1, milvus::CPU_NUM));
    EXPECT_EQ(extra, cpus);
    // QSLOAD must match HIGH even when HIGH was created before activation.
    auto check_workers = [](size_t readers) {
        EXPECT_EQ(ThreadPools::GetExecutor(HIGH).numThreads(), readers);
        EXPECT_EQ(GetQueryReadWorkerLimit(), readers);
        EXPECT_EQ(ThreadPools::GetLoadExecutorWorkers(),
                  2 * readers + ThreadPools::GetExecutor(LOW).numThreads());
    };
    check_workers(2);
    ASSERT_EQ(ThreadPools::GetExecutor(LOW).numThreads(), 1);
    EXPECT_EQ(EntryStreamMaxTransientBytes(4096, 1024), 2048);
    ThreadPools::ResizeThreadPool(HIGH, 2.0f);
    check_workers(4);
    EXPECT_EQ(EntryStreamMaxTransientBytes(4096, 1024), 4096);
    SetAsyncLoadThreadPoolSize(2);
    EXPECT_EQ(GetAsyncLoadWorkerLimit(), 2 + extra);
    auto high = ResolveLoadExecutor({}, LoadSchedulingPriority::High);
    auto urgent = ResolveLoadExecutor(high.copy(), RetrieveLoadPriority());
    auto low = ResolveLoadExecutor(urgent.copy(), LoadSchedulingPriority::Low);
    EXPECT_EQ(folly::via(high.get(), &Membership).get(), child);
    const auto nice = getpriority(PRIO_PROCESS, 0);
    auto query_nice = folly::via(high.get(), [&] {
        return folly::via(urgent.get(),
                          [] { return getpriority(PRIO_PROCESS, 0); });
    });
    EXPECT_EQ(std::move(query_nice).get(), nice);
    EXPECT_EQ(folly::via(urgent.get(), &Membership).get(), parent);
    auto worker_name = [] {
        std::ifstream comm("/proc/thread-self/comm");
        std::string name;
        std::getline(comm, name);
        return name;
    };
    // A saturated QSLOAD queues subsequent reads, but must not hold
    // QALOAD continuations. A released worker can drain the pending reads.
    {
        auto sync_executor = ResolveLoadExecutor(
            GetQuerySyncExecutor(), LoadSchedulingPriority::Urgent);
        std::promise<void> release, release_one;
        auto first_released = release_one.get_future().share();
        bool first_done = false;
        auto released = release.get_future().share();
        std::vector<std::promise<void>> started(GetQueryReadWorkerLimit());
        std::vector<folly::Future<folly::Unit>> blocked;
        blocked.reserve(started.size());
        auto unblock = folly::makeGuard([&] {
            if (!first_done)
                release_one.set_value();
            release.set_value();
            for (auto& task : blocked) task.wait();
        });
        for (auto& ready : started) {
            blocked.push_back(
                folly::via(sync_executor.get(), [&, signal = &ready] {
                    EXPECT_EQ(Membership(), parent);
                    EXPECT_TRUE(worker_name().starts_with("SEGC_QSLOAD_"));
                    signal->set_value();
                    (signal == &started.front() ? first_released : released)
                        .wait();
                }));
        }
        for (auto& ready : started) {
            ASSERT_EQ(ready.get_future().wait_for(std::chrono::seconds(3)),
                      std::future_status::ready);
        }
        auto field = folly::via(urgent.get(), &Membership);
        ASSERT_TRUE(field.wait(std::chrono::seconds(3)).isReady());
        EXPECT_EQ(std::move(field).get(), parent);

        // Free one worker only, so completion order reflects dequeue order.
        auto order = std::make_shared<std::atomic<int>>(0);
        auto submit = [&](uint64_t sequence) {
            auto exec = ResolveLoadExecutor(GetQuerySyncExecutor(),
                                            LoadSchedulingPriority::Urgent,
                                            sequence);
            return folly::via(exec.get(),
                              [order] { return order->fetch_add(1); });
        };
        auto newer = submit(20);
        auto older = submit(10);
        // The oldest read was submitted last. It must precede both newer reads.
        auto reader = BindLoadWorker(HIGH, LoadSchedulingPriority::Urgent, 5);
        auto read =
            folly::via(reader.get(), [order] { return order->fetch_add(1); });
        EXPECT_FALSE(read.isReady());
        release_one.set_value();
        first_done = true;
        ASSERT_TRUE(read.wait(std::chrono::seconds(3)).isReady());
        EXPECT_EQ(std::move(read).get(), 0);
        ASSERT_TRUE(older.wait(std::chrono::seconds(3)).isReady());
        ASSERT_TRUE(newer.wait(std::chrono::seconds(3)).isReady());
        EXPECT_EQ(std::move(older).get(), 1);
        EXPECT_EQ(std::move(newer).get(), 2);
    }
    ThreadPools::ResizeThreadPool(HIGH, 1.0f);
    check_workers(2);
    EXPECT_TRUE(folly::via(urgent.get(), worker_name)
                    .get()
                    .starts_with("SEGC_QALOAD_"));
    EXPECT_TRUE(
        folly::via(low.get(), worker_name).get().starts_with("SEGC_ALOAD_"));
    EXPECT_EQ(folly::via(low.get(), &Membership).get(), child);
    for (auto priority : {HIGH, MIDDLE, LOW}) {
        auto& pool = ThreadPools::GetExecutor(priority);
        EXPECT_EQ(folly::via(&pool, &Membership).get(), child);
        auto bound =
            BindLoadWorker(priority, LoadSchedulingPriority::Urgent, 12);
        EXPECT_EQ(folly::via(bound.get(), &Membership).get(), parent);
        EXPECT_TRUE(folly::via(bound.get(), worker_name)
                        .get()
                        .starts_with("SEGC_QSLOAD_"));
        EXPECT_EQ(
            folly::via(bound.get(), [] { return getpriority(PRIO_PROCESS, 0); })
                .get(),
            nice);
        auto routed = ResolveLoadExecutor(folly::getKeepAliveToken(&pool),
                                          LoadSchedulingPriority::Urgent);
        EXPECT_TRUE(folly::via(routed.get(), worker_name)
                        .get()
                        .starts_with(priority == MIDDLE ? "MIDD_SEGC_POOL"
                                                        : "SEGC_QSLOAD_"));
        EXPECT_EQ(folly::via(&pool, &Membership).get(), child);
    }
    // Check the worker after the callable returns, when per-task placement
    // would have moved it back to the parent.
    struct AfterTask final : folly::ThreadPoolExecutor::TaskObserver {
        std::promise<std::string> group;
        std::atomic_flag observed{};
        void
        taskProcessed(
            const folly::ThreadPoolExecutor::ProcessedTaskInfo&) noexcept
            override {
            if (!observed.test_and_set()) {
                group.set_value(Membership());
            }
        }
    };
    auto observer = std::make_unique<AfterTask>();
    auto observed = observer->group.get_future();
    auto& background = ThreadPools::GetExecutor(LOW);
    background.addTaskObserver(std::move(observer));
    folly::via(&background, [] {}).get();
    ASSERT_EQ(observed.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_EQ(observed.get(), child);
    auto& io = LocalFileIOPool::GetInstance();
    folly::via(high.get(), [&] { io.Configure(1); }).get();
    EXPECT_EQ(folly::via(io.GetExecutor(), &Membership).get(), parent);
    io.Configure(0);
}
#endif
}  // namespace
}  // namespace milvus::storage
