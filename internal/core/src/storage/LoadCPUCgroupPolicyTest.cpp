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
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <thread>
#include <folly/ScopeGuard.h>
#include <cstdlib>
#include <fstream>
#include <future>
#include <string>
#include <gtest/gtest.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include "storage/LoadSequence.h"
#include "storage/FileWriter.h"
#include "storage/ThreadPool.h"

namespace milvus::storage {
namespace {
TEST(LoadCPUCgroupPolicyTest, DisabledPreservesWorkerNames) {
    auto factory = std::make_shared<folly::NamedThreadFactory>("cgroup");
    for (auto role : {LoadWorker::Shared, LoadWorker::Foreground}) {
        auto wrapped = WithLoadCPUCgroupPolicy(factory, role);
        EXPECT_EQ(wrapped->getNamePrefix(), factory->getNamePrefix());
        auto thread = wrapped->newThread([] {
            ScopedLoadTask task;
            EXPECT_FALSE(LoadCPUCgroupPolicyEnabled());
        });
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
        EXPECT_EQ(Membership(), parent);
        return;
    }
    const std::string requested(mode);
    const auto sep = requested.find('=');
    ASSERT_NE(sep, std::string::npos);
    ThreadPool pool(1, "cgroup", true);
    EXPECT_EQ(pool.Submit(Membership).get(), parent);
    ASSERT_TRUE(InitLoadCPUCgroupPolicy(mode));
    ASSERT_TRUE(LoadCPUCgroupPolicyEnabled());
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
    auto factory = WithLoadCPUCgroupPolicy(
        std::make_shared<folly::NamedThreadFactory>("cgroup_retry"),
        LoadWorker::Shared);
    auto worker = factory->newThread([&] {
        struct rlimit limit {};
        ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &limit), 0);
        auto restore_limit = folly::makeGuard(
            [limit] { EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0); });
        auto exhausted = limit;
        exhausted.rlim_cur = 0;
        ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &exhausted), 0);
        {
            ScopedLoadTask failed;
            ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0);
            EXPECT_EQ(Membership(), parent);
        }
        {
            ScopedLoadTask retry;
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
            // A writer born in this task inherits the child. Force its
            // initial move to fail and verify the first callback retries.
            FileWriteWorkerPool writer;
            ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &exhausted), 0);
            writer.SetWorker(1);
            std::promise<void> restored;
            ASSERT_TRUE(writer.AddTask([&] {
                EXPECT_EQ(setrlimit(RLIMIT_NOFILE, &limit), 0);
                EXPECT_EQ(Membership(), child);
                restored.set_value();
            }));
            restored.get_future().get();
            std::promise<std::string> write_result;
            ASSERT_TRUE(
                writer.AddTask([&] { write_result.set_value(Membership()); }));
            EXPECT_EQ(write_result.get_future().get(), parent);
            writer.SetWorker(0);
        }
        EXPECT_EQ(Membership(), parent);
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

    EXPECT_EQ(pool.Submit(Membership).get(), child);
    {
        OpContext ctx;
        ctx.runtime_load_priority = LoadSchedulingPriority::Urgent;
        ScopedLoadSequence sequence(&ctx, &pool);
        EXPECT_EQ(pool.Submit(Membership).get(), parent);
    }
    EXPECT_EQ(pool.Submit(Membership).get(), child);
    FileWriteWorkerPool writer;
    pool.Submit([&] { writer.SetWorker(1); }).get();
    std::promise<std::string> result;
    ASSERT_TRUE(writer.AddTask([&] { result.set_value(Membership()); }));
    EXPECT_EQ(result.get_future().get(), parent);
    writer.SetWorker(0);
}
#endif
}  // namespace
}  // namespace milvus::storage
