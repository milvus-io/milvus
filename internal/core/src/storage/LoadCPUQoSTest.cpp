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

#include "storage/LoadCPUQoS.h"
#include "storage/storage_c.h"
#include <cstdlib>
#include <fstream>
#include <string>
#include <gtest/gtest.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include "storage/LoadScheduling.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"
#include <folly/futures/Future.h>

namespace milvus::storage {
namespace {
TEST(LoadCPUQoSTest, DisabledPreservesFactory) {
    auto factory = std::make_shared<folly::NamedThreadFactory>("qos");
    EXPECT_EQ(WithLoadCPUQoS(factory, true), factory);
    EXPECT_EQ(WithLoadCPUQoS(factory, false), factory);
}

TEST(LoadCPUQoSTest, RejectsInvalidPolicies) {
    for (const auto* policy : {"off",
                               "cpu.idle=0",
                               "cpu.weight=0",
                               "cpu.weight=10001",
                               "cpu.weight.nice=-21",
                               "cpu.weight.nice=20",
                               "cpu.weight=1,cpu.weight.nice=10",
                               "../cpu.weight=1"}) {
        EXPECT_FALSE(InitLoadCPUQoS(policy));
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
TEST(LoadCPUQoSTest, Placement) {
    const char* mode = std::getenv("MILVUS_TEST_LOAD_CPU_QOS");
    if (!mode) {
        GTEST_SKIP();
    }
    const auto parent = Membership();
    ASSERT_FALSE(parent.empty());
    if (std::string(mode) == "fallback") {
        EXPECT_FALSE(InitLoadCPUQoS("cpu.weight=10"));
        EXPECT_FALSE(LoadCPUQoSEnabled());
        EXPECT_EQ(Membership(), parent);
        return;
    }
    const std::string requested(mode);
    const auto sep = requested.find('=');
    ASSERT_NE(sep, std::string::npos);
    ASSERT_TRUE(InitLoadCPUQoS(mode));
    ASSERT_TRUE(LoadCPUQoSEnabled());
    EXPECT_EQ(Membership(), parent);
    const auto child =
        parent + (parent.ends_with("/") ? "" : "/") + "milvus-load";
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

    auto high = ResolveLoadExecutor({}, LoadSchedulingPriority::High);
    auto urgent =
        ResolveLoadExecutor(high.copy(), LoadSchedulingPriority::Urgent);
    auto low = ResolveLoadExecutor(urgent.copy(), LoadSchedulingPriority::Low);
    EXPECT_EQ(folly::via(high.get(), &Membership).get(), child);
    EXPECT_EQ(folly::via(urgent.get(), &Membership).get(), parent);
    auto worker_name = [] {
        std::ifstream comm("/proc/thread-self/comm");
        std::string name;
        std::getline(comm, name);
        return name;
    };
    EXPECT_TRUE(folly::via(urgent.get(), worker_name)
                    .get()
                    .starts_with("SEGC_QALOAD_"));
    EXPECT_TRUE(
        folly::via(low.get(), worker_name).get().starts_with("SEGC_ALOAD_"));
    EXPECT_EQ(folly::via(low.get(), &Membership).get(), child);
    for (auto priority : {HIGH, MIDDLE, LOW}) {
        auto& pool = ThreadPools::GetExecutor(priority);
        EXPECT_EQ(folly::via(&pool, &Membership).get(), child);
        auto bound = ResolveLoadExecutor(folly::getKeepAliveToken(&pool),
                                         LoadSchedulingPriority::Urgent);
        EXPECT_EQ(folly::via(bound.get(), &Membership).get(), parent);
        EXPECT_EQ(folly::via(&pool, &Membership).get(), child);
    }
    auto& io = LocalFileIOPool::GetInstance();
    folly::via(high.get(), [&] { io.Configure(1); }).get();
    EXPECT_EQ(folly::via(io.GetExecutor(), &Membership).get(), parent);
    io.Configure(0);
}
#endif
}  // namespace
}  // namespace milvus::storage
