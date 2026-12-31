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

#include "storage/StorageThreadFactory.h"

#ifdef __linux__
#include <sys/resource.h>
#include <chrono>
#include <future>
#include <gtest/gtest.h>

namespace milvus::storage {

TEST(StorageThreadFactoryTest, LowSubmitterCanCreateAndGrowHigherPriorityPool) {
    const int initial = getpriority(PRIO_PROCESS, 0);
    if (initial > 10) {
        GTEST_SKIP() << "Process cannot lower nice to 10 without privileges";
    }
    StorageWorkerCreator();
    std::thread submitter([] {
        ASSERT_EQ(setpriority(PRIO_PROCESS, 0, 19), 0);
        EXPECT_EQ(getpriority(PRIO_PROCESS, 0), 19);
        folly::CPUThreadPoolExecutor pool(
            std::pair<size_t, size_t>{1, 1},
            MakeStorageThreadFactory("test_high"));
        std::promise<int> first;
        std::promise<int> second;
        std::promise<void> release;
        auto unblock = release.get_future();
        pool.add([&] {
            first.set_value(getpriority(PRIO_PROCESS, 0));
            unblock.wait();
        });
        EXPECT_EQ(first.get_future().get(), 10);
        pool.setNumThreads(2);
        pool.add([&] { second.set_value(getpriority(PRIO_PROCESS, 0)); });
        auto result = second.get_future();
        EXPECT_EQ(result.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        release.set_value();
        pool.join();
        EXPECT_EQ(result.get(), 10);
        EXPECT_EQ(getpriority(PRIO_PROCESS, 0), 19);
    });
    submitter.join();
    EXPECT_EQ(getpriority(PRIO_PROCESS, 0), initial);
}

}  // namespace milvus::storage
#endif
