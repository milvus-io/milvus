// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <atomic>
#include <chrono>
#include "Executor.h"
#include "common/Common.h"
#include "monitor/Monitor.h"

namespace milvus::futures {

const int kNumPriority = 3;

namespace {
std::atomic<folly::CPUThreadPoolExecutor*> requery_executor{nullptr};
}

folly::CPUThreadPoolExecutor*
getRequeryCPUExecutor() {
    return requery_executor.load(std::memory_order_acquire);
}

void
initRequeryCPUExecutor(int thread_num) {
    // Construct only when enabled; regular requests never initialize this pool.
    static folly::CPUThreadPoolExecutor executor(
        thread_num,
        folly::CPUThreadPoolExecutor::makeDefaultPriorityQueue(1),
        std::make_shared<folly::NamedThreadFactory>("MILVUS_REQUERY_"));
    requery_executor.store(&executor, std::memory_order_release);
}

folly::CPUThreadPoolExecutor*
getSearchCPUExecutor() {
    auto thread_num = std::thread::hardware_concurrency();
    static folly::CPUThreadPoolExecutor executor(
        thread_num,
        folly::CPUThreadPoolExecutor::makeDefaultPriorityQueue(kNumPriority),
        std::make_shared<folly::NamedThreadFactory>("MILVUS_SEARCH_"));
    return &executor;
}

folly::CPUThreadPoolExecutor*
getLoadCPUExecutor() {
    auto thread_num = std::thread::hardware_concurrency();
    static folly::CPUThreadPoolExecutor executor(
        thread_num,
        folly::CPUThreadPoolExecutor::makeDefaultPriorityQueue(kNumPriority),
        std::make_shared<folly::NamedThreadFactory>("MILVUS_LOAD_"));
    return &executor;
}

folly::CPUThreadPoolExecutor*
getGlobalCPUExecutor() {
    return getSearchCPUExecutor();
}

};  // namespace milvus::futures