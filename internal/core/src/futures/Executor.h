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

#pragma once

#include <memory>
#include <folly/Executor.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/task_queue/PriorityLifoSemMPMCQueue.h>
#include <folly/system/HardwareConcurrency.h>

namespace milvus::futures {

namespace ExecutePriority {
// Folly priorities are relative to MID_PRI, not queue indices.
inline constexpr auto LOW = folly::Executor::LO_PRI;
inline constexpr auto NORMAL = folly::Executor::MID_PRI;
inline constexpr auto HIGH = folly::Executor::HI_PRI;
}  // namespace ExecutePriority

folly::CPUThreadPoolExecutor*
getGlobalCPUExecutor();

folly::CPUThreadPoolExecutor*
getSearchCPUExecutor();

// Search child work runs separately from SEARCH and storage load pools.
folly::CPUThreadPoolExecutor*
getSearchFanoutCPUExecutor();

// Create the pool if needed, then resize it using CPU_NUM * coefficient.
void
setSearchFanoutThreadCoreCoefficient(float coefficient);

folly::CPUThreadPoolExecutor*
getLoadCPUExecutor();

// Optional segment prewarming must not occupy the foreground load workers.
folly::CPUThreadPoolExecutor*
getPrewarmCPUExecutor();

// Create the prewarm pool if needed, clamp thread_num to [1, max(1, CPU_NUM)],
// resize the pool, update its Prometheus gauge, and return the effective count.
int
setPrewarmThreadNum(int thread_num);

folly::CPUThreadPoolExecutor*
getJsonStatsBuildExecutor();

};  // namespace milvus::futures
