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

#pragma once

#include <cstdint>
#include <array>
#include <memory>
#include <utility>
#include "folly/executors/CPUThreadPoolExecutor.h"

#include "folly/Executor.h"
#include "storage/LoadPriority.h"
#include "storage/ThreadPools.h"
#include "storage/LoadCPUCgroupPolicy.h"

namespace milvus {
struct OpContext;
}  // namespace milvus

namespace milvus::storage {

// Startup-only selection for subsequently created pools; existing pools never change.
// Configure before creating load pools. Admission scheduling is unaffected.
void
SetLoadSequenceQueueEnabled(bool enabled);

// A separate queue using the startup-selected implementation. The caller owns its
// worker factory, sizing, metrics and lifetime (MIDDLE keeps its existing setup).
[[nodiscard]] std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadPriorityExecutor(std::pair<size_t, size_t> threads,
                         std::shared_ptr<folly::ThreadFactory> thread_factory,
                         uint8_t default_num_priorities = 2,
                         LoadWorker role = LoadWorker::Foreground);

// HIGH and LOW retain their FIFO queues.
[[nodiscard]] std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadFIFOExecutor(std::pair<size_t, size_t> threads,
                     std::shared_ptr<folly::ThreadFactory> thread_factory);

// Route urgent reads to QSLOAD before submission. Other reads use the
// requested storage pool without any per-task cgroup transitions.
[[nodiscard]] folly::Executor::KeepAlive<>
BindLoadWorker(ThreadPoolPriority fallback,
               LoadSchedulingPriority priority,
               uint64_t sequence_id,
               size_t* concurrency = nullptr);

// For fixed-size pools from MakeLoadPriorityExecutor({n, n}, ...).
// Callers serialize resizes and handle disabling the pool separately.
void
ResizeFixedLoadExecutor(folly::CPUThreadPoolExecutor& executor, size_t count);

// Requires an executor returned by MakeLoadPriorityExecutor; default queues ignore weights.
void
SetLoadPriorityExecutorWeights(folly::CPUThreadPoolExecutor& executor,
                               std::array<size_t, 3> weights);

// Sets CPU task-count and admission request-count weights in URGENT/HIGH/LOW
// order without creating the pool. Both schedulers reset their quota rounds.
// Non-positive values restore 32:8:1. Existing queues start a fresh quota round.
void
SetLoadSchedulingWeights(int urgent, int high, int low);

// Scheduling snapshot for work handed off to an I/O thread. Sequence 0
// follows all numbered requests within the same priority.
struct LoadOrder {
    LoadSchedulingPriority priority{LoadSchedulingPriority::High};
    uint64_t sequence{0};
};

// Returns a snapshot of the scheduling weights in Urgent, High, Low order.
[[nodiscard]] std::array<size_t, 3>
GetLoadSchedulingWeights();

// Reads the immutable sequence bound to a coroutine's current executor; 0 if absent.
[[nodiscard]] uint64_t
GetLoadSequence(const folly::Executor* executor) noexcept;

// Preserve an executor's Urgent binding across two-class reader calls.
// Otherwise prefer the operation's priority to the configured fallback.
// Use ResolveLoadExecutor's typed overload to demote a bound Urgent task.
[[nodiscard]] LoadSchedulingPriority
ResolveLoadSchedulingPriority(const folly::Executor* executor,
                              LoadSchedulingPriority fallback) noexcept;

[[nodiscard]] LoadSchedulingPriority
ResolveLoadSchedulingPriority(const folly::Executor* executor,
                              milvus::proto::common::LoadPriority fallback,
                              const OpContext* ctx = nullptr) noexcept;

// Binds priority and sequence_id to every submission/resumption. The default pool
// uses configured URGENT:HIGH:LOW task quotas (default 32:8:1), skipping empty classes.
// Within a class: sequence_id, then FIFO; 0 follows numbered loads.
// Custom executors keep their own queue discipline but retain the bound sequence.
// An already bound executor retains its sequence when sequence_id is omitted.
// Quotas count task reservations, not CPU time; running tasks are not preempted.
// An empty executor selects the default Async Load pool.
[[nodiscard]] folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    LoadSchedulingPriority priority,
                    uint64_t sequence_id = 0);

// Existing wire priorities map to High/Low.
[[nodiscard]] folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    milvus::proto::common::LoadPriority load_priority,
                    uint64_t sequence_id = 0);

// Bind the operation's priority and sequence. An unset priority uses the
// caller's configuration without changing the shared operation context.
[[nodiscard]] folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    const OpContext* ctx,
                    milvus::proto::common::LoadPriority configured_priority =
                        milvus::proto::common::LoadPriority::HIGH);

}  // namespace milvus::storage
