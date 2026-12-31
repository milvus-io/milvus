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

#include "storage/AsyncLoadExecutor.h"
#include "storage/LoadCPUCgroupPolicy.h"
#include "log/Log.h"

#include <algorithm>
#include <atomic>
#include <exception>
#include <mutex>
#include <optional>
#include "common/EasyAssert.h"
#include "folly/executors/thread_factory/NamedThreadFactory.h"
#include "folly/executors/thread_factory/PriorityThreadFactory.h"
#include "storage/LoadScheduling.h"
#include "storage/ThreadPools.h"

namespace milvus::storage {
namespace {

// Linux nice is per-thread; other platforms may apply it process-wide.
std::shared_ptr<folly::ThreadFactory>
MakeAsyncLoadThreadFactory() {
    auto factory = std::make_shared<folly::NamedThreadFactory>("SEGC_ALOAD_");
#ifdef __linux__
    return std::make_shared<folly::PriorityThreadFactory>(std::move(factory),
                                                          /* nice */ 19);
#else
    return factory;
#endif
}

std::atomic<bool> query_pools_ready{false};

// Keeps configuration lazy and serializes resizes separately from executor
// acquisition, so a finishing worker can acquire a keep-alive during shrink.
struct DefaultExecutorState {
    std::mutex configure_mutex;
    std::mutex executor_mutex;
    int initial_threads = 2 * std::max(1, milvus::CPU_NUM);
    std::unique_ptr<folly::CPUThreadPoolExecutor> executor;
    std::unique_ptr<folly::CPUThreadPoolExecutor> query_load;
    // Immutable once the query pools are published.
    size_t query_threads = 0;
    std::unique_ptr<folly::CPUThreadPoolExecutor> query_sync;
    // Pools are never replaced. Rebinding does not need the resize lock.
    std::atomic<folly::Executor*> background_id{nullptr};
    std::optional<std::array<size_t, 3>> latest_weights;
};

DefaultExecutorState&
GetDefaultExecutorState() {
    static DefaultExecutorState state;
    return state;
}

}  // namespace

// Returns the process-wide executor shared by async-load operations.
[[nodiscard]] folly::Executor::KeepAlive<>
GetDefaultAsyncLoadExecutor() {
    // The pool is never replaced. Static initialization synchronizes its first
    // publication without taking the configuration lock on every load window.
    static auto& executor = []() -> folly::CPUThreadPoolExecutor& {
        auto& state = GetDefaultExecutorState();
        std::lock_guard lock(state.executor_mutex);
        // Preserve Folly's size-only constructor policy for the minimum workers.
        state.executor = MakeLoadPriorityExecutor(
            {static_cast<size_t>(state.initial_threads),
             FLAGS_dynamic_cputhreadpoolexecutor
                 ? 0
                 : static_cast<size_t>(state.initial_threads)},
            MakeAsyncLoadThreadFactory(),
            2,
            LoadWorker::Background);
        state.background_id.store(state.executor.get(),
                                  std::memory_order_release);
        return *state.executor;
    }();
    return folly::getKeepAliveToken(&executor);
}

folly::Executor::KeepAlive<>
SelectAsyncLoadExecutor(folly::Executor::KeepAlive<> executor,
                        bool is_query_load) {
    if (!QueryLoadExecutorsEnabled()) {
        return executor ? std::move(executor) : GetDefaultAsyncLoadExecutor();
    }
    auto& state = GetDefaultExecutorState();
    if (!is_query_load) {
        if (executor && executor.get() != state.query_load.get()) {
            return executor;
        }
        return GetDefaultAsyncLoadExecutor();
    }
    if (executor &&
        executor.get() != state.background_id.load(std::memory_order_acquire)) {
        return executor;
    }
    return folly::getKeepAliveToken(state.query_load.get());
}

bool
QueryLoadExecutorsEnabled() noexcept {
    return query_pools_ready.load(std::memory_order_acquire);
}

LoadSchedulingPriority
RetrieveLoadPriority() noexcept {
    return QueryLoadExecutorsEnabled() ? LoadSchedulingPriority::Urgent
                                       : LoadSchedulingPriority::High;
}

void
InitializeQueryLoadExecutors() {
    InitializeQueryLoadExecutors([] { return true; });
}

bool
InitializeQueryLoadExecutors(folly::FunctionRef<bool()> commit) {
    if (QueryLoadExecutorsEnabled()) {
        return commit();
    }
    // Create fixed workers here on the startup thread. A lazy worker
    // spawned by a background submitter would inherit its Linux nice.
    auto& state = GetDefaultExecutorState();
    // A colocated component can touch the background state before InitCpuNum.
    const auto query_threads =
        static_cast<size_t>(std::max(1, milvus::CPU_NUM));
    // Urgent leaf reads used HIGH before the split. The separate pool
    // keeps that concurrency, independent of the MIDDLE coordinators.
    const auto sync_threads = ThreadPools::GetHighWorkerLimit();
    auto query = MakeLoadPriorityExecutor(
        {query_threads, query_threads},
        std::make_shared<folly::NamedThreadFactory>("SEGC_QALOAD_"));
    // Preserve sequence ordering for foreground reads, and FIFO when disabled.
    auto sync = MakeLoadPriorityExecutor(
        {sync_threads, sync_threads},
        std::make_shared<folly::NamedThreadFactory>("SEGC_QSLOAD_"),
        1);
    // Construction and destruction can block. Synchronize only the
    // final weight update and publication with background pool changes.
    std::lock_guard lock(state.executor_mutex);
    if (state.latest_weights) {
        SetLoadPriorityExecutorWeights(*query, *state.latest_weights);
    }
    if (!commit()) {
        return false;
    }
    if (state.query_load) {
        return true;
    }
    state.query_threads = query_threads;
    state.query_sync = std::move(sync);
    state.query_load = std::move(query);
    query_pools_ready.store(true, std::memory_order_release);
    return true;
}

folly::Executor::KeepAlive<>
GetQuerySyncExecutor() {
    return folly::getKeepAliveToken(GetDefaultExecutorState().query_sync.get());
}

size_t
GetQueryReadWorkerLimit() {
    return QueryLoadExecutorsEnabled()
               ? GetDefaultExecutorState().query_sync->numThreads()
               : 0;
}

void
ResizeQueryReadWorkers(size_t threads) {
    // ThreadPools serializes this with HIGH resizes. Do not hold the
    // executor state mutex while waiting for a worker to finish.
    ResizeFixedLoadExecutor(*GetDefaultExecutorState().query_sync, threads);
}

size_t
GetAsyncLoadWorkerLimit() {
    const auto background = static_cast<size_t>(GetAsyncLoadThreadPoolSize());
    const auto& state = GetDefaultExecutorState();
    return background + (QueryLoadExecutorsEnabled() ? state.query_threads : 0);
}

void
SetAsyncLoadExecutorWeights(std::array<size_t, 3> weights) {
    auto& state = GetDefaultExecutorState();
    std::lock_guard lock(state.executor_mutex);
    state.latest_weights = weights;
    if (state.executor) {
        SetLoadPriorityExecutorWeights(*state.executor, weights);
    }
    if (state.query_load) {
        SetLoadPriorityExecutorWeights(*state.query_load, weights);
    }
}

void
SetAsyncLoadThreadPoolSize(const int threads) {
    if (threads <= 0) {
        ThrowInfo(ErrorCode::ConfigInvalid,
                  "Async load thread pool size must be positive, got {}",
                  threads);
    }
    auto& state = GetDefaultExecutorState();
    std::lock_guard configure_lock(state.configure_mutex);
    folly::CPUThreadPoolExecutor* executor;
    {
        std::lock_guard executor_lock(state.executor_mutex);
        if (!state.executor) {
            state.initial_threads = threads;
            return;
        }
        executor = state.executor.get();
    }
    const auto previous = executor->numThreads();
    if (previous == static_cast<size_t>(threads)) {
        return;
    }
    try {
        executor->setNumThreads(threads);
    } catch (...) {
        const auto resize_error = std::current_exception();
        try {
            executor->setNumThreads(previous);
        } catch (const std::exception& rollback_error) {
            LOG_ERROR("Failed to restore async load worker count to {}: {}",
                      previous,
                      rollback_error.what());
        }
        std::rethrow_exception(resize_error);
    }
}

int
GetAsyncLoadThreadPoolSize() {
    auto& state = GetDefaultExecutorState();
    std::lock_guard lock(state.executor_mutex);
    return state.executor ? static_cast<int>(state.executor->numThreads())
                          : state.initial_threads;
}

}  // namespace milvus::storage
