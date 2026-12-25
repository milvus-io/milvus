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

#include "storage/LocalFileIOPool.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/LoadScheduling.h"
#include "folly/coro/WithCancellation.h"

#include <algorithm>
#include <exception>
#include <utility>

#include "folly/executors/thread_factory/NamedThreadFactory.h"
#include "log/Log.h"

namespace milvus::storage {

namespace {
enum class FileTask { BlockingIO, WriteBatch };

folly::coro::Task<void>
RunOnFileWorker(folly::coro::Task<void> operation,
                LoadOrder order,
                FileTask kind) {
    auto worker = LocalFileIOPool::GetInstance().GetExecutor();
    if (!worker)
        worker = GetDefaultAsyncLoadExecutor();
    // Writes check cancellation on the worker before touching the file.
    // Blocking callbacks include cleanup and must run even after cancellation.
    // GCC 12 can release the token twice with co_await inside a ternary.
    folly::CancellationToken token;
    if (kind == FileTask::WriteBatch)
        token = co_await folly::coro::co_current_cancellation_token;
    if (kind == FileTask::WriteBatch &&
        IsCurrentLoadExecutor(
            co_await folly::coro::co_current_executor, worker, order)) {
        co_await folly::coro::co_withCancellation(token, std::move(operation));
        co_return;
    }
    co_await folly::coro::co_withCancellation(
        token,
        folly::coro::co_withExecutor(
            ResolveLoadExecutor(
                std::move(worker), order.priority, order.sequence),
            std::move(operation)));
}

folly::coro::Task<void>
InvokeFileCallback(std::function<void()> operation) {
    operation();
    co_return;
}
}  // namespace

folly::coro::Task<void>
RunLocalFileIOAsync(std::function<void()> operation,
                    proto::common::LoadPriority priority) {
    co_await RunOnFileWorker(
        InvokeFileCallback(std::move(operation)),
        GetLoadOrder(
            co_await folly::coro::co_current_executor, nullptr, priority),
        FileTask::BlockingIO);
}

folly::Executor::KeepAlive<>
GetLocalFileWriteExecutor(AsyncFileIO::Backend backend) {
    if (AsyncFileIO::GetInstance(backend).UsingIoUring()) {
        return {};
    }
    return LocalFileIOPool::GetInstance().GetExecutor();
}

folly::coro::Task<void>
RunLocalFileWriteAsync(folly::coro::Task<void> operation,
                       LoadOrder order,
                       AsyncFileIO::Backend backend) {
    if (AsyncFileIO::GetInstance(backend).UsingIoUring()) {
        return operation;
    }
    return RunOnFileWorker(std::move(operation), order, FileTask::WriteBatch);
}

folly::coro::Task<void>
RunLocalFileWriteAsync(std::function<void()> operation,
                       LoadOrder order,
                       AsyncFileIO::Backend backend) {
    auto task = InvokeFileCallback(std::move(operation));
    if (AsyncFileIO::GetInstance(backend).UsingIoUring()) {
        return task;
    }
    return RunOnFileWorker(std::move(task), order, FileTask::BlockingIO);
}

LocalFileIOPool&
LocalFileIOPool::GetInstance() {
    static LocalFileIOPool instance;
    return instance;
}

void
LocalFileIOPool::Configure(const int worker_count) {
    // Blocking file operations can use more workers than available CPUs.
    constexpr int kMaxWorkers = 1024;
    const int effective_worker_count = std::clamp(worker_count, 0, kMaxWorkers);
    if (effective_worker_count != worker_count) {
        LOG_WARN("Local file I/O worker count {} out of range, using {}",
                 worker_count,
                 effective_worker_count);
    }
    std::lock_guard configure_lock(configure_mutex_);

    std::shared_ptr<Executor> executor_to_resize;
    std::shared_ptr<Executor> retired_executor;
    {
        std::lock_guard executor_lock(executor_mutex_);
        if (effective_worker_count == 0) {
            retired_executor = std::move(executor_);
        } else if (executor_ == nullptr) {
            auto new_executor = MakeLoadPriorityExecutor(
                {static_cast<size_t>(effective_worker_count),
                 static_cast<size_t>(effective_worker_count)},
                std::make_shared<folly::NamedThreadFactory>("SEGC_IO_"));
            executor_ = std::shared_ptr<Executor>(std::move(new_executor));
        } else {
            executor_to_resize = executor_;
        }
    }

    if (executor_to_resize != nullptr &&
        executor_to_resize->numThreads() !=
            static_cast<size_t>(effective_worker_count)) {
        const auto old_worker_count = executor_to_resize->numThreads();
        try {
            executor_to_resize->setNumThreads(effective_worker_count);
        } catch (...) {
            const auto resize_error = std::current_exception();
            try {
                executor_to_resize->setNumThreads(old_worker_count);
            } catch (const std::exception& rollback_error) {
                LOG_ERROR(
                    "Failed to restore local file I/O worker count to {}: {}",
                    old_worker_count,
                    rollback_error.what());
            }
            std::rethrow_exception(resize_error);
        }
    }
    if (retired_executor != nullptr) {
        retired_executor->join();
    }

    LOG_INFO("Set local file I/O worker count to {}", effective_worker_count);
}

void
LocalFileIOPool::SetSchedulingWeights(std::array<size_t, 3> weights) {
    std::lock_guard lock(executor_mutex_);
    if (executor_ != nullptr) {
        SetLoadPriorityExecutorWeights(*executor_, weights);
    }
}

folly::Executor::KeepAlive<>
LocalFileIOPool::GetExecutor() const {
    std::lock_guard lock(executor_mutex_);
    if (executor_ == nullptr) {
        return {};
    }
    return folly::getKeepAliveToken(executor_.get());
}

size_t
LocalFileIOPool::GetWorkerCount() const {
    std::lock_guard lock(executor_mutex_);
    return executor_ == nullptr ? 0 : executor_->numThreads();
}

LocalFileIOPool::~LocalFileIOPool() {
    std::shared_ptr<Executor> executor;
    {
        std::lock_guard lock(executor_mutex_);
        executor = std::move(executor_);
    }
    if (executor != nullptr) {
        executor->join();
    }
}

}  // namespace milvus::storage
