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
#include "folly/coro/Baton.h"
#include "folly/coro/WithCancellation.h"

#include <algorithm>
#include <exception>
#include <thread>
#include <utility>

#include "folly/executors/thread_factory/NamedThreadFactory.h"
#include "log/Log.h"

namespace milvus::storage {

struct LocalFileIOPool::PendingWritePermit {
    enum class State { Pending, Granted, Cancelled };

    // State and queue membership change under permit_mutex_. Only the winner
    // of grant/cancellation posts ready, and terminal state is immutable.
    State state{State::Pending};
    bool queued{false};
    PendingPermits::iterator position;
    WritePermit permit;
    folly::coro::Baton ready;
};

folly::coro::Task<void>
RunLocalFileIOAsync(std::function<void()> operation,
                    proto::common::LoadPriority priority) {
    auto run = [&]() -> folly::coro::Task<void> {
        operation();
        co_return;
    };
    co_await folly::coro::co_withCancellation(
        folly::CancellationToken{},
        folly::coro::co_withExecutor(
            ResolveAsyncLoadExecutor(
                LocalFileIOPool::GetInstance().GetExecutor(), priority),
            run()));
}
namespace {

// Clamps configured workers to the executor's supported local range.
[[nodiscard]] int
ClampWorkerCount(const int worker_count) {
    if (worker_count < 0) {
        LOG_WARN("Invalid local file I/O worker count {}, using 0",
                 worker_count);
        return 0;
    }

    const auto max_workers = std::max(1u, std::thread::hardware_concurrency());
    if (static_cast<unsigned int>(worker_count) > max_workers) {
        LOG_WARN("Local file I/O worker count {} exceeds {}, using {}",
                 worker_count,
                 max_workers,
                 max_workers);
        return static_cast<int>(max_workers);
    }
    return worker_count;
}

}  // namespace

LocalFileIOPool::WritePermit::WritePermit(WritePermit&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)) {
}

LocalFileIOPool::WritePermit&
LocalFileIOPool::WritePermit::operator=(WritePermit&& other) noexcept {
    if (this != &other) {
        Release();
        owner_ = std::exchange(other.owner_, nullptr);
    }
    return *this;
}

LocalFileIOPool::WritePermit::~WritePermit() {
    Release();
}

void
LocalFileIOPool::WritePermit::Release() noexcept {
    if (auto* owner = std::exchange(owner_, nullptr)) {
        owner->ReleaseWritePermit();
    }
}

LocalFileIOPool&
LocalFileIOPool::GetInstance() {
    static LocalFileIOPool instance;
    return instance;
}

void
LocalFileIOPool::Configure(const int worker_count) {
    const int effective_worker_count = ClampWorkerCount(worker_count);
    std::unique_lock configure_lock(configure_mutex_);

    std::shared_ptr<Executor> executor_to_resize;
    std::shared_ptr<Executor> retired_executor;
    {
        std::lock_guard executor_lock(executor_mutex_);
        if (effective_worker_count == 0) {
            retired_executor = std::move(executor_);
        } else if (executor_ == nullptr) {
            auto new_executor = std::make_shared<Executor>(
                effective_worker_count,
                Executor::makeDefaultPriorityQueue(2),
                std::make_shared<folly::NamedThreadFactory>("MILVUS_LF_IO_"));
            executor_ = std::move(new_executor);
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

    PendingPermits ready;
    {
        std::lock_guard permit_lock(permit_mutex_);
        write_concurrency_limit_.store(
            static_cast<size_t>(effective_worker_count),
            std::memory_order_release);
        GrantWritePermitsLocked(ready);
    }
    configure_lock.unlock();
    permit_cv_.notify_all();
    for (const auto& pending : ready) {
        pending->ready.post();
    }

    LOG_INFO("Set local file I/O worker count to {}", effective_worker_count);
}

folly::Executor::KeepAlive<>
LocalFileIOPool::GetExecutor() const {
    std::lock_guard lock(executor_mutex_);
    if (executor_ == nullptr) {
        return {};
    }
    return folly::getKeepAliveToken(executor_.get());
}

LocalFileIOPool::WritePermit
LocalFileIOPool::AcquireWritePermit() {
    // Keep the default (unlimited) path free of global mutex contention.
    if (write_concurrency_limit_.load(std::memory_order_acquire) == 0) {
        return {};
    }

    std::unique_lock lock(permit_mutex_);
    permit_cv_.wait(lock, [this]() {
        const auto limit =
            write_concurrency_limit_.load(std::memory_order_acquire);
        return limit == 0 || active_write_permits_ < limit;
    });
    if (write_concurrency_limit_.load(std::memory_order_acquire) == 0) {
        return {};
    }
    ++active_write_permits_;
    return WritePermit(this);
}

void
LocalFileIOPool::GrantWritePermitsLocked(PendingPermits& ready) noexcept {
    const auto limit = write_concurrency_limit_.load(std::memory_order_acquire);
    while (!pending_write_permits_.empty() &&
           (limit == 0 || active_write_permits_ < limit)) {
        auto& pending = *pending_write_permits_.front();
        if (limit != 0) {
            ++active_write_permits_;
            pending.permit = WritePermit(this);
        }
        pending.state = PendingWritePermit::State::Granted;
        pending.queued = false;
        ready.splice(ready.end(),
                     pending_write_permits_,
                     pending_write_permits_.begin());
    }
}

folly::coro::Task<LocalFileIOPool::WritePermit>
LocalFileIOPool::AcquireWritePermitAsync(
    folly::CancellationToken cancellation_token) {
    const auto token = folly::cancellation_token_merge(
        cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    if (token.isCancellationRequested()) {
        throw folly::OperationCancelled{};
    }
    if (write_concurrency_limit_.load(std::memory_order_acquire) == 0) {
        co_return WritePermit{};
    }
    {
        std::lock_guard lock(permit_mutex_);
        const auto limit =
            write_concurrency_limit_.load(std::memory_order_acquire);
        if (limit == 0) {
            co_return WritePermit{};
        }
        if (active_write_permits_ < limit && pending_write_permits_.empty()) {
            ++active_write_permits_;
            co_return WritePermit(this);
        }
    }

    auto pending = std::make_shared<PendingWritePermit>();
    PendingPermits prepared{pending};
    folly::CancellationCallback cancellation(token, [this, pending] {
        {
            std::lock_guard lock(permit_mutex_);
            if (pending->state != PendingWritePermit::State::Pending) {
                return;
            }
            pending->state = PendingWritePermit::State::Cancelled;
            if (pending->queued) {
                pending_write_permits_.erase(pending->position);
                pending->queued = false;
            }
        }
        pending->ready.post();
    });
    PendingPermits ready;
    {
        std::lock_guard lock(permit_mutex_);
        if (pending->state == PendingWritePermit::State::Pending) {
            pending->position = prepared.begin();
            pending->queued = true;
            pending_write_permits_.splice(pending_write_permits_.end(),
                                          prepared);
            // Recheck after callback registration: a release or Configure may
            // have made capacity available before this request was queued.
            GrantWritePermitsLocked(ready);
        }
    }
    for (const auto& granted : ready) {
        granted->ready.post();
    }
    co_await pending->ready;
    if (pending->state == PendingWritePermit::State::Cancelled) {
        throw folly::OperationCancelled{};
    }
    co_return std::move(pending->permit);
}

void
LocalFileIOPool::ReleaseWritePermit() noexcept {
    PendingPermits ready;
    {
        std::lock_guard lock(permit_mutex_);
        --active_write_permits_;
        GrantWritePermitsLocked(ready);
    }
    permit_cv_.notify_one();
    for (const auto& pending : ready) {
        pending->ready.post();
    }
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
