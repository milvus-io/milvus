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

#include "storage/AsyncFileIO.h"

#include <atomic>
#include <cerrno>
#include <exception>
#include <limits>
#include <unistd.h>

#include "common/EasyAssert.h"
#include "folly/OperationCancelled.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/Baton.h"
#include "folly/coro/WithCancellation.h"
#include "folly/io/async/IoUringBackend.h"
#include "folly/io/async/ScopedEventBaseThread.h"
#include "log/Log.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {

namespace {
std::atomic<AsyncFileIO::Backend> configured_backend{
    AsyncFileIO::Backend::Pool};
}  // namespace

void
AsyncFileIO::SetBackend(Backend backend) noexcept {
    configured_backend.store(backend, std::memory_order_relaxed);
}

AsyncFileIO::Backend
AsyncFileIO::GetBackend() noexcept {
    return configured_backend.load(std::memory_order_relaxed);
}

AsyncFileIO&
AsyncFileIO::GetInstance(Backend backend) {
    if (backend == Backend::IoUring) {
        static AsyncFileIO uring(true);
        return uring;
    }
    static AsyncFileIO pool(false);
    return pool;
}

AsyncFileIO::AsyncFileIO(bool enable_io_uring) {
#if FOLLY_HAS_LIBURING
    if (enable_io_uring) {
        try {
            auto options = folly::EventBase::Options().setBackendFactory([] {
                folly::IoUringBackend::Options ring;
                // Folly sizes the SQ to twice maxSubmit; CQ must be >= SQ.
                ring.setCapacity(128)
                    .setMinCapacity(128)
                    .setMaxSubmit(64)
                    .setMaxGet(128)
                    .setUseRegisteredFds(0)
                    .setFlags(0);
                return std::make_unique<folly::IoUringBackend>(std::move(ring));
            });
            thread_ = std::make_unique<folly::ScopedEventBaseThread>(
                std::move(options), nullptr, "MILVUS_URING");
            LOG_INFO("Local async file writes use io_uring");
        } catch (const folly::IoUringBackend::NotAvailable& error) {
            LOG_WARN(
                "io_uring initialization unavailable; local async file "
                "writes use pwrite: {}",
                error.what());
        }
    }
#else
    (void)enable_io_uring;
    LOG_INFO(
        "Folly was built without io_uring; local async file writes use pwrite");
#endif
}

AsyncFileIO::~AsyncFileIO() = default;

bool
AsyncFileIO::UsingIoUring() const noexcept {
    return thread_ != nullptr;
}

folly::coro::Task<int>
AsyncFileIO::Write(int fd,
                   const void* data,
                   size_t bytes,
                   size_t offset,
                   proto::common::LoadPriority priority,
                   folly::CancellationToken token) {
    AssertInfo(
        bytes <= static_cast<size_t>(std::numeric_limits<int>::max()) &&
            offset <= static_cast<size_t>(std::numeric_limits<off_t>::max()),
        "Async write length or offset exceeds kernel result/range limits");
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    co_await folly::coro::co_withCancellation(token, requests_.co_wait());
    const auto release = folly::makeGuard([this] { requests_.signal(); });
    if (token.isCancellationRequested()) {
        throw folly::OperationCancelled{};
    }
    int result = 0;
#if FOLLY_HAS_LIBURING
    if (thread_) {
        auto* event_base = thread_->getEventBase();
        const auto keep_alive = folly::getKeepAliveToken(event_base);
        folly::coro::Baton completed;
        std::exception_ptr error;
        event_base->runInEventBaseThread([&] {
            // Cancellation while queued must not submit another operation.
            if (token.isCancellationRequested()) {
                result = -ECANCELED;
                completed.post();
                return;
            }
            try {
                auto* backend = static_cast<folly::IoUringBackend*>(
                    event_base->getBackend());
                backend->queueWrite(
                    fd, data, bytes, static_cast<off_t>(offset), [&](int res) {
                        result = res;
                        completed.post();
                    });
            } catch (...) {
                // With polling flags disabled, queueWrite can only throw
                // before enqueueing its SQE (allocation failure).
                error = std::current_exception();
                completed.post();
            }
        });
        // Baton is non-cancellable: fd/data and this frame outlive the CQE.
        co_await completed;
        if (error) {
            std::rethrow_exception(error);
        }
        co_return result;
    }
#endif
    co_await RunLocalFileIOAsync(
        [&] {
            if (token.isCancellationRequested()) {
                result = -ECANCELED;
                return;
            }
            const auto written =
                pwrite(fd, data, bytes, static_cast<off_t>(offset));
            result = written < 0 ? -errno : static_cast<int>(written);
        },
        priority);
    co_return result;
}

}  // namespace milvus::storage
