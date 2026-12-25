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
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "folly/coro/WithCancellation.h"

#ifdef __linux__
#include <liburing.h>
#include <linux/ioprio.h>
#endif

#include "common/EasyAssert.h"
#include "log/Log.h"
#include "storage/FileWriter.h"
#include "storage/IoUringExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "storage/LoadScheduling.h"

namespace milvus::storage {

namespace {
std::atomic<AsyncFileIO::Backend> configured_backend{
    AsyncFileIO::Backend::Pool};
std::atomic<bool> low_priority_idle{true};
}  // namespace

void
AsyncFileIO::SetLowPriorityIdle(bool enabled) noexcept {
    low_priority_idle.store(enabled, std::memory_order_relaxed);
}

void
AsyncFileIO::SetBackend(Backend backend) noexcept {
    configured_backend.store(backend, std::memory_order_relaxed);
}

AsyncFileIO::Backend
AsyncFileIO::GetBackend() noexcept {
    return configured_backend.load(std::memory_order_relaxed);
}

LocalFileWriteContext
AsyncFileIO::CaptureWriteContext(
    const folly::Executor* executor,
    const OpContext* context,
    proto::common::LoadPriority priority) noexcept {
    return {GetLoadOrder(executor, context, priority), GetBackend()};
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

AsyncFileIO::AsyncFileIO(bool enable_io_uring,
                         int (*submit)(io_uring*),
                         int (*register_eventfd)(io_uring*, int)) {
#ifdef __linux__
    if (enable_io_uring) {
        auto ring = std::make_unique<IoUringExecutor>(submit);
        const int result = ring->Init(register_eventfd);
        if (result == -ENOSYS || result == -EPERM || result == -EACCES ||
            result == -EOPNOTSUPP) {
            LOG_WARN(
                "io_uring unavailable; local async file writes use pwrite: {}",
                strerror(-result));
        } else if (result < 0) {
            ThrowInfo(result == -ENOMEM ? ErrorCode::MemAllocateFailed
                                        : ErrorCode::FileWriteFailed,
                      "Cannot initialize io_uring: {}",
                      strerror(-result));
        } else {
            ring_ = std::move(ring);
            LOG_INFO("Local async file writes use native liburing");
        }
    }
#else
    (void)enable_io_uring;
    (void)submit;
    (void)register_eventfd;
#endif
}

AsyncFileIO::~AsyncFileIO() = default;

bool
AsyncFileIO::UsingIoUring() const noexcept {
#ifdef __linux__
    return ring_ != nullptr;
#else
    return false;
#endif
}

folly::coro::Task<int>
AsyncFileIO::Open(const char* path, int flags, LoadOrder order) {
    constexpr auto mode = S_IRUSR | S_IWUSR;
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_openat(&sqe, AT_FDCWD, path, flags, mode);
        co_return co_await ring_->Submit(sqe, {}, order);
    }
#endif
    if ((co_await folly::coro::co_current_cancellation_token)
            .isCancellationRequested()) {
        co_return -ECANCELED;
    }
    const int fd = ::open(path, flags, mode);
    co_return fd < 0 ? -errno : fd;
}

folly::coro::Task<int>
AsyncFileIO::SyncData(int fd, LoadOrder order) {
#ifdef __linux__
    if (ring_) {
        // All writes to this file have completed. No ring-wide drain needed.
        io_uring_sqe sqe{};
        io_uring_prep_fsync(&sqe, fd, IORING_FSYNC_DATASYNC);
        co_return co_await folly::coro::co_withCancellation(
            folly::CancellationToken{}, ring_->Submit(sqe, {}, order));
    }
#endif
    co_return -EOPNOTSUPP;
}

folly::coro::Task<int>
AsyncFileIO::Close(int& fd, LoadOrder order) {
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_close(&sqe, fd);
        bool completed = false;
        const int result = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            ring_->Submit(sqe, {}, order, &completed));
        // A rejected request still needs the writer's destructor to close it.
        if (completed)
            fd = -1;
        co_return result;
    }
#endif
    co_return ::close(std::exchange(fd, -1)) == 0 ? 0 : -errno;
}

folly::coro::Task<int>
AsyncFileIO::Write(int fd,
                   const void* data,
                   size_t bytes,
                   size_t offset,
                   io::Priority priority,
                   folly::CancellationToken token,
                   std::optional<LoadOrder> order) {
    AssertInfo(
        bytes <= static_cast<size_t>(std::numeric_limits<int>::max()) &&
            offset <= static_cast<size_t>(std::numeric_limits<off_t>::max()),
        "Async write length or offset exceeds kernel result/range limits");
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    if (!order) {
        const auto load_priority = priority == io::Priority::HIGH
                                       ? proto::common::HIGH
                                       : proto::common::LOW;
        order = GetLoadOrder(
            co_await folly::coro::co_current_executor, nullptr, load_priority);
    }
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_write(&sqe, fd, data, bytes, offset);
        if (priority == io::Priority::LOW &&
            order->priority == LoadSchedulingPriority::Low &&
            low_priority_idle.load(std::memory_order_relaxed)) {
            sqe.ioprio = IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0);
        }
        co_return co_await ring_->Submit(sqe, token, *order);
    }
#endif
    if (token.isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel,
                  "Async file write cancelled before submission");
    }
    int result = 0;
    auto write = [&]() -> folly::coro::Task<void> {
        if (token.isCancellationRequested()) {
            result = -ECANCELED;
            co_return;
        }
        const auto written =
            pwrite(fd, data, bytes, static_cast<off_t>(offset));
        result = written < 0 ? -errno : static_cast<int>(written);
    };
    co_await RunLocalFileWriteAsync(write(), *order, Backend::Pool);
    co_return result;
}

}  // namespace milvus::storage
