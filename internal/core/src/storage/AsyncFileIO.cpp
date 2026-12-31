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

#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "folly/coro/WithCancellation.h"
#include "storage/IoUringExecutor.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {
namespace {

// Check cancellation on the worker, before an O_TRUNC open can destroy data.
folly::coro::Task<int>
InvokeSyscall(auto operation) {
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    if (token.isCancellationRequested()) {
        co_return -ECANCELED;
    }
    const auto result = operation();
    co_return result < 0 ? -errno : static_cast<int>(result);
}

auto
OnFileWorker(LoadOrder order, auto operation) {
    return folly::coro::co_withExecutor(
        ResolveLoadExecutor(LocalFileIOPool::GetInstance().GetExecutor(),
                            order.priority,
                            order.sequence),
        InvokeSyscall(std::move(operation)));
}

}  // namespace

AsyncFileIO::AsyncFileIO(Backend backend, LoadOrder order) : order_(order) {
#ifdef __linux__
    if (backend == Backend::IoUring) {
        static const auto ring = IoUringExecutor::TryCreate();
        ring_ = ring.get();
    }
#else
    (void)backend;
#endif
}

bool
AsyncFileIO::UsingIoUring() const noexcept {
#ifdef __linux__
    return ring_ != nullptr;
#else
    return false;
#endif
}

folly::coro::Task<int>
AsyncFileIO::Open(const char* path, int flags) const {
    constexpr auto mode = S_IRUSR | S_IWUSR;
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_openat(&sqe, AT_FDCWD, path, flags, mode);
        const auto result = co_await ring_->Submit(sqe, order_);
        co_return result.res;
    }
#endif
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    if (token.isCancellationRequested())
        co_return -ECANCELED;
    co_return co_await OnFileWorker(order_,
                                    [=] { return ::open(path, flags, mode); });
}

folly::coro::Task<int>
AsyncFileIO::WriteAt(int fd,
                     size_t offset,
                     std::span<const std::byte> data) const {
    if (!std::in_range<int>(data.size()) || !std::in_range<off_t>(offset))
        co_return -EOVERFLOW;
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_write(&sqe, fd, data.data(), data.size(), offset);
        if (order_.priority == LoadSchedulingPriority::Low) {
            // Older Linux headers lack <linux/ioprio.h>. Bits 15:13 encode
            // the priority class (3 for IOPRIO_CLASS_IDLE).
            constexpr auto kIdleIoPriority = 3U << 13;
            sqe.ioprio = kIdleIoPriority;
        }
        const auto result = co_await ring_->Submit(sqe, order_);
        co_return result.res;
    }
#endif
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    if (token.isCancellationRequested())
        co_return -ECANCELED;
    co_return co_await OnFileWorker(order_, [=] {
        return ::pwrite(
            fd, data.data(), data.size(), static_cast<off_t>(offset));
    });
}

folly::coro::Task<int>
AsyncFileIO::SyncData(int fd) const {
#ifdef __linux__
    if (ring_) {
        io_uring_sqe sqe{};
        io_uring_prep_fsync(&sqe, fd, IORING_FSYNC_DATASYNC);
        const auto result = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{}, ring_->Submit(sqe, order_));
        co_return result.res;
    }
#endif
    co_return co_await folly::coro::co_withCancellation(
        folly::CancellationToken{}, OnFileWorker(order_, [fd] {
#ifdef __APPLE__
            return ::fsync(fd);
#else
            return ::fdatasync(fd);
#endif
        }));
}

folly::coro::Task<int>
AsyncFileIO::Close(int& fd) const {
    // An io_uring error can precede or follow fd removal. Issue close(2)
    // exactly once on a worker so a reused descriptor is never retried.
    co_return co_await folly::coro::co_withCancellation(
        folly::CancellationToken{},
        OnFileWorker(order_, [&fd] { return ::close(std::exchange(fd, -1)); }));
}

}  // namespace milvus::storage
