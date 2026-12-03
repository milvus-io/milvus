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

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <limits>
#include <mutex>
#include <thread>
#include <system_error>
#include <utility>
#include <unistd.h>

#ifdef __linux__
#include <liburing.h>
#include <linux/ioprio.h>
#include <sys/eventfd.h>
#include <pthread.h>
#endif

#include "common/EasyAssert.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/Baton.h"
#include "folly/coro/WithCancellation.h"
#include "log/Log.h"
#include "storage/FileWriter.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {

namespace {
std::atomic<AsyncFileIO::Backend> configured_backend{
    AsyncFileIO::Backend::Pool};
}  // namespace

/** @brief Single-owner ring. Queued pointers borrow suspended coroutine frames;
 * only consuming their CQE (or rejecting unsubmitted work) releases them.
 */
struct AsyncFileIO::Ring {
#ifdef __linux__
    struct Request {
        int fd;
        const void* data;
        size_t bytes;
        size_t offset;
        io::Priority priority;
        folly::CancellationToken token;
        int result{0};
        folly::coro::Baton completed{false};
    };

    io_uring ring{};
    bool initialized{false};
    int wake_fd{-1};
    std::thread worker;
    std::mutex mutex;
    std::array<Request*, kMaxRequests> pending{};
    size_t pending_count{0};
    bool stopping{false};
    int failure{0};
    int (*submit)(io_uring*);

    explicit Ring(int (*submit_fn)(io_uring*))
        : submit(submit_fn ? submit_fn : io_uring_submit) {
    }

    // Callers drain tasks before destruction; join still drains queued/kernel I/O.
    ~Ring() {
        if (worker.joinable()) {
            {
                std::lock_guard lock(mutex);
                stopping = true;
                Wake();
            }
            worker.join();
        }
        if (initialized) {
            io_uring_queue_exit(&ring);
        }
        if (wake_fd >= 0) {
            close(wake_fd);
        }
    }

    // No polling threads or deferred task work: submit counts identify accepted SQEs.
    int
    Init() {
        const int result = io_uring_queue_init(2 * kMaxRequests, &ring, 0);
        if (result < 0) {
            return result;
        }
        initialized = true;
        wake_fd = eventfd(0, EFD_CLOEXEC);
        if (wake_fd < 0) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot create io_uring notification fd: {}",
                      strerror(errno));
        }
        const int registered = io_uring_register_eventfd(&ring, wake_fd);
        if (registered < 0) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot register io_uring notification fd: {}",
                      strerror(-registered));
        }
        try {
            worker = std::thread([this] { Run(); });
        } catch (const std::system_error& error) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot start io_uring worker: {}",
                      error.what());
        }
        return 0;
    }

    // Each request contributes at most a submission and completion notification.
    void
    Wake() const noexcept {
        uint64_t value = 1;
        while (write(wake_fd, &value, sizeof(value)) < 0 && errno == EINTR) {
        }
    }

    int
    Enqueue(Request& request) {
        std::lock_guard lock(mutex);
        if (failure) {
            return failure;
        }
        if (stopping) {
            return -ESHUTDOWN;
        }
        // The outer semaphore covers the entire lifetime of these slots.
        AssertInfo(pending_count < pending.size(),
                   "io_uring request window exceeded");
        pending[pending_count++] = &request;
        if (pending_count == 1) {
            Wake();
        }
        return 0;
    }

    static void
    Complete(Request* request, int result) noexcept {
        request->result = result;
        request->completed.post();
        // Posting can resume and destroy the coroutine frame immediately.
    }

    void
    Run() noexcept {
        pthread_setname_np(pthread_self(), "MILVUS_URING");
        size_t inflight = 0;
        std::array<Request*, kMaxRequests> rejected{};
        size_t rejected_count = 0;
        int terminal_error = 0;
        for (;;) {
            uint64_t notifications;
            while (read(wake_fd, &notifications, sizeof(notifications)) < 0 &&
                   errno == EINTR) {
            }
            // CQ capacity exceeds the entire request window, so it cannot overflow.
            unsigned head;
            io_uring_cqe* cqe;
            std::array<std::pair<Request*, int>, kMaxRequests> completed{};
            size_t completed_count = 0;
            io_uring_for_each_cqe(&ring, head, cqe) {
                completed[completed_count++] = {
                    static_cast<Request*>(io_uring_cqe_get_data(cqe)),
                    cqe->res};
            }
            io_uring_cq_advance(&ring, completed_count);
            inflight -= completed_count;
            for (size_t i = 0; i < completed_count; ++i) {
                Complete(completed[i].first, completed[i].second);
            }

            if (terminal_error && inflight == 0) {
                // No SQPOLL: unaccepted SQEs cannot execute after submit stops.
                io_uring_queue_exit(&ring);
                initialized = false;
                for (size_t i = 0; i < rejected_count; ++i) {
                    Complete(rejected[i], terminal_error);
                }
                return;
            }

            std::array<Request*, kMaxRequests> batch{};
            size_t count;
            {
                std::lock_guard lock(mutex);
                count = pending_count;
                std::copy_n(pending.begin(), count, batch.begin());
                pending_count = 0;
                if (stopping && count == 0 && inflight == 0) {
                    return;
                }
            }
            size_t prepared = 0;
            for (size_t i = 0; i < count; ++i) {
                auto* request = batch[i];
                if (terminal_error) {
                    Complete(request, terminal_error);
                } else if (request->token.isCancellationRequested()) {
                    Complete(request, -ECANCELED);
                } else {
                    auto* sqe = io_uring_get_sqe(&ring);
                    io_uring_prep_write(sqe,
                                        request->fd,
                                        request->data,
                                        request->bytes,
                                        request->offset);
                    const int level =
                        request->priority == io::Priority::HIGH     ? 2
                        : request->priority == io::Priority::MIDDLE ? 4
                                                                    : 6;
                    sqe->ioprio = IOPRIO_PRIO_VALUE(IOPRIO_CLASS_BE, level);
                    io_uring_sqe_set_data(sqe, request);
                    batch[prepared++] = request;
                }
            }
            size_t submitted = 0;
            while (submitted < prepared) {
                const int result = submit(&ring);
                if (result == -EINTR) {
                    continue;
                }
                if (result <= 0) {
                    // shortcut: ring stays failed until restart; add recovery if needed.
                    terminal_error = result < 0 ? result : -EIO;
                    {
                        std::lock_guard lock(mutex);
                        failure = terminal_error;
                        // Capture requests enqueued while the syscall was running.
                        for (size_t i = 0; i < pending_count; ++i) {
                            rejected[rejected_count++] = pending[i];
                        }
                        pending_count = 0;
                    }
                    for (size_t i = submitted; i < prepared; ++i) {
                        rejected[rejected_count++] = batch[i];
                    }
                    // Even a completely rejected batch must run the drain/exit step.
                    Wake();
                    break;
                }
                submitted += result;
                inflight += result;
            }
        }
    }
#endif
};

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

AsyncFileIO::AsyncFileIO(bool enable_io_uring, int (*submit)(io_uring*)) {
#ifdef __linux__
    if (enable_io_uring) {
        auto ring = std::make_unique<Ring>(submit);
        const int result = ring->Init();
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
#endif
}

AsyncFileIO::~AsyncFileIO() = default;

bool
AsyncFileIO::UsingIoUring() const noexcept {
    return ring_ != nullptr;
}

folly::coro::Task<int>
AsyncFileIO::Write(int fd,
                   const void* data,
                   size_t bytes,
                   size_t offset,
                   io::Priority priority,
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
        ThrowInfo(ErrorCode::FollyCancel,
                  "Async file write cancelled before submission");
    }
#ifdef __linux__
    if (ring_) {
        Ring::Request request{fd, data, bytes, offset, priority, token};
        const int result = ring_->Enqueue(request);
        if (result < 0) {
            co_return result;
        }
        // A non-cancellable Baton retains fd/data until their CQE is consumed.
        co_await request.completed;
        co_return request.result;
    }
#endif
    int result = 0;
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
        priority == io::Priority::HIGH ? proto::common::HIGH
                                       : proto::common::LOW);
    co_return result;
}

}  // namespace milvus::storage
