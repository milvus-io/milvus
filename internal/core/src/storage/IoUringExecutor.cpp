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

#include "storage/IoUringExecutor.h"

#ifdef __linux__
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <coroutine>
#include <cstring>
#include <exception>
#include <future>
#include <latch>
#include <system_error>
#include <thread>
#include <utility>
#include <sys/eventfd.h>
#include <unistd.h>
#include "common/EasyAssert.h"
#include <boost/intrusive/set.hpp>
#include "folly/io/async/AsyncTimeout.h"
#include "folly/io/async/EventBaseManager.h"
#include "folly/io/async/EventHandler.h"
#include "folly/system/ThreadName.h"

namespace milvus::storage {

namespace {
using Clock = std::chrono::steady_clock;
constexpr auto kRetryBudget = std::chrono::seconds(1);
constexpr auto kRebuildCooldown = std::chrono::seconds(1);
constexpr auto kMaxBackoff = std::chrono::milliseconds(32);
constexpr size_t kRingEntries = 128;
constexpr size_t kDefaultMaxInflight = 64;
std::atomic<size_t> max_inflight{kDefaultMaxInflight};

// Each suspended frame owns exactly one completion. Restrict the interface
// to ordinary descriptors and independent, single-shot operations.
bool
SupportsEntry(const io_uring_sqe& sqe) noexcept {
    if (sqe.flags || sqe.file_index || sqe.personality)
        return false;
    switch (sqe.opcode) {
        case IORING_OP_OPENAT:
        case IORING_OP_READ:
        case IORING_OP_WRITE:
        case IORING_OP_FSYNC:
            return true;
        case IORING_OP_CLOSE:
            return !sqe.off && !sqe.addr && !sqe.len && !sqe.rw_flags &&
                   !sqe.buf_index && !sqe.ioprio && !sqe.addr3 &&
                   !sqe.attr_type_mask;
        case IORING_OP_POLL_ADD:
            return sqe.len == 0;
        case IORING_OP_NOP:
            return sqe.nop_flags == 0;
        default:
            return false;
    }
}
}  // namespace

void
IoUringExecutor::SetMaxInflight(uint64_t limit) noexcept {
    max_inflight.store(
        limit > 0 && limit <= kRingEntries ? limit : kDefaultMaxInflight,
        std::memory_order_relaxed);
}

/** @brief All queue state belongs to the EventBase thread; requests borrow
 * suspended coroutine frames until their completion is posted.
 */
struct IoUringExecutor::Impl final : folly::EventHandler,
                                     folly::EventBase::LoopCallback,
                                     folly::AsyncTimeout {
    // Weights are ordered Urgent, High, Low. The enum follows the wire values.
    static constexpr size_t
    PriorityIndex(LoadSchedulingPriority priority) noexcept {
        if (priority == LoadSchedulingPriority::Urgent)
            return 0;
        return priority == LoadSchedulingPriority::High ? 1 : 2;
    }

    struct Request {
        // Submit owns both parameters until the request completes.
        const io_uring_sqe& sqe;
        const folly::CancellationToken& token;
        LoadOrder order;
        boost::intrusive::set_member_hook<> hook{};
        bool
        IsSync() const noexcept {
            return sqe.opcode == IORING_OP_FSYNC;
        }

        bool
        operator<(const Request& other) const noexcept {
            // Sequence zero follows numbered loads.
            return order.sequence - 1 < other.order.sequence - 1;
        }
        Result result{};
        std::coroutine_handle<> continuation{};
    };

    // Folly constructs the continuation before await_suspend. Only then may
    // the event thread borrow the request from the suspended coroutine.
    struct Submission {
        Impl& executor;
        Request& request;

        bool
        await_ready() const noexcept {
            return false;
        }

        void
        await_suspend(std::coroutine_handle<> continuation) const noexcept {
            request.continuation = continuation;
            executor.event_base->runInEventBaseThread(
                [&owner = executor, &req = request] { owner.Enqueue(&req); });
        }

        Result
        await_resume() const noexcept {
            return request.result;
        }
    };
    io_uring ring{};
    bool initialized{false};
    int completion_fd{-1};
    std::thread worker;
    folly::EventBase* event_base{nullptr};
    std::latch stop_requested{1};
    // Waiters live in the suspended frames. Only the ring thread grants slots.
    using Queue = boost::intrusive::multiset<
        Request,
        boost::intrusive::
            member_hook<Request, decltype(Request::hook), &Request::hook>>;
    // Keep sync waiters separate so a full writeback window cannot block
    // writes or closes. Both queues share the request limit and weights.
    static constexpr size_t kMaxSyncs = 16;
    size_t syncing{0};
    std::array<Queue, 3> pending;
    std::array<Queue, 3> sync_pending;
    size_t waiting{0};
    std::array<size_t, 3> weights{};
    struct Round {
        size_t priority{2};
        size_t remaining{0};
    };
    Round all;
    Round ordinary;
    std::array<size_t, 3> sync_tie_wins{};
    std::atomic<bool> cancellation_pending{false};
    // Only [submitted, prepared) is still owned by the submission queue.
    std::array<Request*, kRingEntries> batch{};
    size_t submitted{0};
    size_t prepared{0};
    Clock::time_point retry_deadline{};
    Clock::time_point rebuild_after{};
    std::chrono::milliseconds backoff{1};
    size_t inflight{0};
    int failure{0};
    int (*submit)(io_uring*);
    int (*register_eventfd)(io_uring*, int){nullptr};

    explicit Impl(int (*submit_fn)(io_uring*))
        : submit(submit_fn ? submit_fn : io_uring_submit) {
    }

    // All tasks have finished; detach callbacks before stopping their EventBase.
    ~Impl() override {
        if (event_base) {
            event_base->runInEventBaseThreadAndWait([this] {
                cancelLoopCallback();
                unregisterHandler();
                folly::EventHandler::detachEventBase();
                cancelTimeout();
                detachTimeoutManager();
            });
            event_base->terminateLoopSoon();
            stop_requested.count_down();
        }
        if (worker.joinable())
            worker.join();
        CloseRing();
        if (completion_fd >= 0)
            close(completion_fd);
    }

    void
    CloseRing() noexcept {
        if (initialized) {
            io_uring_queue_exit(&ring);
            initialized = false;
        }
    }

    // Ordinary submission counts identify accepted SQEs; no SQPOLL/deferred work.
    int
    OpenRing() noexcept {
        const int result = io_uring_queue_init(kRingEntries, &ring, 0);
        if (result < 0)
            return result;
        initialized = true;
        // Older kernels can create a ring without supporting non-vectored writes.
        constexpr unsigned count = IORING_OP_WRITE + 1;
        alignas(io_uring_probe) unsigned char
            buffer[sizeof(io_uring_probe) +
                   count * sizeof(io_uring_probe_op)]{};
        auto* probe = reinterpret_cast<io_uring_probe*>(buffer);
        const int rc = io_uring_register_probe(&ring, probe, count);
        if (rc < 0)
            return rc == -EINVAL ? -EOPNOTSUPP : rc;
        if (!io_uring_opcode_supported(probe, IORING_OP_WRITE) ||
            !io_uring_opcode_supported(probe, IORING_OP_FSYNC) ||
            !io_uring_opcode_supported(probe, IORING_OP_OPENAT) ||
            !io_uring_opcode_supported(probe, IORING_OP_CLOSE))
            return -EOPNOTSUPP;
        return 0;
    }

    void
    Run(std::promise<void> ready) {
        try {
            folly::setThreadName("MILVUS_URING");
            event_base = folly::EventBaseManager::get()->getEventBase();
        } catch (...) {
            ready.set_exception(std::current_exception());
            return;
        }
        ready.set_value();
        event_base->loopForever();
        // The loop can exit before terminateLoopSoon() finishes using the base.
        stop_requested.wait();
        folly::EventBaseManager::get()->clearEventBase();
    }

    int
    Init(int (*register_fn)(io_uring*, int)) {
        const int rc = OpenRing();
        if (rc < 0)
            return rc;
        completion_fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (completion_fd < 0) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot create io_uring notification fd: {}",
                      strerror(errno));
        }
        register_eventfd =
            register_fn ? register_fn : io_uring_register_eventfd;
        const int registered = register_eventfd(&ring, completion_fd);
        if (registered < 0)
            return registered;
        try {
            std::promise<void> ready;
            auto started = ready.get_future();
            worker = std::thread(&Impl::Run, this, std::move(ready));
            started.get();
        } catch (const std::system_error& error) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot start io_uring EventBase: {}",
                      error.what());
        }
        bool attached = false;
        event_base->runInEventBaseThreadAndWait([&] {
            attachTimeoutManager(event_base);
            initHandler(event_base,
                        folly::NetworkSocket::fromFd(completion_fd));
            attached = registerHandler(READ | PERSIST);
        });
        if (!attached) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Cannot register io_uring completion handler");
        }
        return 0;
    }

    // Resuming may immediately release the coroutine frame; never touch it afterward.
    static void
    Complete(Request* request, int value, bool received_cqe = false) noexcept {
        request->result = {value, received_cqe};
        request->continuation.resume();
    }

    // Reuse the worker and eventfd only after the old ring has drained.
    int
    Recover() noexcept {
        if (failure != -EAGAIN || initialized || Clock::now() < rebuild_after)
            return failure;
        int rc = OpenRing();
        if (rc == 0)
            rc = register_eventfd(&ring, completion_fd);
        if (rc < 0) {
            CloseRing();
            rebuild_after = Clock::now() + kRebuildCooldown;
            return rc;
        }
        failure = 0;
        return 0;
    }

    void
    ResetRounds() noexcept {
        all = {};
        ordinary = {};
        sync_tie_wins = {};
    }

    // Called only on the EventBase. Coalesce arrivals into one loop callback.
    void
    Enqueue(Request* request) noexcept {
        if (request->token.isCancellationRequested()) {
            Complete(request, -ECANCELED);
            return;
        }
        if (failure) {
            const int rc = Recover();
            if (rc < 0) {
                Complete(request, rc);
                return;
            }
        }
        if (waiting == 0 && inflight == 0 && prepared == 0)
            ResetRounds();
        // Boost inserts before upper_bound, preserving FIFO for equal sequences.
        auto& queues = request->IsSync() ? sync_pending : pending;
        queues[PriorityIndex(request->order.priority)].insert(*request);
        ++waiting;
        if (!prepared &&
            inflight < max_inflight.load(std::memory_order_relaxed) &&
            !isLoopCallbackScheduled())
            event_base->runInLoop(this);
    }

    // A cancellation callback may race a CQE. Only the ring thread touches
    // queued frames, and callbacks never retain a pointer to an individual one.
    void
    CancelWaiters() {
        if (cancellation_pending.exchange(true))
            return;
        event_base->runInEventBaseThreadAlwaysEnqueue([this] {
            cancellation_pending.store(false);
            for (auto* queues : {&pending, &sync_pending}) {
                for (auto& queue : *queues) {
                    for (auto it = queue.begin(); it != queue.end();) {
                        auto* request = &*it++;
                        if (request->token.isCancellationRequested()) {
                            queue.erase(queue.iterator_to(*request));
                            --waiting;
                            Complete(request, -ECANCELED);
                        }
                    }
                }
            }
        });
    }

    Round
    SelectPriority(Round round, bool include_sync) const noexcept {
        for (size_t i = 0; i < pending.size(); ++i) {
            if (!round.remaining) {
                round.priority = (round.priority + 1) % pending.size();
                round.remaining = weights[round.priority];
            }
            if (!pending[round.priority].empty() ||
                (include_sync && !sync_pending[round.priority].empty()))
                return round;
            round.remaining = 0;
        }
        return round;
    }

    Request*
    Pop(size_t sync_limit) noexcept {
        while (waiting) {
            auto* round = &all;
            auto next = SelectPriority(all, true);
            auto& io = pending[next.priority];
            auto& sync = sync_pending[next.priority];
            // A class can keep winning ties without filling the sync slots.
            const bool tied =
                !io.empty() && !sync.empty() &&
                io.begin()->order.sequence == sync.begin()->order.sequence;
            const bool use_io =
                tied ? sync_tie_wins[next.priority] >= sync_limit
                     : !io.empty() &&
                           (sync.empty() || *io.begin() < *sync.begin());
            Queue* queue = use_io ? &io : &sync;
            if (!use_io && syncing >= sync_limit) {
                // Remember skipped classes, but don't renew an exhausted
                // class's quota while it is still blocked.
                if (next.priority != all.priority)
                    all = next;
                round = &ordinary;
                next = SelectPriority(ordinary, false);
                if (!next.remaining)
                    return nullptr;
                queue = &pending[next.priority];
            }
            auto* request = &*queue->begin();
            queue->erase(queue->begin());
            --waiting;
            // Admission is the last cancellation point. Neither round pays
            // for a waiter removed by cancellation.
            if (request->token.isCancellationRequested()) {
                Complete(request, -ECANCELED);
                continue;
            }
            if (!request->IsSync())
                sync_tie_wins[next.priority] = 0;
            else if (tied)
                ++sync_tie_wins[next.priority];
            *round = next;
            --round->remaining;
            return request;
        }
        return nullptr;
    }

    void
    FailBatch(int error) noexcept {
        cancelLoopCallback();
        failure = error;
        waiting = 0;
        for (auto* queues : {&pending, &sync_pending})
            for (auto& queue : *queues)
                queue.clear_and_dispose([error](Request* r) {
                    Complete(r,
                             r->token.isCancellationRequested() ? -ECANCELED
                                                                : error);
                });
        // Submissions have stopped and the ring has no SQPOLL thread.
        while (submitted < prepared) {
            auto* request = batch[submitted++];
            if (request->IsSync())
                --syncing;
            Complete(request, failure);
        }
        submitted = prepared = 0;
        retry_deadline = {};
        backoff = std::chrono::milliseconds(1);
        if (inflight == 0)
            CloseRing();
    }

    void
    PrepareBatch() noexcept {
        const auto current = GetLoadSchedulingWeights();
        if (weights != current) {
            weights = current;
            ResetRounds();
        }
        const auto limit = max_inflight.load(std::memory_order_relaxed);
        // Leave room for a non-sync request unless all I/O is serial.
        const auto sync_limit = limit == 1 ? 1 : std::min(kMaxSyncs, limit - 1);
        while (inflight + prepared < limit) {
            auto* request = Pop(sync_limit);
            if (!request)
                break;
            if (request->IsSync())
                ++syncing;
            auto* sqe = io_uring_get_sqe(&ring);
            *sqe = request->sqe;
            io_uring_sqe_set_data(sqe, request);
            batch[prepared++] = request;
        }
    }

    bool
    ScheduleRetry() noexcept {
        cancelLoopCallback();
        const auto now = Clock::now();
        if (retry_deadline == Clock::time_point{})
            retry_deadline = now + kRetryBudget;
        const auto remaining =
            std::chrono::ceil<std::chrono::milliseconds>(retry_deadline - now);
        // A pending poll may never signal. Bound the wait even with I/O in flight.
        const auto delay =
            std::min(remaining, inflight ? kMaxBackoff : backoff);
        backoff = std::min(backoff * 2, kMaxBackoff);
        return delay.count() > 0 && scheduleTimeout(delay);
    }

    void
    timeoutExpired() noexcept override {
        runLoopCallback();
    }

    void
    runLoopCallback() noexcept override {
        const bool retrying = prepared != 0;
        if (!retrying)
            PrepareBatch();
        while (submitted < prepared) {
            if (retry_deadline != Clock::time_point{} &&
                Clock::now() >= retry_deadline)
                return FailBatch(-EAGAIN);
            const int result = submit(&ring);
            if (result == -EINTR)
                continue;
            if (result == -EAGAIN && ScheduleRetry())
                return;
            if (result <= 0)
                return FailBatch(result < 0 ? result : -EIO);
            backoff = std::chrono::milliseconds(1);
            submitted += result;
            inflight += result;
        }
        submitted = prepared = 0;
        retry_deadline = {};
        // Arrivals during a retry could not start their own batch.
        if (retrying && waiting && !isLoopCallbackScheduled())
            event_base->runInLoop(this);
    }

    void
    handlerReady(uint16_t) noexcept override {
        uint64_t notifications;
        while (read(completion_fd, &notifications, sizeof(notifications)) < 0 &&
               errno == EINTR) {
        }
        // A late eventfd notification can outlive the retired ring.
        if (!initialized)
            return;
        unsigned head;
        io_uring_cqe* cqe;
        struct Completion {
            Request* request;
            int result;
        };
        std::array<Completion, kRingEntries> completed;
        size_t count = 0;
        io_uring_for_each_cqe(&ring, head, cqe) {
            completed[count++] = {
                static_cast<Request*>(io_uring_cqe_get_data(cqe)), cqe->res};
        }
        io_uring_cq_advance(&ring, count);
        inflight -= count;
        if (count && prepared && !failure)
            cancelTimeout();
        if (count && !failure && (waiting || prepared) &&
            !isLoopCallbackScheduled())
            event_base->runInLoop(this);
        for (size_t i = 0; i < count; ++i) {
            const auto [request, result] = completed[i];
            if (request->IsSync())
                --syncing;
            Complete(request, result, true);
        }
        if (failure && inflight == 0)
            CloseRing();
    }
};

IoUringExecutor::IoUringExecutor(int (*submit)(io_uring*))
    : impl_(std::make_unique<Impl>(submit)) {
}
IoUringExecutor::~IoUringExecutor() = default;

int
IoUringExecutor::Init(int (*register_eventfd)(io_uring*, int)) {
    return impl_->Init(register_eventfd);
}

folly::coro::Task<IoUringExecutor::Result>
IoUringExecutor::Submit(io_uring_sqe sqe,
                        folly::CancellationToken token,
                        LoadOrder order) {
    token = folly::cancellation_token_merge(
        std::move(token), co_await folly::coro::co_current_cancellation_token);
    if (token.isCancellationRequested())
        co_return Result{-ECANCELED, false};
    if (!SupportsEntry(sqe))
        co_return Result{-EINVAL, false};
    Impl::Request request{sqe, token, order};
    folly::CancellationCallback on_cancel(token,
                                          [this] { impl_->CancelWaiters(); });
    co_return co_await Impl::Submission{*impl_, request};
}
}  // namespace milvus::storage
#endif
