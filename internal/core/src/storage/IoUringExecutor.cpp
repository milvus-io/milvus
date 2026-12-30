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
#include <cassert>
#include <cerrno>
#include <chrono>
#include <coroutine>
#include <exception>
#include <fcntl.h>
#include <future>
#include <latch>
#include <new>
#include <system_error>
#include <thread>
#include <utility>

#include "common/EasyAssert.h"
#include <boost/intrusive/set.hpp>
#include "folly/CancellationToken.h"
#include "folly/File.h"
#include "folly/ScopeGuard.h"
#include "folly/io/async/EventBase.h"
#include "folly/io/async/EventBaseManager.h"
#include "folly/io/async/IoUringBackend.h"
#include "folly/system/ThreadName.h"
#include "log/Log.h"

namespace milvus::storage {

namespace {
constexpr size_t kMaxInflight = 128;
constexpr size_t kDefaultMaxInflight = 64;
// Folly batches EventBase wakeups alongside file operations.
constexpr unsigned kRingEntries = 2 * kMaxInflight;
std::atomic<size_t> max_inflight{kDefaultMaxInflight};

// Folly collapses setup failures into NotAvailable and opens its timer fd
// before ring creation. Probe first so a disabled kernel returns its errno
// without constructing the backend. Only the worker's ring stays open.
int
CheckKernelSupport() noexcept {
    io_uring ring{};
    io_uring_params params{};
    params.flags = IORING_SETUP_CQSIZE;
    params.cq_entries = kRingEntries;
    const int result = io_uring_queue_init_params(kRingEntries, &ring, &params);
    if (result < 0)
        return result == -EINVAL ? -EOPNOTSUPP : result;
    auto cleanup = folly::makeGuard([&] { io_uring_queue_exit(&ring); });
    // Folly opens a socket pair and a raw timer fd before creating its ring.
    // Check that footprint now to avoid leaking the timer on EMFILE.
    std::array<folly::File, 3> extra_fds;
    for (auto& fd : extra_fds) {
        const int copy = ::fcntl(ring.ring_fd, F_DUPFD_CLOEXEC, 0);
        if (copy < 0)
            return -errno;
        fd = folly::File(copy, true);
    }

    // Older kernels can create a ring without supporting non-vectored writes.
    constexpr unsigned count = IORING_OP_LAST;
    alignas(io_uring_probe) unsigned char
        buffer[sizeof(io_uring_probe) + count * sizeof(io_uring_probe_op)]{};
    auto* probe = reinterpret_cast<io_uring_probe*>(buffer);
    const int rc = io_uring_register_probe(&ring, probe, count);
    if (rc < 0)
        return rc == -EINVAL ? -EOPNOTSUPP : rc;
    if (!io_uring_opcode_supported(probe, IORING_OP_POLL_ADD) ||
        !io_uring_opcode_supported(probe, IORING_OP_READ) ||
        !io_uring_opcode_supported(probe, IORING_OP_WRITE) ||
        !io_uring_opcode_supported(probe, IORING_OP_FSYNC) ||
        !io_uring_opcode_supported(probe, IORING_OP_OPENAT) ||
        !io_uring_opcode_supported(probe, IORING_OP_CLOSE))
        return -EOPNOTSUPP;

    // A sandbox can allow setup and registration but deny io_uring_enter.
    // Check before Folly starts its long-lived timer and signal polls.
    io_uring_prep_nop(io_uring_get_sqe(&ring));
    // The kernel may have consumed the NOP before the signal arrived.
    int submitted;
    do {
        submitted = io_uring_submit_and_wait(&ring, 1);
    } while (submitted == -EINTR);
    if (submitted < 0)
        return submitted;
    io_uring_cqe* cqe = nullptr;
    int ready;
    do {
        ready = io_uring_wait_cqe(&ring, &cqe);
    } while (ready == -EINTR);
    return ready < 0 ? ready : cqe->res;
}

// Folly 2026.04.20 retries a failed startup poll during cleanup and
// waits for it to fire. These options need only the two internal polls
// from delayedInit(). No user request exists until both are installed.
class FileIoBackend final : public folly::IoUringBackend {
    static Options
    MakeOptions() {
        Options ring;
        ring.setSqeSize(kRingEntries)
            .setCapacity(kRingEntries)
            .setMaxSubmit(kRingEntries);
        return ring;
    }

 public:
    FileIoBackend() : IoUringBackend(MakeOptions()) {
        // Folly also checks errno for EINTR. An interrupted sleep can leave
        // it set even when liburing returns a different negative error.
        setPollLoopHook({.preLoopHook = [](void*) { errno = 0; },
                         .postLoopHook = &AfterPoll,
                         .hookCtx = this});
    }

    bool
    InstallPolls() {
        needsDelayedInit_ = false;
        const bool timer_added = addTimerFd();
        if (timer_added && addSignalFds())
            return true;
        // Discard the unsubmitted poll as the base closes this ring.
        waitingToSubmit_ = 0;
        LOG_WARN("io_uring unavailable while installing the Folly {} poll",
                 timer_added ? "signal" : "timer");
        return false;
    }

 private:
    static void
    AfterPoll(void* context, int events) {
        auto& io = *static_cast<FileIoBackend*>(context);
        if (!io.waitingToSubmit_)
            return;
        // Folly 2026.04.20 can miss a short submit if its next syscall fails.
        // With one submitter and no SQPOLL, the SQ head is authoritative.
        const auto left = io_uring_sq_ready(io.ioRingPtr());
        const auto previous = std::exchange(io.waitingToSubmit_, left);
        // Folly retries inside its blocking poll loop on repeated EAGAIN.
        if (events == 0 && left == previous)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
};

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
        limit > 0 && limit <= kMaxInflight ? limit : kDefaultMaxInflight,
        std::memory_order_relaxed);
}

/** @brief All queue state belongs to the EventBase thread; requests borrow
 * suspended coroutine frames until their completion is posted.
 */
struct IoUringExecutor::Impl final : folly::EventBase::LoopCallback {
    // Weights are ordered Urgent, High, Low. The enum follows the wire values.
    static constexpr size_t
    PriorityIndex(LoadSchedulingPriority priority) noexcept {
        if (priority == LoadSchedulingPriority::Urgent)
            return 0;
        return priority == LoadSchedulingPriority::High ? 1 : 2;
    }

    struct Request final : folly::IoSqeBase {
        Impl& owner;
        Request(Impl& impl,
                const io_uring_sqe& entry,
                const folly::CancellationToken& cancel,
                LoadOrder load)
            : owner(impl), sqe(entry), token(cancel), order(load) {
        }

        // Folly installs user_data after this call. Keep the original opcode,
        // offset and ioprio, including IDLE for low-priority writes.
        void
        processSubmit(io_uring_sqe* entry) noexcept override {
            *entry = sqe;
            if (owner.prepare_for_test)
                owner.prepare_for_test(*entry);
        }

        void
        callback(const io_uring_cqe* cqe) noexcept override {
            owner.OnCompletion(this, cqe->res);
        }
        void
        callbackCancelled(const io_uring_cqe* cqe) noexcept override {
            callback(cqe);
        }

        // The SQE and token live in the suspended Submit coroutine.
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
        Request& request;

        bool
        await_ready() const noexcept {
            return false;
        }

        void
        await_suspend(std::coroutine_handle<> continuation) const noexcept {
            request.continuation = continuation;
            request.owner.event_base->runInEventBaseThread(
                [&req = request] { req.owner.Enqueue(&req); });
        }

        Result
        await_resume() const noexcept {
            return request.result;
        }
    };
    std::function<void(io_uring_sqe&)> prepare_for_test;
    folly::IoUringBackend* backend{nullptr};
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
    size_t inflight{0};

    ~Impl() override {
        assert(worker.get_id() != std::this_thread::get_id());
        if (event_base) {
            event_base->runInEventBaseThreadAndWait([this] {
                assert(waiting == 0 && inflight == 0);
                cancelLoopCallback();
            });
            event_base->terminateLoopSoon();
            stop_requested.count_down();
        }
        if (worker.joinable())
            worker.join();
    }

    // The event loop and file operations share the one kernel ring.
    void
    Run(std::promise<bool> ready) {
        std::unique_ptr<folly::EventBase> base;
        try {
            folly::setThreadName("MILVUS_URING");
            auto io = std::make_unique<FileIoBackend>();
            if (!io->InstallPolls()) {
                ready.set_value(false);
                return;
            }
            folly::EventBase::Options options;
            options.setSkipTimeMeasurement(true);
            options.setBackendFactory([&io] { return std::move(io); });
            base = std::make_unique<folly::EventBase>(std::move(options));
            folly::EventBaseManager::get()->setEventBase(base.get(), false);
            backend = static_cast<folly::IoUringBackend*>(base->getBackend());
            event_base = base.get();
        } catch (...) {
            ready.set_exception(std::current_exception());
            return;
        }
        ready.set_value(true);
        event_base->loopForever();
        // The loop may exit before terminateLoopSoon finishes using the base.
        stop_requested.wait();
        folly::EventBaseManager::get()->clearEventBase();
    }

    bool
    Start() {
        std::promise<bool> ready;
        auto started = ready.get_future();
        worker = std::thread(&Impl::Run, this, std::move(ready));
        return started.get();
    }

    // Resuming may immediately release the coroutine frame; never touch it afterward.
    static void
    Complete(Request* request, int res, bool received_cqe = false) noexcept {
        request->result = {res, received_cqe};
        request->continuation.resume();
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
        if (!waiting && !inflight)
            ResetRounds();
        // Boost inserts before upper_bound, preserving FIFO for equal sequences.
        auto& queues = request->IsSync() ? sync_pending : pending;
        queues[PriorityIndex(request->order.priority)].insert(*request);
        ++waiting;
        if (inflight < max_inflight.load(std::memory_order_relaxed) &&
            !isLoopCallbackScheduled())
            event_base->runInLoop(this);
    }

    bool
    RemoveIfCancelled(Queue& queue, Queue::iterator it) noexcept {
        if (it == queue.end() || !it->token.isCancellationRequested())
            return false;
        auto* request = &*it;
        queue.erase(it);
        --waiting;
        Complete(request, -ECANCELED);
        return true;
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
                    for (auto it = queue.begin(); it != queue.end();)
                        RemoveIfCancelled(queue, it++);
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
            // Only ties and blocked syncs let a waiter affect another request's turn.
            const bool sync_blocked = !sync.empty() && syncing >= sync_limit;
            if ((tied || sync_blocked) &&
                (RemoveIfCancelled(io, io.begin()) ||
                 RemoveIfCancelled(sync, sync.begin())))
                continue;
            const bool use_io =
                tied ? sync_tie_wins[next.priority] >= sync_limit
                     : !io.empty() &&
                           (sync.empty() || *io.begin() < *sync.begin());
            Queue* queue = use_io ? &io : &sync;
            if (!use_io && sync_blocked) {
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
    OnCompletion(Request* request, int result) noexcept {
        --inflight;
        if (request->IsSync())
            --syncing;
        if (waiting && !isLoopCallbackScheduled())
            event_base->runInLoop(this);
        Complete(request, result, true);
    }

    void
    runLoopCallback() noexcept override {
        const auto current = GetLoadSchedulingWeights();
        if (weights != current) {
            weights = current;
            ResetRounds();
        }
        const auto limit = max_inflight.load(std::memory_order_relaxed);
        // Leave room for a non-sync request unless all I/O is serial.
        const auto sync_limit = limit == 1 ? 1 : std::min(kMaxSyncs, limit - 1);
        while (inflight < limit) {
            auto* request = Pop(sync_limit);
            if (!request)
                break;
            if (request->IsSync())
                ++syncing;
            ++inflight;
            backend->submitNextLoop(*request);
        }
    }
};

IoUringExecutor::IoUringExecutor() : impl_(std::make_unique<Impl>()) {
}
IoUringExecutor::~IoUringExecutor() = default;

std::unique_ptr<IoUringExecutor>
IoUringExecutor::TryCreate() {
    const int rc = CheckKernelSupport();
    if (rc == -ENOSYS || rc == -EPERM || rc == -EACCES || rc == -EOPNOTSUPP) {
        LOG_WARN("io_uring unavailable after kernel probe (error {}): {}",
                 -rc,
                 std::error_code(-rc, std::generic_category()).message());
        return nullptr;
    }
    if (rc < 0)
        ThrowInfo(rc == -ENOMEM ? ErrorCode::MemAllocateFailed
                                : ErrorCode::FileWriteFailed,
                  "Cannot initialize io_uring: {}",
                  std::error_code(-rc, std::generic_category()).message());

    try {
        auto executor = std::unique_ptr<IoUringExecutor>(new IoUringExecutor());
        if (!executor->impl_->Start())
            return nullptr;
        return executor;
    } catch (const folly::IoUringBackend::NotAvailable& error) {
        LOG_WARN("Folly io_uring backend unavailable: {}", error.what());
        return nullptr;
    } catch (const std::bad_alloc&) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "Cannot allocate io_uring executor");
    } catch (const std::exception& error) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Cannot start io_uring EventBase: {}",
                  error.what());
    }
}

void
IoUringExecutor::SetPrepareHookForTest(
    std::function<void(io_uring_sqe&)> hook) {
    impl_->prepare_for_test = std::move(hook);
}

folly::coro::Task<IoUringExecutor::Result>
IoUringExecutor::Submit(io_uring_sqe sqe, LoadOrder order) {
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    if (token.isCancellationRequested())
        co_return Result{-ECANCELED, false};
    if (!SupportsEntry(sqe))
        co_return Result{-EINVAL, false};
    Impl::Request request{*impl_, sqe, token, order};
    folly::CancellationCallback on_cancel(token,
                                          [this] { impl_->CancelWaiters(); });
    co_return co_await Impl::Submission{request};
}
}  // namespace milvus::storage
#endif
