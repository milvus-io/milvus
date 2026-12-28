// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <algorithm>
#include <array>
#include <map>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/Common.h"
#include "common/EasyAssert.h"
#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "storage/LoadOverheadController.h"
#include "storage/ThreadPools.h"

namespace milvus::storage {

constexpr size_t kMinStreamSliceSize = 64 * 1024;
constexpr size_t kStreamSliceAlignment = 4 * 1024;
constexpr size_t kTailMergeGrace = 1 * 1024 * 1024;
constexpr size_t kFileStreamBufferMultiplier = 2;
// Encrypted reads may simultaneously retain ciphertext, decrypted plaintext,
// and the returned plaintext buffer.
constexpr size_t kEncryptedStreamBufferMultiplier = 3;

inline bool
IsStreamSliceSizeAligned(size_t slice_size) {
    return slice_size > 0 && slice_size % kStreamSliceAlignment == 0;
}

inline size_t
DefaultStreamSliceSize() {
    return DEFAULT_INDEX_FILE_SLICE_SIZE;
}

inline void
ThrowIfCancelled(const folly::CancellationToken& cancellation_token,
                 const std::string& operation) {
    if (cancellation_token.isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel, "{} cancelled", operation);
    }
}

/// A slice read from a V3 entry. `error` carries an exception captured in
/// the producer task so the consumer can rethrow instead of hanging.
struct StreamSliceResult {
    size_t slice_transient_bytes{0};
    std::vector<uint8_t> data;
    std::exception_ptr error = nullptr;
};

/// Byte budget for transient data that has been submitted for async work but
/// has not been consumed yet. Capacity 0 means unlimited.
///
/// Usage:
///   - Call Acquire(bytes) to block until budget is available.
///   - Call AcquireUntil(bytes, cancellation_token) to block until budget is
///     available or cancellation is requested.
///   - Call TryAcquire(bytes) for non-blocking replenish in refill loops.
///   - Call Release(bytes) after the transient data has been consumed.
///   - Oversized requests are allowed to run exclusively to guarantee progress.
class TransientMemoryBudget {
 public:
    static TransientMemoryBudget&
    GetLoadTransientBudget() {
        static TransientMemoryBudget instance;
        return instance;
    }

    static void
    SetLoadTransientBudgetBytes(size_t bytes) {
        GetLoadTransientBudget().SetCapacityBytes(bytes);
    }

    /// Block until enough budget is available. Safe to call when the calling
    /// thread has no inflight tasks (no risk of deadlock with channel pop).
    void
    Acquire(size_t bytes) {
        AcquireUntil(bytes, folly::CancellationToken{});
    }

    bool
    AcquireUntil(size_t bytes, const folly::CancellationToken& token) {
        {
            std::lock_guard lock(mu_);
            if (token.isCancellationRequested()) {
                return false;
            }
            if (!HasWaiters() && CanAcquireLocked(bytes)) {
                inflight_bytes_ += bytes;
                return true;
            }
        }

        // A callback can run inline on registration and waits for completion
        // on destruction. Both operations must happen outside mu_.
        Waiter waiter{bytes};
        folly::CancellationCallback callback(token, [&]() noexcept {
            std::lock_guard guard(mu_);
            waiter.cv.notify_one();
        });
        auto key = CurrentLoadSchedulingKey();
        std::unique_lock wait_lock(mu_);
        auto index = static_cast<size_t>(key.priority);
        auto& queue = pending_[index];
        auto it = queue.emplace(
            key.sequence ? key.sequence : OpContext{}.sequence_id, &waiter);
        auto cleanup = folly::makeGuard([&] {
            queue.erase(it);
            if (!HasWaiters()) {
                round_ = {};
            }
            WakeNext();
        });
        waiter.cv.wait(wait_lock, [&] {
            return token.isCancellationRequested() ||
                   (it == queue.begin() && NextClass() == index &&
                    CanAcquireLocked(bytes));
        });
        if (token.isCancellationRequested()) {
            return false;
        }
        round_.Consume(index);
        inflight_bytes_ += bytes;
        return true;
    }

    /// Try to claim budget. Returns true if under budget.
    /// Used in the refill loop where blocking could cause deadlock.
    bool
    TryAcquire(size_t bytes) {
        std::lock_guard<std::mutex> lock(mu_);
        // Refill must never block or bypass a queued reservation.
        if (!HasWaiters() && CanAcquireLocked(bytes)) {
            inflight_bytes_ += bytes;
            return true;
        }
        return false;
    }

    void
    Release(size_t bytes) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            AssertInfo(bytes <= inflight_bytes_,
                       "Transient memory budget over-release: release {}, "
                       "inflight {}",
                       bytes,
                       inflight_bytes_);
            inflight_bytes_ -= bytes;
            WakeNext();
        }
    }

    size_t
    CapacityBytes() const {
        std::lock_guard<std::mutex> lock(mu_);
        return CapacityBytesLocked();
    }

    void
    SetCapacityBytes(size_t bytes) {
        std::lock_guard<std::mutex> update_lock(capacity_update_mutex_);
        auto old_capacity = CapacityBytes();
        auto expanding =
            old_capacity != 0 && (bytes == 0 || bytes > old_capacity);
        auto& overhead_controller = LoadMemoryOverheadController::GetInstance();
        if (expanding && !overhead_controller.UpdateBudgetBytes(bytes)) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mu_);
            capacity_bytes_ = bytes;
            WakeNext();
        }
        if (!expanding) {
            overhead_controller.UpdateBudgetBytes(bytes);
        }
    }

    void
    NotifyCapacityUpdated() {
        std::lock_guard lock(mu_);
        WakeNext();
    }

 private:
    friend struct TransientMemoryBudgetTestAccess;

    TransientMemoryBudget() = default;

    explicit TransientMemoryBudget(size_t capacity_bytes)
        : capacity_bytes_(capacity_bytes) {
    }

    size_t
    CapacityBytesLocked() const {
        return capacity_bytes_;
    }

    bool
    CanAcquireLocked(size_t bytes) const {
        auto capacity_bytes = CapacityBytesLocked();
        if (capacity_bytes == 0) {
            return true;
        }
        if (bytes > capacity_bytes) {
            return inflight_bytes_ == 0;
        }
        return inflight_bytes_ <= capacity_bytes &&
               bytes <= capacity_bytes - inflight_bytes_;
    }

    struct Waiter {
        size_t bytes;
        std::condition_variable cv{};
    };

    bool
    HasWaiters() const noexcept {
        return !pending_[0].empty() || !pending_[1].empty() ||
               !pending_[2].empty();
    }

    size_t
    NextClass() const noexcept {
        return round_.Select([&](size_t i) { return !pending_[i].empty(); });
    }

    // Called with mu_ held. Leave space for the selected request even if
    // smaller requests fit, so large and exclusive loads can make progress.
    void
    WakeNext() {
        auto index = NextClass();
        if (index != pending_.size()) {
            auto* next = pending_[index].begin()->second;
            if (CanAcquireLocked(next->bytes)) {
                next->cv.notify_one();
            }
        }
    }

    std::mutex capacity_update_mutex_;
    mutable std::mutex mu_;
    LoadPriorityRound round_;
    std::array<std::multimap<uint64_t, Waiter*>, 3> pending_;
    size_t inflight_bytes_{0};
    size_t capacity_bytes_{0};
};

inline size_t
SaturatingMultiply(size_t value, size_t multiplier) {
    if (value == 0 || multiplier == 0) {
        return 0;
    }
    if (value > std::numeric_limits<size_t>::max() / multiplier) {
        return std::numeric_limits<size_t>::max();
    }
    return value * multiplier;
}

inline size_t
MaxEntryStreamTaskBytes() {
    return DefaultStreamSliceSize() + kTailMergeGrace;
}

inline size_t
EntryStreamTransientBytes(size_t stream_bytes, bool encrypted) {
    // This is the compatibility fallback for callers that cannot inspect a
    // concrete encrypted V3 directory. File-aware planning uses persisted
    // ciphertext slice sizes instead.
    auto buffer_multiplier =
        encrypted ? kEncryptedStreamBufferMultiplier : size_t{1};
    return SaturatingMultiply(stream_bytes, buffer_multiplier);
}

inline size_t
EntryStreamMaxTransientBytes(size_t total_transient_bytes,
                             size_t max_task_transient_bytes,
                             size_t live_worker_count = 0) {
    if (total_transient_bytes == 0 || max_task_transient_bytes == 0) {
        return 0;
    }

    auto configured_threads =
        std::max(milvus::ComputeThreadPoolMaxThreads(
                     milvus::HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.load()),
                 milvus::ComputeThreadPoolMaxThreads(
                     milvus::LOW_PRIORITY_THREAD_CORE_COEFFICIENT.load()));
    auto& high_pool =
        milvus::ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::HIGH);
    auto& low_pool =
        milvus::ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::LOW);
    auto max_tasks =
        std::max({static_cast<size_t>(configured_threads),
                  std::max(high_pool.GetThreadNum(), low_pool.GetThreadNum()),
                  live_worker_count});
    auto pool_bound = SaturatingMultiply(max_task_transient_bytes, max_tasks);
    auto capacity =
        TransientMemoryBudget::GetLoadTransientBudget().CapacityBytes();
    auto budget_bound =
        capacity == 0 ? pool_bound
                      : std::min(std::max(capacity, max_task_transient_bytes),
                                 pool_bound);
    return std::min(total_transient_bytes, budget_bound);
}

}  // namespace milvus::storage
