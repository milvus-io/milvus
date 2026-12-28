// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <folly/ScopeGuard.h>
#include <folly/futures/Future.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <variant>

#include "common/OpContext.h"
#include "common/Types.h"
#include "index/Index.h"
#include "index/VectorIndex.h"
#include "segcore/Utils.h"

namespace milvus::segcore {

// Snapshots share validation only while they share the same immutable slot.
class ServingArtifactValidation {
 public:
    template <typename Validate>
    void
    ValidateOnce(OpContext* op_ctx, Validate validate) {
        if (validated_.load(std::memory_order_acquire)) {
            return;
        }
        const auto check_cancelled = [op_ctx] {
            if (op_ctx &&
                op_ctx->cancellation_token.isCancellationRequested()) {
                ThrowInfo(FollyCancel, "required index validation cancelled");
            }
        };
        std::unique_lock lock(mutex_, std::defer_lock);
        do {
            check_cancelled();
        } while (!lock.try_lock_for(std::chrono::milliseconds(10)));
        check_cancelled();
        if (!validated_.load(std::memory_order_relaxed)) {
            validate();
            check_cancelled();
            validated_.store(true, std::memory_order_release);
        }
    }

 private:
    std::timed_mutex mutex_;
    std::atomic<bool> validated_{false};
};

// Snapshots copy the handle. Only cold slots need a shared initializer, and
// replacing an index never changes the handle held by a running query.
template <typename T>
class SealedIndexSlot {
 public:
    using Slot = index::CacheIndexPtr<T>;
    using Factory = std::function<Slot(OpContext*)>;

    SealedIndexSlot() = default;
    SealedIndexSlot(Slot slot) : state_(std::move(slot)) {
    }
    SealedIndexSlot(int64_t segment_id, Factory factory)
        : state_(std::make_shared<Pending>(segment_id, std::move(factory))) {
    }

    explicit operator bool() const {
        if (auto* slot = std::get_if<Slot>(&state_)) {
            return *slot != nullptr;
        }
        return std::get<std::shared_ptr<Pending>>(state_) != nullptr;
    }

    const std::shared_ptr<ServingArtifactValidation>&
    Validation() const {
        return validation_;
    }

    void
    EnableServingArtifactValidation() {
        validation_ = std::make_shared<ServingArtifactValidation>();
    }

    const Slot&
    Get(OpContext* ctx) const {
        if (auto* slot = std::get_if<Slot>(&state_)) {
            return *slot;
        }
        auto& pending = *std::get<std::shared_ptr<Pending>>(state_);
        if (!pending.ready.load(std::memory_order_acquire)) {
            pending.Initialize(ctx);
        }
        return pending.slot;
    }

    // Retirement must neither start I/O nor wait for a query doing I/O.
    Slot
    Peek() const {
        if (auto* slot = std::get_if<Slot>(&state_)) {
            return *slot;
        }
        auto& pending = *std::get<std::shared_ptr<Pending>>(state_);
        return pending.ready.load(std::memory_order_acquire) ? pending.slot
                                                             : nullptr;
    }

    auto
    Pin(OpContext* ctx) const {
        return cachinglayer::SemiInlineGet(Get(ctx)->PinCells(ctx, {0}));
    }

    void
    CancelWarmup() const {
        if (auto slot = Peek()) {
            slot->CancelWarmup();
        }
    }

#ifdef MILVUS_UNIT_TEST
    size_t
    TestWaiterCount() const {
        auto& pending = *std::get<std::shared_ptr<Pending>>(state_);
        std::lock_guard lock(pending.mutex);
        // The initializer and in_flight each hold one reference.
        return pending.in_flight ? pending.in_flight.use_count() - 2 : 0;
    }
#endif

 private:
    struct Pending {
        Pending(int64_t segment_id, Factory factory)
            : segment_id(segment_id), factory(std::move(factory)) {
        }

        // Each waiter holds its own attempt until it consumes the result.
        // A later retry cannot overwrite a failure it has not seen yet.
        struct Attempt {
            std::condition_variable done;
            std::exception_ptr failure;
        };

        void
        Initialize(OpContext* ctx) {
            std::unique_lock lock(mutex);
            CheckCancellation(ctx, segment_id, "creating index slot");
            while (in_flight) {
                auto attempt = in_flight;
                do {
                    attempt->done.wait_for(lock, std::chrono::milliseconds(10));
                    CheckCancellation(
                        ctx, segment_id, "waiting for index slot");
                } while (in_flight == attempt);
                if (attempt->failure) {
                    std::rethrow_exception(attempt->failure);
                }
                // If the initializer was cancelled, compete for the next
                // attempt without propagating that request's cancellation.
            }
            if (ready.load(std::memory_order_relaxed)) {
                return;
            }

            auto attempt = std::make_shared<Attempt>();
            in_flight = attempt;
            lock.unlock();
            auto finish = folly::makeGuard([&] {
                {
                    std::lock_guard guard(mutex);
                    in_flight.reset();
                }
                attempt->done.notify_all();
            });

            try {
                auto created = factory(ctx);
                CheckCancellation(ctx, segment_id, "creating index slot");
                slot = std::move(created);
                factory = nullptr;
                ready.store(true, std::memory_order_release);
            } catch (const folly::FutureCancellation&) {
                throw;
            } catch (const SegcoreError& error) {
                if (error.get_error_code() != ErrorCode::FollyCancel) {
                    attempt->failure = std::current_exception();
                }
                throw;
            } catch (...) {
                attempt->failure = std::current_exception();
                throw;
            }
        }

        const int64_t segment_id;
        std::mutex mutex;
        std::shared_ptr<Attempt> in_flight;
        Factory factory;
        Slot slot;
        std::atomic<bool> ready{false};
    };

    std::variant<Slot, std::shared_ptr<Pending>> state_;
    std::shared_ptr<ServingArtifactValidation> validation_ = nullptr;
};

using IndexSlot = SealedIndexSlot<index::IndexBase>;

struct SealedIndexingEntry {
    MetricType metric_type_;
    IndexSlot indexing_;
    std::shared_ptr<ServingArtifactValidation> validation_ = nullptr;
};

using SealedIndexingEntryPtr = std::shared_ptr<SealedIndexingEntry>;

}  // namespace milvus::segcore
