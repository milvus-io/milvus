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

#include <atomic>
#include <memory>
#include <optional>

#include <folly/CancellationToken.h>

#include "common/OpContext.h"
#include "log/Log.h"
#include "monitor/QueryMetrics.h"

namespace milvus {

// Optional warm reads may fail under cache pressure. The demand read below
// them still returns its original data or error to the query.
template <typename Fn>
bool
TryPrefetch(Fn&& fn) {
    try {
        fn();
        return true;
    } catch (const std::exception& e) {
        LOG_DEBUG("Speculative prefetch failed: {}", e.what());
    } catch (...) {
        LOG_DEBUG("Speculative prefetch failed");
    }
    return false;
}

// Hints share their request's sequence so the first demand pin can claim its
// own prefetched miss. Physical cold bytes travel up speculative scopes only.
// The request's logical counters change on demand or a successful retained pin.
class ScopedPrefetchOpContext {
 public:
    struct DetachedTag {};
    static constexpr DetachedTag kDetached{};

    ScopedPrefetchOpContext(milvus::OpContext* parent,
                            const folly::CancellationToken& prefetch_token = {})
        : ctx(prefetch_token,
              parent ? std::make_optional(parent->sequence_id) : std::nullopt),
          parent_(parent) {
        ctx.speculative = true;
        if (parent_ != nullptr) {
            if (parent_->cancellation_token.canBeCancelled() &&
                prefetch_token.canBeCancelled()) {
                ctx.cancellation_token = folly::cancellation_token_merge(
                    parent_->cancellation_token, prefetch_token);
            } else if (!prefetch_token.canBeCancelled()) {
                ctx.cancellation_token = parent_->cancellation_token;
            }
            CopyMetadataFrom(*parent_);
        }
    }

    // Snapshot metadata from source without retaining a pointer to it, so
    // background prefetch tasks that may outlive source publish physical cold
    // bytes directly without dereferencing source after submission.
    ScopedPrefetchOpContext(DetachedTag,
                            const milvus::OpContext* source,
                            const folly::CancellationToken& prefetch_token = {})
        : ctx(prefetch_token,
              source ? std::make_optional(source->sequence_id) : std::nullopt),
          parent_(nullptr) {
        ctx.speculative = true;
        if (source != nullptr) {
            CopyMetadataFrom(*source);
        }
    }

    static std::shared_ptr<ScopedPrefetchOpContext>
    MakeDetached(const milvus::OpContext* source,
                 const folly::CancellationToken& prefetch_token = {}) {
        return std::make_shared<ScopedPrefetchOpContext>(
            kDetached, source, prefetch_token);
    }

    ScopedPrefetchOpContext(const ScopedPrefetchOpContext&) = delete;
    ScopedPrefetchOpContext&
    operator=(const ScopedPrefetchOpContext&) = delete;

    ~ScopedPrefetchOpContext() {
        PublishColdBytes(ctx.storage_usage.scanned_cold_bytes.load(
            std::memory_order_relaxed));
    }

    // Keep physical reads for the whole scope. Only the retained reader's
    // logical counters start fresh, since it can claim a miss from the probe.
    milvus::OpContext*
    BeginRetainedPin() {
        ctx.retained_cold_bytes.store(0, std::memory_order_relaxed);
        ctx.storage_usage.scanned_total_bytes.store(0,
                                                    std::memory_order_relaxed);
        ctx.retain_prefetch_pin = true;
        return &ctx;
    }

    // Only called after the reader successfully retained its pin. On failure
    // the destructor still publishes any physical reads, without a logical scan.
    void
    AccountRetainedPin() {
        if (!ctx.retain_prefetch_pin) {
            return;
        }
        ctx.retain_prefetch_pin = false;
        if (!parent_ || parent_->speculative) {
            return;
        }
        const auto total = ctx.storage_usage.scanned_total_bytes.load(
            std::memory_order_relaxed);
        if (total == 0) {
            return;
        }
        parent_->storage_usage.scanned_total_bytes.fetch_add(
            total, std::memory_order_relaxed);
        // CacheSlot claims a miss once, even if a previous hint loaded it
        // or a concurrent demand pin consumed it before the reader did.
        parent_->storage_usage.scanned_cold_bytes.fetch_add(
            ctx.retained_cold_bytes.load(std::memory_order_relaxed),
            std::memory_order_relaxed);
    }

    milvus::OpContext*
    get() noexcept {
        return &ctx;
    }

    milvus::OpContext ctx;

 private:
    void
    CopyMetadataFrom(const milvus::OpContext& source) {
        ctx.build_id = source.build_id;
        ctx.runtime_load_priority = source.runtime_load_priority;
        ctx.coload_fields = source.coload_fields;
        ctx.pinned_segment_state = source.pinned_segment_state;
        ctx.pinned_state_owner = source.pinned_state_owner;
        ctx.trace_context = source.trace_context;
        ctx.trace_span = source.trace_span;
        ctx.prefetch_stop_token = source.prefetch_stop_token;
    }

    void
    PublishColdBytes(int64_t bytes) {
        if (bytes <= 0) {
            return;
        }
        if (parent_ && parent_->speculative) {
            parent_->storage_usage.scanned_cold_bytes.fetch_add(
                bytes, std::memory_order_relaxed);
        } else {
            milvus::monitor::ObservePrefetchColdBytes(bytes);
        }
    }

    milvus::OpContext* parent_;
};

}  // namespace milvus
