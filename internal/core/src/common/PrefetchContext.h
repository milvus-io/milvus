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

#include <folly/CancellationToken.h>

#include "common/OpContext.h"
#include "log/Log.h"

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

// Warming a cache cell records physical reads even when the consumer skips it.
// Raw columns and temporary vector readers drop their pins, so the consumer
// accounts its own logical scan. A reader that keeps its pin calls
// AccountRetainedPin() to publish the logical bytes before evaluation.
class ScopedPrefetchOpContext {
 public:
    ScopedPrefetchOpContext(milvus::OpContext* parent,
                            const folly::CancellationToken& prefetch_token = {})
        : parent_(parent),
          has_context_(parent != nullptr || prefetch_token.canBeCancelled()) {
        if (!has_context_) {
            return;
        }
        if (parent_ != nullptr) {
            if (parent_->cancellation_token.canBeCancelled() &&
                prefetch_token.canBeCancelled()) {
                ctx.cancellation_token = folly::cancellation_token_merge(
                    parent_->cancellation_token, prefetch_token);
            } else if (prefetch_token.canBeCancelled()) {
                ctx.cancellation_token = prefetch_token;
            } else {
                ctx.cancellation_token = parent_->cancellation_token;
            }
            ctx.build_id = parent_->build_id;
            ctx.runtime_load_priority = parent_->runtime_load_priority;
            ctx.coload_fields = parent_->coload_fields;
            ctx.pinned_segment_state = parent_->pinned_segment_state;
            ctx.pinned_state_owner = parent_->pinned_state_owner;
            ctx.trace_context = parent_->trace_context;
            ctx.trace_span = parent_->trace_span;
        } else {
            ctx.cancellation_token = prefetch_token;
        }
    }

    ScopedPrefetchOpContext(const ScopedPrefetchOpContext&) = delete;
    ScopedPrefetchOpContext&
    operator=(const ScopedPrefetchOpContext&) = delete;

    ~ScopedPrefetchOpContext() {
        if (parent_ != nullptr) {
            const auto cold = ctx.storage_usage.scanned_cold_bytes.load(
                std::memory_order_relaxed);
            if (cold > 0) {
                parent_->storage_usage.scanned_cold_bytes.fetch_add(
                    cold, std::memory_order_relaxed);
            }
        }
    }

    // A retained scalar reader serves demand from this same pin.
    void
    AccountRetainedPin() {
        if (parent_) {
            parent_->storage_usage.scanned_total_bytes.fetch_add(
                ctx.storage_usage.scanned_total_bytes.exchange(
                    0, std::memory_order_relaxed),
                std::memory_order_relaxed);
        }
    }

    milvus::OpContext*
    get() noexcept {
        return has_context_ ? &ctx : nullptr;
    }

    milvus::OpContext ctx;

 private:
    milvus::OpContext* parent_;
    bool has_context_;
};

}  // namespace milvus
