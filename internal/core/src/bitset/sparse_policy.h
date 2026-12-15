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
#include <cstddef>
#include <cstdint>
#include <limits>

namespace milvus {
namespace bitset {

using SparseBitsetDebugLogFn = void (*)(const char* event,
                                        const char* reason,
                                        int64_t segment_id,
                                        size_t universe,
                                        size_t exception_count,
                                        size_t exception_cap,
                                        bool default_bit);

inline std::atomic<SparseBitsetDebugLogFn>&
SparseBitsetDebugLoggerSlot() noexcept {
    static std::atomic<SparseBitsetDebugLogFn> slot{nullptr};
    return slot;
}

inline void
SetSparseBitsetDebugLogger(SparseBitsetDebugLogFn fn) noexcept {
    SparseBitsetDebugLoggerSlot().store(fn, std::memory_order_release);
}

inline SparseBitsetDebugLogFn
GetSparseBitsetDebugLogger() noexcept {
    return SparseBitsetDebugLoggerSlot().load(std::memory_order_acquire);
}

inline void
EmitSparseBitsetDebugLog(const char* event,
                         const char* reason,
                         int64_t segment_id,
                         size_t universe,
                         size_t exception_count,
                         size_t exception_cap,
                         bool default_bit) noexcept {
    if (auto fn = GetSparseBitsetDebugLogger()) {
        fn(event,
           reason,
           segment_id,
           universe,
           exception_count,
           exception_cap,
           default_bit);
    }
}

namespace detail {

struct SparseBitsetPolicyState {
    bool active = false;
    size_t target_size = 0;
    size_t exception_cap = 0;
    int64_t segment_id = -1;
};

inline SparseBitsetPolicyState&
CurrentSparseBitsetPolicyState() noexcept {
    thread_local SparseBitsetPolicyState state;
    return state;
}

}  // namespace detail

inline bool
CanUseSparseBitsetUniverse(size_t universe, size_t exception_cap) noexcept {
    return universe <=
               static_cast<size_t>(std::numeric_limits<int32_t>::max()) &&
           exception_cap <= universe;
}

inline bool
TryMatchSparseBitsetPolicy(size_t size,
                           size_t& out_cap,
                           int64_t& out_segment_id) noexcept {
    const auto& state = detail::CurrentSparseBitsetPolicyState();
    if (!state.active || size == 0 || state.target_size != size ||
        !CanUseSparseBitsetUniverse(size, state.exception_cap)) {
        return false;
    }
    out_cap = state.exception_cap;
    out_segment_id = state.segment_id;
    return true;
}

class ScopedSparseBitsetPolicy {
 public:
    ScopedSparseBitsetPolicy(size_t target_size,
                             size_t exception_cap,
                             int64_t segment_id = -1) noexcept
        : prev_(detail::CurrentSparseBitsetPolicyState()) {
        if (target_size > 0 &&
            CanUseSparseBitsetUniverse(target_size, exception_cap)) {
            detail::CurrentSparseBitsetPolicyState() = {
                true, target_size, exception_cap, segment_id};
        } else {
            detail::CurrentSparseBitsetPolicyState() = {};
        }
    }

    ~ScopedSparseBitsetPolicy() noexcept {
        detail::CurrentSparseBitsetPolicyState() = prev_;
    }

    ScopedSparseBitsetPolicy(const ScopedSparseBitsetPolicy&) = delete;
    ScopedSparseBitsetPolicy&
    operator=(const ScopedSparseBitsetPolicy&) = delete;

 private:
    detail::SparseBitsetPolicyState prev_;
};

class ScopedSparseBitsetPolicySuppression {
 public:
    ScopedSparseBitsetPolicySuppression() noexcept
        : prev_(detail::CurrentSparseBitsetPolicyState()) {
        detail::CurrentSparseBitsetPolicyState().active = false;
    }

    ~ScopedSparseBitsetPolicySuppression() noexcept {
        detail::CurrentSparseBitsetPolicyState() = prev_;
    }

    ScopedSparseBitsetPolicySuppression(
        const ScopedSparseBitsetPolicySuppression&) = delete;
    ScopedSparseBitsetPolicySuppression&
    operator=(const ScopedSparseBitsetPolicySuppression&) = delete;

 private:
    detail::SparseBitsetPolicyState prev_;
};

}  // namespace bitset
}  // namespace milvus
