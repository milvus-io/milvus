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
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include "common.h"
#include "detail/maybe_vector.h"
#include "sparse_policy.h"

namespace milvus {
namespace bitset {

namespace detail {

inline int32_t*
GetSparseRadixScratch(const size_t n,
                      std::unique_ptr<int32_t[]>& transient_owner) {
    static constexpr size_t kMaxThreadLocalInts = 262144;  // 1 MiB per thread
    struct TlsScratchBuffer {
        std::unique_ptr<int32_t[]> ptr;
        size_t cap = 0;
    };
    thread_local TlsScratchBuffer tls;
    if (n <= kMaxThreadLocalInts) {
        if (n > tls.cap) {
            size_t new_cap = std::max<size_t>(4096, std::bit_ceil(n));
            new_cap = std::min<size_t>(new_cap, kMaxThreadLocalInts);
            tls.ptr.reset(new int32_t[new_cap]);
            tls.cap = new_cap;
        }
        return tls.ptr.get();
    }
    transient_owner.reset(new int32_t[n]);
    return transient_owner.get();
}

// Fast 8-wide zero-write scan for the common no-duplicate case, followed by
// branchless in-place compaction only if duplicates are present.
inline void
DeduplicateSortedInPlace(std::vector<int32_t>& vec) {
    const size_t n = vec.size();
    if (n <= 1) {
        return;
    }
    int32_t* __restrict data = vec.data();
    size_t first_dup = n;
    size_t i = 1;
    for (; i + 8 <= n; i += 8) {
        const uint32_t eq =
            static_cast<uint32_t>(data[i + 0] == data[i - 1]) |
            (static_cast<uint32_t>(data[i + 1] == data[i + 0]) << 1) |
            (static_cast<uint32_t>(data[i + 2] == data[i + 1]) << 2) |
            (static_cast<uint32_t>(data[i + 3] == data[i + 2]) << 3) |
            (static_cast<uint32_t>(data[i + 4] == data[i + 3]) << 4) |
            (static_cast<uint32_t>(data[i + 5] == data[i + 4]) << 5) |
            (static_cast<uint32_t>(data[i + 6] == data[i + 5]) << 6) |
            (static_cast<uint32_t>(data[i + 7] == data[i + 6]) << 7);
        if (eq != 0) {
            first_dup = i + static_cast<size_t>(std::countr_zero(eq));
            break;
        }
    }
    if (first_dup == n) {
        for (; i < n; ++i) {
            if (data[i] == data[i - 1]) {
                first_dup = i;
                break;
            }
        }
    }
    if (first_dup == n) {
        return;
    }
    size_t out = first_dup;
    int32_t prev = data[first_dup - 1];
    for (size_t j = first_dup + 1; j < n; ++j) {
        const int32_t v = data[j];
        data[out] = v;
        out += static_cast<size_t>(v != prev);
        prev = v;
    }
    vec.resize(out);
}

// Single-pass branchless copy + deduplicate when active radix pass count is odd.
inline void
CopyAndDeduplicateSorted(const int32_t* __restrict src,
                         const size_t n,
                         std::vector<int32_t>& dst_vec) {
    int32_t* __restrict dst = dst_vec.data();
    int32_t prev = src[0];
    dst[0] = prev;
    size_t out = 1;
    for (size_t i = 1; i < n; ++i) {
        const int32_t v = src[i];
        dst[out] = v;
        out += static_cast<size_t>(v != prev);
        prev = v;
    }
    dst_vec.resize(out);
}

// 8-bit LSD Radix Sort (256 buckets): keeps all 256 active write-stream cache
// lines (16 KiB) + 3 KiB histogram resident in L1d for medium and large inputs.
inline void
RadixSort8AndDedup(std::vector<int32_t>& vec) {
    const size_t n = vec.size();
    uint32_t count0[256] = {0};
    uint32_t count1[256] = {0};
    uint32_t count2[256] = {0};
    const int32_t* __restrict in = vec.data();
    const uint32_t first_u = static_cast<uint32_t>(in[0]);
    uint32_t or_all = 0;
    uint32_t diff_or = 0;

    for (size_t i = 0; i < n; ++i) {
        const uint32_t u = static_cast<uint32_t>(in[i]);
        or_all |= u;
        diff_or |= (u ^ first_u);
        ++count0[u & 0xFFu];
        ++count1[(u >> 8) & 0xFFu];
        ++count2[(u >> 16) & 0xFFu];
    }

    if ((or_all & 0x80000000u) != 0) [[unlikely]] {
        std::sort(vec.begin(), vec.end());
        DeduplicateSortedInPlace(vec);
        return;
    }
    if (diff_or == 0) [[unlikely]] {
        vec.resize(1);
        return;
    }

    uint32_t sum0 = 0;
    uint32_t sum1 = 0;
    uint32_t sum2 = 0;
    for (size_t b = 0; b < 256; ++b) {
        const uint32_t c0 = count0[b];
        const uint32_t c1 = count1[b];
        const uint32_t c2 = count2[b];
        count0[b] = sum0;
        count1[b] = sum1;
        count2[b] = sum2;
        sum0 += c0;
        sum1 += c1;
        sum2 += c2;
    }

    std::unique_ptr<int32_t[]> transient_scratch;
    int32_t* cur_src = vec.data();
    int32_t* cur_dst = GetSparseRadixScratch(n, transient_scratch);

    if ((diff_or & 0xFFu) != 0) {
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count0[static_cast<uint32_t>(v) & 0xFFu]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }
    if (((diff_or >> 8) & 0xFFu) != 0) {
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count1[(static_cast<uint32_t>(v) >> 8) & 0xFFu]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }
    if (((diff_or >> 16) & 0xFFu) != 0) {
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count2[(static_cast<uint32_t>(v) >> 16) & 0xFFu]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }
    if ((diff_or >> 24) != 0) [[unlikely]] {
        uint32_t count3[128] = {0};
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            ++count3[static_cast<uint32_t>(s[i]) >> 24];
        }
        uint32_t sum3 = 0;
        for (size_t b = 0; b < 128; ++b) {
            const uint32_t c3 = count3[b];
            count3[b] = sum3;
            sum3 += c3;
        }
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count3[static_cast<uint32_t>(v) >> 24]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }

    if (cur_src == vec.data()) {
        DeduplicateSortedInPlace(vec);
    } else {
        CopyAndDeduplicateSorted(cur_src, n, vec);
    }
}

// 12-bit LSD Radix Sort (4,096 buckets): completes up to 2^24 rows in 2 passes
// (with an adaptive 3rd 7-bit pass for segments >= 2^24 rows).
inline void
RadixSort12AndDedup(std::vector<int32_t>& vec) {
    const size_t n = vec.size();
    uint32_t count0[4096] = {0};
    uint32_t count1[4096] = {0};
    const int32_t* __restrict in = vec.data();
    const uint32_t first_u = static_cast<uint32_t>(in[0]);
    uint32_t or_all = 0;
    uint32_t diff_or = 0;

    for (size_t i = 0; i < n; ++i) {
        const uint32_t u = static_cast<uint32_t>(in[i]);
        or_all |= u;
        diff_or |= (u ^ first_u);
        ++count0[u & 0xFFFu];
        ++count1[(u >> 12) & 0xFFFu];
    }

    if ((or_all & 0x80000000u) != 0) [[unlikely]] {
        std::sort(vec.begin(), vec.end());
        DeduplicateSortedInPlace(vec);
        return;
    }
    if (diff_or == 0) [[unlikely]] {
        vec.resize(1);
        return;
    }

    const bool need_pass0 = (diff_or & 0xFFFu) != 0;
    const bool need_pass1 = ((diff_or >> 12) & 0xFFFu) != 0;
    const bool need_pass2 = (diff_or >> 24) != 0;

    if (need_pass0 && need_pass1) {
        uint32_t sum0 = 0;
        uint32_t sum1 = 0;
        for (size_t b = 0; b < 4096; ++b) {
            const uint32_t c0 = count0[b];
            const uint32_t c1 = count1[b];
            count0[b] = sum0;
            count1[b] = sum1;
            sum0 += c0;
            sum1 += c1;
        }
    } else if (need_pass0) {
        uint32_t sum0 = 0;
        for (size_t b = 0; b < 4096; ++b) {
            const uint32_t c0 = count0[b];
            count0[b] = sum0;
            sum0 += c0;
        }
    } else if (need_pass1) {
        uint32_t sum1 = 0;
        for (size_t b = 0; b < 4096; ++b) {
            const uint32_t c1 = count1[b];
            count1[b] = sum1;
            sum1 += c1;
        }
    }

    std::unique_ptr<int32_t[]> transient_scratch;
    int32_t* cur_src = vec.data();
    int32_t* cur_dst = GetSparseRadixScratch(n, transient_scratch);

    if (need_pass0) {
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count0[static_cast<uint32_t>(v) & 0xFFFu]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }
    if (need_pass1) {
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count1[(static_cast<uint32_t>(v) >> 12) & 0xFFFu]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }
    if (need_pass2) [[unlikely]] {
        uint32_t count2[128] = {0};
        int32_t* __restrict s = cur_src;
        int32_t* __restrict d = cur_dst;
        for (size_t i = 0; i < n; ++i) {
            ++count2[static_cast<uint32_t>(s[i]) >> 24];
        }
        uint32_t sum2 = 0;
        for (size_t b = 0; b < 128; ++b) {
            const uint32_t c2 = count2[b];
            count2[b] = sum2;
            sum2 += c2;
        }
        for (size_t i = 0; i < n; ++i) {
            const int32_t v = s[i];
            d[count2[static_cast<uint32_t>(v) >> 24]++] = v;
        }
        std::swap(cur_src, cur_dst);
    }

    if (cur_src == vec.data()) {
        DeduplicateSortedInPlace(vec);
    } else {
        CopyAndDeduplicateSorted(cur_src, n, vec);
    }
}

inline void
NormalizeSparseExceptions(std::vector<int32_t>& exceptions) {
    const size_t n = exceptions.size();
    if (n <= 1) {
        return;
    }
    if (n <= 128) {
        std::sort(exceptions.begin(), exceptions.end());
        DeduplicateSortedInPlace(exceptions);
        return;
    }
    if (n >= 2048 && n <= 24576) {
        RadixSort12AndDedup(exceptions);
        return;
    }
    RadixSort8AndDedup(exceptions);
}

}  // namespace detail

namespace {

// A supporting facility for checking out of range.
// It is needed to add a capability to verify that we won't go out of
//   range even for the Release build.
template <bool RangeCheck>
struct RangeChecker {};

// disabled.
template <>
struct RangeChecker<false> {
    // Check if a < max
    template <typename SizeT>
    static inline void
    lt(const SizeT a, const SizeT max) {
    }

    // Check if a <= max
    template <typename SizeT>
    static inline void
    le(const SizeT a, const SizeT max) {
    }

    // Check if a == b
    template <typename SizeT>
    static inline void
    eq(const SizeT a, const SizeT b) {
    }
};

// enabled.
template <>
struct RangeChecker<true> {
    // Check if a < max
    template <typename SizeT>
    static inline void
    lt(const SizeT a, const SizeT max) {
        // todo: replace
        assert(a < max);
    }

    // Check if a <= max
    template <typename SizeT>
    static inline void
    le(const SizeT a, const SizeT max) {
        // todo: replace
        assert(a <= max);
    }

    // Check if a == b
    template <typename SizeT>
    static inline void
    eq(const SizeT a, const SizeT b) {
        // todo: replace
        assert(a == b);
    }
};

}  // namespace

// CRTP

// Bitset view, which does not own the data.
template <typename PolicyT, bool IsRangeCheckEnabled>
class BitsetView;

// Bitset, which owns the data.
template <typename PolicyT, typename ContainerT, bool IsRangeCheckEnabled>
class Bitset;

// This is the base CRTP class.
template <typename PolicyT, typename ImplT, bool IsRangeCheckEnabled>
class BitsetBase {
    template <typename, typename, bool>
    friend class BitsetBase;

    template <typename, bool>
    friend class BitsetView;

    template <typename, typename, bool>
    friend class Bitset;

 public:
    using policy_type = PolicyT;
    using data_type = typename policy_type::data_type;
    using proxy_type = typename policy_type::proxy_type;
    using const_proxy_type = typename policy_type::const_proxy_type;

    using range_checker = RangeChecker<IsRangeCheckEnabled>;

    //
    inline data_type*
    data() {
        return as_derived().data_impl();
    }

    //
    inline const data_type*
    data() const {
        return as_derived().data_impl();
    }

    // Return the number of bits we're working with.
    inline size_t
    size() const {
        return as_derived().size_impl();
    }

    // Return the number of bytes which is needed to
    //   contain all our bits.
    inline size_t
    size_in_bytes() const {
        return policy_type::get_required_size_in_bytes(this->size());
    }

    // Return the number of elements which is needed to
    //   contain all our bits.
    inline size_t
    size_in_elements() const {
        return policy_type::get_required_size_in_elements(this->size());
    }

    //
    inline bool
    empty() const {
        return (this->size() == 0);
    }

    //
    inline proxy_type
    operator[](const size_t bit_idx) {
        range_checker::lt(bit_idx, this->size());

        const size_t idx_v = bit_idx + this->offset();
        return policy_type::get_proxy(this->data(), idx_v);
    }

    //
    inline bool
    operator[](const size_t bit_idx) const {
        return as_derived().test_impl(bit_idx);
    }

    // Set all bits to true.
    inline void
    set() {
        as_derived().set_all_impl(true);
    }

    // Set a given bit to a given value.
    inline void
    set(const size_t bit_idx, const bool value = true) {
        as_derived().set_bit_impl(bit_idx, value);
    }

    // Set a given range of [a, b) bits to a given value.
    inline void
    set(const size_t bit_idx_start,
        const size_t size,
        const bool value = true) {
        as_derived().set_range_impl(bit_idx_start, size, value);
    }

    // Set all bits to false.
    inline void
    reset() {
        as_derived().set_all_impl(false);
    }

    // Set a given bit to false.
    inline void
    reset(const size_t bit_idx) {
        as_derived().set_bit_impl(bit_idx, false);
    }

    // Set a given range of [a, b) bits to false.
    inline void
    reset(const size_t bit_idx_start, const size_t size) {
        as_derived().set_range_impl(bit_idx_start, size, false);
    }

    // Return whether all bits are set to true.
    inline bool
    all() const {
        return as_derived().all_impl();
    }

    // Return whether any of the bits is set to true.
    inline bool
    any() const {
        return (!this->none());
    }

    // Return whether all bits are set to false.
    inline bool
    none() const {
        return as_derived().none_impl();
    }

    // Inplace and.
    template <typename I, bool R>
    inline void
    inplace_and(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        as_derived().inplace_and_impl(other, size);
    }

    template <bool R>
    inline void
    inplace_and(const BitsetView<PolicyT, R>* const others,
                const size_t n_others,
                const size_t size) {
        range_checker::le(size, this->size());
        for (size_t i = 0; i < n_others; i++) {
            range_checker::le(size, others[i].size());
        }

        // pick buffers
        detail::MaybeVector<const data_type*> tmp_data(n_others);
        detail::MaybeVector<size_t> tmp_offset(n_others);

        for (size_t i = 0; i < n_others; i++) {
            tmp_data[i] = others[i].data();
            tmp_offset[i] = others[i].offset();
        }
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and_multiple");

        policy_type::op_and_multiple(this->data(),
                                     tmp_data.data(),
                                     this->offset(),
                                     tmp_offset.data(),
                                     n_others,
                                     size);
    }

    template <bool R>
    inline void
    inplace_and(const BitsetView<PolicyT, R>* const others,
                const size_t n_others) {
        this->inplace_and(others, n_others, this->size());
    }

    template <typename ContainerT, bool R>
    inline void
    inplace_and(const Bitset<PolicyT, ContainerT, R>* const others,
                const size_t n_others,
                const size_t size) {
        range_checker::le(size, this->size());
        for (size_t i = 0; i < n_others; i++) {
            range_checker::le(size, others[i].size());
        }

        // pick buffers
        detail::MaybeVector<const data_type*> tmp_data(n_others);
        detail::MaybeVector<size_t> tmp_offset(n_others);

        for (size_t i = 0; i < n_others; i++) {
            others[i].prepare_dense_for_fallback(
                "interface_fallback:inplace_and_multiple");
            tmp_data[i] = others[i].data();
            tmp_offset[i] = others[i].offset();
        }
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and_multiple");

        policy_type::op_and_multiple(this->data(),
                                     tmp_data.data(),
                                     this->offset(),
                                     tmp_offset.data(),
                                     n_others,
                                     size);
    }

    template <typename ContainerT, bool R>
    inline void
    inplace_and(const Bitset<PolicyT, ContainerT, R>* const others,
                const size_t n_others) {
        this->inplace_and(others, n_others, this->size());
    }

    // Inplace and. A given bitset / bitset view is expected to have the same size.
    template <typename I, bool R>
    inline ImplT&
    operator&=(const BitsetBase<PolicyT, I, R>& other) {
        range_checker::eq(other.size(), this->size());

        this->inplace_and(other, this->size());
        return as_derived();
    }

    // Inplace or.
    template <typename I, bool R>
    inline void
    inplace_or(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        as_derived().inplace_or_impl(other, size);
    }

    template <bool R>
    inline void
    inplace_or(const BitsetView<PolicyT, R>* const others,
               const size_t n_others,
               const size_t size) {
        range_checker::le(size, this->size());
        for (size_t i = 0; i < n_others; i++) {
            range_checker::le(size, others[i].size());
        }

        // pick buffers
        detail::MaybeVector<const data_type*> tmp_data(n_others);
        detail::MaybeVector<size_t> tmp_offset(n_others);

        for (size_t i = 0; i < n_others; i++) {
            tmp_data[i] = others[i].data();
            tmp_offset[i] = others[i].offset();
        }
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or_multiple");

        policy_type::op_or_multiple(this->data(),
                                    tmp_data.data(),
                                    this->offset(),
                                    tmp_offset.data(),
                                    n_others,
                                    size);
    }

    template <bool R>
    inline void
    inplace_or(const BitsetView<PolicyT, R>* const others,
               const size_t n_others) {
        this->inplace_or(others, n_others, this->size());
    }

    template <typename ContainerT, bool R>
    inline void
    inplace_or(const Bitset<PolicyT, ContainerT, R>* const others,
               const size_t n_others,
               const size_t size) {
        range_checker::le(size, this->size());
        for (size_t i = 0; i < n_others; i++) {
            range_checker::le(size, others[i].size());
        }

        // pick buffers
        detail::MaybeVector<const data_type*> tmp_data(n_others);
        detail::MaybeVector<size_t> tmp_offset(n_others);

        for (size_t i = 0; i < n_others; i++) {
            others[i].prepare_dense_for_fallback(
                "interface_fallback:inplace_or_multiple");
            tmp_data[i] = others[i].data();
            tmp_offset[i] = others[i].offset();
        }
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or_multiple");

        policy_type::op_or_multiple(this->data(),
                                    tmp_data.data(),
                                    this->offset(),
                                    tmp_offset.data(),
                                    n_others,
                                    size);
    }

    template <typename ContainerT, bool R>
    inline void
    inplace_or(const Bitset<PolicyT, ContainerT, R>* const others,
               const size_t n_others) {
        this->inplace_or(others, n_others, this->size());
    }

    // Inplace or. A given bitset / bitset view is expected to have the same size.
    template <typename I, bool R>
    inline ImplT&
    operator|=(const BitsetBase<PolicyT, I, R>& other) {
        range_checker::eq(other.size(), this->size());

        this->inplace_or(other, this->size());
        return as_derived();
    }

    // Revert all bits.
    inline void
    flip() {
        as_derived().flip_impl();
    }

    //
    inline BitsetView<PolicyT, IsRangeCheckEnabled>
    operator+(const size_t offset) {
        return this->view(offset);
    }

    // Create a view of a given size from the given position.
    inline BitsetView<PolicyT, IsRangeCheckEnabled>
    view(const size_t offset, const size_t size) {
        range_checker::le(offset, this->size());
        range_checker::le(offset + size, this->size());
        as_derived().prepare_dense_for_fallback("interface_fallback:view");

        return BitsetView<PolicyT, IsRangeCheckEnabled>(
            this->data(), this->offset() + offset, size);
    }

    // Create a const view of a given size from the given position.
    inline BitsetView<PolicyT, IsRangeCheckEnabled>
    view(const size_t offset, const size_t size) const {
        range_checker::le(offset, this->size());
        range_checker::le(offset + size, this->size());
        as_derived().prepare_dense_for_fallback("interface_fallback:view");

        return BitsetView<PolicyT, IsRangeCheckEnabled>(
            const_cast<data_type*>(this->data()),
            this->offset() + offset,
            size);
    }

    // Create a view from the given position, which uses all available size.
    inline BitsetView<PolicyT, IsRangeCheckEnabled>
    view(const size_t offset) {
        range_checker::le(offset, this->size());
        as_derived().prepare_dense_for_fallback("interface_fallback:view");

        return BitsetView<PolicyT, IsRangeCheckEnabled>(
            this->data(), this->offset() + offset, this->size() - offset);
    }

    // Create a const view from the given position, which uses all available size.
    inline const BitsetView<PolicyT, IsRangeCheckEnabled>
    view(const size_t offset) const {
        range_checker::le(offset, this->size());
        as_derived().prepare_dense_for_fallback("interface_fallback:view");

        return BitsetView<PolicyT, IsRangeCheckEnabled>(
            const_cast<data_type*>(this->data()),
            this->offset() + offset,
            this->size() - offset);
    }

    // Create a view.
    inline BitsetView<PolicyT, IsRangeCheckEnabled>
    view() {
        return this->view(0);
    }

    // Create a const view.
    inline const BitsetView<PolicyT, IsRangeCheckEnabled>
    view() const {
        return this->view(0);
    }

    // Return the number of bits which are set to true.
    inline size_t
    count() const {
        return as_derived().count_impl();
    }

    // Compare the current bitset with another bitset / bitset view.
    template <typename I, bool R>
    inline bool
    operator==(const BitsetBase<PolicyT, I, R>& other) {
        if (this->size() != other.size()) {
            return false;
        }
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:operator_eq");
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:operator_eq");

        return policy_type::op_eq(this->data(),
                                  other.data(),
                                  this->offset(),
                                  other.offset(),
                                  this->size());
    }

    // Compare the current bitset with another bitset / bitset view.
    template <typename I, bool R>
    inline bool
    operator!=(const BitsetBase<PolicyT, I, R>& other) {
        return (!(*this == other));
    }

    // Inplace xor.
    template <typename I, bool R>
    inline void
    inplace_xor(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_xor");
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_xor");

        policy_type::op_xor(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }

    // Inplace xor. A given bitset / bitset view is expected to have the same size.
    template <typename I, bool R>
    inline ImplT&
    operator^=(const BitsetBase<PolicyT, I, R>& other) {
        range_checker::eq(other.size(), this->size());

        this->inplace_xor(other, this->size());
        return as_derived();
    }

    // Inplace sub.
    template <typename I, bool R>
    inline void
    inplace_sub(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_sub");
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_sub");

        policy_type::op_sub(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }

    // Inplace sub. A given bitset / bitset view is expected to have the same size.
    template <typename I, bool R>
    inline ImplT&
    operator-=(const BitsetBase<PolicyT, I, R>& other) {
        range_checker::eq(other.size(), this->size());

        this->inplace_sub(other, this->size());
        return as_derived();
    }

    // Find the index of the first bit set to either true (default), or false.
    inline std::optional<size_t>
    find_first(const bool is_set = true) const {
        as_derived().prepare_dense_for_fallback("interface_fallback:find");
        return policy_type::op_find(
            this->data(), this->offset(), this->size(), 0, is_set);
    }

    // Find the index of the first bit set to either true (default), or false, starting from a given bit index.
    inline std::optional<size_t>
    find_next(const size_t starting_bit_idx, const bool is_set = true) const {
        const size_t size_v = this->size();
        if (starting_bit_idx + 1 >= size_v) {
            return std::nullopt;
        }
        as_derived().prepare_dense_for_fallback("interface_fallback:find");

        return policy_type::op_find(this->data(),
                                    this->offset(),
                                    this->size(),
                                    starting_bit_idx + 1,
                                    is_set);
    }

    // Read multiple bits starting from a given bit index.
    inline data_type
    read(const size_t starting_bit_idx, const size_t nbits) const {
        range_checker::le(nbits, 8 * sizeof(data_type));
        // Check the end bound without computing starting_bit_idx + nbits, which
        // can wrap around size_t and slip past the check; both operands are
        // unsigned so size() - starting_bit_idx is safe once the first holds.
        range_checker::le(starting_bit_idx, this->size());
        range_checker::le(nbits, this->size() - starting_bit_idx);
        as_derived().prepare_dense_for_fallback("interface_fallback:read");

        return policy_type::op_read(
            this->data(), this->offset() + starting_bit_idx, nbits);
    }

    // Compare two arrays element-wise
    template <typename T, typename U>
    void
    inplace_compare_column(const T* const __restrict t,
                           const U* const __restrict u,
                           const size_t size,
                           CompareOpType op) {
        if (op == CompareOpType::EQ) {
            this->inplace_compare_column<T, U, CompareOpType::EQ>(t, u, size);
        } else if (op == CompareOpType::GE) {
            this->inplace_compare_column<T, U, CompareOpType::GE>(t, u, size);
        } else if (op == CompareOpType::GT) {
            this->inplace_compare_column<T, U, CompareOpType::GT>(t, u, size);
        } else if (op == CompareOpType::LE) {
            this->inplace_compare_column<T, U, CompareOpType::LE>(t, u, size);
        } else if (op == CompareOpType::LT) {
            this->inplace_compare_column<T, U, CompareOpType::LT>(t, u, size);
        } else if (op == CompareOpType::NE) {
            this->inplace_compare_column<T, U, CompareOpType::NE>(t, u, size);
        } else {
            // unimplemented
        }
    }

    template <typename T, typename U, CompareOpType Op>
    void
    inplace_compare_column(const T* const __restrict t,
                           const U* const __restrict u,
                           const size_t size) {
        range_checker::le(size, this->size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_compare_column");

        policy_type::template op_compare_column<T, U, Op>(
            this->data(), this->offset(), t, u, size);
    }

    // Compare elements of an given array with a given value
    template <typename T>
    void
    inplace_compare_val(const T* const __restrict t,
                        const size_t size,
                        const T& value,
                        CompareOpType op) {
        if (op == CompareOpType::EQ) {
            this->inplace_compare_val<T, CompareOpType::EQ>(t, size, value);
        } else if (op == CompareOpType::GE) {
            this->inplace_compare_val<T, CompareOpType::GE>(t, size, value);
        } else if (op == CompareOpType::GT) {
            this->inplace_compare_val<T, CompareOpType::GT>(t, size, value);
        } else if (op == CompareOpType::LE) {
            this->inplace_compare_val<T, CompareOpType::LE>(t, size, value);
        } else if (op == CompareOpType::LT) {
            this->inplace_compare_val<T, CompareOpType::LT>(t, size, value);
        } else if (op == CompareOpType::NE) {
            this->inplace_compare_val<T, CompareOpType::NE>(t, size, value);
        } else {
            // unimplemented
        }
    }

    template <typename T, CompareOpType Op>
    void
    inplace_compare_val(const T* const __restrict t,
                        const size_t size,
                        const T& value) {
        range_checker::le(size, this->size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_compare_val");

        policy_type::template op_compare_val<T, Op>(
            this->data(), this->offset(), t, size, value);
    }

    //
    template <typename T>
    void
    inplace_within_range_column(const T* const __restrict lower,
                                const T* const __restrict upper,
                                const T* const __restrict values,
                                const size_t size,
                                const RangeType op) {
        if (op == RangeType::IncInc) {
            this->inplace_within_range_column<T, RangeType::IncInc>(
                lower, upper, values, size);
        } else if (op == RangeType::IncExc) {
            this->inplace_within_range_column<T, RangeType::IncExc>(
                lower, upper, values, size);
        } else if (op == RangeType::ExcInc) {
            this->inplace_within_range_column<T, RangeType::ExcInc>(
                lower, upper, values, size);
        } else if (op == RangeType::ExcExc) {
            this->inplace_within_range_column<T, RangeType::ExcExc>(
                lower, upper, values, size);
        } else {
            // unimplemented
        }
    }

    template <typename T, RangeType Op>
    void
    inplace_within_range_column(const T* const __restrict lower,
                                const T* const __restrict upper,
                                const T* const __restrict values,
                                const size_t size) {
        range_checker::le(size, this->size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_within_range_column");

        policy_type::template op_within_range_column<T, Op>(
            this->data(), this->offset(), lower, upper, values, size);
    }

    //
    template <typename T>
    void
    inplace_within_range_val(const T& lower,
                             const T& upper,
                             const T* const __restrict values,
                             const size_t size,
                             const RangeType op) {
        if (op == RangeType::IncInc) {
            this->inplace_within_range_val<T, RangeType::IncInc>(
                lower, upper, values, size);
        } else if (op == RangeType::IncExc) {
            this->inplace_within_range_val<T, RangeType::IncExc>(
                lower, upper, values, size);
        } else if (op == RangeType::ExcInc) {
            this->inplace_within_range_val<T, RangeType::ExcInc>(
                lower, upper, values, size);
        } else if (op == RangeType::ExcExc) {
            this->inplace_within_range_val<T, RangeType::ExcExc>(
                lower, upper, values, size);
        } else {
            // unimplemented
        }
    }

    template <typename T, RangeType Op>
    void
    inplace_within_range_val(const T& lower,
                             const T& upper,
                             const T* const __restrict values,
                             const size_t size) {
        range_checker::le(size, this->size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_within_range_val");

        policy_type::template op_within_range_val<T, Op>(
            this->data(), this->offset(), lower, upper, values, size);
    }

    //
    template <typename T>
    void
    inplace_arith_compare(const T* const __restrict src,
                          const ArithHighPrecisionType<T>& right_operand,
                          const ArithHighPrecisionType<T>& value,
                          const size_t size,
                          const ArithOpType a_op,
                          const CompareOpType cmp_op) {
        if (a_op == ArithOpType::Add) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Add,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::Sub) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Sub,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::Mul) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mul,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::Div) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Div,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::Mod) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::Mod,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::BitAnd) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitAnd,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::BitOr) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitOr,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else if (a_op == ArithOpType::BitXor) {
            if (cmp_op == CompareOpType::EQ) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::EQ>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::GE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::GT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::GT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::LE>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::LT) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::LT>(
                    src, right_operand, value, size);
            } else if (cmp_op == CompareOpType::NE) {
                this->inplace_arith_compare<T,
                                            ArithOpType::BitXor,
                                            CompareOpType::NE>(
                    src, right_operand, value, size);
            } else {
                // unimplemented
            }
        } else {
            // unimplemented
        }
    }

    template <typename T, ArithOpType AOp, CompareOpType CmpOp>
    void
    inplace_arith_compare(const T* const __restrict src,
                          const ArithHighPrecisionType<T>& right_operand,
                          const ArithHighPrecisionType<T>& value,
                          const size_t size) {
        range_checker::le(size, this->size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_arith_compare");

        policy_type::template op_arith_compare<T, AOp, CmpOp>(
            this->data(), this->offset(), src, right_operand, value, size);
    }

    //
    // Inplace and. Also, counts the number of active bits.
    template <typename I, bool R>
    inline size_t
    inplace_and_with_count(const BitsetBase<PolicyT, I, R>& other,
                           const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and_with_count");
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and_with_count");

        return policy_type::op_and_with_count(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }

    // Inplace or. Also, counts the number of inactive bits.
    template <typename I, bool R>
    inline size_t
    inplace_or_with_count(const BitsetBase<PolicyT, I, R>& other,
                          const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or_with_count");
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or_with_count");

        return policy_type::op_or_with_count(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }

    // Return the starting bit offset in our container.
    inline size_t
    offset() const {
        return as_derived().offset_impl();
    }

 private:
    // CRTP
    inline ImplT&
    as_derived() {
        return static_cast<ImplT&>(*this);
    }

    // CRTP
    inline const ImplT&
    as_derived() const {
        return static_cast<const ImplT&>(*this);
    }
};

// Bitset view
template <typename PolicyT, bool IsRangeCheckEnabled>
class BitsetView : public BitsetBase<PolicyT,
                                     BitsetView<PolicyT, IsRangeCheckEnabled>,
                                     IsRangeCheckEnabled> {
    friend class BitsetBase<PolicyT,
                            BitsetView<PolicyT, IsRangeCheckEnabled>,
                            IsRangeCheckEnabled>;
    template <typename, bool>
    friend class BitsetView;
    template <typename, typename, bool>
    friend class Bitset;

 public:
    using policy_type = PolicyT;
    using data_type = typename policy_type::data_type;
    using proxy_type = typename policy_type::proxy_type;
    using const_proxy_type = typename policy_type::const_proxy_type;

    using range_checker = RangeChecker<IsRangeCheckEnabled>;

    BitsetView() = default;
    BitsetView(const BitsetView&) = default;
    BitsetView(BitsetView&&) = default;
    BitsetView&
    operator=(const BitsetView&) = default;
    BitsetView&
    operator=(BitsetView&&) = default;

    template <typename ImplT, bool R>
    explicit BitsetView(BitsetBase<PolicyT, ImplT, R>& bitset)
        : Data{bitset.data()}, Size{bitset.size()}, Offset{bitset.offset()} {
    }

    BitsetView(void* data, const size_t size)
        : Data{reinterpret_cast<data_type*>(data)}, Size{size} {
    }

    BitsetView(void* data, const size_t offset, const size_t size)
        : Data{reinterpret_cast<data_type*>(data)}, Size{size}, Offset{offset} {
    }

    inline void
    prepare_dense_for_fallback(const char*) const noexcept {
    }

 private:
    // the referenced bits are [Offset, Offset + Size)
    data_type* Data = nullptr;
    // measured in bits
    size_t Size = 0;
    // measured in bits
    size_t Offset = 0;

    inline data_type*
    data_impl() {
        return Data;
    }
    inline const data_type*
    data_impl() const {
        return Data;
    }
    inline size_t
    size_impl() const {
        return Size;
    }
    inline size_t
    offset_impl() const {
        return Offset;
    }
    inline bool
    test_impl(const size_t bit_idx) const {
        range_checker::lt(bit_idx, this->size());
        const size_t idx_v = bit_idx + this->offset();
        const auto proxy = policy_type::get_proxy(this->data(), idx_v);
        return proxy.operator bool();
    }
    inline void
    set_all_impl(const bool value) {
        if (value) {
            policy_type::op_set(this->data(), this->offset(), this->size());
        } else {
            policy_type::op_reset(this->data(), this->offset(), this->size());
        }
    }
    inline void
    set_bit_impl(const size_t bit_idx, const bool value) {
        this->operator[](bit_idx) = value;
    }
    inline void
    set_range_impl(const size_t bit_idx_start,
                   const size_t size,
                   const bool value) {
        range_checker::le(bit_idx_start + size, this->size());
        policy_type::op_fill(
            this->data(), this->offset() + bit_idx_start, size, value);
    }
    inline bool
    all_impl() const {
        return policy_type::op_all(this->data(), this->offset(), this->size());
    }
    inline bool
    none_impl() const {
        return policy_type::op_none(this->data(), this->offset(), this->size());
    }
    inline size_t
    count_impl() const {
        return policy_type::op_count(
            this->data(), this->offset(), this->size());
    }
    inline void
    flip_impl() {
        policy_type::op_flip(this->data(), this->offset(), this->size());
    }
    template <typename I, bool R>
    inline void
    inplace_and_impl(const BitsetBase<PolicyT, I, R>& other,
                     const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and");
        policy_type::op_and(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }
    template <typename I, bool R>
    inline void
    inplace_or_impl(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        range_checker::le(size, this->size());
        range_checker::le(size, other.size());
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or");
        policy_type::op_or(
            this->data(), other.data(), this->offset(), other.offset(), size);
    }
};

// Bitset
template <typename PolicyT, typename ContainerT, bool IsRangeCheckEnabled>
class Bitset
    : public BitsetBase<PolicyT,
                        Bitset<PolicyT, ContainerT, IsRangeCheckEnabled>,
                        IsRangeCheckEnabled> {
    friend class BitsetBase<PolicyT,
                            Bitset<PolicyT, ContainerT, IsRangeCheckEnabled>,
                            IsRangeCheckEnabled>;
    template <typename, bool>
    friend class BitsetView;
    template <typename, typename, bool>
    friend class Bitset;

 public:
    using policy_type = PolicyT;
    using data_type = typename policy_type::data_type;
    using proxy_type = typename policy_type::proxy_type;
    using const_proxy_type = typename policy_type::const_proxy_type;

    using view_type = BitsetView<PolicyT, IsRangeCheckEnabled>;

    // This is the container type.
    using container_type = ContainerT;
    // This is how the data is stored. For example, we may operate using
    //   uint64_t values, but store the data in std::vector<uint8_t> container.
    //   This is useful if we need to convert a bitset into a container
    //   using move operator.
    using container_data_type = typename container_type::value_type;

    using range_checker = RangeChecker<IsRangeCheckEnabled>;

    class BitRef {
     public:
        inline BitRef(Bitset& bitset, const size_t idx) noexcept
            : bitset_(bitset), idx_(idx) {
        }

        inline operator bool() const {
            return bitset_.test(idx_);
        }

        inline bool
        operator~() const {
            return !bitset_.test(idx_);
        }

        inline BitRef&
        operator=(const bool value) {
            bitset_.set_bit_impl(idx_, value);
            return *this;
        }

        inline BitRef&
        operator=(const BitRef& other) {
            bitset_.set_bit_impl(idx_, static_cast<bool>(other));
            return *this;
        }

        template <
            typename OtherProxy,
            std::enable_if_t<std::is_convertible_v<OtherProxy, bool>, int> = 0>
        inline BitRef&
        operator=(const OtherProxy& other) {
            bitset_.set_bit_impl(idx_, static_cast<bool>(other));
            return *this;
        }

        inline BitRef&
        operator|=(const bool value) {
            if (value) {
                bitset_.set_bit_impl(idx_, true);
            }
            return *this;
        }

        inline BitRef&
        operator&=(const bool value) {
            if (!value) {
                bitset_.set_bit_impl(idx_, false);
            }
            return *this;
        }

        inline BitRef&
        operator^=(const bool value) {
            if (value) {
                bitset_.set_bit_impl(idx_, !bitset_.test(idx_));
            }
            return *this;
        }

        inline void
        set() {
            bitset_.set_bit_impl(idx_, true);
        }

        inline void
        reset() {
            bitset_.set_bit_impl(idx_, false);
        }

        inline void
        flip() {
            bitset_.set_bit_impl(idx_, !bitset_.test(idx_));
        }

     private:
        Bitset& bitset_;
        size_t idx_;
    };

    // Allocate an empty one.
    Bitset() = default;
    // Allocate the given number of bits.
    explicit Bitset(const size_t size) : Size{size} {
        size_t cap = 0;
        int64_t segment_id = -1;
        if (TryMatchSparseBitsetPolicy(size, cap, segment_id)) {
            sparse_ = MakeSparseState(false, cap, segment_id);
            EmitSparseBitsetDebugLog("init_sparse",
                                     "scoped_policy",
                                     segment_id,
                                     Size,
                                     0,
                                     cap,
                                     false);
        } else {
            Data =
                container_type(get_required_size_in_container_elements(size));
        }
    }
    // Allocate the given number of bits, initialize with a given value.
    Bitset(const size_t size, const bool init) : Size{size} {
        size_t cap = 0;
        int64_t segment_id = -1;
        if (!init && TryMatchSparseBitsetPolicy(size, cap, segment_id)) {
            sparse_ = MakeSparseState(false, cap, segment_id);
            EmitSparseBitsetDebugLog("init_sparse",
                                     "scoped_policy",
                                     segment_id,
                                     Size,
                                     0,
                                     cap,
                                     false);
        } else {
            Data = container_type(
                get_required_size_in_container_elements(size),
                init ? static_cast<container_data_type>(data_type(-1))
                     : container_data_type(0));
        }
    }

    static Bitset
    Adaptive(const size_t size,
             const bool default_bit,
             const size_t exception_cap,
             const int64_t segment_id = -1) {
        if (!CanUseSparseBitsetUniverse(size, exception_cap)) {
            throw std::invalid_argument(
                "Adaptive Sparse Bitset universe or cap out of range");
        }
        Bitset result;
        result.Size = size;
        result.sparse_ =
            MakeSparseState(default_bit, exception_cap, segment_id);
        EmitSparseBitsetDebugLog("init_sparse",
                                 "adaptive_explicit",
                                 segment_id,
                                 size,
                                 0,
                                 exception_cap,
                                 default_bit);
        return result;
    }

    // Do not allow implicit copies (Rust style).
    Bitset(const Bitset&) = delete;
    // Allow default move.
    Bitset(Bitset&&) = default;
    // Do not allow implicit copies (Rust style).
    Bitset&
    operator=(const Bitset&) = delete;
    // Allow default move.
    Bitset&
    operator=(Bitset&&) = default;

    template <typename C, bool R>
    explicit Bitset(const BitsetBase<PolicyT, C, R>& other) {
        if constexpr (std::is_same_v<C, Bitset<PolicyT, ContainerT, R>>) {
            const auto& other_bitset = static_cast<const C&>(other);
            if (other_bitset.is_sparse()) {
                Size = other_bitset.Size;
                sparse_ = CloneSparseState(*other_bitset.sparse_);
                return;
            }
        }
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:copy_ctor");
        Data = container_type(
            get_required_size_in_container_elements(other.size()));
        Size = other.size();

        policy_type::op_copy(other.data(),
                             other.offset(),
                             this->data(),
                             this->offset(),
                             other.size());
    }

    inline BitRef
    operator[](const size_t bit_idx) {
        range_checker::lt(bit_idx, Size);
        return BitRef(*this, bit_idx);
    }

    inline bool
    operator[](const size_t bit_idx) const {
        return test(bit_idx);
    }

    inline bool
    test(const size_t bit_idx) const {
        return test_impl(bit_idx);
    }

    inline bool
    is_sparse() const noexcept {
        return sparse_ != nullptr;
    }

    // True when in Sparse mode and default_bit == true (1 = excluded, 0 = valid
    // candidate), so valid candidate row IDs can be enumerated directly in O(V).
    inline bool
    is_enumerable_filtered() const noexcept {
        return sparse_ != nullptr && sparse_->default_bit;
    }

    inline bool
    sparse_default_bit() const noexcept {
        return sparse_ != nullptr ? sparse_->default_bit : false;
    }

    inline size_t
    sparse_exception_cap() const noexcept {
        return sparse_ != nullptr ? sparse_->exception_cap : 0;
    }

    inline int64_t
    sparse_segment_id() const noexcept {
        return sparse_ != nullptr ? sparse_->segment_id : -1;
    }

    inline void
    FinalizeSparse() const {
        if (sparse_) {
            sparse_->Normalize();
        }
    }

    // Upfront hint when caller knows `distinct_count` unique positions
    // differing from sparse default_bit are about to be set (e.g.
    // ScalarIndexSort::Range). Reserves the sparse buffer within exception_cap,
    // or promotes directly to Dense when guaranteed to exceed exception_cap.
    inline void
    PrepareDistinctExceptions(const size_t distinct_count) {
        if (!sparse_ || distinct_count == 0) {
            return;
        }
        if (sparse_->exceptions.size() + distinct_count >
            sparse_->exception_cap) {
            EnsureDense("threshold_exceeded");
        } else {
            sparse_->exceptions.reserve(sparse_->exceptions.size() +
                                        distinct_count);
        }
    }

    // Irreversible one-way transition from Sparse to Dense storage.
    // Once executed, sparse_ becomes nullptr permanently and never reverts.
    void
    EnsureDense(const char* reason = "interface_fallback:explicit") const {
        if (!sparse_) {
            return;
        }
        auto state = std::move(sparse_);
        EmitSparseBitsetDebugLog("sparse_to_dense",
                                 reason != nullptr ? reason : "unknown",
                                 state->segment_id,
                                 Size,
                                 state->exceptions.size(),
                                 state->exception_cap,
                                 state->default_bit);
        Data = container_type(
            get_required_size_in_container_elements(Size),
            state->default_bit ? static_cast<container_data_type>(data_type(-1))
                               : container_data_type(0));
        if (!state->exceptions.empty()) {
            auto* raw = reinterpret_cast<data_type*>(Data.data());
            const bool exception_val = !state->default_bit;
            for (const int32_t id : state->exceptions) {
                policy_type::get_proxy(raw, static_cast<size_t>(id)) =
                    exception_val;
            }
        }
    }

    inline void
    prepare_dense_for_fallback(const char* reason) const {
        EnsureDense(reason);
    }

    // Clone a current bitset (Rust style). Preserves Sparse state if Sparse.
    Bitset
    clone() const {
        Bitset cloned;
        cloned.Size = Size;
        if (sparse_) {
            cloned.sparse_ = CloneSparseState(*sparse_);
        } else {
            cloned.Data = Data;
        }
        return cloned;
    }

    // Clone and materialize a Dense copy without mutating this Bitset's Sparse
    // state (used e.g. when inserting into shared expression caches while
    // keeping the active query's bitset Sparse).
    Bitset
    clone_dense() const {
        Bitset cloned = this->clone();
        if (cloned.is_sparse()) {
            cloned.EnsureDense("cache_materialize_clone");
        }
        return cloned;
    }

    // Rust style.
    inline container_type
    into() && {
        EnsureDense("interface_fallback:into");
        return std::move(this->Data);
    }

    // Resize.
    void
    resize(const size_t new_size) {
        EnsureDense("interface_fallback:resize");
        const size_t new_size_in_container_elements =
            get_required_size_in_container_elements(new_size);
        Data.resize(new_size_in_container_elements);
        Size = new_size;
    }

    // Resize and initialize new bits with a given value if grown.
    void
    resize(const size_t new_size, const bool init) {
        EnsureDense("interface_fallback:resize");
        const size_t old_size = this->size();
        this->resize(new_size);

        if (new_size > old_size) {
            policy_type::op_fill(
                this->data(), old_size, new_size - old_size, init);
        }
    }

    // Append data from another bitset / bitset view in
    //   [starting_bit_idx, starting_bit_idx + count) range
    //   to the end of this bitset.
    template <typename I, bool R>
    void
    append(const BitsetBase<PolicyT, I, R>& other,
           const size_t starting_bit_idx,
           const size_t count) {
        range_checker::le(starting_bit_idx, other.size());
        range_checker::le(starting_bit_idx + count, other.size());

        if (sparse_) {
            if (!sparse_->default_bit &&
                CanUseSparseBitsetUniverse(Size + count,
                                           sparse_->exception_cap)) {
                if (count == 0) {
                    return;
                }
                const size_t old_size = Size;
                if (AppendSetBitsFromOther(
                        other, starting_bit_idx, count, old_size)) {
                    Size = old_size + count;
                    return;
                }
                // Exceeded exception_cap during append: transition once to
                // Dense at old_size, then complete the append in Dense mode.
                EnsureDense("threshold_exceeded");
            } else {
                EnsureDense("interface_fallback:append");
            }
        }

        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:append");
        const size_t old_size = this->size();
        this->resize(this->size() + count);

        policy_type::op_copy(other.data(),
                             other.offset() + starting_bit_idx,
                             this->data(),
                             this->offset() + old_size,
                             count);
    }

    // Append data from another bitset / bitset view
    //   to the end of this bitset.
    template <typename I, bool R>
    void
    append(const BitsetBase<PolicyT, I, R>& other) {
        this->append(other, 0, other.size());
    }

    // Ingest a sequential batch of predicate truth/validity bits into a
    // pre-sized filtered bitset (1 = excluded, 0 = definitely TRUE candidate)
    // at [offset, offset + truth.size()).
    // While surviving candidate count <= exception_cap, stays Sparse with zero
    // N-bit bitmap allocations; at T + 1, promotes once to Dense and writes
    // the batch directly into the Dense buffer.
    template <bool R1, bool R2 = R1>
    void
    AssignFilteredBatch(const BitsetView<PolicyT, R1>& truth,
                        const BitsetView<PolicyT, R2>* validity,
                        const size_t offset) {
        const size_t batch_size = truth.size();
        range_checker::le(offset + batch_size, Size);
        if (validity != nullptr) {
            range_checker::le(batch_size, validity->size());
        }
        if (batch_size == 0) {
            return;
        }

        const auto write_dense_batch = [&]() {
            auto* dst = reinterpret_cast<data_type*>(Data.data());
            policy_type::op_copy(
                truth.data(), truth.offset(), dst, offset, batch_size);
            if (validity != nullptr) {
                policy_type::op_and(dst,
                                    validity->data(),
                                    offset,
                                    validity->offset(),
                                    batch_size);
            }
            policy_type::op_flip(dst, offset, batch_size);
        };

        if (!sparse_) {
            write_dense_batch();
            return;
        }
        if (!sparse_->default_bit) {
            EnsureDense("interface_fallback:AssignFilteredBatch");
            write_dense_batch();
            return;
        }

        using uword_type = std::make_unsigned_t<data_type>;
        constexpr size_t kWordBits = sizeof(uword_type) * 8;
        const bool aligned =
            (truth.offset() % kWordBits == 0) &&
            (validity == nullptr || (validity->offset() % kWordBits == 0));
        const size_t full_words = batch_size / kWordBits;

        auto consume_word = [&](uword_type word, size_t word_bit_offset) {
            while (word != 0) {
                const size_t bit = static_cast<size_t>(std::countr_zero(word));
                const int32_t row_id =
                    static_cast<int32_t>(offset + word_bit_offset + bit);
                if (!TryInsertSparseException(row_id)) {
                    EnsureDense("threshold_exceeded");
                    write_dense_batch();
                    return false;
                }
                word &= static_cast<uword_type>(word - 1);
            }
            return true;
        };

        for (size_t w = 0; w < full_words; ++w) {
            const size_t w_offset = w * kWordBits;
            uword_type word;
            if (aligned) {
                word = static_cast<uword_type>(
                    truth.data()[truth.offset() / kWordBits + w]);
                if (validity != nullptr) {
                    word &= static_cast<uword_type>(
                        validity->data()[validity->offset() / kWordBits + w]);
                }
            } else {
                word = static_cast<uword_type>(policy_type::op_read(
                    truth.data(), truth.offset() + w_offset, kWordBits));
                if (validity != nullptr) {
                    word &= static_cast<uword_type>(
                        policy_type::op_read(validity->data(),
                                             validity->offset() + w_offset,
                                             kWordBits));
                }
            }
            if (!consume_word(word, w_offset)) {
                return;
            }
        }

        const size_t tail_bits = batch_size % kWordBits;
        if (tail_bits > 0) {
            const size_t w_offset = full_words * kWordBits;
            uword_type word;
            if (aligned) {
                word = static_cast<uword_type>(
                    truth.data()[truth.offset() / kWordBits + full_words]);
                if (validity != nullptr) {
                    word &= static_cast<uword_type>(
                        validity->data()[validity->offset() / kWordBits +
                                         full_words]);
                }
            } else {
                word = static_cast<uword_type>(policy_type::op_read(
                    truth.data(), truth.offset() + w_offset, tail_bits));
                if (validity != nullptr) {
                    word &= static_cast<uword_type>(
                        policy_type::op_read(validity->data(),
                                             validity->offset() + w_offset,
                                             tail_bits));
                }
            }
            const uword_type mask =
                static_cast<uword_type>((uint64_t(1) << tail_bits) - 1);
            (void)consume_word(static_cast<uword_type>(word & mask), w_offset);
        }
    }

    // Enumerate unset (0-bit = surviving candidate) row IDs in ascending order.
    // Lock-free and O(batch) when is_enumerable_filtered() and finalized.
    size_t
    ReadUnsetBatch(size_t& cursor, int32_t* output, size_t capacity) const {
        if (capacity == 0 || output == nullptr) {
            return 0;
        }
        if (sparse_) {
            sparse_->Normalize();
            if (sparse_->default_bit) {
                if (cursor >= sparse_->exceptions.size()) {
                    return 0;
                }
                const size_t n =
                    std::min(capacity, sparse_->exceptions.size() - cursor);
                std::copy_n(sparse_->exceptions.data() + cursor, n, output);
                cursor += n;
                return n;
            }
            // Sparse with default_bit == false: almost all bits are unset;
            // walk row IDs skipping exceptions.
            size_t written = 0;
            auto it = std::lower_bound(sparse_->exceptions.begin(),
                                       sparse_->exceptions.end(),
                                       static_cast<int32_t>(cursor));
            while (cursor < Size && written < capacity) {
                const int32_t id = static_cast<int32_t>(cursor);
                if (it != sparse_->exceptions.end() && *it == id) {
                    ++it;
                } else {
                    output[written++] = id;
                }
                ++cursor;
            }
            return written;
        }

        // Dense fallback enumeration.
        size_t written = 0;
        while (cursor < Size && written < capacity) {
            if (!test_impl(cursor)) {
                output[written++] = static_cast<int32_t>(cursor);
            }
            ++cursor;
        }
        return written;
    }

    // Make bitset empty.
    inline void
    clear() {
        sparse_.reset();
        Data.clear();
        Size = 0;
    }

    // Reserve
    inline void
    reserve(const size_t capacity) {
        if (sparse_) {
            return;
        }
        const size_t capacity_in_container_elements =
            get_required_size_in_container_elements(capacity);
        Data.reserve(capacity_in_container_elements);
    }

    // Return a new bitset, equal to a | b
    template <typename I1, bool R1, typename I2, bool R2>
    friend Bitset
    operator|(const BitsetBase<PolicyT, I1, R1>& a,
              const BitsetBase<PolicyT, I2, R2>& b) {
        Bitset clone(a);
        return std::move(clone |= b);
    }

    // Return a new bitset, equal to a - b
    template <typename I1, bool R1, typename I2, bool R2>
    friend Bitset
    operator-(const BitsetBase<PolicyT, I1, R1>& a,
              const BitsetBase<PolicyT, I2, R2>& b) {
        Bitset clone(a);
        return std::move(clone -= b);
    }

 protected:
    struct SparseState {
        bool default_bit = false;
        size_t exception_cap = 0;
        int64_t segment_id = -1;
        mutable std::vector<int32_t> exceptions;
        mutable std::atomic<bool> sorted_unique{true};
        mutable std::mutex normalize_mutex;

        void
        Normalize() const {
            if (sorted_unique.load(std::memory_order_acquire)) {
                return;
            }
            std::lock_guard<std::mutex> lock(normalize_mutex);
            if (sorted_unique.load(std::memory_order_relaxed)) {
                return;
            }
            detail::NormalizeSparseExceptions(exceptions);
            sorted_unique.store(true, std::memory_order_release);
        }
    };

    static std::unique_ptr<SparseState>
    MakeSparseState(bool default_bit,
                    size_t exception_cap,
                    int64_t segment_id) {
        auto state = std::make_unique<SparseState>();
        state->default_bit = default_bit;
        state->exception_cap = exception_cap;
        state->segment_id = segment_id;
        return state;
    }

    static std::unique_ptr<SparseState>
    CloneSparseState(const SparseState& src) {
        src.Normalize();
        auto dst = std::make_unique<SparseState>();
        dst->default_bit = src.default_bit;
        dst->exception_cap = src.exception_cap;
        dst->segment_id = src.segment_id;
        dst->exceptions = src.exceptions;
        dst->sorted_unique.store(true, std::memory_order_relaxed);
        return dst;
    }

    // Returns true if row_id is now recorded in sparse_->exceptions without
    // exceeding exception_cap; returns false if adding row_id would exceed cap.
    bool
    TryInsertSparseException(const int32_t row_id) {
        if (!sparse_->exceptions.empty() &&
            sparse_->exceptions.back() == row_id) {
            return true;
        }
        if (sparse_->exceptions.size() < sparse_->exception_cap) {
            if (!sparse_->exceptions.empty() &&
                row_id <= sparse_->exceptions.back() &&
                sparse_->sorted_unique.load(std::memory_order_relaxed)) {
                sparse_->sorted_unique.store(false, std::memory_order_relaxed);
            }
            sparse_->exceptions.push_back(row_id);
            return true;
        }
        // Buffer reached exception_cap: normalize once to collapse any
        // earlier duplicate insertions and check if row_id is already present.
        sparse_->Normalize();
        if (std::binary_search(sparse_->exceptions.begin(),
                               sparse_->exceptions.end(),
                               row_id)) {
            return true;
        }
        if (sparse_->exceptions.size() < sparse_->exception_cap) {
            if (!sparse_->exceptions.empty() &&
                row_id <= sparse_->exceptions.back() &&
                sparse_->sorted_unique.load(std::memory_order_relaxed)) {
                sparse_->sorted_unique.store(false, std::memory_order_relaxed);
            }
            sparse_->exceptions.push_back(row_id);
            return true;
        }
        return false;
    }

    void
    RemoveSparseException(const int32_t row_id) {
        if (sparse_->exceptions.empty()) {
            return;
        }
        sparse_->Normalize();
        auto it = std::lower_bound(
            sparse_->exceptions.begin(), sparse_->exceptions.end(), row_id);
        if (it != sparse_->exceptions.end() && *it == row_id) {
            sparse_->exceptions.erase(it);
        }
    }

    template <typename I, bool R>
    bool
    AppendSetBitsFromOther(const BitsetBase<PolicyT, I, R>& other,
                           const size_t starting_bit_idx,
                           const size_t count,
                           const size_t dst_offset) {
        if constexpr (std::is_same_v<I, Bitset<PolicyT, ContainerT, R>>) {
            const auto& other_bitset = static_cast<const I&>(other);
            if (other_bitset.is_sparse()) {
                other_bitset.FinalizeSparse();
                if (!other_bitset.sparse_->default_bit) {
                    const auto begin_it = std::lower_bound(
                        other_bitset.sparse_->exceptions.begin(),
                        other_bitset.sparse_->exceptions.end(),
                        static_cast<int32_t>(starting_bit_idx));
                    const auto end_it = std::lower_bound(
                        begin_it,
                        other_bitset.sparse_->exceptions.end(),
                        static_cast<int32_t>(starting_bit_idx + count));
                    for (auto it = begin_it; it != end_it; ++it) {
                        const int32_t mapped_id = static_cast<int32_t>(
                            dst_offset +
                            (static_cast<size_t>(*it) - starting_bit_idx));
                        if (!TryInsertSparseException(mapped_id)) {
                            return false;
                        }
                    }
                    return true;
                }
            }
        }

        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:scan_source");
        using uword_type = std::make_unsigned_t<data_type>;
        constexpr size_t kWordBits = sizeof(uword_type) * 8;
        const size_t src_base = other.offset() + starting_bit_idx;
        const bool aligned = (src_base % kWordBits == 0);
        const size_t full_words = count / kWordBits;

        auto consume = [&](uword_type word, size_t w_offset) {
            while (word != 0) {
                const size_t bit = static_cast<size_t>(std::countr_zero(word));
                const int32_t id =
                    static_cast<int32_t>(dst_offset + w_offset + bit);
                if (!TryInsertSparseException(id)) {
                    return false;
                }
                word &= static_cast<uword_type>(word - 1);
            }
            return true;
        };

        for (size_t w = 0; w < full_words; ++w) {
            const size_t w_offset = w * kWordBits;
            const uword_type word =
                aligned ? static_cast<uword_type>(
                              other.data()[src_base / kWordBits + w])
                        : static_cast<uword_type>(policy_type::op_read(
                              other.data(), src_base + w_offset, kWordBits));
            if (!consume(word, w_offset)) {
                return false;
            }
        }
        const size_t tail_bits = count % kWordBits;
        if (tail_bits > 0) {
            const size_t w_offset = full_words * kWordBits;
            const uword_type word =
                aligned ? static_cast<uword_type>(
                              other.data()[src_base / kWordBits + full_words])
                        : static_cast<uword_type>(policy_type::op_read(
                              other.data(), src_base + w_offset, tail_bits));
            const uword_type mask =
                static_cast<uword_type>((uint64_t(1) << tail_bits) - 1);
            if (!consume(static_cast<uword_type>(word & mask), w_offset)) {
                return false;
            }
        }
        return true;
    }

    // the container (lazily materialized if constructed in Sparse mode)
    mutable container_type Data;
    // the actual number of bits
    size_t Size = 0;
    // non-null while in Sparse mode; becomes nullptr permanently on EnsureDense
    mutable std::unique_ptr<SparseState> sparse_;

    inline data_type*
    data_impl() {
        EnsureDense("interface_fallback:data");
        return reinterpret_cast<data_type*>(Data.data());
    }
    inline const data_type*
    data_impl() const {
        EnsureDense("interface_fallback:data");
        return reinterpret_cast<const data_type*>(Data.data());
    }
    inline size_t
    size_impl() const {
        return Size;
    }
    inline size_t
    offset_impl() const {
        return 0;
    }

    inline bool
    test_impl(const size_t bit_idx) const {
        range_checker::lt(bit_idx, Size);
        if (sparse_) {
            sparse_->Normalize();
            const bool is_exc =
                std::binary_search(sparse_->exceptions.begin(),
                                   sparse_->exceptions.end(),
                                   static_cast<int32_t>(bit_idx));
            return is_exc ? !sparse_->default_bit : sparse_->default_bit;
        }
        const auto proxy = policy_type::get_proxy(
            reinterpret_cast<const data_type*>(Data.data()), bit_idx);
        return proxy.operator bool();
    }

    inline void
    set_all_impl(const bool value) {
        if (sparse_) {
            sparse_->default_bit = value;
            sparse_->exceptions.clear();
            sparse_->sorted_unique.store(true, std::memory_order_relaxed);
            return;
        }
        auto* raw = reinterpret_cast<data_type*>(Data.data());
        if (value) {
            policy_type::op_set(raw, 0, Size);
        } else {
            policy_type::op_reset(raw, 0, Size);
        }
    }

    inline void
    set_bit_impl(const size_t bit_idx, const bool value) {
        range_checker::lt(bit_idx, Size);
        if (sparse_) {
            const int32_t row_id = static_cast<int32_t>(bit_idx);
            if (value == sparse_->default_bit) {
                RemoveSparseException(row_id);
                return;
            }
            if (TryInsertSparseException(row_id)) {
                return;
            }
            EnsureDense("threshold_exceeded");
        }
        auto* raw = reinterpret_cast<data_type*>(Data.data());
        policy_type::get_proxy(raw, bit_idx) = value;
    }

    inline void
    set_range_impl(const size_t bit_idx_start,
                   const size_t size,
                   const bool value) {
        range_checker::le(bit_idx_start + size, Size);
        EnsureDense("interface_fallback:set_range");
        auto* raw = reinterpret_cast<data_type*>(Data.data());
        policy_type::op_fill(raw, bit_idx_start, size, value);
    }

    inline bool
    all_impl() const {
        if (sparse_) {
            sparse_->Normalize();
            return sparse_->default_bit ? sparse_->exceptions.empty()
                                        : (sparse_->exceptions.size() == Size);
        }
        return policy_type::op_all(
            reinterpret_cast<const data_type*>(Data.data()), 0, Size);
    }

    inline bool
    none_impl() const {
        if (sparse_) {
            sparse_->Normalize();
            return sparse_->default_bit ? (sparse_->exceptions.size() == Size)
                                        : sparse_->exceptions.empty();
        }
        return policy_type::op_none(
            reinterpret_cast<const data_type*>(Data.data()), 0, Size);
    }

    inline size_t
    count_impl() const {
        if (sparse_) {
            sparse_->Normalize();
            return sparse_->default_bit ? (Size - sparse_->exceptions.size())
                                        : sparse_->exceptions.size();
        }
        return policy_type::op_count(
            reinterpret_cast<const data_type*>(Data.data()), 0, Size);
    }

    inline void
    flip_impl() {
        if (sparse_) {
            sparse_->Normalize();
            sparse_->default_bit = !sparse_->default_bit;
            return;
        }
        policy_type::op_flip(
            reinterpret_cast<data_type*>(Data.data()), 0, Size);
    }

    template <typename I, bool R>
    inline void
    inplace_and_impl(const BitsetBase<PolicyT, I, R>& other,
                     const size_t size) {
        range_checker::le(size, Size);
        range_checker::le(size, other.size());
        if (sparse_) {
            if (!sparse_->default_bit) {
                sparse_->Normalize();
                auto& excs = sparse_->exceptions;
                excs.erase(std::remove_if(excs.begin(),
                                          excs.end(),
                                          [&](int32_t id) {
                                              const auto idx =
                                                  static_cast<size_t>(id);
                                              return idx < size && !other[idx];
                                          }),
                           excs.end());
                return;
            }
            EnsureDense("interface_fallback:inplace_and");
        }
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_and");
        policy_type::op_and(reinterpret_cast<data_type*>(Data.data()),
                            other.data(),
                            0,
                            other.offset(),
                            size);
    }

    template <typename I, bool R>
    inline void
    inplace_or_impl(const BitsetBase<PolicyT, I, R>& other, const size_t size) {
        range_checker::le(size, Size);
        range_checker::le(size, other.size());
        if (sparse_) {
            if (sparse_->default_bit) {
                sparse_->Normalize();
                auto& excs = sparse_->exceptions;
                excs.erase(std::remove_if(excs.begin(),
                                          excs.end(),
                                          [&](int32_t id) {
                                              const auto idx =
                                                  static_cast<size_t>(id);
                                              return idx < size && other[idx];
                                          }),
                           excs.end());
                return;
            }
            // default_bit == false (e.g. BitmapIndex BITSET mode `res |= term`):
            // collect set bits from `other` in [0, size) up to exception_cap.
            if (AppendSetBitsFromOther(other, 0, size, 0)) {
                return;
            }
            EnsureDense("threshold_exceeded");
        }
        other.as_derived().prepare_dense_for_fallback(
            "interface_fallback:inplace_or");
        policy_type::op_or(reinterpret_cast<data_type*>(Data.data()),
                           other.data(),
                           0,
                           other.offset(),
                           size);
    }

    //
    static inline size_t
    get_required_size_in_container_elements(const size_t size) {
        const size_t size_in_bytes =
            policy_type::get_required_size_in_bytes(size);
        return (size_in_bytes + sizeof(container_data_type) - 1) /
               sizeof(container_data_type);
    }
};

}  // namespace bitset
}  // namespace milvus
