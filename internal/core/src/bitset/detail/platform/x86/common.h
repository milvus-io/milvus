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

#include <immintrin.h>

#include <limits>
#include <type_traits>

#include "bitset/common.h"

namespace milvus {
namespace bitset {
namespace detail {
namespace x86 {

//
template <typename T, CompareOpType type>
struct ComparePredicate {};

template <typename T>
struct ComparePredicate<T, CompareOpType::EQ> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_EQ_OQ : _MM_CMPINT_EQ;
};

template <typename T>
struct ComparePredicate<T, CompareOpType::LT> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_LT_OQ : _MM_CMPINT_LT;
};

template <typename T>
struct ComparePredicate<T, CompareOpType::LE> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_LE_OQ : _MM_CMPINT_LE;
};

template <typename T>
struct ComparePredicate<T, CompareOpType::GT> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_GT_OQ : _MM_CMPINT_NLE;
};

template <typename T>
struct ComparePredicate<T, CompareOpType::GE> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_GE_OQ : _MM_CMPINT_NLT;
};

template <typename T>
struct ComparePredicate<T, CompareOpType::NE> {
    static inline constexpr int value =
        std::is_floating_point_v<T> ? _CMP_NEQ_UQ : _MM_CMPINT_NE;
};

// A numeric upper bound excludes NaNs, so the ordinary ordered range
// comparisons cover every lane (also when the lower bound is NaN).
// Dispatch a scalar NaN upper bound once, outside the SIMD loop.
template <RangeType Op,
          template <typename, CompareOpType>
          class Compare,
          template <typename, RangeType>
          class Range,
          typename T>
inline bool
withinRangeNaNUpper(uint8_t* const __restrict out,
                    const T& lower,
                    const T* const __restrict values,
                    size_t size) {
    constexpr bool inclusive = Range2Compare<Op>::lower == CompareOpType::LE;
    if constexpr (Range2Compare<Op>::upper == CompareOpType::LE) {
        // x <= NaN always holds, including for NaNs.
        constexpr auto cmp = inclusive ? CompareOpType::GE : CompareOpType::GT;
        return Compare<T, cmp>::op_compare_val(out, values, size, lower);
    } else {
        // x < NaN is equivalent to x <= +infinity.
        constexpr auto closed =
            inclusive ? RangeType::IncInc : RangeType::ExcInc;
        return Range<T, closed>::op_within_range_val(
            out, lower, std::numeric_limits<T>::infinity(), values, size);
    }
}

}  // namespace x86
}  // namespace detail
}  // namespace bitset
}  // namespace milvus
