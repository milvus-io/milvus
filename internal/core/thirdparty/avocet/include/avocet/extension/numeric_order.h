// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/key.h"
#include "avocet/numeric_range.h"

namespace avocet::detail {
/** @brief Map binary64 term order to signed int64 keys without numeric casts.
 * Canonicalizes both zero signs to +0; other IEEE bits, including NaN payloads,
 * are preserved. Negative NaNs precede -infinity, positive NaNs follow +infinity.
 * EncodeInt64(result) matches the pinned Tantivy f64 term bytes.
 */
int64_t
Float64ToOrderedInt64(double value) noexcept;

/** @brief Reverse an order key; -1 decodes to legacy -0, never newly encoded. */
double
OrderedInt64ToFloat64(int64_t value) noexcept;

template <NumericKey Key>
int64_t
ToOrderKey(Key value) noexcept {
    if constexpr (std::floating_point<Key>)
        return Float64ToOrderedInt64(static_cast<double>(value));
    else
        return value;
}
// Normalize without narrowing literals before comparison; reversed means empty.
Range<int64_t>
ToInt64Range(const NumericRange& range) noexcept;

// Exact numeric comparison over binary64 keys; NaN keys never match.
Range<int64_t>
ToFloat64KeyRange(const NumericRange& range) noexcept;
}  // namespace avocet::detail

namespace avocet::extension {
using detail::Float64ToOrderedInt64;
using detail::OrderedInt64ToFloat64;
using detail::ToOrderKey;
using detail::ToInt64Range;
using detail::ToFloat64KeyRange;
}  // namespace avocet::extension
