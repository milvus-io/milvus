// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "base/numeric_range.h"
#include "base/key_encoding.h"

#include <cmath>
#include <type_traits>

namespace avocet::detail {
namespace {
std::optional<int64_t>
NormalizeBound(const RangeBound<NumericValue>& bound, bool lower) noexcept {
    return std::visit(
        [&](auto literal) -> std::optional<int64_t> {
            using T = decltype(literal);
            int64_t value;
            bool exclude = !bound.inclusive;
            if constexpr (std::is_same_v<T, double>) {
                if (std::isnan(literal))
                    return std::nullopt;
                if (literal < -0x1p63)
                    return lower ? std::optional<int64_t>{INT64_MIN}
                                 : std::nullopt;
                if (literal >= 0x1p63)
                    return lower ? std::nullopt
                                 : std::optional<int64_t>{INT64_MAX};

                const auto rounded =
                    lower ? std::ceil(literal) : std::floor(literal);
                value = static_cast<int64_t>(rounded);
                exclude = exclude && rounded == literal;
            } else if constexpr (std::is_same_v<T, uint64_t>) {
                if (literal > static_cast<uint64_t>(INT64_MAX))
                    return lower ? std::nullopt
                                 : std::optional<int64_t>{INT64_MAX};
                value = static_cast<int64_t>(literal);
            } else {
                value = literal;
            }

            // Rounding already excludes fractional endpoints; shift only exact bounds.
            if (exclude) {
                if ((lower && value == INT64_MAX) ||
                    (!lower && value == INT64_MIN))
                    return std::nullopt;
                value += lower ? 1 : -1;
            }
            return value;
        },
        bound.value);
}

// The converted integer is exact unless a fractional double was truncated.
// Guard the conversion domain before casting, including rounded integer maxima.
template <class Integer>
int
CompareDoubleInteger(double value, Integer literal) noexcept {
    if constexpr (std::is_same_v<Integer, int64_t>) {
        if (value < -0x1p63)
            return -1;
        if (value >= 0x1p63)
            return 1;
    } else {
        if (value < 0)
            return -1;
        if (value >= 0x1p64)
            return 1;
    }

    const auto truncated = static_cast<Integer>(value);
    if (truncated < literal)
        return -1;
    if (truncated > literal)
        return 1;

    const auto integral = static_cast<double>(truncated);
    return (value > integral) - (value < integral);
}

std::optional<RangeBound<int64_t>>
NormalizeFloatBound(const RangeBound<NumericValue>& bound,
                    bool lower) noexcept {
    return std::visit(
        [&](auto literal) -> std::optional<RangeBound<int64_t>> {
            if constexpr (std::is_same_v<decltype(literal), double>) {
                if (std::isnan(literal))
                    return std::nullopt;
                return RangeBound<int64_t>{Float64ToOrderedInt64(literal),
                                           bound.inclusive};
            } else {
                auto candidate = static_cast<double>(literal);
                const auto comparison =
                    CompareDoubleInteger(candidate, literal);
                if (lower && comparison < 0)
                    candidate = std::nextafter(candidate, INFINITY);
                if (!lower && comparison > 0)
                    candidate = std::nextafter(candidate, -INFINITY);
                return RangeBound<int64_t>{
                    Float64ToOrderedInt64(candidate),
                    comparison == 0 ? bound.inclusive : true};
            }
        },
        bound.value);
}
}  // namespace

Range<int64_t>
ToInt64Range(const NumericRange& range) noexcept {
    const auto lower = range.lower ? NormalizeBound(*range.lower, true)
                                   : std::optional<int64_t>{INT64_MIN};
    const auto upper = range.upper ? NormalizeBound(*range.upper, false)
                                   : std::optional<int64_t>{INT64_MAX};
    if (!lower || !upper)
        return {RangeBound<int64_t>{1}, RangeBound<int64_t>{0}};
    return {RangeBound<int64_t>{*lower}, RangeBound<int64_t>{*upper}};
}

Range<int64_t>
ToFloat64KeyRange(const NumericRange& range) noexcept {
    const auto lower = range.lower ? NormalizeFloatBound(*range.lower, true)
                                   : std::optional{RangeBound<int64_t>{
                                         Float64ToOrderedInt64(-INFINITY)}};
    const auto upper = range.upper ? NormalizeFloatBound(*range.upper, false)
                                   : std::optional{RangeBound<int64_t>{
                                         Float64ToOrderedInt64(INFINITY)}};
    if (!lower || !upper)
        return {RangeBound<int64_t>{1}, RangeBound<int64_t>{0}};
    return {*lower, *upper};
}
}  // namespace avocet::detail
