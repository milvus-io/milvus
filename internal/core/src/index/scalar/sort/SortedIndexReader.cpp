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

#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/SortedMembership.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "common/RegexQuery.h"
#include "common/Utils.h"
#include "index/scalar/ScalarIndexUtils.h"

namespace milvus::index {
namespace {

int64_t
ToInt64(size_t value) {
    AssertInfo(
        value <= static_cast<size_t>(std::numeric_limits<int64_t>::max()),
        "sorted reader resource size exceeds int64 capacity");
    return static_cast<int64_t>(value);
}

[[noreturn, gnu::noinline, gnu::cold]] void
ThrowRowOutOfRange(size_t row, size_t count) {
    ThrowInfo(DataFormatBroken, "sorted row {} exceeds count {}", row, count);
}

// Called once per matched row. Inlined, with the throw kept out of line,
// because a call per row costs as much as the bit write.
[[gnu::always_inline]] inline void
SetRow(TargetBitmap& result, size_t row, bool value) {
    if (row >= result.size()) {
        ThrowRowOutOfRange(row, result.size());
    }
    result[row] = value;
}

// Scanning the row -> ordinal map is one sequential pass with a fixed cost
// per row. Writing matched rows from postings costs a random bit write per
// row, growing with the match. This limit is not a tuned crossover; it caps
// the per-row path at a small multiple of one scan on any machine: scan
// once the rows to write exceed count / divisor per scan.
constexpr size_t kListScanDivisor = 16;

// Ranges that are not adjacent in ordinal order need one vectorized scan
// each, so the budget grows with the scan count.
bool
ListScanPays(size_t count, size_t matched, size_t scans) {
    return scans <= kListScanDivisor &&
           matched > scans * (count / kListScanDivisor);
}

// One bitset operation is a word-wise pass over count bits. One scan of the
// row -> ordinal map costs about this many bitset operations per byte of
// ordinal width. Measured at 1M rows, an int8 scan cost 7 bitset operations
// on one machine and about 20 on another; the scan is chosen only where it
// is clearly cheaper. A query scans once per ordinal range.
constexpr size_t kBitsetScanOpsPerByte = 16;

template <typename T>
bool
SortedKeyLess(const SortedKey<T>& a, const SortedKey<T>& b) {
    return a.a_ < b.a_;
}

// First ordinal whose key is not less than `value`.
template <typename T>
size_t
LowerBound(const SortedLayout<T>& layout, const T& value) {
    return static_cast<size_t>(std::lower_bound(layout.KeysBegin(),
                                                layout.KeysEnd(),
                                                SortedKey<T>{value},
                                                SortedKeyLess<T>) -
                               layout.KeysBegin());
}

// Ordinals of the keys starting with `prefix`.
std::pair<size_t, size_t>
PrefixRange(const SortedLayout<std::string_view>& layout,
            std::string_view prefix) {
    if (prefix.empty()) {
        return {0, layout.UniqueCount()};
    }
    const auto start = LowerBound(layout, prefix);
    std::string next(prefix);
    for (size_t i = next.size(); i > 0; --i) {
        const auto byte = static_cast<unsigned char>(next[i - 1]);
        if (byte != std::numeric_limits<unsigned char>::max()) {
            next[i - 1] = static_cast<char>(byte + 1);
            next.resize(i);
            return {start, LowerBound(layout, std::string_view(next))};
        }
    }
    return {start, layout.UniqueCount()};
}

// Ordinals of the keys matching `pattern`, as sorted disjoint ranges.
detail::SortedRanges
PatternRanges(const SortedLayout<std::string_view>& layout,
              std::string_view pattern,
              PatternOp op) {
    detail::SortedRanges ranges;
    // Keys in [begin, end) that satisfy `matches`.
    const auto collect = [&](size_t begin, size_t end, auto matches) {
        for (size_t i = begin; i < end; ++i) {
            if (matches(layout.KeyAt(i))) {
                detail::AppendSortedRange(ranges, i, i + 1);
            }
        }
    };
    switch (op) {
        case PatternOp::PrefixMatch: {
            const auto [begin, end] = PrefixRange(layout, pattern);
            detail::AppendSortedRange(ranges, begin, end);
            break;
        }
        case PatternOp::Match: {
            const std::string owned(pattern);
            const auto prefix = extract_fixed_prefix_from_pattern(owned);
            const auto [begin, end] = PrefixRange(layout, prefix);
            LikePatternMatcher matcher(owned);
            collect(
                begin, end, [&](std::string_view key) { return matcher(key); });
            break;
        }
        case PatternOp::RegexMatch: {
            PartialRegexMatcher matcher{std::string(pattern)};
            collect(0, layout.UniqueCount(), [&](std::string_view key) {
                return matcher(key);
            });
            break;
        }
        case PatternOp::PostfixMatch:
            collect(0, layout.UniqueCount(), [&](std::string_view key) {
                return milvus::PostfixMatch(key, pattern);
            });
            break;
        case PatternOp::InnerMatch:
            collect(0, layout.UniqueCount(), [&](std::string_view key) {
                return milvus::InnerMatch(key, pattern);
            });
            break;
        default:
            ThrowInfo(OpTypeInvalid,
                      "invalid pattern operator for sorted string index");
    }
    return ranges;
}

// Ordinals in [0, unique) that no range covers. `ranges` is sorted and
// disjoint.
detail::SortedRanges
ComplementRanges(const detail::SortedRanges& ranges, size_t unique) {
    detail::SortedRanges result;
    size_t cursor = 0;
    for (const auto& [lo, hi] : ranges) {
        detail::AppendSortedRange(result, cursor, lo);
        cursor = hi;
    }
    detail::AppendSortedRange(result, cursor, unique);
    return result;
}

// Rows whose ordinals fall in any of `ranges` (match), or valid rows whose
// ordinals fall in none (!match), by vectorized scans of the stored
// ordinals. Rows without a value store ordinal 0, so validity gates both.
template <typename T>
TargetBitmap
ScanOrdinals(const SortedLayout<T>& layout,
             size_t count,
             const TargetBitmap& validity,
             const detail::SortedRanges& ranges,
             bool match) {
    TargetBitmap result(count, false);
    layout.VisitOrdinals([&](const auto* stored, int64_t bias) {
        using W = std::remove_cv_t<std::remove_pointer_t<decltype(stored)>>;
        bool first = true;
        // Each scan overwrites every bit, so one scratch serves all ranges.
        std::optional<TargetBitmap> part;
        for (const auto& [lo, hi] : ranges) {
            if (lo >= hi) {
                continue;
            }
            // Inclusive bounds: an exclusive bound of 2^bits would not fit W.
            const auto lower = static_cast<W>(static_cast<int64_t>(lo) + bias);
            const auto upper =
                static_cast<W>(static_cast<int64_t>(hi - 1) + bias);
            if (first) {
                result.inplace_within_range_val<W, bitset::RangeType::IncInc>(
                    lower, upper, stored, count);
                first = false;
            } else {
                if (!part.has_value()) {
                    part.emplace(count, false);
                }
                part->inplace_within_range_val<W, bitset::RangeType::IncInc>(
                    lower, upper, stored, count);
                result |= *part;
            }
        }
    });
    if (!match) {
        result.flip();
    }
    result &= validity;
    return result;
}

}  // namespace

namespace sorted_reader_detail {

template <typename T>
SortedStorageView<T>::SortedStorageView(OpenArgs args)
    : layout_(std::move(args.layout)) {
    AssertInfo(layout_ != nullptr, "sorted reader layout is null");
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Membership(size_t count,
                                 const TargetBitmap& validity,
                                 size_t n,
                                 const T* values,
                                 bool match) const {
    const auto& layout = *layout_;
    if (layout.UniqueCount() == 0 || n == 0) {
        return match ? TargetBitmap(count, false) : validity.clone();
    }
    detail::SortedRanges ranges;
    detail::CollectSortedMatchRanges(
        layout.KeysBegin(), layout.KeysEnd(), n, values, ranges);
    return SelectOrdinals(count, validity, ranges, match);
}

template <typename T>
bool
SortedStorageView<T>::Contain(const T& value) const {
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(value)) {
            return false;
        }
    }
    const auto& layout = *layout_;
    const auto begin = layout.KeysBegin();
    const auto [first, last] = std::equal_range(
        begin, layout.KeysEnd(), SortedKey<T>{value}, SortedKeyLess<T>);
    return first != last && layout.Rows(static_cast<size_t>(first - begin),
                                        static_cast<size_t>(last - begin)) != 0;
}

template <typename T>
std::pair<std::vector<int64_t>, bool>
SortedStorageView<T>::FindFirstN(int64_t limit,
                                 const BitsetTypeView& bitset) const {
    // Dedup contract (design 20261119, review #4830548202): one offset per PK
    // value, the largest unfiltered row offset for that value, matching
    // pk2offset's latest-per-key find_first_n. Keys are in PK order, so a
    // key-ordered scan is a PK-ordered row scan. Keys that compare equal but
    // differ in bits (-0.0 and 0.0) form one group.
    const auto& layout = *layout_;
    const size_t unique = layout.UniqueCount();
    const auto size = bitset.size();
    std::vector<int64_t> seg_offsets;
    seg_offsets.reserve(limit > 0 ? std::min(static_cast<size_t>(limit), unique)
                                  : unique);
    int64_t hit_num = 0;
    size_t ordinal = 0;
    while (ordinal < unique) {
        size_t group_end = ordinal + 1;
        // Only floating-point keys can compare equal while differing in bits.
        if constexpr (std::is_floating_point_v<T>) {
            while (group_end < unique &&
                   layout.KeyAt(group_end) == layout.KeyAt(ordinal)) {
                ++group_end;
            }
        }
        int64_t group_latest = -1;
        for (size_t o = ordinal; o < group_end; ++o) {
            layout.ForEachRow(o, [&](size_t row) {
                if (row < size && !bitset[row] &&
                    static_cast<int64_t>(row) > group_latest) {
                    group_latest = static_cast<int64_t>(row);
                }
            });
        }
        ordinal = group_end;
        if (group_latest < 0) {
            continue;
        }
        if (limit <= 0 || hit_num < limit) {
            seg_offsets.push_back(group_latest);
            ++hit_num;
        } else {
            // A passing group exists beyond the already-filled limit.
            return {std::move(seg_offsets), true};
        }
    }
    return {std::move(seg_offsets), false};
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Range(size_t count,
                            const TargetBitmap& validity,
                            const T& value,
                            CompareOp op) const {
    const auto begin = layout_->KeysBegin();
    const auto end = layout_->KeysEnd();
    const SortedKey<T> target{value};
    if (op == CompareOp::Equal || op == CompareOp::NotEqual) {
        const bool equal = op == CompareOp::Equal;
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(value)) {
                return equal ? TargetBitmap(count, false) : validity.clone();
            }
        }
        const auto [first, last] =
            std::equal_range(begin, end, target, SortedKeyLess<T>);
        detail::SortedRanges ranges;
        detail::AppendSortedRange(ranges,
                                  static_cast<size_t>(first - begin),
                                  static_cast<size_t>(last - begin));
        return SelectOrdinals(count, validity, ranges, equal);
    }
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(value)) {
            return TargetBitmap(count, false);
        }
    }
    if (ShouldSkip(value, value, op)) {
        return TargetBitmap(count, false);
    }
    auto first = begin;
    auto last = end;
    switch (op) {
        case CompareOp::LessThan:
            last = std::lower_bound(begin, end, target, SortedKeyLess<T>);
            break;
        case CompareOp::LessEqual:
            last = std::upper_bound(begin, end, target, SortedKeyLess<T>);
            break;
        case CompareOp::GreaterThan:
            first = std::upper_bound(begin, end, target, SortedKeyLess<T>);
            break;
        case CompareOp::GreaterEqual:
            first = std::lower_bound(begin, end, target, SortedKeyLess<T>);
            break;
        case CompareOp::Equal:
        case CompareOp::NotEqual:
            break;
    }
    detail::SortedRanges ranges;
    if (first < last) {
        detail::AppendSortedRange(ranges,
                                  static_cast<size_t>(first - begin),
                                  static_cast<size_t>(last - begin));
    }
    return SelectOrdinals(count, validity, ranges, true);
}

template <typename T>
TargetBitmap
SortedStorageView<T>::Range(size_t count,
                            const TargetBitmap& validity,
                            const T& lo,
                            bool lo_inc,
                            const T& hi,
                            bool hi_inc) const {
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(lo) || std::isnan(hi)) {
            return TargetBitmap(count, false);
        }
    }
    if (hi < lo || (lo == hi && !(lo_inc && hi_inc)) ||
        ShouldSkip(lo, hi, CompareOp::Equal)) {
        return TargetBitmap(count, false);
    }
    const auto begin = layout_->KeysBegin();
    const auto end = layout_->KeysEnd();
    const SortedKey<T> lo_key{lo};
    const SortedKey<T> hi_key{hi};
    const auto first =
        lo_inc ? std::lower_bound(begin, end, lo_key, SortedKeyLess<T>)
               : std::upper_bound(begin, end, lo_key, SortedKeyLess<T>);
    const auto last =
        hi_inc ? std::upper_bound(begin, end, hi_key, SortedKeyLess<T>)
               : std::lower_bound(begin, end, hi_key, SortedKeyLess<T>);
    detail::SortedRanges ranges;
    if (first < last) {
        detail::AppendSortedRange(ranges,
                                  static_cast<size_t>(first - begin),
                                  static_cast<size_t>(last - begin));
    }
    return SelectOrdinals(count, validity, ranges, true);
}

template <typename T>
TargetBitmap
SortedStorageView<T>::PatternMatch(size_t count,
                                   const TargetBitmap& validity,
                                   std::string_view pattern,
                                   PatternOp op) const
    requires kString
{
    return SelectOrdinals(
        count, validity, PatternRanges(*layout_, pattern, op), true);
}

template <typename T>
TargetBitmap
SortedStorageView<T>::SelectOrdinals(size_t count,
                                     const TargetBitmap& validity,
                                     const detail::SortedRanges& ranges,
                                     bool match) const {
    const auto& layout = *layout_;
    const size_t unique = layout.UniqueCount();
    size_t inside = 0;
    size_t rows = 0;
    for (const auto& [lo, hi] : ranges) {
        inside += hi - lo;
        rows += layout.Rows(lo, hi);
    }
    if (inside == 0) {
        return match ? TargetBitmap(count, false) : validity.clone();
    }
    // With one value per row, the row -> ordinal map exists and the rows
    // outside a range set are exactly the valid rows not inside it, so a
    // query may work from the complement.
    const bool one_per_row = layout.HasOrdinals();
    const auto scan = [&](bool scan_match) {
        return ScanOrdinals(layout, count, validity, ranges, scan_match);
    };

    if (layout.IsBitsetMode()) {
        const size_t outside = unique - inside;
        const bool flip = one_per_row && outside < inside;
        const size_t ops = flip ? outside : inside;
        if (one_per_row &&
            ops >
                kBitsetScanOpsPerByte * layout.OrdinalWidth() * ranges.size() &&
            ranges.size() <= kListScanDivisor) {
            return scan(match);
        }
        // match: OR the bitsets inside, or subtract those outside from
        // validity. !match: subtract those inside, or OR those outside.
        const bool from_validity = match == flip;
        detail::SortedRanges complement;
        if (flip) {
            complement = ComplementRanges(ranges, unique);
        }
        const auto& visit = flip ? complement : ranges;
        // NaN rows hold no key, so they match exactly when !match: drop them
        // from a match built from validity, add them to a !match built from
        // the outside bitsets.
        const bool add_nan = !match && flip && layout.HasNaN();
        // One bitset: copy it instead of ORing it into a cleared result.
        if (!from_validity && !add_nan && visit.size() == 1 &&
            visit.front().second - visit.front().first == 1) {
            return TargetBitmap(layout.Bitset(visit.front().first));
        }
        auto result =
            from_validity ? validity.clone() : TargetBitmap(count, false);
        if (match && from_validity && layout.HasNaN()) {
            result -= layout.NaNRows();
        }
        if (add_nan) {
            result |= layout.NaNRows();
        }
        for (const auto& [lo, hi] : visit) {
            for (size_t o = lo; o < hi; ++o) {
                if (from_validity) {
                    result -= layout.Bitset(o);
                } else {
                    result |= layout.Bitset(o);
                }
            }
        }
        return result;
    }

    // List mode: write matching rows from the postings, or scan the
    // ordinals when that pays.
    const auto write = [&](TargetBitmap& result,
                           const detail::SortedRanges& write_ranges,
                           bool value) {
        for (const auto& [lo, hi] : write_ranges) {
            for (auto it = layout.PostingBegin(lo);
                 it != layout.PostingEnd(hi - 1);
                 ++it) {
                SetRow(result, *it, value);
            }
        }
    };
    if (!match) {
        if (one_per_row && ListScanPays(count, rows, ranges.size())) {
            return scan(false);
        }
        auto result = validity.clone();
        write(result, ranges, false);
        return result;
    }
    const bool complement = one_per_row && rows > count / 2;
    const auto written = complement ? layout.TotalRows() - rows : rows;
    if (one_per_row && ListScanPays(count, written, ranges.size())) {
        return scan(true);
    }
    if (complement) {
        auto result = validity.clone();
        if (layout.HasNaN()) {
            result -= layout.NaNRows();
        }
        write(result, ComplementRanges(ranges, unique), false);
        return result;
    }
    TargetBitmap result(count, false);
    write(result, ranges, true);
    return result;
}

template <typename T>
T
SortedStorageView<T>::ValueAt(size_t ordinal) const {
    AssertInfo(ordinal < layout_->OrdinalCount(),
               "sorted value ordinal {} exceeds dictionary size {}",
               ordinal,
               layout_->OrdinalCount());
    return layout_->ValueOf(ordinal);
}

template <typename T>
int64_t
SortedStorageView<T>::MemoryUsage() const {
    return layout_->MemoryUsage();
}

template <typename T>
int64_t
SortedStorageView<T>::FileUsage() const {
    return layout_->FileUsage();
}

template <typename T>
bool
SortedStorageView<T>::ShouldSkip(const T& lower,
                                 const T& upper,
                                 CompareOp op) const {
    const size_t unique = layout_->UniqueCount();
    if (unique == 0) {
        return true;
    }
    const auto min = layout_->KeyAt(0);
    const auto max = layout_->KeyAt(unique - 1);
    switch (op) {
        case CompareOp::LessThan:
            return upper <= min;
        case CompareOp::LessEqual:
            return upper < min;
        case CompareOp::GreaterThan:
            return lower >= max;
        case CompareOp::GreaterEqual:
            return lower > max;
        case CompareOp::Equal:
            return lower > max || upper < min;
        case CompareOp::NotEqual:
            return false;
    }
    return false;
}

template <typename T>
SortedKeyBlock<T>::SortedKeyBlock(std::shared_ptr<const SortedLayout<T>> layout)
    : layout_(std::move(layout)) {
    AssertInfo(layout_ != nullptr && !layout_->IsBitsetMode() &&
                   !layout_->HasOrdinals() && !layout_->HasNaN(),
               "sorted key block needs a list-mode layout");
}

template <typename T>
size_t
SortedKeyBlock<T>::EntryCount() const {
    return kString ? layout_->UniqueCount() : layout_->TotalRows();
}

template <typename T>
bool
SortedKeyBlock<T>::Contain(const T& key) const {
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(key)) {
            return false;
        }
    }
    const auto ordinal = LowerBound(*layout_, key);
    return ordinal < layout_->UniqueCount() && layout_->KeyAt(ordinal) == key &&
           layout_->Rows(ordinal, ordinal + 1) != 0;
}

template <typename T>
bool
SortedKeyBlock<T>::AppendPkOffsets(const BitsetTypeView& mask,
                                   size_t cap,
                                   std::vector<int64_t>& rows,
                                   std::optional<owned_t<T>>& tail) const {
    const auto& layout = *layout_;
    const size_t unique = layout.UniqueCount();
    const auto size = mask.size();
    // The largest unfiltered row of ordinals [first, end), or -1.
    const auto latest = [&](size_t first, size_t end) {
        int64_t result = -1;
        for (auto it = layout.PostingBegin(first);
             it != layout.PostingEnd(end - 1);
             ++it) {
            const int64_t row = *it;
            if (static_cast<size_t>(row) < size && !mask[row] && row > result) {
                result = row;
            }
        }
        return result;
    };
    // Keys that compare equal form one group: -0.0 and 0.0 are distinct
    // keys, and only numeric equal keys can continue across blocks.
    const auto group_end = [&](size_t ordinal) {
        size_t end = ordinal + 1;
        if constexpr (!kString) {
            while (end < unique && layout.KeyAt(end) == layout.KeyAt(ordinal)) {
                ++end;
            }
        }
        return end;
    };
    size_t ordinal = 0;
    if constexpr (!kString) {
        // Resolve a key continued from the previous block even past the
        // limit, before deciding has_more.
        if (tail && unique != 0 && layout.KeyAt(0) == *tail) {
            const auto end = group_end(0);
            const auto row = latest(0, end);
            if (row >= 0 && !rows.empty()) {
                rows.back() = std::max(rows.back(), row);
            }
            ordinal = end;
        }
    }
    for (size_t end = 0; ordinal < unique; ordinal = end) {
        end = group_end(ordinal);
        const auto row = latest(ordinal, end);
        if (row < 0) {
            continue;
        }
        if (rows.size() == cap) {
            return true;
        }
        rows.push_back(row);
        if constexpr (!kString) {
            tail = layout.KeyAt(ordinal);
        }
    }
    return false;
}

template <typename T>
size_t
SortedKeyBlock<T>::Bound(const T& key, bool upper) const {
    const auto begin = layout_->KeysBegin();
    const SortedKey<T> target{key};
    const auto it =
        upper ? std::upper_bound(
                    begin, layout_->KeysEnd(), target, SortedKeyLess<T>)
              : std::lower_bound(
                    begin, layout_->KeysEnd(), target, SortedKeyLess<T>);
    return EntryOf(static_cast<size_t>(it - begin));
}

template <typename T>
void
SortedKeyBlock<T>::MarkRange(TargetBitmap& result,
                             size_t first,
                             size_t end,
                             bool set) const {
    const auto* rows = layout_->PostingData();
    const auto begin = kString ? layout_->PostingOffsets()[first] : first;
    const auto stop = kString ? layout_->PostingOffsets()[end] : end;
    if (set) {
        for (auto i = begin; i < stop; ++i) {
            SetRow(result, rows[i], true);
        }
    } else {
        for (auto i = begin; i < stop; ++i) {
            SetRow(result, rows[i], false);
        }
    }
}

template <typename T>
void
SortedKeyBlock<T>::MarkMembership(TargetBitmap& result,
                                  size_t n,
                                  const T* values,
                                  bool match) const {
    if (n == 0 || layout_->UniqueCount() == 0) {
        return;
    }
    detail::SortedRanges ranges;
    detail::CollectSortedMatchRanges(
        layout_->KeysBegin(), layout_->KeysEnd(), n, values, ranges);
    for (const auto& [first, end] : ranges) {
        MarkRange(result, EntryOf(first), EntryOf(end), match);
    }
}

template <typename T>
T
SortedKeyBlock<T>::ValueAt(size_t entry) const {
    AssertInfo(entry < EntryCount(),
               "sorted entry {} exceeds block size {}",
               entry,
               EntryCount());
    if constexpr (kString) {
        return layout_->KeyAt(entry);
    } else {
        // The key whose postings hold position `entry`.
        const auto* offsets = layout_->PostingOffsets();
        const auto* end = offsets + layout_->UniqueCount() + 1;
        const auto ordinal = std::upper_bound(offsets, end, entry) - offsets;
        return layout_->KeyAt(static_cast<size_t>(ordinal - 1));
    }
}

template <typename T>
void
SortedKeyBlock<T>::MarkPattern(TargetBitmap& result,
                               std::string_view pattern,
                               PatternOp op) const
    requires kString
{
    for (const auto& [first, end] : PatternRanges(*layout_, pattern, op)) {
        MarkRange(result, first, end, true);
    }
}

}  // namespace sorted_reader_detail

template <typename T>
SortedIndexStorage<T>::SortedIndexStorage(OpenArgs args)
    : state(std::move(args.state)), values(std::move(args.storage)) {
    if (state.value_type == DataType::NONE) {
        if constexpr (std::is_same_v<T, std::string_view>) {
            state.value_type = DataType::VARCHAR;
        } else {
            state.value_type = CppDataType<T>(DataType::NONE);
        }
    }
    AssertInfo(!state.value_lookup || values.HasOrdinals(),
               "sorted reader value lookup requires a row -> ordinal map");
    AssertInfo(state.valid_bitset != nullptr,
               "sorted reader validity owner is null");
    AssertInfo(state.valid_bitset->size() == state.total_num_rows,
               "sorted reader validity size mismatch");
    validity_kind = BitmapValidity::Classify(*state.valid_bitset);
}

template <typename T>
SortedIndex<T>::SortedIndex(typename SortedIndexStorage<T>::OpenArgs args)
    : SortedIndex(std::make_shared<SortedIndexStorage<T>>(std::move(args))) {
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<const SortedIndexStorage<T>> storage)
    : storage_(storage) {
    AssertInfo(storage != nullptr, "sorted index requires storage");
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
    IndexMetadata metadata)
    : SortedIndex(std::move(slot), metadata, 0) {
}

template <typename T>
SortedIndex<T>::SortedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<SortedIndexStorage<T>>> slot,
    IndexMetadata metadata,
    cachinglayer::cid_t cell)
    : storage_(CachedStorage{std::move(slot), metadata, cell}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "sorted index requires a cache slot");
    AssertInfo(metadata.count && *metadata.count >= 0,
               "sorted index requires a non-negative count");
}

template <typename T>
std::shared_ptr<const SortedIndexStorage<T>>
SortedIndex<T>::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const SortedIndexStorage<T>>>(
                &storage_)) {
        return *resident;
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const SortedIndexStorage<T>> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(cached.cell)) {
        storage = {cached.slot, resident};
    } else {
        auto pin = cachinglayer::SemiInlineGet(
            cached.slot->PinCells(op_ctx, {cached.cell}));
        const auto* cell = pin->get_ith_cell(cached.cell);
        storage = {std::move(pin), cell};
    }
    AssertInfo(
        storage != nullptr &&
            storage->state.total_num_rows == *cached.metadata.count &&
            storage->state.value_type == cached.metadata.value_type &&
            storage->state.nested == cached.metadata.caps.nested &&
            storage->state.value_lookup == cached.metadata.caps.value_lookup,
        "sorted storage disagrees with index metadata");
    return storage;
}

template <typename T>
void
SortedIndex<T>::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
    }
}

template <typename T>
IndexMetadata
SortedIndex<T>::Metadata() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return cached->metadata;
    }
    const auto& state =
        std::get<std::shared_ptr<const SortedIndexStorage<T>>>(storage_)->state;
    return {ReaderCaps{.predicate = true,
                       .pattern_match = std::is_same_v<T, std::string_view>,
                       .nested = state.nested,
                       .value_lookup = state.value_lookup,
                       .cheap_value_lookup = state.value_lookup,
                       .exact = !state.nested},
            state.nested ? Domain::Element : Domain::Row,
            state.value_type,
            static_cast<int64_t>(state.total_num_rows)};
}

template <typename T>
IIndexReaderBasePtr
SortedIndex<T>::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new SortedIndexReader<T>(this->shared_from_this(), op_ctx));
}

template <typename T>
SortedIndexReader<T>::SortedIndexReader(OpenArgs args)
    : SortedIndexReader(std::make_shared<SortedIndex<T>>(std::move(args)),
                        nullptr) {
}

template <typename T>
SortedIndexReader<T>::SortedIndexReader(
    std::shared_ptr<const SortedIndex<T>> index, milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

template <typename T>
SortedIndexReader<T>::~SortedIndexReader() = default;

template <typename T>
ReaderCaps
SortedIndexReader<T>::Caps() const {
    return index_->Metadata().caps;
}

template <typename T>
Domain
SortedIndexReader<T>::CoordDomain() const {
    return index_->Metadata().domain;
}

template <typename T>
int64_t
SortedIndexReader<T>::Count() const {
    return *index_->Metadata().count;
}

template <typename T>
DataType
SortedIndexReader<T>::ValueType() const {
    return index_->Metadata().value_type;
}

template <typename T>
cachinglayer::ResourceUsage
SortedIndexStorage<T>::CellByteSize() const {
    auto memory =
        ToInt64(state.valid_bitset->size_in_bytes()) + values.MemoryUsage();
    if (json_exists) {
        const auto bytes =
            ToInt64(sizeof(TargetBitmap) + json_exists->size_in_bytes());
        AssertInfo(memory <= std::numeric_limits<int64_t>::max() - bytes,
                   "sorted reader resource size exceeds int64 capacity");
        memory += bytes;
    }
    return {memory, values.FileUsage()};
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::In(size_t n, const T* values) const {
    const auto& storage = GetStorage();
    AssertInfo(n == 0 || values != nullptr,
               "sorted In received null values with non-zero count");
    return storage->values.Membership(storage->state.total_num_rows,
                                      *storage->state.valid_bitset,
                                      n,
                                      values,
                                      true);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::NotIn(size_t n, const T* values) const {
    const auto& storage = GetStorage();
    AssertInfo(n == 0 || values != nullptr,
               "sorted NotIn received null values with non-zero count");
    return storage->values.Membership(storage->state.total_num_rows,
                                      *storage->state.valid_bitset,
                                      n,
                                      values,
                                      false);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::Range(const T& value, CompareOp op) const {
    const auto& storage = GetStorage();
    return storage->values.Range(
        storage->state.total_num_rows, *storage->state.valid_bitset, value, op);
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::Range(const T& lo,
                            bool lo_inc,
                            const T& hi,
                            bool hi_inc) const {
    const auto& storage = GetStorage();
    return storage->values.Range(storage->state.total_num_rows,
                                 *storage->state.valid_bitset,
                                 lo,
                                 lo_inc,
                                 hi,
                                 hi_inc);
}

template <typename T>
bool
SortedIndexReader<T>::Contain(const T& value) const {
    const auto& storage = GetStorage();
    return storage->values.Contain(value);
}

template <typename T>
std::pair<std::vector<int64_t>, bool>
SortedIndexReader<T>::FindFirstN(int64_t limit,
                                 const BitsetTypeView& bitset) const {
    const auto& storage = GetStorage();
    return storage->values.FindFirstN(limit, bitset);
}

template <typename T>
std::optional<owned_t<T>>
SortedIndexReader<T>::Lookup(int64_t offset) const {
    const auto& storage = GetStorage();
    if (!storage->state.value_lookup) {
        return std::nullopt;
    }
    AssertInfo(offset >= 0 &&
                   static_cast<size_t>(offset) < storage->state.total_num_rows,
               "sorted lookup offset {} is outside [0, {})",
               offset,
               storage->state.total_num_rows);
    const auto row = static_cast<size_t>(offset);
    if (!(*storage->state.valid_bitset)[row]) {
        return std::nullopt;
    }
    return owned_t<T>(storage->values.ValueAt(storage->values.OrdinalAt(row)));
}

template <typename T>
bool
SortedIndexReader<T>::HasValueLookup() const {
    return GetStorage()->state.value_lookup;
}

template <typename T>
void
SortedIndexReader<T>::Gather(
    const int64_t* offsets,
    int64_t count,
    const std::function<void(int64_t i, const T*, bool valid)>& out) const {
    const auto& storage = GetStorage();
    AssertInfo(count >= 0 && (count == 0 || offsets != nullptr),
               "sorted Gather received invalid offsets/count");
    if (!storage->state.value_lookup) {
        for (int64_t i = 0; i < count; ++i) {
            out(i, nullptr, false);
        }
        return;
    }
    for (int64_t i = 0; i < count; ++i) {
        const auto row = offsets[i];
        AssertInfo(row >= 0 &&
                       static_cast<size_t>(row) < storage->state.total_num_rows,
                   "sorted gather offset {} is outside [0, {})",
                   row,
                   storage->state.total_num_rows);
        const auto coordinate = static_cast<size_t>(row);
        if (!(*storage->state.valid_bitset)[coordinate]) {
            out(i, nullptr, false);
            continue;
        }
        const auto value =
            storage->values.ValueAt(storage->values.OrdinalAt(coordinate));
        out(i, &value, true);
    }
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::IsNull() const {
    const auto& storage = GetStorage();
    auto result = storage->state.valid_bitset->clone();
    result.flip();
    return result;
}

template <typename T>
TargetBitmap
SortedIndexReader<T>::IsNotNull() const {
    const auto& storage = GetStorage();
    return storage->state.valid_bitset->clone();
}

#define INSTANTIATE_SORTED_READER(T)                           \
    template class sorted_reader_detail::SortedStorageView<T>; \
    template class sorted_reader_detail::SortedKeyBlock<T>;    \
    template class SortedIndexStorage<T>;                      \
    template class SortedIndex<T>;                             \
    template class SortedIndexReader<T>;
INSTANTIATE_SORTED_READER(bool)
INSTANTIATE_SORTED_READER(int8_t)
INSTANTIATE_SORTED_READER(int16_t)
INSTANTIATE_SORTED_READER(int32_t)
INSTANTIATE_SORTED_READER(int64_t)
INSTANTIATE_SORTED_READER(float)
INSTANTIATE_SORTED_READER(double)
INSTANTIATE_SORTED_READER(std::string_view)
#undef INSTANTIATE_SORTED_READER

}  // namespace milvus::index
