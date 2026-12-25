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
#include <cmath>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace milvus::index::detail {

// Queries must be sorted and distinct, and indexed values must be ordered by
// the same comparison. Accessors let numeric entries and string dictionaries
// (including mmap dictionaries) share the cursor without copying index data.
template <typename Queries, typename ValueAt, typename Match, typename Continue>
void
VisitOrderedMatches(size_t size,
                    const Queries& queries,
                    ValueAt value_at,
                    Match match,
                    Continue continue_matching) {
    size_t cursor = 0;
    for (const auto value : queries) {
        if (cursor == size) {
            break;
        }
        if (value_at(cursor) < value) {
            const size_t remaining = size - cursor;
            size_t lo = 1;
            size_t hi = 1;
            while (hi < remaining && value_at(cursor + hi) < value) {
                lo = hi + 1;
                hi = hi > remaining / 2 ? remaining : hi * 2;
            }
            // Lower bound inside the galloped bracket. Never subtract values:
            // signed extremes and infinities are ordinary comparison operands.
            while (lo < hi) {
                const size_t mid = lo + (hi - lo) / 2;
                if (value_at(cursor + mid) < value) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            cursor += lo;
        }
        while (cursor != size && continue_matching(value, value_at(cursor))) {
            match(cursor, value);
            ++cursor;
        }
    }
}

template <typename Queries, typename ValueAt, typename Match>
void
VisitOrderedMatches(size_t size,
                    const Queries& queries,
                    ValueAt value_at,
                    Match match) {
    VisitOrderedMatches(size,
                        queries,
                        value_at,
                        match,
                        [](const auto& query, const auto& indexed) {
                            return indexed == query;
                        });
}

// Visit matching original row offsets. Callers initialize IN to false and
// NOT IN to validity. Neither the query buffer nor heap/mmap entries change.
template <typename Iterator,
          typename Value,
          typename Visitor,
          typename Validator>
void
VisitSortedMatches(Iterator first,
                   Iterator last,
                   size_t n,
                   const Value* values,
                   Visitor visit,
                   Validator validate) {
    if (n == 0 || first == last) {
        return;
    }
    const auto value_at = [&](size_t i) { return first[i].a_; };
    const auto match = [&](size_t i, Value value) {
        validate(value, first[i]);
        visit(first[i].idx_);
    };
    const auto upper_bound_match = [](const auto& query, const auto& indexed) {
        return !(query < indexed);
    };
    const size_t size = static_cast<size_t>(last - first);
    if constexpr (std::is_same_v<Value, bool>) {
        std::array<bool, 2> present{false, false};
        for (size_t i = 0; i < n; ++i) {
            present[values[i]] = true;
            if (present[0] && present[1]) {
                break;
            }
        }
        // No query allocation or sorting is needed for a two-value domain.
        if (present[0] && present[1]) {
            VisitOrderedMatches(size,
                                std::array<bool, 2>{false, true},
                                value_at,
                                match,
                                upper_bound_match);
        } else {
            VisitOrderedMatches(size,
                                std::array<bool, 1>{present[1]},
                                value_at,
                                match,
                                upper_bound_match);
        }
    } else {
        std::vector<Value> queries;
        queries.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            if constexpr (std::is_floating_point_v<Value>) {
                if (std::isnan(values[i])) {
                    continue;
                }
            }
            queries.push_back(values[i]);
        }
        if (queries.empty()) {
            return;
        }
        std::sort(queries.begin(), queries.end());
        queries.erase(std::unique(queries.begin(), queries.end()),
                      queries.end());
        // Use upper-bound semantics so malformed ranges still reach validate.
        VisitOrderedMatches(size, queries, value_at, match, upper_bound_match);
    }
}

template <typename Iterator, typename Value, typename Visitor>
void
VisitSortedMatches(Iterator first,
                   Iterator last,
                   size_t n,
                   const Value* values,
                   Visitor visit) {
    VisitSortedMatches(
        first, last, n, values, visit, [](const auto&, const auto&) {});
}

// Sorted, disjoint [begin, end) index ranges; adjacent ranges are merged.
using SortedRanges = std::vector<std::pair<size_t, size_t>>;

inline void
AppendSortedRange(SortedRanges& ranges, size_t begin, size_t end) {
    if (begin == end) {
        return;
    }
    if (!ranges.empty() && ranges.back().second == begin) {
        ranges.back().second = end;
    } else {
        ranges.emplace_back(begin, end);
    }
}

// First position in [cursor, last) where `before` is false; `before` must hold
// on a prefix of the range. Galloping from the cursor costs O(log distance)
// probes, so an answer close to the cursor is cheap.
template <typename Iterator, typename Before>
Iterator
GallopPartitionPoint(Iterator cursor, Iterator last, Before before) {
    const auto remaining = static_cast<size_t>(last - cursor);
    if (remaining == 0 || !before(cursor[0])) {
        return cursor;
    }
    size_t lo = 0;
    size_t hi = 1;
    while (hi < remaining && before(cursor[hi])) {
        lo = hi;
        hi = hi > remaining / 2 ? remaining : hi * 2;
    }
    return std::partition_point(cursor + lo + 1, cursor + hi, before);
}

// End of the run of entries equal to `value` that starts at its lower bound
// `lo`. One value can hold most entries of a low-cardinality column, so the
// run is galloped instead of scanned. A second lockstep pass for the run ends
// was faster on low-cardinality columns but slower on high-cardinality ones,
// where a run usually ends in the cache line the lower bound already loaded.
template <typename Iterator, typename Value>
Iterator
EqualRunEnd(Iterator lo, Iterator last, Value value) {
    // Never subtract values: signed extremes and infinities are ordinary
    // comparison operands.
    return GallopPartitionPoint(
        lo, last, [&](const auto& entry) { return !(value < entry.a_); });
}

// `queries` sorted and distinct. Each search gallops from the previous match,
// so close queries cost O(log gap) and not a search of the whole remaining
// range each.
template <typename Iterator, typename Value>
void
CollectGallopMatchRanges(Iterator first,
                         Iterator last,
                         const Value* queries,
                         size_t count,
                         SortedRanges& ranges) {
    auto cursor = first;
    for (size_t i = 0; i < count && cursor != last; ++i) {
        const auto value = queries[i];
        const auto lo = GallopPartitionPoint(
            cursor, last, [&](const auto& entry) { return entry.a_ < value; });
        const auto hi = EqualRunEnd(lo, last, value);
        AppendSortedRange(ranges,
                          static_cast<size_t>(lo - first),
                          static_cast<size_t>(hi - first));
        cursor = hi;
    }
}

// Queries searched together by LockstepLowerBounds. More lanes keep more
// cache misses in flight: on a multi-million-entry int64 index, 64 lanes were
// faster than 32 with cold caches and as fast with warm caches.
inline constexpr size_t kLockstepLanes = 64;

// Lower bounds of queries[0, lanes) in [first, first + size), size > 0.
// Every lane runs its own branch-free binary search, and the lanes advance
// one level at a time. A lane's probe never waits for another lane, so the
// cache misses of all lanes overlap; a separate search per query keeps one
// dependent miss in flight. Each lane prefetches its next probe, which starts
// that miss a whole pass over the lanes before the load.
template <typename Iterator, typename Value>
void
LockstepLowerBounds(Iterator first,
                    size_t size,
                    const Value* queries,
                    size_t lanes,
                    size_t* bounds) {
    std::fill_n(bounds, lanes, size_t{0});
    for (size_t len = size; len > 1;) {
        const size_t half = len / 2;
        len -= half;
        for (size_t lane = 0; lane < lanes; ++lane) {
            // Add a multiplied flag instead of selecting with ?: so that the
            // compiler emits a conditional move. GCC 12 compiles the select
            // into a branch, which mispredicts on half of the probes.
            bounds[lane] +=
                half * static_cast<size_t>(first[bounds[lane] + half].a_ <
                                           queries[lane]);
            __builtin_prefetch(&first[bounds[lane] + len / 2]);
        }
    }
    for (size_t lane = 0; lane < lanes; ++lane) {
        bounds[lane] +=
            static_cast<size_t>(first[bounds[lane]].a_ < queries[lane]);
    }
}

// `queries` sorted and distinct.
template <typename Iterator, typename Value>
void
CollectLockstepMatchRanges(Iterator first,
                           Iterator last,
                           const Value* queries,
                           size_t count,
                           SortedRanges& ranges) {
    const auto size = static_cast<size_t>(last - first);
    std::array<size_t, kLockstepLanes> bounds;
    ranges.reserve(count);
    auto cursor = first;
    size_t done = 0;
    while (done < count && cursor != last) {
        // A query not above the key at the cursor has its lower bound there,
        // as in the galloping cursor: one comparison, no search. Lists that
        // hold most keys of a column, or many absent values between two
        // adjacent keys, take this path for most queries. For an absent
        // query EqualRunEnd returns the cursor, an empty run.
        const auto value = queries[done];
        if (!(cursor[0].a_ < value)) {
            const auto hi = EqualRunEnd(cursor, last, value);
            AppendSortedRange(ranges,
                              static_cast<size_t>(cursor - first),
                              static_cast<size_t>(hi - first));
            cursor = hi;
            ++done;
            continue;
        }
        // Groups of equal size: a small last group would walk every level
        // with few misses in flight and pay the full latency of each one.
        const size_t rest = count - done;
        const size_t groups = (rest + kLockstepLanes - 1) / kLockstepLanes;
        const size_t lanes = (rest + groups - 1) / groups;
        const Value* group = queries + done;
        // Every group searches the whole index, not [cursor, last), so the
        // top levels of all groups probe the same entries and stay cached.
        LockstepLowerBounds(first, size, group, lanes, bounds.data());
        // The cursor ends at the end of the last lane's run.
        for (size_t lane = 0; lane < lanes; ++lane) {
            cursor = EqualRunEnd(first + bounds[lane], last, group[lane]);
            AppendSortedRange(
                ranges, bounds[lane], static_cast<size_t>(cursor - first));
        }
        done += lanes;
    }
}

// Fewer distinct queries in the key range than this take the galloping
// cursor. A lockstep lane always walks all log2(size) levels, while a gallop
// can stop early. Measured with cold and with warm caches, the gallop was
// faster for one query, about as fast for two, and slower from three on. A
// bool list has at most two distinct values, so bool always gallops.
inline constexpr size_t kLockstepMinQueries = 3;

// Ranges of entries in [first, last) equal to any of `values`, found with
// searches per distinct query instead of a visit per matched entry.
// Floating-point NaN query elements never match any indexed value under
// IEEE-754 and are skipped.
template <typename Iterator, typename Value>
bool
CollectSortedMatchRanges(Iterator first,
                         Iterator last,
                         size_t n,
                         const Value* values,
                         SortedRanges& ranges) {
    ranges.clear();
    if (n == 0 || first == last) {
        return true;
    }
    // The plan parser sorts and deduplicates IN lists, so only other callers
    // pay for a sorted copy.
    bool in_place =
        std::adjacent_find(values, values + n, [](Value a, Value b) {
            return !(a < b);
        }) == values + n;
    if constexpr (std::is_floating_point_v<Value>) {
        // Every comparison with NaN is false, so a strictly increasing list
        // can hold a NaN only as its single value.
        in_place = in_place && !std::isnan(values[0]);
    }
    // An array, not a vector: std::vector<bool> has no contiguous storage to
    // search.
    std::unique_ptr<Value[]> sorted;
    const Value* queries = values;
    size_t count = n;
    if (!in_place) {
        sorted = std::make_unique<Value[]>(n);
        auto* const end =
            std::remove_copy_if(values, values + n, sorted.get(), [](Value v) {
                if constexpr (std::is_floating_point_v<Value>) {
                    return std::isnan(v);
                } else {
                    return false;
                }
            });
        std::sort(sorted.get(), end);
        count =
            static_cast<size_t>(std::unique(sorted.get(), end) - sorted.get());
        queries = sorted.get();
    }
    // Queries outside [first key, last key] match nothing; the lockstep
    // search would spend a full search on each of them.
    const auto min_key = first[0].a_;
    const auto max_key = last[-1].a_;
    const auto* lo = std::partition_point(
        queries, queries + count, [&](Value v) { return v < min_key; });
    const auto* hi = std::partition_point(
        lo, queries + count, [&](Value v) { return !(max_key < v); });
    const auto in_range = static_cast<size_t>(hi - lo);
    if (in_range < kLockstepMinQueries) {
        CollectGallopMatchRanges(first, last, lo, in_range, ranges);
    } else {
        CollectLockstepMatchRanges(first, last, lo, in_range, ranges);
    }
    return true;
}

// Borrow only string views for the duration of the synchronous query. Sorting
// and deduplication copy O(N) views, not the variable-length character buffers.
template <typename String, typename ValueAt, typename Match>
void
VisitSortedStringMatches(size_t size,
                         size_t n,
                         const String* values,
                         ValueAt value_at,
                         Match match) {
    if (n == 0 || size == 0) {
        return;
    }
    std::vector<std::string_view> queries;
    queries.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        queries.emplace_back(values[i]);
    }
    std::sort(queries.begin(), queries.end());
    queries.erase(std::unique(queries.begin(), queries.end()), queries.end());
    VisitOrderedMatches(
        size, queries, value_at, [&](size_t i, auto) { match(i); });
}

}  // namespace milvus::index::detail
