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
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <ranges>
#include <span>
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
template <typename Iterator, typename Value, typename Visit>
void
VisitGallopMatchRanges(Iterator first,
                       Iterator last,
                       const Value* queries,
                       size_t count,
                       Visit visit) {
    auto cursor = first;
    for (size_t i = 0; i < count && cursor != last; ++i) {
        const auto value = queries[i];
        const auto lo = GallopPartitionPoint(
            cursor, last, [&](const auto& entry) { return entry.a_ < value; });
        const auto hi = EqualRunEnd(lo, last, value);
        if (lo != hi) {
            visit(static_cast<size_t>(lo - first),
                  static_cast<size_t>(hi - first));
        }
        cursor = hi;
    }
}

// Queries searched together by LockstepLowerBounds. More lanes keep more
// cache misses in flight: on a multi-million-entry int64 index, 64 lanes were
// faster than 32 with cold caches and as fast with warm caches.
inline constexpr size_t kLockstepLanes = 64;

// Lanes of the next group for `rest` remaining queries. Groups are of equal
// size: a small last group would walk every level with few misses in flight
// and pay the full latency of each one.
inline size_t
LockstepGroupLanes(size_t rest) {
    const size_t groups = (rest + kLockstepLanes - 1) / kLockstepLanes;
    return (rest + groups - 1) / groups;
}

// Lower bounds of queries[0, lanes) in [first, first + size), size > 0.
// Every lane runs its own branch-free binary search, and the lanes advance
// one level at a time. A lane's probe never waits for another lane, so the
// cache misses of all lanes overlap; a separate search per query keeps one
// dependent miss in flight. Each lane prefetches its next probe, which starts
// that miss a whole pass over the lanes before the load.
//
// Probe steps of 256 entries or more are odd. With the default block size, a
// full key block of the blocked reader holds a power-of-two number of entries.
// Halving that size puts every probe of a level at a multiple of a large power
// of two, so the probes of the first levels fall into a few cache sets and
// evict each other before the next group reads them. Smaller steps stay
// len / 2: the odd steps above them have already spread the probes, and an odd
// step can add a level.
//
// While the first and the last lane take the same branch at a probe, every
// lane between them takes it too, because the queries are sorted, so one
// probe serves the whole group. A group whose queries fall between few keys
// then walks the index like a single search instead of once per lane. That
// shared search prefetches both candidates of its next probe, so that its
// consecutive misses overlap. The lanes split into their own searches at the
// first probe where the first and the last lane diverge, and both phases use
// the same probe steps.
template <typename Iterator, typename Value>
void
LockstepLowerBounds(Iterator first,
                    size_t size,
                    const Value* queries,
                    size_t lanes,
                    size_t* bounds) {
    // Any step in [1, len / 2] keeps the lower bound inside the remaining
    // range; ((len / 2) - 1) | 1 is the largest odd one.
    constexpr size_t kOddStepMin = 256;
    const auto step = [](size_t len) {
        const size_t half = len / 2;
        return half < kOddStepMin ? half : ((half - 1) | 1);
    };
    size_t shared = 0;
    size_t len = size;
    const auto low = queries[0];
    const auto high = queries[lanes - 1];
    while (len > 1) {
        const size_t half = step(len);
        const size_t rest = len - half;
        const size_t next = rest > 1 ? step(rest) : 0;
        __builtin_prefetch(&first[shared + next]);
        __builtin_prefetch(&first[shared + half + next]);
        const auto& probe = first[shared + half].a_;
        const bool below = probe < low;
        if (below != (probe < high)) {
            break;
        }
        shared += half * static_cast<size_t>(below);
        len = rest;
    }
    std::fill_n(bounds, lanes, shared);
    while (len > 1) {
        const size_t half = step(len);
        len -= half;
        const size_t next = len > 1 ? step(len) : 0;
        for (size_t lane = 0; lane < lanes; ++lane) {
            // Add a multiplied flag instead of selecting with ?: so that the
            // compiler emits a conditional move. GCC 12 compiles the select
            // into a branch, which mispredicts on half of the probes.
            bounds[lane] +=
                half * static_cast<size_t>(first[bounds[lane] + half].a_ <
                                           queries[lane]);
            __builtin_prefetch(&first[bounds[lane] + next]);
        }
    }
    for (size_t lane = 0; lane < lanes; ++lane) {
        bounds[lane] +=
            static_cast<size_t>(first[bounds[lane]].a_ < queries[lane]);
    }
}

// A query whose lower bound is the end of the previous query's run is
// resolved at the cursor with one comparison, while a lockstep lane pays a
// full search for it. When at least three quarters of the queries of a
// lockstep group were such queries, the queries that follow skip the lockstep:
// a query the cursor cannot resolve gallops from the cursor instead. After
// every kGallopStretch queries the same share decides again. A lower share
// switched lists whose other queries need long gallops, which cost more than
// the lanes saved.
inline bool
MostlyAtCursor(size_t at_cursor, size_t queries) {
    return at_cursor * 4 >= queries * 3;
}

// Queries handled while galloping before the share decides again: as many as
// one lockstep group, so that a list whose share changes along the key range
// returns to lockstep after one group's worth of gallops.
inline constexpr size_t kGallopStretch = kLockstepLanes;

// `queries` sorted and distinct.
template <typename Iterator, typename Value, typename Visit>
void
VisitLockstepMatchRanges(Iterator first,
                         Iterator last,
                         const Value* queries,
                         size_t count,
                         Visit visit) {
    const auto size = static_cast<size_t>(last - first);
    std::array<size_t, kLockstepLanes> bounds;
    auto cursor = first;
    size_t done = 0;
    bool galloping = false;
    size_t stretch_begin = 0;
    size_t stretch_searched = 0;
    while (done < count && cursor != last) {
        if (galloping && done - stretch_begin >= kGallopStretch) {
            const size_t stretch = done - stretch_begin;
            galloping = MostlyAtCursor(stretch - stretch_searched, stretch);
            stretch_begin = done;
            stretch_searched = 0;
        }
        // A query not above the key at the cursor has its lower bound there,
        // as in the galloping cursor: one comparison, no search. Lists that
        // hold most keys of a column, or many absent values between two
        // adjacent keys, take this path for most queries. For an absent
        // query EqualRunEnd returns the cursor, an empty run.
        const auto value = queries[done];
        if (!(cursor[0].a_ < value)) {
            const auto hi = EqualRunEnd(cursor, last, value);
            if (cursor != hi) {
                visit(static_cast<size_t>(cursor - first),
                      static_cast<size_t>(hi - first));
            }
            cursor = hi;
            ++done;
            continue;
        }
        if (galloping) {
            const auto lo =
                GallopPartitionPoint(cursor, last, [&](const auto& entry) {
                    return entry.a_ < value;
                });
            const auto hi = EqualRunEnd(lo, last, value);
            if (lo != hi) {
                visit(static_cast<size_t>(lo - first),
                      static_cast<size_t>(hi - first));
            }
            cursor = hi;
            ++done;
            ++stretch_searched;
            continue;
        }
        const size_t lanes = LockstepGroupLanes(count - done);
        const Value* group = queries + done;
        // Every group searches the whole index, not [cursor, last), so the
        // top levels of all groups probe the same entries and stay cached.
        LockstepLowerBounds(first, size, group, lanes, bounds.data());
        // The cursor check failed for the first lane, so only the others can
        // start at the previous lane's run end.
        size_t at_cursor = 0;
        size_t run_end = static_cast<size_t>(cursor - first);
        for (size_t lane = 0; lane < lanes; ++lane) {
            at_cursor += static_cast<size_t>(bounds[lane] == run_end);
            run_end = static_cast<size_t>(
                EqualRunEnd(first + bounds[lane], last, group[lane]) - first);
            if (bounds[lane] != run_end) {
                visit(bounds[lane], run_end);
            }
        }
        cursor = first + run_end;
        done += lanes;
        if (lanes > 1 && MostlyAtCursor(at_cursor, lanes - 1)) {
            galloping = true;
            stretch_begin = done;
            stretch_searched = 0;
        }
    }
}

// Fewer distinct queries in the key range than this take the galloping
// cursor, so a single query gallops. The count is that of one call, which for
// the blocked reader holds the queries of one key block. The gallop branches
// on each comparison: the branch predictor learns these branches when the
// same list is searched again and again, and mispredicts them when the list
// changes. In a microbenchmark with a different list in every call, the
// lockstep search was faster from two queries in every configuration tried:
// 10^4 to 10^7 entries, one 524,288-entry key block, clustered and adjacent
// values, 100 and 10,000 distinct keys, int64, int32 and double. For one
// query it was slower in one run and faster in another that laid the lists
// out differently in memory, so one query keeps the gallop. With the same
// list in every call, the gallop stayed faster up to 16 queries in some
// configurations.
inline constexpr size_t kLockstepMinQueries = 2;

// Visits the run [lo, hi) of entries equal to each query that occurs in
// [first, last), in increasing order. Runs are disjoint and not merged, and
// empty runs are not visited. `queries` is a contiguous range, sorted and
// distinct, ordered by the comparison that orders the entries. Queries
// outside [first key, last key] match nothing; callers drop them first,
// because the lockstep search would spend a full search on each of them.
template <typename Iterator, typename Queries, typename Visit>
void
VisitSortedMatchRanges(Iterator first,
                       Iterator last,
                       const Queries& queries,
                       Visit visit) {
    const auto* values = std::ranges::data(queries);
    const auto count = static_cast<size_t>(std::ranges::size(queries));
    // A bool list keeps the gallop. Both of its values start at the cursor,
    // so both searches make the same reads and visit the same runs, but for
    // IN (false, true) on a 1M-entry index with half or a tenth of the
    // entries false, the lockstep search took 5-18% longer.
    if (count < kLockstepMinQueries ||
        std::is_same_v<std::ranges::range_value_t<Queries>, bool>) {
        VisitGallopMatchRanges(first, last, values, count, visit);
    } else {
        VisitLockstepMatchRanges(first, last, values, count, visit);
    }
}

// The distinct non-NaN values of values[0, n) in increasing order. The plan
// parser sorts and deduplicates IN lists, so a strictly increasing list is
// used in place and only other callers pay for a sorted copy, which `sorted`
// then owns. Floating-point NaN never matches an indexed value under
// IEEE-754 and is dropped from the copy.
template <typename Value>
std::span<const Value>
SortedQueryKeys(size_t n,
                const Value* values,
                std::unique_ptr<Value[]>& sorted) {
    if (n == 0) {
        return {};
    }
    bool in_place =
        std::adjacent_find(values, values + n, [](Value a, Value b) {
            return !(a < b);
        }) == values + n;
    if constexpr (std::is_floating_point_v<Value>) {
        // Every comparison with NaN is false, so a strictly increasing list
        // can hold a NaN only as its single value.
        in_place = in_place && !std::isnan(values[0]);
    }
    if (in_place) {
        return {values, n};
    }
    // An array, not a vector: std::vector<bool> has no contiguous storage to
    // search.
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
    return {sorted.get(),
            static_cast<size_t>(std::unique(sorted.get(), end) - sorted.get())};
}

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
    std::unique_ptr<Value[]> sorted;
    const auto keys = SortedQueryKeys(n, values, sorted);
    const Value* queries = keys.data();
    const size_t count = keys.size();
    // Queries outside [first key, last key] match nothing; the lockstep
    // search would spend a full search on each of them.
    const auto min_key = first[0].a_;
    const auto max_key = last[-1].a_;
    const auto* lo = std::partition_point(
        queries, queries + count, [&](Value v) { return v < min_key; });
    const auto* hi = std::partition_point(
        lo, queries + count, [&](Value v) { return !(max_key < v); });
    const auto in_range = static_cast<size_t>(hi - lo);
    // At most one range per query; the ranges are disjoint and none is empty,
    // so there are also at most as many ranges as entries.
    ranges.reserve(std::min(in_range, static_cast<size_t>(last - first)));
    VisitSortedMatchRanges(first,
                           last,
                           std::span<const Value>(lo, in_range),
                           [&](size_t begin, size_t end) {
                               AppendSortedRange(ranges, begin, end);
                           });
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

// The first bytes of two strings are compared as one big-endian integer, so
// that integer order is byte order, and memcmp compares the rest only when
// they are equal. A memcmp call per probe made short keys slower. With warm
// caches one integer was as fast as two on short keys and faster after a
// long shared prefix, where memcmp decides; with cold caches both were as
// fast.
inline constexpr size_t kStringChunkBytes = sizeof(uint64_t);

inline uint64_t
LoadStringChunk(const char* data) {
    uint64_t chunk;
    std::memcpy(&chunk, data, sizeof(chunk));
    if constexpr (std::endian::native == std::endian::little) {
        chunk = __builtin_bswap64(chunk);
    }
    return chunk;
}

// A query value with its first kStringChunkBytes bytes, zero-padded past its
// end. It holds a pointer and a size, not a std::string_view, so that it is
// trivially default constructible: the default constructor of
// std::string_view is not trivial, and an array of kLockstepLanes probes would
// be zeroed on every call.
struct StringProbe {
    const char* data;
    size_t size;
    uint64_t chunk;
};
static_assert(std::is_trivially_default_constructible_v<StringProbe>);

inline StringProbe
MakeStringProbe(std::string_view value) {
    if (value.size() >= kStringChunkBytes) {
        return {value.data(), value.size(), LoadStringChunk(value.data())};
    }
    // The bytes after a query value may not be readable.
    uint64_t chunk = 0;
    for (size_t i = 0; i < value.size(); ++i) {
        chunk |= uint64_t{static_cast<unsigned char>(value[i])}
                 << (8 * (kStringChunkBytes - 1 - i));
    }
    return {value.data(), value.size(), chunk};
}

// Three-way comparison of a dictionary value with a probe, in the order of
// std::string_view: bytes as unsigned char, then length. At least
// kStringChunkBytes readable bytes must follow `value`: its first chunk is
// loaded whole and the bytes past its end are masked off.
inline int
CompareStringProbe(std::string_view value, const StringProbe& probe) {
    uint64_t chunk = LoadStringChunk(value.data());
    if (value.size() < kStringChunkBytes) {
        chunk &= ~(~uint64_t{0} >> (8 * value.size()));
    }
    if (chunk != probe.chunk) {
        return chunk < probe.chunk ? -1 : 1;
    }
    // Equal chunks, and one string ends in the chunk: it is a prefix of the
    // other.
    if (value.size() <= kStringChunkBytes || probe.size <= kStringChunkBytes) {
        return (value.size() > probe.size) - (value.size() < probe.size);
    }
    return std::string_view(value.data() + kStringChunkBytes,
                            value.size() - kStringChunkBytes)
        .compare(std::string_view(probe.data + kStringChunkBytes,
                                  probe.size - kStringChunkBytes));
}

// For each of probes[0, lanes), the position of the last dictionary value not
// above it; no probe may be below the first value. As in LockstepLowerBounds,
// the lanes run branch-free binary searches one level at a time. Reading a
// value takes two dependent loads, its offset and then its bytes, so each
// level makes two passes over the lanes: the first reads the offsets, which
// the previous level prefetched, and prefetches the bytes; the second
// compares and prefetches the offset of the next probe.
template <typename Dictionary>
void
LockstepStringPredecessors(const Dictionary& dictionary,
                           const StringProbe* probes,
                           size_t lanes,
                           size_t* bounds) {
    std::array<uint64_t, kLockstepLanes> offsets;
    std::fill_n(bounds, lanes, size_t{0});
    for (size_t len = dictionary.UniqueCount(); len > 1;) {
        const size_t half = len / 2;
        len -= half;
        for (size_t lane = 0; lane < lanes; ++lane) {
            offsets[lane] = dictionary.ValueOffset(bounds[lane] + half);
            dictionary.PrefetchValueBytes(offsets[lane]);
        }
        for (size_t lane = 0; lane < lanes; ++lane) {
            const auto value = dictionary.ValueAtOffset(offsets[lane]);
            bounds[lane] +=
                half * static_cast<size_t>(
                           CompareStringProbe(value, probes[lane]) <= 0);
            dictionary.PrefetchValueOffset(bounds[lane] + len / 2);
        }
    }
}

// `queries` sorted and distinct, none below the first value. Dictionary
// values are distinct, so the last value not above a query is the only one
// that can equal it, and the values after it are above every later query.
template <typename Dictionary, typename Match>
void
CollectLockstepStringMatches(const Dictionary& dictionary,
                             std::span<const std::string_view> queries,
                             Match match) {
    const size_t size = dictionary.UniqueCount();
    const size_t count = queries.size();
    const auto compare_at = [&](size_t i, const StringProbe& probe) {
        return CompareStringProbe(
            dictionary.ValueAtOffset(dictionary.ValueOffset(i)), probe);
    };
    // The probes of one group. Each query's probe is built once: the probe of
    // the cursor check becomes lane 0 of the group.
    std::array<StringProbe, kLockstepLanes> probes;
    std::array<size_t, kLockstepLanes> bounds;
    // Values before the cursor are below every remaining query.
    size_t cursor = 0;
    size_t done = 0;
    while (done < count && cursor != size) {
        // As in VisitLockstepMatchRanges, a query not above the value at the
        // cursor is resolved there with one comparison.
        probes[0] = MakeStringProbe(queries[done]);
        const int at_cursor = compare_at(cursor, probes[0]);
        if (at_cursor >= 0) {
            if (at_cursor == 0) {
                match(cursor);
                ++cursor;
            }
            ++done;
            continue;
        }
        const size_t lanes = LockstepGroupLanes(count - done);
        for (size_t lane = 1; lane < lanes; ++lane) {
            probes[lane] = MakeStringProbe(queries[done + lane]);
        }
        LockstepStringPredecessors(
            dictionary, probes.data(), lanes, bounds.data());
        for (size_t lane = 0; lane < lanes; ++lane) {
            if (compare_at(bounds[lane], probes[lane]) == 0) {
                match(bounds[lane]);
            }
        }
        cursor = bounds[lanes - 1] + 1;
        done += lanes;
    }
}

// Fewer string queries than this take the gallop, so a single query gallops.
// In a microbenchmark on a 1M-value dictionary with lists of absent values,
// the lockstep search was faster from two queries, both with a different list
// in every call and with the same list in every call. For one query the
// gallop was faster.
inline constexpr size_t kLockstepMinStringQueries = 2;

// A lockstep lane walks all log2(size) levels, while the gallop moves its
// cursor by about the distance between matches. For lists of 16 and 256
// present values that changed in every call, the gallop was 10-27% faster
// with two or three dictionary values per query, the two were within 3% with
// four and eight, and the lockstep search was faster with one.
inline constexpr size_t kLockstepMinValuesPerQuery = 4;

// Calls match(i) once for each position i, in increasing order, whose value
// equals any of `queries`, which must be strictly increasing and inside
// [first value, last value] of the dictionary. The dictionary holds strictly
// increasing values at positions [0, UniqueCount()) and stores each value at
// an offset, read in two steps so that a search can prefetch each step:
//   size_t UniqueCount() const;
//   void PrefetchValueOffset(size_t i) const;
//   uint64_t ValueOffset(size_t i) const;
//   void PrefetchValueBytes(uint64_t offset) const;
//   std::string_view ValueAtOffset(uint64_t offset) const;
// At least kStringChunkBytes readable bytes must follow every value. The
// blocked reader passes each key block only the queries between its first and
// last key, so this search does not trim them again.
template <typename Dictionary, typename Match>
void
VisitOrderedStringMatchesInRange(const Dictionary& dictionary,
                                 std::span<const std::string_view> queries,
                                 Match match) {
    const size_t size = dictionary.UniqueCount();
    if (queries.empty() || size == 0) {
        return;
    }
    const size_t count = queries.size();
    if (count < kLockstepMinStringQueries ||
        size < kLockstepMinValuesPerQuery * count) {
        VisitOrderedMatches(
            size,
            queries,
            [&](size_t i) {
                return dictionary.ValueAtOffset(dictionary.ValueOffset(i));
            },
            [&](size_t i, auto) { match(i); });
        return;
    }
    CollectLockstepStringMatches(dictionary, queries, match);
}

// VisitOrderedStringMatchesInRange for strictly increasing `queries` with any
// values.
template <typename Dictionary, typename Match>
void
VisitOrderedStringMatches(const Dictionary& dictionary,
                          std::span<const std::string_view> queries,
                          Match match) {
    const size_t size = dictionary.UniqueCount();
    // A single query takes the gallop untrimmed: trimming reads two values.
    if (queries.size() < kLockstepMinStringQueries || size == 0) {
        VisitOrderedStringMatchesInRange(dictionary, queries, match);
        return;
    }
    // Queries outside [first value, last value] match nothing; the lockstep
    // search would spend a full search on each of them.
    const auto first_value =
        dictionary.ValueAtOffset(dictionary.ValueOffset(0));
    const auto last_value =
        dictionary.ValueAtOffset(dictionary.ValueOffset(size - 1));
    const auto lo = std::partition_point(
        queries.begin(), queries.end(), [&](std::string_view v) {
            return v < first_value;
        });
    const auto hi =
        std::partition_point(lo, queries.end(), [&](std::string_view v) {
            return !(last_value < v);
        });
    VisitOrderedStringMatchesInRange(
        dictionary, std::span<const std::string_view>(lo, hi), match);
}

// VisitOrderedStringMatches for a list of `n` values in any order, with
// duplicates.
template <typename Dictionary, typename Match>
void
VisitStringDictionaryMatches(const Dictionary& dictionary,
                             size_t n,
                             const std::string_view* values,
                             Match match) {
    // The plan parser sorts and deduplicates IN lists, so only other callers
    // pay for a sorted copy.
    std::span<const std::string_view> queries(values, n);
    std::vector<std::string_view> sorted;
    if (std::adjacent_find(queries.begin(),
                           queries.end(),
                           [](std::string_view a, std::string_view b) {
                               return !(a < b);
                           }) != queries.end()) {
        sorted.assign(queries.begin(), queries.end());
        std::sort(sorted.begin(), sorted.end());
        sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
        queries = sorted;
    }
    VisitOrderedStringMatches(dictionary, queries, match);
}

}  // namespace milvus::index::detail
