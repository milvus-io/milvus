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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "index/scalar/sort/IndexStructure.h"
#include "index/scalar/sort/SortedMembership.h"

namespace milvus::index {
namespace {

template <typename T>
class SortedMembershipTest : public testing::Test {};
using SortedMembershipTypes =
    testing::Types<int8_t, int16_t, int32_t, int64_t, bool, float, double>;
TYPED_TEST_SUITE(SortedMembershipTest, SortedMembershipTypes);

TYPED_TEST(SortedMembershipTest, RandomizedScanOracle) {
    using T = TypeParam;
    using Entry = IndexStructure<T>;
    std::mt19937_64 rng(53853);
    for (size_t row_count : {0, 1, 2, 63, 64, 65, 127, 128, 129, 1024}) {
        for (int null_mode : {0, 1, 2}) {
            std::vector<Entry> entries;
            std::vector<T> rows(row_count);
            std::vector<bool> valid(row_count);
            for (size_t i = 0; i < row_count; ++i) {
                if constexpr (std::is_same_v<T, bool>) {
                    rows[i] = rng() % 2;
                } else {
                    rows[i] =
                        static_cast<T>(static_cast<int>(rng() % 101) - 50);
                    if (i % 19 == 0)
                        rows[i] = std::numeric_limits<T>::lowest();
                    if (i % 19 == 1)
                        rows[i] = std::numeric_limits<T>::max();
                    if constexpr (std::is_floating_point_v<T>) {
                        if (i % 19 == 2)
                            rows[i] = -std::numeric_limits<T>::infinity();
                        if (i % 19 == 3)
                            rows[i] = std::numeric_limits<T>::infinity();
                        if (i % 19 == 4)
                            rows[i] = T(-0.0);
                        if (i % 19 == 5)
                            rows[i] = T(0.0);
                        if (i % 19 == 6)
                            rows[i] = T(1.25);
                        if (i % 19 == 7)
                            rows[i] = std::nextafter(T(1.25), T(2));
                        if (i % 19 == 8)
                            rows[i] = -std::numeric_limits<T>::denorm_min();
                    }
                }
                valid[i] = null_mode == 0 || (null_mode == 1 && i % 3 != 0);
                if (valid[i])
                    entries.emplace_back(rows[i], i);
            }
            std::sort(entries.begin(), entries.end());
            for (size_t n : {0, 1, 2, 127, 128, 129, 2048}) {
                SCOPED_TRACE(testing::Message()
                             << "rows=" << row_count
                             << " null_mode=" << null_mode << " terms=" << n);
                auto queries = std::make_unique<T[]>(n);
                for (size_t i = 0; i < n; ++i) {
                    if (row_count && i % 2 == 0)
                        queries[i] = rows[rng() % row_count];
                    else if constexpr (std::is_same_v<T, bool>)
                        queries[i] = rng() % 2;
                    else
                        queries[i] =
                            static_cast<T>(static_cast<int>(rng() % 121) - 60);
                }
                for (int order : {0, 1, 2}) {
                    if (n && order == 1)
                        std::sort(queries.get(), queries.get() + n);
                    if (n && order == 2)
                        std::reverse(queries.get(), queries.get() + n);
                    std::vector<unsigned char> original(n * sizeof(T));
                    if (n)
                        std::memcpy(
                            original.data(), queries.get(), original.size());
                    std::vector<int> visits(row_count, 0);
                    std::vector<bool> in(row_count, false), not_in = valid;
                    size_t validations = 0;
                    // Null pointers model a loaded all-NULL index.
                    const Entry* first =
                        entries.empty() ? nullptr : entries.data();
                    const Entry* last =
                        entries.empty() ? nullptr : first + entries.size();
                    detail::VisitSortedMatches(
                        first,
                        last,
                        n,
                        n ? queries.get() : nullptr,
                        [&](int32_t row) {
                            ++visits[row];
                            in[row] = true;
                            not_in[row] = false;
                        },
                        [&](T value, const Entry& entry) {
                            EXPECT_EQ(entry.a_, value);
                            ++validations;
                        });
                    size_t hits = 0;
                    for (size_t row = 0; row < row_count; ++row) {
                        bool hit = false;
                        for (size_t i = 0; i < n; ++i)
                            hit |= rows[row] == queries[i];
                        EXPECT_EQ(in[row], valid[row] && hit);
                        EXPECT_EQ(not_in[row], valid[row] && !hit);
                        EXPECT_EQ(visits[row], valid[row] && hit ? 1 : 0);
                        hits += valid[row] && hit;
                    }
                    EXPECT_EQ(validations, hits);
                    // The ranges cover exactly the visited entries, in
                    // order, and merge whenever two of them touch.
                    detail::SortedRanges ranges{{0, 0}};
                    ASSERT_TRUE(detail::CollectSortedMatchRanges(
                        first, last, n, n ? queries.get() : nullptr, ranges));
                    std::vector<int> covered(row_count, 0);
                    for (size_t i = 0; i < ranges.size(); ++i) {
                        const auto [lo, hi] = ranges[i];
                        EXPECT_LT(lo, hi);
                        EXPECT_LE(hi, entries.size());
                        if (i > 0) {
                            EXPECT_LT(ranges[i - 1].second, lo);
                        }
                        for (auto e = lo; e < hi && hi <= entries.size(); ++e)
                            ++covered[entries[e].idx_];
                    }
                    EXPECT_EQ(covered, visits);
                    if (n)
                        EXPECT_EQ(std::memcmp(original.data(),
                                              queries.get(),
                                              original.size()),
                                  0);
                }
            }
        }
    }
}

template <typename T>
class SortedFloatingMembershipTest : public testing::Test {};
using FloatingMembershipTypes = testing::Types<float, double>;
TYPED_TEST_SUITE(SortedFloatingMembershipTest, FloatingMembershipTypes);

TYPED_TEST(SortedFloatingMembershipTest, NaNIsSkippedInSortedMembership) {
    using T = TypeParam;
    using Entry = IndexStructure<T>;
    std::vector<Entry> entries;
    const T rows[] = {-std::numeric_limits<T>::infinity(),
                      T(-1),
                      T(-0.0),
                      T(0.0),
                      std::numeric_limits<T>::denorm_min(),
                      T(1),
                      std::numeric_limits<T>::infinity()};
    for (size_t i = 0; i < std::size(rows); ++i)
        entries.emplace_back(rows[i], i);
    const T nan = std::numeric_limits<T>::quiet_NaN();
    for (const auto& queries : std::vector<std::vector<T>>{
             {nan},
             {nan, T(0), nan},
             {T(1), nan, T(-1)},
             {nan, -nan, std::numeric_limits<T>::infinity()}}) {
        auto original = queries;
        std::vector<int32_t> expected, actual;
        size_t validations = 0;
        std::vector<T> finite_queries;
        for (T value : queries) {
            if (!std::isnan(value)) {
                finite_queries.push_back(value);
            }
        }
        std::sort(finite_queries.begin(), finite_queries.end());
        finite_queries.erase(
            std::unique(finite_queries.begin(), finite_queries.end()),
            finite_queries.end());
        for (T value : finite_queries) {
            auto lb =
                std::lower_bound(entries.begin(), entries.end(), Entry(value));
            auto ub = std::upper_bound(lb, entries.end(), Entry(value));
            for (; lb != ub; ++lb) expected.push_back(lb->idx_);
        }
        detail::VisitSortedMatches(
            entries.begin(),
            entries.end(),
            queries.size(),
            queries.data(),
            [&](int32_t row) { actual.push_back(row); },
            [&](T value, const Entry& entry) {
                EXPECT_FALSE(std::isnan(value));
                EXPECT_EQ(entry.a_, value);
                ++validations;
            });
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(validations, expected.size());
        // Ranges skip NaN and cover the exact same finite matches as VisitSortedMatches.
        detail::SortedRanges ranges{{0, 1}};
        ASSERT_TRUE(detail::CollectSortedMatchRanges(entries.begin(),
                                                     entries.end(),
                                                     queries.size(),
                                                     queries.data(),
                                                     ranges));
        std::vector<int32_t> covered;
        for (size_t i = 0; i < ranges.size(); ++i) {
            const auto [lo, hi] = ranges[i];
            EXPECT_LT(lo, hi);
            EXPECT_LE(hi, entries.size());
            if (i > 0) {
                EXPECT_LT(ranges[i - 1].second, lo);
            }
            for (size_t e = lo; e < hi && hi <= entries.size(); ++e) {
                covered.push_back(entries[e].idx_);
            }
        }
        EXPECT_EQ(covered, expected);
        EXPECT_EQ(
            std::memcmp(
                queries.data(), original.data(), queries.size() * sizeof(T)),
            0);
    }
}

// Values at the ends of the domain of T and values that compare specially.
template <typename T>
std::vector<T>
SpecialValues() {
    using Limits = std::numeric_limits<T>;
    if constexpr (std::is_same_v<T, bool>) {
        return {false, true};
    } else if constexpr (std::is_floating_point_v<T>) {
        return {-Limits::infinity(),
                Limits::lowest(),
                T(-1),
                -Limits::denorm_min(),
                T(-0.0),
                T(0.0),
                Limits::denorm_min(),
                T(1),
                Limits::max(),
                Limits::infinity()};
    } else {
        return {Limits::lowest(),
                static_cast<T>(Limits::lowest() + 1),
                T(-1),
                T(0),
                T(1),
                static_cast<T>(Limits::max() - 1),
                Limits::max()};
    }
}

// Integers cover the whole domain; floating-point values are finite.
template <typename T>
T
RandomValue(std::mt19937_64& rng) {
    if constexpr (std::is_same_v<T, bool>) {
        return rng() % 2;
    } else if constexpr (std::is_integral_v<T>) {
        return static_cast<T>(rng());
    } else {
        return static_cast<T>(static_cast<int64_t>(rng() % 2000001) - 1000000) /
               T(8);
    }
}

// Sorted keys: no keys, one key, unique keys, long equal runs as in a
// low-cardinality column, the extremes of the domain, and short runs.
template <typename T>
std::vector<std::pair<std::string, std::vector<T>>>
IndexShapes(std::mt19937_64& rng) {
    std::vector<std::pair<std::string, std::vector<T>>> shapes;
    shapes.emplace_back("empty", std::vector<T>{});
    shapes.emplace_back("one", std::vector<T>{T(1)});
    std::vector<T> unique;
    if constexpr (std::is_same_v<T, bool>) {
        unique = {false, true};
    } else if constexpr (sizeof(T) == 1) {
        for (int v = -100; v <= 100; ++v) {
            unique.push_back(static_cast<T>(v));
        }
    } else {
        for (int i = 0; i < 4500; ++i) {
            unique.push_back(RandomValue<T>(rng));
        }
    }
    shapes.emplace_back("unique", unique);
    std::vector<T> runs;
    for (int v : {-20, -10, 0, 10, 20}) {
        if (std::is_same_v<T, bool> && v != -20 && v != 20) {
            continue;
        }
        const T key = std::is_same_v<T, bool> ? T(v > 0) : static_cast<T>(v);
        runs.insert(runs.end(), 300 + rng() % 1200, key);
    }
    shapes.emplace_back("runs", runs);
    shapes.emplace_back("single_run", std::vector<T>(2000, static_cast<T>(7)));
    std::vector<T> extremes;
    for (T v : SpecialValues<T>()) {
        extremes.insert(extremes.end(), 1 + rng() % 40, v);
    }
    shapes.emplace_back("extremes", extremes);
    std::vector<T> short_runs;
    for (int i = 0; i < 3000; ++i) {
        short_runs.push_back(
            std::is_same_v<T, bool>
                ? T(rng() % 2)
                : static_cast<T>(static_cast<int>(rng() % 601) - 300));
    }
    shapes.emplace_back("short_runs", short_runs);
    for (auto& [name, keys] : shapes) {
        std::sort(keys.begin(), keys.end());
        if (name == "unique") {
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
        }
    }
    return shapes;
}

// Distinct values in [keys.front(), keys.back()]: every key and, between two
// neighbouring keys, a value that is not a key.
template <typename T>
std::vector<T>
InRangeValues(const std::vector<T>& keys) {
    std::vector<T> values;
    for (auto it = keys.begin(); it != keys.end();) {
        const T key = *it;
        values.push_back(key);
        it = std::upper_bound(it, keys.end(), key);
        if (it == keys.end()) {
            break;
        }
        if constexpr (std::is_floating_point_v<T>) {
            const T gap = std::nextafter(key, *it);
            if (gap < *it) {
                values.push_back(gap);
            }
        } else if constexpr (!std::is_same_v<T, bool>) {
            if (static_cast<T>(key + 1) < *it) {
                values.push_back(static_cast<T>(key + 1));
            }
        }
    }
    return values;
}

// Distinct values below the first key or above the last one.
template <typename T>
std::vector<T>
OutsideValues(const std::vector<T>& keys, std::mt19937_64& rng) {
    std::vector<T> values;
    const auto outside = [&](T v) {
        return v < keys.front() || keys.back() < v;
    };
    for (T v : SpecialValues<T>()) {
        if (outside(v)) {
            values.push_back(v);
        }
    }
    for (int i = 0; i < 200; ++i) {
        const T v = RandomValue<T>(rng);
        if (outside(v)) {
            values.push_back(v);
        }
    }
    std::sort(values.begin(), values.end());
    values.erase(std::unique(values.begin(), values.end()), values.end());
    return values;
}

// Lists of up to `length` values from `pool` in the orders callers pass:
// strictly increasing (the plan parser's form), sorted with duplicates,
// reversed, and unordered with duplicates.
template <typename T>
std::vector<std::pair<std::string, std::vector<T>>>
QueryLists(std::vector<T> pool, size_t length, std::mt19937_64& rng) {
    std::vector<T> increasing, duplicated, unordered;
    if (!pool.empty()) {
        const size_t distinct = std::min(length, pool.size());
        for (size_t i = 0; i < distinct; ++i) {
            const size_t j = i + rng() % (pool.size() - i);
            const T picked = pool[j];
            pool[j] = pool[i];
            pool[i] = picked;
            increasing.push_back(picked);
        }
        for (size_t i = 0; i < length; ++i) {
            duplicated.push_back(pool[rng() % pool.size()]);
            unordered.push_back(pool[rng() % pool.size()]);
        }
    }
    std::sort(increasing.begin(), increasing.end());
    std::sort(duplicated.begin(), duplicated.end());
    std::vector<T> reversed(increasing.rbegin(), increasing.rend());
    return {{"increasing", increasing},
            {"duplicated", duplicated},
            {"reversed", reversed},
            {"unordered", unordered}};
}

// Distinct non-NaN queries in [first key, last key]: the count that decides
// between the gallop and the lockstep search.
template <typename T>
size_t
InRangeQueryCount(const std::vector<T>& keys, const std::vector<T>& queries) {
    std::vector<T> in_range;
    for (T q : queries) {
        if (!keys.empty() && !(q < keys.front()) && !(keys.back() < q)) {
            in_range.push_back(q);
        }
    }
    std::sort(in_range.begin(), in_range.end());
    return static_cast<size_t>(std::unique(in_range.begin(), in_range.end()) -
                               in_range.begin());
}

// Ranges of the keys equal to any of `needles`, from a lookup of every key,
// independent of the searches under test. NaN needles match nothing.
template <typename T>
detail::SortedRanges
BruteForceRanges(const std::vector<T>& keys, std::vector<T> needles) {
    std::sort(needles.begin(), needles.end());
    detail::SortedRanges expected;
    for (size_t e = 0; e < keys.size(); ++e) {
        if (!std::binary_search(needles.begin(), needles.end(), keys[e])) {
            continue;
        }
        if (!expected.empty() && expected.back().second == e) {
            ++expected.back().second;
        } else {
            expected.emplace_back(e, e + 1);
        }
    }
    return expected;
}

// The runs VisitSortedMatchRanges must visit for sorted, distinct `queries`:
// for each query that is a key, the run of entries equal to it, in increasing
// order, never merged with the run of a neighbouring query.
template <typename T>
detail::SortedRanges
BruteForceRunsPerQuery(const std::vector<T>& keys,
                       const std::vector<T>& queries) {
    detail::SortedRanges runs;
    for (T q : queries) {
        const auto [lo, hi] = std::equal_range(keys.begin(), keys.end(), q);
        if (lo != hi) {
            runs.emplace_back(static_cast<size_t>(lo - keys.begin()),
                              static_cast<size_t>(hi - keys.begin()));
        }
    }
    return runs;
}

// Calls VisitSortedMatchRanges the way its callers do: sorted, distinct,
// non-NaN queries inside [first key, last key].
template <typename T>
void
ExpectRunsPerQuery(const std::vector<T>& keys, std::vector<T> needles) {
    using Entry = IndexStructure<T>;
    std::sort(needles.begin(), needles.end());
    needles.erase(std::unique(needles.begin(), needles.end()), needles.end());
    std::vector<T> queries;
    for (T q : needles) {
        if (!keys.empty() && !(q < keys.front()) && !(keys.back() < q)) {
            queries.push_back(q);
        }
    }
    std::vector<Entry> entries;
    for (size_t i = 0; i < keys.size(); ++i) {
        entries.emplace_back(keys[i], static_cast<int32_t>(i));
    }
    // An array, not a vector: std::vector<bool> has no contiguous storage. Of
    // the exact size, so that a read past the last query is a heap overflow
    // under AddressSanitizer.
    auto values = std::make_unique<T[]>(queries.size());
    std::copy(queries.begin(), queries.end(), values.get());
    detail::SortedRanges visits;
    detail::VisitSortedMatchRanges(
        entries.data(),
        entries.data() + entries.size(),
        std::span<const T>(values.get(), queries.size()),
        [&](size_t begin, size_t end) { visits.emplace_back(begin, end); });
    EXPECT_EQ(visits, BruteForceRunsPerQuery(keys, queries));
}

template <typename T>
void
ExpectBruteForceRanges(const std::vector<T>& keys,
                       const std::vector<T>& queries) {
    using Entry = IndexStructure<T>;
    std::vector<Entry> entries;
    for (size_t i = 0; i < keys.size(); ++i) {
        entries.emplace_back(keys[i], static_cast<int32_t>(i));
    }
    std::vector<T> needles;
    for (T q : queries) {
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(q)) {
                continue;
            }
        }
        needles.push_back(q);
    }
    const auto expected = BruteForceRanges(keys, needles);
    const size_t n = queries.size();
    // Of the exact size, as in ExpectRunsPerQuery.
    auto values = std::make_unique<T[]>(n);
    std::copy(queries.begin(), queries.end(), values.get());
    std::vector<unsigned char> original(n * sizeof(T));
    if (n) {
        std::memcpy(original.data(), values.get(), original.size());
    }
    // Stale ranges must not survive the call.
    detail::SortedRanges ranges{{3, 5}};
    const Entry* first = entries.data();
    EXPECT_TRUE(detail::CollectSortedMatchRanges(
        first, first + entries.size(), n, n ? values.get() : nullptr, ranges));
    EXPECT_EQ(ranges, expected);
    if (n) {
        EXPECT_EQ(std::memcmp(original.data(), values.get(), original.size()),
                  0);
    }
    ExpectRunsPerQuery(keys, needles);
}

TYPED_TEST(SortedMembershipTest, CollectRangesMatchBruteForce) {
    using T = TypeParam;
    std::mt19937_64 rng(20261225);
    std::vector<size_t> in_range_counts;
    for (const auto& [shape, keys] : IndexShapes<T>(rng)) {
        std::vector<std::pair<std::string, std::vector<T>>> pools;
        if (keys.empty()) {
            std::vector<T> any = SpecialValues<T>();
            for (int i = 0; i < 200; ++i) {
                any.push_back(RandomValue<T>(rng));
            }
            pools.emplace_back("any", any);
        } else {
            const auto in_range = InRangeValues(keys);
            const auto outside = OutsideValues(keys, rng);
            std::vector<T> mixed;
            std::merge(in_range.begin(),
                       in_range.end(),
                       outside.begin(),
                       outside.end(),
                       std::back_inserter(mixed));
            pools.emplace_back("in_range", in_range);
            pools.emplace_back("mixed", mixed);
            pools.emplace_back("outside", outside);
        }
        for (const auto& [pool_name, pool] : pools) {
            for (size_t length : {size_t{0},
                                  size_t{1},
                                  size_t{2},
                                  size_t{3},
                                  size_t{4},
                                  size_t{63},
                                  size_t{64},
                                  size_t{65},
                                  size_t{127},
                                  size_t{128},
                                  size_t{129},
                                  size_t{3000}}) {
                for (const auto& [order, queries] :
                     QueryLists(pool, length, rng)) {
                    SCOPED_TRACE(testing::Message()
                                 << "index=" << shape << " pool=" << pool_name
                                 << " length=" << length << " order=" << order);
                    in_range_counts.push_back(InRangeQueryCount(keys, queries));
                    ExpectBruteForceRanges(keys, queries);
                }
            }
        }
    }
    // Both searches and the group boundaries of the lockstep search ran.
    std::vector<size_t> required{0, 1, 2};
    if constexpr (!std::is_same_v<T, bool>) {
        required.insert(required.end(),
                        {size_t{3},
                         size_t{4},
                         size_t{63},
                         size_t{64},
                         size_t{65},
                         size_t{127},
                         size_t{128},
                         size_t{129}});
    }
    for (size_t count : required) {
        EXPECT_NE(
            std::find(in_range_counts.begin(), in_range_counts.end(), count),
            in_range_counts.end())
            << count;
    }
    if constexpr (!std::is_same_v<T, bool> && sizeof(T) > 1) {
        EXPECT_GE(
            *std::max_element(in_range_counts.begin(), in_range_counts.end()),
            size_t{3000});
    }
}

// Equal, or both NaN.
template <typename T>
bool
SameValue(T a, T b) {
    if constexpr (std::is_floating_point_v<T>) {
        return a == b || (std::isnan(a) && std::isnan(b));
    } else {
        return a == b;
    }
}

// SortedQueryKeys returns the distinct non-NaN values of `list` in
// increasing order. Only a strictly increasing NaN-free list is returned in
// place; any other list is copied into `sorted`. The input is not modified.
template <typename T>
void
ExpectQueryKeys(const std::vector<T>& list, bool in_place) {
    std::vector<T> expected;
    for (T v : list) {
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(v)) {
                continue;
            }
        }
        expected.push_back(v);
    }
    std::sort(expected.begin(), expected.end());
    expected.erase(std::unique(expected.begin(), expected.end()),
                   expected.end());
    // An array, not a vector: std::vector<bool> has no data().
    auto values = std::make_unique<T[]>(std::max<size_t>(list.size(), 1));
    std::copy(list.begin(), list.end(), values.get());
    std::unique_ptr<T[]> sorted;
    const auto keys =
        detail::SortedQueryKeys(list.size(), values.get(), sorted);
    EXPECT_EQ(std::vector<T>(keys.begin(), keys.end()), expected);
    EXPECT_EQ(!list.empty() && keys.data() == values.get(), in_place);
    EXPECT_EQ(sorted == nullptr, list.empty() || in_place);
    EXPECT_TRUE(
        std::equal(list.begin(), list.end(), values.get(), SameValue<T>));
}

TYPED_TEST(SortedMembershipTest, QueryKeysUseStrictlyIncreasingListsInPlace) {
    using T = TypeParam;
    ExpectQueryKeys<T>({}, false);
    if constexpr (std::is_same_v<T, bool>) {
        ExpectQueryKeys<T>({false}, true);
        ExpectQueryKeys<T>({true}, true);
        ExpectQueryKeys<T>({false, true}, true);
        ExpectQueryKeys<T>({true, false}, false);
        ExpectQueryKeys<T>({true, true}, false);
        ExpectQueryKeys<T>({false, false, true}, false);
    } else {
        std::mt19937_64 rng(20261228);
        for (size_t length : {1, 2, 3, 4, 63, 64, 65, 101}) {
            std::vector<T> increasing;
            for (int v = -50; v <= 50; ++v) {
                increasing.push_back(static_cast<T>(v));
            }
            std::shuffle(increasing.begin(), increasing.end(), rng);
            increasing.resize(length);
            std::sort(increasing.begin(), increasing.end());
            SCOPED_TRACE(testing::Message() << "length=" << length);
            ExpectQueryKeys(increasing, true);
            if (length > 1) {
                ExpectQueryKeys(
                    std::vector<T>(increasing.rbegin(), increasing.rend()),
                    false);
                auto swapped = increasing;
                std::swap(swapped[length / 2 - 1], swapped[length / 2]);
                ExpectQueryKeys(swapped, false);
            }
            auto repeated = increasing;
            repeated.insert(repeated.begin() + length / 2,
                            increasing[length / 2]);
            ExpectQueryKeys(repeated, false);
            auto shuffled = repeated;
            std::shuffle(shuffled.begin(), shuffled.end(), rng);
            ExpectQueryKeys(shuffled, false);
        }
    }
    if constexpr (std::is_floating_point_v<T>) {
        const T nan = std::numeric_limits<T>::quiet_NaN();
        const T inf = std::numeric_limits<T>::infinity();
        ExpectQueryKeys<T>({-inf, T(0), inf}, true);
        ExpectQueryKeys<T>({nan}, false);
        ExpectQueryKeys<T>({nan, nan}, false);
        ExpectQueryKeys<T>({T(1), nan}, false);
        ExpectQueryKeys<T>({nan, T(1)}, false);
        ExpectQueryKeys<T>({T(1), nan, T(2)}, false);
        ExpectQueryKeys<T>({-nan, T(1), T(2)}, false);
        // -0 and +0 are one key.
        ExpectQueryKeys<T>({-T(0), T(0)}, false);
    }
}

TEST(SortedMembershipTest, QueryKeysUseStrictlyIncreasingStringsInPlace) {
    using std::string_view_literals::operator""sv;
    ExpectQueryKeys<std::string_view>({""sv, "a"sv, "ab"sv, "b"sv}, true);
    ExpectQueryKeys<std::string_view>({"b"sv, "a"sv}, false);
    ExpectQueryKeys<std::string_view>({"a"sv, "a"sv}, false);
    ExpectQueryKeys<std::string_view>({"a\0b"sv, "a"sv, "\xff"sv, "a\0b"sv},
                                      false);
}

// The lists of these tests need more distinct values than bool has.
template <typename T>
class SortedLockstepPathTest : public testing::Test {};
using LockstepPathTypes =
    testing::Types<int8_t, int16_t, int32_t, int64_t, float, double>;
TYPED_TEST_SUITE(SortedLockstepPathTest, LockstepPathTypes);

// Sorted keys from (key, run length) pairs in increasing key order. Keys are
// small integers, exact in every tested type.
template <typename T>
std::vector<T>
RunKeys(const std::vector<std::pair<int, size_t>>& runs) {
    std::vector<T> keys;
    for (const auto& [key, length] : runs) {
        keys.insert(keys.end(), length, static_cast<T>(key));
    }
    return keys;
}

// Checks the strictly increasing list, searched in place, and its reverse,
// which takes the sorted copy.
template <typename T>
void
ExpectRangesInBothOrders(const std::vector<T>& keys,
                         const std::vector<int>& increasing) {
    std::vector<T> queries;
    for (int v : increasing) {
        queries.push_back(static_cast<T>(v));
    }
    ExpectBruteForceRanges(keys, queries);
    std::reverse(queries.begin(), queries.end());
    ExpectBruteForceRanges(keys, queries);
}

// Calls the lockstep search directly, without the caller's trimming, on
// arrays of the exact size, so that a read past either end is a heap overflow
// under AddressSanitizer.
template <typename T>
void
ExpectLockstepRanges(const std::vector<T>& keys,
                     const std::vector<int>& increasing) {
    using Entry = IndexStructure<T>;
    auto entries = std::make_unique<Entry[]>(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        entries[i] = Entry(keys[i], static_cast<int32_t>(i));
    }
    std::vector<T> needles;
    auto queries = std::make_unique<T[]>(increasing.size());
    for (size_t i = 0; i < increasing.size(); ++i) {
        queries[i] = static_cast<T>(increasing[i]);
        needles.push_back(queries[i]);
    }
    detail::SortedRanges ranges;
    detail::VisitLockstepMatchRanges(entries.get(),
                                     entries.get() + keys.size(),
                                     queries.get(),
                                     increasing.size(),
                                     [&](size_t begin, size_t end) {
                                         detail::AppendSortedRange(
                                             ranges, begin, end);
                                     });
    EXPECT_EQ(ranges, BruteForceRanges(keys, needles));
}

// Integers in [lo, hi] with the given step.
std::vector<int>
Sequence(int lo, int hi, int step = 1) {
    std::vector<int> values;
    for (int v = lo; v <= hi; v += step) {
        values.push_back(v);
    }
    return values;
}

std::vector<int>
Concat(std::initializer_list<std::vector<int>> parts) {
    std::vector<int> values;
    for (const auto& part : parts) {
        values.insert(values.end(), part.begin(), part.end());
    }
    return values;
}

// LockstepLowerBounds against std::lower_bound at sizes around powers of two,
// the sizes of full key blocks, up to a block of 2^19 entries, and around 512,
// the first size with an odd step. The keys are distinct where the type has
// enough values. Groups of 1 to 64 lanes take every key, every gap between
// keys and the values outside, so that every position is a lower bound; above
// 4097 entries, every 61st of them. Random groups have first and last values
// between 2 and 2^20 apart, so that the lanes share the search for every
// number of levels, and lie below the first key and above the last key.
// Arrays of the exact size, so that a probe past the end is a heap overflow
// under AddressSanitizer.
TYPED_TEST(SortedLockstepPathTest,
           LockstepLowerBoundsAtSizesAroundPowersOfTwo) {
    using T = TypeParam;
    using Entry = IndexStructure<T>;
    std::mt19937_64 rng(20261226);
    const auto expect_lower_bounds =
        [](const Entry* entries, size_t size, const T* values, size_t count) {
            std::array<size_t, detail::kLockstepLanes> bounds{};
            detail::LockstepLowerBounds(
                entries, size, values, count, bounds.data());
            for (size_t lane = 0; lane < count; ++lane) {
                const auto* expected = std::lower_bound(
                    entries,
                    entries + size,
                    values[lane],
                    [](const Entry& e, T v) { return e.a_ < v; });
                EXPECT_EQ(bounds[lane], static_cast<size_t>(expected - entries))
                    << "value " << +values[lane];
            }
        };
    const size_t sizes[] = {1,    2,    3,    4,     5,
                            7,    8,    9,    15,    16,
                            17,   31,   32,   33,    511,
                            512,  513,  1023, 1024,  1025,
                            4095, 4096, 4097, 65536, size_t{1} << 19};
    for (size_t size : sizes) {
        // Keys from -distinct in steps of two, with runs of equal keys when T
        // has fewer values than the size requires.
        const auto distinct = static_cast<int64_t>(
            std::min(static_cast<double>(std::numeric_limits<T>::max()) / 2,
                     static_cast<double>(size)));
        auto entries = std::make_unique<Entry[]>(size);
        for (size_t i = 0; i < size; ++i) {
            const int64_t key = 2 * (static_cast<int64_t>(i) * distinct /
                                     static_cast<int64_t>(size)) -
                                distinct;
            entries[i] = Entry(static_cast<T>(key), static_cast<int32_t>(i));
        }
        const int64_t stride = size > 4097 ? 61 : 1;
        std::vector<T> values;
        for (int64_t v = -distinct - 2; v <= distinct + 1; v += stride) {
            values.push_back(static_cast<T>(v));
        }
        for (size_t lanes : {1, 2, 3, 63, 64}) {
            SCOPED_TRACE(testing::Message()
                         << "size=" << size << " lanes=" << lanes);
            for (size_t start = 0; start < values.size(); start += lanes) {
                expect_lower_bounds(entries.get(),
                                    size,
                                    values.data() + start,
                                    std::min(lanes, values.size() - start));
            }
        }
        const int64_t lowest = -distinct - 3;
        const int64_t highest = distinct + 2;
        for (int round = 0; round < 200; ++round) {
            // Values in [start, start + width], 2 to all values wide. The
            // first two rounds lie below the first key and above the last.
            int64_t width =
                std::min<int64_t>(highest - lowest, int64_t{2} << (rng() % 20));
            int64_t start =
                lowest +
                static_cast<int64_t>(rng() % static_cast<uint64_t>(
                                                 highest - lowest - width + 1));
            if (round < 2) {
                width = 1;
                start = round == 0 ? lowest : highest - 1;
            }
            const size_t lanes =
                std::min<size_t>(1 + rng() % detail::kLockstepLanes,
                                 static_cast<size_t>(width) + 1);
            std::vector<T> group;
            for (size_t lane = 0; lane < lanes; ++lane) {
                group.push_back(static_cast<T>(
                    start + static_cast<int64_t>(
                                rng() % static_cast<uint64_t>(width + 1))));
            }
            std::sort(group.begin(), group.end());
            group.erase(std::unique(group.begin(), group.end()), group.end());
            SCOPED_TRACE(testing::Message()
                         << "size=" << size << " round=" << round);
            expect_lower_bounds(
                entries.get(), size, group.data(), group.size());
        }
    }
}

// Run lengths around the doubling steps of the run-end gallop.
const size_t kRunLengths[] = {1, 2, 15, 16, 17, 33, 300};

TYPED_TEST(SortedLockstepPathTest, CursorHitsAroundLockstepGroups) {
    using T = TypeParam;
    const size_t cycle[] = {1, 17, 40, 16, 2};
    std::vector<std::pair<int, size_t>> runs;
    for (int k = 0; k <= 124; k += 2) {
        runs.emplace_back(k, cycle[(k / 2) % 5]);
    }
    const auto keys = RunKeys<T>(runs);
    // 65 values in the key range, so the lockstep search splits them into
    // groups of 33 and 32. The first group, 2..34, ends at the run of key 34
    // (length 40). 36 and 37 then resolve at the cursor, the first
    // immediately after the group. The second group holds the remaining 30
    // values and its last lane, key 124, ends at the last entry.
    const auto list =
        Concat({Sequence(2, 34), {36, 37}, Sequence(50, 106, 2), {124}});
    ASSERT_EQ(list.size(), 65u);
    ExpectRangesInBothOrders(keys, list);
    // The same groups with the last lane on a key that has a run after it.
    auto before_last = list;
    before_last.back() = 122;
    ExpectRangesInBothOrders(keys, before_last);
    // With the first key and an absent value in front, every value up to 37
    // resolves at the cursor and only the last 30 go into the lockstep search.
    ExpectRangesInBothOrders(keys, Concat({{0, 1}, list}));
    // The first group, 3..35, ends with an absent value: the cursor stays at
    // the lower bound of 35, the run of key 36, which then resolves there.
    // 37 and 38 follow at the cursor; 50 starts the second group.
    const auto absent_tail =
        Concat({Sequence(3, 35), {36, 37, 38}, Sequence(50, 104, 2), {124}});
    ASSERT_EQ(absent_tail.size(), 65u);
    ExpectRangesInBothOrders(keys, absent_tail);
    // An absent last lane followed by a value above the cursor: the second
    // group, 40..102, starts at once.
    const auto absent_then_group =
        Concat({Sequence(3, 35), Sequence(40, 102, 2)});
    ASSERT_EQ(absent_then_group.size(), 65u);
    ExpectRangesInBothOrders(keys, absent_then_group);
}

TYPED_TEST(SortedLockstepPathTest, GroupSizesAfterCursorSteps) {
    using T = TypeParam;
    if constexpr (sizeof(T) == 1) {
        GTEST_SKIP() << "needs more distinct values than int8_t holds";
    } else {
        // Even keys 0..498 with runs of 1 to 3 entries.
        std::vector<std::pair<int, size_t>> runs;
        for (int k = 0; k <= 498; k += 2) {
            runs.emplace_back(k, 1 + static_cast<size_t>(k / 2) % 3);
        }
        const auto keys = RunKeys<T>(runs);
        for (int steps : {0, 1, 2, 5}) {
            for (int searched : {63, 64, 65, 127, 128, 129}) {
                SCOPED_TRACE(testing::Message()
                             << "steps=" << steps << " searched=" << searched);
                // 0, 1, ... resolve at the cursor. Then values three apart:
                // a key lies between any two of them, so each value after a
                // group is above the cursor and all `searched` values go into
                // the lockstep search, keys and absent values alternating.
                const int start = steps + 3;
                const auto list =
                    Concat({Sequence(0, steps - 1),
                            Sequence(start, start + 3 * (searched - 1), 3)});
                ExpectRangesInBothOrders(keys, list);
            }
        }
    }
}

TYPED_TEST(SortedLockstepPathTest, CursorReachesLastWithQueriesRemaining) {
    using T = TypeParam;
    for (size_t run : kRunLengths) {
        SCOPED_TRACE(testing::Message() << "run=" << run);
        std::vector<std::pair<int, size_t>> runs;
        for (int k = 0; k <= 9; ++k) {
            runs.emplace_back(k, run);
        }
        const auto keys = RunKeys<T>(runs);
        // The callers drop values above the last key, so only a direct call
        // keeps values after the cursor reaches the end. Here the last key
        // resolves at the cursor.
        ExpectLockstepRanges(keys, Sequence(0, 12));
        // Here the first group of 35 ends above the last key, with 35 more.
        ExpectLockstepRanges(keys, Sequence(1, 70));
        // And the last lane of the only group is the last key.
        ExpectLockstepRanges(keys, Sequence(1, 9));
    }
}

// Counts comparisons.
struct CountedKey {
    CountedKey() = default;
    CountedKey(int64_t v) : value(v) {  // NOLINT(runtime/explicit)
    }
    friend bool
    operator<(CountedKey a, CountedKey b) {
        ++comparisons;
        return a.value < b.value;
    }
    friend bool
    operator==(CountedKey a, CountedKey b) {
        return a.value == b.value;
    }
    int64_t value = 0;
    static inline size_t comparisons = 0;
};

TYPED_TEST(SortedLockstepPathTest, RandomMixOfCursorHitsAndLockstepGroups) {
    using T = TypeParam;
    const size_t lengths[] = {1, 2, 15, 16, 17, 33};
    std::mt19937_64 rng(20261227);
    for (int round = 0; round < 300; ++round) {
        std::vector<std::pair<int, size_t>> runs;
        for (int k = -120; k <= 120; k += 2) {
            runs.emplace_back(k, lengths[rng() % std::size(lengths)]);
        }
        const auto keys = RunKeys<T>(runs);
        // Dense stretches resolve at the cursor; sparse stretches leave gaps
        // that send the next value into the lockstep search.
        std::vector<int> list;
        bool dense = rng() % 2;
        for (int v = -121; v <= 121; ++v) {
            if (rng() % 20 == 0) {
                dense = !dense;
            }
            if (rng() % 10 < (dense ? 9u : 1u)) {
                list.push_back(v);
            }
        }
        SCOPED_TRACE(testing::Message() << "round=" << round);
        ExpectRangesInBothOrders(keys, list);
    }
}

// Records the positions LockstepLowerBounds probes. Keys are even and queries
// odd; every comparison is of an entry with a query, and the entry at position
// i holds the key 2 * i.
struct ProbedKey {
    ProbedKey() = default;
    ProbedKey(int64_t v) : value(v) {  // NOLINT(runtime/explicit)
    }
    friend bool
    operator<(ProbedKey entry, ProbedKey query) {
        EXPECT_EQ(entry.value % 2, 0);
        EXPECT_NE(query.value % 2, 0);
        probes.emplace_back(query.value, static_cast<size_t>(entry.value / 2));
        return entry.value < query.value;
    }
    int64_t value = 0;
    // (query, probed position), one per comparison.
    static inline std::vector<std::pair<int64_t, size_t>> probes;
};

// Positions compared with each query by one LockstepLowerBounds call.
std::map<int64_t, std::vector<size_t>>
ProbedPositions(const IndexStructure<ProbedKey>* entries,
                size_t size,
                const std::vector<int64_t>& values) {
    std::vector<ProbedKey> queries(values.begin(), values.end());
    std::array<size_t, detail::kLockstepLanes> bounds{};
    ProbedKey::probes.clear();
    detail::LockstepLowerBounds(
        entries, size, queries.data(), queries.size(), bounds.data());
    std::map<int64_t, std::vector<size_t>> positions;
    for (const auto& [query, position] : ProbedKey::probes) {
        positions[query].push_back(position);
    }
    for (size_t lane = 0; lane < values.size(); ++lane) {
        // Keys 0, 2, ..., 2 * (size - 1).
        const auto expected = static_cast<size_t>(std::clamp<int64_t>(
            (values[lane] + 1) / 2, 0, static_cast<int64_t>(size)));
        EXPECT_EQ(bounds[lane], expected) << "value " << values[lane];
    }
    return positions;
}

// `probed` holds one position per level of a lane's search and then the
// position of its lower bound candidate. A level with fewer than 512 entries
// left probes half of them ahead; from 512 on, the largest odd number not
// above half.
void
ExpectProbeSteps(size_t size,
                 int64_t query,
                 const std::vector<size_t>& probed) {
    size_t base = 0;
    size_t len = size;
    size_t level = 0;
    for (; len > 1; ++level) {
        ASSERT_LT(level, probed.size());
        const size_t half = len / 2;
        const size_t expected =
            half < 256 ? half : (half % 2 ? half : half - 1);
        ASSERT_GE(probed[level], base);
        const size_t step = probed[level] - base;
        EXPECT_EQ(step, expected) << "level " << level << " len " << len;
        if (2 * static_cast<int64_t>(probed[level]) < query) {
            base += step;
        }
        len -= step;
    }
    ASSERT_EQ(probed.size(), level + 1);
    EXPECT_EQ(probed[level], base);
}

// 508 entries have the largest even step below 256, which stays even.
TEST(SortedLockstepProbeTest, StepsOfAtLeast256EntriesAreOdd) {
    using Entry = IndexStructure<ProbedKey>;
    for (size_t size : {size_t{2},
                        size_t{255},
                        size_t{508},
                        size_t{511},
                        size_t{512},
                        size_t{513},
                        size_t{1024},
                        size_t{1026},
                        size_t{4096},
                        size_t{1} << 19}) {
        SCOPED_TRACE(testing::Message() << "size=" << size);
        auto entries = std::make_unique<Entry[]>(size);
        for (size_t i = 0; i < size; ++i) {
            entries[i] = Entry(ProbedKey(2 * static_cast<int64_t>(i)),
                               static_cast<int32_t>(i));
        }
        const auto end = 2 * static_cast<int64_t>(size);
        // One lane shares the search with itself: each level compares its
        // probe with the group's first and last value, the same query.
        for (int64_t query :
             {int64_t{-1}, int64_t{1}, (2 * end / 3) | 1, end - 3, end + 1}) {
            SCOPED_TRACE(query);
            const auto all = ProbedPositions(entries.get(), size, {query});
            ASSERT_EQ(all.size(), 1u);
            const auto& probed = all.begin()->second;
            ASSERT_EQ(probed.size() % 2, 1u);
            std::vector<size_t> levels;
            for (size_t i = 0; i < probed.size(); i += 2) {
                levels.push_back(probed[i]);
                if (i + 1 < probed.size()) {
                    EXPECT_EQ(probed[i + 1], probed[i]);
                }
            }
            ExpectProbeSteps(size, query, levels);
        }
        // The first and the last of these values lie on both sides of the
        // first probe, so the lanes split there and each runs every level on
        // its own: its first position is the probe they shared.
        std::vector<std::vector<int64_t>> groups{{1, end - 1}};
        if (size >= 8) {
            groups.push_back({-1, 3, static_cast<int64_t>(size) | 1, end + 1});
        }
        for (const auto& group : groups) {
            const auto all = ProbedPositions(entries.get(), size, group);
            for (int64_t query : {group.front(), group.back()}) {
                SCOPED_TRACE(query);
                auto probed = all.at(query);
                ASSERT_FALSE(probed.empty());
                probed.erase(probed.begin());
                ExpectProbeSteps(size, query, probed);
            }
        }
    }
}

// Comparisons of one LockstepLowerBounds call over the keys 0, 1000, ...,
// 4095000.
size_t
LockstepLowerBoundsComparisons(const std::vector<int64_t>& values) {
    using Entry = IndexStructure<CountedKey>;
    constexpr size_t kSize = 4096;
    auto entries = std::make_unique<Entry[]>(kSize);
    for (size_t i = 0; i < kSize; ++i) {
        entries[i] = Entry(CountedKey(1000 * static_cast<int64_t>(i)),
                           static_cast<int32_t>(i));
    }
    std::vector<CountedKey> queries(values.begin(), values.end());
    std::array<size_t, detail::kLockstepLanes> bounds{};
    CountedKey::comparisons = 0;
    detail::LockstepLowerBounds(
        entries.get(), kSize, queries.data(), queries.size(), bounds.data());
    const size_t comparisons = CountedKey::comparisons;
    for (size_t lane = 0; lane < values.size(); ++lane) {
        const auto expected = static_cast<size_t>(std::clamp<int64_t>(
            (values[lane] + 999) / 1000, 0, static_cast<int64_t>(kSize)));
        EXPECT_EQ(bounds[lane], expected) << "value " << values[lane];
    }
    return comparisons;
}

TEST(SortedLockstepCostTest, LanesShareTheSearchUntilTheirValuesDiverge) {
    // One lane compares each probe with the group's first and last value,
    // then makes the final comparison.
    const size_t one = LockstepLowerBoundsComparisons({700001});
    ASSERT_EQ(one % 2, 1u);
    const size_t levels = (one - 1) / 2;
    EXPECT_GE(levels, 12u);
    EXPECT_LE(levels, 13u);
    // 64 values between two adjacent keys: one search for the group, and a
    // final comparison per lane.
    std::vector<int64_t> gap;
    for (int64_t v = 1; v <= 64; ++v) {
        gap.push_back(700000 + v);
    }
    EXPECT_EQ(LockstepLowerBoundsComparisons(gap), 2 * levels + 64);
    // The same with the last value on the key that the first level probes,
    // 2047: the last lane's lower bound is that key, as the others' are.
    std::vector<int64_t> up_to_key;
    for (int64_t v = 1; v <= 63; ++v) {
        up_to_key.push_back(2046000 + v);
    }
    up_to_key.push_back(2047000);
    EXPECT_EQ(LockstepLowerBoundsComparisons(up_to_key), 2 * levels + 64);
    // 64 values spread over the keys split at the first probe, and every lane
    // runs every level.
    std::vector<int64_t> spread;
    for (int64_t v = 0; v < 64; ++v) {
        spread.push_back(64000 * v + 1);
    }
    EXPECT_EQ(LockstepLowerBoundsComparisons(spread), 2 + 64 * levels + 64);
}

// The key 1000 * i, at position i of the traced keys, and an absent value
// just above it.
int64_t
KeyAt(int64_t i) {
    return 1000 * i;
}

int64_t
AfterKey(int64_t i) {
    return 1000 * i + 1;
}

// The comparisons made before each run that one search visits over the keys
// KeyAt(0), ..., KeyAt(key_count - 1), since the previous run or the call. A
// lockstep group searches all its values before it visits its first run,
// which then costs the search of the whole group, more comparisons than the
// group has values. Before the run of a value at the cursor, the search makes
// 3 comparisons, and before the run of a value galloped from the cursor to
// the next key but one, 5. The visited runs must match the brute force.
std::vector<size_t>
TraceVisitCosts(size_t key_count,
                const std::vector<int64_t>& values,
                bool lockstep_only) {
    using Entry = IndexStructure<CountedKey>;
    auto entries = std::make_unique<Entry[]>(key_count);
    std::vector<int64_t> keys;
    for (size_t i = 0; i < key_count; ++i) {
        keys.push_back(KeyAt(static_cast<int64_t>(i)));
        entries[i] = Entry(CountedKey(keys.back()), static_cast<int32_t>(i));
    }
    auto queries = std::make_unique<CountedKey[]>(values.size());
    std::copy(values.begin(), values.end(), queries.get());
    detail::SortedRanges runs;
    std::vector<size_t> costs;
    CountedKey::comparisons = 0;
    const auto visit = [&](size_t begin, size_t end) {
        runs.emplace_back(begin, end);
        costs.push_back(CountedKey::comparisons);
        CountedKey::comparisons = 0;
    };
    if (lockstep_only) {
        detail::VisitLockstepMatchRanges(entries.get(),
                                         entries.get() + key_count,
                                         queries.get(),
                                         values.size(),
                                         visit);
    } else {
        detail::VisitSortedMatchRanges(
            entries.get(),
            entries.get() + key_count,
            std::span<const CountedKey>(queries.get(), values.size()),
            visit);
    }
    EXPECT_EQ(runs, BruteForceRunsPerQuery(keys, values));
    return costs;
}

// Values that move the position by `steps` keys each from `from`.
std::vector<int64_t>
KeysAfter(int64_t& from,
          std::initializer_list<std::pair<size_t, int64_t>> steps) {
    std::vector<int64_t> values;
    for (const auto& [count, step] : steps) {
        for (size_t i = 0; i < count; ++i) {
            from += step;
            values.push_back(KeyAt(from));
        }
    }
    return values;
}

std::vector<int64_t>
Join(std::initializer_list<std::vector<int64_t>> parts) {
    std::vector<int64_t> values;
    for (const auto& part : parts) {
        values.insert(values.end(), part.begin(), part.end());
    }
    return values;
}

TEST(SortedLockstepCostTest, GallopAfterAGroupMostlyAtTheCursor) {
    // 65 values: a first group of 33, then 32 values each two keys after the
    // previous one. The first value is above the cursor; of the 32 others of
    // the group, `at_cursor` are the key after the previous value's run and
    // the rest the key after that.
    ASSERT_EQ(detail::LockstepGroupLanes(65), 33u);
    for (size_t at_cursor : {0, 8, 23, 24, 32}) {
        SCOPED_TRACE(testing::Message() << "at_cursor=" << at_cursor);
        int64_t p = 100;
        const auto list = Join(
            {{KeyAt(p)},
             KeysAfter(p, {{at_cursor, 1}, {32 - at_cursor, 2}, {32, 2}})});
        ASSERT_EQ(list.size(), 65u);
        const auto costs = TraceVisitCosts(4096, list, true);
        ASSERT_EQ(costs.size(), 65u);
        EXPECT_GT(costs[0], 33u);
        if (at_cursor * 4 >= 32 * 3) {
            // Three quarters of the group's other values were at the cursor:
            // the 32 values after it gallop.
            for (size_t i = 33; i < 65; ++i) {
                EXPECT_EQ(costs[i], 5u) << i;
            }
        } else {
            // The next 32 values are the second lockstep group.
            EXPECT_GT(costs[33], 32u);
            for (size_t i = 34; i < 65; ++i) {
                EXPECT_EQ(costs[i], 2u) << i;
            }
        }
    }
}

TEST(SortedLockstepCostTest, GallopingDecidesAgainAfterEvery64Values) {
    // 256 values: a first group of 64 at the cursor, which starts the gallop.
    // Then a stretch of 64 values, of which `searched` are two keys after the
    // previous one and the others at the cursor, then two stretches of 64
    // values two keys apart.
    ASSERT_EQ(detail::LockstepGroupLanes(256), 64u);
    for (size_t searched : {0, 16, 17, 64}) {
        SCOPED_TRACE(testing::Message() << "searched=" << searched);
        int64_t p = 100;
        const auto list = Join(
            {{KeyAt(p)},
             KeysAfter(
                 p, {{63, 1}, {64 - searched, 1}, {searched, 2}, {128, 2}})});
        ASSERT_EQ(list.size(), 256u);
        const auto costs = TraceVisitCosts(4096, list, true);
        ASSERT_EQ(costs.size(), 256u);
        for (size_t i = 64; i < 128; ++i) {
            EXPECT_EQ(costs[i], i < 128 - searched ? 3u : 5u) << i;
        }
        if (searched * 4 <= 64) {
            // At least three quarters of the stretch were at the cursor: the
            // next stretch gallops, and all its values are searched, so the
            // last one returns to lockstep groups.
            for (size_t i = 128; i < 192; ++i) {
                EXPECT_EQ(costs[i], 5u) << i;
            }
        } else {
            EXPECT_GT(costs[128], 64u);
        }
        EXPECT_GT(costs[192], 64u);
    }
}

TEST(SortedLockstepCostTest, GallopStartsAfterSeveralSparseGroups) {
    // 256 values in groups of 64: two groups of values two keys apart, then a
    // group whose values after the first are consecutive keys, which starts
    // the gallop for the last 64 values, again two keys apart.
    ASSERT_EQ(detail::LockstepGroupLanes(256), 64u);
    int64_t p = 100;
    const auto list = KeysAfter(p, {{128, 2}, {1, 2}, {63, 1}, {64, 2}});
    ASSERT_EQ(list.size(), 256u);
    const auto costs = TraceVisitCosts(4096, list, true);
    ASSERT_EQ(costs.size(), 256u);
    for (size_t group = 0; group < 3; ++group) {
        EXPECT_GT(costs[64 * group], 64u) << group;
        for (size_t i = 64 * group + 1; i < 64 * (group + 1); ++i) {
            EXPECT_EQ(costs[i], 2u) << i;
        }
    }
    for (size_t i = 192; i < 256; ++i) {
        EXPECT_EQ(costs[i], 5u) << i;
    }
}

// The cursor after a lockstep group is the run end of its last lane, also
// when the last lane's value is absent, and the lanes of values between the
// same two keys all start at the run end of the lane before them.
TEST(SortedLockstepCostTest, CursorAfterAGroupIsTheRunEndOfItsLastLane) {
    ASSERT_EQ(detail::LockstepGroupLanes(65), 33u);
    {
        // 32 spread values and an absent last value, then the key after the
        // absent value: the absent lane's run end costs one comparison, the
        // key at the cursor three, and the values after it form a group.
        int64_t p = 0;
        auto list = KeysAfter(p, {{32, 2}});
        list.push_back(AfterKey(100));
        p = 100;
        const auto rest = KeysAfter(p, {{1, 1}, {31, 2}});
        list.insert(list.end(), rest.begin(), rest.end());
        const auto costs = TraceVisitCosts(4096, list, true);
        ASSERT_EQ(costs.size(), 64u);
        EXPECT_EQ(costs[32], 4u);
        EXPECT_GT(costs[33], 31u);
    }
    {
        // A key and 32 absent values before the next key: each absent lane
        // starts at the run end of the lane before it and costs one
        // comparison, so the next key is at the cursor and the values after
        // it gallop.
        std::vector<int64_t> list{KeyAt(100)};
        for (int64_t i = 1; i <= 32; ++i) {
            list.push_back(KeyAt(100) + i);
        }
        int64_t p = 100;
        const auto rest = KeysAfter(p, {{1, 1}, {31, 2}});
        list.insert(list.end(), rest.begin(), rest.end());
        const auto costs = TraceVisitCosts(4096, list, true);
        ASSERT_EQ(costs.size(), 33u);
        EXPECT_EQ(costs[1], 32u + 3u);
        for (size_t i = 2; i < costs.size(); ++i) {
            EXPECT_EQ(costs[i], 5u) << i;
        }
    }
}

TEST(SortedLockstepCostTest, LockstepFromTwoValues) {
    // Values two keys apart from the first key: the gallop costs 5
    // comparisons before the first run. A lockstep group searches all its
    // values before it, and compares at least its first and its last value at
    // each level of the search, of which 4096 keys need at least 12. The
    // threshold is written out, so that a change of kLockstepMinQueries fails
    // here.
    for (size_t count : {1, 2, 3}) {
        SCOPED_TRACE(testing::Message() << "count=" << count);
        int64_t p = 0;
        const auto list = KeysAfter(p, {{count, 2}});
        const auto costs = TraceVisitCosts(4096, list, false);
        ASSERT_EQ(costs.size(), count);
        if (count < 2) {
            EXPECT_EQ(costs[0], 5u);
        } else {
            EXPECT_GE(costs[0], 2 * 12u);
        }
    }
}

// Comparisons of one CollectSortedMatchRanges call over the keys KeyAt(0), ...,
// KeyAt(4095), so that the trimming and the choice of the search are counted
// too.
size_t
CollectComparisons(const std::vector<int64_t>& values) {
    using Entry = IndexStructure<CountedKey>;
    std::vector<Entry> entries;
    for (int64_t i = 0; i < 4096; ++i) {
        entries.emplace_back(CountedKey(KeyAt(i)), static_cast<int32_t>(i));
    }
    std::vector<CountedKey> queries(values.begin(), values.end());
    std::vector<int64_t> keys;
    for (const auto& entry : entries) {
        keys.push_back(entry.a_.value);
    }
    detail::SortedRanges ranges;
    CountedKey::comparisons = 0;
    EXPECT_TRUE(
        detail::CollectSortedMatchRanges(entries.data(),
                                         entries.data() + entries.size(),
                                         queries.size(),
                                         queries.data(),
                                         ranges));
    const size_t comparisons = CountedKey::comparisons;
    EXPECT_EQ(ranges, BruteForceRanges(keys, values));
    return comparisons;
}

TEST(SortedLockstepCostTest, GallopForOneValueInTheKeyRange) {
    // One value near the last key gallops; LockstepFromTwoValues checks the
    // threshold. Values outside the key range do not count: with 40 of them,
    // the value in the range still gallops. Kept, either 20 of them would make
    // 21 values, which take the lockstep search: the values below the first
    // key would cost two comparisons each at the cursor, and the values above
    // the last key would join the value in a lockstep group that searches for
    // each of them. The outside values add one comparison each to the order
    // check and a few to the trimming.
    const std::vector<int64_t> list{KeyAt(4000)};
    auto mixed = list;
    for (int64_t v = 0; v < 20; ++v) {
        mixed.push_back(-1000 * (v + 1));
        mixed.push_back(KeyAt(4096 + v));
    }
    std::sort(mixed.begin(), mixed.end());
    EXPECT_LT(CollectComparisons(mixed), CollectComparisons(list) + 40 + 20);
}

TEST(SortedStringMembershipTest, BorrowedViewsAndScanOracle) {
    std::vector<std::string> dictionary{"",
                                        "a",
                                        "aa",
                                        "ab",
                                        std::string("a\0b", 3),
                                        "\x80",
                                        "\xff",
                                        "\xe4\xb8\xad\xe6\x96\x87",
                                        std::string(8192, 'x'),
                                        std::string(8192, 'x') + "a",
                                        std::string(8192, 'x') + "b"};
    std::mt19937_64 rng(53853);
    for (size_t i = 0; i < 257; ++i)
        dictionary.push_back("prefix/" + std::to_string(i));
    std::sort(dictionary.begin(), dictionary.end());
    const auto original_dictionary = dictionary;
    for (size_t size : {size_t{0}, size_t{1}, size_t{65}, dictionary.size()}) {
        for (size_t n : {0, 1, 127, 128, 129, 1024}) {
            std::vector<std::string> queries(n);
            for (size_t i = 0; i < n; ++i) {
                queries[i] =
                    i % 3 ? dictionary[rng() % dictionary.size()] : "missing";
            }
            for (int order : {0, 1, 2}) {
                if (order == 1)
                    std::sort(queries.begin(), queries.end());
                if (order == 2)
                    std::reverse(queries.begin(), queries.end());
                const auto original = queries;
                std::vector<int> visits(size);
                detail::VisitSortedStringMatches(
                    size,
                    n,
                    n ? queries.data() : nullptr,
                    [&](size_t i) { return std::string_view(dictionary[i]); },
                    [&](size_t i) { ++visits[i]; });
                for (size_t i = 0; i < size; ++i) {
                    const bool hit = std::find(queries.begin(),
                                               queries.end(),
                                               dictionary[i]) != queries.end();
                    EXPECT_EQ(visits[i], hit ? 1 : 0);
                }
                EXPECT_EQ(queries, original);
                EXPECT_EQ(dictionary, original_dictionary);
            }
        }
    }
}

// The interface that VisitStringDictionaryMatches reads, over sorted distinct
// values. Each value has a heap block of its own, of its exact size plus the
// detail::kStringChunkBytes bytes that must be readable after it, which hold
// `noise` (-1: random bytes). A comparison must ignore them, and a read past
// them is a heap overflow under AddressSanitizer. Counts the values read.
class TestStringDictionary {
 public:
    TestStringDictionary(const std::vector<std::string>& values, int noise) {
        std::mt19937_64 rng(values.size());
        for (const auto& value : values) {
            const size_t size = value.size() + detail::kStringChunkBytes;
            auto block = std::make_unique<char[]>(size);
            std::memcpy(block.get(), value.data(), value.size());
            for (size_t i = value.size(); i < size; ++i) {
                block[i] = static_cast<char>(noise < 0 ? rng() : noise);
            }
            sizes_.push_back(value.size());
            blocks_.push_back(std::move(block));
        }
    }

    size_t
    UniqueCount() const {
        return blocks_.size();
    }

    void
    PrefetchValueOffset(size_t index) const {
        EXPECT_LT(index, blocks_.size());
    }

    uint64_t
    ValueOffset(size_t index) const {
        EXPECT_LT(index, blocks_.size());
        ++reads;
        return index;
    }

    void
    PrefetchValueBytes(uint64_t offset) const {
        EXPECT_LT(offset, blocks_.size());
    }

    std::string_view
    ValueAtOffset(uint64_t offset) const {
        return {blocks_.at(offset).get(), sizes_.at(offset)};
    }

    mutable size_t reads = 0;

 private:
    std::vector<std::unique_ptr<char[]>> blocks_;
    std::vector<size_t> sizes_;
};

// Copies of `values` in heap blocks of their exact size: a read past a query
// value is a heap overflow under AddressSanitizer.
class ExactStrings {
 public:
    explicit ExactStrings(const std::vector<std::string>& values) {
        for (const auto& value : values) {
            auto block = std::make_unique<char[]>(value.size());
            std::memcpy(block.get(), value.data(), value.size());
            views_.emplace_back(block.get(), value.size());
            blocks_.push_back(std::move(block));
        }
    }

    const std::vector<std::string_view>&
    Views() const {
        return views_;
    }

 private:
    std::vector<std::unique_ptr<char[]>> blocks_;
    std::vector<std::string_view> views_;
};

// Positions of the dictionary values equal to any query, from a lookup of
// every dictionary value, independent of the searches under test.
std::vector<size_t>
BruteForceOrdinals(const std::vector<std::string>& dictionary,
                   std::vector<std::string> queries) {
    std::sort(queries.begin(), queries.end());
    std::vector<size_t> expected;
    for (size_t i = 0; i < dictionary.size(); ++i) {
        if (std::binary_search(queries.begin(), queries.end(), dictionary[i])) {
            expected.push_back(i);
        }
    }
    return expected;
}

// Values must have been read through `dictionary`, which counts the reads.
std::vector<size_t>
DictionaryMatches(const TestStringDictionary& dictionary,
                  const std::vector<std::string>& queries) {
    const ExactStrings exact(queries);
    const auto& views = exact.Views();
    const auto original = views;
    std::vector<size_t> visited;
    detail::VisitStringDictionaryMatches(
        dictionary,
        views.size(),
        views.empty() ? nullptr : views.data(),
        [&](size_t i) { visited.push_back(i); });
    EXPECT_EQ(views, original);
    return visited;
}

// Calls the lockstep search directly, without the caller's trimming and
// choice of search. No query may be below the first value.
std::vector<size_t>
LockstepStringMatches(const TestStringDictionary& dictionary,
                      const std::vector<std::string>& queries) {
    const ExactStrings exact(queries);
    std::vector<size_t> visited;
    detail::CollectLockstepStringMatches(
        dictionary, exact.Views(), [&](size_t i) { visited.push_back(i); });
    return visited;
}

// Against the brute force, with noise of 0xff bytes and of random bytes
// after every dictionary value.
void
ExpectDictionaryMatches(const std::vector<std::string>& dictionary,
                        const std::vector<std::string>& queries) {
    const auto expected = BruteForceOrdinals(dictionary, queries);
    for (int noise : {0xff, -1}) {
        const TestStringDictionary values(dictionary, noise);
        EXPECT_EQ(DictionaryMatches(values, queries), expected)
            << "noise=" << noise;
    }
}

// Every string of up to three bytes over bytes that compare specially:
// NUL, the extremes of signed and unsigned char, and a letter.
std::vector<std::string>
ShortStrings() {
    const char bytes[] = {'\0', '\x01', 'a', '\x7f', '\x80', '\xff'};
    std::vector<std::string> strings{""};
    for (size_t begin = 0, length = 0; length < 3; ++length) {
        const size_t end = strings.size();
        for (size_t i = begin; i < end; ++i) {
            for (char byte : bytes) {
                strings.push_back(strings[i] + byte);
            }
        }
        begin = end;
    }
    return strings;
}

// Random strings of up to `max_length` bytes over few distinct bytes, so that
// strings often share long prefixes.
std::string
RandomString(std::mt19937_64& rng, size_t max_length) {
    const char bytes[] = {
        '\0', '\x01', 'a', 'b', '\x7f', '\x80', '\xfe', '\xff'};
    std::string value(rng() % (max_length + 1), ' ');
    for (auto& byte : value) {
        byte = bytes[rng() % std::size(bytes)];
    }
    return value;
}

// Sorted distinct dictionaries: none, one value, values that compare
// specially, values around the width of the integer comparison, values
// after a shared prefix longer than it, random values over few
// bytes, and few values, as in a low-cardinality column.
std::vector<std::pair<std::string, std::vector<std::string>>>
StringDictionaries(std::mt19937_64& rng) {
    std::vector<std::pair<std::string, std::vector<std::string>>> shapes;
    shapes.emplace_back("empty", std::vector<std::string>{});
    shapes.emplace_back("one", std::vector<std::string>{"m"});
    shapes.emplace_back("special",
                        std::vector<std::string>{"",
                                                 std::string(1, '\0'),
                                                 std::string(2, '\0'),
                                                 "a",
                                                 std::string("a\0", 2),
                                                 std::string("a\0b", 3),
                                                 "ab",
                                                 "\x7f",
                                                 "\x80",
                                                 "\xff",
                                                 "\xff\xff",
                                                 "\xe4\xb8\xad\xe6\x96\x87",
                                                 std::string(8192, 'x'),
                                                 std::string(8192, 'x') + "a",
                                                 std::string(8192, 'x') + "b"});
    std::vector<std::string> widths;
    for (size_t length = 1; length <= 4 * detail::kStringChunkBytes + 2;
         ++length) {
        for (char last : {'\0', 'a', 'w', '\xff'}) {
            widths.push_back(std::string(length - 1, 'w') + last);
        }
        widths.push_back(std::string(length - 1, 'v') + '\x80');
    }
    shapes.emplace_back("widths", widths);
    std::vector<std::string> prefixed;
    for (int i = 0; i < 2000; ++i) {
        prefixed.push_back(std::string(300, 'p') + RandomString(rng, 20));
    }
    shapes.emplace_back("long_prefix", prefixed);
    std::vector<std::string> random;
    for (int i = 0; i < 5000; ++i) {
        random.push_back(RandomString(rng, 40));
    }
    shapes.emplace_back("random", random);
    for (int count : {3, 10, 100}) {
        std::vector<std::string> few;
        for (int i = 0; i < count; ++i) {
            few.push_back("value/" + std::to_string(i * 7919 % 1000));
        }
        shapes.emplace_back("few_" + std::to_string(count), few);
    }
    for (auto& [name, values] : shapes) {
        std::sort(values.begin(), values.end());
        values.erase(std::unique(values.begin(), values.end()), values.end());
    }
    return shapes;
}

// Every dictionary value and, between neighbouring values, a value that is
// not in the dictionary.
std::vector<std::string>
InRangeStrings(const std::vector<std::string>& dictionary) {
    std::vector<std::string> values;
    for (size_t i = 0; i < dictionary.size(); ++i) {
        values.push_back(dictionary[i]);
        const auto between = dictionary[i] + '\0';
        if (i + 1 < dictionary.size() && between < dictionary[i + 1]) {
            values.push_back(between);
        }
    }
    return values;
}

// Distinct values below the first dictionary value or above the last one.
std::vector<std::string>
OutsideStrings(const std::vector<std::string>& dictionary,
               std::mt19937_64& rng) {
    std::vector<std::string> candidates{"",
                                        std::string(1, '\0'),
                                        std::string(2, '\0'),
                                        dictionary.front() + '\0',
                                        dictionary.back() + '\0',
                                        dictionary.back() + "z",
                                        std::string(64, '\xff')};
    for (int i = 0; i < 300; ++i) {
        candidates.push_back(RandomString(rng, 40));
    }
    std::vector<std::string> values;
    for (const auto& value : candidates) {
        if (value < dictionary.front() || dictionary.back() < value) {
            values.push_back(value);
        }
    }
    std::sort(values.begin(), values.end());
    values.erase(std::unique(values.begin(), values.end()), values.end());
    return values;
}

TEST(SortedStringDictionaryTest, MatchesBruteForce) {
    std::mt19937_64 rng(20261228);
    std::vector<size_t> in_range_counts;
    for (const auto& [shape, dictionary] : StringDictionaries(rng)) {
        std::vector<std::pair<std::string, std::vector<std::string>>> pools;
        if (dictionary.empty()) {
            auto any = ShortStrings();
            any.push_back(std::string(300, 'p'));
            pools.emplace_back("any", any);
        } else {
            const auto in_range = InRangeStrings(dictionary);
            const auto outside = OutsideStrings(dictionary, rng);
            std::vector<std::string> mixed;
            std::merge(in_range.begin(),
                       in_range.end(),
                       outside.begin(),
                       outside.end(),
                       std::back_inserter(mixed));
            pools.emplace_back("in_range", in_range);
            pools.emplace_back("mixed", mixed);
            pools.emplace_back("outside", outside);
            pools.emplace_back("dictionary", dictionary);
        }
        std::vector<TestStringDictionary> noisy;
        noisy.emplace_back(dictionary, 0xff);
        noisy.emplace_back(dictionary, -1);
        for (const auto& [pool_name, pool] : pools) {
            for (size_t length :
                 {0, 1, 2, 3, 4, 63, 64, 65, 127, 128, 129, 3000}) {
                for (const auto& [order, queries] :
                     QueryLists(pool, length, rng)) {
                    SCOPED_TRACE(testing::Message()
                                 << "dictionary=" << shape
                                 << " pool=" << pool_name
                                 << " length=" << length << " order=" << order);
                    in_range_counts.push_back(
                        InRangeQueryCount(dictionary, queries));
                    const auto expected =
                        BruteForceOrdinals(dictionary, queries);
                    // The lockstep search alone, which the callers skip for
                    // single values and lists dense in the dictionary.
                    auto searched = queries;
                    std::sort(searched.begin(), searched.end());
                    searched.erase(
                        std::unique(searched.begin(), searched.end()),
                        searched.end());
                    if (!dictionary.empty()) {
                        searched.erase(searched.begin(),
                                       std::lower_bound(searched.begin(),
                                                        searched.end(),
                                                        dictionary.front()));
                    }
                    for (const auto& values : noisy) {
                        EXPECT_EQ(DictionaryMatches(values, queries), expected);
                        if (!dictionary.empty()) {
                            EXPECT_EQ(LockstepStringMatches(values, searched),
                                      expected);
                        }
                    }
                }
            }
        }
    }
    // Both searches and the group boundaries of the lockstep search ran.
    for (size_t count : {0, 1, 2, 3, 4, 63, 64, 65, 127, 128, 129}) {
        EXPECT_NE(
            std::find(in_range_counts.begin(), in_range_counts.end(), count),
            in_range_counts.end())
            << count;
    }
    EXPECT_GE(*std::max_element(in_range_counts.begin(), in_range_counts.end()),
              size_t{3000});
}

TEST(SortedStringDictionaryTest, CompareMatchesStringViewOrder) {
    const auto suffixes = ShortStrings();
    const auto sign = [](int v) { return (v > 0) - (v < 0); };
    // Shared prefixes that end before, at and after the integer chunk, and
    // further on.
    for (size_t prefix : {0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 25, 33}) {
        SCOPED_TRACE(testing::Message() << "prefix=" << prefix);
        std::vector<std::string> strings;
        for (const auto& suffix : suffixes) {
            strings.push_back(std::string(prefix, 'q') + suffix);
        }
        const ExactStrings exact(strings);
        std::vector<detail::StringProbe> probes;
        for (const auto view : exact.Views()) {
            probes.push_back(detail::MakeStringProbe(view));
        }
        for (int noise : {0x00, 0xff, -1}) {
            const TestStringDictionary values(strings, noise);
            // Probes of the same strings followed by the noise, which must
            // not change a comparison either.
            std::vector<detail::StringProbe> noisy_probes;
            for (size_t b = 0; b < strings.size(); ++b) {
                noisy_probes.push_back(
                    detail::MakeStringProbe(values.ValueAtOffset(b)));
            }
            size_t mismatches = 0;
            for (size_t a = 0; a < strings.size(); ++a) {
                const auto value = values.ValueAtOffset(a);
                for (size_t b = 0; b < strings.size(); ++b) {
                    const int expected =
                        sign(std::string_view(strings[a]).compare(strings[b]));
                    mismatches += sign(detail::CompareStringProbe(
                                      value, probes[b])) != expected;
                    mismatches += sign(detail::CompareStringProbe(
                                      value, noisy_probes[b])) != expected;
                }
            }
            EXPECT_EQ(mismatches, 0) << "noise=" << noise;
        }
    }
}

// An order-preserving string for each integer of [-50000, 50000), after
// `prefix` bytes shared by every key: 0 compares in the integer chunk, 20
// after it, with memcmp.
std::string
IntKey(int v, size_t prefix) {
    const auto digits = std::to_string(v + 150000);
    return std::string(prefix, 'k') + digits;
}

std::vector<std::string>
IntKeys(const std::vector<int>& values, size_t prefix) {
    std::vector<std::string> keys;
    for (int v : values) {
        keys.push_back(IntKey(v, prefix));
    }
    return keys;
}

const size_t kKeyPrefixes[] = {0, 20};

// The strictly increasing list, searched in place, and its reverse, which
// takes the sorted copy. The lists of these tests are dense in their small
// dictionaries, where the gallop runs, so the lockstep search also runs
// alone.
void
ExpectStringMatchesInBothOrders(const std::vector<int>& keys,
                                const std::vector<int>& increasing) {
    for (size_t prefix : kKeyPrefixes) {
        SCOPED_TRACE(testing::Message() << "prefix=" << prefix);
        const auto dictionary = IntKeys(keys, prefix);
        auto queries = IntKeys(increasing, prefix);
        ExpectDictionaryMatches(dictionary, queries);
        const TestStringDictionary values(dictionary, -1);
        EXPECT_EQ(LockstepStringMatches(values, queries),
                  BruteForceOrdinals(dictionary, queries));
        std::reverse(queries.begin(), queries.end());
        ExpectDictionaryMatches(dictionary, queries);
    }
}

TEST(SortedStringLockstepPathTest, CursorHitsAroundLockstepGroups) {
    const auto keys = Sequence(0, 124, 2);
    // 65 values in the dictionary's range, so the lockstep search splits
    // them into groups of 33 and 32. The first group, 2..34, ends on the
    // value 34. 36 and 37 then resolve at the cursor, the first immediately
    // after the group. The second group holds the remaining 30 values and
    // its last lane is the last value, 124.
    const auto list =
        Concat({Sequence(2, 34), {36, 37}, Sequence(50, 106, 2), {124}});
    ASSERT_EQ(list.size(), 65u);
    ExpectStringMatchesInBothOrders(keys, list);
    // The same groups with the last lane on the value before the last.
    auto before_last = list;
    before_last.back() = 122;
    ExpectStringMatchesInBothOrders(keys, before_last);
    // With the first value and an absent value in front, every value up to
    // 37 resolves at the cursor and only the last 30 go into the lockstep
    // search.
    ExpectStringMatchesInBothOrders(keys, Concat({{0, 1}, list}));
    // The first group, 3..35, ends with an absent value: the cursor stays
    // at 36, which then resolves there. 37 and 38 follow at the cursor; 50
    // starts the second group.
    const auto absent_tail =
        Concat({Sequence(3, 35), {36, 37, 38}, Sequence(50, 104, 2), {124}});
    ASSERT_EQ(absent_tail.size(), 65u);
    ExpectStringMatchesInBothOrders(keys, absent_tail);
    // An absent last lane followed by a value above the cursor: the second
    // group, 40..102, starts at once.
    const auto absent_then_group =
        Concat({Sequence(3, 35), Sequence(40, 102, 2)});
    ASSERT_EQ(absent_then_group.size(), 65u);
    ExpectStringMatchesInBothOrders(keys, absent_then_group);
}

TEST(SortedStringLockstepPathTest, GroupSizesAfterCursorSteps) {
    const auto keys = Sequence(0, 498, 2);
    for (int steps : {0, 1, 2, 5}) {
        for (int searched : {63, 64, 65, 127, 128, 129}) {
            SCOPED_TRACE(testing::Message()
                         << "steps=" << steps << " searched=" << searched);
            // 0, 1, ... resolve at the cursor. Then values three apart: a
            // dictionary value lies between any two of them, so each value
            // after a group is above the cursor and all `searched` values
            // go into the lockstep search, present and absent alternating.
            const int start = steps + 3;
            const auto list =
                Concat({Sequence(0, steps - 1),
                        Sequence(start, start + 3 * (searched - 1), 3)});
            ExpectStringMatchesInBothOrders(keys, list);
        }
    }
}

// Values read per list value by one direct call of the lockstep search.
double
LockstepReadsPerValue(const std::vector<int>& keys,
                      const std::vector<int>& list) {
    const auto dictionary = IntKeys(keys, 0);
    const auto queries = IntKeys(list, 0);
    const TestStringDictionary values(dictionary, -1);
    EXPECT_EQ(LockstepStringMatches(values, queries),
              BruteForceOrdinals(dictionary, queries));
    return static_cast<double>(values.reads) / list.size();
}

TEST(SortedStringLockstepCostTest, ValuesAfterTheFirstGroupResolveAtTheCursor) {
    // 4096 values, so a lockstep search reads 12 values per list value and
    // its equality check one more; a list value resolved at the cursor
    // reads one.
    const auto keys = Sequence(0, 4095 * 10, 10);
    // Consecutive values: after the first group every value is at the
    // cursor.
    EXPECT_LT(LockstepReadsPerValue(keys, Sequence(10, 10000, 10)), 3.0);
    // Each dictionary value after the nine absent values below it: after the
    // first group every value is at the cursor too.
    EXPECT_LT(LockstepReadsPerValue(keys, Sequence(1, 1000)), 3.0);
}

TEST(SortedStringLockstepCostTest, ValuesOutsideTheDictionaryAreNotSearched) {
    const auto keys = Sequence(0, 4095);
    const auto dictionary = IntKeys(keys, 0);
    const TestStringDictionary values(dictionary, -1);
    for (const auto& list :
         {Sequence(-1000, -1),
          Sequence(4096, 5095),
          Concat({Sequence(-1000, -1), Sequence(4096, 5095)})}) {
        values.reads = 0;
        EXPECT_TRUE(DictionaryMatches(values, IntKeys(list, 0)).empty());
        // Only the first and the last value.
        EXPECT_EQ(values.reads, 2u);
    }
}

// Values read by the gallop alone over the strictly increasing `queries`.
size_t
GallopReads(const TestStringDictionary& dictionary,
            const std::vector<std::string>& queries) {
    const ExactStrings exact(queries);
    dictionary.reads = 0;
    detail::VisitOrderedMatches(
        dictionary.UniqueCount(),
        exact.Views(),
        [&](size_t i) {
            return dictionary.ValueAtOffset(dictionary.ValueOffset(i));
        },
        [](size_t, auto) {});
    return dictionary.reads;
}

TEST(SortedStringLockstepCostTest, SingleValueGallops) {
    // Values near the start of 4096 values: the gallop reads a few values
    // per list value, a lockstep search 13. The threshold is written out, so
    // that a change of kLockstepMinStringQueries fails here.
    const auto dictionary = IntKeys(Sequence(0, 4095), 0);
    const TestStringDictionary values(dictionary, -1);
    for (size_t count = 1; count <= 3; ++count) {
        SCOPED_TRACE(testing::Message() << "count=" << count);
        const auto queries =
            IntKeys(Sequence(1, static_cast<int>(2 * count), 2), 0);
        const size_t gallop = GallopReads(values, queries);
        values.reads = 0;
        EXPECT_EQ(DictionaryMatches(values, queries),
                  BruteForceOrdinals(dictionary, queries));
        if (count < 2) {
            // Not trimmed, which would read both ends of the dictionary.
            EXPECT_EQ(values.reads, gallop);
        } else {
            EXPECT_GE(values.reads - 2, 12 * count);
        }
    }
    // Two values trimmed to one, which gallops.
    const auto in_range = Sequence(1, 1);
    const auto queries = IntKeys(Concat({in_range, {5000}}), 0);
    ASSERT_EQ(queries.size(), 2u);
    const size_t gallop = GallopReads(values, IntKeys(in_range, 0));
    values.reads = 0;
    EXPECT_EQ(DictionaryMatches(values, queries),
              BruteForceOrdinals(dictionary, queries));
    EXPECT_EQ(values.reads, 2 + gallop);
}

// Values read by one VisitOrderedStringMatchesInRange call, which the blocked
// reader makes per key block with the queries between the block's first and
// last value.
size_t
InRangeReads(const TestStringDictionary& dictionary,
             const std::vector<std::string>& dictionary_values,
             const std::vector<std::string>& queries) {
    const ExactStrings exact(queries);
    std::vector<size_t> visited;
    dictionary.reads = 0;
    detail::VisitOrderedStringMatchesInRange(
        dictionary, exact.Views(), [&](size_t i) { visited.push_back(i); });
    EXPECT_EQ(visited, BruteForceOrdinals(dictionary_values, queries));
    return dictionary.reads;
}

TEST(SortedStringLockstepCostTest, InRangeSearchDoesNotTrim) {
    // 4096 values: each lane of a lockstep group reads 12 values and its
    // equality check one more, and each group of up to 64 values first reads
    // the value at the cursor.
    const auto dictionary = IntKeys(Sequence(0, 4095), 0);
    const TestStringDictionary values(dictionary, -1);
    // The thresholds are written out, so that a change of
    // kLockstepMinStringQueries or kLockstepMinValuesPerQuery fails here.
    const size_t threshold = 2;
    // Values three apart from 1, so that each is above the cursor.
    const auto spaced = [](size_t count) {
        return IntKeys(Sequence(1, static_cast<int>(3 * count - 2), 3), 0);
    };
    for (size_t count : {1, 2, 3, 4, 5, 63, 64, 65, 127, 128, 129}) {
        SCOPED_TRACE(testing::Message() << "count=" << count);
        const auto queries = spaced(count);
        const size_t reads = InRangeReads(values, dictionary, queries);
        if (count < threshold) {
            EXPECT_EQ(reads, GallopReads(values, queries));
        } else {
            EXPECT_EQ(reads, (count + 63) / 64 + 13 * count);
        }
    }
    // The density rule: four dictionary values per list value, and one list
    // value more.
    const size_t dense = 4096 / 4;
    for (size_t count : {dense, dense + 1}) {
        SCOPED_TRACE(testing::Message() << "count=" << count);
        const auto queries = spaced(count);
        const size_t reads = InRangeReads(values, dictionary, queries);
        if (count > dense) {
            EXPECT_EQ(reads, GallopReads(values, queries));
        } else {
            EXPECT_EQ(reads, (count + 63) / 64 + 13 * count);
        }
    }
    // Every value of a small dictionary, at its ends.
    const auto small = IntKeys(Sequence(0, 3), 0);
    const TestStringDictionary small_values(small, -1);
    InRangeReads(small_values, small, small);
    InRangeReads(small_values, small, {small.front()});
    InRangeReads(small_values, small, {small.back()});
}

TEST(SortedMembershipTest, ValidatorSeesOutOfOrderEntriesInBoundRange) {
    using Entry = IndexStructure<int64_t>;
    std::vector<Entry> entries{{1, 0}, {3, 1}, {2, 2}, {4, 3}};
    const int64_t query[] = {3};
    std::vector<int32_t> visited;
    size_t mismatches = 0;

    detail::VisitSortedMatches(
        entries.begin(),
        entries.end(),
        std::size(query),
        query,
        [&](int32_t row) { visited.push_back(row); },
        [&](int64_t value, const Entry& entry) {
            mismatches += entry.a_ != value;
        });

    EXPECT_EQ(visited, (std::vector<int32_t>{1, 2}));
    EXPECT_EQ(mismatches, 1);
}

}  // namespace
}  // namespace milvus::index
