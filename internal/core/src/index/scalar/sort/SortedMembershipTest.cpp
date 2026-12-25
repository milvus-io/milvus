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
#include <cmath>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <random>
#include <string>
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
    auto values = std::make_unique<T[]>(n + 1);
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
            for (size_t length :
                 {0, 1, 2, 3, 4, 63, 64, 65, 127, 128, 129, 3000}) {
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
        required.insert(required.end(), {3, 4, 63, 64, 65, 127, 128, 129});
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

TYPED_TEST(SortedFloatingMembershipTest, CollectRangesSkipNaNOnEveryPath) {
    using T = TypeParam;
    const T nan = std::numeric_limits<T>::quiet_NaN();
    std::mt19937_64 rng(20261226);
    for (const auto& [shape, keys] : IndexShapes<T>(rng)) {
        const auto pool =
            keys.empty() ? SpecialValues<T>() : InRangeValues(keys);
        for (size_t length : {0, 1, 2, 3, 4, 64, 65, 129}) {
            const auto increasing = QueryLists(pool, length, rng)[0].second;
            const std::vector<T> reversed(increasing.rbegin(),
                                          increasing.rend());
            std::vector<std::vector<T>> lists;
            auto front = increasing;
            front.insert(front.begin(), nan);
            lists.push_back(front);
            auto back = increasing;
            back.push_back(nan);
            lists.push_back(back);
            auto middle = increasing;
            middle.insert(middle.begin() + middle.size() / 2, nan);
            lists.push_back(middle);
            auto both = increasing;
            both.insert(both.begin(), -nan);
            both.push_back(nan);
            lists.push_back(both);
            auto reversed_nan = reversed;
            reversed_nan.insert(reversed_nan.begin() + reversed.size() / 3,
                                nan);
            lists.push_back(reversed_nan);
            std::vector<T> interleaved;
            for (T v : increasing) {
                interleaved.insert(interleaved.end(), {v, nan, v});
            }
            lists.push_back(interleaved);
            lists.push_back(std::vector<T>(length + 1, nan));
            for (size_t i = 0; i < lists.size(); ++i) {
                SCOPED_TRACE(testing::Message()
                             << "index=" << shape << " length=" << length
                             << " list=" << i);
                ExpectBruteForceRanges(keys, lists[i]);
            }
        }
    }
}

// bool has at most two distinct queries and never reaches the lockstep search.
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
    detail::CollectLockstepMatchRanges(entries.get(),
                                       entries.get() + keys.size(),
                                       queries.get(),
                                       increasing.size(),
                                       ranges);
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

// Run lengths around the doubling steps of the run-end gallop.
const size_t kRunLengths[] = {1, 2, 15, 16, 17, 33, 300};

TYPED_TEST(SortedLockstepPathTest, ListsOfEveryKeyOfALowCardinalityIndex) {
    using T = TypeParam;
    for (int cardinality : {3, 10, 100}) {
        std::vector<std::vector<std::pair<int, size_t>>> shapes;
        for (size_t run : kRunLengths) {
            std::vector<std::pair<int, size_t>> runs;
            for (int k = 0; k < cardinality; ++k) {
                runs.emplace_back(k, run);
            }
            shapes.push_back(runs);
        }
        std::vector<std::pair<int, size_t>> mixed;
        for (int k = 0; k < cardinality; ++k) {
            mixed.emplace_back(k, 1 + static_cast<size_t>(k * 7) % 37);
        }
        shapes.push_back(mixed);
        for (size_t s = 0; s < shapes.size(); ++s) {
            const auto keys = RunKeys<T>(shapes[s]);
            SCOPED_TRACE(testing::Message()
                         << "cardinality=" << cardinality << " shape=" << s);
            // Every key: each value has its lower bound at the cursor.
            ExpectRangesInBothOrders(keys, Sequence(0, cardinality - 1));
            // Every key but the first: the first group goes into the
            // lockstep search, and the values after it resolve at the cursor.
            ExpectRangesInBothOrders(keys, Sequence(1, cardinality - 1));
            // Every other key: every value goes into the lockstep search.
            ExpectRangesInBothOrders(keys, Sequence(1, cardinality - 1, 2));
            // Every key but one in the middle and the last.
            auto gap = Sequence(1, cardinality - 2);
            gap.erase(gap.begin() + gap.size() / 2);
            ExpectRangesInBothOrders(keys, gap);
        }
    }
}

TYPED_TEST(SortedLockstepPathTest, ManyAbsentValuesBetweenAdjacentKeys) {
    using T = TypeParam;
    for (size_t run : kRunLengths) {
        SCOPED_TRACE(testing::Message() << "run=" << run);
        const auto keys = RunKeys<T>(
            {{-120, run}, {-60, run}, {0, run}, {60, run}, {120, run}});
        // Starts at the first key: every value resolves at the cursor.
        ExpectRangesInBothOrders(keys, Sequence(-120, 120));
        // Starts above the cursor: the first group holds the absent values
        // up to the second key, whose lower bounds all coincide.
        ExpectRangesInBothOrders(keys, Sequence(-119, 120));
        // Two adjacent keys and every absent value between them.
        ExpectRangesInBothOrders(keys, Sequence(-60, 0));
        ExpectRangesInBothOrders(keys, Sequence(-61, 1));
        // Only absent values: nothing matches.
        ExpectRangesInBothOrders(
            keys, Concat({Sequence(-119, -61), Sequence(1, 59)}));
    }
}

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

// Counts comparisons, to check that values resolved at the cursor are not
// searched.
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

// Comparisons per value of one direct call of the lockstep search over
// distinct keys.
double
LockstepComparisonsPerValue(const std::vector<int64_t>& keys,
                            const std::vector<int64_t>& values) {
    using Entry = IndexStructure<CountedKey>;
    std::vector<Entry> entries;
    for (size_t i = 0; i < keys.size(); ++i) {
        entries.emplace_back(CountedKey(keys[i]), static_cast<int32_t>(i));
    }
    std::vector<CountedKey> queries(values.begin(), values.end());
    detail::SortedRanges ranges;
    CountedKey::comparisons = 0;
    detail::CollectLockstepMatchRanges(entries.data(),
                                       entries.data() + entries.size(),
                                       queries.data(),
                                       queries.size(),
                                       ranges);
    return static_cast<double>(CountedKey::comparisons) / values.size();
}

TEST(SortedLockstepCostTest, ValuesAfterTheFirstGroupResolveAtTheCursor) {
    // 4096 keys, so a lockstep search costs 13 comparisons per value and its
    // run end 2 more; a value resolved at the cursor costs about 3.
    std::vector<int64_t> keys;
    for (int64_t k = 0; k < 4096; ++k) {
        keys.push_back(k * 1000);
    }
    // Consecutive keys: after the first group every value is at the cursor.
    std::vector<int64_t> consecutive;
    for (int64_t k = 1; k <= 1000; ++k) {
        consecutive.push_back(k * 1000);
    }
    EXPECT_LT(LockstepComparisonsPerValue(keys, consecutive), 6.0);
    // Absent values between two adjacent keys, then the second key.
    std::vector<int64_t> absent;
    for (int64_t v = 1; v <= 1000; ++v) {
        absent.push_back(v);
    }
    EXPECT_LT(LockstepComparisonsPerValue(keys, absent), 6.0);
}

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
