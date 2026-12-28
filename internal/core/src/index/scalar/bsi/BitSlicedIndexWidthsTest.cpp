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

// The bit-sliced index over every supported width (INT8/16/32/64), checked
// against a scan of the raw rows, before and after a round trip through the
// packed V3 format. BitSlicedIndexInt32Test.cpp and
// BitSlicedIndexArtifactTest.cpp cover the kernel and the format in depth for
// int32_t; this file covers what depends on the width: the type's extremes,
// the bound conversions next to them, and offsets that need all 64 bits.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <arrow/io/memory.h>

#include "common/ValidityView.h"
#include "folly/coro/BlockingWait.h"
#include "index/IndexLoadInput.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"

namespace milvus::index {
namespace {

template <typename T>
using Rows = std::vector<std::optional<T>>;

template <typename T>
BitSlicedIndex<T>
Build(const Rows<T>& rows) {
    std::vector<T> values(rows.size());
    auto validity = std::make_unique<bool[]>(rows.size());
    bool has_null = false;
    for (size_t i = 0; i < rows.size(); ++i) {
        // NULL rows carry a garbage value that must be ignored.
        values[i] = rows[i].value_or(static_cast<T>(0x5a));
        validity[i] = rows[i].has_value();
        has_null |= !rows[i].has_value();
    }
    const ScalarBuildBatch<T> batch{
        std::span<const T>(values),
        has_null ? ValidityView::FromExpanded(validity.get()) : ValidityView()};
    return BitSlicedIndex<T>(
        ScalarBuildInput<T>{std::span<const ScalarBuildBatch<T>>(&batch, 1)});
}

// Writes the index through the packed V3 writer and loads it back.
template <typename T>
BitSlicedIndex<T>
Reload(BitSlicedIndex<T> index) {
    const BitSlicedIndexArtifact<T> artifact(std::move(index));
    auto buffer = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto output = std::make_shared<storage::RemoteOutputStream>(buffer);
    storage::IndexEntryDirectStreamWriter writer(output, 4096);
    artifact.Serialize(writer);
    writer.Finish();

    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            buffer->Finish().ValueOrDie()));
    PackedIndexSource source{std::shared_ptr<storage::IndexEntryReader>(
        storage::IndexEntryReader::Open(input, input->Size()))};
    auto loaded = folly::coro::blockingWait(
        LoadBitSlicedIndex<T>(source, storage::LoadOptions{}, nullptr));
    return std::move(*loaded);
}

// Reference evaluator: a full scan over the raw rows. A NULL row never
// matches.
template <typename T, typename Predicate>
::testing::AssertionResult
MatchesScan(const TargetBitmap& actual,
            const Rows<T>& rows,
            Predicate predicate) {
    if (actual.size() != rows.size()) {
        return ::testing::AssertionFailure()
               << "bitmap size " << actual.size() << " != " << rows.size();
    }
    for (size_t i = 0; i < rows.size(); ++i) {
        const bool expected = rows[i].has_value() && predicate(*rows[i]);
        if (actual[i] != expected) {
            return ::testing::AssertionFailure()
                   << "row " << i << " ("
                   << (rows[i] ? std::to_string(*rows[i]) : "NULL") << "): got "
                   << actual[i] << ", expected " << expected;
        }
    }
    return ::testing::AssertionSuccess();
}

// Every comparison operator for each constant, and every range with each
// pair of constants as bounds, in all four inclusive/exclusive combinations.
template <typename T>
void
ExpectPredicatesMatchScan(const BitSlicedIndex<T>& index,
                          const Rows<T>& rows,
                          const std::vector<T>& constants) {
    for (const T c : constants) {
        SCOPED_TRACE("constant " + std::to_string(c));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::Equal),
                                rows,
                                [c](T v) { return v == c; }));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::NotEqual),
                                rows,
                                [c](T v) { return v != c; }));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::LessThan),
                                rows,
                                [c](T v) { return v < c; }));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::LessEqual),
                                rows,
                                [c](T v) { return v <= c; }));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::GreaterThan),
                                rows,
                                [c](T v) { return v > c; }));
        EXPECT_TRUE(MatchesScan(index.Range(c, CompareOp::GreaterEqual),
                                rows,
                                [c](T v) { return v >= c; }));
    }
    for (const T lo : constants) {
        for (const T hi : constants) {
            for (const bool lo_inc : {false, true}) {
                for (const bool hi_inc : {false, true}) {
                    EXPECT_TRUE(
                        MatchesScan(index.Range(lo, lo_inc, hi, hi_inc),
                                    rows,
                                    [=](T v) {
                                        return (lo_inc ? v >= lo : v > lo) &&
                                               (hi_inc ? v <= hi : v < hi);
                                    }))
                        << (lo_inc ? "[" : "(") << std::to_string(lo) << ", "
                        << std::to_string(hi) << (hi_inc ? "]" : ")");
                }
            }
        }
    }
}

template <typename T>
void
ExpectInMatchesScan(const BitSlicedIndex<T>& index,
                    const Rows<T>& rows,
                    std::vector<T> keys) {
    SCOPED_TRACE("IN of " + std::to_string(keys.size()) + " keys");
    // The index receives the keys as given; the oracle searches a sorted copy.
    const auto in = index.In(keys.size(), keys.data());
    const auto not_in = index.NotIn(keys.size(), keys.data());
    std::sort(keys.begin(), keys.end());
    const auto contains = [&keys](T v) {
        return std::binary_search(keys.begin(), keys.end(), v);
    };
    EXPECT_TRUE(MatchesScan(in, rows, contains));
    EXPECT_TRUE(MatchesScan(not_in, rows, [&](T v) { return !contains(v); }));
}

template <typename T>
void
ExpectNullsMatch(const BitSlicedIndex<T>& index, const Rows<T>& rows) {
    const auto nulls = index.IsNull();
    const auto not_nulls = index.IsNotNull();
    ASSERT_EQ(nulls.size(), rows.size());
    ASSERT_EQ(not_nulls.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(nulls[i], !rows[i].has_value()) << "row " << i;
        EXPECT_EQ(not_nulls[i], rows[i].has_value()) << "row " << i;
    }
}

// The type's extremes and their neighbours, and zero and its neighbours: the
// constants next to which a bound conversion (value +/- 1) could overflow.
template <typename T>
std::vector<T>
EdgeConstants() {
    const T lo = std::numeric_limits<T>::min();
    const T hi = std::numeric_limits<T>::max();
    return {lo,
            static_cast<T>(lo + 1),
            static_cast<T>(-1),
            static_cast<T>(0),
            static_cast<T>(1),
            static_cast<T>(hi - 1),
            hi};
}

template <typename T>
Rows<T>
RandomRows(size_t count, T lo, T hi, double null_rate, uint32_t seed) {
    std::mt19937_64 rng(seed);
    // uniform_int_distribution is not defined for 8-bit types.
    std::uniform_int_distribution<int64_t> value(lo, hi);
    std::bernoulli_distribution is_null(null_rate);
    Rows<T> rows(count);
    for (auto& row : rows) {
        if (!is_null(rng)) {
            row = static_cast<T>(value(rng));
        }
    }
    return rows;
}

template <typename T>
class BitSlicedIndexWidthsTest : public ::testing::Test {};

using Widths = ::testing::Types<int8_t, int16_t, int32_t, int64_t>;
TYPED_TEST_SUITE(BitSlicedIndexWidthsTest, Widths);

// A column that holds both extremes of its type spans the whole type, so it
// needs one slice per value bit and its largest offset is 2^W - 1.
TYPED_TEST(BitSlicedIndexWidthsTest, FullSpanMatchesScanAfterReload) {
    using T = TypeParam;
    const T lo = std::numeric_limits<T>::min();
    const T hi = std::numeric_limits<T>::max();
    Rows<T> rows;
    for (const T v : EdgeConstants<T>()) {
        rows.emplace_back(v);
        rows.emplace_back(std::nullopt);
    }

    const auto built = Build(rows);
    EXPECT_EQ(built.Count(), rows.size());
    EXPECT_EQ(built.ValidCount(), rows.size() / 2);
    EXPECT_EQ(built.SliceCount(), sizeof(T) * 8);
    EXPECT_EQ(built.Min(), lo);
    EXPECT_EQ(built.Max(), hi);

    const std::vector<T> keys{lo, hi, static_cast<T>(0), static_cast<T>(5)};
    // Both extremes and every even value in [-100, 100]: 103 runs of one key
    // each, more than MaxInRunWalks allows at any width, so In() decodes each
    // row's offset on a column whose largest offset is 2^W - 1.
    std::vector<T> many_keys{lo, hi};
    for (int v = -100; v <= 100; v += 2) {
        many_keys.push_back(static_cast<T>(v));
    }
    ASSERT_GT(many_keys.size(),
              BitSlicedIndex<T>::MaxInRunWalks(sizeof(T) * 8));
    ExpectPredicatesMatchScan(built, rows, EdgeConstants<T>());
    ExpectInMatchesScan(built, rows, keys);
    ExpectInMatchesScan(built, rows, many_keys);
    ExpectNullsMatch(built, rows);

    const auto loaded = Reload(Build(rows));
    EXPECT_EQ(loaded.SliceCount(), sizeof(T) * 8);
    EXPECT_EQ(loaded.Min(), lo);
    EXPECT_EQ(loaded.Max(), hi);
    ExpectPredicatesMatchScan(loaded, rows, EdgeConstants<T>());
    ExpectInMatchesScan(loaded, rows, keys);
    ExpectInMatchesScan(loaded, rows, many_keys);
    ExpectNullsMatch(loaded, rows);
}

// Nothing is below the type's minimum or above its maximum, so an exclusive
// bound there selects no row; it must not wrap around to the other extreme.
TYPED_TEST(BitSlicedIndexWidthsTest, ExclusiveBoundsAtExtremesAreEmpty) {
    using T = TypeParam;
    const T lo = std::numeric_limits<T>::min();
    const T hi = std::numeric_limits<T>::max();
    const Rows<T> rows{lo, static_cast<T>(0), hi, std::nullopt};
    const auto index = Build(rows);

    EXPECT_EQ(index.Range(lo, CompareOp::LessThan).count(), 0U);
    EXPECT_EQ(index.Range(hi, CompareOp::GreaterThan).count(), 0U);
    EXPECT_EQ(index.Range(hi, false, hi, true).count(), 0U);
    EXPECT_EQ(index.Range(lo, true, lo, false).count(), 0U);
    EXPECT_EQ(index.Range(hi, false, lo, false).count(), 0U);

    EXPECT_EQ(index.Range(lo, CompareOp::GreaterEqual).count(), 3U);
    EXPECT_EQ(index.Range(hi, CompareOp::LessEqual).count(), 3U);
    EXPECT_EQ(index.Range(lo, true, hi, true).count(), 3U);
    EXPECT_EQ(index.Range(lo, false, hi, false).count(), 1U);
}

TYPED_TEST(BitSlicedIndexWidthsTest, RandomizedMatchesScanAfterReload) {
    using T = TypeParam;
    const T lo = std::numeric_limits<T>::min();
    const T hi = std::numeric_limits<T>::max();
    struct Dataset {
        std::string name;
        Rows<T> rows;
    };
    // 700 rows: ten full 64-row words and a partial one.
    const std::vector<Dataset> datasets{
        {"full_range", RandomRows<T>(700, lo, hi, 0.1, 1)},
        {"narrow", RandomRows<T>(700, static_cast<T>(-40), 40, 0.1, 2)},
        {"top_of_type",
         RandomRows<T>(700, static_cast<T>(hi - 100), hi, 0.1, 3)},
        {"bottom_of_type",
         RandomRows<T>(700, lo, static_cast<T>(lo + 100), 0.1, 4)},
    };

    for (const auto& dataset : datasets) {
        SCOPED_TRACE(dataset.name);
        const auto& rows = dataset.rows;

        // The edges of the type, and a few stored values with the values
        // right next to them where those exist.
        auto constants = EdgeConstants<T>();
        std::vector<T> stored;
        for (const auto& row : rows) {
            if (row) {
                stored.push_back(*row);
            }
        }
        ASSERT_FALSE(stored.empty());
        for (const size_t i :
             {size_t{0}, stored.size() / 2, stored.size() - 1}) {
            const T v = stored[i];
            constants.push_back(v);
            if (v != lo) {
                constants.push_back(static_cast<T>(v - 1));
            }
            if (v != hi) {
                constants.push_back(static_cast<T>(v + 1));
            }
        }

        // A few keys take one slice walk per run of consecutive keys. The
        // even stored values are many runs of one key each (no two are
        // consecutive), which takes the decode path where there are more
        // runs than MaxInRunWalks allows.
        const std::vector<T> few_keys{
            stored.front(), stored[stored.size() / 3], stored.back(), lo, hi};
        std::vector<T> even_keys;
        for (const T v : stored) {
            if (v % 2 == 0) {
                even_keys.push_back(v);
            }
        }

        const auto check = [&](const BitSlicedIndex<T>& index) {
            ExpectPredicatesMatchScan(index, rows, constants);
            ExpectInMatchesScan(index, rows, few_keys);
            ExpectInMatchesScan(index, rows, even_keys);
            ExpectInMatchesScan(index, rows, {});
            ExpectNullsMatch(index, rows);
        };
        {
            SCOPED_TRACE("built");
            check(Build(rows));
        }
        {
            SCOPED_TRACE("reloaded");
            check(Reload(Build(rows)));
        }
    }
}

// Values that agree in their low 32 bits and differ above them: an offset
// truncated to 32 bits would make them collide.
TEST(BitSlicedIndexInt64Test, ValuesThatDifferOnlyAboveBit32AreDistinct) {
    const int64_t high = int64_t{1} << 32;
    const Rows<int64_t> rows{0,
                             high,
                             high + 1,
                             -high,
                             std::nullopt,
                             int64_t{1} << 40,
                             -(int64_t{1} << 40),
                             1};
    const std::vector<int64_t> constants{0,
                                         1,
                                         high - 1,
                                         high,
                                         high + 1,
                                         -high,
                                         int64_t{1} << 40,
                                         -(int64_t{1} << 40)};
    const auto index = Build(rows);
    EXPECT_EQ(index.SliceCount(), 42U);  // bit_width(2^41)
    EXPECT_EQ(index.Range(0, CompareOp::Equal).count(), 1U);
    EXPECT_EQ(index.Range(high, CompareOp::Equal).count(), 1U);
    ExpectPredicatesMatchScan(index, rows, constants);
    ExpectInMatchesScan(index, rows, {high, 1, 7});

    // The same check on the decode path of In(): `high` and 20 keys that no
    // row holds are more runs than MaxInRunWalks allows. Only the row holding
    // `high` matches; 0, -high and +/- 2^40 share its low 32 bits.
    std::vector<int64_t> many_keys{high};
    for (int64_t key = 100; key < 140; key += 2) {
        many_keys.push_back(key);
    }
    ASSERT_GT(many_keys.size(),
              BitSlicedIndex<int64_t>::MaxInRunWalks(index.SliceCount()));
    EXPECT_EQ(index.In(many_keys.size(), many_keys.data()).count(), 1U);
    ExpectInMatchesScan(index, rows, many_keys);

    const auto loaded = Reload(Build(rows));
    ExpectPredicatesMatchScan(loaded, rows, constants);
    ExpectInMatchesScan(loaded, rows, many_keys);
}

// In() decodes the rows and probes a dense bitmap over the offsets when there
// are more key runs than MaxInRunWalks allows and max - min is below
// kMaxDenseKeySpan. Run that path with 64-bit offsets.
TEST(BitSlicedIndexInt64Test, ManyKeysOverANarrowSpanMatchAScan) {
    const auto rows = RandomRows<int64_t>(700, -5000, 5000, 0.1, 5);
    // The even stored values: no two are consecutive, so each is its own run.
    std::set<int64_t> even;
    for (const auto& row : rows) {
        if (row && *row % 2 == 0) {
            even.insert(*row);
        }
    }
    const std::vector<int64_t> keys(even.begin(), even.end());

    const auto index = Build(rows);
    ASSERT_GT(keys.size(),
              BitSlicedIndex<int64_t>::MaxInRunWalks(index.SliceCount()));
    ASSERT_LT(static_cast<uint64_t>(*index.Max() - *index.Min()),
              BitSlicedIndex<int64_t>::kMaxDenseKeySpan);
    ExpectInMatchesScan(index, rows, keys);
    ExpectInMatchesScan(Reload(Build(rows)), rows, keys);
}

// The persisted bounds of a 64-bit column are further apart than INT64_MAX,
// so their difference only exists as an unsigned value.
TEST(BitSlicedIndexInt64Test, ReloadKeepsBoundsFurtherApartThanInt64Max) {
    const int64_t lo = std::numeric_limits<int64_t>::min();
    const int64_t hi = std::numeric_limits<int64_t>::max();
    const Rows<int64_t> rows{lo, hi, std::nullopt};
    const auto loaded = Reload(Build(rows));
    EXPECT_EQ(loaded.Count(), 3U);
    EXPECT_EQ(loaded.ValidCount(), 2U);
    EXPECT_EQ(loaded.SliceCount(), 64U);
    EXPECT_EQ(loaded.Min(), lo);
    EXPECT_EQ(loaded.Max(), hi);
    EXPECT_EQ(loaded.Range(lo, CompareOp::Equal).count(), 1U);
    EXPECT_EQ(loaded.Range(hi, CompareOp::Equal).count(), 1U);
    EXPECT_EQ(loaded.Range(0, CompareOp::LessThan).count(), 1U);
    EXPECT_EQ(loaded.Range(0, CompareOp::GreaterEqual).count(), 1U);
}

}  // namespace
}  // namespace milvus::index
