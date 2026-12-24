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

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "common/EasyAssert.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPkLookupReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/scalar/sort/SortedIndexLoader.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedLayout.h"
#include "index/scalar/sort/SortedLayoutStream.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include "index/test_utils/StorageTestUtils.h"

namespace milvus::index::test {
namespace {

// The k-th smallest of a family of distinct values; k may run one past
// either end to probe values outside the data.
template <typename T>
T
ValueAt(int64_t k) {
    if constexpr (std::is_same_v<T, bool>) {
        return k > 0;
    } else if constexpr (std::is_same_v<T, int8_t>) {
        return static_cast<int8_t>(std::clamp<int64_t>(k - 128, -128, 127));
    } else if constexpr (std::is_integral_v<T>) {
        return static_cast<T>(k * 4 - 1000);
    } else {
        return static_cast<T>(k) * static_cast<T>(0.5) - static_cast<T>(100);
    }
}

// A value strictly between ValueAt(k) and ValueAt(k + 1), when one exists.
template <typename T>
std::optional<T>
ValueBetween(int64_t k) {
    if constexpr (std::is_same_v<T, bool> || std::is_same_v<T, int8_t>) {
        return std::nullopt;
    } else if constexpr (std::is_integral_v<T>) {
        return static_cast<T>(k * 4 - 1000 + 2);
    } else {
        return ValueAt<T>(k) + static_cast<T>(0.25);
    }
}

struct DataShape {
    size_t rows{0};
    size_t unique{0};
    double null_ratio{0};
    // Share of rows holding the smallest value; 0 is uniform.
    double hot_ratio{0};
    // Extra values per coordinate on average; > 0 means several values may
    // share a coordinate (nested data without a reverse map).
    double extra_values{0};
};

template <typename T>
std::vector<IndexStructure<T>>
MakePairs(const DataShape& shape, std::mt19937_64& rng) {
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    std::uniform_int_distribution<size_t> pick(0, shape.unique - 1);
    std::vector<IndexStructure<T>> pairs;
    const auto next_value = [&] {
        const size_t k = unit(rng) < shape.hot_ratio ? 0 : pick(rng);
        return ValueAt<T>(static_cast<int64_t>(k));
    };
    for (size_t row = 0; row < shape.rows; ++row) {
        if (unit(rng) < shape.null_ratio) {
            continue;
        }
        pairs.emplace_back(next_value(), row);
    }
    if (shape.extra_values > 0) {
        std::uniform_int_distribution<size_t> any_row(0, shape.rows - 1);
        const auto extra = static_cast<size_t>(shape.extra_values *
                                               static_cast<double>(shape.rows));
        for (size_t i = 0; i < extra; ++i) {
            pairs.emplace_back(next_value(), any_row(rng));
        }
    }
    std::shuffle(pairs.begin(), pairs.end(), rng);
    std::sort(pairs.begin(), pairs.end());
    return pairs;
}

// Answers the reader queries the numeric layout serves by scanning the raw
// values of every row, under IEEE comparisons.
template <typename T>
class BruteForceReader {
 public:
    BruteForceReader(const std::vector<IndexStructure<T>>& pairs,
                     size_t rows,
                     bool value_lookup)
        : rows_(rows), value_lookup_(value_lookup), values_(rows) {
        for (const auto& pair : pairs) {
            values_[static_cast<size_t>(pair.idx_)].push_back(pair.a_);
        }
        // Distinct values in order, grouped as operator== groups them.
        auto sorted = pairs;
        std::stable_sort(sorted.begin(), sorted.end());
        for (const auto& pair : sorted) {
            if (groups_.empty() || !(groups_.back().value == pair.a_)) {
                groups_.push_back({pair.a_, {}});
            }
            groups_.back().rows.push_back(static_cast<size_t>(pair.idx_));
        }
    }

    int64_t
    Count() const {
        return static_cast<int64_t>(rows_);
    }

    TargetBitmap
    IsNotNull() const {
        return Where([](const auto& values) { return !values.empty(); });
    }

    TargetBitmap
    IsNull() const {
        return Where([](const auto& values) { return values.empty(); });
    }

    TargetBitmap
    In(size_t n, const T* probes) const {
        return Where([&](const auto& values) {
            return std::any_of(values.begin(), values.end(), [&](T v) {
                return std::find(probes, probes + n, v) != probes + n;
            });
        });
    }

    TargetBitmap
    NotIn(size_t n, const T* probes) const {
        auto result = In(n, probes);
        result.flip();
        result &= IsNotNull();
        return result;
    }

    TargetBitmap
    Range(const T& probe, CompareOp op) const {
        if (op == CompareOp::NotEqual) {
            return NotIn(1, &probe);
        }
        return Where([&](const auto& values) {
            return std::any_of(values.begin(), values.end(), [&](T v) {
                switch (op) {
                    case CompareOp::LessThan:
                        return v < probe;
                    case CompareOp::LessEqual:
                        return v <= probe;
                    case CompareOp::GreaterThan:
                        return v > probe;
                    case CompareOp::GreaterEqual:
                        return v >= probe;
                    default:
                        return v == probe;
                }
            });
        });
    }

    TargetBitmap
    Range(const T& lo, bool lo_inc, const T& hi, bool hi_inc) const {
        return Where([&](const auto& values) {
            return std::any_of(values.begin(), values.end(), [&](T v) {
                return (lo_inc ? lo <= v : lo < v) &&
                       (hi_inc ? v <= hi : v < hi);
            });
        });
    }

    bool
    Contain(const T& probe) const {
        return In(1, &probe).any();
    }

    bool
    HasValueLookup() const {
        return value_lookup_;
    }

    std::optional<T>
    Lookup(int64_t row) const {
        const auto& values = values_[static_cast<size_t>(row)];
        return values.empty() ? std::nullopt : std::optional<T>(values[0]);
    }

    template <typename Fn>
    void
    Gather(const int64_t* offsets, int64_t n, Fn&& fn) const {
        for (int64_t i = 0; i < n; ++i) {
            const auto value = Lookup(offsets[i]);
            fn(i, value ? &*value : nullptr, value.has_value());
        }
    }

    // One offset per value, the largest row the filter passes (bit unset).
    std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& filter) const {
        std::vector<int64_t> result;
        for (const auto& group : groups_) {
            int64_t latest = -1;
            for (const auto row : group.rows) {
                if (row < filter.size() && !filter[row]) {
                    latest = std::max(latest, static_cast<int64_t>(row));
                }
            }
            if (latest < 0) {
                continue;
            }
            if (limit > 0 && static_cast<int64_t>(result.size()) >= limit) {
                return {std::move(result), true};
            }
            result.push_back(latest);
        }
        return {std::move(result), false};
    }

 private:
    struct Group {
        T value;
        std::vector<size_t> rows;
    };

    template <typename Keep>
    TargetBitmap
    Where(Keep&& keep) const {
        TargetBitmap result(rows_, false);
        for (size_t row = 0; row < rows_; ++row) {
            result[row] = keep(values_[row]);
        }
        return result;
    }

    size_t rows_;
    bool value_lookup_;
    std::vector<std::vector<T>> values_;
    std::vector<Group> groups_;
};

template <typename T>
std::unique_ptr<SortedIndexReader<T>>
MakeLayoutReader(const std::vector<IndexStructure<T>>& pairs,
                 size_t rows,
                 bool value_lookup,
                 size_t max_bitset_values,
                 bool* bitset_mode = nullptr) {
    typename SortedLayout<T>::BuildOptions options;
    options.max_bitset_values = max_bitset_values;
    options.one_value_per_coordinate = value_lookup;
    auto built =
        SortedLayout<T>::Build(pairs.data(), pairs.size(), rows, options);
    if (built.layout == nullptr) {
        return nullptr;
    }
    if (bitset_mode != nullptr) {
        *bitset_mode = built.layout->IsBitsetMode();
    }
    typename SortedIndexStorage<T>::OpenArgs args;
    args.storage.layout = std::move(built.layout);
    args.state.valid_bitset =
        std::make_shared<TargetBitmap>(std::move(built.validity));
    args.state.total_num_rows = rows;
    args.state.value_lookup = value_lookup;
    return std::make_unique<SortedIndexReader<T>>(std::move(args));
}

void
ExpectSameBits(const TargetBitmap& expected,
               const TargetBitmap& actual,
               const std::string& what) {
    ASSERT_EQ(expected.size(), actual.size()) << what;
    for (size_t i = 0; i < expected.size(); ++i) {
        if (expected[i] != actual[i]) {
            ADD_FAILURE() << what << ": row " << i << " expected "
                          << expected[i];
            return;
        }
    }
}

template <typename T>
bool
SameBits(const T& a, const T& b) {
    return std::memcmp(&a, &b, sizeof(T)) == 0;
}

template <typename T>
std::string
Describe(const T& value) {
    if constexpr (std::is_same_v<T, bool> || std::is_same_v<T, int8_t>) {
        return std::to_string(static_cast<int>(value));
    } else {
        return std::to_string(value);
    }
}

// Every reader operation on the numeric layout agrees with a brute-force
// scan of the raw values.
template <typename T>
void
ExpectEquivalent(const BruteForceReader<T>& oracle,
                 const SortedIndexReader<T>& reader,
                 const std::vector<T>& probes,
                 size_t rows,
                 bool value_lookup,
                 std::mt19937_64& rng) {
    constexpr std::array<CompareOp, 6> ops{CompareOp::LessThan,
                                           CompareOp::LessEqual,
                                           CompareOp::GreaterThan,
                                           CompareOp::GreaterEqual,
                                           CompareOp::Equal,
                                           CompareOp::NotEqual};
    EXPECT_EQ(oracle.Count(), reader.Count());
    ExpectSameBits(oracle.IsNull(), reader.IsNull(), "IsNull");
    ExpectSameBits(oracle.IsNotNull(), reader.IsNotNull(), "IsNotNull");
    for (const auto& probe : probes) {
        const auto name = Describe(probe);
        ExpectSameBits(
            oracle.In(1, &probe), reader.In(1, &probe), "In " + name);
        ExpectSameBits(
            oracle.NotIn(1, &probe), reader.NotIn(1, &probe), "NotIn " + name);
        for (const auto op : ops) {
            ExpectSameBits(oracle.Range(probe, op),
                           reader.Range(probe, op),
                           "Range " + name + " op " +
                               std::to_string(static_cast<int>(op)));
        }
        EXPECT_EQ(oracle.Contain(probe), reader.Contain(probe)) << name;
    }
    std::uniform_int_distribution<size_t> pick(0, probes.size() - 1);
    for (const size_t n : {size_t{2}, size_t{5}, size_t{20}, probes.size()}) {
        // A plain array: std::vector<bool> has no data().
        auto values = std::make_unique<T[]>(n);
        for (size_t i = 0; i < n; ++i) {
            values[i] = probes[pick(rng)];
        }
        const auto what = "set of " + std::to_string(n);
        ExpectSameBits(oracle.In(n, values.get()),
                       reader.In(n, values.get()),
                       "In " + what);
        ExpectSameBits(oracle.NotIn(n, values.get()),
                       reader.NotIn(n, values.get()),
                       "NotIn " + what);
    }
    for (size_t i = 0; i < 24; ++i) {
        const auto& lo = probes[pick(rng)];
        const auto& hi = probes[pick(rng)];
        for (const bool lo_inc : {false, true}) {
            for (const bool hi_inc : {false, true}) {
                ExpectSameBits(
                    oracle.Range(lo, lo_inc, hi, hi_inc),
                    reader.Range(lo, lo_inc, hi, hi_inc),
                    "Range [" + Describe(lo) + ", " + Describe(hi) + "]");
            }
        }
    }
    EXPECT_EQ(oracle.HasValueLookup(), reader.HasValueLookup());
    if (value_lookup) {
        for (size_t row = 0; row < rows; ++row) {
            const auto expected = oracle.Lookup(static_cast<int64_t>(row));
            const auto actual = reader.Lookup(static_cast<int64_t>(row));
            ASSERT_EQ(expected.has_value(), actual.has_value()) << row;
            if (expected) {
                EXPECT_TRUE(SameBits(*expected, *actual)) << row;
            }
        }
        std::vector<int64_t> offsets(rows);
        for (size_t row = 0; row < rows; ++row) {
            offsets[row] = static_cast<int64_t>(rows - 1 - row);
        }
        std::vector<std::optional<T>> gathered(rows);
        oracle.Gather(offsets.data(),
                      static_cast<int64_t>(rows),
                      [&](int64_t i, const T* value, bool valid) {
                          if (valid) {
                              gathered[i] = *value;
                          }
                      });
        reader.Gather(offsets.data(),
                      static_cast<int64_t>(rows),
                      [&](int64_t i, const T* value, bool valid) {
                          ASSERT_EQ(gathered[i].has_value(), valid) << i;
                          if (valid) {
                              EXPECT_TRUE(SameBits(*gathered[i], *value)) << i;
                          }
                      });
    }
    std::bernoulli_distribution filtered(0.3);
    TargetBitmap filter(rows, false);
    for (size_t row = 0; row < rows; ++row) {
        filter[row] = filtered(rng);
    }
    for (const int64_t limit :
         {int64_t{-1}, int64_t{0}, int64_t{1}, int64_t{7}}) {
        EXPECT_EQ(oracle.FindFirstN(limit, filter.view()),
                  reader.FindFirstN(limit, filter.view()))
            << "limit " << limit;
    }
}

template <typename T>
std::vector<T>
Probes(size_t unique) {
    std::vector<T> probes;
    for (int64_t k = -1; k <= static_cast<int64_t>(unique); ++k) {
        probes.push_back(ValueAt<T>(k));
        if (auto between = ValueBetween<T>(k)) {
            probes.push_back(*between);
        }
    }
    if constexpr (std::is_floating_point_v<T>) {
        probes.push_back(std::numeric_limits<T>::quiet_NaN());
        probes.push_back(-std::numeric_limits<T>::infinity());
        probes.push_back(std::numeric_limits<T>::infinity());
    }
    return probes;
}

struct EquivalenceCase {
    DataShape shape;
    size_t max_bitset_values;
};

std::string
CaseName(const EquivalenceCase& c) {
    return "rows" + std::to_string(c.shape.rows) + "_u" +
           std::to_string(c.shape.unique) + "_null" +
           std::to_string(static_cast<int>(c.shape.null_ratio * 100)) + "_hot" +
           std::to_string(static_cast<int>(c.shape.hot_ratio * 100)) +
           "_extra" +
           std::to_string(static_cast<int>(c.shape.extra_values * 100)) +
           "_bitsets" + std::to_string(c.max_bitset_values);
}

template <typename T>
void
RunEquivalence(const EquivalenceCase& c) {
    auto shape = c.shape;
    if constexpr (std::is_same_v<T, bool>) {
        shape.unique = std::min<size_t>(shape.unique, 2);
    } else if constexpr (std::is_same_v<T, int8_t>) {
        shape.unique = std::min<size_t>(shape.unique, 256);
    }
    SCOPED_TRACE(CaseName(c));
    std::mt19937_64 rng(shape.rows * 131 + shape.unique);
    const bool value_lookup = shape.extra_values == 0;
    auto pairs = MakePairs<T>(shape, rng);
    size_t distinct = 0;
    for (size_t i = 0; i < pairs.size(); ++i) {
        distinct += i == 0 || pairs[i - 1].a_ != pairs[i].a_;
    }
    bool bitset_mode = false;
    auto reader = MakeLayoutReader<T>(
        pairs, shape.rows, value_lookup, c.max_bitset_values, &bitset_mode);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(bitset_mode, distinct != 0 && distinct <= c.max_bitset_values);
    const BruteForceReader<T> oracle(pairs, shape.rows, value_lookup);
    // The brute-force reader scans every row per query; keep a spread of
    // probes, ends included, for large dictionaries.
    auto probes = Probes<T>(shape.unique);
    constexpr size_t kMaxProbes = 400;
    if (probes.size() > kMaxProbes) {
        std::vector<T> sampled;
        const size_t step = probes.size() / kMaxProbes + 1;
        for (size_t i = 0; i < probes.size(); i += step) {
            sampled.push_back(probes[i]);
        }
        sampled.push_back(probes.back());
        probes = std::move(sampled);
    }
    ExpectEquivalent<T>(oracle, *reader, probes, shape.rows, value_lookup, rng);
}

class SortedNumericEquivalenceTest
    : public ::testing::TestWithParam<EquivalenceCase> {};

TEST_P(SortedNumericEquivalenceTest, Bool) {
    RunEquivalence<bool>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Int8) {
    RunEquivalence<int8_t>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Int16) {
    RunEquivalence<int16_t>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Int32) {
    RunEquivalence<int32_t>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Int64) {
    RunEquivalence<int64_t>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Float) {
    RunEquivalence<float>(GetParam());
}
TEST_P(SortedNumericEquivalenceTest, Double) {
    RunEquivalence<double>(GetParam());
}

std::vector<EquivalenceCase>
EquivalenceCases() {
    std::vector<EquivalenceCase> cases;
    // Unique counts straddle the default bitset cutoff; 4096 rows put both
    // the per-row and the scan strategies within reach of every query.
    for (const size_t unique : {1, 2, 7, 64, 256, 257, 1500}) {
        for (const size_t max_bitset_values : {0, 256}) {
            cases.push_back({{4096, unique, 0.0, 0.0, 0.0}, max_bitset_values});
            cases.push_back({{4096, unique, 0.2, 0.0, 0.0}, max_bitset_values});
        }
    }
    // A hot value, empty and all-null indexes, odd row counts.
    cases.push_back({{4096, 300, 0.1, 0.5, 0.0}, 256});
    cases.push_back({{4096, 40, 0.1, 0.9, 0.0}, 256});
    cases.push_back({{77, 5, 0.3, 0.0, 0.0}, 256});
    cases.push_back({{77, 5, 1.0, 0.0, 0.0}, 256});
    cases.push_back({{1, 1, 0.0, 0.0, 0.0}, 256});
    // Several values per coordinate: no reverse map, no complement.
    for (const size_t max_bitset_values : {0, 256}) {
        cases.push_back({{2048, 9, 0.2, 0.0, 0.7}, max_bitset_values});
        cases.push_back({{2048, 400, 0.2, 0.0, 0.7}, max_bitset_values});
    }
    return cases;
}

INSTANTIATE_TEST_SUITE_P(Shapes,
                         SortedNumericEquivalenceTest,
                         ::testing::ValuesIn(EquivalenceCases()),
                         [](const auto& info) { return CaseName(info.param); });

template <typename T>
void
ExpectSignedZerosKept() {
    constexpr size_t rows = 64;
    std::vector<IndexStructure<T>> pairs;
    for (size_t row = 0; row < rows; ++row) {
        pairs.emplace_back(row % 3 == 0   ? static_cast<T>(-0.0)
                           : row % 3 == 1 ? static_cast<T>(0.0)
                                          : static_cast<T>(1.0),
                           row);
    }
    // operator< treats the zeros as equal, so they interleave.
    std::sort(pairs.begin(), pairs.end());
    std::mt19937_64 rng(7);
    auto reader = MakeLayoutReader<T>(pairs, rows, true, 256);
    ASSERT_NE(reader, nullptr);
    for (size_t row = 0; row < rows; ++row) {
        const auto value = reader->Lookup(static_cast<int64_t>(row));
        ASSERT_TRUE(value.has_value());
        EXPECT_EQ(std::signbit(*value), row % 3 == 0) << row;
    }
    const T zero = 0.0;
    EXPECT_EQ(reader->In(1, &zero).count(), 2 * rows / 3 + 1);
    const BruteForceReader<T> oracle(pairs, rows, true);
    ExpectEquivalent<T>(oracle,
                        *reader,
                        {static_cast<T>(-0.0), zero, static_cast<T>(1.0)},
                        rows,
                        true,
                        rng);
}

TEST(SortedLayoutTest, KeepsSignedZeros) {
    ExpectSignedZerosKept<float>();
    ExpectSignedZerosKept<double>();
}

// NaN rows are valid, read back as NaN, and match only != and NOT IN, as a
// brute-force filter over the raw values does. The builder's sort leaves NaN
// anywhere and may leave finite values out of order around it.
TEST(SortedLayoutTest, NaNRowsFollowIeeeSemantics) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const std::vector<std::optional<double>> column{
        1.5, nan, -0.0, std::nullopt, 0.0, 2.5, nan, 1.5, -3.0, nan};
    const size_t rows = column.size();
    const std::vector<IndexStructure<double>> pairs{{2.5, 5},
                                                    {nan, 1},
                                                    {-3.0, 8},
                                                    {1.5, 0},
                                                    {nan, 6},
                                                    {0.0, 4},
                                                    {-0.0, 2},
                                                    {1.5, 7},
                                                    {nan, 9}};
    const auto expect = [&](auto&& keep) {
        TargetBitmap bits(rows, false);
        for (size_t row = 0; row < rows; ++row) {
            if (column[row].has_value() && keep(*column[row])) {
                bits.set(row);
            }
        }
        return bits;
    };
    const std::vector<double> probes{-3.0, -0.0, 0.0, 1.5, 2.0, 2.5, 9.0, nan};
    for (const size_t max_bitset_values : {size_t{0}, size_t{256}}) {
        SCOPED_TRACE(max_bitset_values);
        const auto reader =
            MakeLayoutReader<double>(pairs, rows, true, max_bitset_values);
        ASSERT_NE(reader, nullptr);
        for (const double probe : probes) {
            SCOPED_TRACE(probe);
            ExpectSameBits(expect([&](double v) { return v == probe; }),
                           reader->In(1, &probe),
                           "In");
            ExpectSameBits(expect([&](double v) { return !(v == probe); }),
                           reader->NotIn(1, &probe),
                           "NotIn");
            ExpectSameBits(expect([&](double v) { return v == probe; }),
                           reader->Range(probe, CompareOp::Equal),
                           "Equal");
            ExpectSameBits(expect([&](double v) { return v != probe; }),
                           reader->Range(probe, CompareOp::NotEqual),
                           "NotEqual");
            ExpectSameBits(expect([&](double v) { return v < probe; }),
                           reader->Range(probe, CompareOp::LessThan),
                           "LessThan");
            ExpectSameBits(expect([&](double v) { return v <= probe; }),
                           reader->Range(probe, CompareOp::LessEqual),
                           "LessEqual");
            ExpectSameBits(expect([&](double v) { return v > probe; }),
                           reader->Range(probe, CompareOp::GreaterThan),
                           "GreaterThan");
            ExpectSameBits(expect([&](double v) { return v >= probe; }),
                           reader->Range(probe, CompareOp::GreaterEqual),
                           "GreaterEqual");
        }
        ExpectSameBits(expect([](double v) { return v >= -1.0 && v < 2.0; }),
                       reader->Range(-1.0, true, 2.0, false),
                       "Between");
        // Most finite values: matches built as validity minus the rest must
        // still leave NaN rows out.
        ExpectSameBits(expect([](double v) { return v <= 2.5; }),
                       reader->Range(2.5, CompareOp::LessEqual),
                       "LessEqual all finite");
        const std::vector<double> in_all{-3.0, 0.0, 1.5, 2.5};
        ExpectSameBits(expect([](double v) { return !std::isnan(v); }),
                       reader->In(in_all.size(), in_all.data()),
                       "In all finite");
        for (size_t row = 0; row < rows; ++row) {
            const auto got = reader->Lookup(static_cast<int64_t>(row));
            if (!column[row].has_value()) {
                EXPECT_FALSE(got.has_value()) << row;
            } else if (std::isnan(*column[row])) {
                ASSERT_TRUE(got.has_value()) << row;
                EXPECT_TRUE(std::isnan(*got)) << row;
            } else {
                ASSERT_TRUE(got.has_value()) << row;
                EXPECT_EQ(std::signbit(*got), std::signbit(*column[row]))
                    << row;
                EXPECT_EQ(*got, *column[row]) << row;
            }
        }
    }
}

TEST(SortedLayoutTest, RejectsMalformedPairs) {
    using Layout = SortedLayout<int64_t>;
    const std::vector<IndexStructure<int64_t>> out_of_range{{1, 0}, {2, 5}};
    EXPECT_THROW(Layout::Build(out_of_range.data(), 2, 3, {}),
                 std::runtime_error);
    const std::vector<IndexStructure<int64_t>> duplicate{{1, 0}, {2, 0}};
    EXPECT_THROW(Layout::Build(duplicate.data(), 2, 3, {}), std::runtime_error);
    Layout::BuildOptions multi;
    multi.one_value_per_coordinate = false;
    EXPECT_NE(Layout::Build(duplicate.data(), 2, 3, multi).layout, nullptr);
    const std::vector<IndexStructure<int64_t>> unordered{{2, 0}, {1, 1}};
    EXPECT_THROW(Layout::Build(unordered.data(), 2, 3, {}), std::runtime_error);
    Layout::BuildOptions full;
    full.require_full_coverage = true;
    const std::vector<IndexStructure<int64_t>> partial{{1, 0}, {2, 1}};
    EXPECT_THROW(Layout::Build(partial.data(), 2, 3, full), std::runtime_error);
    EXPECT_NE(Layout::Build(partial.data(), 2, 2, full).layout, nullptr);
}

TEST(SortedLayoutTest, MemoryFollowsMode) {
    constexpr size_t rows = 1 << 16;
    std::mt19937_64 rng(3);
    const auto pairs = MakePairs<int64_t>({rows, 16, 0.0, 0.0, 0.0}, rng);
    typename SortedLayout<int64_t>::BuildOptions options;
    const auto bitsets =
        SortedLayout<int64_t>::Build(pairs.data(), rows, rows, options);
    // 16 bitsets of rows bits, int8 ordinals, plus a small dictionary.
    EXPECT_GE(bitsets.layout->MemoryUsage(), int64_t{rows * 16 / 8 + rows});
    EXPECT_LT(bitsets.layout->MemoryUsage(),
              int64_t{rows * 16 / 8 + rows + 4096});
    options.max_bitset_values = 0;
    const auto lists =
        SortedLayout<int64_t>::Build(pairs.data(), rows, rows, options);
    EXPECT_GE(lists.layout->MemoryUsage(), int64_t{rows * 4 + rows});
    EXPECT_LT(lists.layout->MemoryUsage(), int64_t{rows * 4 + rows + 4096});
}

// Ordinals take the narrowest width that holds U values, read back exactly,
// and are absent when a coordinate may hold several values.
TEST(SortedLayoutTest, OrdinalWidthFollowsUniqueCount) {
    struct Case {
        size_t unique;
        size_t width;
    };
    for (const auto& [unique, width] : {Case{1, 1},
                                        Case{256, 1},
                                        Case{257, 2},
                                        Case{65536, 2},
                                        Case{65537, 4}}) {
        SCOPED_TRACE(unique);
        const size_t rows = unique + 3;
        // Row r holds value r for r < unique; the last three rows are null.
        std::vector<IndexStructure<int64_t>> pairs;
        for (size_t row = 0; row < unique; ++row) {
            pairs.emplace_back(static_cast<int64_t>(row), row);
        }
        typename SortedLayout<int64_t>::BuildOptions options;
        options.max_bitset_values = 0;
        const auto built = SortedLayout<int64_t>::Build(
            pairs.data(), pairs.size(), rows, options);
        ASSERT_NE(built.layout, nullptr);
        ASSERT_TRUE(built.layout->HasOrdinals());
        EXPECT_EQ(built.layout->OrdinalWidth(), width);
        for (const size_t row : {size_t{0}, unique / 2, unique - 1}) {
            EXPECT_EQ(built.layout->OrdinalAt(row), row);
        }
        EXPECT_FALSE(built.validity[unique]);

        options.one_value_per_coordinate = false;
        const auto multi = SortedLayout<int64_t>::Build(
            pairs.data(), pairs.size(), rows, options);
        EXPECT_FALSE(multi.layout->HasOrdinals());
        EXPECT_EQ(multi.layout->OrdinalWidth(), 0u);
    }
}

// int32 ordinals answer every query as a brute-force scan does.
TEST(SortedLayoutTest, WideOrdinalsMatchBruteForce) {
    RunEquivalence<int64_t>({{150000, 70000, 0.1, 0.0, 0.0}, 256});
}

// End to end: heap and mmap loads, through both the packed and the legacy
// formats, answer queries over the numeric layout exactly as a brute-force
// filter over the data does, and charge the numeric layout's size to memory
// or to the mapped file.
template <typename T>
void
ExpectLoaderConverts(std::string_view backend_name, bool mmap) {
    constexpr size_t rows = 3000;
    constexpr int64_t unique = 16;
    std::mt19937_64 rng(11);
    std::uniform_int_distribution<int64_t> pick(0, unique - 1);
    std::vector<ScalarTestValue<T>> values(rows);
    for (auto& value : values) {
        value = ValueAt<T>(pick(rng));
    }
    ScalarTestData<T> data(std::move(values));
    for (size_t row = 0; row < rows; row += 7) {
        data.validity.reset(row);
    }
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    const ScalarTestInput<T> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = rows});
    const auto v3 = SerializeV3(*artifact);
    const auto v1v2 = SerializeV1V2(*artifact);

    // 16 bitsets and int8 ordinals, against 8 or 16 B pairs plus a 4 B
    // row -> position map before the conversion. Mmap loads keep only
    // validity on the heap.
    auto storage =
        OpenV3Storage<SortedIndexLoader, T>(backend, v3, {.row_count = rows});
    const auto usage = storage->CellByteSize();
    constexpr int64_t layout_bytes = rows * unique / 8 + rows + 4096;
    if (mmap) {
        EXPECT_LE(usage.memory_bytes, int64_t{rows / 8 + 1024});
        EXPECT_GE(usage.file_bytes, int64_t{rows * unique / 8 + rows});
        EXPECT_LE(usage.file_bytes, layout_bytes);
    } else {
        EXPECT_LE(usage.memory_bytes, layout_bytes + int64_t{rows / 8});
        EXPECT_EQ(usage.file_bytes, 0);
    }

    const auto expect = [&](auto&& keep) {
        TargetBitmap bits(rows, false);
        for (size_t row = 0; row < rows; ++row) {
            if (data.validity[row] && keep(data.values[row])) {
                bits.set(row);
            }
        }
        return bits;
    };
    std::vector<IIndexReaderBasePtr> readers;
    readers.push_back(OpenV3(backend, v3, {.row_count = rows}));
    readers.push_back(OpenV1V2(backend, v1v2, {.row_count = rows}));
    for (size_t i = 0; i < readers.size(); ++i) {
        SCOPED_TRACE(i == 0 ? "packed" : "legacy");
        const auto* got =
            dynamic_cast<const IScalarPredicateReader<T>*>(readers[i].get());
        const auto* got_values =
            dynamic_cast<const IScalarValueReader<T>*>(readers[i].get());
        ASSERT_NE(got, nullptr);
        ASSERT_NE(got_values, nullptr);
        for (const auto& probe : Probes<T>(unique)) {
            ExpectSameBits(expect([&](T v) { return v == probe; }),
                           got->In(1, &probe),
                           "In");
            ExpectSameBits(expect([&](T v) { return v < probe; }),
                           got->Range(probe, CompareOp::LessThan),
                           "Range");
        }
        for (size_t row = 0; row < rows; ++row) {
            const auto value = got_values->Lookup(static_cast<int64_t>(row));
            if (!data.validity[row]) {
                EXPECT_FALSE(value.has_value()) << row;
            } else {
                ASSERT_TRUE(value.has_value()) << row;
                EXPECT_EQ(*value, data.values[row]) << row;
            }
        }
    }
}

TEST(SortedLayoutTest, LoaderConvertsHeapLoads) {
    ExpectLoaderConverts<int64_t>("SortedInt64", false);
    ExpectLoaderConverts<double>("SortedDouble", false);
    ExpectLoaderConverts<int8_t>("SortedInt8", false);
}

TEST(SortedLayoutTest, LoaderConvertsMmapLoads) {
    ExpectLoaderConverts<int64_t>("SortedInt64Mmap", true);
    ExpectLoaderConverts<double>("SortedDoubleMmap", true);
    ExpectLoaderConverts<int8_t>("SortedInt8Mmap", true);
}

// A region from the caller's allocator holds the whole layout, and queries
// read it in place.
TEST(SortedLayoutTest, BuildsIntoCallerRegion) {
    constexpr size_t rows = 1000;
    std::mt19937_64 rng(5);
    const auto pairs = MakePairs<int64_t>({rows, 40, 0.1, 0.0, 0.0}, rng);
    for (const size_t max_bitset_values : {size_t{0}, size_t{256}}) {
        SCOPED_TRACE(max_bitset_values);
        size_t requested = 0;
        typename SortedLayout<int64_t>::BuildOptions options;
        options.max_bitset_values = max_bitset_values;
        options.allocate = [&requested](size_t bytes) {
            requested = bytes;
            auto block = std::make_shared<std::vector<uint64_t>>(
                (bytes + 7) / 8, uint64_t{0});
            return SortedRegion{
                reinterpret_cast<uint8_t*>(block->data()), bytes, block, true};
        };
        const auto built = SortedLayout<int64_t>::Build(
            pairs.data(), pairs.size(), rows, options);
        EXPECT_GT(requested, 0u);
        EXPECT_EQ(built.layout->MemoryUsage(), 0);
        EXPECT_EQ(built.layout->FileUsage(), static_cast<int64_t>(requested));
        typename SortedIndexStorage<int64_t>::OpenArgs args;
        args.storage.layout = built.layout;
        args.state.valid_bitset =
            std::make_shared<TargetBitmap>(built.validity.clone());
        args.state.total_num_rows = rows;
        const SortedIndexReader<int64_t> reader(std::move(args));
        const BruteForceReader<int64_t> expected(pairs, rows, true);
        ExpectEquivalent<int64_t>(
            expected, reader, Probes<int64_t>(40), rows, true, rng);
    }
}

// Values "k000".."k{unique-1}"; every seventh row is null.
ScalarTestData<std::string_view>
MakeStringData(size_t rows, int64_t unique, uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<int64_t> pick(0, unique - 1);
    std::vector<std::string> values(rows);
    for (auto& value : values) {
        value = fmt::format("k{:03}", pick(rng));
    }
    ScalarTestData<std::string_view> data(std::move(values));
    for (size_t row = 0; row < rows; row += 7) {
        data.validity.reset(row);
    }
    return data;
}

// String loads build the same layout as numeric ones: packed and legacy
// formats, heap and mmap, in bitset and list mode, answer queries as a
// brute-force filter does and read every row back.
TEST(SortedLayoutTest, LoaderConvertsStrings) {
    constexpr size_t rows = 3000;
    for (const int64_t unique : {int64_t{16}, int64_t{500}}) {
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(fmt::format("unique={} mmap={}", unique, mmap));
            auto data = MakeStringData(rows, unique, 13);
            const auto& backend = ScalarReaderBackends().Get<std::string_view>(
                mmap ? "SortedVarcharMmap" : "SortedVarchar");
            const ScalarTestInput<std::string_view> input(data);
            auto artifact = backend.Build(input.View(), {.row_count = rows});
            const auto v3 = SerializeV3(*artifact);
            const auto v1v2 = SerializeV1V2(*artifact);

            auto storage = OpenV3Storage<SortedIndexLoader, std::string_view>(
                backend, v3, {.row_count = rows});
            const auto usage = storage->CellByteSize();
            if (mmap) {
                EXPECT_LE(usage.memory_bytes, int64_t{rows / 8 + 1024});
                EXPECT_GT(usage.file_bytes, 0);
            } else {
                EXPECT_EQ(usage.file_bytes, 0);
            }

            std::vector<IIndexReaderBasePtr> readers;
            readers.push_back(OpenV3(backend, v3, {.row_count = rows}));
            readers.push_back(OpenV1V2(backend, v1v2, {.row_count = rows}));
            for (size_t i = 0; i < readers.size(); ++i) {
                SCOPED_TRACE(i == 0 ? "packed" : "legacy");
                const auto* got = dynamic_cast<
                    const IScalarPredicateReader<std::string_view>*>(
                    readers[i].get());
                const auto* got_values =
                    dynamic_cast<const IScalarValueReader<std::string_view>*>(
                        readers[i].get());
                ASSERT_NE(got, nullptr);
                ASSERT_NE(got_values, nullptr);
                const auto expect = [&](auto&& keep) {
                    TargetBitmap bits(rows, false);
                    for (size_t row = 0; row < rows; ++row) {
                        if (data.validity[row] &&
                            keep(std::string_view(data.values[row]))) {
                            bits.set(row);
                        }
                    }
                    return bits;
                };
                for (const int64_t k : {int64_t{0}, unique / 3, unique - 1}) {
                    const auto key = fmt::format("k{:03}", k);
                    const std::string_view probe(key);
                    ExpectSameBits(
                        expect([&](std::string_view v) { return v == probe; }),
                        got->In(1, &probe),
                        "In");
                    ExpectSameBits(
                        expect([&](std::string_view v) { return v != probe; }),
                        got->NotIn(1, &probe),
                        "NotIn");
                    ExpectSameBits(
                        expect([&](std::string_view v) { return v < probe; }),
                        got->Range(probe, CompareOp::LessThan),
                        "Range");
                }
                for (size_t row = 0; row < rows; ++row) {
                    const auto value =
                        got_values->Lookup(static_cast<int64_t>(row));
                    if (!data.validity[row]) {
                        EXPECT_FALSE(value.has_value()) << row;
                    } else {
                        ASSERT_TRUE(value.has_value()) << row;
                        EXPECT_EQ(*value, data.values[row]) << row;
                    }
                }
            }
        }
    }
}

template <typename Layout>
void
ExpectSameLayout(const Layout& expected, const Layout& got, size_t rows) {
    ASSERT_EQ(got.UniqueCount(), expected.UniqueCount());
    ASSERT_EQ(got.IsBitsetMode(), expected.IsBitsetMode());
    ASSERT_EQ(got.HasOrdinals(), expected.HasOrdinals());
    for (size_t o = 0; o < expected.UniqueCount(); ++o) {
        ASSERT_EQ(got.KeyAt(o), expected.KeyAt(o)) << o;
        ASSERT_EQ(got.Rows(o, o + 1), expected.Rows(o, o + 1)) << o;
    }
    if (expected.HasOrdinals()) {
        for (size_t row = 0; row < rows; ++row) {
            ASSERT_EQ(got.OrdinalAt(row), expected.OrdinalAt(row)) << row;
        }
    }
}

// Payloads arrive in pieces of any size, splitting records, lengths and
// strings anywhere; the layout does not depend on where.
TEST(SortedLayoutTest, StreamsPayloadInAnyPieces) {
    constexpr size_t rows = 500;
    const auto pieces =
        [](auto& stream, const std::vector<uint8_t>& payload, size_t piece) {
            for (size_t at = 0; at < payload.size(); at += piece) {
                stream.Consume(payload.data() + at,
                               std::min(piece, payload.size() - at));
            }
            return stream.Finish();
        };
    {
        auto data = MakeStringData(rows, 40, 17);
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
        const ScalarTestInput<std::string_view> input(data);
        const auto v3 =
            SerializeV3(*backend.Build(input.View(), {.row_count = rows}));
        const auto& payload =
            v3.entries.at(std::string(sort_format::kIndexData));
        SortedStringStream whole(rows, {}, payload.size());
        const auto expected = pieces(whole, payload, payload.size());
        for (const size_t piece : {size_t{1}, size_t{3}, size_t{7}}) {
            SCOPED_TRACE(piece);
            SortedStringStream stream(rows, {}, payload.size());
            const auto got = pieces(stream, payload, piece);
            ExpectSameLayout(*expected.layout, *got.layout, rows);
            EXPECT_EQ(got.validity.count(), expected.validity.count());
        }
        SortedStringStream truncated(rows, {}, payload.size());
        truncated.Consume(payload.data(), payload.size() - 1);
        EXPECT_THROW(truncated.Finish(), std::runtime_error);
    }
    {
        std::mt19937_64 rng(19);
        const auto pairs = MakePairs<double>({rows, 30, 0.1, 0.0, 0.0}, rng);
        std::vector<uint8_t> payload(pairs.size() * sizeof(pairs[0]));
        std::memcpy(payload.data(), pairs.data(), payload.size());
        SortedPairStream<double> whole(rows, {}, payload.size());
        const auto expected = pieces(whole, payload, payload.size());
        for (const size_t piece : {size_t{1}, size_t{5}, size_t{24}}) {
            SCOPED_TRACE(piece);
            SortedPairStream<double> stream(rows, {}, payload.size());
            const auto got = pieces(stream, payload, piece);
            ExpectSameLayout(*expected.layout, *got.layout, rows);
        }
        SortedPairStream<double> truncated(rows, {}, payload.size());
        truncated.Consume(payload.data(), payload.size() - 1);
        EXPECT_THROW(truncated.Finish(), std::runtime_error);
    }
}

TEST(SortedLayoutTest, RejectsMalformedStrings) {
    using Layout = SortedLayout<std::string_view>;
    EXPECT_THROW(Layout::Build({"b", "a"}, {{0}, {1}}, 2, {}),
                 std::runtime_error);
    EXPECT_THROW(Layout::Build({"a", "a"}, {{0}, {1}}, 2, {}),
                 std::runtime_error);
    EXPECT_THROW(Layout::Build({"a"}, {{2}}, 2, {}), std::runtime_error);
    EXPECT_THROW(Layout::Build({"a", "b"}, {{0}, {0}}, 2, {}),
                 std::runtime_error);
    const auto built = Layout::Build({"", "a", "ab"}, {{2}, {}, {0}}, 3, {});
    EXPECT_EQ(built.layout->UniqueCount(), 3u);
    EXPECT_EQ(built.layout->KeyAt(0), "");
    EXPECT_EQ(built.layout->KeyAt(2), "ab");
    EXPECT_EQ(built.layout->OrdinalAt(0), 2u);
    EXPECT_EQ(built.layout->OrdinalAt(2), 0u);
    EXPECT_FALSE(built.validity[1]);
}

// NOT IN over most keys works from the keys left out; NaN rows hold no key
// and must still match.
TEST(SortedLayoutTest, NotInOverMostKeysKeepsNaNRows) {
    const float nan = std::numeric_limits<float>::quiet_NaN();
    const std::vector<IndexStructure<float>> pairs{
        {-3.0F, 0}, {0.0F, 1}, {nan, 4}, {1.5F, 2}, {2.5F, 3}};
    for (const size_t max_bitset_values : {size_t{0}, size_t{128}}) {
        SCOPED_TRACE(max_bitset_values);
        const auto reader =
            MakeLayoutReader<float>(pairs, 5, true, max_bitset_values);
        const float probes[] = {-3.0F, 0.0F, 1.5F};
        const auto got = reader->NotIn(3, probes);
        TargetBitmap expected(5, false);
        expected.set(3);
        expected.set(4);
        ExpectSameBits(expected, got, "NotIn");
    }
}

// Load estimates rely on SortedLayoutBytesBound covering every region.
TEST(SortedLayoutTest, RegionFitsLoadBound) {
    constexpr size_t rows = 4096;
    std::mt19937_64 rng(23);
    for (const size_t unique :
         {size_t{1}, size_t{16}, size_t{128}, size_t{129}, size_t{4000}}) {
        SCOPED_TRACE(unique);
        const auto pairs =
            MakePairs<double>({rows, unique, 0.1, 0.0, 0.0}, rng);
        const auto built =
            SortedLayout<double>::Build(pairs.data(), pairs.size(), rows, {});
        EXPECT_LE(static_cast<uint64_t>(built.layout->MemoryUsage()),
                  SortedLayoutBytesBound(rows, pairs.size(), 0));
    }
    std::vector<std::string> values;
    std::vector<SortedStringPostingList> postings;
    size_t key_bytes = 0;
    for (size_t i = 0; i < 300; ++i) {
        values.push_back(fmt::format("value-{:05}", i));
        key_bytes += values.back().size();
        postings.push_back({static_cast<uint32_t>(i)});
    }
    const auto built =
        SortedLayout<std::string_view>::Build(values, postings, rows, {});
    EXPECT_LE(static_cast<uint64_t>(built.layout->MemoryUsage()),
              SortedLayoutBytesBound(rows, values.size(), key_bytes));
}

// A key block of a blocked artifact keeps the stored pair order, so entry e
// is posting position e, even where NaN broke the writer's sort. Every
// entry reads back its stored value; ranges of entries mark their rows.
TEST(SortedLayoutTest, KeyBlockKeepsStoredEntries) {
    constexpr size_t rows = 64;
    const double nan = std::numeric_limits<double>::quiet_NaN();
    // As std::sort may leave pairs with NaN: unordered around the NaNs.
    const std::vector<IndexStructure<double>> pairs = {{1.0, 7},
                                                       {1.0, 3},
                                                       {nan, 9},
                                                       {0.5, 1},
                                                       {2.0, 4},
                                                       {nan, 2},
                                                       {nan, 5},
                                                       {3.0, 8},
                                                       {3.0, 6},
                                                       {-0.0, 0},
                                                       {0.0, 10}};
    SortedLayout<double>::BuildOptions options;
    options.max_bitset_values = 0;
    options.one_value_per_coordinate = false;
    options.keep_order = true;
    options.track_validity = false;
    SortedPairStream<double> stream(
        rows, options, pairs.size() * sizeof(pairs[0]));
    stream.Consume(reinterpret_cast<const uint8_t*>(pairs.data()),
                   pairs.size() * sizeof(pairs[0]));
    auto built = stream.Finish();
    EXPECT_TRUE(built.validity.empty());
    sorted_reader_detail::SortedKeyBlock<double> block(built.layout);
    ASSERT_EQ(block.EntryCount(), pairs.size());
    for (size_t e = 0; e < pairs.size(); ++e) {
        SCOPED_TRACE(e);
        const auto value = block.ValueAt(e);
        EXPECT_EQ(std::memcmp(&value, &pairs[e].a_, sizeof(value)), 0);
        TargetBitmap bits(rows, false);
        block.MarkRange(bits, e, e + 1, true);
        EXPECT_EQ(bits.count(), 1);
        EXPECT_TRUE(bits[pairs[e].idx_]);
    }
    EXPECT_FALSE(block.Contain(nan));
}

// Key block layouts stay within the bound LoadBlocks charges for them.
TEST(SortedLayoutTest, KeyBlockFitsLoadBound) {
    constexpr size_t rows = 4096;
    std::mt19937_64 rng(29);
    SortedLayout<int64_t>::BuildOptions options;
    options.max_bitset_values = 0;
    options.one_value_per_coordinate = false;
    options.keep_order = true;
    options.track_validity = false;
    for (const size_t unique : {size_t{1}, size_t{16}, size_t{4000}}) {
        SCOPED_TRACE(unique);
        const auto pairs =
            MakePairs<int64_t>({rows, unique, 0.0, 0.0, 0.0}, rng);
        const auto bytes = pairs.size() * sizeof(pairs[0]);
        const auto built = SortedLayout<int64_t>::Build(
            pairs.data(), pairs.size(), rows, options);
        EXPECT_LE(static_cast<uint64_t>(built.layout->MemoryUsage()),
                  SortedKeyBlockBytesBound<int64_t>(pairs.size(), bytes));
    }
}

}  // namespace
}  // namespace milvus::index::test
