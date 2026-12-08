// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/query_dispatch.h"
#include <gtest/gtest.h>
#include <array>
#include <limits>

namespace {
using namespace avocet;
using namespace avocet::extension;
struct OrderReader {
    std::vector<int64_t> keys;
    uint64_t
    DocumentCount() const {
        return keys.size();
    }
    template <NumericKey Key>
    void
    Union(std::span<const Key> input,
          std::span<uint64_t> bitmap,
          milvus::OpContext*,
          std::pmr::memory_resource*) const {
        for (auto value : input)
            for (size_t i = 0; i < keys.size(); ++i)
                if (keys[i] == ToOrderKey(value))
                    bitmap[0] |= uint64_t{1} << i;
    }
    void
    UnionRange(const Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext*,
               std::pmr::memory_resource*) const {
        for (size_t i = 0; i < keys.size(); ++i)
            if ((!range.lower || keys[i] > range.lower->value ||
                 (keys[i] == range.lower->value && range.lower->inclusive)) &&
                (!range.upper || keys[i] < range.upper->value ||
                 (keys[i] == range.upper->value && range.upper->inclusive)))
                bitmap[0] |= uint64_t{1} << i;
    }
};
template <NumericKey Key>
void
CheckIn(NumericQueryExecutor& executor, size_t count, uint64_t expected) {
    const std::array<Key, 1> values{Key{1}};
    const Query<Key> query = In<Key>{values};
    std::array<uint64_t, 1> output{0};
    ExecuteInvertedQuery<Key>(
        executor, query, {output, count}, ResultMode::Overwrite);
    EXPECT_EQ(output[0], expected);
}
template <NumericKey Key>
uint64_t
DispatchResult(NumericQueryExecutor& executor,
               const Query<Key>& query,
               size_t count) {
    std::array<uint64_t, 1> output{0};
    ExecuteInvertedQuery<Key>(
        executor, query, {output, count}, ResultMode::Overwrite);
    return output[0];
}
TEST(QueryDispatch, IntegerBoundsKeepLiteralPrecision) {
    OrderReader reader{{-1, 0, 1, 2, INT64_MAX}};
    NumericQueryExecutor executor(NumericQuerySource::Bind(reader), nullptr);
    const NumericRange fractional{{{NumericValue{1.5}, true}},
                                  {{NumericValue{2.5}, false}}};
    EXPECT_EQ(DispatchResult<int64_t>(executor, fractional, 5), 8);
    const NumericRange beyond{{{NumericValue{UINT64_MAX}, true}}, {}};
    EXPECT_EQ(DispatchResult<int64_t>(executor, beyond, 5), 0);
    const Range<int64_t> typed{{{0, true}}, {{2, false}}};
    EXPECT_EQ(DispatchResult<int64_t>(executor, typed, 5), 6);
}
TEST(QueryDispatch, FloatBoundsKeepUnsignedPrecisionAndExcludeNan) {
    const double inf = std::numeric_limits<double>::infinity();
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const std::array<double, 9> values{-inf,
                                       -1,
                                       -0.0,
                                       1,
                                       1.5,
                                       9007199254740992.0,
                                       9007199254740994.0,
                                       inf,
                                       nan};
    OrderReader reader;
    reader.keys.reserve(values.size());
    for (auto value : values) reader.keys.push_back(ToOrderKey(value));
    NumericQueryExecutor executor(NumericQuerySource::Bind(reader), nullptr);
    CheckIn<double>(executor, 9, 8);
    const NumericRange lower{{{NumericValue{uint64_t{9007199254740993}}, true}},
                             {}};
    EXPECT_EQ(DispatchResult<double>(executor, lower, 9),
              (1u << 6) | (1u << 7));
    EXPECT_EQ(DispatchResult<double>(executor, NumericRange{}, 9), 255);
    const NumericRange invalid{{{NumericValue{nan}, true}}, {}};
    EXPECT_EQ(DispatchResult<double>(executor, invalid, 9), 0);
    const Range<double> typed{{{-0.0, true}}, {{1.5, false}}};
    EXPECT_EQ(DispatchResult<double>(executor, typed, 9), 12);
    EXPECT_EQ(ToOrderKey(-0.0), ToOrderKey(0.0));
}
template <NumericKey Key>
void
CheckTypedInput() {
    OrderReader reader{{ToOrderKey(Key{0}), ToOrderKey(Key{1})}};
    NumericQueryExecutor executor(NumericQuerySource::Bind(reader), nullptr);
    CheckIn<Key>(executor, 2, 2);
    const Range<Key> typed{{{Key{0}, true}}, {{Key{1}, false}}};
    EXPECT_EQ(DispatchResult<Key>(executor, typed, 2), 1);
}
TEST(QueryDispatch, AllLogicalKeyTypes) {
    CheckTypedInput<bool>();
    CheckTypedInput<int8_t>();
    CheckTypedInput<int16_t>();
    CheckTypedInput<int32_t>();
    CheckTypedInput<int64_t>();
    CheckTypedInput<float>();
    CheckTypedInput<double>();
}
}  // namespace
