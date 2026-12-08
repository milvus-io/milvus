// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "engine/int64_query.h"
#include "query/numeric_query_source_impl.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <iostream>
#include <random>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "engine/built/int64_dictionary.h"

namespace {
using avocet::BitmapView;
using avocet::ResultMode;
using avocet::detail::Int64Dictionary;
using avocet::detail::Int64QueryExecutor;
using avocet::detail::KeyDocument;

// This reader is deliberately absent from the executor's concrete type list.
struct SingleValueReader {
    uint64_t
    DocumentCount() const noexcept {
        return 2;
    }
    template <avocet::NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext*,
          std::pmr::memory_resource*) const {
        if (std::find(keys.begin(), keys.end(), static_cast<Key>(5)) !=
            keys.end())
            bitmap[0] |= 2;
    }
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext*,
               std::pmr::memory_resource*) const {
        if ((!range.lower || range.lower->value < 5 ||
             (range.lower->value == 5 && range.lower->inclusive)) &&
            (!range.upper || range.upper->value > 5 ||
             (range.upper->value == 5 && range.upper->inclusive)))
            bitmap[0] |= 2;
    }
};

TEST(AvocetInt64QuerySource, BindsAnIndependentReader) {
    const SingleValueReader reader;
    Int64QueryExecutor query(avocet::detail::NumericQuerySource::Bind(reader),
                             nullptr);
    std::array<uint64_t, 1> bits{0};
    const std::array<int64_t, 1> integers{5};
    query.In<int64_t>(integers, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 2);
    const std::array<float, 1> floats{5};
    query.In<float>(floats, {bits, 2}, ResultMode::Intersect);
    EXPECT_EQ(bits[0], 2);
    query.Range({{}, {{5, false}}}, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 0);
    query.Range({{{5, true}}, {}}, {bits, 2}, ResultMode::Union);
    EXPECT_EQ(bits[0], 2);
}

bool
CheckReferenceQueries() {
    constexpr size_t count = 1009;
    std::mt19937_64 random(17);
    std::vector<KeyDocument> records;
    for (uint32_t document = 0; document < count; ++document) {
        if (document % 7 != 0) {
            records.push_back(
                {static_cast<int64_t>(random() % 2000), document});
            records.push_back(
                {static_cast<int64_t>(random() % 2000), document});
        }
    }

    const Int64Dictionary dictionary(records, count);
    Int64QueryExecutor executor(dictionary, nullptr);
    for (const size_t keys : {0, 1, 3, 10, 700}) {
        std::vector<int64_t> query;
        for (size_t i = 0; i < keys; ++i) {
            query.push_back(static_cast<int64_t>(random() % 2100));
        }
        for (const auto mode : {ResultMode::Overwrite,
                                ResultMode::Intersect,
                                ResultMode::Union}) {
            std::vector<uint64_t> output((count + 5 + 63) / 64, ~uint64_t{0});
            for (auto& word : output) {
                word = random();
            }
            const auto before = output;
            std::vector<bool> expected(count, false);
            for (const auto& record : records) {
                if (std::find(query.begin(), query.end(), record.key) !=
                    query.end()) {
                    expected[record.document] = true;
                }
            }

            executor.In(query, {output, count, 5}, mode);
            for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                bool wanted = (before[bit / 64] >> (bit % 64)) & 1;
                if (bit >= 5 && bit - 5 < count) {
                    wanted =
                        mode == ResultMode::Union
                            ? wanted || expected[bit - 5]
                            : expected[bit - 5] &&
                                  (mode == ResultMode::Overwrite || wanted);
                }
                if (static_cast<bool>((output[bit / 64] >> (bit % 64)) & 1) !=
                    wanted) {
                    std::cerr << "IN differs from row scan at bit " << bit
                              << '\n';
                    return false;
                }
            }
        }
    }
    return true;
}

bool
CheckLongPostings() {
    constexpr uint32_t count = 50003;
    std::vector<KeyDocument> records;
    records.reserve(count * 2);
    for (uint32_t document = 0; document < count; ++document) {
        records.push_back({1, document});
        if (document % 17 == 0) {
            records.push_back({2, document});
            records.push_back({2, document});
        }
    }

    const Int64Dictionary dictionary(std::move(records), count);
    Int64QueryExecutor executor(dictionary, nullptr);
    std::vector<uint64_t> output((count + 63) / 64, 0);
    for (const auto mode :
         {ResultMode::Overwrite, ResultMode::Intersect, ResultMode::Union}) {
        for (const int64_t key : {1, 2, 3}) {
            std::fill(output.begin(), output.end(), 0x5555555555555555);
            executor.In({&key, 1}, {output, count}, mode);
            for (uint32_t document = 0; document < count; ++document) {
                const bool match = key == 1 || (key == 2 && document % 17 == 0);
                const bool expected =
                    mode == ResultMode::Union
                        ? match || document % 2 == 0
                        : match && (mode == ResultMode::Overwrite ||
                                    document % 2 == 0);
                if (((output[document / 64] >> (document % 64)) & 1) !=
                    expected) {
                    std::cerr << "long posting query differs from reference\n";
                    return false;
                }
            }
        }
    }
    return true;
}

bool
CheckBorrowingAndCancellation() {
    const Int64Dictionary dictionary({{2, 0}, {5, 1}, {2, 2}}, 4);
    milvus::OpContext normal;
    folly::CancellationSource cancel;
    milvus::OpContext cancelled(cancel.getToken());
    Int64QueryExecutor first(dictionary, &normal);
    Int64QueryExecutor second(dictionary, &cancelled);
    std::array<int64_t, 2> values{2, 2};
    std::array<uint64_t, 1> output{0};
    first.In(values, {output, 4}, ResultMode::Overwrite);
    if (output[0] != 5) {
        return false;
    }

    values.fill(5);
    first.In(values, {output, 4}, ResultMode::Overwrite);
    if (output[0] != 2) {
        std::cerr << "query inputs were retained or copied between calls\n";
        return false;
    }

    cancel.requestCancellation();

    try {
        second.In(values, {output, 4}, ResultMode::Overwrite);
        std::cerr << "cancelled query returned success\n";
        return false;
    } catch (const milvus::SegcoreError& error) {
        if (error.get_error_code() != milvus::FollyCancel) {
            return false;
        }
    }
    first.In(values, {output, 4}, ResultMode::Overwrite);
    return output[0] == 2;
}

bool
CheckValidation() {
    const Int64Dictionary dictionary({}, 4);
    Int64QueryExecutor executor(dictionary, nullptr);
    std::array<uint64_t, 1> output{0};
    for (const auto count : {size_t{0}, size_t{3}, size_t{65}}) {
        try {
            executor.In({}, {output, count}, ResultMode::Intersect);
            std::cerr << "empty candidates bypassed bitmap validation\n";
            return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::UnexpectedError) {
                return false;
            }
        }
    }

    try {
        executor.In({}, {output, 4}, static_cast<ResultMode>(99));
        return false;
    } catch (const milvus::SegcoreError& error) {
        if (error.get_error_code() != milvus::UnexpectedError) {
            return false;
        }
    }

    const Int64Dictionary empty({}, 0);
    Int64QueryExecutor empty_executor(empty, nullptr);
    empty_executor.In({}, {{}, 0}, ResultMode::Overwrite);
    return true;
}
}  // namespace

TEST(AvocetInt64Query, Contracts) {
    bool passed = CheckReferenceQueries();
    passed = CheckBorrowingAndCancellation() && passed;
    passed = CheckValidation() && passed;
    passed = CheckLongPostings() && passed;
    ASSERT_TRUE((passed));
}
