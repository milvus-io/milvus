// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "avocet/extension/numeric_query.h"
#include "avocet/extension/bitmap_ops.h"
#include "avocet/extension/posting.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <array>
#include <algorithm>

namespace {
using namespace avocet::extension;
constexpr size_t documents = 70;
constexpr std::array<int64_t, 4> values{-7, 0, 4, 9};

template <bool Compressed>
struct Reader {
    std::array<std::array<uint32_t, 2>, 4> rows{
        {{0, 65}, {1, 66}, {2, 67}, {3, 68}}};
    std::array<std::vector<uint8_t>, 4> bytes;
    mutable size_t range_calls = 0;
    bool fail = false;
    Reader() {
        if constexpr (Compressed)
            for (size_t i = 0; i < rows.size(); ++i)
                bytes[i] = EncodePostingList(rows[i]);
    }
    uint64_t
    DocumentCount() const noexcept {
        return documents;
    }
    void
    Add(size_t i, std::span<uint64_t> bitmap) const {
        if (fail)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "injected reader failure");
        if constexpr (Compressed) {
            PostingCursor cursor(bytes[i], 2, rows[i].back());
            for (;;) {
                const auto batch = cursor.NextBatch();
                if (batch.empty())
                    break;
                UnionDocuments(batch, bitmap);
            }
        } else
            UnionDocuments(rows[i], bitmap);
    }
    template <avocet::NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext*,
          std::pmr::memory_resource*) const {
        for (const auto key : keys)
            for (size_t i = 0; i < values.size(); ++i)
                if (static_cast<long double>(key) == values[i])
                    Add(i, bitmap);
    }
    void
    UnionRange(const avocet::Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext*,
               std::pmr::memory_resource*) const {
        ++range_calls;
        for (size_t i = 0; i < values.size(); ++i) {
            const auto key = values[i];
            if ((!range.lower || key > range.lower->value ||
                 (key == range.lower->value && range.lower->inclusive)) &&
                (!range.upper || key < range.upper->value ||
                 (key == range.upper->value && range.upper->inclusive)))
                Add(i, bitmap);
        }
    }
};

template <bool Compressed>
void
Check() {
    Reader<Compressed> reader;
    NumericQueryExecutor query(NumericQuerySource::Bind(reader), nullptr);
    const std::array<int64_t, 4> keys{4, 9, 4, 999};
    for (auto mode : {avocet::ResultMode::Overwrite,
                      avocet::ResultMode::Union,
                      avocet::ResultMode::Intersect})
        for (size_t offset : {0, 13}) {
            std::array<uint64_t, 3> output;
            output.fill(0xaaaaaaaaaaaaaaaaULL);
            const auto before = output;
            query.In(keys, {output, documents, offset}, mode);
            for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                bool expected = (before[bit / 64] >> (bit % 64)) & 1;
                if (bit >= offset && bit < offset + documents) {
                    const auto doc = bit - offset;
                    const bool match =
                        doc == 2 || doc == 3 || doc == 67 || doc == 68;
                    if (mode == avocet::ResultMode::Overwrite)
                        expected = match;
                    else if (mode == avocet::ResultMode::Union)
                        expected |= match;
                    else
                        expected &= match;
                }
                EXPECT_EQ(bool((output[bit / 64] >> (bit % 64)) & 1), expected);
            }
        }
    std::array<uint64_t, 2> output{};
    query.Range({{{0, true}}, {{9, false}}},
                {output, documents},
                avocet::ResultMode::Overwrite);
    EXPECT_EQ(output[0], 6);
    EXPECT_EQ(output[1], 12);
    const auto calls = reader.range_calls;
    query.Range({{{9, true}}, {{0, true}}},
                {output, documents},
                avocet::ResultMode::Overwrite);
    EXPECT_EQ(output, (std::array<uint64_t, 2>{0, 0}));
    EXPECT_EQ(reader.range_calls, calls);
    const auto typed = [&]<class Key>(Key key, uint64_t low, uint64_t high) {
        const std::array<Key, 1> input{key};
        query.template In<Key>(
            input, {output, documents}, avocet::ResultMode::Overwrite);
        EXPECT_EQ(output[0], low);
        EXPECT_EQ(output[1], high);
    };
    typed(false, 2, 4);
    typed(true, 0, 0);
    typed(int8_t{4}, 4, 8);
    typed(int16_t{4}, 4, 8);
    typed(int32_t{4}, 4, 8);
    typed(int64_t{4}, 4, 8);
    typed(float{4}, 4, 8);
    typed(double{4}, 4, 8);
    // Corresponding signed/unsigned integer types may alias; input must survive output preparation.
    std::array<int64_t, 2> aliased{4, 9};
    query.In(
        std::span<const int64_t>(aliased),
        {std::span(reinterpret_cast<uint64_t*>(aliased.data()), aliased.size()),
         documents},
        avocet::ResultMode::Overwrite);
    EXPECT_EQ(aliased[0], 12);
    EXPECT_EQ(aliased[1], 24);
    reader.fail = true;
    try {
        query.In(keys, {output, documents}, avocet::ResultMode::Overwrite);
        FAIL();
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FileReadFailed);
    }
    try {
        query.In(keys, {output, documents + 1}, avocet::ResultMode::Overwrite);
        FAIL();
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::UnexpectedError);
    }
    NumericQueryExecutor bounded(NumericQuerySource::Bind(reader),
                                 nullptr,
                                 std::pmr::null_memory_resource());
    EXPECT_THROW(
        bounded.Range({}, {output, documents}, avocet::ResultMode::Overwrite),
        std::bad_alloc);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    NumericQueryExecutor cancelled(NumericQuerySource::Bind(reader), &context);
    try {
        cancelled.In(keys, {output, documents}, avocet::ResultMode::Overwrite);
        FAIL();
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FollyCancel);
    }
}
}  // namespace
TEST(AvocetNumericQueryExtension, SharedExecutorAcrossPostingReaders) {
    Check<false>();
    Check<true>();
}
