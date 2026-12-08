// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include "avocet/extension/fst_builder.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
using namespace avocet::extension;

namespace {
uint64_t
Value(size_t i) {
    return UINT64_MAX ^ (uint64_t(i) * 0x9e3779b97f4a7c15ULL);
}
std::string
Key(size_t i) {
    if (!i)
        return {};
    std::string key(4, '\0');
    for (size_t b = 0; b < 4; ++b) key[b] = i >> (8 * (3 - b));
    return key;
}
}  // namespace

TEST(AvocetFstBuilderExtension, MatchesVectorBytesWithReusedInputKeys) {
    for (size_t count : {size_t{0}, size_t{1}, size_t{12000}}) {
        std::vector<std::string> keys;
        keys.reserve(count);
        std::vector<FstMapEntry> entries;
        entries.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            keys.push_back(Key(i));
            entries.push_back({keys.back(), Value(i)});
        }
        const auto expected = BuildFstMap(entries);
        for (const std::string directory : {"", "/tmp"}) {
            BuildPayload payload(directory);
            const std::array<uint8_t, 3> prefix{9, 8, 7};
            payload.Append(prefix, nullptr);
            size_t next = 0;
            std::string scratch;
            const auto range =
                AppendFstMap(payload, [&]() -> std::optional<FstMapEntry> {
                    if (next == count)
                        return std::nullopt;
                    scratch = Key(next);
                    return FstMapEntry{scratch, Value(next++)};
                });
            EXPECT_EQ(next, count);
            EXPECT_EQ(range.offset, prefix.size());
            EXPECT_EQ(range.length, expected.size());
            if (count == 12000)
                EXPECT_GT(range.length, 64 * 1024);
            if (!directory.empty())
                EXPECT_LE(payload.MemoryUsage(), 64 * 1024);
            payload.Seal(nullptr);
            const auto bytes =
                payload.Bytes().subspan(range.offset, range.length);
            EXPECT_TRUE(std::equal(
                bytes.begin(), bytes.end(), expected.begin(), expected.end()));
            FstMapView map(bytes);
            EXPECT_EQ(map.TermCount(), count);
            auto cursor = map.Select();
            for (size_t i = 0; i < count; ++i) {
                EXPECT_EQ(map.Find(keys[i]), Value(i));
                const auto term = cursor.Next();
                ASSERT_TRUE(term);
                EXPECT_EQ(term->key, keys[i]);
                EXPECT_EQ(term->value, Value(i));
            }
            EXPECT_FALSE(cursor.Next());
        }
    }
}

TEST(AvocetFstBuilderExtension, FailedSourceCannotPublish) {
    for (const std::string directory : {"", "/tmp"}) {
        for (int failure = 0; failure < 4; ++failure) {
            BuildPayload payload(directory);
            folly::CancellationSource cancellation;
            milvus::OpContext context(cancellation.getToken());
            size_t calls = 0;
            try {
                AppendFstMap(
                    payload,
                    [&]() -> std::optional<FstMapEntry> {
                        if (calls++ == 0)
                            return FstMapEntry{"b", 9};
                        if (failure == 0)
                            return FstMapEntry{"b", 10};
                        if (failure == 1)
                            return FstMapEntry{"a", 10};
                        if (failure == 2)
                            throw milvus::SegcoreError(
                                milvus::FileReadFailed,
                                "injected FST source failure");
                        cancellation.requestCancellation();
                        return std::nullopt;
                    },
                    &context);
                FAIL() << "failed FST source accepted";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(),
                          failure == 2   ? milvus::FileReadFailed
                          : failure == 3 ? milvus::FollyCancel
                                         : milvus::UnexpectedError);
            }
            EXPECT_THROW(payload.Seal(nullptr), milvus::SegcoreError);
            EXPECT_THROW(payload.Bytes(), milvus::SegcoreError);
        }
        BuildPayload missing(directory);
        EXPECT_THROW(AppendFstMap(missing, {}), milvus::SegcoreError);
        EXPECT_THROW(missing.Seal(nullptr), milvus::SegcoreError);
    }
}

TEST(AvocetFstBuilderExtension,
     RejectsStateAndCancellationBeforeReadingSource) {
    BuildPayload sealed;
    const std::array<uint8_t, 1> original{7};
    sealed.Append(original, nullptr);
    sealed.Seal(nullptr);
    size_t reads = 0;
    auto source = [&]() -> std::optional<FstMapEntry> {
        ++reads;
        return std::nullopt;
    };
    EXPECT_THROW(AppendFstMap(sealed, source), milvus::SegcoreError);
    EXPECT_EQ(reads, 0);
    EXPECT_EQ(sealed.Bytes()[0], original[0]);
    BuildPayload cancelled;
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    EXPECT_THROW(AppendFstMap(cancelled, source, &context),
                 milvus::SegcoreError);
    EXPECT_EQ(reads, 0);
    EXPECT_THROW(cancelled.Seal(nullptr), milvus::SegcoreError);
}
