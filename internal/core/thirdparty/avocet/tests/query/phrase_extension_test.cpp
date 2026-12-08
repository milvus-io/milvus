// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/phrase_matcher.h"
#include "avocet/extension/position.h"
#include <gtest/gtest.h>
#include <array>

namespace {
using namespace avocet::extension;
struct RawCursor {
    std::span<const uint32_t> positions;
    size_t next = 0;
    std::optional<uint32_t>
    Seek(uint32_t target) {
        while (next < positions.size() && positions[next] < target) ++next;
        return next == positions.size() ? std::nullopt
                                        : std::optional(positions[next]);
    }
};

TEST(PhraseExtension, SharedMatcherWithRawAndCompressedPositions) {
    const std::array<uint32_t, 4> left{0, 3, 3, UINT32_MAX};
    const std::array<uint32_t, 3> right{1, 6, UINT32_MAX};
    const auto left_bytes = EncodePositionList(left);
    const auto right_bytes = EncodePositionList(right);
    for (bool repeated : {false, true}) {
        const std::array<std::string_view, 2> terms{
            "first", repeated ? "first" : "second"};
        const auto other = repeated ? std::span<const uint32_t>(left)
                                    : std::span<const uint32_t>(right);
        const auto& other_bytes = repeated ? left_bytes : right_bytes;
        for (uint32_t gap : {0u, 1u, 2u, 4u, UINT32_MAX}) {
            const std::array<uint32_t, 2> offsets{0, gap};
            for (uint32_t slop : {0u, 1u, 3u}) {
                bool expected = false;
                for (auto a : left)
                    for (auto b : other) {
                        if (repeated && a == b)
                            continue;
                        const auto distance = int64_t(b) - a - gap;
                        expected |= distance >= -int64_t(slop) &&
                                    distance <= int64_t(slop);
                    }
                PhraseMatcher matcher(terms, offsets, slop, nullptr);
                // Reusing a plan must not retain the previous document's cursors.
                std::array<RawCursor, 2> raw{{{left}, {other}}};
                EXPECT_EQ(matcher.Matches(std::span(raw), nullptr), expected);
                std::array<PositionCursor, 2> compressed{
                    PositionCursor(left_bytes, left.size(), left.back()),
                    PositionCursor(other_bytes, other.size(), other.back())};
                EXPECT_EQ(matcher.Matches(std::span(compressed), nullptr),
                          expected);
            }
        }
    }
}

TEST(PhraseExtension, FailureDoesNotPoisonPlan) {
    const std::array<std::string_view, 2> terms{"a", "a"};
    const std::array<uint32_t, 2> offsets{0, 1}, positions{3, 4};
    PhraseMatcher matcher(terms, offsets, 0, nullptr);
    EXPECT_FALSE(
        matcher.HasRequiredOccurrences([](size_t) { return 1; }, nullptr));
    EXPECT_TRUE(
        matcher.HasRequiredOccurrences([](size_t) { return 2; }, nullptr));
    struct FailingCursor {
        std::optional<uint32_t>
        Seek(uint32_t) {
            throw milvus::SegcoreError(milvus::FileReadFailed, "injected read");
        }
    };
    std::array<FailingCursor, 2> failing;
    try {
        matcher.Matches(std::span(failing), nullptr);
        FAIL() << "expected read failure";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::FileReadFailed);
    }
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    std::array<RawCursor, 2> cancelled{{{positions}, {positions}}};
    try {
        matcher.Matches(std::span(cancelled), &context);
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::FollyCancel);
    }
    RawCursor raw{positions};
    ASSERT_TRUE(matcher.IsSingleCursorPair());
    EXPECT_TRUE(matcher.MatchesSingleCursor(raw, nullptr));
    EXPECT_THROW(
        PhraseMatcher(
            terms, offsets, 0, nullptr, std::pmr::null_memory_resource()),
        std::bad_alloc);
    const std::span<const uint32_t> empty;
    EXPECT_THROW(PhraseMatcher(terms, empty, 0, nullptr), milvus::SegcoreError);
}
}  // namespace
