// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <algorithm>
#include <type_traits>
#include "avocet/extension/posting.h"

using namespace avocet::extension;
static_assert(std::is_nothrow_move_constructible_v<PostingCursor>);

TEST(AvocetPostingExtension, WholeAndSeparatelyLoadedGroups) {
    std::vector<uint32_t> documents(9000);
    for (size_t i = 0; i < documents.size(); ++i) documents[i] = i * 3;
    documents.back() = UINT32_MAX;
    const std::vector<uint64_t> positions((documents.size() + 255) / 256, 1);
    for (const bool positioned : {false, true}) {
        const auto bytes = EncodePostingList(
            documents,
            positioned ? std::optional<std::span<const uint64_t>>(positions)
                       : std::nullopt);
        const auto position_bytes =
            positioned ? std::optional<uint64_t>(positions.size())
                       : std::nullopt;
        const auto info =
            InspectPostingList(bytes, documents.size(), positioned);
        EXPECT_EQ(info.bytes, bytes.size());
        EXPECT_EQ(info.min_docid, documents.front());
        EXPECT_EQ(info.max_docid, documents.back());
        EXPECT_EQ(info.position_bytes, position_bytes);
        const PostingListLayout layout{
            std::span(bytes).first(
                PostingListHeaderSize(documents.size(), positioned)),
            bytes.size(),
            documents.size(),
            documents.back(),
            position_bytes};
        ASSERT_EQ(layout.GroupCount(), 2);
        std::vector<uint32_t> decoded;
        decoded.reserve(documents.size());
        for (size_t i = 0; i < layout.GroupCount(); ++i) {
            const auto group = layout.Group(i);
            const auto input =
                std::span(bytes).subspan(group.offset, group.length);
            // A backend may read only this range; the cursor borrows its owner.
            const std::vector<uint8_t> owned_group(input.begin(), input.end());
            auto cursor = PostingCursor::FromGroup(
                owned_group, group, layout.GroupPositions(i));
            while (true) {
                const auto batch = cursor.NextBatch();
                if (batch.empty())
                    break;
                decoded.insert(decoded.end(), batch.begin(), batch.end());
            }
            EXPECT_FALSE(cursor.Next());
            EXPECT_EQ(cursor.Seek(0), nullptr);
        }
        EXPECT_EQ(decoded, documents);
        PostingCursor cursor(
            bytes, documents.size(), documents.back(), position_bytes);
        const auto batch = cursor.SeekBatch(25000);
        ASSERT_FALSE(batch.empty());
        EXPECT_EQ(batch.front(),
                  *std::lower_bound(documents.begin(), documents.end(), 25000));
        ASSERT_NE(cursor.Seek(UINT32_MAX), nullptr);
        EXPECT_EQ(*cursor.Seek(UINT32_MAX), UINT32_MAX);
        EXPECT_FALSE(cursor.Next());
    }
}
