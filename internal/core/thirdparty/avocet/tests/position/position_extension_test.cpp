// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include <type_traits>
#include "avocet/extension/position.h"
#include "avocet/extension/document_positions.h"
#include "avocet/extension/shared_positions.h"
#include "avocet/extension/posting.h"
#include "common/EasyAssert.h"

using namespace avocet::extension;
static_assert(std::is_nothrow_move_constructible_v<PositionCursor>);

TEST(AvocetPositionExtension, SeparatelyLoadedGroups) {
    std::vector<uint32_t> positions(10000);
    for (size_t i = 0; i < positions.size(); ++i) positions[i] = i / 2;
    positions.back() = UINT32_MAX;
    const auto bytes = EncodePositionList(positions);
    const PositionListLayout layout{
        std::span(bytes).first(PositionListHeaderSize(positions.size())),
        bytes.size(),
        positions.size(),
        positions.back()};
    ASSERT_EQ(layout.GroupCount(), 2);
    std::vector<uint32_t> decoded;
    decoded.reserve(positions.size());
    for (uint64_t i = 0; i < layout.GroupCount(); ++i) {
        const auto group = layout.Group(i);
        const auto input = std::span(bytes).subspan(group.offset, group.length);
        const std::vector<uint8_t> owned(input.begin(), input.end());
        auto cursor = PositionCursor::FromGroup(owned, group);
        while (const auto value = cursor.Next()) decoded.push_back(*value);
        EXPECT_EQ(cursor.Seek(0), nullptr);
    }
    EXPECT_EQ(decoded, positions);
    PositionCursor cursor(bytes, positions.size(), positions.back());
    ASSERT_NE(cursor.Seek(UINT32_MAX), nullptr);
    EXPECT_EQ(*cursor.Seek(UINT32_MAX), UINT32_MAX);
    EXPECT_FALSE(cursor.Next());
}

TEST(AvocetPositionExtension, PostingOrdinalsSelectDocumentLists) {
    const std::array<uint32_t, 3> documents{2, 8, 17};
    const std::array<std::vector<uint32_t>, 3> positions{
        {{0, 0, 9}, {5}, {1, 4, UINT32_MAX}}};
    std::vector<uint8_t> position_bytes;
    std::array<ByteRange, 3> ranges;
    for (size_t i = 0; i < positions.size(); ++i) {
        const auto encoded = EncodePositionList(positions[i]);
        ranges[i] = {position_bytes.size(), encoded.size()};
        position_bytes.insert(
            position_bytes.end(), encoded.begin(), encoded.end());
    }
    const std::array<uint64_t, 1> lengths{position_bytes.size()};
    const auto posting =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    PostingCursor cursor(
        posting, documents.size(), documents.back(), position_bytes.size());
    while (const auto document = cursor.Next()) {
        ASSERT_TRUE(cursor.Ordinal());
        const auto ordinal = *cursor.Ordinal();
        EXPECT_EQ(*document, documents[ordinal]);
        const auto group = cursor.CurrentPositionGroup();
        ASSERT_TRUE(group);
        EXPECT_EQ(group->offset, 0);
        EXPECT_EQ(group->length, position_bytes.size());
        const auto range = ranges[ordinal];
        PositionCursor position{
            std::span(position_bytes).subspan(range.offset, range.length),
            positions[ordinal].size(),
            positions[ordinal].back()};
        for (const auto expected : positions[ordinal])
            EXPECT_EQ(position.Next(), expected);
        EXPECT_FALSE(position.Next());
    }
}

namespace {
struct IndependentReader {
    uint64_t count = 3;
    bool fail = false;
    template <class Read>
    uint64_t
    ReadDocument(size_t ordinal,
                 Read&&,
                 std::span<uint32_t, 256> out,
                 milvus::OpContext*) {
        if (fail)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "decoder failed");
        EXPECT_EQ(ordinal, 7);
        out[0] = 1;
        out[1] = 1;
        out[2] = UINT32_MAX;
        return count;
    }
};
}  // namespace

TEST(AvocetPositionExtension, IndependentReaderProducesOwnedPositions) {
    std::optional<PositionCursor> cursor;
    {
        IndependentReader reader;
        cursor.emplace(
            reader, 7, [] {}, nullptr);
    }
    EXPECT_EQ(cursor->Count(), 3);
    EXPECT_EQ(cursor->Next(), 1);
    EXPECT_EQ(cursor->Next(), 1);
    auto moved = std::move(*cursor);
    cursor.reset();
    EXPECT_EQ(moved.Next(), UINT32_MAX);
    EXPECT_FALSE(moved.Next());
    for (const uint64_t count : {uint64_t{0}, uint64_t{257}, UINT64_MAX}) {
        IndependentReader reader{count};
        try {
            PositionCursor invalid(
                reader, 7, [] {}, nullptr);
            FAIL() << "invalid decoder count accepted";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), milvus::UnexpectedError);
        }
    }
    IndependentReader failing{3, true};
    try {
        PositionCursor invalid(
            failing, 7, [] {}, nullptr);
        FAIL() << "decoder failure ignored";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::FileReadFailed);
    }
}

TEST(AvocetPositionExtension, ProductionDocumentGroupsFollowPostingBlocks) {
    constexpr size_t documents = 300;
    std::vector<uint32_t> ids(documents);
    std::vector<std::vector<uint32_t>> positions(documents);
    std::vector<std::span<const uint32_t>> spans;
    spans.reserve(documents);
    for (size_t i = 0; i < documents; ++i) {
        ids[i] = 2 * i + 1;
        positions[i].resize(i % 3 == 0 ? 1 : i % 3 == 1 ? 2 : 300);
        for (size_t j = 0; j < positions[i].size(); ++j)
            positions[i][j] = i + j / 2;
        positions[i].back() = UINT32_MAX;
        spans.emplace_back(positions[i]);
    }
    std::vector<uint8_t> encoded_positions;
    std::vector<uint64_t> lengths;
    for (size_t begin = 0; begin < documents; begin += 256) {
        const auto group = EncodeDocumentPositionGroup(std::span(spans).subspan(
            begin, std::min(size_t{256}, documents - begin)));
        lengths.push_back(group.size());
        encoded_positions.insert(
            encoded_positions.end(), group.begin(), group.end());
    }
    const auto encoded_posting =
        EncodePostingList(ids, std::span<const uint64_t>(lengths));
    PostingCursor posting(
        encoded_posting, documents, ids.back(), encoded_positions.size());
    size_t visited = 0;
    while (const auto id = posting.Next()) {
        ASSERT_TRUE(posting.Ordinal());
        const auto ordinal = *posting.Ordinal();
        ASSERT_LT(ordinal, documents);
        EXPECT_EQ(*id, ids[ordinal]);
        const auto range = posting.CurrentPositionGroup();
        ASSERT_TRUE(range);
        const auto bytes =
            std::span(encoded_positions).subspan(range->offset, range->length);
        const auto count =
            std::min(size_t{256}, documents - ordinal / 256 * 256);
        EXPECT_EQ(DocumentPositionGroupSize(bytes, count), bytes.size());
        const auto header_size =
            DocumentPositionHeaderSizeFromPrefix(bytes.first(5), count);
        const std::vector<uint8_t> header(bytes.begin(),
                                          bytes.begin() + header_size);
        const DocumentPositionGroupView layout(header, bytes.size(), count);
        const auto document = layout.Document(ordinal % 256);
        EXPECT_EQ(document.count, positions[ordinal].size());
        EXPECT_EQ(document.last, positions[ordinal].back());
        if (document.count == 1) {
            EXPECT_EQ(document.list.length, 0);
            EXPECT_EQ(document.last, positions[ordinal][0]);
        } else {
            const auto body =
                bytes.subspan(document.list.offset, document.list.length);
            const std::vector<uint8_t> loaded(body.begin(), body.end());
            PositionCursor cursor(loaded,
                                  document.count,
                                  document.last,
                                  nullptr,
                                  document.encoding);
            for (const auto expected : positions[ordinal])
                EXPECT_EQ(cursor.Next(), expected);
            EXPECT_FALSE(cursor.Next());
        }
        ++visited;
    }
    EXPECT_EQ(visited, documents);
}

TEST(AvocetPositionExtension, SharedGroupsReadOnlyPlannedBlocks) {
    std::array<std::vector<uint32_t>, 3> rows;
    rows[0].resize(129);
    rows[1].resize(256);
    rows[2] = {UINT32_MAX};
    for (size_t d = 0; d < 2; ++d)
        for (size_t i = 0; i < rows[d].size(); ++i) rows[d][i] = i / 2;
    const std::array<std::span<const uint32_t>, 3> inputs{
        rows[0], rows[1], rows[2]};
    const auto bytes = EncodeSharedPositionGroup(inputs);
    const auto header_size =
        SharedPositionHeaderSize(std::span(bytes).first(5), rows.size());
    const std::vector<uint8_t> header(bytes.begin(),
                                      bytes.begin() + header_size);
    std::optional<PositionCursor> escaped;
    size_t reads = 0;
    {
        SharedPositionReader reader(header, bytes.size(), rows.size());
        for (size_t ordinal = 0; ordinal < rows.size(); ++ordinal) {
            EXPECT_EQ(reader.Count(ordinal), rows[ordinal].size());
            const auto plan = reader.RequiredBytes(ordinal, header_size);
            const auto range =
                std::span(bytes).subspan(plan.offset, plan.length);
            const std::vector<uint8_t> loaded(range.begin(), range.end());
            auto read = [&](ByteRange block) -> std::span<const uint8_t> {
                EXPECT_GE(block.offset, plan.offset);
                EXPECT_LE(block.offset + block.length,
                          plan.offset + plan.length);
                ++reads;
                return std::span(loaded).subspan(block.offset - plan.offset,
                                                 block.length);
            };
            PositionCursor cursor(reader, ordinal, read);
            if (ordinal + 1 == rows.size()) {
                escaped.emplace(std::move(cursor));
            } else {
                for (auto expected : rows[ordinal])
                    EXPECT_EQ(cursor.Next(), expected);
                EXPECT_FALSE(cursor.Next());
            }
        }
    }
    EXPECT_GT(reads, 0);
    EXPECT_EQ(escaped->Next(), UINT32_MAX);
    EXPECT_FALSE(escaped->Next());

    const std::array<uint32_t, 3> zero_values{0, 0, 0};
    const std::array<std::span<const uint32_t>, 1> zero_input{zero_values};
    const auto zero_bytes = EncodeSharedPositionGroup(zero_input);
    SharedPositionReader zeros(zero_bytes, zero_bytes.size(), 1);
    EXPECT_EQ(zeros.RequiredBytes(0).length, 0);
    PositionCursor zero_cursor(
        zeros, 0, [](ByteRange) -> std::span<const uint8_t> {
            ADD_FAILURE() << "zero-width block requested I/O";
            return {};
        });
    for (size_t i = 0; i < zero_values.size(); ++i)
        EXPECT_EQ(zero_cursor.Next(), 0);
    EXPECT_FALSE(zero_cursor.Next());
}
