// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include "avocet/extension/posting_builder.h"
#include "avocet/extension/position_builder.h"
#include "avocet/extension/position_group_builder.h"
#include "avocet/extension/document_positions.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"

using namespace avocet::extension;

TEST(AvocetBuildExtension, StreamsListsToHeapAndAnonymousFile) {
    constexpr uint64_t count = 100000;
    for (const std::string directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        const std::array<uint8_t, 3> prefix{1, 2, 3};
        payload.Append(prefix, nullptr);
        ByteRange posting, positions;
        std::array<uint32_t, 256> block;
        {
            PostingListEncoder encoder(payload, count, false);
            for (uint64_t begin = 0; begin < count; begin += block.size()) {
                const auto size =
                    std::min<uint64_t>(block.size(), count - begin);
                for (size_t i = 0; i < size; ++i)
                    block[i] = (begin + i) * 32771;
                encoder.AddBlock(std::span(block).first(size));
                if (!directory.empty())
                    EXPECT_LE(payload.MemoryUsage(), 64 * 1024);
            }
            posting = encoder.Finish();
        }
        {
            PositionListEncoder encoder(payload, count);
            for (uint64_t begin = 0; begin < count; begin += block.size()) {
                const auto size =
                    std::min<uint64_t>(block.size(), count - begin);
                for (size_t i = 0; i < size; ++i) block[i] = (begin + i) / 2;
                encoder.AddBlock(std::span(block).first(size));
                if (!directory.empty())
                    EXPECT_LE(payload.MemoryUsage(), 64 * 1024);
            }
            positions = encoder.Finish();
        }
        EXPECT_EQ(posting.offset, prefix.size());
        EXPECT_EQ(positions.offset, posting.offset + posting.length);
        EXPECT_GT(posting.length, 64 * 1024);
        const std::array<uint8_t, 3> patch{3, 2, 1};
        payload.Patch(0, patch, nullptr);
        std::array<uint8_t, 3> read{};
        payload.ReadAt(0, read, nullptr);
        EXPECT_EQ(read, patch);
        payload.Seal(nullptr);
        const auto bytes = payload.Bytes();
        BuildPayload owner(std::move(payload));
        EXPECT_EQ(owner.Bytes().data(), bytes.data());
        PostingCursor docs(bytes.subspan(posting.offset, posting.length),
                           count,
                           (count - 1) * 32771);
        PositionCursor offsets(
            bytes.subspan(positions.offset, positions.length),
            count,
            (count - 1) / 2);
        for (uint64_t i = 0; i < count; ++i) {
            EXPECT_EQ(docs.Next(), i * 32771);
            EXPECT_EQ(offsets.Next(), i / 2);
        }
        EXPECT_FALSE(docs.Next());
        EXPECT_FALSE(offsets.Next());
    }
}

TEST(AvocetBuildExtension, UnfinishedOrFailedEncoderCannotPublish) {
    for (const std::string directory : {"", "/tmp"}) {
        BuildPayload abandoned(directory);
        { PostingListEncoder encoder(abandoned, 256, false); }
        EXPECT_THROW(abandoned.Seal(nullptr), milvus::SegcoreError);
        EXPECT_THROW(abandoned.Bytes(), milvus::SegcoreError);

        BuildPayload invalid(directory);
        PositionListEncoder positions(invalid, 2);
        const std::array<uint32_t, 2> descending{2, 1};
        EXPECT_THROW(positions.AddBlock(descending), milvus::SegcoreError);
        EXPECT_THROW(invalid.Seal(nullptr), milvus::SegcoreError);

        BuildPayload cancelled(directory);
        PostingListEncoder docs(cancelled, 1, false);
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        source.requestCancellation();
        const std::array<uint32_t, 1> row{0};
        try {
            docs.AddBlock(row, std::nullopt, &context);
            FAIL() << "cancelled block was accepted";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::FollyCancel);
        }
        EXPECT_THROW(cancelled.Seal(nullptr), milvus::SegcoreError);
    }
}

TEST(AvocetBuildExtension, StreamsPositionGroupsIntoPositionedPostings) {
    const std::array<uint32_t, 3> documents{3, 17, 41};
    for (const std::string directory : {"", "/tmp"}) {
        for (bool singletons : {false, true}) {
            const std::array<uint64_t, 3> counts{
                1, singletons ? 1u : 3u, singletons ? 1u : 70000u};
            auto value = [](size_t doc, uint64_t ordinal) -> uint32_t {
                return doc + ordinal / 2 * 32771;
            };
            std::array<PositionDocumentSummary, 3> summaries;
            for (size_t i = 0; i < counts.size(); ++i)
                summaries[i] = {counts[i], value(i, counts[i] - 1)};
            std::array<uint64_t, 3> consumed{};
            BuildPayload positions(directory);
            const auto group = AppendDocumentPositionGroup(
                positions,
                summaries,
                [&](size_t doc, std::span<uint32_t> output) {
                    EXPECT_EQ(
                        output.size(),
                        std::min<uint64_t>(256, counts[doc] - consumed[doc]));
                    for (auto& position : output)
                        position = value(doc, consumed[doc]++);
                    return output.size();
                });
            EXPECT_EQ(consumed, counts);
            if (!directory.empty())
                EXPECT_LE(positions.MemoryUsage(), 64 * 1024);
            if (!singletons)
                EXPECT_GT(group.length, 64 * 1024);
            const std::array<uint64_t, 1> lengths{group.length};
            BuildPayload postings(directory);
            const auto posting = AppendPostingList(
                postings, documents, std::span<const uint64_t>(lengths));
            positions.Seal(nullptr);
            postings.Seal(nullptr);
            PostingCursor cursor(
                postings.Bytes().subspan(posting.offset, posting.length),
                documents.size(),
                documents.back(),
                group.length);
            size_t visited = 0;
            while (const auto docid = cursor.Next()) {
                ASSERT_TRUE(cursor.Ordinal());
                const auto ordinal = *cursor.Ordinal();
                ASSERT_LT(ordinal, counts.size());
                EXPECT_EQ(*docid, documents[ordinal]);
                const auto planned = cursor.CurrentPositionGroup();
                ASSERT_TRUE(planned);
                EXPECT_EQ(planned->length, group.length);
                const auto bytes = positions.Bytes().subspan(
                    group.offset + planned->offset, planned->length);
                const auto header =
                    DocumentPositionHeaderSize(bytes, documents.size());
                DocumentPositionGroupView layout(
                    bytes.first(header), bytes.size(), documents.size());
                const auto document = layout.Document(ordinal);
                EXPECT_EQ(document.count, counts[ordinal]);
                if (document.count == 1) {
                    EXPECT_EQ(document.last, value(ordinal, 0));
                } else {
                    PositionCursor list(bytes.subspan(document.list.offset,
                                                      document.list.length),
                                        document.count,
                                        document.last,
                                        nullptr,
                                        document.encoding);
                    for (uint64_t i = 0; i < counts[ordinal]; ++i)
                        EXPECT_EQ(list.Next(), value(ordinal, i));
                    EXPECT_FALSE(list.Next());
                }
                ++visited;
            }
            EXPECT_EQ(visited, documents.size());
        }
    }
}

TEST(AvocetBuildExtension, PositionSourceFailuresPreventPublication) {
    for (const std::string directory : {"", "/tmp"}) {
        for (int fault = 0; fault < 4; ++fault) {
            BuildPayload payload(directory);
            const std::array<PositionDocumentSummary, 1> summaries{{{2, 1}}};
            folly::CancellationSource cancellation;
            milvus::OpContext context(cancellation.getToken());
            try {
                AppendDocumentPositionGroup(
                    payload,
                    summaries,
                    [&](size_t, std::span<uint32_t> output) -> size_t {
                        if (fault == 0)
                            return output.size() - 1;
                        if (fault == 1)
                            throw milvus::SegcoreError(
                                milvus::FileReadFailed,
                                "injected position source failure");
                        output[0] = 0;
                        output[1] = fault == 2 ? 0 : 1;
                        if (fault == 3)
                            cancellation.requestCancellation();
                        return output.size();
                    },
                    &context);
                FAIL() << "invalid position source accepted";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(),
                          fault == 1   ? milvus::FileReadFailed
                          : fault == 3 ? milvus::FollyCancel
                                       : milvus::UnexpectedError);
            }
            EXPECT_THROW(payload.Seal(nullptr), milvus::SegcoreError);
            EXPECT_THROW(payload.Bytes(), milvus::SegcoreError);
        }
    }
}
