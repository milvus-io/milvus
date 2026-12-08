// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include "avocet/extension/fst_dictionary.h"
#include "avocet/extension/fst_dictionary_builder.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "avocet/extension/posting.h"

using namespace avocet::extension;

TEST(AvocetDictionaryExtension, FstMetadataSupportsIndependentPostings) {
    const std::array<std::string_view, 3> keys{
        "", std::string_view("a\0", 2), "z"};
    const std::array<std::vector<uint32_t>, 3> rows{{{7}, {2, 17, 43}, {3, 8}}};
    for (bool compressed : {false, true}) {
        for (bool positioned : {false, true}) {
            std::vector<uint8_t> postings;
            std::array<DictionaryTerm, 3> terms;
            for (size_t i = 0; i < rows.size(); ++i) {
                auto& term = terms[i];
                term = {keys[i],
                        {rows[i].size(),
                         postings.size(),
                         std::nullopt,
                         std::nullopt}};
                if (positioned)
                    term.metadata.position_file_pointer = i * 5;
                if (rows[i].size() == 1) {
                    term.metadata.singleton_docid = rows[i][0];
                } else if (compressed) {
                    const auto bytes = EncodePostingList(rows[i]);
                    postings.insert(postings.end(), bytes.begin(), bytes.end());
                } else {
                    // Independent fixture codec: little-endian uint32 docIDs.
                    for (auto row : rows[i])
                        for (unsigned byte = 0; byte < 4; ++byte)
                            postings.push_back(row >> (8 * byte));
                }
            }
            const DictionaryDomain domain{
                64,
                postings.size(),
                positioned ? std::optional<uint64_t>{50} : std::nullopt};
            const auto encoded = BuildFstDictionary(terms, domain);
            FstDictionaryView dictionary(
                encoded.bytes, encoded.metadata_bytes, terms.size(), domain);
            EXPECT_EQ(dictionary.TermCount(), terms.size());
            EXPECT_FALSE(dictionary.Find("absent"));
            for (size_t i = 0; i < keys.size(); ++i) {
                const auto metadata = dictionary.Find(keys[i]);
                ASSERT_TRUE(metadata);
                EXPECT_EQ(*metadata, terms[i].metadata);
                std::vector<uint32_t> decoded;
                decoded.reserve(metadata->document_frequency);
                if (metadata->singleton_docid) {
                    decoded.push_back(*metadata->singleton_docid);
                } else {
                    const auto bytes =
                        std::span(postings).subspan(metadata->doc_file_pointer);
                    if (compressed) {
                        const auto info = InspectPostingList(
                            bytes, metadata->document_frequency);
                        PostingCursor cursor(bytes.first(info.bytes),
                                             metadata->document_frequency,
                                             info.max_docid);
                        while (const auto row = cursor.Next())
                            decoded.push_back(*row);
                    } else {
                        ASSERT_GE(bytes.size(),
                                  metadata->document_frequency * 4);
                        for (size_t j = 0; j < metadata->document_frequency;
                             ++j) {
                            uint32_t row = 0;
                            for (unsigned byte = 0; byte < 4; ++byte)
                                row |= uint32_t(bytes[4 * j + byte])
                                       << (8 * byte);
                            decoded.push_back(row);
                        }
                    }
                }
                EXPECT_EQ(decoded, rows[i]);
            }
            auto all = dictionary.Select({});
            for (const auto& term : terms) {
                const auto next = all.Next();
                ASSERT_TRUE(next);
                EXPECT_EQ(next->key, term.key);
                EXPECT_EQ(next->metadata, term.metadata);
            }
            EXPECT_FALSE(all.Next());
            const avocet::Range<std::string_view> range{
                avocet::RangeBound<std::string_view>{"a", true},
                avocet::RangeBound<std::string_view>{"z", false}};
            auto bounded = dictionary.Select(range);
            const auto found = bounded.Next();
            ASSERT_TRUE(found);
            EXPECT_EQ(found->key, keys[1]);
            EXPECT_FALSE(bounded.Next());
            auto filtered = dictionary.Select({});
            const KeyFilter predicate = [](std::string_view key) {
                return key.empty();
            };
            ASSERT_TRUE(filtered.Next(predicate));
            EXPECT_FALSE(filtered.Next(predicate));
        }
    }
}

TEST(AvocetDictionaryExtension, AppendsHeapAndFileDictionaries) {
    constexpr size_t count = 12000;
    std::vector<std::string> keys;
    std::vector<DictionaryTerm> terms;
    keys.reserve(count);
    terms.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        std::string key(4, '\0');
        for (size_t b = 0; b < 4; ++b) key[b] = i >> (8 * (3 - b));
        keys.push_back(std::move(key));
        terms.push_back({keys.back(), {2, i * 1048576, {}, i * 2097152}});
    }
    const DictionaryDomain domain{100000, UINT64_MAX, UINT64_MAX};
    const auto expected = BuildFstDictionary(terms, domain);
    ASSERT_GT(expected.metadata_bytes, 64 * 1024);
    for (const std::string directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        const std::array<uint8_t, 3> prefix{9, 8, 7};
        payload.Append(prefix, nullptr);
        const auto empty = AppendFstDictionary(payload, {}, {0, 0, {}});
        const auto result = AppendFstDictionary(payload, terms, domain);
        EXPECT_EQ(empty.bytes.offset, prefix.size());
        EXPECT_EQ(empty.metadata_bytes, 0);
        EXPECT_EQ(result.bytes.offset, empty.bytes.offset + empty.bytes.length);
        EXPECT_EQ(result.bytes.length, expected.bytes.size());
        EXPECT_EQ(result.metadata_bytes, expected.metadata_bytes);
        if (!directory.empty())
            EXPECT_LE(payload.MemoryUsage(), 64 * 1024);
        payload.Seal(nullptr);
        auto owner = std::move(payload);
        const auto bytes =
            owner.Bytes().subspan(result.bytes.offset, result.bytes.length);
        EXPECT_TRUE(std::equal(bytes.begin(),
                               bytes.end(),
                               expected.bytes.begin(),
                               expected.bytes.end()));
        FstDictionaryView dictionary(
            bytes, result.metadata_bytes, count, domain);
        auto cursor = dictionary.Select({});
        for (const auto& term : terms) {
            const auto found = cursor.Next();
            ASSERT_TRUE(found);
            EXPECT_EQ(found->key, term.key);
            EXPECT_EQ(found->metadata, term.metadata);
            EXPECT_EQ(dictionary.Find(term.key), term.metadata);
        }
        EXPECT_FALSE(cursor.Next());
        FstDictionaryView empty_view(
            owner.Bytes().subspan(empty.bytes.offset, empty.bytes.length),
            empty.metadata_bytes,
            0,
            {0, 0, {}});
        EXPECT_EQ(empty_view.TermCount(), 0);
    }
}

TEST(AvocetDictionaryExtension, FailedAppendCannotPublish) {
    const DictionaryDomain domain{100, 1000, {}};
    for (const std::string directory : {"", "/tmp"}) {
        for (int failure = 0; failure < 3; ++failure) {
            std::array<DictionaryTerm, 2> terms{
                {{"a", {2, 0, {}, {}}}, {"b", {2, 5, {}, {}}}}};
            if (failure == 0)
                terms[1].metadata.document_frequency = 0;
            if (failure == 1)
                terms[1].key = "a";
            folly::CancellationSource cancellation;
            milvus::OpContext context(cancellation.getToken());
            if (failure == 2)
                cancellation.requestCancellation();
            BuildPayload payload(directory);
            try {
                AppendFstDictionary(payload, terms, domain, &context);
                FAIL() << "failed dictionary accepted";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(),
                          failure == 2 ? milvus::FollyCancel
                                       : milvus::UnexpectedError);
            }
            EXPECT_THROW(payload.Seal(nullptr), milvus::SegcoreError);
            EXPECT_THROW(payload.Bytes(), milvus::SegcoreError);
        }
        BuildPayload sealed(directory);
        const std::array<uint8_t, 1> original{7};
        sealed.Append(original, nullptr);
        sealed.Seal(nullptr);
        EXPECT_THROW(AppendFstDictionary(sealed, {}, domain),
                     milvus::SegcoreError);
        EXPECT_EQ(sealed.Bytes()[0], original[0]);
    }
}
