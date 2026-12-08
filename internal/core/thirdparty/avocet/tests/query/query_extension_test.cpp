// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "avocet/extension/bitmap_ops.h"
#include "avocet/extension/conjunction_bitmap.h"
#include "avocet/extension/match_counter.h"
#include "avocet/extension/fst_dictionary.h"
#include "avocet/extension/posting.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>

using namespace avocet::extension;

TEST(AvocetQueryExtension, SameCollectorsAcrossDictionaryAndPostingFormats) {
    constexpr size_t documents = 521, words = (documents + 63) / 64;
    const std::array<std::string_view, 3> keys{"a", "b", "c"};
    const std::array<uint32_t, 3> divisors{2, 3, 5}, weights{2, 1, 1};
    for (bool compressed : {false, true}) {
        std::array<std::vector<uint32_t>, 3> rows;
        std::array<DictionaryTerm, 3> terms;
        std::vector<uint8_t> bytes;
        for (size_t i = 0; i < keys.size(); ++i) {
            rows[i].reserve(documents / divisors[i] + 1);
            for (uint32_t doc = 0; doc < documents; doc += divisors[i])
                rows[i].push_back(doc);
            terms[i] = {keys[i], {rows[i].size(), bytes.size(), {}, {}}};
            if (compressed) {
                const auto encoded = EncodePostingList(rows[i]);
                bytes.insert(bytes.end(), encoded.begin(), encoded.end());
            } else {
                for (auto doc : rows[i])
                    for (unsigned byte = 0; byte < 4; ++byte)
                        bytes.push_back(doc >> (8 * byte));
            }
        }
        const DictionaryDomain domain{documents, bytes.size(), {}};
        const auto encoded = BuildFstDictionary(terms, domain);
        const FstDictionaryView fst(
            encoded.bytes, encoded.metadata_bytes, terms.size(), domain);
        for (bool use_fst : {false, true}) {
            // The fixture's alternative dictionary is a sorted metadata array.
            const auto lookup = [&](std::string_view key)
                -> std::optional<DictionaryTermMetadata> {
                if (use_fst)
                    return fst.Find(key);
                const auto at = std::lower_bound(
                    terms.begin(),
                    terms.end(),
                    key,
                    [](const auto& term, auto key) { return term.key < key; });
                if (at == terms.end() || at->key != key)
                    return std::nullopt;
                return at->metadata;
            };
            EXPECT_FALSE(lookup("missing"));
            for (uint32_t minimum : {2, 3}) {
                std::array<uint64_t, words> any{}, all{}, threshold{};
                ConjunctionBitmap conjunction(all, nullptr);
                MatchCounter counter(documents, minimum, nullptr);
                for (size_t i = 0; i < keys.size(); ++i) {
                    const auto metadata = lookup(keys[i]);
                    ASSERT_TRUE(metadata);
                    const auto collect = [&](std::span<const uint32_t> batch) {
                        UnionDocuments(batch, any);
                        conjunction.Collect(i, batch);
                        counter.Collect(batch, weights[i], threshold);
                    };
                    const auto data =
                        std::span(bytes).subspan(metadata->doc_file_pointer);
                    if (compressed) {
                        const auto info = InspectPostingList(
                            data, metadata->document_frequency);
                        PostingCursor cursor(data.first(info.bytes),
                                             metadata->document_frequency,
                                             info.max_docid);
                        for (;;) {
                            const auto batch = cursor.NextBatch();
                            if (batch.empty())
                                break;
                            collect(batch);
                        }
                    } else {
                        std::array<uint32_t, 17> batch;
                        for (size_t at = 0;
                             at < metadata->document_frequency;) {
                            const auto count = std::min(
                                batch.size(),
                                size_t(metadata->document_frequency) - at);
                            for (size_t j = 0; j < count; ++j) {
                                uint32_t doc = 0;
                                for (unsigned b = 0; b < 4; ++b)
                                    doc |= uint32_t(data[4 * (at + j) + b])
                                           << (8 * b);
                                batch[j] = doc;
                            }
                            collect(std::span(batch).first(count));
                            at += count;
                        }
                    }
                }
                conjunction.Finish();
                for (size_t doc = 0; doc < documents; ++doc) {
                    const auto bit = uint64_t{1} << (doc % 64);
                    EXPECT_EQ(bool(any[doc / 64] & bit),
                              doc % 2 == 0 || doc % 3 == 0 || doc % 5 == 0);
                    EXPECT_EQ(bool(all[doc / 64] & bit), doc % 30 == 0);
                    const auto hits = (doc % 2 == 0 ? 2 : 0) + (doc % 3 == 0) +
                                      (doc % 5 == 0);
                    EXPECT_EQ(bool(threshold[doc / 64] & bit), hits >= minimum);
                }
                for (auto mode : {avocet::ResultMode::Overwrite,
                                  avocet::ResultMode::Union,
                                  avocet::ResultMode::Intersect}) {
                    std::array<uint64_t, words + 1> output;
                    output.fill(0xaaaaaaaaaaaaaaaaULL);
                    const auto before = output;
                    WriteBitmap(threshold, {output, documents, 13}, mode);
                    for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                        bool expected = (before[bit / 64] >> (bit % 64)) & 1;
                        if (bit >= 13 && bit < 13 + documents) {
                            const auto doc = bit - 13;
                            const bool match =
                                (threshold[doc / 64] >> (doc % 64)) & 1;
                            if (mode == avocet::ResultMode::Overwrite)
                                expected = match;
                            else if (mode == avocet::ResultMode::Union)
                                expected |= match;
                            else
                                expected &= match;
                        }
                        EXPECT_EQ(bool((output[bit / 64] >> (bit % 64)) & 1),
                                  expected);
                    }
                }
            }
        }
    }
}

TEST(AvocetQueryExtension, CancellationAndScratchFailure) {
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    std::array<uint64_t, 2> output{};
    const std::array<uint32_t, 1> docs{0};
    ConjunctionBitmap conjunction(output, &context);
    EXPECT_THROW(conjunction.Collect(0, docs), milvus::SegcoreError);
    EXPECT_THROW(conjunction.Finish(), milvus::SegcoreError);
    EXPECT_THROW(MatchCounter(65, 2, &context), milvus::SegcoreError);
    EXPECT_THROW(MatchCounter(65, 2, nullptr, std::pmr::null_memory_resource()),
                 std::bad_alloc);
    EXPECT_THROW(
        WriteBitmap(
            output, {output, 65, 0}, avocet::ResultMode::Overwrite, &context),
        milvus::SegcoreError);
}
