// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/byte_build_input.h"
#include "avocet/extension/posting_builder.h"
#include "avocet/extension/fst_dictionary.h"
#include "avocet/extension/component_writer.h"
#include "avocet/extension/term_payload_builder.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include <gtest/gtest.h>
#include <array>

namespace {
using namespace avocet::extension;
struct Encoded {
    FstDictionaryData dictionary;
    std::vector<uint8_t> postings, positions;
};
template <class Input>
Encoded
Encode(Input& input, bool shared_payload = false) {
    input.ForEachTerm(false, nullptr, [&](auto key, const auto& stats, auto) {
        EXPECT_EQ(stats.documents, 17);
        EXPECT_EQ(stats.records, 17 * 300);
        input.RecordKey(key, stats, nullptr);
    });
    input.BeginEncoding(nullptr);
    BuildPayload postings, positions;
    TermPayloadBuilder<Input> payload_builder;
    std::array<std::string, 2> keys;
    std::vector<DictionaryTerm> terms;
    terms.reserve(keys.size());
    input.ForEachTerm(
        true, nullptr, [&](auto key, const auto& stats, auto visit) {
            if (terms.size() >= keys.size())
                throw std::runtime_error("unexpected term count");
            const auto stable_key = input.KeepKey(key, nullptr);
            keys[terms.size()] = stable_key;
            if (shared_payload) {
                const auto payload = payload_builder.Append(
                    input, stable_key, stats, visit, postings, positions, true);
                terms.push_back({keys[terms.size()],
                                 {stats.documents,
                                  payload.posting.offset,
                                  std::nullopt,
                                  payload.positions->offset}});
                return;
            }
            std::array<uint32_t, 17> documents{};
            std::array<typename Input::PositionDocument, 17> source_positions;
            std::array<PositionDocumentSummary, 17> summaries;
            size_t count = 0;
            visit([&](uint32_t document, auto source) {
                if (count >= documents.size())
                    throw std::runtime_error("unexpected document count");
                EXPECT_EQ(document, count);
                documents[count] = document;
                source_positions[count] = source;
                if constexpr (Input::kBorrowedPositions)
                    summaries[count] = {source.size(), source.back().position};
                else
                    summaries[count] = source;
                EXPECT_EQ(summaries[count].count, 300);
                EXPECT_EQ(summaries[count].last, 149);
                ++count;
            });
            if (count != documents.size())
                throw std::runtime_error("missing documents");
            std::array<size_t, 17> consumed{};
            const auto group = AppendDocumentPositionGroup(
                positions,
                summaries,
                [&](size_t ordinal, std::span<uint32_t> block) {
                    if constexpr (Input::kBorrowedPositions) {
                        for (size_t i = 0; i < block.size(); ++i)
                            block[i] =
                                source_positions[ordinal][consumed[ordinal] + i]
                                    .position;
                    } else {
                        EXPECT_EQ(
                            input.ReadPositions(
                                stable_key, documents[ordinal], block, nullptr),
                            block.size());
                    }
                    for (size_t i = 0; i < block.size(); ++i)
                        EXPECT_EQ(block[i], (consumed[ordinal] + i) / 2);
                    consumed[ordinal] += block.size();
                    return block.size();
                });
            PostingListEncoder posting(postings, stats.documents, true);
            posting.AddBlock(documents, group.length);
            const auto list = posting.Finish();
            terms.push_back(
                {keys[terms.size()],
                 {stats.documents, list.offset, std::nullopt, group.offset}});
        });
    input.EndEncoding();
    auto dictionary =
        BuildFstDictionary(terms, {17, postings.Size(), positions.Size()});
    return {std::move(dictionary),
            postings.TakeHeapBytes(nullptr),
            positions.TakeHeapBytes(nullptr)};
}
TEST(BuildInputExtension, MemoryAndFileInputsProduceIdenticalComponents) {
    const std::array<std::string, 2> keys{"alpha",
                                          std::string("prefix\0\xff", 8)};
    std::vector<ByteKeyDocument> records;
    records.reserve(2 * 17 * 300);
    for (const auto& key : keys)
        for (uint32_t doc = 0; doc < 17; ++doc)
            for (uint32_t i = 0; i < 300; ++i)
                records.push_back({key, doc, i / 2});
    MemoryByteBuildInput memory(std::span<const ByteKeyDocument>(records),
                                [](const auto& record) { return record.key; });
    const auto expected = Encode(memory);
    for (auto storage : {RunByteBuildInput::KeyStorage::Mapped,
                         RunByteBuildInput::KeyStorage::Buffered}) {
        ByteBuildRuns runs("/tmp", 32, 2);
        for (size_t begin = 0; begin < records.size(); begin += 1024)
            runs.AppendSortedRun(
                std::span<const ByteKeyDocument>(records).subspan(
                    begin, std::min(size_t{1024}, records.size() - begin)));
        runs.Merge();
        RunByteBuildInput input(runs, "/tmp", 1024, true, nullptr, storage);
        auto actual = Encode(input, true);
        EXPECT_EQ(actual.dictionary.bytes, expected.dictionary.bytes);
        EXPECT_EQ(actual.dictionary.metadata_bytes,
                  expected.dictionary.metadata_bytes);
        EXPECT_EQ(actual.postings, expected.postings);
        EXPECT_EQ(actual.positions, expected.positions);
        // Host streams own the written bytes after the encoded result is released.
        milvus::MemoryOutputStream directory, dict, post, pos;
        avocet::ComponentSink sink{directory, dict, post, &pos};
        ValidateComponentSink(sink, true);
        auto writer = ComponentSinkWriter(sink);
        const auto write = [&](avocet::ComponentKind kind,
                               std::span<const uint8_t> bytes) {
            WriteComponent(
                writer,
                kind,
                [&](auto& output) { WriteBytes(output, bytes, nullptr); },
                nullptr);
        };
        write(avocet::ComponentKind::Positions, actual.positions);
        write(avocet::ComponentKind::Postings, actual.postings);
        write(avocet::ComponentKind::Dictionary, actual.dictionary.bytes);
        const auto metadata_bytes = actual.dictionary.metadata_bytes;
        actual = {};
        const auto dict_bytes =
            std::span<const uint8_t>(dict.GetData().data(), dict.Tell());
        const auto post_bytes =
            std::span<const uint8_t>(post.GetData().data(), post.Tell());
        EXPECT_TRUE(std::equal(expected.positions.begin(),
                               expected.positions.end(),
                               pos.GetData().begin(),
                               pos.GetData().end()));
        FstDictionaryView dictionary(
            dict_bytes, metadata_bytes, 2, {17, post.Tell(), pos.Tell()});
        for (const auto& key : keys) {
            auto term = dictionary.Find(key);
            ASSERT_TRUE(term);
            EXPECT_EQ(term->document_frequency, 17);
            const auto remaining = post_bytes.subspan(term->doc_file_pointer);
            const auto info =
                InspectPostingList(remaining, term->document_frequency, true);
            PostingCursor cursor(remaining.first(info.bytes),
                                 term->document_frequency,
                                 info.max_docid,
                                 info.position_bytes);
            for (uint32_t document = 0; document < 17; ++document)
                EXPECT_EQ(cursor.Next(), document);
            EXPECT_FALSE(cursor.Next());
        }
    }
}

TEST(BuildInputExtension, SharedTermPayloadPreservesGroupsAndSingletons) {
    for (const uint32_t count : {1, 255, 256, 257, 513}) {
        for (bool positioned : {false, true}) {
            std::vector<ByteKeyDocument> records;
            std::vector<uint32_t> documents;
            records.reserve(count * 2);
            documents.reserve(count);
            for (uint32_t doc = 0; doc < count; ++doc) {
                documents.push_back(doc * 2);
                records.push_back({"key", doc * 2, 0});
                if (positioned)
                    records.push_back({"key", doc * 2, 300});
            }
            MemoryByteBuildInput input(
                std::span<const ByteKeyDocument>(records),
                [](const auto& record) { return record.key; });
            BuildPayload actual_post, actual_pos, expected_post, expected_pos;
            const std::array<uint8_t, 3> prefix{7, 8, 9};
            for (auto* output :
                 {&actual_post, &actual_pos, &expected_post, &expected_pos})
                output->Append(prefix, nullptr);
            std::vector<uint64_t> lengths;
            const std::array<uint32_t, 2> values{0, 300};
            std::array<std::span<const uint32_t>, 256> group;
            group.fill(values);
            if (positioned)
                for (size_t begin = 0; begin < count; begin += 256)
                    lengths.push_back(AppendDocumentPositionGroup(
                                          expected_pos,
                                          std::span(group).first(std::min(
                                              size_t{256}, count - begin)))
                                          .length);
            if (count > 1)
                AppendPostingList(
                    expected_post,
                    documents,
                    positioned
                        ? std::optional(std::span<const uint64_t>(lengths))
                        : std::nullopt);
            TermPayloadBuilder<decltype(input)> payload_builder;
            input.ForEachTerm(
                true, nullptr, [&](auto key, const auto& stats, auto visit) {
                    auto result = payload_builder.Append(input,
                                                         key,
                                                         stats,
                                                         visit,
                                                         actual_post,
                                                         actual_pos,
                                                         positioned);
                    EXPECT_EQ(result.posting.offset, prefix.size());
                    EXPECT_EQ(result.posting.length == 0, count == 1);
                    ASSERT_EQ(result.positions.has_value(), positioned);
                    if (positioned)
                        EXPECT_EQ(result.positions->offset, prefix.size());
                });
            EXPECT_EQ(actual_post.TakeHeapBytes(nullptr),
                      expected_post.TakeHeapBytes(nullptr));
            EXPECT_EQ(actual_pos.TakeHeapBytes(nullptr),
                      expected_pos.TakeHeapBytes(nullptr));
        }
    }
}

// A separate test wire format: optional group length followed by raw LE docIDs.
class RawPostingEncoder {
 public:
    RawPostingEncoder(BuildPayload& output,
                      uint64_t df,
                      bool positioned,
                      milvus::OpContext*)
        : output_(output),
          start_(output.Size()),
          df_(df),
          positioned_(positioned) {
    }
    ~RawPostingEncoder() {
        if (!finished_)
            output_.Abort();
    }
    void
    AddBlock(std::span<const uint32_t> docs,
             std::optional<uint64_t> position_length,
             milvus::OpContext* ctx) {
        if (docs.empty() || docs.size() > 256 || seen_ + docs.size() > df_ ||
            (seen_ + docs.size() < df_ && docs.size() != 256) ||
            positioned_ != position_length.has_value() ||
            (position_length && *position_length == 0))
            throw std::logic_error("invalid raw posting group");
        std::array<uint8_t, 1032> bytes{};
        size_t size = 0;
        if (position_length)
            for (size_t i = 0; i < 8; ++i)
                bytes[size++] =
                    static_cast<uint8_t>(*position_length >> (8 * i));
        for (auto doc : docs) {
            if (int64_t(doc) <= previous_)
                throw std::logic_error("unordered raw posting");
            previous_ = doc;
            for (size_t i = 0; i < 4; ++i)
                bytes[size++] = static_cast<uint8_t>(doc >> (8 * i));
        }
        output_.Append(std::span(bytes).first(size), ctx);
        seen_ += docs.size();
    }
    ByteRange
    Finish(milvus::OpContext*) {
        if (finished_ || seen_ != df_)
            throw std::logic_error("incomplete raw posting");
        finished_ = true;
        return {start_, output_.Size() - start_};
    }

 private:
    BuildPayload& output_;
    size_t start_;
    uint64_t df_, seen_ = 0;
    int64_t previous_ = -1;
    bool positioned_, finished_ = false;
};

TEST(BuildInputExtension,
     SelectsPostingEncoderWithoutChangingDictionaryOrPositions) {
    for (const uint32_t count : {1, 257, 513}) {
        for (bool positioned : {false, true}) {
            std::vector<ByteKeyDocument> records;
            records.reserve(count);
            for (uint32_t doc = 0; doc < count; ++doc)
                records.push_back({"key", doc * 2, 7});
            MemoryByteBuildInput input(
                std::span<const ByteKeyDocument>(records),
                [](const auto& record) { return record.key; });
            BuildPayload raw, standard, raw_positions, standard_positions;
            TermPayloadBuilder<decltype(input), RawPostingEncoder> custom;
            TermPayloadBuilder<decltype(input)> builtin;
            input.ForEachTerm(
                true, nullptr, [&](auto key, const auto& stats, auto visit) {
                    const auto actual = custom.Append(input,
                                                      key,
                                                      stats,
                                                      visit,
                                                      raw,
                                                      raw_positions,
                                                      positioned);
                    builtin.Append(input,
                                   key,
                                   stats,
                                   visit,
                                   standard,
                                   standard_positions,
                                   positioned);
                    const std::array<DictionaryTerm, 1> terms{
                        {{key,
                          {count,
                           actual.posting.offset,
                           count == 1 ? std::optional<uint32_t>(0)
                                      : std::nullopt,
                           positioned ? std::optional<uint64_t>(
                                            actual.positions->offset)
                                      : std::nullopt}}}};
                    const DictionaryDomain domain{
                        count * 2,
                        raw.Size(),
                        positioned
                            ? std::optional<uint64_t>(raw_positions.Size())
                            : std::nullopt};
                    auto encoded = BuildFstDictionary(terms, domain);
                    FstDictionaryView dictionary(
                        encoded.bytes, encoded.metadata_bytes, 1, domain);
                    const auto term = dictionary.Find("key");
                    ASSERT_TRUE(term);
                    EXPECT_EQ(term->document_frequency, count);
                    auto bytes = raw.TakeHeapBytes(nullptr);
                    if (count == 1) {
                        EXPECT_TRUE(bytes.empty());
                        EXPECT_EQ(term->singleton_docid, 0);
                    } else {
                        size_t offset = term->doc_file_pointer;
                        uint64_t position_bytes = 0;
                        const auto read = [&](size_t size) {
                            if (size > bytes.size() - offset)
                                throw std::logic_error("short raw posting");
                            uint64_t value = 0;
                            for (size_t i = 0; i < size; ++i)
                                value |= uint64_t(bytes[offset++]) << (8 * i);
                            return value;
                        };
                        for (uint32_t doc = 0; doc < count; ++doc) {
                            if (positioned && doc % 256 == 0)
                                position_bytes += read(8);
                            EXPECT_EQ(read(4), doc * 2);
                        }
                        EXPECT_EQ(offset, bytes.size());
                        EXPECT_EQ(position_bytes, raw_positions.Size());
                        EXPECT_NE(bytes, standard.TakeHeapBytes(nullptr));
                    }
                    EXPECT_EQ(raw_positions.TakeHeapBytes(nullptr),
                              standard_positions.TakeHeapBytes(nullptr));
                });
        }
    }
}

class FailingPostingEncoder : public RawPostingEncoder {
 public:
    using RawPostingEncoder::RawPostingEncoder;
    void
    AddBlock(std::span<const uint32_t> docs,
             std::optional<uint64_t> positions,
             milvus::OpContext* ctx) {
        if (++blocks_ == 2)
            throw milvus::SegcoreError(milvus::FileWriteFailed,
                                       "injected custom encoder failure");
        RawPostingEncoder::AddBlock(docs, positions, ctx);
    }

 private:
    size_t blocks_ = 0;
};

TEST(BuildInputExtension, SelectedEncoderFailureAbortsBothComponents) {
    std::vector<ByteKeyDocument> records;
    records.reserve(257);
    for (uint32_t doc = 0; doc < 257; ++doc) records.push_back({"key", doc, 7});
    MemoryByteBuildInput input(std::span<const ByteKeyDocument>(records),
                               [](const auto& record) { return record.key; });
    BuildPayload postings, positions;
    TermPayloadBuilder<decltype(input), FailingPostingEncoder> builder;
    try {
        input.ForEachTerm(
            true, nullptr, [&](auto key, const auto& stats, auto visit) {
                builder.Append(
                    input, key, stats, visit, postings, positions, true);
            });
        FAIL() << "expected custom encoder failure";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FileWriteFailed);
    }
    EXPECT_GT(postings.Size(), 0);
    EXPECT_GT(positions.Size(), 0);
    EXPECT_THROW(postings.Seal(nullptr), milvus::SegcoreError);
    EXPECT_THROW(positions.Seal(nullptr), milvus::SegcoreError);
}

TEST(BuildInputExtension, TermFailurePoisonsBothOutputsAndPreservesCode) {
    const std::array<ByteKeyDocument, 1> records{{{"key", 7, 0}}};
    MemoryByteBuildInput input(std::span<const ByteKeyDocument>(records),
                               [](const auto& record) { return record.key; });
    for (bool source_failure : {false, true}) {
        BuildPayload postings, positions;
        ByteBuildTermStats stats;
        stats.documents = 1;
        stats.first_document = stats.last_document = 7;
        TermPayloadBuilder<decltype(input)> payload_builder;
        try {
            payload_builder.Append(
                input,
                "key",
                stats,
                [&](auto visitor) {
                    if (source_failure)
                        throw milvus::SegcoreError(milvus::FileReadFailed,
                                                   "injected source failure");
                    visitor(8, std::span<const ByteKeyDocument>(records));
                },
                postings,
                positions,
                true);
            FAIL() << "expected source failure";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(),
                      source_failure ? milvus::FileReadFailed
                                     : milvus::UnexpectedError);
        }
        EXPECT_THROW(postings.Seal(nullptr), milvus::SegcoreError);
        EXPECT_THROW(positions.Seal(nullptr), milvus::SegcoreError);
    }
}

TEST(BuildInputExtension, PartialTermFailureAbortsBothPayloads) {
    const std::array<ByteKeyDocument, 1> records{{{"key", 0, 0}}};
    MemoryByteBuildInput input(std::span<const ByteKeyDocument>(records),
                               [](const auto& record) { return record.key; });
    for (bool cancel : {false, true}) {
        BuildPayload postings, positions;
        folly::CancellationSource cancellation;
        milvus::OpContext context(cancellation.getToken());
        ByteBuildTermStats stats;
        stats.documents = 257;
        stats.last_document = 256;
        TermPayloadBuilder<decltype(input)> payload_builder;
        try {
            payload_builder.Append(
                input,
                "key",
                stats,
                [&](auto visitor) {
                    for (uint32_t doc = 0; doc < 256; ++doc)
                        visitor(doc, std::span<const ByteKeyDocument>(records));
                    EXPECT_GT(postings.Size(), 4);
                    EXPECT_GT(positions.Size(), 0);
                    if (!cancel)
                        throw milvus::SegcoreError(
                            milvus::FileReadFailed,
                            "injected after first group");
                    cancellation.requestCancellation();
                    visitor(256, std::span<const ByteKeyDocument>(records));
                },
                postings,
                positions,
                true,
                &context);
            FAIL() << "expected partial failure";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(),
                      cancel ? milvus::FollyCancel : milvus::FileReadFailed);
        }
        EXPECT_THROW(postings.Seal(nullptr), milvus::SegcoreError);
        EXPECT_THROW(positions.Seal(nullptr), milvus::SegcoreError);
    }
}
}  // namespace
