// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/built/numeric_block_tree_dictionary.h"
#include "base/error.h"
#include "build/numeric_build_input.h"
#include "storage/component_writer.h"
#include "posting/posting.h"
#include "posting/posting_list.h"
#include <algorithm>
#include <array>

namespace avocet::detail {

NumericBlockTreeDictionary::NumericBlockTreeDictionary(
    std::vector<KeyDocument> records,
    uint64_t documents,
    NumericKeyType type,
    size_t max_block_bytes,
    milvus::OpContext* context,
    const std::string& payload_directory)
    : postings_(payload_directory, context) {
    CheckCancelled(context);
    (void)NormalizePosting({}, documents);
    if (!KnownKeyType(type) || max_block_bytes < kBlockTreeBlockHeaderBytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric build type or block cap is invalid");
    for (size_t i = 0; i < records.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        if (records[i].document >= documents)
            ThrowError(milvus::UnexpectedError,
                       "Avocet numeric build document is outside its domain");
    }

    // Heap input sorts in place; the merged-run constructor reads bounded windows.
    size_t comparisons = 0;
    std::sort(
        records.begin(), records.end(), [&](const auto& a, const auto& b) {
            if (++comparisons % 4096 == 0)
                CheckCancelled(context);
            return a.key < b.key || (a.key == b.key && a.document < b.document);
        });

    size_t term_count = 0;
    for (size_t i = 0; i < records.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        if (!i || records[i].key != records[i - 1].key) {
            if (!KeyInDomain(records[i].key, type))
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet numeric build key is outside its logical type");
            ++term_count;
        }
    }

    std::vector<EncodedInt64> keys;
    std::vector<DictionaryTerm> terms;
    std::array<uint32_t, 256> docs;
    if (term_count > keys.max_size() || term_count > terms.max_size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet numeric build scratch exceeds addressable buffers");
    keys.reserve(term_count);
    terms.reserve(term_count);

    for (size_t begin = 0; begin < records.size();) {
        CheckCancelled(context);
        size_t end = begin + 1;
        uint64_t df = 1;
        while (end < records.size() && records[end].key == records[begin].key) {
            if (end % 4096 == 0)
                CheckCancelled(context);
            if (records[end].document != records[end - 1].document)
                ++df;
            ++end;
        }

        keys.push_back(EncodeNumericKey(records[begin].key, type));
        const auto key =
            std::string_view(reinterpret_cast<const char*>(keys.back().data()),
                             NumericKeyBytes(type));
        const auto offset = postings_.Size();
        if (records[begin].document == records[end - 1].document) {
            terms.push_back({key, {1, offset, records[begin].document, {}}});
        } else {
            PostingListEncoder posting(postings_, df, false, context);
            size_t count = 0;
            for (size_t i = begin; i < end; ++i) {
                if (i % 4096 == 0)
                    CheckCancelled(context);
                if (i != begin &&
                    records[i].document == records[i - 1].document)
                    continue;
                docs[count++] = records[i].document;
                if (count == docs.size()) {
                    posting.AddBlock(docs, std::nullopt, context);
                    count = 0;
                }
            }
            if (count)
                posting.AddBlock(
                    std::span(docs).first(count), std::nullopt, context);
            posting.Finish(context);
            terms.push_back({key, {df, offset, {}, {}}});
        }
        begin = end;
    }

    Finish(terms, documents, type, max_block_bytes, context);
}

NumericBlockTreeDictionary::NumericBlockTreeDictionary(
    ByteBuildRuns& records,
    uint64_t documents,
    NumericKeyType type,
    size_t max_block_bytes,
    milvus::OpContext* context,
    const std::string& payload_directory)
    : postings_(payload_directory, context) {
    if (max_block_bytes < kBlockTreeBlockHeaderBytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric build block cap is invalid");

    RunByteBuildInput input(records,
                            payload_directory,
                            sizeof(int64_t),
                            false,
                            context,
                            RunByteBuildInput::KeyStorage::Buffered);
    const auto term_count =
        PrepareNumericBuildInput(input, documents, type, context);
    std::vector<DictionaryTerm> terms;
    terms.reserve(term_count);

    // The input key lasts one callback; retain its typed physical bytes
    // until Finish has encoded all tree nodes, without mapping term statistics.
    std::vector<EncodedInt64> keys;
    keys.reserve(term_count);

    EncodeNumericBuildInput(
        input,
        postings_,
        context,
        [&](std::string_view key,
            const ByteBuildTermStats& stats,
            size_t offset) {
            EncodedInt64 original;
            std::copy_n(key.begin(), original.size(), original.begin());
            const auto& encoded = keys.emplace_back(
                EncodeNumericKey(DecodeInt64(original), type));
            const std::string_view stable_key(
                reinterpret_cast<const char*>(encoded.data()),
                NumericKeyBytes(type));
            terms.push_back({stable_key,
                             {stats.documents,
                              offset,
                              stats.documents == 1 ? std::optional<uint32_t>(
                                                         stats.first_document)
                                                   : std::nullopt,
                              {}}});
        });

    Finish(terms, documents, type, max_block_bytes, context);
}

void
NumericBlockTreeDictionary::Finish(std::span<const DictionaryTerm> terms,
                                   uint64_t documents,
                                   NumericKeyType type,
                                   size_t max_block_bytes,
                                   milvus::OpContext* context) {
    postings_.Seal(context);
    auto tree = BuildBlockTree(terms,
                               {documents, postings_.Size(), {}},
                               context,
                               std::pmr::get_default_resource(),
                               max_block_bytes);

    directory_ = EncodeBlockTreeDirectory({documents,
                                           terms.size(),
                                           tree.bytes.size(),
                                           postings_.Size(),
                                           tree.terms_index,
                                           type,
                                           {},
                                           NumericKeyBytes(type) < 8},
                                          context);

    dictionary_ = std::move(tree.bytes);
    view_.emplace(directory_, dictionary_, postings_.Bytes(), type, context);
    CheckCancelled(context);
}

void
NumericBlockTreeDictionary::WriteComponents(ComponentSink& sink,
                                            milvus::OpContext* context) const {
    ValidateComponentSink(sink);
    WriteComponents(ComponentSinkWriter(sink), context);
}

void
NumericBlockTreeDictionary::WriteComponents(const ComponentWriter& writer,
                                            milvus::OpContext* context) const {
    WriteComponent(
        writer,
        ComponentKind::Postings,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, PostingData(), context);
        },
        context);

    WriteComponent(
        writer,
        ComponentKind::Dictionary,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, DictionaryData(), context);
        },
        context);

    WriteComponent(
        writer,
        ComponentKind::IndexDirectory,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, DirectoryData(), context);
        },
        context);
}
}  // namespace avocet::detail
