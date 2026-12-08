// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "engine/built/int64_dictionary.h"
#include "build/numeric_build_input.h"

#include <algorithm>
#include <array>
#include <utility>

#include "posting/posting.h"
#include "base/context.h"
#include "dictionary/numeric/directory_format.h"
#include "storage/component_writer.h"
#include "dictionary/inline/inline_numeric_directory.h"

#include "engine/int64_query.h"
#include "query/numeric_query_source_impl.h"
#include "query/query_bitmap.h"

namespace avocet::detail {
Int64QueryExecutor::Int64QueryExecutor(const Int64Dictionary& dictionary,
                                       milvus::OpContext* context,
                                       std::pmr::memory_resource* memory)
    : Int64QueryExecutor(
          NumericQuerySource::Bind(dictionary), context, memory) {
}

Int64Dictionary::Int64Dictionary(std::vector<KeyDocument> records,
                                 uint64_t document_count,
                                 NumericKeyType key_type,
                                 DictionaryKind kind,
                                 milvus::OpContext* context,
                                 const std::string& payload_directory)
    : document_count_(document_count),
      key_type_(key_type),
      kind_(kind),
      postings_(payload_directory, context) {
    CheckCancelled(context);
    if (!IsSortedDictionary(kind) && !IsInlineDictionary(kind))
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet numeric build layout is invalid");

    // Validate the domain even when no document produced a key.
    (void)NormalizePosting({}, document_count_, context);
    size_t comparisons = 0;
    std::sort(
        records.begin(), records.end(), [&](const auto& a, const auto& b) {
            if (++comparisons % 4096 == 0)
                CheckCancelled(context);
            return a.key < b.key || (a.key == b.key && a.document < b.document);
        });
    if (!KnownKeyType(key_type_))
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet build key type is unknown");

    // Count distinct keys, not input records, before sizing the dictionary.
    size_t term_count = 0;
    for (size_t i = 0; i < records.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        if (records[i].document >= document_count_)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet builder produced a document "
                                       "outside its coordinate domain");
        if (i == 0 || records[i].key != records[i - 1].key) {
            if (!KeyInDomain(records[i].key, key_type_))
                throw milvus::SegcoreError(
                    milvus::UnexpectedError,
                    "Avocet build key is outside its logical type");
            ++term_count;
        }
    }

    terms_.reserve(term_count);
    if (key_type_ != NumericKeyType::Bool && !IsInlineDictionary(kind_))
        first_keys_.reserve(term_count / kTermsPerBlock +
                            (term_count % kTermsPerBlock != 0));

    std::array<uint32_t, 256> docs;
    for (size_t begin = 0; begin < records.size();) {
        CheckCancelled(context);
        const auto key = records[begin].key;
        size_t end = begin + 1;
        // Repeated values within one document contribute only one posting.
        uint64_t df = 1;
        while (end < records.size() && records[end].key == key) {
            if (end % 4096 == 0)
                CheckCancelled(context);
            if (records[end].document != records[end - 1].document)
                ++df;
            ++end;
        }

        if (df > 1) {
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
        }

        if (key_type_ != NumericKeyType::Bool && !IsInlineDictionary(kind_) &&
            terms_.size() % kTermsPerBlock == 0) {
            first_keys_.push_back(key);
        }
        terms_.push_back({key,
                          postings_.Size(),
                          df,
                          records[begin].document,
                          records[end - 1].document});
        begin = end;
    }

    postings_.Seal(context, true);
    CheckCancelled(context);
}

Int64Dictionary::Int64Dictionary(ByteBuildRuns& records,
                                 uint64_t document_count,
                                 NumericKeyType key_type,
                                 DictionaryKind kind,
                                 milvus::OpContext* context,
                                 const std::string& payload_directory)
    : document_count_(document_count),
      key_type_(key_type),
      kind_(kind),
      postings_(payload_directory, context) {
    if (!IsSortedDictionary(kind) && !IsInlineDictionary(kind))
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet numeric build layout is invalid");

    RunByteBuildInput input(records,
                            payload_directory,
                            sizeof(int64_t),
                            false,
                            context,
                            RunByteBuildInput::KeyStorage::Buffered);
    const auto term_count =
        PrepareNumericBuildInput(input, document_count, key_type, context);

    terms_.reserve(term_count);
    if (key_type != NumericKeyType::Bool && !IsInlineDictionary(kind))
        first_keys_.reserve(term_count / kTermsPerBlock +
                            (term_count % kTermsPerBlock != 0));

    EncodeNumericBuildInput(
        input,
        postings_,
        context,
        [&](std::string_view bytes, const ByteBuildTermStats& stats, size_t) {
            const auto key = DecodeNumericBuildKey(bytes);
            if (key_type != NumericKeyType::Bool && !IsInlineDictionary(kind) &&
                terms_.size() % kTermsPerBlock == 0)
                first_keys_.push_back(key);
            terms_.push_back({key,
                              postings_.Size(),
                              stats.documents,
                              stats.first_document,
                              stats.last_document});
        });

    postings_.Seal(context, true);
    CheckCancelled(context);
}

uint64_t
Int64Dictionary::DocumentCount() const noexcept {
    return document_count_;
}

size_t
Int64Dictionary::TermCount() const noexcept {
    return terms_.size();
}

std::optional<PostingCursor>
Int64Dictionary::Find(int64_t key) const {
    if (key_type_ == NumericKeyType::Bool) {
        if (key < 0 || key > 1 || terms_.empty())
            return std::nullopt;
        const size_t index = key == terms_.front().key ? 0 : 1;
        return index < terms_.size() && terms_[index].key == key
                   ? PostingAt(index)
                   : std::nullopt;
    }

    const bool blocked = !IsInlineDictionary(kind_) &&
                         !(kind_ == DictionaryKind::SortedResident &&
                           terms_.size() <= kResidentGlobalSearchMaxTerms);
    const auto ordinal = LowerBound(key, blocked);
    return ordinal != terms_.size() && terms_[ordinal].key == key
               ? PostingAt(ordinal)
               : std::nullopt;
}

size_t
Int64Dictionary::LowerBound(int64_t key, bool blocked) const {
    size_t begin = 0, end = terms_.size();
    if (blocked) {
        const auto upper =
            std::upper_bound(first_keys_.begin(), first_keys_.end(), key);
        if (upper == first_keys_.begin())
            return 0;
        begin = static_cast<size_t>(upper - first_keys_.begin() - 1) *
                kTermsPerBlock;
        end = begin + std::min(kTermsPerBlock, terms_.size() - begin);
    }

    return std::lower_bound(terms_.begin() + begin,
                            terms_.begin() + end,
                            key,
                            [](const Term& term, int64_t value) {
                                return term.key < value;
                            }) -
           terms_.begin();
}

std::optional<PostingCursor>
Int64Dictionary::PostingAt(size_t index) const {
    const auto& term = terms_[index];
    if (term.document_frequency == 1)
        return std::optional<PostingCursor>(std::in_place, term.min_docid);

    const auto start = index == 0 ? 0 : terms_[index - 1].posting_end;
    return std::optional<PostingCursor>(
        std::in_place,
        postings_.Bytes().subspan(start, term.posting_end - start),
        term.document_frequency,
        term.max_docid);
}

Int64Dictionary::RangeCursor
Int64Dictionary::Select(const avocet::Range<int64_t>& range) const {
    const auto lower_bound = [&](int64_t key) {
        const bool blocked = kind_ == DictionaryKind::SortedResident &&
                             terms_.size() > kResidentGlobalSearchMaxTerms;
        return terms_.begin() + LowerBound(key, blocked);
    };

    auto first = range.lower ? lower_bound(range.lower->value) : terms_.begin();
    auto last = range.upper ? lower_bound(range.upper->value) : terms_.end();
    if (range.lower && !range.lower->inclusive && first != terms_.end() &&
        first->key == range.lower->value)
        ++first;
    if (range.upper && range.upper->inclusive && last != terms_.end() &&
        last->key == range.upper->value)
        ++last;

    return RangeCursor(
        this, std::min(first, last) - terms_.begin(), last - terms_.begin());
}

std::optional<PostingCursor>
Int64Dictionary::RangeCursor::Next() {
    if (next_ == end_)
        return std::nullopt;
    return dictionary_->PostingAt(next_++);
}

void
Int64Dictionary::WriteComponents(ComponentSink& sink,
                                 milvus::OpContext* context) const {
    ValidateComponentSink(sink);
    WriteComponents(ComponentSinkWriter(sink), context);
}

void
Int64Dictionary::WriteComponents(const ComponentWriter& writer,
                                 milvus::OpContext* context) const {
    WriteComponent(
        writer,
        ComponentKind::Postings,
        [&](milvus::OutputStream& output) {
            for (size_t i = 0; i < terms_.size(); ++i) {
                CheckCancelled(context);
                if (terms_[i].document_frequency == 1)
                    continue;
                const auto start = i == 0 ? 0 : terms_[i - 1].posting_end;
                WriteBytes(output,
                           postings_.Bytes().subspan(
                               start, terms_[i].posting_end - start),
                           context);
            }
        },
        context);
    CheckCancelled(context);

    if (IsInlineDictionary(kind_)) {
        std::vector<TermDescriptor> descriptors(terms_.size());
        for (size_t i = 0; i < terms_.size(); ++i) {
            if (i % 4096 == 0)
                CheckCancelled(context);
            const auto& term = terms_[i];
            const auto start = i == 0 ? 0 : terms_[i - 1].posting_end;
            descriptors[i] = {term.key,
                              term.document_frequency,
                              term.min_docid,
                              term.max_docid,
                              term.document_frequency == 1
                                  ? Region{}
                                  : Region{start, term.posting_end - start}};
        }

        const auto metadata = EncodeInlineNumericDirectory(descriptors,
                                                           document_count_,
                                                           postings_.Size(),
                                                           key_type_,
                                                           kind_,
                                                           context);

        WriteComponent(
            writer,
            ComponentKind::Dictionary,
            [](milvus::OutputStream&) {},
            context);

        WriteComponent(
            writer,
            ComponentKind::IndexDirectory,
            [&](milvus::OutputStream& output) {
                WriteBytes(output, metadata, context);
            },
            context);
        return;
    }

    IndexDirectory directory{
        document_count_, terms_.size(), 0, 0, {}, key_type_};
    directory.kind = kind_;
    if (!terms_.empty())
        directory.max_key = terms_.back().key;
    directory.blocks.reserve(first_keys_.size());

    WriteComponent(
        writer,
        ComponentKind::Dictionary,
        [&](milvus::OutputStream& output) {
            std::vector<TermDescriptor> descriptors;
            descriptors.reserve(std::min(kTermsPerBlock, terms_.size()));
            for (size_t begin = 0; begin < terms_.size();) {
                CheckCancelled(context);
                const auto end =
                    begin + std::min(kTermsPerBlock, terms_.size() - begin);
                descriptors.clear();
                for (size_t i = begin; i < end; ++i) {
                    CheckCancelled(context);
                    const auto& term = terms_[i];
                    Region posting{0, 0};
                    if (term.document_frequency != 1) {
                        const auto start =
                            i == 0 ? 0 : terms_[i - 1].posting_end;
                        const auto length = term.posting_end - start;
                        posting = {directory.posting_bytes, length};
                        directory.posting_bytes += length;
                    }
                    descriptors.push_back({term.key,
                                           term.document_frequency,
                                           term.min_docid,
                                           term.max_docid,
                                           posting});
                }

                const auto block = EncodeInt64Block(
                    descriptors, document_count_, directory.posting_bytes);
                directory.compact_descriptors |= (block[10] & 2) != 0;
                directory.shifted_keys |= (block[10] & 4) != 0;
                WriteBytes(output, block, context);
                directory.blocks.push_back(
                    {terms_[begin].key,
                     {directory.dictionary_bytes, block.size()}});
                directory.dictionary_bytes += block.size();
                begin = end;
            }
        },
        context);

    WriteComponent(
        writer,
        ComponentKind::IndexDirectory,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, EncodeDirectory(directory), context);
        },
        context);
}

// Keep codec-specific fallback traversal with its owning reader.
template <NumericKey Key>
void
Int64Dictionary::Union(std::span<const Key> keys,
                       std::span<uint64_t> bitmap,
                       milvus::OpContext* context) const {
    for (const auto key : keys) {
        CheckCancelled(context);
        auto posting = Find(ToOrderKey(key));
        if (posting)
            AddPosting(*posting, bitmap, context);
    }
}

void
Int64Dictionary::UnionRange(const avocet::Range<int64_t>& range,
                            std::span<uint64_t> bitmap,
                            milvus::OpContext* context,
                            std::pmr::memory_resource*) const {
    auto terms = Select(range);
    while (auto posting = terms.Next()) AddPosting(*posting, bitmap, context);
}

template void
Int64Dictionary::Union<bool>(std::span<const bool>,
                             std::span<uint64_t>,
                             milvus::OpContext*) const;
template void
Int64Dictionary::Union<int8_t>(std::span<const int8_t>,
                               std::span<uint64_t>,
                               milvus::OpContext*) const;
template void
Int64Dictionary::Union<int16_t>(std::span<const int16_t>,
                                std::span<uint64_t>,
                                milvus::OpContext*) const;
template void
Int64Dictionary::Union<int32_t>(std::span<const int32_t>,
                                std::span<uint64_t>,
                                milvus::OpContext*) const;
template void
Int64Dictionary::Union<int64_t>(std::span<const int64_t>,
                                std::span<uint64_t>,
                                milvus::OpContext*) const;
template void
Int64Dictionary::Union<float>(std::span<const float>,
                              std::span<uint64_t>,
                              milvus::OpContext*) const;
template void
Int64Dictionary::Union<double>(std::span<const double>,
                               std::span<uint64_t>,
                               milvus::OpContext*) const;

}  // namespace avocet::detail
