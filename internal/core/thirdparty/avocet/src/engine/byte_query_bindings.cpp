// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/byte_query.h"
#include "dictionary/byte_dictionary_view.h"
#include "query/byte_query_source_impl.h"
#include "query/query_bitmap.h"
#include "query/and_query.h"
#include "query/phrase_query.h"
#include "query/match_counter.h"
#include "dictionary/matching/levenshtein_automaton.h"
#include "base/context.h"
#include <algorithm>

namespace avocet::detail {
namespace {
void
AddTerm(const ByteDictionaryView& dictionary,
        const ByteTermDescriptor& term,
        std::span<uint64_t> bitmap,
        milvus::OpContext* context) {
    CheckCancelled(context);
    if (term.document_frequency == 1) {
        bitmap[term.max_docid / 64] |= uint64_t{1} << (term.max_docid % 64);
    } else {
        PostingCursor cursor(
            dictionary.PostingData().subspan(term.posting.offset,
                                             term.posting.length),
            term.document_frequency,
            term.max_docid,
            term.positions ? std::optional<uint64_t>(term.positions->length)
                           : std::nullopt,
            context);
        AddPosting(cursor, bitmap, context);
    }
}
}  // namespace

template <>
ByteQuerySource
ByteQuerySource::Bind(const ByteDictionaryView& reader) {
    static constexpr Operations operations{
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource*) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            for (const auto key : keys) {
                CheckCancelled(context);
                if (auto term = index.Find(key, context))
                    AddTerm(index, *term, bitmap, context);
            }
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            DirectConjunction(index, keys, bitmap, context, memory);
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           std::span<uint64_t> bitmap,
           MatchCounter& counts,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            std::pmr::vector<std::string_view> sorted_keys(
                keys.begin(), keys.end(), memory);
            std::sort(sorted_keys.begin(), sorted_keys.end());
            for (size_t i = 0; i < sorted_keys.size();) {
                CheckCancelled(context);
                const auto key = sorted_keys[i];
                const auto first = i++;
                while (i < sorted_keys.size() && sorted_keys[i] == key) {
                    if (i % 4096 == 0)
                        CheckCancelled(context);
                    ++i;
                }

                const auto term = index.Find(key, context);
                if (!term)
                    continue;
                const auto weight = static_cast<uint32_t>(
                    std::min<size_t>(i - first, UINT32_MAX));
                const auto add = [&](uint32_t doc) {
                    if (counts.Add(doc, weight))
                        bitmap[doc / 64] |= uint64_t{1} << (doc % 64);
                };
                if (term->document_frequency == 1)
                    add(term->max_docid);
                else {
                    PostingCursor cursor(
                        index.PostingData().subspan(term->posting.offset,
                                                    term->posting.length),
                        term->document_frequency,
                        term->max_docid,
                        term->positions
                            ? std::optional<uint64_t>(term->positions->length)
                            : std::nullopt,
                        context);
                    while (true) {
                        CheckCancelled(context);
                        const auto documents = cursor.NextBatch();
                        if (documents.empty())
                            break;
                        counts.Collect(documents, weight, bitmap);
                    }
                }
            }
        },
        [](const void* value,
           const avocet::Range<std::string_view>& range,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           const KeyFilter& filter,
           PrefixFilter prefix_filter,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            auto cursor = index.Select(range, context, memory);
            while (auto term = cursor.Next(filter, prefix_filter))
                AddTerm(index, *term, bitmap, context);
        },
        [](const void* value,
           std::span<const std::string_view> keys,
           PhraseMatcher& matcher,
           std::span<uint64_t> bitmap,
           std::optional<BitmapView> candidates,
           milvus::OpContext* context) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            DirectPhrase(index, keys, matcher, bitmap, candidates, context);
        },
        [](const void* value,
           std::span<const LevenshteinAutomaton> automata,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context,
           std::pmr::memory_resource* memory) {
            const auto& index = *static_cast<const ByteDictionaryView*>(value);
            auto cursor = index.Intersect(automata, context, memory);
            while (const auto term = cursor.Next())
                AddTerm(index, *term, bitmap, context);
        },
    };
    const bool supports_intersection = reader.SupportsIntersection();
    return {&reader,
            reader.DocumentCount(),
            reader.KeyType(),
            reader.HasPositions(),
            supports_intersection,
            operations};
}
ByteQueryExecutor::ByteQueryExecutor(const ByteDictionaryView& dictionary,
                                     milvus::OpContext* context,
                                     std::pmr::memory_resource* memory)
    : ByteQueryExecutor(ByteQuerySource::Bind(dictionary), context, memory) {
}
}  // namespace avocet::detail
