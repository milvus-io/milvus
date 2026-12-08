// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/and_query.h"
#include "dictionary/byte_dictionary_view.h"
#include "posting/posting_reads.h"
#include "query/conjunction_bitmap.h"
#include "base/context.h"
#include <algorithm>
#include <array>

namespace avocet::detail {
namespace {
size_t
Lead(std::span<const ByteTermDescriptor> terms) {
    return std::min_element(terms.begin(),
                            terms.end(),
                            [](const auto& a, const auto& b) {
                                return a.document_frequency <
                                       b.document_frequency;
                            }) -
           terms.begin();
}

// Seek results are copied before advancing cursors. One exhausted list ends AND.
template <class LeadBatch, class Seek, class Prepare>
void
SparseAnd(size_t count,
          size_t lead,
          std::span<uint64_t> output,
          milvus::OpContext* context,
          LeadBatch batch,
          Seek seek,
          Prepare prepare) {
    std::span<const uint32_t> candidates;
    const auto seek_lead = [&](uint32_t target) -> std::optional<uint32_t> {
        if (!candidates.empty() && candidates.front() < target)
            candidates = candidates.subspan(1);
        if (!candidates.empty() && candidates.front() < target)
            candidates = std::span(
                std::lower_bound(candidates.begin(), candidates.end(), target),
                candidates.end());
        if (candidates.empty())
            candidates = batch(target);
        return candidates.empty() ? std::nullopt
                                  : std::optional(candidates.front());
    };

    auto found = seek_lead(0);
    if (!found)
        return;

    uint32_t doc = *found;
    while (true) {
        CheckCancelled(context);
        prepare(doc);
        bool common = true;
        for (size_t i = 0; i < count; ++i) {
            if (i == lead)
                continue;
            if (i % 256 == 0)
                CheckCancelled(context);
            found = seek(i, doc);
            if (!found)
                return;

            // A follower skips every lead document below its hit; restart from that lower bound.
            if (*found > doc) {
                found = seek_lead(*found);
                if (!found)
                    return;
                doc = *found;
                common = false;
                break;
            }
        }

        if (!common)
            continue;
        output[doc / 64] |= uint64_t{1} << (doc % 64);
        if (doc == UINT32_MAX)
            return;

        found = seek_lead(doc + 1);
        if (!found)
            return;
        doc = *found;
    }
}
}  // namespace

bool
DenseConjunction(std::span<const ByteTermDescriptor> terms) {
    uint64_t minimum = UINT64_MAX, maximum = 0;
    for (const auto& term : terms) {
        minimum = std::min(minimum, term.document_frequency);
        maximum = std::max(maximum, term.document_frequency);
    }
    return minimum > 1 && minimum * 16 >= maximum;
}

void
DirectConjunction(const ByteDictionaryView& dictionary,
                  std::span<const std::string_view> keys,
                  std::span<uint64_t> output,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory) {
    std::pmr::vector<ByteTermDescriptor> terms(memory);
    terms.reserve(keys.size());
    uint32_t first = 0, last = UINT32_MAX;
    for (const auto key : keys) {
        CheckCancelled(context);
        const auto term = dictionary.Find(key, context);
        if (!term)
            return;
        first = std::max(first, term->min_docid);
        last = std::min(last, term->max_docid);
        terms.push_back(*term);
    }
    if (first > last)
        return;

    const auto cursor = [&](const auto& term) {
        if (term.document_frequency == 1)
            return PostingCursor(term.min_docid);
        return PostingCursor(dictionary.PostingData().subspan(
                                 term.posting.offset, term.posting.length),
                             term.document_frequency,
                             term.max_docid,
                             term.positions
                                 ? std::optional(term.positions->length)
                                 : std::nullopt,
                             context);
    };

    const auto lead = Lead(terms);
    const auto intersect = [&](auto& postings) {
        SparseAnd(
            postings.size(),
            lead,
            output,
            context,
            [&](uint32_t target) { return postings[lead].SeekBatch(target); },
            [&](size_t i, uint32_t target) -> std::optional<uint32_t> {
                const auto* doc = postings[i].Seek(target);
                return doc ? std::optional(*doc) : std::nullopt;
            },
            [](uint32_t) {});
    };
    // Comparable frequencies can still be sparse in the document domain.
    if (terms.size() == 2 && terms[lead].document_frequency < output.size()) {
        std::array postings{cursor(terms[0]), cursor(terms[1])};
        intersect(postings);
    } else if (DenseConjunction(terms)) {
        ConjunctionBitmap result(output, context);
        for (size_t ordinal = 0; ordinal < terms.size(); ++ordinal) {
            const size_t clause = ordinal == 0      ? lead
                                  : ordinal == lead ? 0
                                                    : ordinal;
            auto posting = cursor(terms[clause]);
            while (true) {
                CheckCancelled(context);
                const auto docs = posting.NextBatch();
                if (docs.empty())
                    break;
                result.Collect(clause, docs);
            }
        }
        result.Finish();
    } else {
        std::pmr::vector<PostingCursor> postings(memory);
        postings.reserve(terms.size());
        for (const auto& term : terms) {
            CheckCancelled(context);
            postings.push_back(cursor(term));
        }

        intersect(postings);
    }
}

void
CachedConjunction(CachedStorage& storage,
                  uint64_t posting_bytes,
                  std::span<const ByteTermDescriptor> terms,
                  std::span<uint64_t> output,
                  uint64_t budget,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory) {
    const auto lead = Lead(terms);
    auto postings = PostingReads::OpenBatch(
        storage, posting_bytes, terms, budget, context, *memory);
    auto through =
        PostingReads::PrepareInitialSeekBatch(postings, lead, *memory);

    const auto seek = [&](size_t i,
                          uint32_t target) -> std::optional<uint32_t> {
        auto& cursor = postings[i];
        if (const auto doc = cursor.SeekBuffered(target))
            return doc;

        const auto plan = cursor.PlanSeek(target);
        if (!plan)
            return std::nullopt;
        cursor.DecodeGroup(
            plan->group,
            storage.Prepare(std::array{plan->range}, budget, context));
        return cursor.SeekBuffered(target);
    };

    SparseAnd(
        postings.size(),
        lead,
        output,
        context,
        [&](uint32_t target) -> std::span<const uint32_t> {
            if (!seek(lead, target))
                return {};
            return postings[lead].SeekBatchBuffered(target);
        },
        seek,
        [&](uint32_t target) {
            if (!through || target > *through)
                through = PostingReads::PrepareSeekBatch(
                    postings, lead, target, *memory);
        });
}
}  // namespace avocet::detail
