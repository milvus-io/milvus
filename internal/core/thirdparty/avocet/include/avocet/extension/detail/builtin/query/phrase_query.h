// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <span>
#include "avocet/bitmap.h"
#include "avocet/extension/phrase_matcher.h"
#include <optional>
#include <type_traits>

namespace avocet::detail {
class ByteDictionaryView;
class CachedStorage;

struct ByteTermDescriptor;
void
DirectPhrase(const ByteDictionaryView& dictionary,
             std::span<const std::string_view> keys,
             PhraseMatcher& matcher,
             std::span<uint64_t> bitmap,
             std::optional<BitmapView> candidates,
             milvus::OpContext* context);

// Plan and execute bounded term payloads using byte-only decoders. Return false
// without I/O when the query needs the streaming path. Filtered queries load
// positions only after an admitted posting intersection; each position list must
// fit one slice so this reads no pages beyond the required group header's page.
// Descriptors are validated dictionary results and borrowed through the call.
bool
SmallPhrase(CachedStorage& storage,
            std::span<const ByteTermDescriptor> terms,
            size_t lead,
            uint64_t budget,
            PhraseMatcher& matcher,
            std::span<uint64_t> bitmap,
            std::optional<BitmapView> candidates,
            milvus::OpContext* context);

// Requires >=2 logical terms and a validated output/candidate bitmap.
// SingleCursor uses one posting for an eligible repeated pair.
// Cursors stay in query-clause order; start intersection with the lowest DF.
// Positions are opened only for common, admitted documents and released each row.
// The bulk factory receives occurrence requirements and the common docID. It
// opens positions in clause order, or returns false for insufficient counts.
// Optional prepare_postings batches follower groups for the current lead candidate.
// Optional read_posting/read_position handle buffered misses under query-owned I/O.
// Copy each nullable Seek result before advancing any cursor.
// Resident specializes unique terms; cached queries keep one loop to limit code growth.
template <bool PruneCounts,
          class Positions,
          bool SingleCursor = false,
          class Cursor,
          class MakePositions,
          class PreparePostings,
          class ReadPosting,
          class ReadPosition>
void
AddPhraseMatchesImpl(std::span<Cursor> postings,
                     size_t lead,
                     PhraseMatcher& matcher,
                     MakePositions make_positions,
                     std::span<uint64_t> bitmap,
                     std::optional<BitmapView> candidates,
                     milvus::OpContext* context,
                     std::span<const uint64_t> minimum,
                     PreparePostings prepare_postings,
                     ReadPosting read_posting,
                     ReadPosition read_position) {
    std::pmr::vector<Positions> positions(matcher.MemoryResource());
    positions.reserve(postings.size());
    const auto seek = [&](size_t clause, uint32_t target) {
        if constexpr (std::is_same_v<ReadPosting, std::nullptr_t>)
            return postings[clause].Seek(target);
        else {
            if (const auto document = postings[clause].SeekBuffered(target))
                return document;
            return read_posting(postings[clause], target);
        }
    };

    const auto first = seek(lead, 0);
    if (!first)
        return;

    uint32_t document = *first;
    while (true) {
        CheckCancelled(context);
        if constexpr (!SingleCursor &&
                      !std::is_same_v<PreparePostings, std::nullptr_t>)
            prepare_postings(document);
        bool common = true;
        for (size_t i = 0; i < postings.size(); ++i) {
            if (i == lead)
                continue;
            const auto found = seek(i, document);
            CheckCancelled(context);
            if (!found)
                return;
            if (*found > document) {
                const auto advanced = seek(lead, *found);
                if (!advanced)
                    return;
                document = *advanced;
                common = false;
                break;
            }
        }

        if (!common)
            continue;

        // Open positions only after every posting agrees and the external filter admits the row.
        const auto bit = candidates ? candidates->bit_offset + document : 0;
        if (!candidates || ((candidates->words[bit / 64] >> (bit % 64)) & 1)) {
            const bool possible =
                make_positions.template operator()<PruneCounts, SingleCursor>(
                    positions, minimum, document);
            CheckCancelled(context);
            if (possible) {
                bool match;
                if constexpr (SingleCursor)
                    match = matcher.MatchesSingleCursor(
                        positions.front(), context, read_position);
                else
                    match = matcher.Matches(
                        std::span(positions), context, read_position);
                if (match)
                    bitmap[document / 64] |= uint64_t{1} << (document % 64);
            }

            // Release this row's position leases before opening the next candidate.
            positions.clear();
        }

        if (document == UINT32_MAX)
            return;
        const auto advanced = seek(lead, document + 1);
        if (!advanced)
            return;
        document = *advanced;
    }
}

// Dispatch once per query without changing the ordinary loop's inlining budget.
template <class Positions,
          class Cursor,
          class MakePositions,
          class PreparePostings,
          class ReadPosting,
          class ReadPosition>
FOLLY_NOINLINE void
AddSingleCursorPairMatches(std::span<Cursor> postings,
                           PhraseMatcher& matcher,
                           MakePositions make_positions,
                           std::span<uint64_t> bitmap,
                           std::optional<BitmapView> candidates,
                           milvus::OpContext* context,
                           std::span<const uint64_t> minimum,
                           PreparePostings prepare_postings,
                           ReadPosting read_posting,
                           ReadPosition read_position) {
    AddPhraseMatchesImpl<true, Positions, true>(postings.first(1),
                                                0,
                                                matcher,
                                                std::move(make_positions),
                                                bitmap,
                                                candidates,
                                                context,
                                                minimum.first(1),
                                                std::move(prepare_postings),
                                                std::move(read_posting),
                                                std::move(read_position));
}

template <class Positions,
          bool SplitLoops = false,
          class Cursor,
          class MakePositions,
          class PreparePostings = std::nullptr_t,
          class ReadPosting = std::nullptr_t,
          class ReadPosition = std::nullptr_t>
void
AddBatchedPhraseMatches(std::span<Cursor> postings,
                        size_t lead,
                        PhraseMatcher& matcher,
                        MakePositions make_positions,
                        std::span<uint64_t> bitmap,
                        std::optional<BitmapView> candidates,
                        milvus::OpContext* context,
                        PreparePostings prepare_postings = nullptr,
                        ReadPosting read_posting = nullptr,
                        ReadPosition read_position = nullptr) {
    const auto minimum = matcher.MinimumOccurrences();
    if (!minimum.empty() && minimum.size() != postings.size())
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet phrase posting count differs from query");

    if (matcher.IsSingleCursorPair()) {
        AddSingleCursorPairMatches<Positions>(postings,
                                              matcher,
                                              std::move(make_positions),
                                              bitmap,
                                              candidates,
                                              context,
                                              minimum,
                                              std::move(prepare_postings),
                                              std::move(read_posting),
                                              std::move(read_position));
        return;
    }

    if constexpr (SplitLoops) {
        if (minimum.empty()) {
            AddPhraseMatchesImpl<false, Positions>(postings,
                                                   lead,
                                                   matcher,
                                                   std::move(make_positions),
                                                   bitmap,
                                                   candidates,
                                                   context,
                                                   {},
                                                   std::move(prepare_postings),
                                                   std::move(read_posting),
                                                   std::move(read_position));
            return;
        }
    }

    AddPhraseMatchesImpl<true, Positions>(postings,
                                          lead,
                                          matcher,
                                          std::move(make_positions),
                                          bitmap,
                                          candidates,
                                          context,
                                          minimum,
                                          std::move(prepare_postings),
                                          std::move(read_posting),
                                          std::move(read_position));
}

// Adapt existing per-clause factories while sharing intersection and candidate logic.
template <class Positions,
          bool SplitLoops = false,
          class Cursor,
          class MakePositions,
          class PreparePostings = std::nullptr_t>
void
AddPhraseMatches(std::span<Cursor> postings,
                 size_t lead,
                 PhraseMatcher& matcher,
                 MakePositions make_positions,
                 std::span<uint64_t> bitmap,
                 std::optional<BitmapView> candidates,
                 milvus::OpContext* context,
                 PreparePostings prepare_postings = nullptr) {
    auto open_all = [make_positions = std::move(make_positions),
                     count = postings.size(),
                     context]<bool PruneCounts, bool SingleCursor>(
                        auto& positions,
                        std::span<const uint64_t> minimum,
                        uint32_t document) mutable {
        const auto size = SingleCursor ? size_t{1} : count;
        for (size_t i = 0; i < size; ++i) {
            CheckCancelled(context);
            uint64_t required = 1;
            if constexpr (PruneCounts) {
                if (!minimum.empty())
                    required = minimum[i];
            }
            if (!make_positions.template operator()<PruneCounts, SingleCursor>(
                    positions, i, required, document))
                return false;
        }
        return true;
    };

    AddBatchedPhraseMatches<Positions, SplitLoops>(postings,
                                                   lead,
                                                   matcher,
                                                   std::move(open_all),
                                                   bitmap,
                                                   candidates,
                                                   context,
                                                   std::move(prepare_postings));
}
}  // namespace avocet::detail
