// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/phrase_query.h"
#include "base/error.h"
#include "dictionary/byte_dictionary_view.h"
#include "storage/cached_storage.h"
#include "position/cached_positions.h"
#include "position/document_positions.h"
#include "position/position_list.h"
#include "posting/posting_list.h"
#include "storage/query_batch.h"

namespace avocet::detail {

namespace {
// Plan complete payloads before I/O; filtered queries must not fetch extra position slices.
bool
PlanSmallPhrase(CachedStorage& storage,
                std::span<const ByteTermDescriptor> terms,
                uint64_t budget,
                milvus::OpContext* context,
                bool filtered,
                std::pmr::vector<ByteRange>& ranges) {
    const uint64_t position_slices = filtered ? 1 : 2;
    for (const auto& term : terms) {
        CheckCancelled(context);
        if (!term.positions ||
            term.positions->length > position_slices * kSliceBytes ||
            term.posting.length > 2 * kSliceBytes)
            return false;
    }

    ranges.reserve(2 * terms.size());
    for (const auto& term : terms) {
        if (term.document_frequency > 1)
            ranges.push_back(storage.SliceWindow(
                {2, term.posting.offset, term.posting.length}));
        ranges.push_back(storage.SliceWindow(
            {3, term.positions->offset, term.positions->length}));
    }
    std::sort(ranges.begin(), ranges.end(), [](ByteRange a, ByteRange b) {
        return a.entry < b.entry || (a.entry == b.entry && a.offset < b.offset);
    });

    uint64_t bytes = 0, until = 0;
    size_t entry = SIZE_MAX;
    for (const auto range : ranges) {
        CheckCancelled(context);
        if (SliceCount(range) > (range.entry == 3 ? position_slices : 2))
            return false;
        if (range.entry != entry) {
            entry = range.entry;
            until = 0;
        }
        const auto end = range.offset + range.length;
        if (end <= until)
            continue;
        const auto begin = std::max(range.offset, until);

        // Window overlap ends at a slice boundary, except at the entry end.
        const auto length = end - begin;
        const auto added =
            length % kSliceBytes
                ? storage.SlicePinBytes({range.entry, begin, length})
                : length;
        if (added > budget - bytes)
            return false;
        bytes += added;
        until = end;
    }
    return true;
}

// Borrow immutable bytes from the engine or a query lease; never load or copy payloads.
template <bool CheckBounds = false>
class DirectPosting {
 public:
    DirectPosting(std::span<const uint8_t> bytes,
                  const ByteTermDescriptor& term,
                  milvus::OpContext* context,
                  std::pmr::memory_resource& memory)
        : term_(term),
          shared_(nullptr,
                  SharedPositionReaderOwner::deleter_type(
                      std::pmr::polymorphic_allocator<SharedPositionReader>(
                          &memory))) {
        if (term.document_frequency > 1)
            cursor_.emplace(bytes,
                            term.document_frequency,
                            term.max_docid,
                            term.positions->length,
                            context);
    }

    // Borrowed until this cursor is advanced, moved or destroyed.
    const uint32_t*
    Seek(uint32_t target) {
        if (cursor_) {
            const auto found = cursor_->Seek(target);
            if constexpr (CheckBounds) {
                if (found &&
                    (*found < term_.min_docid || *found > term_.max_docid ||
                     (*cursor_->Ordinal() == 0 && *found != term_.min_docid)))
                    ThrowError(milvus::DataFormatBroken,
                               "Avocet posting docID disagrees with its term");
            }
            return found;
        }
        if (target > term_.max_docid)
            ended_ = true;
        return ended_ ? nullptr : &term_.max_docid;
    }

    uint64_t
    Ordinal() const {
        return cursor_ ? *cursor_->Ordinal() : 0;
    }

    Region
    PositionGroup() const {
        return cursor_ ? *cursor_->CurrentPositionGroup()
                       : Region{0, term_.positions->length};
    }

    // Inspect only the current document's count before any position-body decode.
    uint64_t
    PositionCount(std::span<const uint8_t> positions) {
        const auto region = PositionGroup();
        const auto bytes = positions.subspan(region.offset, region.length);
        return !bytes.empty() && bytes[0] == 0x43
                   ? SharedReader(bytes).Count(Ordinal() % 256)
                   : PositionDocument(bytes).count;
    }

    DocumentPositions
    PositionDocument(std::span<const uint8_t> bytes) {
        const auto ordinal = Ordinal();
        const auto group = ordinal / 256;
        if (!position_group_ || group != position_group_ordinal_) {
            const auto documents =
                std::min(uint64_t{256}, term_.document_frequency - group * 256);

            // Dictionary bytes remain immutable for this query.
            position_group_.emplace(
                bytes.first(DocumentPositionHeaderSize(bytes, documents)),
                bytes.size(),
                documents);
            position_group_ordinal_ = group;
        }
        return position_group_->Document(ordinal % 256);
    }

    // The group reader owns reusable raw deltas; cursors copy their own document positions.
    SharedPositionReader&
    SharedReader(std::span<const uint8_t> bytes) {
        const auto ordinal = Ordinal();
        const auto group = ordinal / 256;
        if (!shared_ || group != shared_group_) {
            const auto documents =
                std::min(uint64_t{256}, term_.document_frequency - group * 256);
            shared_.reset();
            shared_.reset(
                folly::allocate_unique<SharedPositionReader>(
                    shared_.get_deleter().get_allocator(),
                    bytes.first(DocumentPositionHeaderSize(bytes, documents)),
                    bytes.size(),
                    documents)
                    .release());
            shared_group_ = group;
        }
        return *shared_;
    }

 private:
    const ByteTermDescriptor& term_;
    std::optional<PostingCursor> cursor_;
    std::optional<DocumentPositionGroupView> position_group_;
    uint64_t position_group_ordinal_ = UINT64_MAX;
    bool ended_ = false;
    SharedPositionReaderOwner shared_;
    uint64_t shared_group_ = UINT64_MAX;
};

class DirectPositions {
 public:
    template <bool CheckBounds>
    DirectPositions(std::span<const uint8_t> positions,
                    DirectPosting<CheckBounds>& posting,
                    milvus::OpContext* context) {
        const auto region = posting.PositionGroup();
        const auto bytes = positions.subspan(region.offset, region.length);
        if (!bytes.empty() && bytes[0] == 0x43) {
            OpenShared(bytes, posting, context);
            return;
        }

        const auto document = posting.PositionDocument(bytes);
        if (document.count > 1)
            cursor_.emplace(
                bytes.subspan(document.list.offset, document.list.length),
                document.count,
                document.last,
                context,
                document.encoding);
        else
            inline_position_ = document.last;
    }

    uint64_t
    Count() const noexcept {
        return cursor_ ? cursor_->Count() : 1;
    }

    // Borrowed until this cursor is advanced, moved or destroyed.
    const uint32_t*
    Seek(uint32_t target) {
        if (cursor_)
            return cursor_->Seek(target);
        if (inline_position_ && target > *inline_position_)
            inline_position_.reset();
        return inline_position_ ? &*inline_position_ : nullptr;
    }

 private:
    // Keep shared group setup out of the ordinary constructor's hot path.
    template <bool CheckBounds>
    FOLLY_NOINLINE void
    OpenShared(std::span<const uint8_t> bytes,
               DirectPosting<CheckBounds>& posting,
               milvus::OpContext* context) {
        cursor_.emplace(posting.SharedReader(bytes),
                        posting.Ordinal() % 256,
                        bytes,
                        context);
    }

    std::optional<PositionCursor> cursor_;
    std::optional<uint32_t> inline_position_;
};
}  // namespace

void
DirectPhrase(const ByteDictionaryView& dictionary,
             std::span<const std::string_view> keys,
             PhraseMatcher& matcher,
             std::span<uint64_t> bitmap,
             std::optional<BitmapView> candidates,
             milvus::OpContext* context) {
    auto* memory = matcher.MemoryResource();
    std::pmr::vector<ByteTermDescriptor> terms(memory);
    terms.reserve(keys.size());
    size_t lead = 0;
    for (const auto key : keys) {
        CheckCancelled(context);
        const auto term = dictionary.Find(key, context);
        if (!term)
            return;
        terms.push_back(*term);
        if (term->document_frequency < terms[lead].document_frequency)
            lead = terms.size() - 1;
    }

    std::pmr::vector<DirectPosting<>> postings(memory);
    postings.reserve(terms.size());
    for (const auto& term : terms)
        postings.emplace_back(dictionary.PostingData().subspan(
                                  term.posting.offset, term.posting.length),
                              term,
                              context,
                              *memory);

    const auto position_bytes = dictionary.PositionData();
    AddPhraseMatches<DirectPositions, true>(
        std::span(postings),
        lead,
        matcher,
        [&]<bool PruneCounts, bool>(
            auto& positions, size_t i, uint64_t minimum, uint32_t) {
            positions.emplace_back(
                position_bytes.subspan(terms[i].positions->offset,
                                       terms[i].positions->length),
                postings[i],
                context);
            if constexpr (PruneCounts)
                return positions.back().Count() >= minimum;
            return true;
        },
        bitmap,
        candidates,
        context);
}

bool
SmallPhrase(CachedStorage& storage,
            std::span<const ByteTermDescriptor> terms,
            size_t lead,
            uint64_t budget,
            PhraseMatcher& matcher,
            std::span<uint64_t> bitmap,
            std::optional<BitmapView> candidates,
            milvus::OpContext* context) {
    auto* memory = matcher.MemoryResource();
    std::pmr::vector<ByteRange> ranges(memory);
    if (!PlanSmallPhrase(
            storage, terms, budget, context, candidates.has_value(), ranges))
        return false;

    const auto position_begin =
        std::lower_bound(
            ranges.begin(),
            ranges.end(),
            size_t{3},
            [](ByteRange range, size_t entry) { return range.entry < entry; }) -
        ranges.begin();
    const auto lease =
        storage.Prepare(candidates ? std::span(ranges).first(position_begin)
                                   : std::span(ranges),
                        budget,
                        context);

    std::optional<ReadLease> position_lease;
    std::pmr::vector<DirectPosting<true>> postings(memory);
    std::pmr::vector<std::span<const uint8_t>> position_bytes(memory);
    postings.reserve(terms.size());
    position_bytes.reserve(terms.size());
    for (const auto& term : terms) {
        CheckCancelled(context);
        const auto bytes =
            term.document_frequency == 1
                ? std::span<const uint8_t>{}
                : lease.Bytes({2, term.posting.offset, term.posting.length});
        postings.emplace_back(bytes, term, context, *memory);
    }

    AddBatchedPhraseMatches<DirectPositions, true>(
        std::span(postings),
        lead,
        matcher,
        [&]<bool PruneCounts, bool SingleCursor>(
            auto& positions, std::span<const uint64_t> minimum, uint32_t) {
            if (position_bytes.empty()) {
                if (candidates)
                    position_lease.emplace(storage.Prepare(
                        std::span(ranges).subspan(position_begin),
                        budget,
                        context));
                const auto& ready = candidates ? *position_lease : lease;
                for (const auto& term : terms) {
                    CheckCancelled(context);
                    position_bytes.push_back(ready.Bytes(
                        {3, term.positions->offset, term.positions->length}));
                }
            }

            if constexpr (PruneCounts) {
                if (!minimum.empty() &&
                    !matcher.HasRequiredOccurrences(
                        [&](size_t i) {
                            // The repeated-pair loop positions only cursor zero.
                            const auto clause = SingleCursor ? size_t{0} : i;
                            return postings[clause].PositionCount(
                                position_bytes[clause]);
                        },
                        context))
                    return false;
            }

            const auto count = SingleCursor ? size_t{1} : postings.size();
            for (size_t i = 0; i < count; ++i) {
                CheckCancelled(context);
                positions.emplace_back(position_bytes[i], postings[i], context);
            }
            return true;
        },
        bitmap,
        candidates,
        context);
    return true;
}

}  // namespace avocet::detail
