// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <optional>
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/detail/error.h"
#include "avocet/extension/detail/context.h"
#include "avocet/extension/detail/builtin/position/document_positions.h"
#include "avocet/extension/detail/builtin/position/position_list.h"
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include <algorithm>
#include <memory_resource>

namespace avocet::detail {
/** @brief Forward positions for one posting document, read from cache entry 3.
 * Borrows storage/context for its lifetime. Shares an already pinned window if it
 * covers the complete list; otherwise owns a list-header and at most one group
 * lease, each limited by max_batch_bytes. PositionReads prepares the document
 * reference and selected list header before construction. Shared groups validate at most
 * 256 positions into cursor-owned storage and retain no body leases. Cache slices may also
 * contain neighboring documents. Independent cursors may share storage concurrently.
 * Discard after any exception or move; the destination owns the moved leases.
 */
class CachedPositionCursor {
 public:
    CachedPositionCursor(CachedPositionCursor&&) noexcept = default;
    CachedPositionCursor(const CachedPositionCursor&) = delete;
    CachedPositionCursor&
    operator=(const CachedPositionCursor&) = delete;

    // Occurrences in this document, including duplicates.
    uint64_t
    Count() const noexcept {
        return count_;
    }

    // Consume retained bytes only; empty means a missing group or sticky EOF.
    std::optional<uint32_t>
    NextBuffered();

    // Current or next position >= target; never rewind, including after EOF.
    // Duplicates and UINT32_MAX remain valid positions. Copy the borrowed value
    // before another advance, move or destruction; it may point into decoder scratch.
    const uint32_t*
    SeekBuffered(uint32_t target) {
        CheckCancelled(context_);
        if (count_ == 1) {
            if (inline_state_ == InlineState::End || target > last_) {
                inline_state_ = InlineState::End;
                return nullptr;
            }
            inline_state_ = InlineState::At;
            return &last_;
        }

        if (cursor_) {
            if (const auto* value = cursor_->Seek(target))
                return value;
        }

        ReleaseConsumedGroup(target);
        return nullptr;
    }

    struct ReadRequest {
        uint64_t group;
        ByteRange range;
    };

    // Call after the corresponding buffered advance returns empty, with the same target.
    // No I/O, allocation or advancement; empty means EOF. Cancellation may throw.
    std::optional<ReadRequest>
    PlanNext() const;
    std::optional<ReadRequest>
    PlanSeek(uint32_t target) const;

    // Consume the current plan's prepared group without storage access; owns its pins.
    // The cursor must not advance between planning and consumption.
    void
    DecodeGroup(uint64_t index, ReadLease lease);

    bool
    HasLazyGroups() const noexcept {
        return layout_.has_value();
    }

    // Whether Seek needs a new group lease; retained bytes and EOF need none.
    bool
    NeedsGroup(uint32_t target) const noexcept {
        return layout_ && (!cursor_ || target > cursor_->Last()) &&
               target <= last_ && next_group_ < layout_->GroupCount();
    }

    // Forward metadata bound iff every target hits the same group (or retained
    // bytes). Empty at EOF; no decoding, reads, allocation or state changes.
    std::optional<uint32_t>
    SeekUpperBound(uint32_t minimum, uint32_t maximum) const;

 private:
    // Query reads inspect the borrowed binding; data state uses plan/decode APIs.
    friend struct PositionReads;
    friend class CachedPositionReader;

    // The validated record is copied; no bytes are borrowed from the reader.
    CachedPositionCursor(CachedStorage& storage,
                         DocumentPositions document,
                         uint64_t group_start,
                         uint64_t max_batch_bytes,
                         milvus::OpContext* context,
                         const std::shared_ptr<ReadLease>& window,
                         ByteRange window_range,
                         std::optional<ReadLease> body);

    // Own decoded shared positions; no dependency on the originating reader/header.
    template <class ReadBlock>
    CachedPositionCursor(CachedStorage& storage,
                         SharedPositionReader& reader,
                         size_t ordinal,
                         ReadBlock&& read_block,
                         uint64_t max_batch_bytes,
                         milvus::OpContext* context)
        : storage_(storage),
          max_batch_bytes_(max_batch_bytes),
          context_(context),
          cursor_(std::in_place,
                  reader,
                  ordinal,
                  std::forward<ReadBlock>(read_block),
                  context) {
        count_ = cursor_->Count();
        last_ = cursor_->Last();
        if (count_ == 1)
            cursor_.reset();
    }

    // Keep lease release and EOF bookkeeping outside the retained-value hot path.
    void
    ReleaseConsumedGroup(uint32_t target);

    // Requires a list header; returns GroupCount for EOF without changing state.
    uint64_t
    FindGroup(uint32_t target) const;
    CachedStorage& storage_;
    const uint64_t max_batch_bytes_;
    milvus::OpContext* const context_;
    Region list_{};
    uint64_t count_ = 0, next_group_ = 0;
    uint32_t last_ = 0;
    enum class InlineState { Before, At, End };
    InlineState inline_state_ = InlineState::Before;

    // Borrowers are destroyed before their backing leases.
    std::shared_ptr<ReadLease> window_;
    std::optional<ReadLease> header_;
    std::optional<PositionListLayout> layout_;
    std::optional<ReadLease> group_;
    std::optional<PositionCursor> cursor_;
};

/** @brief Query-local position reader for one immutable term.
 * Retains the slices covering the current document-group header and its validated view.
 * Each lease obeys max_batch_bytes; independent lists remain lazy. Shared groups
 * reuse one decoded block across documents and copy each requested document.
 * Borrows storage/context/memory; they must outlive this reader and returned cursors.
 * Discard after an exception or move. Returned cursors own/share their leases and
 * can outlive this reader or a group change.
 */
class CachedPositionReader {
 public:
    CachedPositionReader(
        CachedStorage& storage,
        uint64_t position_bytes,
        const ByteTermDescriptor& term,
        uint64_t max_batch_bytes,
        milvus::OpContext* context,
        std::pmr::memory_resource& memory = *std::pmr::get_default_resource());
    CachedPositionReader(CachedPositionReader&&) noexcept = default;
    CachedPositionReader(const CachedPositionReader&) = delete;
    CachedPositionReader&
    operator=(const CachedPositionReader&) = delete;

    struct GroupRequest {
        uint64_t ordinal;
        Region group;
    };

    // Occurrence count from validated group metadata; payloads remain unopened/unvalidated.
    // Requires the matching header prepared by PositionReads; never performs I/O.
    uint64_t
    Count(uint64_t ordinal, Region group) const;

 private:
    friend struct PositionReads;

    void
    ValidateGroup(uint64_t ordinal, Region group) const {
        CheckCancelled(context_);
        if (ordinal >= document_frequency_)
            ThrowError(milvus::UnexpectedError,
                       "Avocet position document ordinal exceeds term DF");
        if (group.offset > positions_.length ||
            group.length > positions_.length - group.offset)
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet position group is outside its term or component");
    }

    bool
    HasGroup(uint64_t ordinal, Region group) const noexcept {
        return (view_ || shared_) && ordinal / 256 == group_ordinal_ &&
               group.offset == group_.offset && group.length == group_.length;
    }

    // Headers are prepared. Empty means opening can reuse retained pins.
    ByteRange
    OpenRange(uint64_t ordinal) const;

    // Consume retained header bytes and the planned body lease; never access storage.
    CachedPositionCursor
    OpenPrepared(uint64_t ordinal, std::optional<ReadLease> body);

    struct HeaderPlan {
        ByteRange range, window;
        bool probe;
    };

    size_t
    GroupDocumentCount(uint64_t ordinal) const {
        return std::min(uint64_t{256},
                        document_frequency_ - (ordinal / 256) * 256);
    }

    HeaderPlan
    PlanHeader(GroupRequest request) const;
    void
    ResetGroup();

    // Inspect the pinned format prefix; return whether the complete header needs more slices.
    bool
    ExtendHeader(HeaderPlan& plan, GroupRequest request) const;
    void
    DecodeHeader(const HeaderPlan& plan, GroupRequest request);
    CachedStorage& storage_;
    const uint64_t document_frequency_;
    const Region positions_;
    const uint64_t max_batch_bytes_;
    milvus::OpContext* const context_;
    std::pmr::memory_resource& memory_;
    Region group_{};
    uint64_t group_ordinal_ = UINT64_MAX;

    // The view never outlives the immutable bytes pinned by its lease.
    ByteRange window_{};
    std::shared_ptr<ReadLease> header_;
    std::optional<DocumentPositionGroupView> view_;
    SharedPositionReaderOwner shared_;
};
}  // namespace avocet::detail
