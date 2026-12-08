// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <optional>
#include <span>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/detail/builtin/posting/posting_reference.h"
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/detail/builtin/posting/posting_list.h"
#include <memory_resource>

namespace avocet::detail {
/** @brief Forward documents and position references from cached posting entry 2.
 * Borrows storage/context for its lifetime; copies metadata without the term key.
 * Construct through PostingReads; advancing and decoding never perform I/O.
 * Shares its prepared header lease and owns at most one group lease, each limited by
 * max_batch_bytes. Independent cursors may share storage concurrently. Discard
 * after any exception or move; the destination owns the transferred leases.
 */
class CachedPostingCursor {
 public:
    CachedPostingCursor(CachedPostingCursor&&) noexcept = default;
    CachedPostingCursor(const CachedPostingCursor&) = delete;
    CachedPostingCursor&
    operator=(const CachedPostingCursor&) = delete;

    // Advance only through retained bytes; empty means a missing group or sticky EOF.
    // EOF is sticky; UINT32_MAX remains a valid docID. Seek returns current or next >= target.
    // After empty, PlanNext/PlanSeek distinguishes them without I/O or allocation.
    std::optional<uint32_t>
    NextBuffered();
    std::optional<uint32_t>
    SeekBuffered(uint32_t target);

    // Seek without I/O and borrow the remaining decoded block, including the hit.
    // Position/ordinal stays at the first value. The span expires on any cursor
    // mutation, move or destruction, including query-owned group preparation.
    // Empty has the same missing-group/EOF semantics as SeekBuffered; use PlanSeek.
    std::span<const uint32_t>
    SeekBatchBuffered(uint32_t target);

    struct ReadRequest {
        size_t group;
        ByteRange range;
    };

    // Call after the corresponding buffered advance returns empty, with the same target.
    // Planning does not advance the cursor. Empty means EOF; cancellation may throw.
    std::optional<ReadRequest>
    PlanNext() const;
    std::optional<ReadRequest>
    PlanSeek(uint32_t target) const;

    // Consume the current plan's prepared bytes, owning only this group's pins.
    // The cursor must not advance between planning and consumption; no storage access.
    void
    DecodeGroup(size_t index, ReadLease lease);

    // Empty before positioning/after EOF. The block maximum bounds the position group.
    std::optional<uint32_t>
    CurrentBlockLastDocument() const noexcept {
        if (term_.document_frequency == 1)
            return inline_state_ == InlineState::At
                       ? std::optional(term_.min_docid)
                       : std::nullopt;
        return cursor_ ? cursor_->CurrentBlockLastDocument() : std::nullopt;
    }

    // Global rank within the full term, empty before positioning or after EOF.
    std::optional<uint64_t>
    Ordinal() const noexcept {
        if (term_.document_frequency == 1)
            return inline_state_ == InlineState::At ? std::optional<uint64_t>(0)
                                                    : std::nullopt;

        if (cursor_)
            if (const auto local = cursor_->Ordinal())
                return (next_group_ - 1) * uint64_t{8192} + *local;
        return std::nullopt;
    }

    // Term-relative range for the current document's <=256-document position group.
    std::optional<Region>
    CurrentPositionGroup() const noexcept;

 private:
    friend struct PostingReads;

    struct MetadataOnly {};

    // The query factory closes this private, header-unopened state before return.
    CachedPostingCursor(MetadataOnly,
                        CachedStorage& storage,
                        uint64_t posting_bytes,
                        const ByteTermDescriptor& term,
                        uint64_t max_batch_bytes,
                        milvus::OpContext* context);

    // For validated non-singleton descriptors only; offsets stay entry-relative.
    ByteRange
    HeaderRange() const;

    // Interpret the owned/shared lease without I/O and validate the complete list header.
    void
    DecodeHeader();

    // Decode only bytes explicitly authorized by the retained header lease.
    bool
    DecodeRetainedGroup(size_t index);

    // First remaining group whose maximum reaches target; GroupCount means EOF.
    size_t
    FindGroup(uint32_t target) const;

    // Check the visited docID against the descriptor without reading skipped bodies.
    uint32_t
    Checked(uint32_t document) const;
    CachedStorage& storage_;
    const PostingReference term_;
    const uint64_t max_batch_bytes_;
    milvus::OpContext* const context_;
    size_t next_group_ = 0;
    enum class InlineState { Before, At, End };
    InlineState inline_state_ = InlineState::Before;
    std::shared_ptr<const ReadLease> header_;
    ByteRange header_window_{};
    std::optional<PostingListLayout> layout_;
    std::optional<ReadLease> group_;
    std::optional<PostingCursor> cursor_;
};
}  // namespace avocet::detail
