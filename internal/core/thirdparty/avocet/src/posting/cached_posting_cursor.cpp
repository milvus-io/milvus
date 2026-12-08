// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "posting/cached_posting_cursor.h"
#include "posting/term_descriptor_codec.h"
#include "base/error.h"
#include "base/context.h"
#include "storage/query_batch.h"

namespace avocet::detail {
CachedPostingCursor::CachedPostingCursor(MetadataOnly,
                                         CachedStorage& storage,
                                         uint64_t posting_bytes,
                                         const ByteTermDescriptor& term,
                                         uint64_t max_batch_bytes,
                                         milvus::OpContext* context)
    : storage_(storage),
      term_(term),
      max_batch_bytes_(max_batch_bytes),
      context_(context) {
    CheckCancelled(context_);
    if (max_batch_bytes_ < kSliceBytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet posting batch limit must hold one 1 MiB slice");

    ValidateTerm(
        term, uint64_t{1} << 32, posting_bytes, milvus::DataFormatBroken);
    if (term.positions &&
        term.positions->length < (term.document_frequency + 255) / 256)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet term position range is too short");
    if (term_.document_frequency != 1 &&
        HeaderRange().length > term_.posting.length)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet posting header exceeds its term");
}

ByteRange
CachedPostingCursor::HeaderRange() const {
    return {2,
            term_.posting.offset,
            PostingListHeaderSize(term_.document_frequency,
                                  term_.position_bytes != 0)};
}

void
CachedPostingCursor::DecodeHeader() {
    layout_.emplace(header_->Bytes(HeaderRange()),
                    term_.posting.length,
                    term_.document_frequency,
                    term_.max_docid,
                    term_.position_bytes ? std::optional(term_.position_bytes)
                                         : std::nullopt,
                    context_);
    CheckCancelled(context_);
}

size_t
CachedPostingCursor::FindGroup(uint32_t target) const {
    size_t begin = next_group_, end = layout_->GroupCount();
    while (begin < end) {
        const auto middle = begin + (end - begin) / 2;
        if (layout_->Group(middle).max_docid < target)
            begin = middle + 1;
        else
            end = middle;
    }
    return begin;
}

void
CachedPostingCursor::DecodeGroup(size_t index, ReadLease lease) {
    const auto group = layout_->Group(index);
    const ByteRange range{2, term_.posting.offset + group.offset, group.length};

    cursor_.reset();
    group_.reset();
    group_.emplace(std::move(lease));
    cursor_.emplace(PostingCursor::FromGroup(
        group_->Bytes(range), group, layout_->GroupPositions(index)));
    next_group_ = index + 1;
}

bool
CachedPostingCursor::DecodeRetainedGroup(size_t index) {
    if (index == layout_->GroupCount())
        return false;

    const auto group = layout_->Group(index);
    const ByteRange range{2, term_.posting.offset + group.offset, group.length};
    if (range.offset < header_window_.offset ||
        range.length > header_window_.length ||
        range.offset - header_window_.offset >
            header_window_.length - range.length)
        return false;

    cursor_.reset();
    group_.reset();
    cursor_.emplace(PostingCursor::FromGroup(
        header_->Bytes(range), group, layout_->GroupPositions(index)));
    next_group_ = index + 1;

    return true;
}

uint32_t
CachedPostingCursor::Checked(uint32_t document) const {
    if (document < term_.min_docid || document > term_.max_docid ||
        (Ordinal() == 0 && document != term_.min_docid))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet posting docID disagrees with its term");
    return document;
}

std::optional<uint32_t>
CachedPostingCursor::NextBuffered() {
    CheckCancelled(context_);
    if (term_.document_frequency == 1) {
        if (inline_state_ == InlineState::Before) {
            inline_state_ = InlineState::At;
            return term_.min_docid;
        }
        inline_state_ = InlineState::End;
        return std::nullopt;
    }

    if (cursor_) {
        if (const auto doc = cursor_->Next())
            return Checked(*doc);

        cursor_.reset();
        group_.reset();
    }

    if (DecodeRetainedGroup(next_group_))
        return Checked(*cursor_->Next());
    return std::nullopt;
}

std::optional<uint32_t>
CachedPostingCursor::SeekBuffered(uint32_t target) {
    CheckCancelled(context_);
    if (term_.document_frequency == 1) {
        if (inline_state_ == InlineState::End || target > term_.max_docid) {
            inline_state_ = InlineState::End;
            return std::nullopt;
        }
        inline_state_ = InlineState::At;
        return term_.min_docid;
    }

    if (cursor_) {
        if (const auto doc = cursor_->Seek(target))
            return Checked(*doc);

        cursor_.reset();
        group_.reset();
    }

    if (target > term_.max_docid)
        next_group_ = layout_->GroupCount();

    if (DecodeRetainedGroup(FindGroup(target)))
        return Checked(*cursor_->Seek(target));
    return std::nullopt;
}

std::span<const uint32_t>
CachedPostingCursor::SeekBatchBuffered(uint32_t target) {
    // Reuse cancellation, descriptor checks and missing-group state transitions.
    if (!SeekBuffered(target))
        return {};
    if (term_.document_frequency == 1)
        return {&term_.min_docid, 1};
    return cursor_->SeekBatch(target);
}

std::optional<CachedPostingCursor::ReadRequest>
CachedPostingCursor::PlanNext() const {
    CheckCancelled(context_);
    if (term_.document_frequency == 1 || next_group_ == layout_->GroupCount())
        return std::nullopt;

    const auto group = layout_->Group(next_group_);
    return ReadRequest{next_group_,
                       {2, term_.posting.offset + group.offset, group.length}};
}

std::optional<CachedPostingCursor::ReadRequest>
CachedPostingCursor::PlanSeek(uint32_t target) const {
    CheckCancelled(context_);
    if (term_.document_frequency == 1)
        return std::nullopt;

    const auto index = FindGroup(target);
    if (index == layout_->GroupCount())
        return std::nullopt;

    const auto group = layout_->Group(index);
    return ReadRequest{index,
                       {2, term_.posting.offset + group.offset, group.length}};
}

std::optional<Region>
CachedPostingCursor::CurrentPositionGroup() const noexcept {
    if (term_.document_frequency == 1)
        return inline_state_ == InlineState::At && term_.position_bytes
                   ? std::optional(Region{0, term_.position_bytes})
                   : std::nullopt;
    return cursor_ ? cursor_->CurrentPositionGroup() : std::nullopt;
}
}  // namespace avocet::detail
