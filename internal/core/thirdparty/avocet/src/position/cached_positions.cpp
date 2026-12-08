// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/cached_positions.h"
#include "base/error.h"
#include "base/context.h"
#include "position/document_positions.h"
#include "storage/query_batch.h"

namespace avocet::detail {
CachedPositionReader::CachedPositionReader(CachedStorage& storage,
                                           uint64_t position_bytes,
                                           const ByteTermDescriptor& term,
                                           uint64_t max_batch_bytes,
                                           milvus::OpContext* context,
                                           std::pmr::memory_resource& memory)
    : storage_(storage),
      document_frequency_(term.document_frequency),
      positions_(term.positions.value_or(Region{})),
      max_batch_bytes_(max_batch_bytes),
      context_(context),
      memory_(memory),
      shared_(
          nullptr,
          SharedPositionReaderOwner::deleter_type(
              std::pmr::polymorphic_allocator<SharedPositionReader>(&memory))) {
    CheckCancelled(context_);
    if (max_batch_bytes_ < kSliceBytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet position batch limit must hold one 1 MiB slice");
    if (!term.positions)
        ThrowError(milvus::Unsupported,
                   "Avocet term does not contain positions");
    if (document_frequency_ == 0 || document_frequency_ > (uint64_t{1} << 32))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet position term has invalid document frequency");
    if (positions_.offset > position_bytes ||
        positions_.length > position_bytes - positions_.offset)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet position group is outside its term or component");
}

CachedPositionReader::HeaderPlan
CachedPositionReader::PlanHeader(GroupRequest request) const {
    const auto size = std::min<uint64_t>(
        request.group.length,
        DocumentPositionHeaderSize(GroupDocumentCount(request.ordinal)));
    if (!size)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position header is truncated");

    const ByteRange range{3, positions_.offset + request.group.offset, size};
    auto window = storage_.SliceWindow(range);
    // Read the format prefix first when the conservative header bound would pin extra slices.
    const bool probe = window.length > kSliceBytes;
    if (probe)
        window = storage_.SliceWindow(
            {3, range.offset, std::min(uint64_t{5}, range.length)});
    return {range, window, probe};
}

void
CachedPositionReader::ResetGroup() {
    // Drop all borrowed header views before releasing their backing lease.
    view_.reset();
    shared_.reset();
    header_.reset();
}

bool
CachedPositionReader::ExtendHeader(HeaderPlan& plan,
                                   GroupRequest request) const {
    if (!plan.probe)
        return false;

    const ByteRange prefix{
        3, plan.range.offset, std::min(uint64_t{5}, plan.range.length)};
    plan.range.length = DocumentPositionHeaderSizeFromPrefix(
        header_->Bytes(prefix), GroupDocumentCount(request.ordinal));
    if (plan.range.length > request.group.length)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet document position header is truncated");

    const auto required = storage_.SliceWindow(plan.range);
    plan.probe = false;
    if (required.length <= plan.window.length)
        return false;
    plan.window = required;
    return true;
}

void
CachedPositionReader::DecodeHeader(const HeaderPlan& plan,
                                   GroupRequest request) {
    CheckCancelled(context_);
    const auto documents = GroupDocumentCount(request.ordinal);
    const auto bytes = header_->Bytes(plan.range);
    const auto header =
        bytes.first(DocumentPositionHeaderSize(bytes, documents));
    if (bytes[0] == 0x43)
        shared_.reset(folly::allocate_unique<SharedPositionReader>(
                          shared_.get_deleter().get_allocator(),
                          header,
                          request.group.length,
                          documents)
                          .release());
    else
        view_.emplace(header, request.group.length, documents);

    group_ = request.group;
    group_ordinal_ = request.ordinal / 256;
}

ByteRange
CachedPositionReader::OpenRange(uint64_t ordinal) const {
    const auto contains = [&](ByteRange range) {
        return range.offset >= window_.offset &&
               range.offset - window_.offset <= window_.length &&
               range.length <= window_.length - (range.offset - window_.offset);
    };

    const auto start = positions_.offset + group_.offset;
    if (contains({3, start, group_.length}))
        return {};

    Region region{};
    if (shared_)
        region = shared_->RequiredBytes(
            ordinal % 256, window_.length - (start - window_.offset));
    else {
        const auto document = view_->Document(ordinal % 256);
        if (document.count == 1)
            return {};
        region = document.list;
        if (contains({3, start + region.offset, region.length}))
            return {};
        if (document.encoding == PositionEncoding::List)
            region.length = PositionListHeaderSize(document.count);
    }

    if (!region.length)
        return {};
    const ByteRange range{3, start + region.offset, region.length};
    return contains(range) ? ByteRange{} : storage_.SliceWindow(range);
}

uint64_t
CachedPositionReader::Count(uint64_t ordinal, Region group) const {
    ValidateGroup(ordinal, group);
    if (!HasGroup(ordinal, group))
        ThrowError(milvus::UnexpectedError,
                   "Avocet position count requires a prepared header");
    return shared_ ? shared_->Count(ordinal % 256)
                   : view_->Document(ordinal % 256).count;
}

CachedPositionCursor
CachedPositionReader::OpenPrepared(uint64_t ordinal,
                                   std::optional<ReadLease> body) {
    const auto group_start = positions_.offset + group_.offset;
    if (shared_)
        return CachedPositionCursor(
            storage_,
            *shared_,
            ordinal % 256,
            [&](Region block) {
                const ByteRange range{
                    3, group_start + block.offset, block.length};
                if (range.offset >= window_.offset &&
                    range.offset - window_.offset <= window_.length &&
                    range.length <=
                        window_.length - (range.offset - window_.offset))
                    return header_->Bytes(range);
                return (body ? *body : *header_).Bytes(range);
            },
            max_batch_bytes_,
            context_);
    return CachedPositionCursor(storage_,
                                view_->Document(ordinal % 256),
                                group_start,
                                max_batch_bytes_,
                                context_,
                                header_,
                                window_,
                                std::move(body));
}

CachedPositionCursor::CachedPositionCursor(
    CachedStorage& storage,
    DocumentPositions document,
    uint64_t group_start,
    uint64_t max_batch_bytes,
    milvus::OpContext* context,
    const std::shared_ptr<ReadLease>& window,
    ByteRange window_range,
    std::optional<ReadLease> body)
    : storage_(storage),
      max_batch_bytes_(max_batch_bytes),
      context_(context),
      list_{group_start + document.list.offset, document.list.length},
      count_(document.count),
      last_(document.last) {
    if (count_ > 1) {
        const bool complete =
            list_.offset >= window_range.offset &&
            list_.offset - window_range.offset <= window_range.length &&
            list_.length <=
                window_range.length - (list_.offset - window_range.offset);
        if (complete || !body)
            window_ = window;
        if (complete) {
            // This shares existing pins; it neither loads nor validates neighboring lists.
            cursor_.emplace(window_->Bytes({3, list_.offset, list_.length}),
                            count_,
                            last_,
                            context_,
                            document.encoding);
        } else if (document.encoding == PositionEncoding::Block) {
            const ByteRange range{3, list_.offset, list_.length};
            group_ = std::move(body);
            cursor_.emplace((group_ ? *group_ : *window_).Bytes(range),
                            count_,
                            last_,
                            context_,
                            document.encoding);
        } else {
            const ByteRange range{
                3, list_.offset, PositionListHeaderSize(count_)};
            header_ = std::move(body);
            layout_.emplace((header_ ? *header_ : *window_).Bytes(range),
                            list_.length,
                            count_,
                            last_,
                            context_);
        }
    }
    CheckCancelled(context_);
}

void
CachedPositionCursor::DecodeGroup(uint64_t index, ReadLease lease) {
    const auto group = layout_->Group(index);
    const ByteRange range{3, list_.offset + group.offset, group.length};

    cursor_.reset();
    group_.reset();
    group_.emplace(std::move(lease));
    cursor_.emplace(PositionCursor::FromGroup(group_->Bytes(range), group));
    next_group_ = index + 1;
}

std::optional<uint32_t>
CachedPositionCursor::NextBuffered() {
    CheckCancelled(context_);
    if (count_ == 1) {
        if (inline_state_ == InlineState::Before) {
            inline_state_ = InlineState::At;
            return last_;
        }
        inline_state_ = InlineState::End;
        return std::nullopt;
    }

    if (cursor_) {
        if (auto value = cursor_->Next())
            return value;

        cursor_.reset();
        group_.reset();
    }
    return std::nullopt;
}

void
CachedPositionCursor::ReleaseConsumedGroup(uint32_t target) {
    cursor_.reset();
    group_.reset();
    if (layout_ && target > last_)
        next_group_ = layout_->GroupCount();
}

std::optional<CachedPositionCursor::ReadRequest>
CachedPositionCursor::PlanNext() const {
    CheckCancelled(context_);
    if (!layout_ || next_group_ == layout_->GroupCount())
        return std::nullopt;

    const auto group = layout_->Group(next_group_);
    return ReadRequest{next_group_,
                       {3, list_.offset + group.offset, group.length}};
}

std::optional<CachedPositionCursor::ReadRequest>
CachedPositionCursor::PlanSeek(uint32_t target) const {
    CheckCancelled(context_);
    if (!layout_)
        return std::nullopt;

    const auto index = FindGroup(target);
    if (index == layout_->GroupCount())
        return std::nullopt;

    const auto group = layout_->Group(index);
    return ReadRequest{index, {3, list_.offset + group.offset, group.length}};
}

uint64_t
CachedPositionCursor::FindGroup(uint32_t target) const {
    uint64_t begin = next_group_, end = layout_->GroupCount();
    while (begin < end) {
        const auto middle = begin + (end - begin) / 2;
        if (layout_->Group(middle).last < target)
            begin = middle + 1;
        else
            end = middle;
    }
    return begin;
}

std::optional<uint32_t>
CachedPositionCursor::SeekUpperBound(uint32_t minimum, uint32_t maximum) const {
    CheckCancelled(context_);
    if (minimum > maximum)
        ThrowError(milvus::UnexpectedError,
                   "Avocet position interval is reversed");
    if (maximum > last_)
        return std::nullopt;
    if (count_ == 1)
        return inline_state_ == InlineState::End ? std::nullopt
                                                 : std::optional(last_);
    if (cursor_ && minimum <= cursor_->Last())
        return maximum <= cursor_->Last() ? std::optional(cursor_->Last())
                                          : std::nullopt;
    if (!layout_)
        return std::nullopt;

    const auto first = FindGroup(minimum);
    if (first == layout_->GroupCount() || first != FindGroup(maximum))
        return std::nullopt;
    return layout_->Group(first).last;
}

}  // namespace avocet::detail
