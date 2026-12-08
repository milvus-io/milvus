// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "posting/posting_reads.h"
#include "base/error.h"
#include "base/context.h"
#include "storage/query_batch.h"
#include <array>

namespace avocet::detail {
CachedPostingCursor
PostingReads::Open(CachedStorage& storage,
                   uint64_t posting_bytes,
                   const ByteTermDescriptor& term,
                   uint64_t max_batch_bytes,
                   milvus::OpContext* context) {
    CachedPostingCursor cursor(CachedPostingCursor::MetadataOnly{},
                               storage,
                               posting_bytes,
                               term,
                               max_batch_bytes,
                               context);
    if (cursor.term_.document_frequency == 1)
        return cursor;

    cursor.header_ = std::make_shared<ReadLease>(storage.Prepare(
        std::array{cursor.HeaderRange()}, max_batch_bytes, context));
    cursor.header_window_ = cursor.HeaderRange();
    cursor.DecodeHeader();
    return cursor;
}

std::pmr::vector<CachedPostingCursor>
PostingReads::OpenBatch(CachedStorage& storage,
                        uint64_t posting_bytes,
                        std::span<const ByteTermDescriptor> terms,
                        uint64_t max_batch_bytes,
                        milvus::OpContext* context,
                        std::pmr::memory_resource& memory) {
    CheckCancelled(context);
    std::pmr::vector<CachedPostingCursor> cursors(&memory);
    cursors.reserve(terms.size());
    size_t external = 0;
    for (const auto& term : terms) {
        cursors.push_back(
            CachedPostingCursor(CachedPostingCursor::MetadataOnly{},
                                storage,
                                posting_bytes,
                                term,
                                max_batch_bytes,
                                context));
        external += term.document_frequency != 1;
    }
    if (external == 0)
        return cursors;

    std::pmr::vector<size_t> clauses(&memory);
    clauses.reserve(external);
    for (size_t i = 0; i < terms.size(); ++i)
        if (terms[i].document_frequency != 1)
            clauses.push_back(i);
    std::sort(clauses.begin(), clauses.end(), [&](size_t a, size_t b) {
        return terms[a].posting.offset < terms[b].posting.offset;
    });

    std::pmr::vector<ByteRange> ranges(&memory);
    ranges.reserve(external);
    for (const auto clause : clauses) {
        CheckCancelled(context);
        const auto& cursor = cursors[clause];
        auto range = cursor.HeaderRange();
        const ByteRange whole{
            range.entry, range.offset, cursor.term_.posting.length};

        // Without a group directory, the descriptor also bounds the only body.
        if (range.length == sizeof(uint32_t) && SliceCount(whole) <= 2 &&
            storage.SliceWindow(whole).length <= max_batch_bytes)
            range = whole;
        ranges.push_back(storage.SliceWindow(range));
    }

    for (size_t begin = 0; begin < ranges.size();) {
        const auto end = BatchEnd(ranges, begin, max_batch_bytes, storage);
        const auto header = std::allocate_shared<ReadLease>(
            std::pmr::polymorphic_allocator<ReadLease>(&memory),
            storage.Prepare(std::span(ranges).subspan(begin, end - begin),
                            max_batch_bytes,
                            context));
        for (size_t i = begin; i < end; ++i) {
            auto& cursor = cursors[clauses[i]];
            cursor.header_ = header;
            cursor.header_window_ = ranges[i];
            cursor.DecodeHeader();
        }
        begin = end;
    }

    return cursors;
}

std::optional<uint32_t>
PostingReads::PrepareSeekBatch(std::span<CachedPostingCursor> cursors,
                               size_t lead,
                               uint32_t target,
                               std::pmr::memory_resource& memory) {
    return PrepareGroups(cursors, lead, target, memory, false);
}

std::optional<uint32_t>
PostingReads::PrepareInitialSeekBatch(std::span<CachedPostingCursor> cursors,
                                      size_t lead,
                                      std::pmr::memory_resource& memory) {
    if (cursors.size() <= 1)
        return UINT32_MAX;

    auto& cursor = cursors[lead];
    CheckCancelled(cursor.context_);
    if (cursor.term_.document_frequency == 1)
        return std::nullopt;
    if (cursor.DecodeRetainedGroup(0))
        return std::nullopt;

    const auto group = cursor.layout_->Group(0);
    const ByteRange range{
        2, cursor.term_.posting.offset + group.offset, group.length};
    if (auto ready = cursor.storage_.TryPrepare(
            std::array{range}, cursor.max_batch_bytes_, cursor.context_)) {
        cursor.DecodeGroup(0, std::move(*ready));
        return std::nullopt;
    }
    return PrepareGroups(cursors, lead, cursor.term_.min_docid, memory, true);
}

std::optional<uint32_t>
PostingReads::PrepareGroups(std::span<CachedPostingCursor> cursors,
                            size_t lead,
                            uint32_t target,
                            std::pmr::memory_resource& memory,
                            bool initial) {
    if (cursors.size() <= (initial ? 1u : 2u))
        return UINT32_MAX;

    // The minimum selected group maximum is the last target that needs no new batch plan.
    uint32_t through = UINT32_MAX;

    struct Request {
        size_t clause, group;
        ByteRange range;
    };

    std::pmr::vector<Request> requests(&memory);
    for (size_t i = 0; i < cursors.size(); ++i) {
        if (!initial && i == lead)
            continue;

        const auto group_target = initial && i == lead ? 0 : target;
        auto& cursor = cursors[i];
        CheckCancelled(cursor.context_);
        if (group_target > cursor.term_.max_docid)
            return std::nullopt;
        if (cursor.term_.document_frequency == 1) {
            through = std::min(through, cursor.term_.max_docid);
            continue;
        }
        if (cursor.cursor_) {
            const auto last =
                cursor.layout_->Group(cursor.next_group_ - 1).max_docid;
            if (last >= group_target) {
                through = std::min(through, last);
                continue;
            }
        }

        const auto index = cursor.FindGroup(group_target);
        if (index == cursor.layout_->GroupCount())
            return std::nullopt;
        const auto group = cursor.layout_->Group(index);
        through = std::min(through, group.max_docid);
        if (cursor.DecodeRetainedGroup(index))
            continue;
        if (requests.empty())
            requests.reserve(cursors.size() - (initial ? 0 : 1));
        requests.push_back(
            {i,
             index,
             {2, cursor.term_.posting.offset + group.offset, group.length}});
    }

    if (requests.empty())
        return through;

    // Leave a lone miss to the ordinary seek path; batching only helps independent misses.
    if (requests.size() == 1)
        return std::nullopt;

    auto& owner = cursors[requests.front().clause];
    for (const auto& request : requests) {
        auto& cursor = cursors[request.clause];
        if (&cursor.storage_ != &owner.storage_ ||
            cursor.context_ != owner.context_ ||
            cursor.max_batch_bytes_ != owner.max_batch_bytes_)
            ThrowError(
                milvus::UnexpectedError,
                "Avocet posting batch mixes storage, contexts or budgets");
    }

    std::sort(
        requests.begin(), requests.end(), [](const auto& a, const auto& b) {
            return a.range.offset < b.range.offset;
        });

    std::pmr::vector<ByteRange> ranges(&memory);
    ranges.reserve(requests.size());
    for (const auto& request : requests) {
        ranges.push_back(owner.storage_.SliceWindow(request.range));
        auto& cursor = cursors[request.clause];
        cursor.cursor_.reset();
        cursor.group_.reset();
    }

    for (size_t begin = 0; begin < ranges.size();) {
        const auto end =
            BatchEnd(ranges, begin, owner.max_batch_bytes_, owner.storage_);
        auto leases = owner.storage_.PrepareIndependent(
            std::span(ranges).subspan(begin, end - begin),
            owner.max_batch_bytes_,
            owner.context_,
            memory);
        for (size_t i = begin; i < end; ++i)
            cursors[requests[i].clause].DecodeGroup(
                requests[i].group, std::move(leases[i - begin]));
        begin = end;
    }

    return through;
}
}  // namespace avocet::detail
