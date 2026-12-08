// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "query/cached_postings.h"
#include "base/bitmap.h"
#include "query/match_counter.h"
#include "query/conjunction_bitmap.h"
#include "storage/query_batch.h"
#include "base/context.h"
#include "posting/posting_list.h"
#include "folly/hash/Checksum.h"

namespace avocet::detail {
namespace {
[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}
}  // namespace

void
CachedPostings::Union(std::span<PostingReference> postings,
                      std::span<uint64_t> bitmap,
                      std::pmr::vector<ByteRange>& ranges,
                      milvus::OpContext* context) const {
    Read(
        postings,
        [&](const auto&, std::span<const uint32_t> documents) {
            UnionDocuments(documents, bitmap);
        },
        ranges,
        context);
}

void
CachedPostings::Match(std::span<WeightedPostingReference> postings,
                      std::span<uint64_t> bitmap,
                      MatchCounter& counts,
                      std::pmr::vector<ByteRange>& ranges,
                      milvus::OpContext* context) const {
    Read(
        postings,
        [&](const auto& term, std::span<const uint32_t> documents) {
            counts.Collect(documents, term.weight, bitmap);
        },
        ranges,
        context);
}

void
CachedPostings::Intersect(std::span<PostingReference> postings,
                          std::span<uint64_t> bitmap,
                          std::pmr::vector<ByteRange>& ranges,
                          milvus::OpContext* context) const {
    ConjunctionBitmap result(bitmap, context);
    Read(
        postings,
        [&](const auto& term, std::span<const uint32_t> documents) {
            result.Collect(&term - postings.data(), documents);
        },
        ranges,
        context);
    result.Finish();
}

template <class Reference, class Consumer>
void
CachedPostings::Read(std::span<Reference> postings,
                     Consumer&& consume,
                     std::pmr::vector<ByteRange>& ranges,
                     milvus::OpContext* context) const {
    const auto slice_limit = max_batch_bytes_ / kSliceBytes;

    // Sort by storage range independently of dictionary order, including valid
    // references that share or reorder posting bytes.
    std::sort(
        postings.begin(), postings.end(), [](const auto& a, const auto& b) {
            return a.posting.offset < b.posting.offset;
        });

    // Small lists fit in one read; large lists initially retain only their directories.
    ranges.clear();
    ranges.reserve(postings.size());
    for (const auto& term : postings) {
        const auto header = PostingListHeaderSize(term.document_frequency,
                                                  term.position_bytes != 0);
        if (header > term.posting.length)
            Corrupt("Avocet posting header exceeds its reference");
        ByteRange range{2, term.posting.offset, term.posting.length};
        if (SliceCount(range) > slice_limit)
            range.length = header;
        ranges.push_back(range);
    }

    const auto decode = [&](const auto& term,
                            std::span<const uint8_t> encoded,
                            const PostingGroup& group,
                            std::optional<Region> positions,
                            bool& first,
                            uint32_t* crc) {
        if (crc)
            *crc = folly::crc32c(encoded.data(), encoded.size(), *crc);
        auto cursor = PostingCursor::FromGroup(encoded, group, positions);
        while (true) {
            CheckCancelled(context);
            const auto documents = cursor.NextBatch();
            if (documents.empty())
                break;
            if (first && documents.front() != term.min_docid)
                Corrupt("Avocet posting minimum docID is inconsistent");
            first = false;
            consume(term, documents);
        }
    };

    struct Body {
        size_t term;
        PostingListLayout layout;
        bool whole_entry;
        uint32_t crc;
        bool first = true;
    };

    struct Window {
        size_t body, first, end;
    };

    auto* memory = ranges.get_allocator().resource();
    std::pmr::vector<Body> bodies(memory);
    std::pmr::vector<Window> windows(memory);
    std::pmr::vector<ByteRange> body_ranges(memory);

    for (size_t begin = 0; begin < ranges.size();) {
        const auto end = BatchEnd(ranges, begin, slice_limit);
        auto lease =
            storage_.Prepare(std::span(ranges).subspan(begin, end - begin),
                             max_batch_bytes_,
                             context);
        for (size_t i = begin; i < end; ++i) {
            CheckCancelled(context);
            const auto& term = postings[i];
            const auto bytes = lease.Bytes(ranges[i]);
            const auto header = bytes.first(PostingListHeaderSize(
                term.document_frequency, term.position_bytes != 0));
            const PostingListLayout layout(
                header,
                term.posting.length,
                term.document_frequency,
                term.max_docid,
                term.position_bytes
                    ? std::optional<uint64_t>{term.position_bytes}
                    : std::nullopt,
                context);
            const bool whole_entry = term.posting.offset == 0 &&
                                     term.posting.length == posting_bytes_;
            uint32_t crc =
                whole_entry ? folly::crc32c(header.data(), header.size()) : 0;
            bool first = true;

            if (ranges[i].length == term.posting.length) {
                for (size_t g = 0; g < layout.GroupCount(); ++g) {
                    const auto group = layout.Group(g);
                    decode(term,
                           bytes.subspan(group.offset, group.length),
                           group,
                           layout.GroupPositions(g),
                           first,
                           whole_entry ? &crc : nullptr);
                }
                if (whole_entry && ~crc != posting_crc_)
                    Corrupt("Avocet entry CRC-32C mismatch");
            } else {
                if (bodies.empty()) {
                    size_t count = 0;
                    for (size_t j = i; j < end; ++j) {
                        if (j % 4096 == 0)
                            CheckCancelled(context);
                        count += ranges[j].length != postings[j].posting.length;
                    }
                    bodies.reserve(count);
                }
                bodies.push_back({i, layout, whole_entry, crc});
            }
        }

        // Body layouts borrow this batch's header lease until all its windows are consumed.
        // Keep only this header batch and one bounded body batch; never materialize
        // a plan proportional to all groups in a large posting list.
        if (!bodies.empty()) {
            windows.reserve(bodies.size());
            body_ranges.reserve(bodies.size());
            uint64_t slices = 0, until = 0;
            const auto flush = [&] {
                if (windows.empty())
                    return;

                auto data =
                    storage_.Prepare(body_ranges, max_batch_bytes_, context);
                for (size_t w = 0; w < windows.size(); ++w) {
                    const auto request = windows[w];
                    auto& body = bodies[request.body];
                    const auto& term = postings[body.term];
                    const auto encoded = data.Bytes(body_ranges[w]);
                    const auto base =
                        body_ranges[w].offset - term.posting.offset;
                    for (size_t g = request.first; g < request.end; ++g) {
                        const auto group = body.layout.Group(g);
                        decode(
                            term,
                            encoded.subspan(group.offset - base, group.length),
                            group,
                            body.layout.GroupPositions(g),
                            body.first,
                            body.whole_entry ? &body.crc : nullptr);
                    }
                    if (request.end == body.layout.GroupCount() &&
                        body.whole_entry && ~body.crc != posting_crc_)
                        Corrupt("Avocet entry CRC-32C mismatch");
                }

                windows.clear();
                body_ranges.clear();
                slices = 0;
                until = 0;
            };

            for (size_t b = 0; b < bodies.size(); ++b) {
                const auto& body = bodies[b];
                const auto& term = postings[body.term];
                for (size_t g = 0; g < body.layout.GroupCount(); ++g) {
                    CheckCancelled(context);
                    const auto group = body.layout.Group(g);
                    const ByteRange range{
                        2, term.posting.offset + group.offset, group.length};

                    // Shared/overlapping references may rewind physical offsets.
                    if (!body_ranges.empty() &&
                        range.offset < body_ranges.back().offset)
                        flush();
                    const auto next = SliceEnd(range);
                    auto added = next - std::max(range.offset / kSliceBytes,
                                                 std::min(until, next));
                    if (added > slice_limit - slices) {
                        flush();
                        added = SliceCount(range);
                    }

                    if (!windows.empty() && windows.back().body == b) {
                        windows.back().end = g + 1;
                        body_ranges.back().length = range.offset +
                                                    range.length -
                                                    body_ranges.back().offset;
                    } else {
                        windows.push_back({b, g, g + 1});
                        body_ranges.push_back(range);
                    }
                    slices += added;
                    until = std::max(until, next);

                    // Let storage enforce the actual clipped size of a final slice.
                    if (slices > slice_limit)
                        flush();
                }
            }

            flush();
            bodies.clear();
        }
        begin = end;
    }
    CheckCancelled(context);
}
}  // namespace avocet::detail
