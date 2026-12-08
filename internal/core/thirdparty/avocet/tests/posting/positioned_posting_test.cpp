// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/posting_list.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <numeric>
#include <random>

namespace {
bool fail_allocation = false;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

// Copy borrowed docIDs immediately for the existing value oracle.
std::optional<uint32_t>
SeekValue(PostingCursor& cursor, uint32_t target) {
    const auto* value = cursor.Seek(target);
    return value ? std::optional(*value) : std::nullopt;
}

template <class F>
bool
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

void
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes[offset + i] = value >> (8 * i);
}

bool
RegionIs(std::optional<Region> actual, uint64_t offset, uint64_t length) {
    return actual && actual->offset == offset && actual->length == length;
}

bool
Check(size_t count, bool near_max) {
    std::vector<uint32_t> documents(count);
    for (size_t i = 0; i < count; ++i)
        documents[i] = near_max ? UINT32_MAX - (count - 1 - i) * 3 : i * 3;
    std::vector<uint64_t> lengths((count + 255) / 256),
        offsets(lengths.size() + 1, 0);
    for (size_t i = 0; i < lengths.size(); ++i) {
        lengths[i] = 8 + 20 * std::min(size_t{256}, count - i * 256) +
                     (i % 3 == 0 ? (uint64_t{1} << 33) : 0);
        offsets[i + 1] = offsets[i] + lengths[i];
    }

    const auto bytes =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    const auto header_size = PostingListHeaderSize(count, true);
    const std::vector<uint8_t> header(bytes.begin(),
                                      bytes.begin() + header_size);
    const auto last = count ? documents.back() : 0;
    PostingListLayout layout(header, bytes.size(), count, last, offsets.back());

    fail_allocation = true;
    try {
        PostingCursor scan(bytes, count, last, offsets.back());
        if (scan.Ordinal() || scan.CurrentPositionGroup())
            throw std::runtime_error("unpositioned state differs");
        for (size_t i = 0; i < count; ++i) {
            if (scan.Next() != documents[i] || scan.Ordinal() != i ||
                !RegionIs(scan.CurrentPositionGroup(),
                          offsets[i / 256],
                          lengths[i / 256]))
                throw std::runtime_error("positioned scan differs");
        }
        if (scan.Next() || SeekValue(scan, 0) || scan.Ordinal() ||
            scan.CurrentPositionGroup())
            throw std::runtime_error("EOF differs");

        PostingCursor nearby(bytes, count, last, offsets.back());
        for (size_t i = 0; i < count; ++i) {
            const auto target = i ? documents[i - 1] + 1 : 0;
            if (SeekValue(nearby, target) != documents[i] ||
                nearby.Ordinal() != i ||
                SeekValue(nearby, documents[i]) != documents[i] ||
                SeekValue(nearby, 0) != documents[i] || nearby.Ordinal() != i ||
                !RegionIs(nearby.CurrentPositionGroup(),
                          offsets[i / 256],
                          lengths[i / 256]))
                throw std::runtime_error(
                    "nearby seek or position metadata differs");
        }
        if (nearby.Next() || SeekValue(nearby, 0) || nearby.Ordinal() ||
            nearby.CurrentPositionGroup())
            throw std::runtime_error("nearby seek EOF differs");

        PostingCursor batches(bytes, count, last, offsets.back());
        size_t visited = 0;
        while (true) {
            const auto values = batches.NextBatch();
            if (values.empty())
                break;
            if (visited >= count || values.size() > count - visited)
                throw std::runtime_error("batch exceeds document count");
            if (!RegionIs(batches.CurrentPositionGroup(),
                          offsets[visited / 256],
                          lengths[visited / 256]))
                throw std::runtime_error("batch position group differs");
            for (const auto value : values)
                if (visited == count || value != documents[visited++])
                    throw std::runtime_error("batch scan differs");
            const auto last_in_batch = values.back();
            if (batches.Ordinal() != visited - 1 ||
                SeekValue(batches, last_in_batch) != last_in_batch ||
                batches.Ordinal() != visited - 1)
                throw std::runtime_error(
                    "batch ordinal or held position differs");
        }
        if (visited != count || batches.Ordinal() ||
            batches.CurrentPositionGroup())
            throw std::runtime_error("batch EOF differs");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;

    std::mt19937_64 random(1641 + count);
    for (size_t trial = 0; trial < 100; ++trial) {
        PostingCursor cursor(bytes, count, last, offsets.back());
        for (size_t step = 0; step < 20; ++step) {
            const auto target = uint32_t(random() % (uint64_t{last} + 2));
            const auto before = cursor.Ordinal();
            const auto begin =
                before ? documents.begin() + *before
                       : (step == 0 ? documents.begin() : documents.end());
            const auto expected =
                std::lower_bound(begin, documents.end(), target);
            const auto actual = SeekValue(cursor, target);
            if (expected == documents.end()) {
                if (actual || cursor.Ordinal() || cursor.CurrentPositionGroup())
                    return false;
            } else {
                const auto ordinal = expected - documents.begin();
                if (actual != *expected || cursor.Ordinal() != ordinal ||
                    !RegionIs(cursor.CurrentPositionGroup(),
                              offsets[ordinal / 256],
                              lengths[ordinal / 256]))
                    return false;
            }
        }
    }

    for (size_t i = 0; i < layout.GroupCount(); ++i) {
        const auto group = layout.Group(i);
        const auto position_range = layout.GroupPositions(i);
        const auto first_block = i * 32,
                   end_block = std::min(first_block + 32, lengths.size());
        if (!RegionIs(position_range,
                      offsets[first_block],
                      offsets[end_block] - offsets[first_block]))
            return false;

        const std::vector<uint8_t> separate(
            bytes.begin() + group.offset,
            bytes.begin() + group.offset + group.length);
        auto cursor = PostingCursor::FromGroup(separate, group, position_range);
        for (size_t j = 0; j < group.document_frequency; ++j) {
            const auto ordinal = i * 8192 + j;
            if (cursor.Next() != documents[ordinal] || cursor.Ordinal() != j ||
                !RegionIs(cursor.CurrentPositionGroup(),
                          offsets[ordinal / 256],
                          lengths[ordinal / 256]))
                return false;
        }
        if (cursor.Next() || cursor.CurrentPositionGroup())
            return false;

        auto seek = PostingCursor::FromGroup(separate, group, position_range);
        if (SeekValue(seek, group.max_docid) != group.max_docid ||
            !RegionIs(seek.CurrentPositionGroup(),
                      offsets[end_block - 1],
                      lengths[end_block - 1]))
            return false;
    }
    return true;
}

bool
CorruptionAndSkipping() {
    std::vector<uint32_t> documents(9000);
    std::iota(documents.begin(), documents.end(), 0);
    std::vector<uint64_t> lengths((documents.size() + 255) / 256);
    for (size_t i = 0; i < lengths.size(); ++i)
        lengths[i] = 8 + 20 * std::min(size_t{256}, documents.size() - i * 256);
    const auto total =
        std::accumulate(lengths.begin(), lengths.end(), uint64_t{0});
    const auto good =
        EncodePostingList(documents, std::span<const uint64_t>(lengths));
    const auto header = PostingListHeaderSize(documents.size(), true);

    for (size_t n = 0; n < header; ++n)
        if (!Fails(
                [&] {
                    PostingCursor bad{std::span(good).first(n),
                                      documents.size(),
                                      documents.back(),
                                      total};
                },
                milvus::DataFormatBroken))
            return false;

    auto bytes = good;
    bytes[header + 14] = 255;
    PostingCursor skip(bytes, documents.size(), documents.back(), total);
    if (SeekValue(skip, 8192) != 8192 ||
        !RegionIs(skip.CurrentPositionGroup(), 32 * lengths[0], lengths[32]))
        return false;
    if (!Fails(
            [&] {
                PostingCursor bad(
                    bytes, documents.size(), documents.back(), total);
                bad.Next();
            },
            milvus::DataFormatBroken))
        return false;

    bytes = good;
    Write(bytes, header + 6, 0, 8);

    // Even a skipped docID body must retain valid position-length metadata.
    if (!Fails(
            [&] {
                PostingCursor bad(
                    bytes, documents.size(), documents.back(), total);
                SeekValue(bad, 256);
            },
            milvus::DataFormatBroken))
        return false;
    for (size_t offset : {size_t{12}, size_t{28}}) {
        bytes = good;
        Write(bytes, offset, UINT64_MAX, 8);
        if (!Fails(
                [&] {
                    PostingCursor bad(
                        bytes, documents.size(), documents.back(), total);
                },
                milvus::DataFormatBroken))
            return false;
    }

    bytes = good;
    Write(bytes, 12, 32 * lengths[0] + 1, 8);
    if (!Fails(
            [&] {
                PostingCursor bad(
                    bytes, documents.size(), documents.back(), total);
                SeekValue(bad, 8191);
            },
            milvus::DataFormatBroken))
        return false;

    std::mt19937_64 random(81641);
    for (size_t trial = 0; trial < 5000; ++trial) {
        bytes = good;
        bytes[random() % bytes.size()] ^= 1u << (random() % 8);
        if (trial % 3 == 0)
            bytes.resize(random() % bytes.size());
        try {
            PostingCursor cursor(
                bytes, documents.size(), documents.back(), total);
            uint64_t count = 0, end = 0;
            while (auto document = cursor.Next()) {
                if (*document != documents.at(count) ||
                    cursor.Ordinal() != count)
                    return false;
                const auto region = cursor.CurrentPositionGroup();
                if (!region || region->offset > total ||
                    region->length > total - region->offset)
                    return false;
                if (count % 256 == 0) {
                    if (region->offset != end)
                        return false;
                    end += region->length;
                }
                ++count;
            }
            if (count != documents.size() || end != total ||
                cursor.CurrentPositionGroup())
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken)
                return false;
        }
    }
    return true;
}

bool
FixedAndFailures() {
    const std::array<uint32_t, 1> doc{0};
    const std::array<uint64_t, 1> length{28};
    const std::vector<uint8_t> expected{1, 0, 0, 0, 0, 0, 0, 0, 3, 0, 28,
                                        0, 0, 0, 0, 0, 0, 0, 3, 0, 0};

    const auto bytes =
        EncodePostingList(doc, std::span<const uint64_t>(length));
    if (bytes != expected)
        return false;

    const auto old = EncodePostingList(doc);
    PostingListLayout old_layout{std::span(old).first(4), old.size(), 1, 0};
    if (old_layout.GroupPositions(0) ||
        !Fails([&] { old_layout.GroupPositions(1); }, milvus::UnexpectedError))
        return false;
    PostingCursor plain(old, 1, 0);
    if (plain.Next() != 0 || plain.CurrentPositionGroup())
        return false;

    for (const auto document : {0u, 7u, UINT32_MAX}) {
        PostingCursor single(document);
        if (single.Ordinal() || single.CurrentPositionGroup() ||
            SeekValue(single, document) != document || single.Ordinal() != 0 ||
            SeekValue(single, 0) != document || single.Ordinal() != 0 ||
            single.CurrentPositionGroup() || single.Next() ||
            single.Ordinal() || single.CurrentPositionGroup() ||
            SeekValue(single, 0))
            return false;
    }
    if (!Fails(
            [&] {
                PostingCursor bad(bytes, 1, 0);
                bad.Next();
            },
            milvus::DataFormatBroken) ||
        !Fails(
            [&] {
                PostingCursor bad(old, 1, 0, uint64_t{28});
                bad.Next();
            },
            milvus::DataFormatBroken) ||
        !Fails([&] { EncodePostingList(doc, std::span<const uint64_t>{}); },
               milvus::UnexpectedError))
        return false;

    for (uint64_t bad_length : {uint64_t{0}}) {
        const std::array<uint64_t, 1> bad{bad_length};
        if (!Fails(
                [&] { EncodePostingList(doc, std::span<const uint64_t>(bad)); },
                milvus::UnexpectedError))
            return false;
    }

    auto bad = bytes;
    Write(bad, 10, UINT64_MAX, 8);
    if (!Fails(
            [&] {
                PostingCursor cursor(bad, 1, 0, uint64_t{28});
                cursor.Next();
            },
            milvus::DataFormatBroken))
        return false;

    const PostingGroup group{4, bytes.size() - 4, 1, -1, 0};
    if (!Fails(
            [&] {
                PostingCursor::FromGroup(
                    std::span(bytes).subspan(4), group, Region{UINT64_MAX, 28});
            },
            milvus::DataFormatBroken))
        return false;

    std::vector<uint32_t> docs(257);
    std::iota(docs.begin(), docs.end(), 0);
    auto valid_end = PostingCursor::FromGroup(
        std::span(bytes).subspan(4), group, Region{UINT64_MAX - 28, 28});
    if (valid_end.Next() != 0 ||
        !RegionIs(valid_end.CurrentPositionGroup(), UINT64_MAX - 28, 28))
        return false;

    const std::array<uint64_t, 2> maximal{UINT64_MAX - 28, 28};
    const auto huge =
        EncodePostingList(docs, std::span<const uint64_t>(maximal));
    PostingCursor huge_cursor(huge, docs.size(), docs.back(), UINT64_MAX);
    if (SeekValue(huge_cursor, docs.back()) != docs.back() ||
        !RegionIs(huge_cursor.CurrentPositionGroup(), UINT64_MAX - 28, 28))
        return false;

    const std::array<uint64_t, 2> overflowing{UINT64_MAX, 28};
    if (!Fails(
            [&] {
                EncodePostingList(docs, std::span<const uint64_t>(overflowing));
            },
            milvus::UnexpectedError))
        return false;

    folly::CancellationSource cancelled;
    milvus::OpContext context(cancelled.getToken());
    cancelled.requestCancellation();
    if (!Fails(
            [&] {
                EncodePostingList(
                    doc, std::span<const uint64_t>(length), &context);
            },
            milvus::FollyCancel) ||
        !Fails([&] { PostingCursor bad(bytes, 1, 0, uint64_t{28}, &context); },
               milvus::FollyCancel))
        return false;

    folly::CancellationSource during;
    milvus::OpContext during_context(during.getToken());
    cancel_on_allocation = &during;
    const bool interrupted = Fails(
        [&] {
            EncodePostingList(
                doc, std::span<const uint64_t>(length), &during_context);
        },
        milvus::FollyCancel);
    cancel_on_allocation = nullptr;

    fail_allocation = true;
    bool failed = false;
    try {
        EncodePostingList(doc, std::span<const uint64_t>(length));
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;
    return interrupted && failed && Check(257, true);
}
}  // namespace

TEST(AvocetPositionedPosting, Contracts) {
    try {
        for (size_t count :
             {0, 1, 255, 256, 257, 8191, 8192, 8193, 16384, 16385, 100000})
            if (!Check(count, false) || !Check(count, true))
                throw std::runtime_error("positioned posting scan/seek failed");
        if (!FixedAndFailures() || !CorruptionAndSkipping())
            throw std::runtime_error(
                "positioned posting failure contract failed");
    } catch (...) {
        fail_allocation = false;
        cancel_on_allocation = nullptr;
        throw;
    }
}
