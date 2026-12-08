// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/posting_reads.h"
#include "storage/query_batch.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <numeric>

namespace {
using namespace avocet;
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

// Before the batch API exists, the single-document API supplies only one value:
// the same behavioral oracle must reject that incomplete block.
template <class Cursor>
std::span<const uint32_t>
ResidentBatch(Cursor& cursor, uint32_t target) {
    if constexpr (requires { cursor.SeekBatch(target); })
        return cursor.SeekBatch(target);
    else {
        const auto* value = cursor.Seek(target);
        return value ? std::span(value, 1) : std::span<const uint32_t>{};
    }
}

template <class Cursor>
std::span<const uint32_t>
BufferedBatch(Cursor& cursor, uint32_t target, uint32_t& fallback) {
    if constexpr (requires { cursor.SeekBatchBuffered(target); })
        return cursor.SeekBatchBuffered(target);
    else {
        const auto value = cursor.SeekBuffered(target);
        if (!value)
            return {};
        fallback = *value;
        return {&fallback, 1};
    }
}

// Seeking returns the suffix of one block and leaves the cursor on its first value.
template <class Cursor, class Read>
void
Check(Cursor& cursor, Read read, const std::vector<uint32_t>& docs) {
    for (size_t rank : {size_t{0},
                        size_t{1},
                        size_t{255},
                        size_t{256},
                        size_t{8191},
                        size_t{8192},
                        docs.size() - 1}) {
        const auto span = read(docs[rank]);
        const auto end = std::min(docs.size(), (rank / 256 + 1) * 256);
        Require(span.size() == end - rank,
                "Seek must return the complete remaining block");
        Require(std::equal(span.begin(), span.end(), docs.begin() + rank),
                "batch documents differ");
        Require(cursor.Ordinal() == rank,
                "batch moved ordinal past first returned document");

        const auto repeated = read(0);
        Require(
            repeated.data() == span.data() && repeated.size() == span.size(),
            "batch seek rewound or copied its buffer");
    }

    Require(read(UINT32_MAX).empty(), "seek past maximum returned data");
    Require(read(0).empty() && !cursor.Ordinal(), "EOF was not sticky");
}

void
Resident(bool positioned) {
    std::vector<uint32_t> docs(8501);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = 3 * i + 5;
    const std::vector<uint64_t> lengths((docs.size() + 255) / 256, 64);
    const auto bytes = EncodePostingList(
        docs,
        positioned ? std::optional<std::span<const uint64_t>>(lengths)
                   : std::nullopt);

    PostingCursor cursor(
        bytes,
        docs.size(),
        docs.back(),
        positioned ? std::optional(lengths.size() * 64) : std::nullopt);

    Check(
        cursor,
        [&](uint32_t target) { return ResidentBatch(cursor, target); },
        docs);

    for (uint32_t doc : {0u, UINT32_MAX}) {
        PostingCursor singleton(doc);
        const auto batch = ResidentBatch(singleton, 0);
        Require(batch.size() == 1 && batch.front() == doc,
                "singleton batch differs");
        Require(!singleton.Next() && ResidentBatch(singleton, 0).empty(),
                "singleton EOF differs");
    }

    const std::array<uint32_t, 3> edge{
        UINT32_MAX - 5, UINT32_MAX - 1, UINT32_MAX};
    const auto encoded = EncodePostingList(edge);
    PostingCursor tail(encoded, edge.size(), edge.back());
    const auto span = ResidentBatch(tail, UINT32_MAX);
    Require(span.size() == 1 && span.front() == UINT32_MAX,
            "max docID became EOF");
    Require(!tail.Next() && ResidentBatch(tail, 0).empty(),
            "max docID exhaustion differs");
}

void
Cached(CacheBacking backing, bool positioned) {
    std::vector<uint32_t> docs(8501);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = 3 * i + 5;
    const std::vector<uint64_t> lengths((docs.size() + 255) / 256, 64);
    const auto bytes = EncodePostingList(
        docs,
        positioned ? std::optional<std::span<const uint64_t>>(lengths)
                   : std::nullopt);

    const auto input =
        std::make_shared<milvus::MemoryInputStream>(bytes.data(), bytes.size());
    std::vector<CachedEntry> entries(2, {{input, 0, 0, 0}, true});
    entries.push_back(
        {{input, 0, bytes.size(), ~folly::crc32c(bytes.data(), bytes.size())},
         true});
    CachedStorage storage(std::move(entries),
                          backing,
                          backing == CacheBacking::LocalFile ? "/tmp" : "");
    ByteTermDescriptor term{
        {"", docs.size(), docs.front(), docs.back(), {0, bytes.size()}},
        positioned ? std::optional(Region{0, lengths.size() * 64})
                   : std::nullopt};

    auto cursor = PostingReads::Open(
        storage, bytes.size(), term, 2 * kSliceBytes, nullptr);
    uint32_t fallback = 0;
    Require(BufferedBatch(cursor, 0, fallback).empty(),
            "buffered seek unexpectedly performed I/O");

    const auto read = [&](uint32_t target) {
        auto span = BufferedBatch(cursor, target, fallback);
        if (!span.empty())
            return span;
        const auto plan = cursor.PlanSeek(target);
        if (!plan)
            return span;
        cursor.DecodeGroup(
            plan->group,
            storage.Prepare(std::array{plan->range}, 2 * kSliceBytes, nullptr));
        return BufferedBatch(cursor, target, fallback);
    };

    Check(cursor, read, docs);

    for (uint32_t doc : {0u, UINT32_MAX}) {
        const ByteTermDescriptor single{{"", 1, doc, doc, {0, 0}},
                                        std::nullopt};
        auto inline_cursor = PostingReads::Open(
            storage, bytes.size(), single, 2 * kSliceBytes, nullptr);
        const auto span = BufferedBatch(inline_cursor, 0, fallback);
        Require(span.size() == 1 && span.front() == doc &&
                    inline_cursor.Ordinal() == 0,
                "cached singleton batch differs");
        Require(!inline_cursor.NextBuffered() &&
                    BufferedBatch(inline_cursor, 0, fallback).empty(),
                "cached singleton EOF differs");
    }

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cancelled = PostingReads::Open(
        storage, bytes.size(), term, 2 * kSliceBytes, &context);
    cancel.requestCancellation();

    try {
        (void)BufferedBatch(cancelled, 0, fallback);
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::FollyCancel,
                "wrong cancellation category");
        return;
    }
    throw std::runtime_error("batch ignored cancellation");
}
}  // namespace

TEST(AvocetPostingBatchSeek, Contracts) {
    constexpr int64_t capacity = 64 * kSliceBytes;
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {capacity, capacity, capacity, capacity, capacity, capacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));

    for (bool positioned : {false, true}) {
        Resident(positioned);
        Cached(CacheBacking::Memory, positioned);
        Cached(CacheBacking::LocalFile, positioned);
    }
    std::cout << "batch seek checks passed\n";
}
