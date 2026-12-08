// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/posting_list.h"
#include "posting/posting_codec.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <numeric>

namespace {
uint64_t decoded_blocks = 0;
uint64_t bitset_seeks = 0;
}  // namespace

void
    RealDecode(std::span<const uint8_t>, int64_t, uint32_t, std::span<uint32_t>) asm(
        "__real__"
        "ZN6avocet6detail18DecodePostingBlockESt4spanIKhLm18446744073709551615E"
        "EljS1_IjLm18446744073709551615EE");
void
    WrapDecode(std::span<const uint8_t>, int64_t, uint32_t, std::span<uint32_t>) asm(
        "__wrap__"
        "ZN6avocet6detail18DecodePostingBlockESt4spanIKhLm18446744073709551615E"
        "EljS1_IjLm18446744073709551615EE");

// Separate instrumented executable; never use its latency as the performance result.
void
WrapDecode(std::span<const uint8_t> bytes,
           int64_t previous,
           uint32_t last,
           std::span<uint32_t> output) {
    ++decoded_blocks;
    RealDecode(bytes, previous, last, output);
}

using BitsetHit = std::optional<std::pair<uint32_t, size_t>>;
BitsetHit
RealBitsetSeek(const avocet::detail::BitsetPostingBlock*, uint32_t) asm(
    "__real__ZNK6avocet6detail18BitsetPostingBlock4SeekEj");
BitsetHit
WrapBitsetSeek(const avocet::detail::BitsetPostingBlock*, uint32_t) asm(
    "__wrap__ZNK6avocet6detail18BitsetPostingBlock4SeekEj");

BitsetHit
WrapBitsetSeek(const avocet::detail::BitsetPostingBlock* block,
               uint32_t target) {
    ++bitset_seeks;
    return RealBitsetSeek(block, target);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

// Real cursors must find docIDs and ranks without expanding a BITSET block.
void
Check(bool positioned, bool maximum) {
    std::vector<uint32_t> docs(8704);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = i + 2 * (i / 4);
    const auto base = maximum ? UINT32_MAX - docs.back() : 0;
    for (auto& doc : docs) doc += base;
    const std::vector<uint64_t> lengths(docs.size() / 256, 23);
    const auto bytes = EncodePostingList(
        docs,
        positioned ? std::optional<std::span<const uint64_t>>(lengths)
                   : std::nullopt);
    const auto total = positioned ? std::optional<uint64_t>(23 * lengths.size())
                                  : std::nullopt;
    const auto header = PostingListHeaderSize(docs.size(), positioned);
    Require(maximum || bytes[header + 6 + (positioned ? 8 : 0)] == 2,
            "fixture is not BITSET");

    PostingCursor cursor(bytes, docs.size(), docs.back(), total);
    decoded_blocks = 0;
    for (const size_t rank : {0u, 1u, 127u, 255u, 256u, 8191u, 8192u, 8703u}) {
        decoded_blocks = 0;
        const auto* hit = cursor.Seek(docs[rank]);
        Require(hit && *hit == docs[rank] && cursor.Ordinal() == rank,
                "compressed Seek/rank differs");
        Require((maximum && rank < 256) || decoded_blocks == 0,
                "BITSET Seek expanded a full docID block");
        Require(cursor.CurrentBlockLastDocument() ==
                    docs[(rank / 256 + 1) * 256 - 1],
                "block last differs");
        Require(*cursor.Seek(0) == docs[rank], "Seek rewound");
        if (positioned) {
            const auto range = cursor.CurrentPositionGroup();
            Require(range && range->offset == (rank / 256) * 23 &&
                        range->length == 23,
                    "position range differs");
        }
    }

    Require(!cursor.Next() && !cursor.Seek(0) && !cursor.Ordinal(),
            "EOF is not sticky");

    // Exercise transitions between compressed Seek and materialized traversal.
    PostingCursor mixed(bytes, docs.size(), docs.back(), total);
    for (const size_t rank : {1u, 256u, 8192u}) {
        Require(*mixed.Seek(docs[rank]) == docs[rank], "mixed seek differs");
        Require(mixed.Next() == docs[rank + 1] && mixed.Ordinal() == rank + 1,
                "mixed Next differs");
        const auto batch = mixed.SeekBatch(docs[rank + 2]);
        const auto end = (rank / 256 + 1) * 256;
        Require(
            batch.size() == end - rank - 2 &&
                std::equal(batch.begin(), batch.end(), docs.begin() + rank + 2),
            "mixed SeekBatch differs");
        const auto next = mixed.NextBatch();
        Require(
            next.size() == end - rank - 3 &&
                std::equal(next.begin(), next.end(), docs.begin() + rank + 3),
            "mixed NextBatch differs");
    }

    PostingCursor batched(bytes, docs.size(), docs.back(), total);
    for (const size_t rank : {127u, 8193u}) {
        Require(*batched.Seek(docs[rank]) == docs[rank],
                "batch preparation seek differs");
        const auto batch = batched.SeekBatch(docs[rank]);
        Require(
            batch.size() == 256 - rank % 256 &&
                std::equal(batch.begin(), batch.end(), docs.begin() + rank) &&
                batched.Ordinal() == rank,
            "compressed-to-batch transition differs");
    }

    // Repeated forward hits in one block must stop probing its compressed bitmap.
    PostingCursor dense(bytes, docs.size(), docs.back(), total);
    bitset_seeks = 0;
    for (size_t rank = 256; rank < 512; ++rank) {
        const auto* hit = dense.Seek(docs[rank]);
        Require(hit && *hit == docs[rank] && dense.Ordinal() == rank,
                "dense Seek/rank differs");
    }

    Require(bitset_seeks > 0 && bitset_seeks <= 8,
            "dense Seek repeatedly probed the compressed block");
    Require(dense.Next() == docs[512] && dense.Ordinal() == 512,
            "dense transition differs");

    // Every scalar target, including holes, must agree with lower_bound.
    PostingCursor exact(bytes, docs.size(), docs.back(), total);
    for (uint64_t target = docs.front(); target <= docs.back(); ++target) {
        const auto want = std::lower_bound(docs.begin(), docs.end(), target);
        const auto* got = exact.Seek(target);
        Require(got && *got == *want &&
                    exact.Ordinal() == size_t(want - docs.begin()),
                "hole/rank differs");
    }

    // Remove a set bit from a visited full block; seeking its first hit must
    // reject the whole body, even if the damaged byte lies after that hit.
    if (maximum)
        return;
    auto damaged = bytes;
    const auto body = header + 6 + (positioned ? 8 : 0);
    damaged[body + 2] &= damaged[body + 2] - 1;

    try {
        PostingCursor broken(damaged, docs.size(), docs.back(), total);
        (void)broken.Seek(docs.front());
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::DataFormatBroken,
                "wrong corrupt category");
        return;
    }
    throw std::runtime_error("compressed seek accepted corrupt count");
}
}  // namespace

TEST(AvocetCompressedBitsetSeek, Contracts) {
    for (bool positioned : {false, true})
        for (bool maximum : {false, true}) Check(positioned, maximum);
    std::cout << "compressed BITSET seek checks passed\n";
}
