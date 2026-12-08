// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "posting/posting_list.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <numeric>
#include <random>
#include <vector>

#include "common/EasyAssert.h"

namespace {
using avocet::detail::EncodePostingList;
using avocet::detail::PostingCursor;

// Copy borrowed docIDs immediately for the existing value oracle.
std::optional<uint32_t>
SeekValue(PostingCursor& cursor, uint32_t target) {
    const auto* value = cursor.Seek(target);
    return value ? std::optional(*value) : std::nullopt;
}

template <typename Action>
bool
FailsWith(Action action, milvus::ErrorCode expected) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == expected;
    }
    return false;
}

// Borrow from the owning buffer; another cursor cannot invalidate the result.
bool
CheckBorrowedSeek() {
    std::vector<uint32_t> docs(8193);
    for (size_t i = 0; i < docs.size(); ++i) docs[i] = UINT32_MAX - 8192 + i;
    const std::vector<uint64_t> lengths(33, 8192);
    const auto bytes = EncodePostingList(docs, lengths);
    PostingCursor cursor(bytes, docs.size(), docs.back(), 33 * uint64_t{8192});

    const auto* first = cursor.Seek(0);
    if (!first || *first != docs.front())
        return false;

    auto copy = cursor;
    const auto* copied = copy.Seek(0);
    if (!copied || copied == first || *copied != *first)
        return false;
    const auto* last = copy.Seek(UINT32_MAX);
    if (!last || *last != UINT32_MAX || *first != docs.front() ||
        copy.Ordinal() != 8192)
        return false;

    for (const size_t i : {0, 255, 256, 8191, 8192}) {
        const auto* found = cursor.Seek(docs[i]);
        const auto group = cursor.CurrentPositionGroup();
        if (!found || *found != docs[i] || cursor.Ordinal() != i || !group ||
            group->offset != i / 256 * 8192 || group->length != 8192)
            return false;
    }
    if (cursor.Next() || cursor.Seek(0) || cursor.Ordinal() ||
        cursor.CurrentPositionGroup())
        return false;

    for (const auto document : {0u, UINT32_MAX}) {
        PostingCursor single(document);
        const auto* found = single.Seek(0);
        if (!found || *found != document || single.Ordinal() != 0 ||
            !single.NextBatch().empty() || single.Seek(0))
            return false;
    }
    return true;
}

bool
CheckFixtures() {
    if (EncodePostingList({}) != std::vector<uint8_t>{0, 0, 0, 0}) {
        std::cerr << "empty list header differs\n";
        return false;
    }

    const std::array<uint32_t, 1> one{UINT32_MAX};

    // block_count=1, last_delta_minus_one=UINT32_MAX, body_len=6, TAIL body.
    const std::vector<uint8_t> singleton{
        1, 0, 0, 0, 255, 255, 255, 255, 6, 0, 3, 3, 255, 255, 255, 255};
    if (EncodePostingList(one) != singleton) {
        return false;
    }
    PostingCursor single(singleton, 1, UINT32_MAX);
    if (single.Next() != UINT32_MAX || single.Next() || SeekValue(single, 0)) {
        return false;
    }

    std::vector<uint32_t> docs(8193);
    std::iota(docs.begin(), docs.end(), 0);

    // 33 blocks => two groups. Ends are relative to the first block header.
    std::vector<uint8_t> expected{33, 0, 0, 0,  255, 31, 0,   0, 224, 0,
                                  0,  0, 0, 32, 0,   0,  233, 0, 0,   0};
    for (size_t i = 0; i < 32; ++i) {
        expected.insert(expected.end(), {255, 0, 0, 0, 1, 0, 0});
    }
    expected.insert(expected.end(), {0, 0, 0, 0, 3, 0, 3, 0, 0});
    if (EncodePostingList(docs) != expected) {
        std::cerr << "group directory differs from fixed bytes\n";
        return false;
    }

    PostingCursor grouped(expected, docs.size(), docs.back());
    return SeekValue(grouped, 8191) == 8191 && grouped.Next() == 8192 &&
           !grouped.Next();
}

bool
CheckInlineSingleton() {
    std::mt19937 random(4231);
    for (uint32_t document :
         {0u, 1u, 255u, 65536u, UINT32_MAX - 1, UINT32_MAX}) {
        const std::array<uint32_t, 1> docs{document};

        const auto bytes = EncodePostingList(docs);
        for (size_t trial = 0; trial < 100; ++trial) {
            PostingCursor actual(document);
            PostingCursor expected(bytes, 1, document);
            if (actual.Ordinal() || actual.CurrentPositionGroup())
                return false;
            for (size_t step = 0; step < 10; ++step) {
                const uint32_t target = step % 3 == 0 ? document : random();
                const bool seek = random() % 2;
                if ((seek ? SeekValue(actual, target) : actual.Next()) !=
                        (seek ? SeekValue(expected, target)
                              : expected.Next()) ||
                    actual.Ordinal() != expected.Ordinal() ||
                    actual.CurrentPositionGroup())
                    return false;

                // Copy and move must retain pending/current/EOF state without borrowed bytes.
                auto copy = actual;
                actual = std::move(copy);
            }
        }
    }
    return true;
}

bool
CheckBoundariesAndSeek() {
    std::mt19937_64 random(0x798153);
    for (size_t count :
         {0, 1, 255, 256, 257, 8191, 8192, 8193, 16384, 16385, 100000}) {
        std::vector<uint32_t> docs;
        docs.reserve(count);
        uint32_t last = 0;
        for (size_t i = 0; i < count; ++i) {
            last += 1 + random() % 71;
            docs.push_back(last);
        }

        const auto bytes = EncodePostingList(docs);
        const uint32_t max = docs.empty() ? 0 : docs.back();
        PostingCursor scan(bytes, docs.size(), max);
        if (scan.Ordinal())
            return false;
        size_t ordinal = 0;
        for (const auto document : docs) {
            if (scan.Next() != document || SeekValue(scan, 0) != document ||
                scan.Ordinal() != ordinal++) {
                std::cerr
                    << "sequential scan or forward-only invariant failed\n";
                return false;
            }
        }
        if (scan.Next() || SeekValue(scan, 0) || scan.Ordinal()) {
            return false;
        }

        for (size_t trial = 0; trial < 200; ++trial) {
            const uint32_t target = random() % (static_cast<uint64_t>(max) + 2);
            PostingCursor cursor(bytes, docs.size(), max);
            auto reference = std::lower_bound(docs.begin(), docs.end(), target);
            const auto found = SeekValue(cursor, target);
            if (cursor.Ordinal() !=
                (reference == docs.end()
                     ? std::nullopt
                     : std::optional<uint64_t>(reference - docs.begin())))
                return false;
            if (reference == docs.end()) {
                if (found || SeekValue(cursor, 0) || cursor.Next()) {
                    return false;
                }
            } else if (found != *reference ||
                       SeekValue(cursor, target) != *reference ||
                       SeekValue(cursor, 0) != *reference) {
                return false;
            } else {
                ++reference;
                const auto next = cursor.Next();
                if ((reference == docs.end() && next) ||
                    (reference != docs.end() && next != *reference)) {
                    return false;
                }
            }
        }
    }
    return true;
}

bool
CheckMixedNavigation() {
    std::mt19937_64 random(0x719c);
    std::vector<uint32_t> docs(20000);
    for (size_t i = 0; i < docs.size(); ++i) {
        docs[i] = UINT32_MAX - static_cast<uint32_t>((docs.size() - 1 - i) * 3);
    }

    const auto bytes = EncodePostingList(docs);
    PostingCursor cursor(bytes, docs.size(), UINT32_MAX);
    size_t position = 0;
    if (cursor.Next() != docs[0]) {
        return false;
    }
    for (size_t i = 0; i < 2000 && position < docs.size(); ++i) {
        std::optional<uint32_t> actual;
        if (random() % 3 == 0) {
            ++position;
            actual = cursor.Next();
        } else {
            const uint64_t target =
                static_cast<uint64_t>(docs[position]) + random() % 97;
            const auto bounded =
                static_cast<uint32_t>(std::min(target, uint64_t{UINT32_MAX}));
            position =
                std::lower_bound(docs.begin() + position, docs.end(), bounded) -
                docs.begin();
            actual = SeekValue(cursor, bounded);
        }

        if (cursor.Ordinal() != (position == docs.size()
                                     ? std::nullopt
                                     : std::optional<uint64_t>(position)))
            return false;
        if ((position == docs.size() && actual) ||
            (position < docs.size() && actual != docs[position])) {
            return false;
        }
    }

    // UINT32_MAX remains seekable, and a subsequent Next exhausts the cursor.
    PostingCursor last(bytes, docs.size(), UINT32_MAX);
    return SeekValue(last, UINT32_MAX) == UINT32_MAX && !last.Next() &&
           !SeekValue(last, 0);
}

bool
CheckCorruptBlockDoesNotExposeDocuments() {
    for (size_t count : {256, 512}) {
        std::vector<uint32_t> docs(count);
        std::iota(docs.begin(), docs.end(), 0);
        docs.back() = UINT32_MAX;
        auto bytes = EncodePostingList(docs);
        const auto payload = bytes.size() - 256 * 4;
        if (bytes[payload - 2] != 1 || bytes[payload - 1] != 32)
            return false;

        std::fill(bytes.begin() + payload, bytes.end(), 0xff);
        for (unsigned operation = 0; operation < 3; ++operation) {
            PostingCursor cursor(bytes, count, UINT32_MAX);
            if (count == 512) {
                const auto first = cursor.NextBatch();
                if (first.size() != 256 ||
                    !std::equal(first.begin(), first.end(), docs.begin()))
                    return false;
            }

            if (!FailsWith(
                    [&] {
                        if (operation == 0)
                            (void)cursor.Next();
                        else if (operation == 1)
                            (void)SeekValue(cursor, count - 256);
                        else
                            (void)cursor.NextBatch();
                    },
                    milvus::DataFormatBroken))
                return false;
        }
    }
    return true;
}

bool
CheckSkippedBodies() {
    std::vector<uint32_t> docs(16385);
    std::iota(docs.begin(), docs.end(), 0);
    auto bytes = EncodePostingList(docs);
    if (bytes.size() <= 34) {
        return false;
    }

    // Three directory entries, then first block's six-byte header and body.
    bytes[4 + 3 * 8 + 6] = 255;
    PostingCursor direct(bytes, docs.size(), docs.back());
    PostingCursor within_group(bytes, docs.size(), docs.back());
    if (SeekValue(direct, 16384) != 16384 ||
        SeekValue(within_group, 256) != 256) {
        std::cerr << "seek decoded an unrelated block\n";
        return false;
    }

    PostingCursor scan(bytes, docs.size(), docs.back());
    return FailsWith([&] { (void)scan.Next(); }, milvus::DataFormatBroken);
}

bool
CheckGroupWindows(bool near_max) {
    for (size_t count : {0, 1, 255, 256, 8192, 8193, 16384, 16385, 100000}) {
        std::vector<uint32_t> docs(count);
        for (size_t i = 0; i < count; ++i)
            docs[i] = near_max ? UINT32_MAX -
                                     static_cast<uint32_t>((count - 1 - i) * 19)
                               : static_cast<uint32_t>(i * 19 + 3);

        const auto bytes = EncodePostingList(docs);
        const auto header_size = avocet::detail::PostingListHeaderSize(count);
        if (header_size > bytes.size())
            return false;
        const auto header = std::span(bytes).first(header_size);
        avocet::detail::PostingListLayout layout(
            header, bytes.size(), count, count == 0 ? 0 : docs.back());
        if (layout.GroupCount() != (count + 8191) / 8192)
            return false;
        size_t position = 0;
        for (size_t i = 0; i < layout.GroupCount(); ++i) {
            const auto group = layout.Group(i);
            if (group.length > 32 * 1091 || group.offset > bytes.size() ||
                group.length > bytes.size() - group.offset)
                return false;

            // Own only this group's bytes, proving the cursor needs no earlier data.
            const auto span =
                std::span(bytes).subspan(group.offset, group.length);
            const std::vector<uint8_t> window(span.begin(), span.end());
            auto cursor = PostingCursor::FromGroup(window, group);
            if (cursor.Ordinal())
                return false;
            size_t group_ordinal = 0;
            while (auto doc = cursor.Next()) {
                if (cursor.Ordinal() != group_ordinal++)
                    return false;
                if (position == docs.size() || *doc != docs[position++])
                    return false;
            }
            if (cursor.Ordinal())
                return false;

            auto batches = PostingCursor::FromGroup(window, group);
            size_t batch_ordinal = 0;
            while (true) {
                const auto values = batches.NextBatch();
                if (values.empty())
                    break;
                if (values.size() > group.document_frequency - batch_ordinal)
                    return false;
                for (const auto value : values)
                    if (value != docs[position - group.document_frequency +
                                      batch_ordinal++])
                        return false;
                if (batches.Ordinal() != batch_ordinal - 1)
                    return false;
            }
            if (batch_ordinal != group.document_frequency || batches.Ordinal())
                return false;

            auto seek = PostingCursor::FromGroup(window, group);
            if (SeekValue(seek, group.max_docid) != group.max_docid ||
                seek.Ordinal() != group.document_frequency - 1 || seek.Next() ||
                seek.Ordinal())
                return false;

            if (!FailsWith(
                    [&] {
                        (void)PostingCursor::FromGroup(
                            std::span(window).first(window.size() - 1), group);
                    },
                    milvus::DataFormatBroken))
                return false;
        }

        if (position != docs.size() ||
            !FailsWith([&] { (void)layout.Group(layout.GroupCount()); },
                       milvus::UnexpectedError))
            return false;
    }
    return true;
}

bool
CheckCorruption() {
    std::vector<uint32_t> docs(8193);
    std::iota(docs.begin(), docs.end(), 0);

    const auto bytes = EncodePostingList(docs);
    if (bytes.size() <= 26) {
        return false;
    }
    const auto fails =
        [&](std::span<const uint8_t> input, uint64_t count, uint32_t max) {
            const bool batch_failed = FailsWith(
                [&] {
                    PostingCursor cursor(input, count, max);
                    while (!cursor.NextBatch().empty()) {
                    }
                },
                milvus::DataFormatBroken);
            if (!batch_failed)
                return false;
            return FailsWith(
                [&] {
                    PostingCursor cursor(input, count, max);
                    while (cursor.Next()) {
                    }
                },
                milvus::DataFormatBroken);
        };

    for (size_t n = 0; n < bytes.size(); ++n) {
        if (!fails(std::span(bytes).first(n), docs.size(), docs.back())) {
            std::cerr << "truncated list accepted\n";
            return false;
        }
    }

    // Directory count, endpoint, order and referenced extent mutations.
    for (size_t offset : {0, 4, 8, 12, 16, 20, 24, 26}) {
        auto corrupt = bytes;
        corrupt[offset] ^= 0xff;
        if (!fails(corrupt, docs.size(), docs.back())) {
            std::cerr << "corrupt list field accepted: " << offset << '\n';
            return false;
        }
    }

    auto trailing = bytes;
    trailing.push_back(0);
    if (!fails(trailing, docs.size(), docs.back()) ||
        !fails(bytes, docs.size() + 256, docs.back()) ||
        !fails(bytes, docs.size(), docs.back() - 1) ||
        !fails(bytes, (uint64_t{1} << 32) + 1, UINT32_MAX)) {
        return false;
    }

    const std::array<uint32_t, 2> bad{2, 1};
    return FailsWith([&] { (void)EncodePostingList(bad); },
                     milvus::UnexpectedError);
}

// Compare batch navigation with the scalar cursor, including their shared state.
bool
CheckBatches() {
    std::mt19937 random(73191);
    for (size_t count : {0, 1, 255, 256, 257, 8191, 8192, 8193, 16385}) {
        for (bool positioned : {false, true}) {
            std::vector<uint32_t> docs(count);
            for (size_t i = 0; i < count; ++i)
                docs[i] =
                    UINT32_MAX - static_cast<uint32_t>((count - 1 - i) * 19);
            std::vector<uint64_t> lengths((count + 255) / 256, 8192);
            const auto bytes = EncodePostingList(
                docs,
                positioned ? std::optional<std::span<const uint64_t>>(lengths)
                           : std::nullopt);
            const auto positions =
                positioned ? std::optional<uint64_t>(lengths.size() * 8192)
                           : std::nullopt;
            const auto max = count ? docs.back() : 0;
            for (bool mixed : {false, true}) {
                PostingCursor batch(bytes, count, max, positions);
                PostingCursor scalar(bytes, count, max, positions);
                size_t visited = 0;
                while (true) {
                    if (mixed && random() % 3 == 0 && count) {
                        const auto target = docs[random() % count];
                        if (SeekValue(batch, target) !=
                            SeekValue(scalar, target))
                            return false;
                    } else if (mixed && random() % 3 == 0) {
                        if (batch.Next() != scalar.Next())
                            return false;
                    }

                    const auto values = batch.NextBatch();
                    if (!mixed &&
                        values.size() != std::min(size_t{256}, count - visited))
                        return false;
                    if (values.size() > 256)
                        return false;
                    for (const auto value : values) {
                        if (scalar.Next() != value)
                            return false;
                        ++visited;
                    }
                    if (values.empty() && scalar.Next())
                        return false;

                    const auto actual_group = batch.CurrentPositionGroup();
                    const auto expected_group = scalar.CurrentPositionGroup();
                    if (batch.Ordinal() != scalar.Ordinal() ||
                        actual_group.has_value() !=
                            expected_group.has_value() ||
                        (actual_group &&
                         (actual_group->offset != expected_group->offset ||
                          actual_group->length != expected_group->length)))
                        return false;
                    if (values.empty())
                        break;
                    const auto last = values.back();
                    if (SeekValue(batch, 0) != last)
                        return false;
                }
                if (!batch.NextBatch().empty() || batch.Next() ||
                    SeekValue(batch, 0) || batch.Ordinal() ||
                    batch.CurrentPositionGroup())
                    return false;
            }
        }
    }

    for (uint32_t document : {0u, UINT32_MAX}) {
        PostingCursor singleton(document);
        const auto values = singleton.NextBatch();
        if (values.size() != 1 || values.front() != document ||
            singleton.Ordinal() != 0 || SeekValue(singleton, 0) != document ||
            !singleton.NextBatch().empty() || singleton.Next())
            return false;
    }

    std::vector<uint32_t> docs(8193);
    std::iota(docs.begin(), docs.end(), 0);
    auto bytes = EncodePostingList(docs);
    const auto header = avocet::detail::PostingListHeaderSize(docs.size());

    // Corrupt the second block: returning the first must not eagerly decode it.
    bytes[header + 7 + 6] = 255;
    PostingCursor broken(bytes, docs.size(), docs.back());
    return broken.NextBatch().size() == 256 &&
           FailsWith([&] { (void)broken.NextBatch(); },
                     milvus::DataFormatBroken);
}
}  // namespace

TEST(AvocetPostingList, BorrowedSeek) {
    ASSERT_TRUE(CheckBorrowedSeek());
}

TEST(AvocetPostingList, Fixtures) {
    ASSERT_TRUE(CheckFixtures());
}

TEST(AvocetPostingList, InlineSingleton) {
    ASSERT_TRUE(CheckInlineSingleton());
}

TEST(AvocetPostingList, BoundariesAndSeek) {
    ASSERT_TRUE(CheckBoundariesAndSeek());
}

TEST(AvocetPostingList, CorruptBlockDoesNotExposeDocuments) {
    ASSERT_TRUE(CheckCorruptBlockDoesNotExposeDocuments());
}

TEST(AvocetPostingList, SkippedBodies) {
    ASSERT_TRUE(CheckSkippedBodies());
}

TEST(AvocetPostingList, MixedNavigation) {
    ASSERT_TRUE(CheckMixedNavigation());
}

TEST(AvocetPostingList, Corruption) {
    ASSERT_TRUE(CheckCorruption());
}

TEST(AvocetPostingList, GroupWindowsWithoutPositions) {
    ASSERT_TRUE(CheckGroupWindows(false));
}

TEST(AvocetPostingList, GroupWindowsWithPositions) {
    ASSERT_TRUE(CheckGroupWindows(true));
}

TEST(AvocetPostingList, Batches) {
    ASSERT_TRUE(CheckBatches());
}
