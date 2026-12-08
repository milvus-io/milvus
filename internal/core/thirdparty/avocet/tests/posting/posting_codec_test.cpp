// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "posting/posting_codec.h"

#include <algorithm>
#include <array>
#include <iostream>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <vector>

#include "common/EasyAssert.h"

namespace {
using avocet::detail::DecodePostingBlock;
using avocet::detail::EncodePostingBlock;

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

bool
CheckFixtures() {
    std::vector<uint32_t> docs(256);
    std::iota(docs.begin(), docs.end(), 0);
    if (EncodePostingBlock(docs, -1) != std::vector<uint8_t>{0}) {
        std::cerr << "RUN bytes differ from fixture\n";
        return false;
    }

    std::array<uint32_t, 256> decoded{};
    DecodePostingBlock(std::array<uint8_t, 1>{0}, -1, 255, decoded);
    if (!std::equal(docs.begin(), docs.end(), decoded.begin())) {
        return false;
    }

    for (size_t i = 0; i < docs.size(); ++i) {
        docs[i] = 2 * i + 1;
    }

    // FOR encodes gap-1 = 1 at width 1; 256 one bits.
    std::vector<uint8_t> expected(34, 0xff);
    expected[0] = 1;
    expected[1] = 1;
    if (EncodePostingBlock(docs, -1) != expected) {
        std::cerr << "FOR bytes differ from fixture\n";
        return false;
    }
    DecodePostingBlock(expected, -1, 511, decoded);
    if (!std::equal(docs.begin(), docs.end(), decoded.begin())) {
        return false;
    }

    // One large gap makes a 64-byte bitmap smaller than width-8 FOR.
    std::iota(docs.begin(), docs.end(), 0);
    docs.back() = 510;
    expected.assign(65, 0);
    expected[0] = 2;
    std::fill(expected.begin() + 1, expected.begin() + 32, 0xff);
    expected[32] = 0x7f;
    expected[64] = 0x40;
    if (EncodePostingBlock(docs, -1) != expected) {
        std::cerr << "BITSET bytes differ from fixture\n";
        return false;
    }
    DecodePostingBlock(expected, -1, 510, decoded);
    if (!std::equal(docs.begin(), docs.end(), decoded.begin())) {
        return false;
    }

    // TAIL lengths 1,2,3,4 => control 0xe4. Values are gap-1.
    const std::array<uint32_t, 4> tail{0, 257, 65794, 16843011};
    const std::vector<uint8_t> tail_bytes{
        3, 0xe4, 0, 0, 1, 0, 0, 1, 0, 0, 0, 1};
    if (EncodePostingBlock(tail, -1) != tail_bytes) {
        std::cerr << "TAIL bytes differ from fixture\n";
        return false;
    }
    std::array<uint32_t, 4> tail_output{};
    DecodePostingBlock(tail_bytes, -1, tail.back(), tail_output);
    const std::array<uint32_t, 1> max_doc{UINT32_MAX};
    return tail_output == tail &&
           EncodePostingBlock(max_doc, -1) ==
               std::vector<uint8_t>({3, 3, 255, 255, 255, 255});
}

bool
CheckRoundTripsAndTruncation() {
    std::mt19937_64 random(0x76bb156);
    for (size_t trial = 0; trial < 3000; ++trial) {
        const size_t count = trial % 256 + 1;
        std::vector<uint32_t> docs;
        docs.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            docs.push_back(static_cast<uint32_t>(random()));
        }
        std::sort(docs.begin(), docs.end());
        docs.erase(std::unique(docs.begin(), docs.end()), docs.end());
        const int64_t previous = trial % 2 == 0 || docs.front() == 0
                                     ? -1
                                     : static_cast<int64_t>(docs.front()) - 1;

        const auto encoded = EncodePostingBlock(docs, previous);
        std::vector<uint32_t> guarded(docs.size() + 2, 0x12345678);
        const auto output = std::span(guarded).subspan(1, docs.size());
        DecodePostingBlock(encoded, previous, docs.back(), output);
        if (!std::equal(docs.begin(), docs.end(), output.begin()) ||
            guarded.front() != 0x12345678 || guarded.back() != 0x12345678) {
            std::cerr << "random round-trip or output bounds failure\n";
            return false;
        }

        if (trial < 256) {
            for (size_t n = 0; n < encoded.size(); ++n) {
                if (!FailsWith(
                        [&] {
                            DecodePostingBlock(std::span(encoded).first(n),
                                               previous,
                                               docs.back(),
                                               output);
                        },
                        milvus::DataFormatBroken)) {
                    std::cerr << "truncated block accepted\n";
                    return false;
                }
            }
        }

        auto trailing = encoded;
        trailing.push_back(0);
        if (!FailsWith(
                [&] {
                    DecodePostingBlock(trailing, previous, docs.back(), output);
                },
                milvus::DataFormatBroken)) {
            return false;
        }
    }
    return true;
}

bool
CheckWidthsAndMaximum() {
    std::array<uint32_t, 256> docs;
    std::array<uint32_t, 256> output;
    for (unsigned width = 1; width <= 32; ++width) {
        docs[0] = uint32_t{1} << (width - 1);
        for (size_t i = 1; i < docs.size(); ++i) {
            docs[i] = docs[i - 1] + 1;
        }

        const auto body = EncodePostingBlock(docs, -1);
        DecodePostingBlock(body, -1, docs.back(), output);
        if (docs != output) {
            return false;
        }
    }

    std::iota(docs.begin(), docs.end(), UINT32_MAX - 255);
    const int64_t previous = static_cast<int64_t>(docs.front()) - 1;
    const auto run = EncodePostingBlock(docs, previous);
    DecodePostingBlock(run, previous, UINT32_MAX, output);
    if (run != std::vector<uint8_t>{0} || docs != output) {
        return false;
    }

    std::array<uint32_t, 1> tail_output{};
    DecodePostingBlock(std::array<uint8_t, 6>{3, 3, 255, 255, 255, 255},
                       -1,
                       UINT32_MAX,
                       tail_output);
    return tail_output[0] == UINT32_MAX;
}

// Pack independently of the writer, which may choose BITSET for small widths.
bool
CheckPackedWidths() {
    std::mt19937 random(12943);
    for (unsigned width = 1; width <= 32; ++width) {
        for (const size_t peak :
             {0, 3, 4, 7, 8, 31, 127, 239, 240, 247, 248, 255}) {
            std::array<uint32_t, 256> gaps;
            const auto low_mask = (uint32_t{1} << std::min(width, 16u)) - 1;
            for (auto& gap : gaps) gap = random() & low_mask;
            gaps[peak] |= uint32_t{1} << (width - 1);

            std::vector<uint8_t> body(2 + 32 * width, 0);
            body[0] = 1;
            body[1] = width;
            for (size_t i = 0; i < gaps.size(); ++i)
                for (unsigned bit = 0; bit < width; ++bit)
                    body[2 + (i * width + bit) / 8] |=
                        ((gaps[i] >> bit) & 1) << ((i * width + bit) % 8);

            const auto distance =
                std::accumulate(gaps.begin(), gaps.end(), uint64_t{256});
            for (const int64_t previous :
                 {int64_t{-1}, static_cast<int64_t>(UINT32_MAX - distance)}) {
                std::array<uint32_t, 256> expected;
                auto last = previous;
                for (size_t i = 0; i < gaps.size(); ++i) {
                    last += int64_t{gaps[i]} + 1;
                    expected[i] = static_cast<uint32_t>(last);
                }
                for (size_t offset = 0; offset < 32; ++offset) {
                    // Exact allocation makes a wide read past the last byte visible to ASan.
                    auto storage =
                        std::make_unique<uint8_t[]>(offset + body.size());
                    std::copy(body.begin(), body.end(), storage.get() + offset);
                    const std::span<const uint8_t> input(storage.get() + offset,
                                                         body.size());
                    std::array<uint32_t, 258> guarded;
                    guarded.fill(0x12345678);
                    const auto output = std::span(guarded).subspan(1, 256);

                    DecodePostingBlock(
                        input, previous, expected.back(), output);
                    if (!std::equal(
                            expected.begin(), expected.end(), output.begin()))
                        return false;

                    for (size_t missing = 1; missing <= 4; ++missing)
                        if (!FailsWith(
                                [&] {
                                    DecodePostingBlock(
                                        input.first(input.size() - missing),
                                        previous,
                                        expected.back(),
                                        output);
                                },
                                milvus::DataFormatBroken))
                            return false;
                    if (!FailsWith(
                            [&] {
                                DecodePostingBlock(input,
                                                   previous,
                                                   expected.back() - 1,
                                                   output);
                            },
                            milvus::DataFormatBroken))
                        return false;
                    if (guarded.front() != 0x12345678 ||
                        guarded.back() != 0x12345678)
                        return false;
                }
            }

            std::fill(body.begin() + 2, body.end(), 0);
            std::array<uint32_t, 256> output;
            if (!FailsWith([&] { DecodePostingBlock(body, -1, 255, output); },
                           milvus::DataFormatBroken))
                return false;
        }
    }
    return true;
}

// Independent control/value fixtures include every legal final control byte.
bool
CheckTailWidths() {
    for (const size_t count : {1, 2, 3, 4, 5, 231, 232, 233, 255}) {
        constexpr std::array<unsigned, 5> controls{0, 0x55, 0xaa, 0xff, 0xe4};
        const unsigned patterns =
            count <= 4 ? 1u << (2 * count) : controls.size() + 1;
        for (unsigned pattern = 0; pattern < patterns; ++pattern) {
            std::vector<uint8_t> body{3};
            std::vector<uint32_t> gaps;
            gaps.reserve(count);
            std::vector<size_t> high_offsets;
            high_offsets.reserve(count);
            for (size_t begin = 0; begin < count; begin += 4) {
                const auto group = std::min(size_t{4}, count - begin);

                // Alternate uniform and mixed groups to exercise transitions.
                const auto full_control = count <= 4 ? pattern
                                          : pattern == controls.size()
                                              ? (begin % 8 == 0 ? 0x55 : 0xe4)
                                              : controls[pattern];
                const unsigned control =
                    full_control & ((1u << (2 * group)) - 1);
                body.push_back(control);
                for (size_t i = 0; i < group; ++i) {
                    const unsigned bytes = 1 + ((control >> (2 * i)) & 3);
                    const uint32_t value =
                        bytes == 1 ? ((begin + i) % 2 ? 0 : 127)
                                   : (1u << (8 * (bytes - 1))) | 0x5a;
                    gaps.push_back(value);
                    for (unsigned byte = 0; byte < bytes; ++byte)
                        body.push_back(value >> (8 * byte));
                    high_offsets.push_back(body.size() - 1);
                }
            }

            const auto distance =
                std::accumulate(gaps.begin(), gaps.end(), uint64_t{count});
            for (const int64_t previous :
                 {int64_t{-1}, static_cast<int64_t>(UINT32_MAX - distance)}) {
                std::vector<uint32_t> expected;
                expected.reserve(count);
                auto last = previous;
                for (const auto gap : gaps) {
                    last += int64_t{gap} + 1;
                    expected.push_back(last);
                }
                for (size_t offset = 0; offset < 8; ++offset) {
                    std::vector<uint32_t> guarded(count + 2, 0x12345678);
                    const auto output = std::span(guarded).subspan(1, count);

                    // Each prefix ends at its allocation boundary, including truncations.
                    for (size_t size = 0; size <= body.size(); ++size) {
                        auto storage =
                            std::make_unique<uint8_t[]>(offset + size);
                        std::copy_n(body.data(), size, storage.get() + offset);
                        const std::span<const uint8_t> input(
                            storage.get() + offset, size);
                        if (size == body.size()) {
                            DecodePostingBlock(
                                input, previous, expected.back(), output);
                            if (!std::equal(expected.begin(),
                                            expected.end(),
                                            output.begin()))
                                return false;
                        } else if (!FailsWith(
                                       [&] {
                                           DecodePostingBlock(input,
                                                              previous,
                                                              expected.back(),
                                                              output);
                                       },
                                       milvus::DataFormatBroken)) {
                            return false;
                        }
                    }
                    if (!FailsWith(
                            [&] {
                                DecodePostingBlock(body,
                                                   previous,
                                                   expected.back() - 1,
                                                   output);
                            },
                            milvus::DataFormatBroken))
                        return false;
                    if (guarded.front() != 0x12345678 ||
                        guarded.back() != 0x12345678)
                        return false;
                }

                for (size_t bad = 0; bad < gaps.size(); ++bad) {
                    if (gaps[bad] <= 255)
                        continue;
                    auto noncanonical = body;
                    noncanonical[high_offsets[bad]] = 0;
                    const auto noncanonical_last =
                        expected.back() - (gaps[bad] - 0x5a);
                    std::vector<uint32_t> output(count);
                    if (!FailsWith(
                            [&] {
                                DecodePostingBlock(noncanonical,
                                                   previous,
                                                   noncanonical_last,
                                                   output);
                            },
                            milvus::DataFormatBroken))
                        return false;
                }
            }
        }
    }
    return true;
}

bool
CheckMixedTailExtrema() {
    for (const size_t count : {2, 3, 4, 5}) {
        for (size_t peak = 0; peak < count; ++peak) {
            for (unsigned width = 1; width <= 4; ++width) {
                const uint32_t maximum = ((uint64_t{1} << (8 * width)) - 1) -
                                         (width == 4 ? count - 1 : 0);
                std::vector<uint8_t> body{3};
                for (size_t begin = 0; begin < count; begin += 4) {
                    body.push_back(peak >= begin && peak < begin + 4
                                       ? (width - 1) << (2 * (peak - begin))
                                       : 0);
                    for (size_t i = begin; i < std::min(begin + 4, count);
                         ++i) {
                        const auto bytes = i == peak ? width : 1;
                        const auto value = i == peak ? maximum : 0;
                        for (unsigned byte = 0; byte < bytes; ++byte)
                            body.push_back(value >> (8 * byte));
                    }
                }

                const int64_t distance = int64_t{maximum} + count;
                for (const int64_t previous :
                     {int64_t{-1}, int64_t{UINT32_MAX} - distance}) {
                    std::vector<uint32_t> expected(count);
                    auto last = previous;
                    for (size_t i = 0; i < count; ++i) {
                        last += 1 + (i == peak ? int64_t{maximum} : 0);
                        expected[i] = last;
                    }
                    for (size_t offset = 0; offset < 8; ++offset) {
                        auto storage =
                            std::make_unique<uint8_t[]>(offset + body.size());
                        std::copy(
                            body.begin(), body.end(), storage.get() + offset);
                        std::vector<uint32_t> guarded(count + 2, 0x12345678);
                        const auto output =
                            std::span(guarded).subspan(1, count);
                        DecodePostingBlock(
                            {storage.get() + offset, body.size()},
                            previous,
                            expected.back(),
                            output);
                        if (!std::equal(expected.begin(),
                                        expected.end(),
                                        output.begin()) ||
                            guarded.front() != 0x12345678 ||
                            guarded.back() != 0x12345678)
                            return false;
                    }
                }
            }
        }
    }
    return true;
}

bool
CheckWrappedEndpoints() {
    std::vector<uint8_t> full(2 + 256 * 4, 0xff);
    full[0] = 1;
    full[1] = 32;
    std::vector<uint8_t> packed(2 + 32 * 25, 0xff);
    packed[0] = 1;
    packed[1] = 25;
    const std::vector<uint8_t> tail{
        3, 0x0f, 255, 255, 255, 255, 255, 255, 255, 255};
    for (const auto& body : {full, packed, tail}) {
        const size_t count = body.front() == 1 ? 256 : 2;
        std::array<uint32_t, 258> guarded;
        guarded.fill(0x12345678);

        // Each total exceeds 2^32: the endpoint matches only after an illegal wrap.
        if (!FailsWith(
                [&] {
                    DecodePostingBlock(body,
                                       -1,
                                       UINT32_MAX,
                                       std::span(guarded).subspan(1, count));
                },
                milvus::DataFormatBroken) ||
            guarded.front() != 0x12345678 || guarded[count + 1] != 0x12345678)
            return false;
    }

    // Gap 1 needs one bit even though the sum of 256 gaps needs nine bits.
    std::vector<uint8_t> widened(2 + 32 * 9, 0);
    widened[0] = 1;
    widened[1] = 9;
    for (size_t i = 0; i < 256; ++i)
        widened[2 + i * 9 / 8] |= 1u << (i * 9 % 8);
    std::array<uint32_t, 256> output;
    return FailsWith([&] { DecodePostingBlock(widened, -1, 511, output); },
                     milvus::DataFormatBroken);
}

// Independent BITSET bytes exercise full/partial 64-bit words and docID extremes.
bool
CheckBitsetWordBoundaries() {
    for (const uint32_t range :
         {256u, 257u, 319u, 320u, 321u, 511u, 512u, 513u, 8191u, 8192u}) {
        for (const int64_t previous :
             {int64_t{-1}, int64_t{UINT32_MAX} - range}) {
            std::vector<uint8_t> body(1 + (range + 7) / 8, 0);
            body[0] = 2;
            std::array<uint32_t, 256> expected;
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto bit = i * (range - 1) / 255;
                body[1 + bit / 8] |= uint8_t{1} << (bit % 8);
                expected[i] = previous + 1 + bit;
            }

            std::array<uint32_t, 258> guarded;
            guarded.fill(0x12345678);
            auto output = std::span(guarded).subspan(1, 256);
            DecodePostingBlock(body, previous, expected.back(), output);
            if (!std::equal(expected.begin(), expected.end(), output.begin()))
                return false;

            const auto view = avocet::detail::BitsetPostingBlock::TryOpen(
                body, previous, expected.back(), 256);
            if (!view)
                return false;
            for (uint64_t target = previous + 1; target <= expected.back();
                 ++target) {
                const auto want =
                    std::lower_bound(expected.begin(), expected.end(), target);
                const auto hit = view->Seek(target);
                if (!hit || hit->first != *want ||
                    hit->second != size_t(want - expected.begin()))
                    return false;
            }

            for (size_t n = 1; n < body.size(); ++n)
                if (!FailsWith(
                        [&] {
                            avocet::detail::BitsetPostingBlock::TryOpen(
                                std::span(body).first(n),
                                previous,
                                expected.back(),
                                256);
                        },
                        milvus::DataFormatBroken))
                    return false;

            // Add a set bit without changing the declared count, including
            // the partial final word's unused high bits.
            for (size_t bit = 0; bit < (body.size() - 1) * 8; ++bit) {
                const auto mask = uint8_t{1} << (bit % 8);
                auto& byte = body[1 + bit / 8];
                if (byte & mask)
                    continue;
                byte |= mask;
                if (!FailsWith(
                        [&] {
                            DecodePostingBlock(
                                body, previous, expected.back(), output);
                        },
                        milvus::DataFormatBroken))
                    return false;
                if (!FailsWith(
                        [&] {
                            avocet::detail::BitsetPostingBlock::TryOpen(
                                body, previous, expected.back(), 256);
                        },
                        milvus::DataFormatBroken))
                    return false;
                byte &= ~mask;
                if (guarded.front() != 0x12345678 ||
                    guarded.back() != 0x12345678)
                    return false;
            }
        }
    }
    return true;
}

bool
CheckMalformedBytes() {
    std::mt19937_64 random(0x1d857);
    std::array<uint32_t, 258> guarded;
    for (size_t trial = 0; trial < 20000; ++trial) {
        const size_t count = trial % 2 == 0 ? 256 : trial % 255 + 1;
        std::vector<uint8_t> body(random() % 1086);
        for (auto& byte : body) {
            byte = random();
        }
        if (!body.empty()) {
            body[0] = trial % 4;
        }
        const uint32_t last = trial % 2 == 0 ? random() % 2048 : random();
        guarded.fill(0x12345678);
        auto output = std::span(guarded).subspan(1, count);

        try {
            DecodePostingBlock(body, -1, last, output);
            if (output.back() != last ||
                std::adjacent_find(output.begin(),
                                   output.end(),
                                   std::greater_equal<uint32_t>()) !=
                    output.end()) {
                std::cerr << "malformed input decoded to invalid coordinates\n";
                return false;
            }
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::DataFormatBroken) {
                return false;
            }
        }

        if (guarded.front() != 0x12345678 || guarded[count + 1] != 0x12345678) {
            std::cerr << "malformed input wrote outside output\n";
            return false;
        }
    }
    return true;
}

bool
CheckInvalid() {
    const auto corrupt = [](std::vector<uint8_t> body,
                            int64_t previous,
                            uint32_t last,
                            size_t count) {
        std::vector<uint32_t> output(count);
        return FailsWith(
            [&] { DecodePostingBlock(body, previous, last, output); },
            milvus::DataFormatBroken);
    };

    if (!corrupt({0}, -1, 255, 0) || !corrupt({0}, -1, 256, 257) ||
        !corrupt({9}, -1, 255, 256) || !corrupt({0}, -1, 256, 256) ||
        !corrupt({0}, -1, 254, 255) || !corrupt({1, 33}, -1, 255, 256) ||
        !corrupt({1, 0}, -1, 255, 256) ||
        !corrupt({3, 3, 255, 255, 255, 255}, 0, UINT32_MAX, 1) ||
        !corrupt({3, 0xfc, 0}, -1, 0, 1) || !corrupt({3, 1, 0, 0}, -1, 0, 1)) {
        std::cerr << "invalid block accepted or wrong error category\n";
        return false;
    }

    std::vector<uint8_t> bitmap(65, 0);
    bitmap[0] = 2;
    std::fill(bitmap.begin() + 1, bitmap.begin() + 32, 0xff);
    bitmap[32] = 0x7f;

    bitmap[64] = 0x40;
    for (size_t n = 0; n < bitmap.size(); ++n) {
        if (!corrupt({bitmap.begin(), bitmap.begin() + n}, -1, 510, 256)) {
            return false;
        }
    }

    bitmap[64] |= 0x80;  // Nonzero padding beyond last_docid.
    if (!corrupt(bitmap, -1, 510, 256)) {
        return false;
    }

    bitmap[64] = 0x40;
    bitmap[1] &= ~1u;  // Only 255 documents.
    if (!corrupt(bitmap, -1, 510, 256)) {
        return false;
    }

    bitmap[1] |= 1;
    bitmap[32] |= 0x80;  // 257 documents inside the declared range.
    if (!corrupt(bitmap, -1, 510, 256)) {
        return false;
    }

    const std::array<uint32_t, 2> duplicate{1, 1};
    const std::array<uint32_t, 2> descending{2, 1};
    return FailsWith([&] { (void)EncodePostingBlock(duplicate, -1); },
                     milvus::UnexpectedError) &&
           FailsWith([&] { (void)EncodePostingBlock(descending, -1); },
                     milvus::UnexpectedError) &&
           FailsWith([&] { (void)EncodePostingBlock({}, -1); },
                     milvus::UnexpectedError) &&
           FailsWith([&] { (void)EncodePostingBlock(duplicate, -2); },
                     milvus::UnexpectedError);
}
}  // namespace

TEST(AvocetPostingCodec, Contracts) {
    bool passed = CheckFixtures();
    passed = CheckRoundTripsAndTruncation() && passed;
    passed = CheckInvalid() && passed;
    passed = CheckWidthsAndMaximum() && passed;
    passed = CheckPackedWidths() && passed;
    passed = CheckTailWidths() && passed;
    passed = CheckMixedTailExtrema() && passed;
    passed = CheckWrappedEndpoints() && passed;
    passed = CheckMalformedBytes() && passed;
    passed = CheckBitsetWordBoundaries() && passed;
    ASSERT_TRUE((passed));
}
