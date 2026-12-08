// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/position_codec.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <bit>
#include <iostream>
#include <new>
#include <random>
#include <sys/mman.h>
#include <unistd.h>
#include <vector>

namespace {
bool fail_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
using avocet::detail::DecodePositionBlock;
using avocet::detail::EncodePositionBlock;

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

bool
Fixture(std::vector<uint32_t> positions,
        uint32_t previous,
        std::vector<uint8_t> expected) {
    if (EncodePositionBlock(positions, previous) != expected)
        return false;

    std::vector<uint32_t> output(positions.size());
    fail_allocation = true;
    try {
        DecodePositionBlock(expected, previous, positions.back(), output);
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;
    return output == positions;
}

bool
FixedBytes() {
    if (!Fixture({0}, 0, {0, 0}) || !Fixture({10, 11, 14}, 10, {0, 2, 0x34}) ||
        !Fixture({0, 1, 65537, 65538}, 0, {1, 0x20, 0, 1, 0, 0, 1, 1}) ||
        !Fixture({0, 256, 65792, 16843008},
                 0,
                 {1, 0xe4, 0, 0, 1, 0, 0, 1, 0, 0, 0, 1}) ||
        !Fixture({0, 1, 65537}, 0, {1, 0x20, 0, 1, 0, 0, 1}) ||
        !Fixture({UINT32_MAX}, 0, {0, 32, 255, 255, 255, 255}) ||
        !Fixture({UINT32_MAX, UINT32_MAX}, UINT32_MAX, {0, 0}) ||
        !Fixture({UINT32_MAX, UINT32_MAX}, 0, {0x32, 255, 255, 255, 255}) ||
        !Fixture({0, 1}, 0, {2, 0}) || !Fixture({10, 11}, 10, {2, 0}) ||
        !Fixture({255, 256}, 0, {2, 255}) ||
        !Fixture({256, 257}, 0, {0x12, 0, 1}) ||
        !Fixture({65536, UINT32_MAX}, 0, {0x22, 0, 0, 1}) ||
        !Fixture({16777216, UINT32_MAX}, 0, {0x32, 0, 0, 0, 1}))
        return false;

    std::vector<uint32_t> positions(256, 17);
    if (!Fixture(positions, 17, {0, 0}))
        return false;

    for (size_t i = 0; i < positions.size(); ++i) positions[i] = i + 1;
    std::vector<uint8_t> ones(34, 255);
    ones[0] = 0;
    ones[1] = 1;
    if (!Fixture(positions, 0, ones))
        return false;

    for (unsigned width = 1; width <= 32; ++width) {
        const uint32_t value = uint32_t{1} << (width - 1);
        std::vector<uint8_t> bytes{0, static_cast<uint8_t>(width)};
        for (unsigned b = 0; b < (width + 7) / 8; ++b)
            bytes.push_back(value >> (8 * b));
        if (!Fixture({value}, 0, bytes))
            return false;
    }
    return true;
}

bool
PairBodies() {
    std::array<uint32_t, 2> probe{};
    DecodePositionBlock(std::array<uint8_t, 2>{2, 0}, 0, 1, probe);
    if (probe != std::array<uint32_t, 2>{0, 1})
        return false;

    for (uint32_t previous : {0u, 1u, UINT32_MAX}) {
        for (uint32_t gap : {0u,
                             1u,
                             255u,
                             256u,
                             65535u,
                             65536u,
                             16777215u,
                             16777216u,
                             UINT32_MAX}) {
            if (uint64_t{previous} + gap > UINT32_MAX)
                continue;
            const uint32_t first = previous + gap;
            for (uint32_t last : {first, UINT32_MAX}) {
                const unsigned width =
                    std::max(1u, (std::bit_width(gap) + 7) / 8);
                std::vector<uint8_t> body{
                    static_cast<uint8_t>(2 | ((width - 1) << 4))};
                for (unsigned b = 0; b < width; ++b)
                    body.push_back(gap >> (8 * b));

                std::array<uint32_t, 4> guarded{0x12345678, 0, 0, 0x12345678};
                const auto output = std::span(guarded).subspan(1, 2);
                fail_allocation = true;
                try {
                    DecodePositionBlock(body, previous, last, output);
                } catch (...) {
                    fail_allocation = false;
                    throw;
                }
                fail_allocation = false;

                if (output[0] != first || output[1] != last ||
                    guarded.front() != 0x12345678 ||
                    guarded.back() != 0x12345678)
                    return false;

                for (size_t n = 0; n < body.size(); ++n)
                    if (!Fails(
                            [&] {
                                DecodePositionBlock(std::span(body).first(n),
                                                    previous,
                                                    last,
                                                    output);
                            },
                            milvus::DataFormatBroken))
                        return false;

                auto trailing = body;
                trailing.push_back(0);
                if (!Fails(
                        [&] {
                            DecodePositionBlock(
                                trailing, previous, last, output);
                        },
                        milvus::DataFormatBroken))
                    return false;

                for (uint8_t flag : {uint8_t{0x40}, uint8_t{0x80}}) {
                    auto reserved = body;
                    reserved[0] |= flag;
                    if (!Fails(
                            [&] {
                                DecodePositionBlock(
                                    reserved, previous, last, output);
                            },
                            milvus::DataFormatBroken))
                        return false;
                }
            }
        }
    }

    const std::array<uint8_t, 2> pair{2, 0};
    for (size_t count : {0, 1, 3, 257}) {
        std::vector<uint32_t> guarded(count + 2, 0x12345678);
        if (!Fails(
                [&] {
                    DecodePositionBlock(
                        pair, 0, 0, std::span(guarded).subspan(1, count));
                },
                milvus::DataFormatBroken) ||
            guarded.front() != 0x12345678 || guarded.back() != 0x12345678)
            return false;
    }

    std::array<uint32_t, 2> output{};
    for (const std::vector<uint8_t> body : {std::vector<uint8_t>{0x12, 1, 0},
                                            {0x22, 0, 1, 0},
                                            {0x32, 0, 0, 1, 0}})
        if (!Fails([&] { DecodePositionBlock(body, 0, UINT32_MAX, output); },
                   milvus::DataFormatBroken))
            return false;
    if (!Fails(
            [&] {
                DecodePositionBlock(
                    std::array<uint8_t, 2>{2, 5}, 10, 14, output);
            },
            milvus::DataFormatBroken) ||
        !Fails(
            [&] {
                DecodePositionBlock(
                    std::array<uint8_t, 5>{0x32, 255, 255, 255, 255},
                    1,
                    UINT32_MAX,
                    output);
            },
            milvus::DataFormatBroken))
        return false;

    // Old two-value FOR and group-varint bodies must remain readable.
    DecodePositionBlock(std::array<uint8_t, 3>{0, 1, 2}, 0, 1, output);
    if (output != std::array<uint32_t, 2>{0, 1})
        return false;
    DecodePositionBlock(std::array<uint8_t, 7>{1, 0x0c, 0, 255, 255, 255, 255},
                        0,
                        UINT32_MAX,
                        output);
    if (output != std::array<uint32_t, 2>{0, UINT32_MAX})
        return false;
    DecodePositionBlock(std::array<uint8_t, 7>{1, 3, 255, 255, 255, 255, 0},
                        0,
                        UINT32_MAX,
                        output);
    return output == std::array<uint32_t, 2>{UINT32_MAX, UINT32_MAX};
}

bool
PackedCanonicalWidths() {
    for (unsigned width = 0; width <= 32; ++width) {
        for (size_t count = 1; count <= 256; ++count) {
            std::vector<uint8_t> body(2 + (count * width + 7) / 8, 0);
            body[1] = width;
            std::vector<uint32_t> expected(count),
                guarded(count + 2, 0x12345678);
            uint32_t last = 17;
            for (size_t i = 0; i < count; ++i) {
                const uint32_t gap = !width ? 0
                                     : i == count / 2
                                         ? uint32_t{1} << (width - 1)
                                         : i % 2;
                last += gap;
                expected[i] = last;

                // Pack individual bits independently of the production encoder.
                for (unsigned bit = 0; bit < width; ++bit)
                    body[2 + (i * width + bit) / 8] |=
                        ((gap >> bit) & 1) << ((i * width + bit) % 8);
            }

            auto output = std::span(guarded).subspan(1, count);
            DecodePositionBlock(body, 17, last, output);
            if (!std::equal(output.begin(), output.end(), expected.begin()) ||
                guarded.front() != 0x12345678 || guarded.back() != 0x12345678)
                return false;

            if (const auto used = count * width % 8) {
                body.back() |= uint8_t{1} << used;
                if (!Fails([&] { DecodePositionBlock(body, 17, last, output); },
                           milvus::DataFormatBroken))
                    return false;
                body.back() &= ~(uint8_t{1} << used);
            }

            if (width) {
                if (!Fails(
                        [&] {
                            DecodePositionBlock(
                                std::span(body).first(body.size() - 1),
                                17,
                                last,
                                output);
                        },
                        milvus::DataFormatBroken))
                    return false;
                std::fill(body.begin() + 2, body.end(), 0);
                if (!Fails([&] { DecodePositionBlock(body, 17, 17, output); },
                           milvus::DataFormatBroken))
                    return false;
            }
        }
    }
    return true;
}

// A wrapped uint32 endpoint must not disguise an invalid cumulative position.
bool
EndpointBounds() {
    for (uint8_t kind : {0, 1}) {
        for (size_t count = 1; count <= 256; ++count) {
            for (bool overflowing : {false, true}) {
                std::vector<uint8_t> body{kind};
                if (!kind)
                    body.push_back(32);
                for (size_t i = 0; i < count; ++i) {
                    if (kind && i % 4 == 0) {
                        const auto lanes = std::min(size_t{4}, count - i);
                        body.push_back(overflowing ? (1u << (2 * lanes)) - 1
                                       : i == 0    ? 3
                                                   : 0);
                    }
                    const uint32_t gap = overflowing || i == 0 ? UINT32_MAX : 0;
                    const unsigned bytes = !kind || gap ? 4 : 1;
                    for (unsigned b = 0; b < bytes; ++b)
                        body.push_back(gap >> (8 * b));
                }

                std::vector<uint32_t> guarded(count + 2, 0x12345678);
                auto output = std::span(guarded).subspan(1, count);
                if (overflowing) {
                    const uint32_t previous = count == 1 ? 1 : 0;
                    const uint32_t endpoint =
                        count == 1 ? UINT32_MAX
                                   : static_cast<uint32_t>(
                                         uint64_t{UINT32_MAX} * count);
                    if (!Fails(
                            [&] {
                                DecodePositionBlock(
                                    body, previous, endpoint, output);
                            },
                            milvus::DataFormatBroken))
                        return false;
                } else {
                    DecodePositionBlock(body, 0, UINT32_MAX, output);
                    if (!std::all_of(output.begin(), output.end(), [](auto p) {
                            return p == UINT32_MAX;
                        }))
                        return false;
                }

                if (guarded.front() != 0x12345678 ||
                    guarded.back() != 0x12345678)
                    return false;
            }
        }
    }
    return true;
}

// Batch prefix sums must preserve duplicates and positions near UINT32_MAX.
bool
PackedHighBases() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0)
        throw std::runtime_error("cannot get page size");
    const auto page = static_cast<size_t>(page_size);
    auto* mapping = static_cast<uint8_t*>(mmap(nullptr,
                                               page * 2,
                                               PROT_READ | PROT_WRITE,
                                               MAP_PRIVATE | MAP_ANONYMOUS,
                                               -1,
                                               0));
    if (mapping == MAP_FAILED)
        throw std::runtime_error("mmap failed");

    struct Unmap {
        void* p;
        size_t n;

        ~Unmap() {
            munmap(p, n);
        }
    } guard{mapping, page * 2};

    if (mprotect(mapping + page, page, PROT_NONE) != 0)
        throw std::runtime_error("mprotect failed");

    std::mt19937 random(0x6e617272);
    for (unsigned width = 1; width <= 8; ++width) {
        const auto mask = (1u << width) - 1;
        for (bool random_lanes : {false, true})
            for (size_t count = 32; count <= 256; ++count) {
                const size_t offset = count % 8;
                std::vector<uint8_t> storage(
                    offset + 2 + (count * width + 7) / 8, 0);
                auto body = std::span(storage).subspan(offset);
                body[1] = width;
                std::vector<uint32_t> expected(count),
                    guarded(count + 2, 0x12345678);
                uint32_t total = 0;
                for (size_t i = 0; i < count; ++i) {
                    const uint32_t gap = random_lanes
                                             ? (i ? random() & mask : mask)
                                         : i % 3 ? mask
                                                 : 0;
                    total += gap;
                    expected[i] = total;
                    for (unsigned bit = 0; bit < width; ++bit)
                        body[2 + (i * width + bit) / 8] |=
                            ((gap >> bit) & 1) << ((i * width + bit) % 8);
                }

                const uint32_t previous = UINT32_MAX - total;
                for (auto& value : expected) value += previous;
                auto output = std::span(guarded).subspan(1, count);
                DecodePositionBlock(body, previous, UINT32_MAX, output);
                if (!std::equal(output.begin(), output.end(), expected.begin()))
                    return false;

                // No readable padding follows the final batch, including unaligned tails.
                if (body.size() > page)
                    throw std::runtime_error("guard-page fixture is too large");
                auto* mapped = mapping + page - body.size();
                std::copy(body.begin(), body.end(), mapped);
                fail_allocation = true;
                try {
                    DecodePositionBlock(
                        {mapped, body.size()}, previous, UINT32_MAX, output);
                } catch (...) {
                    fail_allocation = false;
                    throw;
                }
                fail_allocation = false;
                if (!std::equal(output.begin(), output.end(), expected.begin()))
                    return false;

                if (!Fails(
                        [&] {
                            DecodePositionBlock(
                                body, previous + 1, UINT32_MAX, output);
                        },
                        milvus::DataFormatBroken) ||
                    !Fails(
                        [&] {
                            DecodePositionBlock(
                                body, previous, UINT32_MAX - 1, output);
                        },
                        milvus::DataFormatBroken))
                    return false;
                if (guarded.front() != 0x12345678 ||
                    guarded.back() != 0x12345678)
                    return false;
            }
    }

    for (unsigned bytes = 1; bytes <= 4; ++bytes) {
        const uint32_t gap = uint32_t{1} << ((bytes - 1) * 8),
                       previous = UINT32_MAX - gap - 1;
        auto* body = mapping + page - 1 - bytes;
        body[0] = 2 | ((bytes - 1) << 4);
        for (unsigned b = 0; b < bytes; ++b) body[1 + b] = gap >> (8 * b);
        std::array<uint32_t, 4> guarded{0x12345678, 0, 0, 0x12345678};
        fail_allocation = true;
        try {
            DecodePositionBlock({body, 1 + bytes},
                                previous,
                                UINT32_MAX,
                                std::span(guarded).subspan(1, 2));
        } catch (...) {
            fail_allocation = false;
            throw;
        }
        fail_allocation = false;
        if (guarded != std::array<uint32_t, 4>{
                           0x12345678, UINT32_MAX - 1, UINT32_MAX, 0x12345678})
            return false;
    }
    return true;
}

bool
RandomBlocks() {
    std::mt19937_64 random(0x706f736974696f6e);
    for (size_t trial = 0; trial < 3000; ++trial) {
        std::vector<uint32_t> positions(trial % 256 + 1);
        for (auto& value : positions)
            value = trial % 3 == 0   ? random() % 17
                    : trial % 3 == 1 ? random() % 65536
                                     : random();
        std::sort(positions.begin(), positions.end());
        const auto previous = trial % 2 ? positions.front() : 0u;

        const auto encoded = EncodePositionBlock(positions, previous);
        std::vector<uint32_t> guarded(positions.size() + 2, 0x12345678);
        auto output = std::span(guarded).subspan(1, positions.size());
        DecodePositionBlock(encoded, previous, positions.back(), output);
        if (!std::equal(output.begin(), output.end(), positions.begin()) ||
            guarded.front() != 0x12345678 || guarded.back() != 0x12345678)
            return false;

        if (trial < 256)
            for (size_t n = 0; n < encoded.size(); ++n)
                if (!Fails(
                        [&] {
                            DecodePositionBlock(std::span(encoded).first(n),
                                                previous,
                                                positions.back(),
                                                output);
                        },
                        milvus::DataFormatBroken))
                    return false;

        auto trailing = encoded;
        trailing.push_back(0);
        if (!Fails(
                [&] {
                    DecodePositionBlock(
                        trailing, previous, positions.back(), output);
                },
                milvus::DataFormatBroken))
            return false;
    }
    return true;
}

bool
Malformed() {
    const auto corrupt = [](std::vector<uint8_t> bytes,
                            uint32_t previous,
                            uint32_t last,
                            size_t count) {
        std::vector<uint32_t> output(count);
        return Fails(
            [&] { DecodePositionBlock(bytes, previous, last, output); },
            milvus::DataFormatBroken);
    };

    if (!corrupt({0, 0}, 0, 0, 0) || !corrupt({0, 0}, 0, 0, 257) ||
        !corrupt({0, 0}, 1, 0, 1) || !corrupt({9}, 0, 0, 1) ||
        !corrupt({0, 33}, 0, 0, 1) || !corrupt({0, 0}, 0, 1, 1) ||
        !corrupt({0, 2, 1}, 0, 1, 1) || !corrupt({0, 1, 0x81}, 0, 1, 1) ||
        !corrupt({0, 32, 255, 255, 255, 255}, 1, UINT32_MAX, 1) ||
        !corrupt({1, 0xfc, 0}, 0, 0, 1) || !corrupt({1, 1, 0, 0}, 0, 0, 1))
        return false;

    std::mt19937_64 random(731569);
    std::array<uint32_t, 258> guarded;
    for (size_t trial = 0; trial < 20000; ++trial) {
        std::vector<uint8_t> bytes(random() % 1091);
        for (auto& b : bytes) b = random();
        if (!bytes.empty())
            bytes[0] = trial % 3;
        const size_t count = trial % 256 + 1;
        const uint32_t previous = trial % 2 ? random() % 65536 : 0;
        const uint32_t last = random();
        guarded.fill(0x12345678);
        auto output = std::span(guarded).subspan(1, count);

        try {
            DecodePositionBlock(bytes, previous, last, output);
            if (output.front() < previous || output.back() != last ||
                !std::is_sorted(output.begin(), output.end()))
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken)
                return false;
        }

        if (guarded.front() != 0x12345678 || guarded[count + 1] != 0x12345678)
            return false;
    }

    const std::array<uint32_t, 2> descending{2, 1};
    const std::array<uint32_t, 1> before_base{0};
    const std::array<uint32_t, 257> oversized{};
    return Fails([&] { EncodePositionBlock({}, 0); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePositionBlock(descending, 0); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePositionBlock(before_base, 1); },
                 milvus::UnexpectedError) &&
           Fails([&] { EncodePositionBlock(oversized, 0); },
                 milvus::UnexpectedError);
}

bool
FailureRecovery() {
    const std::array<uint32_t, 2> positions{0, UINT32_MAX};
    fail_allocation = true;
    bool failed = false;
    try {
        EncodePositionBlock(positions, 0);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;
    return failed && Fixture({0, UINT32_MAX}, 0, {2, 0});
}
}  // namespace

TEST(AvocetPositionCodec, PairBodies) {
    ASSERT_TRUE(PairBodies());
}

TEST(AvocetPositionCodec, FixedBytes) {
    ASSERT_TRUE(FixedBytes());
}

TEST(AvocetPositionCodec, PackedCanonicalWidths) {
    ASSERT_TRUE(PackedCanonicalWidths());
}

TEST(AvocetPositionCodec, EndpointBounds) {
    ASSERT_TRUE(EndpointBounds());
}

TEST(AvocetPositionCodec, PackedHighBases) {
    ASSERT_TRUE(PackedHighBases());
}

TEST(AvocetPositionCodec, RandomBlocks) {
    ASSERT_TRUE(RandomBlocks());
}

TEST(AvocetPositionCodec, Malformed) {
    ASSERT_TRUE(Malformed());
}

TEST(AvocetPositionCodec, FailureRecovery) {
    ASSERT_TRUE(FailureRecovery());
}
