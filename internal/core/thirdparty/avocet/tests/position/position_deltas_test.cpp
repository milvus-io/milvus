// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "position/position_deltas.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <fstream>
#include <random>
#include <sys/mman.h>
#include <unistd.h>

namespace {
bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t n) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(n);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Corrupt(F action) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::DataFormatBroken,
                "wrong decoder error category");
        return;
    }
    throw std::runtime_error("malformed block accepted");
}

// Independent bit-by-bit wire oracle: four interleaved little-endian 32-bit lanes.
std::array<uint8_t, 512>
Reference(const std::array<uint32_t, 128>& values, unsigned width) {
    std::array<uint8_t, 512> bytes{};
    for (size_t i = 0; i < values.size(); ++i)
        for (unsigned b = 0; b < width; ++b) {
            const auto bit = (i / 4) * width + b;
            const auto at = (bit / 32) * 16 + (i % 4) * 4 + (bit % 32) / 8;
            bytes[at] |= ((values[i] >> b) & 1) << (bit % 8);
        }
    return bytes;
}

void
Blocks() {
    const auto page = sysconf(_SC_PAGESIZE);
    Require(page >= 512, "cannot get a sufficient page size");
    auto* mapping = static_cast<uint8_t*>(mmap(nullptr,
                                               page * 2,
                                               PROT_READ | PROT_WRITE,
                                               MAP_PRIVATE | MAP_ANONYMOUS,
                                               -1,
                                               0));
    Require(mapping != MAP_FAILED, "mmap failed");

    struct Unmap {
        uint8_t* p;
        size_t n;

        ~Unmap() {
            munmap(p, n);
        }
    } guard{mapping, size_t(page) * 2};

    Require(mprotect(mapping + page, page, PROT_NONE) == 0, "mprotect failed");

    std::mt19937 random(0x4c414e45);
    for (unsigned width = 0; width <= 32; ++width)
        for (size_t trial = 0; trial < 64; ++trial) {
            const uint32_t mask = (uint64_t{1} << width) - 1;
            std::array<uint32_t, 128> values{};
            for (auto& value : values) value = random() & mask;
            values[trial % values.size()] = mask;
            if (trial == 0)
                values.fill(mask);

            const auto expected = Reference(values, width);
            std::array<uint8_t, 514> bytes;
            bytes.fill(0xa5);
            const auto encoded = std::span<uint8_t, 512>(bytes.data() + 1, 512);
            reject_allocation = true;
            const auto actual_width = EncodePositionDeltas128(values, encoded);
            reject_allocation = false;
            Require(actual_width == width, "128-lane encoder width differs");
            Require(std::equal(expected.begin(),
                               expected.begin() + 16 * width,
                               encoded.begin()),
                    "128-lane encoder bytes differ");
            Require(bytes.front() == 0xa5 &&
                        std::all_of(bytes.begin() + 1 + 16 * width,
                                    bytes.end(),
                                    [](auto b) { return b == 0xa5; }),
                    "encoder overwrote tail");

            auto* input = mapping + page - 16 * width;
            std::copy_n(expected.data(), 16 * width, input);
            std::array<uint32_t, 130> result;
            result.fill(0xabcddcba);
            const auto output =
                std::span<uint32_t, 128>(result.data() + 1, 128);
            reject_allocation = true;
            try {
                DecodePositionDeltas128({input, 16 * width}, width, output);
            } catch (...) {
                reject_allocation = false;
                throw;
            }
            reject_allocation = false;

            Require(std::equal(values.begin(), values.end(), output.begin()),
                    "decoder disagrees with wire oracle");
            Require(result.front() == 0xabcddcba && result.back() == 0xabcddcba,
                    "decoder overwrote guard");

            // The scalar and SIMD targets also exercise unaligned, exact-sized input spans.
            DecodePositionDeltas128(encoded.first(16 * width), width, output);
            Require(std::equal(values.begin(), values.end(), output.begin()),
                    "unaligned decoder differs");
        }
}

void
InvalidBodies() {
    std::array<uint8_t, 513> bytes{};
    std::array<uint32_t, 128> values{};
    for (unsigned width = 0; width <= 32; ++width) {
        Corrupt([&] {
            DecodePositionDeltas128(
                std::span(bytes).first(16 * width + 1), width, values);
        });
        if (width) {
            for (size_t n = 0; n < 16 * width; ++n)
                Corrupt([&] {
                    DecodePositionDeltas128(
                        std::span(bytes).first(n), width, values);
                });
            Corrupt([&] {
                DecodePositionDeltas128(
                    std::span(bytes).first(16 * width), width, values);
            });
        }
    }

    for (unsigned width : {33u, 255u, UINT32_MAX})
        Corrupt([&] { DecodePositionDeltas128({}, width, values); });

    DecodePositionDeltas128({}, 0, values);
    Require(std::all_of(
                values.begin(), values.end(), [](auto x) { return x == 0; }),
            "decoder failed after corrupt input");
}

void
Prefixes() {
    const auto page = sysconf(_SC_PAGESIZE);
    Require(page >= 1024, "cannot get a sufficient prefix page size");
    auto* mapping = static_cast<uint8_t*>(mmap(nullptr,
                                               page * 4,
                                               PROT_READ | PROT_WRITE,
                                               MAP_PRIVATE | MAP_ANONYMOUS,
                                               -1,
                                               0));
    Require(mapping != MAP_FAILED, "prefix mmap failed");

    struct Unmap {
        uint8_t* p;
        size_t n;

        ~Unmap() {
            munmap(p, n);
        }
    } guard{mapping, size_t(page) * 4};

    Require(mprotect(mapping + page, page, PROT_NONE) == 0 &&
                mprotect(mapping + page * 3, page, PROT_NONE) == 0,
            "prefix mprotect failed");

    std::mt19937 random(0x50524546);
    for (size_t count = 0; count <= 128; ++count) {
        auto* input = reinterpret_cast<uint32_t*>(mapping + page) - count;
        auto* output = reinterpret_cast<uint32_t*>(mapping + page * 3) - count;
        for (unsigned width : {0u, 1u, 3u, 8u, 16u, 31u, 32u}) {
            const auto mask = static_cast<uint32_t>((uint64_t{1} << width) - 1);
            for (auto previous : {0u, 17u, UINT32_MAX - 128, UINT32_MAX}) {
                std::array<uint32_t, 128> expected{};
                uint64_t end = previous;
                for (size_t i = 0; i < count; ++i) {
                    input[i] = (i % 3 == 0 ? mask : random() & mask);
                    end += input[i];
                    expected[i] = static_cast<uint32_t>(end);
                }

                output[-1] = 0xabcddcba;
                reject_allocation = true;
                const auto actual =
                    PositionPrefixSum({input, count}, previous, output);
                reject_allocation = false;

                Require(actual == end, "position prefix endpoint differs");
                Require(std::equal(
                            expected.begin(), expected.begin() + count, output),
                        "position prefix values differ");
                Require(output[-1] == 0xabcddcba,
                        "position prefix overwrote guard");
            }
        }
    }
}

void
RustBlocks(const char* path) {
    std::ifstream stream(path, std::ios::binary);
    Require(bool(stream), "cannot open Rust reference blocks");
    size_t count = 0;
    for (auto next = stream.get(); next != std::char_traits<char>::eof();
         next = stream.get()) {
        const unsigned width = static_cast<unsigned char>(next);
        Require(width <= 32, "invalid reference width");
        std::array<uint8_t, 512> raw{}, encoded{}, repacked{};
        std::array<uint32_t, 128> values{}, decoded{};
        stream.read(reinterpret_cast<char*>(raw.data()), raw.size());
        stream.read(reinterpret_cast<char*>(encoded.data()), 16 * width);
        Require(bool(stream), "truncated reference block");
        for (size_t i = 0; i < 128; ++i)
            for (unsigned b = 0; b < 4; ++b)
                values[i] |= uint32_t{raw[4 * i + b]} << (8 * b);

        Require(EncodePositionDeltas128(values, repacked) == width,
                "Rust bit width differs");
        Require(std::equal(encoded.begin(),
                           encoded.begin() + 16 * width,
                           repacked.begin()),
                "Rust packed bytes differ");

        DecodePositionDeltas128(
            std::span(encoded).first(16 * width), width, decoded);
        Require(values == decoded, "Rust block decoded incorrectly");
        ++count;
    }

    Require(stream.eof() && count == 2112, "reference corpus count differs");
    std::cout << count << " Rust BitPacker4x blocks agree\n";
}

const char* reference_file = nullptr;
}  // namespace

TEST(AvocetPositionDeltas, BlocksAndBoundaries) {
    try {
        Blocks();
        InvalidBodies();
        Prefixes();
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}

TEST(AvocetPositionDeltas, TantivyReference) {
    if (!reference_file)
        GTEST_SKIP() << "Run through tantivy_position_deltas_differential.py "
                        "for reference blocks";
    RustBlocks(reference_file);
}

int
main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    if (argc > 2) {
        std::cerr << "expected optional reference file\n";
        return 1;
    }
    if (argc == 2)
        reference_file = argv[1];
    return RUN_ALL_TESTS();
}
