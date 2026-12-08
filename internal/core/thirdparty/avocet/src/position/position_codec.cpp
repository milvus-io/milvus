// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/position_codec.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <bit>
#include <folly/lang/Bits.h>
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
#include <immintrin.h>
#endif
namespace avocet::detail {
namespace {
constexpr size_t kBlockSize = 256;
constexpr uint8_t kFor = 0, kGroupVarint = 1, kPair = 2;

[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
// Width 1..8, count >= 32; read exactly one byte per bit of eight gaps.
template <bool Narrow>
__attribute__((target("avx2"))) size_t
DecodeSmallPacked(const uint8_t* data,
                  unsigned width,
                  std::span<uint32_t> output,
                  uint64_t& last,
                  uint32_t endpoint,
                  uint32_t& combined_gaps) {
    const auto positions = _mm256_mullo_epi32(
        _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7), _mm256_set1_epi32(width));
    const auto shifts =
        Narrow ? positions : _mm256_and_si256(positions, _mm256_set1_epi32(7));
    const auto bytes = _mm256_srli_epi32(positions, 3);
    const auto shuffle = _mm256_add_epi32(
        _mm256_mullo_epi32(bytes, _mm256_set1_epi32(0x01010101)),
        _mm256_set1_epi32(0x03020100));
    const auto mask = _mm256_set1_epi32((1u << width) - 1);
    auto combined = _mm256_setzero_si256();

    // Keep the carry local: SIMD output stores otherwise force reference reloads.
    uint64_t current = last;
    size_t i = 0;
    for (; output.size() - i >= 8; i += 8, data += width) {
        __m256i words;
        if constexpr (Narrow) {
            // Eight gaps of width <= 4 fit in one word; no byte shuffle is needed.
            const auto packed =
                width == 4 ? folly::loadUnaligned<uint32_t>(data)
                           : folly::partialLoadUnaligned<uint32_t>(data, width);
            words = _mm256_set1_epi32(static_cast<int>(packed));
        } else {
            const auto packed =
                width == 8 ? folly::loadUnaligned<uint64_t>(data)
                           : folly::partialLoadUnaligned<uint64_t>(data, width);
            words = _mm256_shuffle_epi8(_mm256_set1_epi64x(packed), shuffle);
        }

        const auto gaps =
            _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask);
        combined = _mm256_or_si256(combined, gaps);
        auto prefix = _mm256_add_epi32(gaps, _mm256_slli_si256(gaps, 4));
        prefix = _mm256_add_epi32(prefix, _mm256_slli_si256(prefix, 8));
        auto carry = _mm256_shuffle_epi32(prefix, _MM_SHUFFLE(3, 3, 3, 3));
        carry = _mm256_permute2x128_si256(carry, carry, 0x08);
        prefix = _mm256_add_epi32(prefix, carry);
        const auto values = _mm256_add_epi32(
            prefix, _mm256_set1_epi32(static_cast<int>(current)));

        // Eight gaps sum to at most 2040; check the 64-bit endpoint before storing.
        current += static_cast<uint32_t>(_mm256_extract_epi32(prefix, 7));
        if (current > endpoint)
            Corrupt("Avocet position exceeds its declared endpoint");
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output.data() + i),
                            values);
    }

    last = current;
    alignas(32) std::array<uint32_t, 8> lanes;
    _mm256_store_si256(reinterpret_cast<__m256i*>(lanes.data()), combined);
    for (const auto gap : lanes) combined_gaps |= gap;
    return i;
}
#endif
unsigned
Bytes(uint32_t value) {
    return std::max(1u, (std::bit_width(value) + 7) / 8);
}
}  // namespace

std::vector<uint8_t>
EncodePositionBlock(std::span<const uint32_t> positions, uint32_t previous) {
    if (positions.empty() || positions.size() > kBlockSize)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet position block count is invalid");

    std::array<uint32_t, kBlockSize> gaps;
    uint32_t max_gap = 0, last = previous;
    size_t gv_size = 1 + (positions.size() + 3) / 4;
    for (size_t i = 0; i < positions.size(); ++i) {
        if (positions[i] < last)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet positions must not decrease");
        gaps[i] = positions[i] - last;
        max_gap = std::max(max_gap, gaps[i]);
        gv_size += Bytes(gaps[i]);
        last = positions[i];
    }

    const auto width = std::bit_width(max_gap);
    const size_t for_size = 2 + (positions.size() * width + 7) / 8;
    // The caller already stores the final endpoint, so a pair needs only its first gap.
    const auto pair_bytes = positions.size() == 2 ? Bytes(gaps[0]) : 0u;
    const bool pair =
        pair_bytes && pair_bytes + 1 < std::min(for_size, gv_size);

    std::vector<uint8_t> body;
    body.reserve(pair ? pair_bytes + 1 : std::min(for_size, gv_size));
    if (pair) {
        body.push_back(static_cast<uint8_t>(kPair | ((pair_bytes - 1) << 4)));
        for (unsigned b = 0; b < pair_bytes; ++b)
            body.push_back(static_cast<uint8_t>(gaps[0] >> (8 * b)));
    } else if (gv_size < for_size) {
        body.push_back(kGroupVarint);
        for (size_t begin = 0; begin < positions.size(); begin += 4) {
            const auto count = std::min(size_t{4}, positions.size() - begin);
            const auto control = body.size();
            body.push_back(0);
            for (size_t i = 0; i < count; ++i) {
                const auto gap = gaps[begin + i];
                const auto bytes = Bytes(gap);
                body[control] |= (bytes - 1) << (2 * i);
                for (unsigned b = 0; b < bytes; ++b)
                    body.push_back(static_cast<uint8_t>(gap >> (8 * b)));
            }
        }
    } else {
        body.push_back(kFor);
        body.push_back(static_cast<uint8_t>(width));
        uint64_t pending = 0;
        unsigned bits = 0;
        for (size_t i = 0; i < positions.size(); ++i) {
            pending |= uint64_t{gaps[i]} << bits;
            bits += width;
            while (bits >= 8) {
                body.push_back(static_cast<uint8_t>(pending));
                pending >>= 8;
                bits -= 8;
            }
        }
        if (bits)
            body.push_back(static_cast<uint8_t>(pending));
    }

    return body;
}

void
DecodePositionBlock(std::span<const uint8_t> body,
                    uint32_t previous,
                    uint32_t last_position,
                    std::span<uint32_t> output) {
    if (output.empty() || output.size() > kBlockSize ||
        previous > last_position || body.size() < 2)
        Corrupt("Avocet position block metadata is invalid");

    size_t cursor = 1;
    const auto read = [&]() {
        if (cursor == body.size())
            Corrupt("Avocet position block is truncated");
        return body[cursor++];
    };

    uint64_t last = previous;
    uint32_t combined_gaps = 0;
    const auto append = [&](size_t index, uint32_t gap) {
        last += gap;
        if (last > last_position)
            Corrupt("Avocet position exceeds its declared endpoint");
        output[index] = static_cast<uint32_t>(last);
        combined_gaps |= gap;
    };

    if (body[0] == kFor) {
        const auto width = read();
        if (width > 32 || body.size() != 2 + (output.size() * width + 7) / 8)
            Corrupt("Avocet position bit width or length is invalid");

        const uint64_t mask = (uint64_t{1} << width) - 1;
        uint64_t pending = 0;
        unsigned bits = 0;
        size_t i = 0;
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_AVX2)
        if (width && width <= 8 && output.size() >= 32 &&
            __builtin_cpu_supports("avx2")) {
            i = width <= 4 ? DecodeSmallPacked<true>(body.data() + cursor,
                                                     width,
                                                     output,
                                                     last,
                                                     last_position,
                                                     combined_gaps)
                           : DecodeSmallPacked<false>(body.data() + cursor,
                                                      width,
                                                      output,
                                                      last,
                                                      last_position,
                                                      combined_gaps);
            cursor += i / 8 * width;
        }
#endif
        for (; i < output.size(); ++i) {
            if (bits < width) {
                if (body.size() - cursor >= 4) {
                    const auto word = folly::Endian::little(
                        folly::loadUnaligned<uint32_t>(body.data() + cursor));
                    pending |= uint64_t{word} << bits;
                    cursor += 4;
                    bits += 32;
                } else {
                    // Partial position blocks may end with fewer than four bytes.
                    while (bits < width) {
                        pending |= uint64_t{read()} << bits;
                        bits += 8;
                    }
                }
            }
            append(i, static_cast<uint32_t>(pending & mask));
            pending >>= width;
            bits -= width;
        }

        if (pending || std::bit_width(combined_gaps) != width)
            Corrupt("Avocet position padding or bit width is noncanonical");
    } else if (body[0] == kGroupVarint) {
        for (size_t begin = 0; begin < output.size(); begin += 4) {
            const auto count = std::min(size_t{4}, output.size() - begin);
            const auto control = read();
            if (control >> (2 * count))
                Corrupt("Avocet position control has unused bits");
            for (size_t i = 0; i < count; ++i) {
                const unsigned bytes = ((control >> (2 * i)) & 3) + 1;
                uint32_t gap = 0;
                for (unsigned b = 0; b < bytes; ++b)
                    gap |= uint32_t{read()} << (8 * b);
                if (Bytes(gap) != bytes)
                    Corrupt("Avocet position integer width is noncanonical");
                append(begin + i, gap);
            }
        }
    } else if ((body[0] & 0xcf) == kPair) {
        const unsigned bytes = 1 + (body[0] >> 4);
        if (output.size() != 2 || body.size() != 1 + bytes)
            Corrupt("Avocet position pair count or length is invalid");

        uint32_t gap = 0;
        for (unsigned b = 0; b < bytes; ++b) gap |= uint32_t{read()} << (8 * b);
        if (Bytes(gap) != bytes)
            Corrupt("Avocet position pair width is noncanonical");
        append(0, gap);
        output[1] = last_position;
        last = last_position;
    } else {
        Corrupt("Avocet position block kind is unknown");
    }

    if (cursor != body.size() || last != last_position)
        Corrupt("Avocet position block length or endpoint is inconsistent");
}
}  // namespace avocet::detail
