// Copyright 2026 Zilliz
// Copyright (c) 2016 Paul Masurel
// SPDX-License-Identifier: MIT
// Adapted from bitpacking 0.9.2's four-lane pack/unpack macros; see NOTICE.
#include "position/position_deltas.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_SIMD)
#include <emmintrin.h>
#endif

namespace avocet::detail {
namespace {
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_SIMD)
template <unsigned Bits, size_t I>
void
PackFour(const uint32_t* input, uint8_t*& output, __m128i& buffered) noexcept {
    constexpr unsigned shift = (I * Bits) % 32, remaining = 32 - shift;
    const auto next =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(input + 4 * I));
    if constexpr (shift)
        buffered = _mm_or_si128(buffered, _mm_slli_epi32(next, shift));
    else
        buffered = next;
    if constexpr (remaining <= Bits) {
        _mm_storeu_si128(reinterpret_cast<__m128i*>(output), buffered);
        output += 16;
        if constexpr (remaining < Bits)
            buffered = _mm_srli_epi32(next, remaining);
    }
}

template <unsigned Bits, size_t I>
void
UnpackFour(const uint8_t*& input,
           uint32_t* output,
           __m128i& buffered,
           __m128i mask,
           __m128i& combined) noexcept {
    constexpr unsigned shift = (I * Bits) % 32, remaining = 32 - shift;
    auto value = _mm_and_si128(_mm_srli_epi32(buffered, shift), mask);
    if constexpr (remaining <= Bits && I != 31) {
        input += 16;
        buffered = _mm_loadu_si128(reinterpret_cast<const __m128i*>(input));
        if constexpr (remaining < Bits)
            value = _mm_or_si128(
                value,
                _mm_and_si128(_mm_slli_epi32(buffered, remaining), mask));
    }
    _mm_storeu_si128(reinterpret_cast<__m128i*>(output + 4 * I), value);
    combined = _mm_or_si128(combined, value);
}
#else
uint32_t
ReadWord(const uint8_t* input) noexcept {
    uint32_t value = 0;
    for (unsigned b = 0; b < 4; ++b) value |= uint32_t{input[b]} << (8 * b);
    return value;
}

void
WriteWord(uint8_t* output, uint32_t value) noexcept {
    for (unsigned b = 0; b < 4; ++b)
        output[b] = static_cast<uint8_t>(value >> (8 * b));
}
#endif
template <unsigned Bits>
void
Pack(const uint32_t* input, uint8_t* output) noexcept {
    if constexpr (!Bits)
        return;
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_SIMD)
    else if constexpr (Bits == 32)
        std::memcpy(output, input, 512);
    else {
        auto buffered =
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(input));
        [&]<size_t... I>(std::index_sequence<I...>) {
            (PackFour<Bits, I + 1>(input, output, buffered), ...);
        }
        (std::make_index_sequence<30>{});

        const auto last =
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(input + 124));
        buffered = _mm_or_si128(buffered, _mm_slli_epi32(last, 32 - Bits));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(output), buffered);
    }
#else
    else {
        std::fill_n(output, 16 * Bits, 0);
        for (size_t i = 0; i < 128; ++i) {
            const auto bit = (i / 4) * Bits, at = (bit / 32) * 16 + (i % 4) * 4;
            const auto value = uint64_t{input[i]} << (bit % 32);
            WriteWord(output + at,
                      ReadWord(output + at) | static_cast<uint32_t>(value));
            if (bit % 32 + Bits > 32)
                WriteWord(output + at + 16,
                          ReadWord(output + at + 16) |
                              static_cast<uint32_t>(value >> 32));
        }
    }
#endif
}

template <unsigned Bits>
uint32_t
Unpack(const uint8_t* input, uint32_t* output) noexcept {
    if constexpr (!Bits) {
        std::fill_n(output, 128, 0);
        return 0;
    } else {
        constexpr uint32_t mask =
            static_cast<uint32_t>((uint64_t{1} << Bits) - 1);
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_SIMD)
        auto combined = _mm_setzero_si128();
        if constexpr (Bits == 32) {
            for (size_t i = 0; i < 32; ++i) {
                const auto value = _mm_loadu_si128(
                    reinterpret_cast<const __m128i*>(input + 16 * i));
                _mm_storeu_si128(reinterpret_cast<__m128i*>(output + 4 * i),
                                 value);
                combined = _mm_or_si128(combined, value);
            }
        } else {
            auto buffered =
                _mm_loadu_si128(reinterpret_cast<const __m128i*>(input));
            const auto vector_mask =
                _mm_set1_epi32(std::bit_cast<int32_t>(mask));
            combined = _mm_and_si128(buffered, vector_mask);
            _mm_storeu_si128(reinterpret_cast<__m128i*>(output), combined);
            [&]<size_t... I>(std::index_sequence<I...>) {
                (UnpackFour<Bits, I + 1>(
                     input, output, buffered, vector_mask, combined),
                 ...);
            }
            (std::make_index_sequence<31>{});
        }

        combined = _mm_or_si128(combined, _mm_srli_si128(combined, 8));
        combined = _mm_or_si128(combined, _mm_srli_si128(combined, 4));
        return static_cast<uint32_t>(_mm_cvtsi128_si32(combined));
#else
        uint32_t combined = 0;
        for (size_t i = 0; i < 128; ++i) {
            const auto bit = (i / 4) * Bits, at = (bit / 32) * 16 + (i % 4) * 4;
            uint64_t value = ReadWord(input + at);
            if (bit % 32 + Bits > 32)
                value |= uint64_t{ReadWord(input + at + 16)} << 32;
            output[i] = static_cast<uint32_t>(value >> (bit % 32)) & mask;
            combined |= output[i];
        }
        return combined;
#endif
    }
}

template <size_t... Bits>
constexpr auto
Packers(std::index_sequence<Bits...>) {
    return std::array{&Pack<Bits>...};
}

template <size_t... Bits>
constexpr auto
Unpackers(std::index_sequence<Bits...>) {
    return std::array{&Unpack<Bits>...};
}

constexpr auto kPackers = Packers(std::make_index_sequence<33>{});
constexpr auto kUnpackers = Unpackers(std::make_index_sequence<33>{});
}  // namespace

uint8_t
EncodePositionDeltas128(std::span<const uint32_t, 128> deltas,
                        std::span<uint8_t, 512> output) noexcept {
    uint32_t combined = 0;
    for (const auto value : deltas) combined |= value;
    const auto width = std::bit_width(combined);
    kPackers[width](deltas.data(), output.data());
    return static_cast<uint8_t>(width);
}

void
DecodePositionDeltas128(std::span<const uint8_t> input,
                        unsigned width,
                        std::span<uint32_t, 128> output) {
    if (width > 32 || input.size() != 16 * width)
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet position delta block width or size is invalid");

    const auto combined = kUnpackers[width](input.data(), output.data());
    if (std::bit_width(combined) != width)
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet position delta block width is noncanonical");
}

uint64_t
PositionPrefixSum(std::span<const uint32_t> input,
                  uint32_t previous,
                  uint32_t* output) noexcept {
    uint64_t value = previous;
    size_t i = 0;
#if defined(__x86_64__) && !defined(AVOCET_DISABLE_SIMD)
    const auto zero = _mm_setzero_si128();
    auto totals = zero;
    auto carry = _mm_set1_epi32(std::bit_cast<int32_t>(previous));
    for (; input.size() - i >= 4; i += 4) {
        const auto gaps =
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(input.data() + i));

        // Keep an exact endpoint even if the four uint32 prefix lanes wrap.
        totals = _mm_add_epi64(totals, _mm_unpacklo_epi32(gaps, zero));
        totals = _mm_add_epi64(totals, _mm_unpackhi_epi32(gaps, zero));
        auto prefix = _mm_add_epi32(gaps, _mm_slli_si128(gaps, 4));
        prefix = _mm_add_epi32(prefix, _mm_slli_si128(prefix, 8));
        prefix = _mm_add_epi32(prefix, carry);
        _mm_storeu_si128(reinterpret_cast<__m128i*>(output + i), prefix);
        carry = _mm_shuffle_epi32(prefix, 0xff);
    }

    alignas(16) std::array<uint64_t, 2> lanes;
    _mm_store_si128(reinterpret_cast<__m128i*>(lanes.data()), totals);
    value += lanes[0] + lanes[1];
#endif
    for (; i < input.size(); ++i) {
        value += input[i];
        output[i] = static_cast<uint32_t>(value);
    }
    return value;
}
}  // namespace avocet::detail
