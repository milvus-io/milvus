// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "base/key_encoding.h"
#include "base/numeric_key.h"
#include "common/EasyAssert.h"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <limits>

namespace avocet::detail {
namespace {
constexpr uint64_t kSignBit = uint64_t{1} << 63;

// Truncate finite magnitudes using bits, avoiding FP overflow/underflow at query boundaries.
uint32_t
Float32Bits(int64_t key) noexcept {
    const auto bits = std::bit_cast<uint64_t>(OrderedInt64ToFloat64(key));
    const auto exponent = (bits >> 52) & 0x7ff;
    const auto fraction = bits & ((uint64_t{1} << 52) - 1);
    uint32_t magnitude = 0;
    if (exponent == 0x7ff) {
        // Signaling NaNs lie between infinity and all canonical quiet NaN keys.
        magnitude = 0x7f800000u |
                    ((fraction & (uint64_t{1} << 51)) ? fraction >> 29 : 0);
    } else if (exponent > 1150) {
        magnitude = 0x7f800000u;
    } else if (exponent >= 897) {
        magnitude = ((exponent - 896) << 23) | (fraction >> 29);
    } else if (exponent >= 874) {
        magnitude = ((uint64_t{1} << 52) | fraction) >> (926 - exponent);
    }
    return magnitude
               ? magnitude | static_cast<uint32_t>((bits >> 32) & 0x80000000u)
               : 0;
}
}  // namespace

size_t
NumericKeyBytes(NumericKeyType type) noexcept {
    switch (type) {
        case NumericKeyType::Bool:
        case NumericKeyType::Int8:
            return 1;
        case NumericKeyType::Int16:
            return 2;
        case NumericKeyType::Int32:
        case NumericKeyType::Float32:
            return 4;
        default:
            return 8;
    }
}

EncodedInt64
EncodeNumericKey(int64_t key, NumericKeyType type) noexcept {
    const auto width = NumericKeyBytes(type);
    uint64_t ordered;
    if (type == NumericKeyType::Float32) {
        const auto bits = Float32Bits(key);
        ordered = (bits & 0x80000000u) ? ~bits : bits ^ 0x80000000u;
    } else {
        ordered =
            std::bit_cast<uint64_t>(key) ^ (uint64_t{1} << (width * 8 - 1));
    }

    EncodedInt64 result{};
    for (size_t i = 0; i < width; ++i)
        result[i] = ordered >> (8 * (width - i - 1));
    return result;
}

int64_t
DecodeNumericKey(std::span<const uint8_t> bytes, NumericKeyType type) {
    if (!KnownKeyType(type) || bytes.size() != NumericKeyBytes(type))
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet numeric key width or type is invalid");

    uint64_t ordered = 0;
    for (const auto byte : bytes) ordered = (ordered << 8) | byte;

    int64_t key;
    if (type == NumericKeyType::Float32) {
        const uint32_t bits =
            (ordered & 0x80000000u) ? ordered ^ 0x80000000u : ~ordered;
        const auto magnitude = bits & 0x7fffffffu;
        if (bits == 0x80000000u ||
            (magnitude > 0x7f800000u && !(bits & 0x00400000u)))
            throw milvus::SegcoreError(
                milvus::DataFormatBroken,
                "Avocet float32 tree key is not canonical");
        key = ToOrderKey(std::bit_cast<float>(bits));
    } else {
        // Restore signed order keys, sign-extending narrow integers.
        const auto sign = uint64_t{1} << (bytes.size() * 8 - 1);
        auto bits = ordered ^ sign;
        if (bytes.size() < 8 && (bits & sign))
            bits |= UINT64_MAX << (bytes.size() * 8);
        key = std::bit_cast<int64_t>(bits);
    }

    if (!KeyInDomain(key, type))
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet numeric tree key is outside its logical type");
    return key;
}

int64_t
RoundNumericKey(int64_t key, NumericKeyType type) noexcept {
    switch (type) {
        case NumericKeyType::Bool:
            return std::clamp<int64_t>(key, 0, 1);
        case NumericKeyType::Int8:
            return std::clamp<int64_t>(key, INT8_MIN, INT8_MAX);
        case NumericKeyType::Int16:
            return std::clamp<int64_t>(key, INT16_MIN, INT16_MAX);
        case NumericKeyType::Int32:
            return std::clamp<int64_t>(key, INT32_MIN, INT32_MAX);
        case NumericKeyType::Float32:
            return ToOrderKey(std::bit_cast<float>(Float32Bits(key)));
        default:
            return key;
    }
}

EncodedInt64
EncodeInt64(int64_t value) noexcept {
    // Flipping the sign bit maps signed order onto unsigned order.
    const auto ordered = static_cast<uint64_t>(value) ^ kSignBit;
    EncodedInt64 result;
    for (size_t i = 0; i < result.size(); ++i) {
        result[i] = static_cast<uint8_t>(ordered >> (8 * (7 - i)));
    }
    return result;
}

int64_t
DecodeInt64(const EncodedInt64& bytes) noexcept {
    uint64_t ordered = 0;
    for (const auto byte : bytes) {
        ordered = (ordered << 8) | byte;
    }
    return std::bit_cast<int64_t>(ordered ^ kSignBit);
}

int64_t
Float64ToOrderedInt64(double value) noexcept {
    static_assert(sizeof(double) == 8 &&
                  std::numeric_limits<double>::is_iec559);
    auto bits = std::bit_cast<uint64_t>(value);
    if (bits == kSignBit)
        bits = 0;
    const auto ordered = (bits & kSignBit) ? ~bits : bits ^ kSignBit;
    return std::bit_cast<int64_t>(ordered ^ kSignBit);
}

double
OrderedInt64ToFloat64(int64_t value) noexcept {
    const auto ordered = std::bit_cast<uint64_t>(value) ^ kSignBit;
    const auto bits = (ordered & kSignBit) ? ordered ^ kSignBit : ~ordered;
    return std::bit_cast<double>(bits);
}

bool
IsFloat32OrderKey(int64_t value) noexcept {
    static_assert(sizeof(float) == 4 && std::numeric_limits<float>::is_iec559);
    if (value == -1)
        return false;

    const auto bits = std::bit_cast<uint64_t>(OrderedInt64ToFloat64(value));
    const auto exponent = (bits >> 52) & 0x7ff;
    const auto fraction = bits & ((uint64_t{1} << 52) - 1);
    constexpr auto low29 = (uint64_t{1} << 29) - 1;
    if (exponent == 0x7ff)
        return fraction == 0 ||
               ((fraction & (uint64_t{1} << 51)) && !(fraction & low29));
    if (exponent == 0)
        return fraction == 0;

    constexpr uint64_t min_subnormal = 1023 - 149;
    constexpr uint64_t min_normal = 1023 - 126;
    constexpr uint64_t max_normal = 1023 + 127;
    if (exponent < min_subnormal || exponent > max_normal)
        return false;

    // Binary32 subnormals are multiples of 2^-149; normals retain 23 fraction bits.
    const auto discarded =
        exponent < min_normal ? 52 - (exponent - min_subnormal) : 29;
    return (fraction & ((uint64_t{1} << discarded) - 1)) == 0;
}
}  // namespace avocet::detail
