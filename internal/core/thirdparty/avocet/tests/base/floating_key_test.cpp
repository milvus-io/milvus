// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "base/key_encoding.h"

#include <array>
#include <bit>
#include <cmath>
#include <iostream>
#include <limits>
#include <random>

namespace {
using avocet::detail::Float64ToOrderedInt64;
using avocet::detail::OrderedInt64ToFloat64;
constexpr uint64_t sign = uint64_t{1} << 63;

bool
CheckFixtures() {
    // Input IEEE bits and independently specified signed order-key bits.
    constexpr std::array<std::pair<uint64_t, uint64_t>, 12> fixtures{
        {{0, 0},
         {sign, 0},
         {1, 1},
         {sign | 1, UINT64_MAX - 1},
         {0x3ff0000000000000, 0x3ff0000000000000},
         {0xbff0000000000000, 0xc00fffffffffffff},
         {0x7ff0000000000000, 0x7ff0000000000000},
         {0xfff0000000000000, 0x800fffffffffffff},
         {0x7ff8000000001234, 0x7ff8000000001234},
         {0xfff8000000001234, 0x8007ffffffffedcb},
         {0x7fffffffffffffff, 0x7fffffffffffffff},
         {0xffffffffffffffff, 0x8000000000000000}}};

    for (auto [bits, ordered] : fixtures) {
        const auto key = Float64ToOrderedInt64(std::bit_cast<double>(bits));
        if (std::bit_cast<uint64_t>(key) != ordered ||
            std::bit_cast<uint64_t>(OrderedInt64ToFloat64(key)) !=
                (bits == sign ? 0 : bits)) {
            std::cerr << "floating key fixture differs for " << std::hex << bits
                      << '\n';
            return false;
        }
    }
    return std::bit_cast<uint64_t>(OrderedInt64ToFloat64(-1)) == sign;
}

bool
CheckOrderingAndRoundTrips() {
    const std::array<double, 13> values{
        -INFINITY,
        -std::numeric_limits<double>::max(),
        -1.0,
        -std::numeric_limits<double>::min(),
        -std::numeric_limits<double>::denorm_min(),
        -0.0,
        0.0,
        std::numeric_limits<double>::denorm_min(),
        std::numeric_limits<double>::min(),
        1.0,
        std::numeric_limits<double>::max(),
        INFINITY,
        std::bit_cast<double>(uint64_t{0x7ff0000000000001})};

    for (size_t i = 1; i < values.size(); ++i) {
        const auto a = Float64ToOrderedInt64(values[i - 1]),
                   b = Float64ToOrderedInt64(values[i]);
        if (i == 6 ? a != b : a >= b)
            return false;
    }

    std::mt19937_64 random(0x464c4f41544b4559);
    for (size_t i = 0; i < 100000; ++i) {
        const auto bits = random();
        const auto value = std::bit_cast<double>(bits);
        const auto key = Float64ToOrderedInt64(value);
        if (key == -1 || std::bit_cast<uint64_t>(OrderedInt64ToFloat64(key)) !=
                             (bits == sign ? uint64_t{0} : bits))
            return false;

        const auto other = std::bit_cast<double>(random());
        if (!std::isnan(value) && !std::isnan(other) &&
            ((value < other) != (key < Float64ToOrderedInt64(other)) ||
             (value == other) != (key == Float64ToOrderedInt64(other))))
            return false;
    }
    return true;
}

bool
CheckFloat32Domain() {
    using avocet::detail::IsFloat32OrderKey;
    if (IsFloat32OrderKey(-1))
        return false;
    for (double value :
         {0.1,
          std::nextafter(1.0, 2.0),
          std::nextafter(static_cast<double>(std::numeric_limits<float>::max()),
                         INFINITY),
          static_cast<double>(std::numeric_limits<float>::denorm_min()) / 2,
          -static_cast<double>(std::numeric_limits<float>::denorm_min()) / 2,
          std::bit_cast<double>(uint64_t{0x7ff8000000000001})})
        if (IsFloat32OrderKey(Float64ToOrderedInt64(value)))
            return false;

    std::mt19937_64 random(0x463332444f4d4149);
    for (size_t i = 0; i < 100000; ++i) {
        const auto promoted = static_cast<double>(
            std::bit_cast<float>(static_cast<uint32_t>(random())));
        if (!IsFloat32OrderKey(Float64ToOrderedInt64(promoted)))
            return false;

        const auto value = std::bit_cast<double>(random());
        bool representable = false;
        if (std::isnan(value) || std::isinf(value) ||
            std::abs(value) <= std::numeric_limits<float>::max()) {
            const auto roundtrip =
                static_cast<double>(static_cast<float>(value));
            representable = Float64ToOrderedInt64(value) ==
                            Float64ToOrderedInt64(roundtrip);
        }
        if (IsFloat32OrderKey(Float64ToOrderedInt64(value)) != representable)
            return false;
    }
    return true;
}
}  // namespace

TEST(AvocetFloatingKey, Float32Domain) {
    ASSERT_TRUE(CheckFloat32Domain());
}

TEST(AvocetFloatingKey, Fixtures) {
    ASSERT_TRUE(CheckFixtures());
}

TEST(AvocetFloatingKey, OrderingAndRoundTrips) {
    ASSERT_TRUE(CheckOrderingAndRoundTrips());
}
