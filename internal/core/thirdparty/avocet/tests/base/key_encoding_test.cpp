// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include "base/key_encoding.h"
#include "base/numeric_key.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <cmath>
#include <vector>

#include <array>
#include <bit>
#include <cstdint>
#include <iostream>
#include <limits>
#include <random>

namespace {
using avocet::detail::DecodeInt64;
using avocet::detail::EncodedInt64;
using avocet::detail::EncodeInt64;

// Fixed bytes catch matching encoder/decoder mistakes and host-endian formats.
bool
CheckFixtures() {
    const std::array<std::pair<int64_t, EncodedInt64>, 5> fixtures{{
        {std::numeric_limits<int64_t>::min(), {0, 0, 0, 0, 0, 0, 0, 0}},
        {-1, {0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
        {0, {0x80, 0, 0, 0, 0, 0, 0, 0}},
        {0x0102030405060708, {0x81, 2, 3, 4, 5, 6, 7, 8}},
        {std::numeric_limits<int64_t>::max(),
         {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
    }};

    for (const auto& [value, bytes] : fixtures) {
        if (EncodeInt64(value) != bytes || DecodeInt64(bytes) != value) {
            std::cerr << "fixed-byte encoding mismatch for " << value << '\n';
            return false;
        }
    }
    return true;
}

// Numeric ordering is the independent oracle, not a second byte encoder.
bool
CheckOrdering() {
    std::mt19937_64 random(0x41564f434554);
    for (size_t i = 0; i < 100000; ++i) {
        const auto left = std::bit_cast<int64_t>(random());
        const auto right = std::bit_cast<int64_t>(random());
        const auto encoded_left = EncodeInt64(left);
        const auto encoded_right = EncodeInt64(right);

        if ((left < right) != (encoded_left < encoded_right) ||
            DecodeInt64(encoded_left) != left ||
            DecodeInt64(encoded_right) != right) {
            std::cerr << "ordering/round-trip mismatch at pair " << i << '\n';
            return false;
        }

        if (left != std::numeric_limits<int64_t>::max() &&
            !(encoded_left < EncodeInt64(left + 1))) {
            std::cerr << "adjacent keys out of order at pair " << i << '\n';
            return false;
        }
    }
    return true;
}

bool
CheckTypedKeys() {
    using namespace avocet::detail;
    std::mt19937_64 random(87218);
    for (auto type : {NumericKeyType::Bool,
                      NumericKeyType::Int8,
                      NumericKeyType::Int16,
                      NumericKeyType::Int32,
                      NumericKeyType::Int64,
                      NumericKeyType::Float32,
                      NumericKeyType::Float64}) {
        std::vector<int64_t> keys{0};
        for (size_t i = 0; i < 10000; ++i) {
            int64_t key = std::bit_cast<int64_t>(random());
            if (type == NumericKeyType::Bool)
                key = i % 2;
            else if (type == NumericKeyType::Int8)
                key = int64_t(i % 256) - 128;
            else if (type == NumericKeyType::Int16)
                key = std::bit_cast<int16_t>(uint16_t(random()));
            else if (type == NumericKeyType::Int32)
                key = std::bit_cast<int32_t>(uint32_t(random()));
            else if (type == NumericKeyType::Float32)
                key = ToOrderKey(std::bit_cast<float>(uint32_t(random())));
            else if (type == NumericKeyType::Float64)
                key = ToOrderKey(std::bit_cast<double>(random()));
            keys.push_back(key);
        }

        if (type == NumericKeyType::Float32) {
            for (const uint32_t bits : {0u,
                                        1u,
                                        0x007fffffu,
                                        0x00800000u,
                                        0x3f800000u,
                                        0x7f7fffffu,
                                        0x7f800000u,
                                        0x7fc00000u,
                                        0x7fffffffu})
                for (const uint32_t sign : {0u, 0x80000000u})
                    keys.push_back(
                        ToOrderKey(std::bit_cast<float>(bits | sign)));
        }

        std::sort(keys.begin(), keys.end());
        EncodedInt64 previous{};
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto bytes = EncodeNumericKey(keys[i], type);
            if (DecodeNumericKey(std::span(bytes).first(NumericKeyBytes(type)),
                                 type) != keys[i] ||
                RoundNumericKey(keys[i], type) != keys[i] ||
                (i && ((keys[i - 1] < keys[i]) != (previous < bytes))))
                return false;
            previous = bytes;
        }

        std::vector<int64_t> bounds{INT64_MIN, INT64_MAX, -1, 0, 1};
        for (size_t i = 0; i < keys.size(); i += 13) {
            bounds.push_back(keys[i]);
            if (keys[i] != INT64_MIN)
                bounds.push_back(keys[i] - 1);
            if (keys[i] != INT64_MAX)
                bounds.push_back(keys[i] + 1);
        }
        for (size_t i = 0; i < 250; ++i)
            bounds.push_back(std::bit_cast<int64_t>(random()));

        for (const auto bound : bounds) {
            const auto rounded = RoundNumericKey(bound, type);
            for (size_t i = 0; i < keys.size(); i += 13) {
                for (bool inclusive : {false, true}) {
                    const auto key = keys[i];
                    const bool lower =
                        key > bound || (key == bound && inclusive);
                    const bool upper =
                        key < bound || (key == bound && inclusive);
                    const bool lower_inclusive =
                        rounded > bound || (rounded == bound && inclusive);
                    const bool upper_inclusive =
                        rounded < bound || (rounded == bound && inclusive);
                    if (lower != (key > rounded ||
                                  (key == rounded && lower_inclusive)) ||
                        upper != (key < rounded ||
                                  (key == rounded && upper_inclusive)))
                        return false;
                }
            }
        }
    }

    // Independently specified IEEE/native-order bytes, including canonical zero and NaNs.
    const std::array<std::pair<uint32_t, std::array<uint8_t, 4>>, 7> fixtures{
        {{0xbf800000u, {0x40, 0x7f, 0xff, 0xff}},
         {0x00000000u, {0x80, 0, 0, 0}},
         {0x00000001u, {0x80, 0, 0, 1}},
         {0x3f800000u, {0xbf, 0x80, 0, 0}},
         {0x7f800000u, {0xff, 0x80, 0, 0}},
         {0x7fc01234u, {0xff, 0xc0, 0x12, 0x34}},
         {0xffc01234u, {0, 0x3f, 0xed, 0xcb}}}};

    for (const auto& [bits, bytes] : fixtures) {
        const auto key = ToOrderKey(std::bit_cast<float>(bits));
        const auto encoded = EncodeNumericKey(key, NumericKeyType::Float32);
        if (!std::equal(bytes.begin(), bytes.end(), encoded.begin()) ||
            DecodeNumericKey(bytes, NumericKeyType::Float32) != key)
            return false;
    }

    for (const auto bytes : {std::array<uint8_t, 4>{0x7f, 0xff, 0xff, 0xff},
                             std::array<uint8_t, 4>{0xff, 0x80, 0, 1}}) {
        bool rejected = false;
        try {
            DecodeNumericKey(bytes, NumericKeyType::Float32);
        } catch (const milvus::SegcoreError& error) {
            rejected = error.get_error_code() == milvus::DataFormatBroken;
        }
        if (!rejected)
            return false;
    }
    for (const auto type : {NumericKeyType::Bool,
                            NumericKeyType::Int8,
                            NumericKeyType::Int16,
                            NumericKeyType::Int32,
                            NumericKeyType::Int64,
                            NumericKeyType::Float32,
                            NumericKeyType::Float64}) {
        const auto good = EncodeNumericKey(0, type);
        for (const auto length :
             {NumericKeyBytes(type) - 1, NumericKeyBytes(type) + 1}) {
            std::vector<uint8_t> invalid(good.begin(),
                                         good.begin() + NumericKeyBytes(type));
            invalid.resize(length);
            bool rejected = false;
            try {
                DecodeNumericKey(invalid, type);
            } catch (const milvus::SegcoreError& e) {
                rejected = e.get_error_code() == milvus::DataFormatBroken;
            }
            if (!rejected)
                return false;
        }
    }

    for (const auto byte : {uint8_t{0x7f}, uint8_t{0x82}}) {
        bool rejected = false;
        try {
            DecodeNumericKey(std::span(&byte, 1), NumericKeyType::Bool);
        } catch (const milvus::SegcoreError& e) {
            rejected = e.get_error_code() == milvus::DataFormatBroken;
        }
        if (!rejected)
            return false;
    }
    return true;
}
}  // namespace

TEST(AvocetKeyEncoding, Fixtures) {
    ASSERT_TRUE(CheckFixtures());
}

TEST(AvocetKeyEncoding, Ordering) {
    ASSERT_TRUE(CheckOrdering());
}

TEST(AvocetKeyEncoding, TypedKeys) {
    ASSERT_TRUE(CheckTypedKeys());
}
