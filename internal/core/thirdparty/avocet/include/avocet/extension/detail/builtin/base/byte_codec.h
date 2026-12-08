// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/error.h"
#include "avocet/extension/detail/byte_read.h"
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>
#include <folly/lang/Bits.h>

namespace avocet::detail::byte_codec {

inline void
Append(std::vector<uint8_t>& bytes, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes.push_back(static_cast<uint8_t>(value >> (8 * i)));
}
inline void
AppendVarint(std::vector<uint8_t>& bytes, uint64_t value) {
    while (value >= 128) {
        bytes.push_back(static_cast<uint8_t>(value) | 0x80);
        value >>= 7;
    }
    bytes.push_back(static_cast<uint8_t>(value));
}

inline uint64_t
ReadVarint(std::span<const uint8_t>& bytes) {
    uint64_t value = 0;
    for (unsigned i = 0; i < 10; ++i) {
        if (bytes.empty())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree varint is truncated");
        const auto byte = bytes.front();
        bytes = bytes.subspan(1);
        if (i == 9 && byte > 1)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree varint overflows");
        value |= uint64_t{byte & 0x7fu} << (7 * i);
        if (!(byte & 0x80)) {
            if (i && !byte)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree varint is not canonical");
            return value;
        }
    }
    ThrowError(milvus::DataFormatBroken, "Avocet BlockTree varint overflows");
}

inline size_t
VarintSize(uint64_t value) {
    size_t size = 1;
    while (value >= 128) {
        value >>= 7;
        ++size;
    }
    return size;
}

}  // namespace avocet::detail::byte_codec
