// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/error.h"
#include <cstddef>
#include <cstdint>
#include <span>
#include <folly/lang/Bits.h>

namespace avocet::detail::byte_codec {
// Read a little-endian field after checking its byte extent; width is at most eight.
inline uint64_t
Read(std::span<const uint8_t> bytes, size_t offset, unsigned width) {
    if (offset > bytes.size() || width > bytes.size() - offset) {
        ThrowError(milvus::DataFormatBroken,
                   "Avocet dictionary metadata is truncated");
    }

    if (width == 8)
        return folly::Endian::little(
            folly::loadUnaligned<uint64_t>(bytes.data() + offset));
    if constexpr (folly::kIsLittleEndian) {
        if (width > 0 && width < 8)
            return folly::partialLoadUnaligned<uint64_t>(bytes.data() + offset,
                                                         width);
    }

    uint64_t value = 0;
    for (unsigned i = 0; i < width; ++i)
        value |= uint64_t{bytes[offset + i]} << (8 * i);
    return value;
}

}  // namespace avocet::detail::byte_codec
