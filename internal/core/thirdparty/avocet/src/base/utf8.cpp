// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "base/utf8.h"
#include "base/context.h"
#include <cstdint>
#include <cstring>
#include <boost/locale/utf.hpp>

namespace avocet::detail {
std::pmr::vector<char32_t>
DecodeUtf8Scalars(std::string_view bytes,
                  milvus::ErrorCode code,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory) {
    CheckCancelled(context);
    if (!memory)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet UTF-8 scratch resource is null");
    if (bytes.empty())
        return std::pmr::vector<char32_t>(memory);

    // Validate and count first, then allocate exactly one scalar buffer.
    const auto end = bytes.data() + bytes.size();
    auto cursor = bytes.data();
    size_t count = 0;
    while (cursor != end) {
        if (count % 256 == 0)
            CheckCancelled(context);
        if (boost::locale::utf::utf_traits<char>::decode(cursor, end) >
            0x10ffff)
            throw milvus::SegcoreError(code, "Avocet UTF-8 key is invalid");
        ++count;
    }

    CheckCancelled(context);
    std::pmr::vector<char32_t> scalars(count, memory);
    cursor = bytes.data();
    for (size_t i = 0; i < count; ++i) {
        if (i % 256 == 0)
            CheckCancelled(context);
        scalars[i] = boost::locale::utf::utf_traits<char>::decode(cursor, end);
        if (scalars[i] > 0x10ffff)
            throw milvus::SegcoreError(code, "Avocet UTF-8 key is invalid");
    }

    CheckCancelled(context);
    return scalars;
}

void
ValidateUtf8(std::string_view bytes,
             milvus::ErrorCode code,
             milvus::OpContext* context) {
    CheckCancelled(context);
    if (bytes.empty())
        return;

    auto cursor = bytes.data();
    const auto end = cursor + bytes.size();
    size_t ascii_bytes = 0;
    while (static_cast<size_t>(end - cursor) >= sizeof(uint64_t)) {
        if (ascii_bytes == 4096) {
            CheckCancelled(context);
            ascii_bytes = 0;
        }
        uint64_t word;

        // memcpy permits unaligned keys without reading beyond the view.
        std::memcpy(&word, cursor, sizeof(word));
        if ((word & UINT64_C(0x8080808080808080)) != 0)
            break;
        cursor += sizeof(word);
        ascii_bytes += sizeof(word);
    }

    size_t count = 0;
    while (cursor != end) {
        if (count++ % 4096 == 0)
            CheckCancelled(context);
        if (boost::locale::utf::utf_traits<char>::decode(cursor, end) >
            0x10ffff)
            throw milvus::SegcoreError(code, "Avocet UTF-8 key is invalid");
    }
    CheckCancelled(context);
}
}  // namespace avocet::detail
