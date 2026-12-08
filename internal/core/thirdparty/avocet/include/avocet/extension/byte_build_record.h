// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace avocet::detail {
struct ByteKeyDocument {
    std::string_view key;
    uint32_t document;
    uint32_t position = 0;
};

// Offsets borrow a separately owned key arena; growing it does not change references.
struct ByteKeyOffsetDocument {
    size_t offset;
    uint32_t length;

    // Keep docID/position at their original offsets for the equal-key hot path.
    uint32_t sort_prefix = 0;
    uint32_t document;
    uint32_t position = 0;
};

static_assert(sizeof(ByteKeyOffsetDocument) == 24);
static_assert(offsetof(ByteKeyOffsetDocument, document) == 16);
static_assert(offsetof(ByteKeyOffsetDocument, position) == 20);
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteKeyDocument;
using detail::ByteKeyOffsetDocument;
}  // namespace avocet::extension
