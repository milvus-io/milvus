// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <vector>
#include <span>
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"
#include "avocet/extension/byte_key.h"
#include <optional>
#include <string_view>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
struct ByteDictionaryBlock {
    std::string_view first_key;
    Region region;
};

// Build-time description; block/key storage is borrowed through encoding.
struct ByteIndexDirectory {
    uint64_t document_count;
    uint64_t term_count;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    std::span<const ByteDictionaryBlock> blocks;
    ByteKeyType key_type = ByteKeyType::Bytes;

    // Presence requires positions, including zero-length empty indexes.
    std::optional<uint64_t> position_bytes;
    DictionaryKind kind = DictionaryKind::Sorted;
    bool compact_descriptors = false;
    bool fixed_width_keys = false;
    bool narrow_offsets = false;
};

inline constexpr size_t kByteDirectoryHeaderBytes =
    kDirectoryBaseHeaderBytes + 8;

// Validate a complete fixed header and return its version-specific byte length.
size_t
ByteDirectoryHeaderSize(std::span<const uint8_t> header);
uint64_t
ByteDirectoryEncodedSize(std::span<const uint8_t> header);
std::vector<uint8_t>
EncodeByteDirectory(const ByteIndexDirectory& directory,
                    milvus::OpContext* context = nullptr);

/** @brief Validated borrowed directory for byte-string sorted dictionary blocks.
 * No table expansion or I/O. Bytes must remain immutable, pinned and alive.
 * Lookup returns a candidate block; only the block can confirm an exact match.
 */
class ByteDirectoryView {
 public:
    explicit ByteDirectoryView(std::span<const uint8_t> bytes,
                               milvus::OpContext* context = nullptr);

    DictionaryKind
    Kind() const noexcept {
        return static_cast<DictionaryKind>(bytes_[12]);
    }

    bool
    AllowsCompactDescriptors() const noexcept {
        return bytes_[8] >= 3;
    }

    bool
    AllowsFixedWidthKeys() const noexcept {
        return bytes_[8] >= 5;
    }

    bool
    AllowsNarrowOffsets() const noexcept {
        return bytes_[8] >= 7;
    }

    ByteKeyType
    KeyType() const noexcept;
    uint64_t
    DocumentCount() const noexcept;
    uint64_t
    TermCount() const noexcept;
    uint64_t
    DictionaryBytes() const noexcept;
    uint64_t
    PostingBytes() const noexcept;
    std::optional<uint64_t>
    PositionBytes() const noexcept;
    size_t
    BlockCount() const noexcept;
    ByteDictionaryBlock
    Block(size_t index) const;
    std::optional<size_t>
    FindBlock(std::string_view key) const;

    // Retain the last block starting with prefix: it may also contain other keys.
    size_t
    SkipRejectedPrefix(size_t begin, std::string_view prefix) const;

 private:
    size_t
    HeaderBytes() const noexcept;
    std::string_view
    FirstKey(size_t index) const;
    std::span<const uint8_t> bytes_;
    size_t count_;
};
}  // namespace avocet::detail
