// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_key.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
struct FstIndexDirectory {
    uint64_t document_count, term_count, dictionary_bytes, posting_bytes;
    uint64_t metadata_bytes;
    ByteKeyType key_type;
    std::optional<uint64_t> position_bytes;
};

inline constexpr size_t kFstDirectoryHeaderBytes = 56;

// Validate only the bounded header; there is no variable-length directory tail.
uint64_t
FstDirectoryEncodedSize(std::span<const uint8_t> bytes);

// Encode the actual Resident FST layout; input is borrowed through this call.
std::vector<uint8_t>
EncodeFstDirectory(const FstIndexDirectory& directory,
                   milvus::OpContext* context = nullptr);

/** @brief Borrow a fixed directory describing FST and metadata in one component.
 * Validates counts/capabilities/extents only. The owner must bind the actual
 * dictionary and validate every term before exposing queries. Bytes outlive view.
 */
class FstDirectoryView {
 public:
    explicit FstDirectoryView(std::span<const uint8_t> bytes,
                              milvus::OpContext* context = nullptr);

    DictionaryKind
    Kind() const noexcept {
        return DictionaryKind::Fst;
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
    uint64_t
    MetadataBytes() const noexcept;
    std::optional<uint64_t>
    PositionBytes() const noexcept;

 private:
    std::span<const uint8_t> bytes_;
};
}  // namespace avocet::detail
