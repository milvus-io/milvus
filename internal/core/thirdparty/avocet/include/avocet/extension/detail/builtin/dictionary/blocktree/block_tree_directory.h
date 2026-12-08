// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_key.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"
#include "avocet/extension/detail/builtin/base/numeric_key.h"
#include "avocet/extension/detail/builtin/dictionary/blocktree/block_tree_term_index.h"
#include <variant>

namespace avocet::detail {
using BlockTreeKeyType = std::variant<NumericKeyType, ByteKeyType>;

struct BlockTreeIndexDirectory {
    uint64_t document_count;
    uint64_t term_count;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    std::span<const uint8_t> terms_index;
    BlockTreeKeyType key_type = NumericKeyType::Int64;
    std::optional<uint64_t> position_bytes;
    bool narrow_numeric_keys = false;
};

inline constexpr size_t kBlockTreeDirectoryHeaderBytes = 56;

// Reads only the fixed header (56 bytes, or 64 with positions), not the index.
uint64_t
BlockTreeDirectoryEncodedSize(std::span<const uint8_t> header);

// Borrows input through encoding. The output owns its bytes; no publication/I/O.
std::vector<uint8_t>
EncodeBlockTreeDirectory(const BlockTreeIndexDirectory& directory,
                         milvus::OpContext* context = nullptr);

/** @brief Borrow immutable directory bytes and validate the embedded terms index.
 * No node expansion or retained context. Bytes outlive this view and all queries.
 * The owner must additionally bind the actual dictionary, check its term count
 * and logical key domain, and compare external component lengths before use.
 */
class BlockTreeDirectoryView {
 public:
    explicit BlockTreeDirectoryView(std::span<const uint8_t> bytes,
                                    milvus::OpContext* context = nullptr);
    BlockTreeKeyType
    KeyType() const noexcept;

    bool
    NarrowNumericKeys() const noexcept {
        return bytes_[8] == 3;
    }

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
    uint64_t
    RootOffset() const;
    std::span<const uint8_t>
    TermsIndex() const noexcept;

 private:
    std::span<const uint8_t> bytes_;
    BlockTreeTermIndexView index_;
};
}  // namespace avocet::detail
