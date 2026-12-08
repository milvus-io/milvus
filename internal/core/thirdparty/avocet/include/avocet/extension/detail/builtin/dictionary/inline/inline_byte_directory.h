// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <optional>
#include <vector>
#include <span>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include "avocet/extension/byte_key.h"
#include "avocet/extension/detail/builtin/base/byte_codec.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"
#include "avocet/range.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Inspect a complete fixed header (52 bytes, or 60 with positions).
uint64_t
InlineByteDirectoryEncodedSize(std::span<const uint8_t> header);

// Validate sorted terms and measure the complete directory without allocating.
uint64_t
MeasureInlineByteDirectory(
    std::span<const ByteTermDescriptor> terms,
    uint64_t documents,
    uint64_t posting_bytes,
    ByteKeyType type,
    std::optional<uint64_t> position_bytes = std::nullopt,
    milvus::OpContext* context = nullptr);

// Encode sorted terms directly in metadata; posting/position offsets stay component-relative.
std::vector<uint8_t>
EncodeInlineByteDirectory(std::span<const ByteTermDescriptor> terms,
                          uint64_t documents,
                          uint64_t posting_bytes,
                          ByteKeyType type,
                          DictionaryKind kind,
                          std::optional<uint64_t> position_bytes = std::nullopt,
                          milvus::OpContext* context = nullptr);

/** @brief Validated small byte dictionary borrowing immutable metadata.
 * Keys and descriptors stay encoded. Bytes outlive the view; the view and any
 * range bounds/context outlive its cursors. Lookup scans the size-bounded directory.
 */
class InlineByteDirectoryView {
 public:
    explicit InlineByteDirectoryView(std::span<const uint8_t> bytes,
                                     milvus::OpContext* context = nullptr);

    ByteKeyType
    KeyType() const noexcept {
        return static_cast<ByteKeyType>(bytes_[13]);
    }

    DictionaryKind
    Kind() const noexcept {
        return static_cast<DictionaryKind>(bytes_[12]);
    }

    uint64_t
    DocumentCount() const noexcept {
        return byte_codec::Read(bytes_, 16, 8);
    }

    uint64_t
    TermCount() const noexcept {
        return byte_codec::Read(bytes_, 24, 8);
    }

    uint64_t
    DictionaryBytes() const noexcept {
        return 0;
    }

    uint64_t
    PostingBytes() const noexcept {
        return byte_codec::Read(bytes_, 40, 8);
    }

    std::optional<uint64_t>
    PositionBytes() const noexcept {
        return bytes_[8] == 2 ? std::optional(byte_codec::Read(bytes_, 52, 8))
                              : std::nullopt;
    }

    // Return a borrowed descriptor; no posting/position bytes are accessed.
    std::optional<ByteTermDescriptor>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    class RangeCursor {
     public:
        // Sequential, allocation-free iteration; repeated EOF remains empty.
        std::optional<ByteTermDescriptor>
        Next();

     private:
        friend class InlineByteDirectoryView;
        RangeCursor(const InlineByteDirectoryView* view,
                    avocet::Range<std::string_view> range,
                    milvus::OpContext* context);
        const InlineByteDirectoryView* view_;
        avocet::Range<std::string_view> range_;
        milvus::OpContext* context_;
        size_t cursor_;
    };

    // Bounds are borrowed; comparison follows existing byte-string term order.
    RangeCursor
    Select(const avocet::Range<std::string_view>& range,
           milvus::OpContext* context = nullptr) const {
        return {this, range, context};
    }

 private:
    std::span<const uint8_t> bytes_;
};
}  // namespace avocet::detail
