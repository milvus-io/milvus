// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/position.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/detail/byte_read.h"

namespace avocet::extension {
/** @brief Encode 1..256 nonempty position lists in posting document order.
 * Borrow spans through this call. Positions within each document are nondecreasing;
 * duplicates survive. The caller owns docID/ordinal association, not this module.
 */
std::vector<uint8_t>
EncodeDocumentPositionGroup(
    std::span<const std::span<const uint32_t>> documents,
    milvus::OpContext* context = nullptr);

// Legacy header size, also an upper bound for every supported group header.
size_t
DocumentPositionHeaderSize(size_t document_count);

// Inspect the format prefix (1..5 bytes); validate widths, not the remaining header.
size_t
DocumentPositionHeaderSizeFromPrefix(std::span<const uint8_t> prefix,
                                     size_t document_count);

// Inspect borrowed bytes; reject an unknown format or truncated header.
size_t
DocumentPositionHeaderSize(std::span<const uint8_t> bytes,
                           size_t document_count);

// Resolve and validate a group at the start of a component's remaining bytes.
uint64_t
DocumentPositionGroupSize(std::span<const uint8_t> bytes,
                          size_t document_count);

struct DocumentPositions {
    ByteRange
        list;  // Relative to group start, zero length iff count == 1 (inline last).
    uint64_t count;
    uint32_t last;
    PositionEncoding encoding =
        PositionEncoding::List;  // Ignored for inline singletons.
};

/** @brief Borrow metadata for the independent-list/singleton formats, at most 5,128 bytes.
 * Shared groups (tag 0x43) use SharedPositionGroupView/SharedPositionReader instead.
 * External document_count is the corresponding posting block's count (1..256).
 * Validates every reference, not list payloads. No allocation or retained context.
 * Header bytes must outlive the view; payload may be loaded independently later.
 */
class DocumentPositionGroupView {
 public:
    DocumentPositionGroupView(std::span<const uint8_t> header,
                              uint64_t group_bytes,
                              size_t document_count);

    // Read one bounded record from the validated, borrowed header.
    DocumentPositions
    Document(size_t ordinal) const {
        using detail::byte_codec::Read;
        if (ordinal >= document_count_)
            detail::ThrowError(
                milvus::UnexpectedError,
                "Avocet document position ordinal is out of bounds");

        // Constant widths keep common records on the phrase cursor's inline path.
        if (word_records_) {
            const auto offset = 3 + 4 * ordinal;
            const auto end = Read(header_.subspan(offset + 2, 2), 0, 2);
            const auto begin =
                ordinal ? Read(header_.subspan(offset - 2, 2), 0, 2) : 0;
            return {{header_.size() + begin, end - begin},
                    header_[offset],
                    header_[offset + 1],
                    short_encoding_};
        }
        if (header_[0] >= 0x80)
            return {{header_.size(), 0}, 1, SingletonPosition(ordinal)};
        return DecodeDocument(ordinal);
    }

 private:
    template <bool Packed, bool ShortWords = false>
    void
    ValidateReferences(uint64_t payload) const;

    // Keep variable-width decoding out of the phrase cursor's inline construction path.
    uint32_t
    SingletonPosition(size_t ordinal) const;

    // Keep uncommon widths and legacy records out of the phrase cursor's inline path.
    DocumentPositions
    DecodeDocument(size_t ordinal) const;
    std::span<const uint8_t> header_;
    uint16_t document_count_;

    // Widths are bits for tag 0x42, bytes for legacy and compact byte records.
    uint8_t count_width_ = 8, last_width_ = 4, end_width_ = 8,
            record_width_ = 20;
    bool word_records_ = false;
    PositionEncoding short_encoding_ = PositionEncoding::List;
};
}  // namespace avocet::extension
