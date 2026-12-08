// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_range.h"
#include "avocet/extension/detail/byte_read.h"
#include "avocet/extension/detail/context.h"
#include "avocet/extension/detail/position_prefix.h"
#include <algorithm>
#include <array>
#include <vector>

namespace avocet::extension {
/** @brief Encode one posting-aligned group of 1..256 short document lists.
 * Each document has 1..256 nondecreasing uint32 positions, including duplicates.
 * Delta accumulation resets at document boundaries; 128-delta blocks may cross
 * those boundaries. Longer documents remain in the existing independent format.
 * Borrows inputs/context only during this call. This format is not yet
 * selected by the production group writer.
 */
std::vector<uint8_t>
EncodeSharedPositionGroup(std::span<const std::span<const uint32_t>> documents,
                          milvus::OpContext* context = nullptr);

// Resolve the header size from five prefix bytes and the posting's document count.
size_t
SharedPositionHeaderSize(std::span<const uint8_t> prefix, size_t documents);

struct SharedPositionDocument {
    uint32_t begin;  // Occurrence ordinal within this group, not a byte offset.
    uint16_t count;
    uint32_t last;
};

struct SharedPositionBlock {
    ByteRange bytes;  // Relative to the group start; empty for all-zero deltas.
    uint16_t
        count;  // Logical deltas, excluding zero padding in the final block.
    uint8_t width;
};

/** @brief Borrow a shared group's immutable metadata and plan bounded body reads.
 * Validates all document records and byte extents without loading any payload.
 * Retains 576 bytes of derived offsets: document lookup is constant time and
 * block lookup scans at most 31 widths. Header must outlive the view. No allocation or context.
 * Payload decoding validates visited blocks only. The document reader must also
 * check each document's prefix sum for overflow and agreement with its last value.
 */
class SharedPositionGroupView {
 public:
    SharedPositionGroupView(std::span<const uint8_t> header,
                            uint64_t group_bytes,
                            size_t documents);

    SharedPositionDocument
    Document(size_t ordinal) const {
        if (ordinal >= documents_)
            detail::ThrowError(
                milvus::UnexpectedError,
                "Avocet shared position document ordinal is out of bounds");

        const auto mask = (uint64_t{1} << header_[1]) - 1;
        const auto record = Record(ordinal);
        return {document_starts_[ordinal],
                static_cast<uint16_t>((record & mask) + 1),
                static_cast<uint32_t>(record >> header_[1])};
    }

    SharedPositionBlock
    Block(size_t index) const;

    size_t
    BlockCount() const noexcept {
        return blocks_;
    }

    // Exactly one planned block, not a full group. Output is invalid after error.
    void
    DecodeBlock(size_t index,
                std::span<const uint8_t> bytes,
                std::span<uint32_t, 128> output) const;

 private:
    // Borrowed metadata permits full-word loads except near the header end.
    uint64_t
    Record(size_t ordinal) const {
        const unsigned width = header_[1] + header_[2];
        if (!width)
            return 0;

        const auto bit = ordinal * width;
        const auto offset = 5 + bit / 8;
        const auto value = detail::byte_codec::Read(
            header_,
            offset,
            header_.size() - offset >= 8 ? 8 : (bit % 8 + width + 7) / 8);
        return (value >> (bit % 8)) & ((uint64_t{1} << width) - 1);
    }

    std::span<const uint8_t> header_;
    std::array<uint16_t, 256> document_starts_{};
    std::array<uint32_t, 16> block_starts_{};
    uint32_t occurrences_ = 0;
    uint16_t documents_, blocks_ = 0;
    uint16_t widths_offset_ = 0;
};

/** @brief Query-local decoder for one immutable document group.
 * Borrows its header, owns one decoded delta block, and writes complete validated
 * documents to caller storage. Reconstruct this reader when the group changes.
 * No returned positions borrow this reader. Discard after exception or move.
 */
class SharedPositionReader {
 public:
    SharedPositionReader(std::span<const uint8_t> header,
                         uint64_t bytes,
                         size_t documents)
        : layout_(header, bytes, documents) {
    }

    // Metadata only: does not decode positions or change the cached raw block.
    uint16_t
    Count(size_t ordinal) const {
        return layout_.Document(ordinal).count;
    }

    // Contiguous bytes needed by the next ReadDocument; planning leaves scratch unchanged.
    // Only a cached leading block can be skipped: earlier decoding overwrites later cache hits.
    // Exclude complete blocks already covered by the retained group prefix.
    ByteRange
    RequiredBytes(size_t ordinal, uint64_t retained_prefix_bytes = 0) const {
        const auto document = layout_.Document(ordinal);
        size_t first = document.begin / 128;
        const auto last = (document.begin + document.count - 1) / 128;
        if (first == cached_block_)
            ++first;
        while (first <= last) {
            const auto block = layout_.Block(first).bytes;
            if (block.length &&
                block.offset + block.length > retained_prefix_bytes)
                break;
            ++first;
        }

        if (first > last)
            return {};
        const auto begin = layout_.Block(first).bytes;
        const auto end = layout_.Block(last).bytes;
        return {begin.offset, end.offset + end.length - begin.offset};
    }

    // Decode from one resident group; borrowed bytes are bounds-checked per block.
    uint16_t
    ReadDocument(size_t ordinal,
                 std::span<const uint8_t> group,
                 std::span<uint32_t, 256> output,
                 milvus::OpContext* context);

    // read_block returns the exact planned bytes, valid through the ensuing decode.
    // Zero-width blocks require no callback/I/O. Returns the document's TF; output is invalid after an exception.
    template <class ReadBlock>
    uint16_t
    ReadDocument(size_t ordinal,
                 ReadBlock&& read_block,
                 std::span<uint32_t, 256> output,
                 milvus::OpContext* context) {
        detail::CheckCancelled(context);
        const auto document = layout_.Document(ordinal);
        uint64_t value = 0;
        size_t copied = 0;
        while (copied < document.count) {
            detail::CheckCancelled(context);
            const auto occurrence = document.begin + copied;
            const auto block = occurrence / 128;
            if (block != cached_block_) {
                cached_block_ = SIZE_MAX;
                const auto region = layout_.Block(block).bytes;
                const auto bytes = region.length ? read_block(region)
                                                 : std::span<const uint8_t>{};
                layout_.DecodeBlock(block, bytes, deltas_);
                cached_block_ = block;
            }

            // Prefix sums start at this document, even when its first block also holds a previous document.
            const auto count = std::min(size_t(document.count) - copied,
                                        128 - occurrence % 128);
            if (count >= 16) {
                value = detail::PositionPrefixSum(
                    std::span(deltas_).subspan(occurrence % 128, count),
                    static_cast<uint32_t>(value),
                    output.data() + copied);
            } else {
                for (size_t i = 0; i < count; ++i) {
                    value += deltas_[occurrence % 128 + i];
                    output[copied + i] = static_cast<uint32_t>(value);
                }
            }

            // At most 128 uint32 gaps fit in uint64; reject before reading another block or exposing output.
            if (value > UINT32_MAX)
                detail::ThrowError(milvus::DataFormatBroken,
                                   "Avocet shared position overflows uint32");
            copied += count;
        }

        if (value != document.last)
            detail::ThrowError(
                milvus::DataFormatBroken,
                "Avocet shared position endpoint disagrees with document");
        detail::CheckCancelled(context);
        return document.count;
    }

 private:
    SharedPositionGroupView layout_;
    std::array<uint32_t, 128> deltas_{};
    size_t cached_block_ = SIZE_MAX;
};

}  // namespace avocet::extension
