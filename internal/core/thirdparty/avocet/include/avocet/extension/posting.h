// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include "avocet/extension/byte_range.h"
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>
#include "avocet/extension/detail/bitset_posting_block.h"

namespace milvus {
struct OpContext;
}

namespace avocet::extension {

/** @brief Encode a sorted unique list; empty input produces a zero-block header.
 * The dictionary supplies DF and max docID. Optional lengths select the positioned
 * layout: exactly one document-position group length per 256-doc block.
 * Materializes the complete encoded list in an owned vector. Context and length
 * spans are borrowed only through this call; no input is retained.
 */
std::vector<uint8_t>
EncodePostingList(std::span<const uint32_t> documents,
                  std::optional<std::span<const uint64_t>>
                      position_group_lengths = std::nullopt,
                  milvus::OpContext* context = nullptr);

struct PostingListInfo {
    uint64_t bytes;
    uint32_t min_docid, max_docid;
    std::optional<uint64_t> position_bytes;
};

/** @brief Infer a list extent and docID bounds from remaining component bytes.
 * Trailing bytes belong to other lists. Validates the directory (or <=32 block
 * headers) and decodes only the first block to obtain min_docid; other bodies and
 * positions payloads are not scanned. Empty lists have min/max=0. Successful calls
 * allocate no heap memory. No retained context; input is borrowed only for this call.
 */
PostingListInfo
InspectPostingList(std::span<const uint8_t> remaining,
                   uint64_t document_frequency,
                   bool with_positions = false,
                   milvus::OpContext* context = nullptr);

struct PostingGroup {
    uint64_t offset;
    uint64_t length;
    uint64_t document_frequency;
    int64_t previous_docid;
    uint32_t max_docid;
};

// Size of the list header and directory, without reading any block payload.
size_t
PostingListHeaderSize(uint64_t document_frequency, bool with_positions = false);

/** @brief Borrow only list header/directory bytes and plan bounded group reads.
 * Group offsets are relative to the list's start. No payload is accessed here.
 * The caller keeps header bytes immutable and alive, including any backing pin.
 */
class PostingListLayout {
 public:
    PostingListLayout(std::span<const uint8_t> header,
                      uint64_t list_bytes,
                      uint64_t document_frequency,
                      uint32_t max_docid,
                      std::optional<uint64_t> position_bytes = std::nullopt,
                      milvus::OpContext* context = nullptr);
    size_t
    GroupCount() const noexcept;
    PostingGroup
    Group(size_t index) const;

    // Term-relative positions range for all <=32 posting blocks in this group.
    // Empty for the unpositioned format; no positions payload access.
    std::optional<ByteRange>
    GroupPositions(size_t index) const;

 private:
    std::span<const uint8_t> header_;
    uint64_t list_bytes_;
    uint64_t document_frequency_;
    uint32_t max_docid_;
    uint32_t block_count_;
    std::optional<uint64_t> position_bytes_;
};

/** @brief Forward-only cursor over borrowed encoded bytes or one owned docID.
 * Encoded input validates directories eagerly and visited blocks lazily; skipped
 * payloads are not checked. At most 256 decoded docIDs are retained, with no heap
 * allocations. The caller retains immutable input bytes and their backing pin
 * through this cursor's lifetime. After an error the cursor must be discarded.
 */
class PostingCursor {
 public:
    PostingCursor(std::span<const uint8_t> bytes,
                  uint64_t document_frequency,
                  uint32_t max_docid,
                  std::optional<uint64_t> position_bytes = std::nullopt,
                  milvus::OpContext* context = nullptr);

    // Decode one separately loaded group (at most 32 blocks), retaining its base.
    static PostingCursor
    FromGroup(std::span<const uint8_t> bytes,
              const PostingGroup& group,
              std::optional<ByteRange> positions = std::nullopt);

    // Own one unpositioned docID; no encoded bytes or allocation required.
    explicit PostingCursor(uint32_t document) noexcept;

    /** @brief Advance, or return the first docID before initial positioning. */
    std::optional<uint32_t>
    Next();

    /** @brief Advance through the remaining docIDs of one decoded block (<=256).
     * Excludes the current docID and leaves the cursor on the last returned one.
     * The span borrows this cursor until its next mutation. Empty means sticky EOF.
     * Reuses normal block validation; callers check cancellation between batches.
     */
    std::span<const uint32_t>
    NextBatch();

    /** @brief Return the current or next docID >= target; never rewind.
     * Exhaustion is sticky, including after seeking beyond max_docid.
     * The returned pointer borrows this cursor until its next mutation, move or
     * destruction. nullptr means EOF; UINT32_MAX remains an ordinary docID.
     */
    const uint32_t*
    Seek(uint32_t target) {
        if (position_ < buffered_) {
            if (decoded_[position_] >= target)
                return &decoded_[position_];
            ++position_;
            if (position_ < buffered_ && decoded_[position_] >= target)
                return &decoded_[position_];
        }

        return SeekRemaining(target);
    }

    /** @brief Seek and borrow the remaining decoded block, including the hit.
     * The cursor stays on the first returned docID; reading the span does not
     * advance it. Empty means sticky EOF. At most 256 sorted docIDs are returned,
     * valid until the next cursor mutation, move or destruction. No allocation.
     */
    std::span<const uint32_t>
    SeekBatch(uint32_t target) {
        if (!Seek(target))
            return {};

        if (bitset_)
            Materialize();
        return std::span(decoded_).subspan(position_, buffered_ - position_);
    }

    // Last docID in the current decoded <=256-document block; empty before/after it.
    // UINT32_MAX remains a valid document, not an EOF sentinel.
    std::optional<uint32_t>
    CurrentBlockLastDocument() const noexcept {
        return position_ < buffered_
                   ? std::optional(bitset_ ? bitset_->LastDocument()
                                           : decoded_[buffered_ - 1])
                   : std::nullopt;
    }

    // Zero-based position in this cursor's posting list; FromGroup is group-local.
    // Empty before positioning and after EOF. Does not decode or allocate.
    std::optional<uint64_t>
    Ordinal() const noexcept {
        if (position_ >= buffered_)
            return std::nullopt;
        return (uint64_t{next_block_} - 1) * decoded_.size() + position_;
    }

    // Term-relative position group for the current posting block (<=256 documents).
    // Empty before positioning, after EOF or for the unpositioned format.
    std::optional<ByteRange>
    CurrentPositionGroup() const noexcept {
        if (!position_end_ || position_ >= buffered_)
            return std::nullopt;
        return ByteRange{next_position_offset_ - current_position_length_,
                         current_position_length_};
    }

 private:
    PostingCursor(std::span<const uint8_t> bytes,
                  uint64_t document_frequency,
                  uint32_t max_docid,
                  int64_t previous_docid,
                  std::optional<ByteRange> positions);
    bool
    LoadAtLeast(uint32_t target, bool seek = false);
    void
    Materialize();
    const uint32_t*
    SeekRemaining(uint32_t target);

    std::optional<uint32_t>
    Current() const noexcept {
        return position_ < buffered_
                   ? std::optional<uint32_t>(decoded_[position_])
                   : std::nullopt;
    }

    std::span<const uint8_t> bytes_;
    uint64_t document_frequency_;
    uint32_t max_docid_;
    uint32_t block_count_;
    size_t blocks_offset_;
    uint32_t next_block_{0};
    size_t next_offset_;
    int64_t previous_{-1};
    std::array<uint32_t, 256> decoded_;
    std::optional<avocet::detail::BitsetPostingBlock> bitset_;
    uint8_t bitset_seeks_{0};
    size_t buffered_{0};
    size_t position_{0};
    std::optional<uint64_t> position_end_;
    uint64_t next_position_offset_{0}, current_position_length_{0};
};
}  // namespace avocet::extension
