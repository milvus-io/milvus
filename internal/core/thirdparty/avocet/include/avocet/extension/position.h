// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <concepts>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>
#include <utility>

namespace milvus {
struct OpContext;
}

namespace avocet::extension {

/** @brief Encode one document/term into an owned vector; duplicates survive.
 * Input positions are nondecreasing. Empty input has an eight-byte zero header.
 * Inputs and context are borrowed only through this call. Materializes the list.
 */
std::vector<uint8_t>
EncodePositionList(std::span<const uint32_t> positions,
                   milvus::OpContext* context = nullptr);

// Block omits list/block headers; count (2..256), base zero and last come from the group.
// Decoded is cursor-only state; it is never a serialized position encoding.
enum class PositionEncoding : uint8_t { List, Block, Decoded };

struct PositionGroup {
    uint64_t offset, length, count;
    uint32_t previous, last;
};

uint64_t
PositionListHeaderSize(uint64_t count);

/** @brief Borrow only metadata and plan list-relative, bounded group reads.
 * Position count and byte offsets are uint64; position values are uint32.
 * Constructor validates metadata and checks cancellation; no context is retained.
 * The caller retains immutable header bytes and any backing pin for the layout.
 */
class PositionListLayout {
 public:
    PositionListLayout(std::span<const uint8_t> header,
                       uint64_t list_bytes,
                       uint64_t count,
                       uint32_t last,
                       milvus::OpContext* context = nullptr);
    uint64_t
    GroupCount() const noexcept;
    PositionGroup
    Group(uint64_t index) const;

 private:
    std::span<const uint8_t> header_;
    uint64_t list_bytes_, count_;
    uint32_t last_;
};

/** @brief Forward cursor borrowing encoded bytes or owning one shared document.
 * Encoded block bodies are validated lazily; shared documents during construction.
 * Skipped payloads are not integrity
 * checked. Encoded inputs and their pins must outlive this cursor. Independent
 * reader construction owns its decoded values. Decode allocates nothing. Use a
 * cursor serially and discard it after any exception.
 */
class PositionCursor {
 public:
    PositionCursor(std::span<const uint8_t> bytes,
                   uint64_t count,
                   uint32_t last,
                   milvus::OpContext* context = nullptr,
                   PositionEncoding encoding = PositionEncoding::List);

    // Transfer state and initialized positions without copying unused scratch storage.
    PositionCursor(PositionCursor&& other) noexcept;
    PositionCursor(const PositionCursor&) = default;
    PositionCursor&
    operator=(const PositionCursor&) = default;
    PositionCursor&
    operator=(PositionCursor&&) noexcept = default;
    static PositionCursor
    FromGroup(std::span<const uint8_t> bytes, const PositionGroup& group);

    /** @brief Own a validated short document decoded by an independent reader.
     * ReadDocument fills nondecreasing positions in output and returns 1..256.
     * It validates source bytes and honors context; failures propagate unchanged.
     * Reader, read_block and context are borrowed only during construction.
     */
    template <class Reader, class ReadBlock>
    requires requires(Reader& reader,
                      ReadBlock&& read_block,
                      std::span<uint32_t, 256> output,
                      milvus::OpContext* context) {
        {
            reader.ReadDocument(
                size_t{}, std::forward<ReadBlock>(read_block), output, context)
            } -> std::convertible_to<uint64_t>;
    }
    PositionCursor(Reader& reader,
                   size_t ordinal,
                   ReadBlock&& read_block,
                   milvus::OpContext* context = nullptr) {
        encoding_ = PositionEncoding::Decoded;
        count_ = reader.ReadDocument(
            ordinal, std::forward<ReadBlock>(read_block), decoded_, context);
        if (count_ == 0 || count_ > decoded_.size())
            InvalidDecodedCount();
        last_ = decoded_[count_ - 1];
        buffered_ = count_;
        next_block_ = 1;
        position_ = SIZE_MAX;
    }

    uint64_t
    Count() const noexcept {
        return count_;
    }

    uint32_t
    Last() const noexcept {
        return last_;
    }

    std::optional<uint32_t>
    Next();

    // Current or next position >= target, never rewind. EOF is sticky; duplicates
    // are returned individually by Next. UINT32_MAX is not an EOF sentinel.
    // Borrowed until the next mutation, move or destruction of this cursor.
    // nullptr means EOF; Next remains value-based for scan callers.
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

 private:
    [[noreturn]] static void
    InvalidDecodedCount();
    PositionCursor(std::span<const uint8_t> bytes, const PositionGroup& group);
    const uint32_t*
    SeekRemaining(uint32_t target);
    bool
    LoadAtLeast(uint32_t target);

    std::optional<uint32_t>
    Current() const {
        return position_ < buffered_ ? std::optional(decoded_[position_])
                                     : std::nullopt;
    }

    std::span<const uint8_t> bytes_;
    uint64_t count_ = 0;
    uint32_t last_ = 0;
    PositionEncoding encoding_ = PositionEncoding::List;
    size_t blocks_offset_{0}, next_offset_{0};
    uint64_t next_block_{0};
    uint32_t previous_{0};
    std::array<uint32_t, 256> decoded_;

    // SIZE_MAX marks a fully decoded buffer before its first returned position.
    size_t buffered_{0}, position_{0};
};
}  // namespace avocet::extension
