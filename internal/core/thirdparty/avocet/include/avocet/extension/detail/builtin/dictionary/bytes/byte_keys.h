// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace avocet::detail {
// Validate sorted build keys and return their total bytes without allocating.
uint32_t
ByteKeysPayloadSize(std::span<const std::string_view> keys);

// Validate the fixed header and return the complete column extent, excluding any tail.
uint64_t
ByteKeysEncodedSize(std::span<const uint8_t> header);

/** @brief Encode at most 512 strictly byte-ordered keys; empty keys are valid.
 * No UTF-8 validation, normalization or case folding. uint32 byte extents are
 * format limits, not a build/cache budget; the caller owns block partitioning.
 * fixed_width permits an offset-free column when all keys have the same length.
 * narrow_offsets permits uint16 offsets when the complete payload fits.
 */
std::vector<uint8_t>
EncodeByteKeys(std::span<const std::string_view> keys,
               bool fixed_width = false,
               bool narrow_offsets = false);

/** @brief Immutable borrowed key column; construction and lookup allocate nothing.
 * Source bytes must remain alive, pinned and unchanged through every returned
 * key view. Order is unsigned lexicographic byte order, including embedded NUL.
 */
class ByteKeyBlockView {
 public:
    explicit ByteKeyBlockView(std::span<const uint8_t> bytes);
    size_t
    KeyCount() const noexcept;
    std::string_view
    KeyAt(size_t ordinal) const;

    // Return KeyCount() when no key satisfies the bound.
    size_t
    LowerBound(std::string_view key) const;
    size_t
    UpperBound(std::string_view key) const;
    std::optional<size_t>
    Find(std::string_view key) const;

 private:
    friend class PrefixByteKeyBlockView;

    ByteKeyBlockView(std::span<const uint8_t> validated_bytes, size_t count)
        : bytes_(validated_bytes), count_(count) {
    }

    std::span<const uint8_t> bytes_;
    size_t count_;
};
}  // namespace avocet::detail
