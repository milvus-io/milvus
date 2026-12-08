// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/dictionary/bytes/byte_keys.h"

namespace avocet::detail {
// Use a shared prefix only when its encoded column is smaller than raw keys.
std::vector<uint8_t>
EncodePrefixByteKeys(std::span<const std::string_view> keys,
                     bool fixed_width = false,
                     bool narrow_offsets = false);

// Validate encoder inputs and return their encoded byte count without allocation.
uint64_t
PrefixByteKeysBuildSize(std::span<const std::string_view> keys,
                        bool fixed_width = false,
                        bool narrow_offsets = false);

// Requires the outer prefix and nested eight-byte header, but not the suffix body.
uint64_t
PrefixByteKeysEncodedSize(std::span<const uint8_t> bytes);

/** @brief Borrow raw keys or one common prefix plus a raw suffix column.
 * Construction and lookup allocate nothing. Keep all source bytes immutable and
 * pinned through every returned prefix/suffix view. SuffixAt is NOT a full key.
 * Lookup uses full keys; callers assemble a full key only when they need one.
 */
class PrefixByteKeyBlockView {
 public:
    explicit PrefixByteKeyBlockView(std::span<const uint8_t> bytes);

    std::string_view
    Prefix() const noexcept {
        return prefix_;
    }

    size_t
    KeyCount() const noexcept {
        return suffixes_.KeyCount();
    }

    std::string_view
    SuffixAt(size_t ordinal) const {
        return suffixes_.KeyAt(ordinal);
    }

    // Compare a complete stored key against a complete caller key without copying.
    int
    CompareKeyAt(size_t ordinal, std::string_view key) const;
    size_t
    LowerBound(std::string_view key) const;
    size_t
    UpperBound(std::string_view key) const;

    // Search [begin, count) for the first key past prefix; empty prefix returns count.
    size_t
    UpperBoundPrefix(std::string_view prefix, size_t begin = 0) const;
    std::optional<size_t>
    Find(std::string_view key) const;

 private:
    friend class ByteBlockView;

    bool
    HasFixedWidthSuffixes() const noexcept {
        return suffixes_.bytes_[0] == 3;
    }

    bool
    HasNarrowOffsets() const noexcept {
        return suffixes_.bytes_[0] == 4;
    }

    static PrefixByteKeyBlockView
    BorrowValidated(std::span<const uint8_t> bytes);

    struct Parts {
        std::string_view prefix;
        std::span<const uint8_t> suffixes;
    };

    static Parts
    Parse(std::span<const uint8_t> bytes);
    PrefixByteKeyBlockView(Parts parts);

    PrefixByteKeyBlockView(Parts parts, size_t count)
        : prefix_(parts.prefix), suffixes_(parts.suffixes, count) {
    }

    friend uint64_t
    PrefixByteKeysEncodedSize(std::span<const uint8_t> bytes);
    std::string_view prefix_;
    ByteKeyBlockView suffixes_;
};
}  // namespace avocet::detail
