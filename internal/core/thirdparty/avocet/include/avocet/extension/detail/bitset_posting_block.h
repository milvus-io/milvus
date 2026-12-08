// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <optional>
#include <span>
#include <utility>

// Representation used by the allocation-free public posting cursor.
namespace avocet::detail {
// Borrow a validated BITSET body for allocation-free document/rank lookup.
class BitsetPostingBlock {
 public:
    static std::optional<BitsetPostingBlock>
    TryOpen(std::span<const uint8_t> body,
            int64_t previous,
            uint32_t last,
            size_t count);
    std::optional<std::pair<uint32_t, size_t>>
    Seek(uint32_t target) const;

    uint32_t
    LastDocument() const noexcept {
        return last_;
    }

    void
    Decode(std::span<uint32_t> output) const;

 private:
    std::span<const uint8_t> body_;
    int64_t previous_;
    uint32_t last_;
};
}  // namespace avocet::detail
