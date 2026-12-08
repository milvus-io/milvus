// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <optional>
#include <span>

#include "avocet/result.h"

namespace avocet {

/** @brief Borrow one validity bit per input row. Empty lists are valid.
 * Nested element validity and the interpretation of nulls belong to the host.
 */
class ValidityView {
 public:
    ValidityView(std::span<const uint8_t> bitmap, uint64_t rows) noexcept
        : bitmap_(bitmap), rows_(rows) {
    }

    [[nodiscard]] uint64_t
    RowCount() const noexcept {
        return rows_;
    }

    [[nodiscard]] Result<bool>
    IsValid(uint64_t row) const noexcept;

    // Zero-copy fast path when available. Arrow bit order, low bit first.
    [[nodiscard]] std::optional<std::span<const uint8_t>>
    DenseBitmap() const noexcept {
        return bitmap_;
    }

 private:
    std::span<const uint8_t> bitmap_;
    uint64_t rows_;
};

}  // namespace avocet
