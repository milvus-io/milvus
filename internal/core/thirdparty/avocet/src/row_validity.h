// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <vector>

#include "avocet/index.h"

namespace avocet::internal {

// Owns one Arrow validity bit per input row. The caller validates batch bounds.
class RowValidity final {
 public:
    static constexpr uint64_t
    BitmapBytes(uint64_t rows) noexcept {
        return rows / 8 + (rows % 8 != 0);
    }

    static constexpr uint64_t
    LoadedBytes(uint64_t rows) noexcept {
        return sizeof(RowValidity) + BitmapBytes(rows);
    }

    explicit RowValidity(uint64_t rows)
        : rows_(rows), bytes_(BitmapBytes(rows)) {
    }

    RowValidity(uint64_t rows, std::vector<uint8_t> bytes) noexcept
        : rows_(rows), bytes_(std::move(bytes)) {
    }

    void
    Append(const arrow::Array& rows, uint64_t remaining_rows);

    ValidityView
    View() const noexcept;

    size_t
    MemoryUsage() const noexcept {
        return sizeof(*this) + bytes_.capacity();
    }

 private:
    uint64_t rows_;
    std::vector<uint8_t> bytes_;
};

// Encode the v1 row count and Arrow bitmap on a component-relative stream.
void
EncodeValidity(milvus::OutputStream& output,
               ValidityView validity,
               milvus::OpContext* context);

// Decode a v1 validity payload and verify its header, length and row count.
[[nodiscard]] std::unique_ptr<RowValidity>
DecodeValidity(std::span<const uint8_t> encoded, uint64_t expected_rows);

}  // namespace avocet::internal
