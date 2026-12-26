// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "row_validity.h"

#include <arrow/array.h>
#include <arrow/util/bit_util.h>
#include <arrow/util/bitmap_ops.h>
#include <array>

#include "avocet/storage/write_bytes.h"
#include "common/EasyAssert.h"

namespace avocet {

Result<ValidityView>
ValidityView::Create(std::span<const uint8_t> bitmap, uint64_t rows) noexcept {
    const auto bytes = internal::RowValidity::BitmapBytes(rows);
    if (bytes > bitmap.size())
        return folly::makeUnexpected(
            Status(ErrorCode::InvalidParameter,
                   "Avocet validity bitmap is too short",
                   milvus::InvalidParameter));
    return ValidityView(bitmap.first(bytes), rows);
}

Result<bool>
ValidityView::IsValid(uint64_t row) const noexcept {
    if (row >= rows_)
        return folly::makeUnexpected(Status(ErrorCode::InvalidParameter,
                                            "Avocet validity row out of bounds",
                                            milvus::InvalidParameter));
    return arrow::bit_util::GetBit(bitmap_.data(), row);
}

namespace internal {

// Copy only top-level bits, preserving the previous batch's partial byte.
// The destination is allocated before the first append.
void
RowValidity::Append(const arrow::Array& rows, uint64_t remaining_rows) {
    if (rows.length() == 0)
        return;
    const auto offset = rows_ - remaining_rows;
    auto* out = bytes_.data();
    if (const auto* bitmap = rows.null_bitmap_data())
        arrow::internal::CopyBitmap(
            bitmap, rows.offset(), rows.length(), out, offset);
    else
        arrow::bit_util::SetBitsTo(out, offset, rows.length(), true);
}

ValidityView
RowValidity::View() const noexcept {
    return ValidityView::Create(bytes_, rows_).value();
}

void
EncodeValidity(milvus::OutputStream& output,
               ValidityView validity,
               milvus::OpContext* context) {
    // The version tag is followed by a little-endian row count.
    std::array<uint8_t, 16> header{'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
    for (size_t i = 0; i < sizeof(uint64_t); ++i)
        header[8 + i] = static_cast<uint8_t>(validity.RowCount() >> (8 * i));
    storage::WriteBytes(output, header, context);

    // A borrowed bitmap may contain bits beyond the last row.
    const auto bitmap = validity.DenseBitmap();
    const auto tail = validity.RowCount() % 8;
    if (tail && (bitmap.back() >> tail)) {
        storage::WriteBytes(output, bitmap.first(bitmap.size() - 1), context);
        const uint8_t last = bitmap.back() & ((1u << tail) - 1);
        storage::WriteBytes(output, {&last, 1}, context);
    } else {
        storage::WriteBytes(output, bitmap, context);
    }
}

}  // namespace internal
}  // namespace avocet
