// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/row_validity.h"

#include <arrow/array.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/bit_util.h>
#include <algorithm>
#include <array>

#include "avocet/inverted/component_writer.h"

namespace avocet::inverted::detail {
namespace {
// A versioned tag and the exact row count precede the Arrow bitmap. The host
// stores a CRC-32C for the complete entry as for other components.
constexpr std::array<uint8_t, 8> kTag{'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
constexpr size_t kHeader = kTag.size() + sizeof(uint64_t);

size_t
EncodedSize(uint64_t rows) {
    return kHeader + rows / 8 + (rows % 8 != 0);
}
}  // namespace

RowValidity::RowValidity(uint64_t rows) : rows_(rows) {
    if (rows > (uint64_t{1} << 32))
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet validity exceeds DocID range");
    bytes_.reserve(EncodedSize(rows));
    bytes_.insert(bytes_.end(), kTag.begin(), kTag.end());
    for (unsigned i = 0; i < 8; ++i)
        bytes_.push_back(static_cast<uint8_t>(rows >> (8 * i)));
    bytes_.resize(EncodedSize(rows));
}

// No allocations after a successful backend append. Copy only top-level bits,
// preserving the previous batch's partial byte and ignoring null list children.
void
RowValidity::Append(const arrow::Array& rows, uint64_t offset) {
    if (rows.length() == 0)
        return;
    auto* out = bytes_.data() + kHeader;
    if (const auto* bitmap = rows.null_bitmap_data())
        arrow::internal::CopyBitmap(
            bitmap, rows.offset(), rows.length(), out, offset);
    else
        arrow::bit_util::SetBitsTo(out, offset, rows.length(), true);
}

ValidityView
RowValidity::View() const noexcept {
    return {std::span(bytes_).subspan(kHeader), rows_};
}

void
RowValidity::Write(const inverted::ComponentWriter& writer,
                   milvus::OpContext* context) const {
    WriteComponent(
        writer,
        inverted::ComponentKind::Validity,
        [&](milvus::OutputStream& out) { WriteBytes(out, bytes_, context); },
        context);
}

}  // namespace avocet::inverted::detail
