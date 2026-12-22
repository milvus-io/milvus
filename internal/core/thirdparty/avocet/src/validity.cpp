// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/index.h"

#include <arrow/util/bit_util.h>
#include "common/EasyAssert.h"

namespace avocet {

Result<ValidityView>
ValidityView::Create(std::span<const uint8_t> bitmap, uint64_t rows) noexcept {
    const auto bytes = rows / 8 + (rows % 8 != 0);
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

}  // namespace avocet
