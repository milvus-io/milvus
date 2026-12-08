// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/validity.h"

#include <arrow/util/bit_util.h>
#include "common/EasyAssert.h"

namespace avocet {

Result<bool>
ValidityView::IsValid(uint64_t row) const noexcept {
    if (row >= rows_ || row / 8 >= bitmap_.size())
        return folly::makeUnexpected(Status(ErrorCode::InvalidParameter,
                                            "Avocet validity row out of bounds",
                                            milvus::InvalidParameter));
    return arrow::bit_util::GetBit(bitmap_.data(), row);
}

}  // namespace avocet
