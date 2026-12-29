// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/index.h"

#include "common/EasyAssert.h"

namespace avocet {

Result<WrittenDirectory>
IndexWriterBase::WriteTo(WriteDirectory&, milvus::OpContext*) const noexcept {
    return folly::makeUnexpected(
        Status(ErrorCode::Unsupported,
               "Index does not support directory output",
               milvus::Unsupported));
}

}  // namespace avocet
