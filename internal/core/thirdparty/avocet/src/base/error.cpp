// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "base/error.h"

namespace avocet::detail {
void
ThrowError(milvus::ErrorCode code, const char* message) {
    throw milvus::SegcoreError(code, message);
}
}  // namespace avocet::detail
