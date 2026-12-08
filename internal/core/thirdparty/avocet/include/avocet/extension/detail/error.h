// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "common/EasyAssert.h"

namespace avocet::detail {
// Throw the supplied code and message unchanged; classification belongs to the caller.
[[noreturn]] void
ThrowError(milvus::ErrorCode code, const char* message);
}  // namespace avocet::detail
