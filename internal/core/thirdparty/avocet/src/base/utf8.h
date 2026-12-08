// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <memory_resource>
#include <vector>
#include "common/EasyAssert.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Count/validate first, then allocate exactly one scalar buffer through memory.
std::pmr::vector<char32_t>
DecodeUtf8Scalars(std::string_view bytes,
                  milvus::ErrorCode code,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory);

// No normalization or replacement. The caller classifies input vs stored data.
void
ValidateUtf8(std::string_view bytes,
             milvus::ErrorCode code,
             milvus::OpContext* context = nullptr);
}  // namespace avocet::detail
