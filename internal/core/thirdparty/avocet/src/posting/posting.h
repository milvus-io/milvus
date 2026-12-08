// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <vector>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief Consume builder docIDs and return sorted unique coordinates.
 * document_count includes documents without keys; at most 2^32 documents.
 * Invalid coordinates are an engine-internal invariant failure (SegcoreError).
 * This is an in-memory build primitive, not a persisted posting codec.
 */
std::vector<uint32_t>
NormalizePosting(std::vector<uint32_t> documents,
                 uint64_t document_count,
                 milvus::OpContext* context = nullptr);
}  // namespace avocet::detail
