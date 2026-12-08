// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <span>
#include <optional>
#include <utility>
#include <vector>
#include "avocet/extension/detail/bitset_posting_block.h"

namespace avocet::detail {
/** @brief Encode 1..256 sorted unique docIDs after previous (-1 for first block).
 * Internal block body only: list metadata supplies count and last_docid.
 * Full blocks select RUN, FOR or BITSET; short blocks use group-varint TAIL.
 * Block encoding is independent of CPU vector support.
 */
std::vector<uint8_t>
EncodePostingBlock(std::span<const uint32_t> documents, int64_t previous);

/** @brief Decode exactly one body into caller storage, without allocations.
 * output.size() is the declared block count, last_docid is declared by its header.
 * Malformed body/metadata raises DataFormatBroken; output is invalid on failure.
 */
void
DecodePostingBlock(std::span<const uint8_t> body,
                   int64_t previous,
                   uint32_t last_docid,
                   std::span<uint32_t> output);

}  // namespace avocet::detail
