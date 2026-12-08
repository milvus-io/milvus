// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <span>
#include <vector>

namespace avocet::detail {
/** @brief Encode 1..256 nondecreasing uint32 token positions, keeping duplicates.
 * previous is zero for a document's first block, otherwise the preceding block's
 * last position. The enclosing list supplies count/base/last; no sentinel is used.
 * A compact pair stores only the first gap; its second position is the supplied last.
 * This is a private block body, not a published file format. No I/O or context is
 * retained; callers check cancellation between these bounded operations.
 */
std::vector<uint8_t>
EncodePositionBlock(std::span<const uint32_t> positions, uint32_t previous);

/** @brief Decode one body into exact, nonoverlapping caller storage without allocation.
 * Malformed body/metadata raises DataFormatBroken; output is invalid on failure.
 * All uint32 values, including UINT32_MAX, are valid positions.
 * Pair tags 0x02/0x12/0x22/0x32 declare a 1/2/3/4-byte first gap; the endpoint
 * is an encoded value in enclosing metadata, validated against base and first.
 */
void
DecodePositionBlock(std::span<const uint8_t> body,
                    uint32_t previous,
                    uint32_t last_position,
                    std::span<uint32_t> output);
}  // namespace avocet::detail
