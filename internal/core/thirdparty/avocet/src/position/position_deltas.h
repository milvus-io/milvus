// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/position_prefix.h"
#include <cstdint>
#include <span>

namespace avocet::detail {
/** @brief Encode 128 raw position deltas in BitPacker4x's four-lane layout.
 * Returns the minimal bit width (0..32), writing exactly 16*width bytes into
 * caller storage. No allocation, prefix sum, document boundary or sentinel.
 * Input and output must not overlap. The unused output tail is unchanged.
 */
uint8_t
EncodePositionDeltas128(std::span<const uint32_t, 128> deltas,
                        std::span<uint8_t, 512> output) noexcept;

/** @brief Decode one four-lane block without allocation into nonoverlapping storage.
 * Requires exactly 16*width input bytes and a canonical width in 0..32.
 * Malformed input raises DataFormatBroken; output is invalid after failure.
 * The enclosing stream owns counts, document boundaries and endpoint checks.
 */
void
DecodePositionDeltas128(std::span<const uint8_t> input,
                        unsigned width,
                        std::span<uint32_t, 128> output);

}  // namespace avocet::detail
