// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <span>

namespace avocet::detail {
// At most 128 deltas; output has input.size() nonoverlapping slots. Prefixes
// wrap to uint32, but the exact uint64 endpoint lets the caller reject overflow.
uint64_t
PositionPrefixSum(std::span<const uint32_t> input,
                  uint32_t previous,
                  uint32_t* output) noexcept;
}  // namespace avocet::detail
