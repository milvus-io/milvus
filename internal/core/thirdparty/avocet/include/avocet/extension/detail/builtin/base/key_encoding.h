// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/extension/numeric_order.h"
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

namespace avocet::detail {
using EncodedInt64 = std::array<uint8_t, sizeof(int64_t)>;
enum class NumericKeyType : uint8_t;

// Physical width for a known logical type; only this prefix of the array is stored.
size_t
NumericKeyBytes(NumericKeyType type) noexcept;

// Precondition: key is a canonical order key in the declared logical domain.
EncodedInt64
EncodeNumericKey(int64_t key, NumericKeyType type) noexcept;

// Validate exact width and canonical domain before restoring the logical order key.
int64_t
DecodeNumericKey(std::span<const uint8_t> bytes, NumericKeyType type);

// Round narrow-type bounds to an adjacent key; full-width bounds remain unchanged.
// Compare with the original bound to set inclusivity.
int64_t
RoundNumericKey(int64_t key, NumericKeyType type) noexcept;

/** @brief Encode a signed integer into unsigned lexicographically ordered bytes.
 * Allocation-free; independent of host endianness. This is a term-order key,
 * not the sorted dictionary's fixed-width little-endian numeric column codec.
 */
EncodedInt64
EncodeInt64(int64_t value) noexcept;

/** @brief Recover the signed value from exactly eight ordered key bytes. */
int64_t
DecodeInt64(const EncodedInt64& bytes) noexcept;

/** @brief Whether an order key is a canonical promoted binary32 value.
 * Includes infinities and promoted quiet NaNs, but excludes legacy negative zero.
 */
bool
IsFloat32OrderKey(int64_t value) noexcept;
}  // namespace avocet::detail
