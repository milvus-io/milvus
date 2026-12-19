// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace avocet {

/** @brief Borrow a mutable output bit range; bit zero is the word's low bit.
 * The caller owns aligned uint64_t storage until query completion. The
 * index validates extent and count before use and preserves all outside bits.
 * A writer needs exclusive access to each touched word until completion.
 * Synchronize access even when disjoint bit ranges share a boundary word.
 * This is a native memory view, not a persisted byte format or an owning bitmap.
 */
struct BitmapView {
    std::span<uint64_t> words;
    size_t bit_count;
    size_t bit_offset{0};
};

/** @brief Replace matches, keep existing matching bits, or add matches to existing bits. */
enum class BitmapMode { Overwrite, Intersect, Union };

}  // namespace avocet
