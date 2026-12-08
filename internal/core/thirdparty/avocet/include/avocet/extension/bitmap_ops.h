// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/bitmap.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
/** @brief OR validated document IDs into a nonaliasing document-domain bitmap.
 * Every ID must fit the bitmap. Empty, duplicate and unordered inputs are allowed.
 * No allocation or cancellation checks; callers bound each batch and check context.
 */
void
UnionDocuments(std::span<const uint32_t> documents,
               std::span<uint64_t> bitmap) noexcept;

/** @brief Reject an out-of-bounds native view without touching its storage. */
void
ValidateBitmap(BitmapView output, ResultMode mode);

/** @brief Write an aligned result into a possibly unaligned output bit range.
 * result has exactly ceil(bit_count / 64) words. It may equal the destination
 * for a word-aligned Overwrite/Union range; otherwise it must not overlap.
 * No allocation occurs. Invalid views/modes are internal contract errors.
 */
void
WriteBitmap(std::span<const uint64_t> result,
            BitmapView output,
            ResultMode mode,
            milvus::OpContext* context = nullptr);
}  // namespace avocet::detail

namespace avocet::extension {
using detail::UnionDocuments;
using detail::ValidateBitmap;
using detail::WriteBitmap;
}  // namespace avocet::extension
