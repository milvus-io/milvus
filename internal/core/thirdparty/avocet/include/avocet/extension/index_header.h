// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <vector>
#include "avocet/inverted_types.h"

namespace avocet::extension {
/** @brief Owned routing metadata preceding backend metadata in index_directory.
 * envelope_version must be 1. Positions length is present exactly when its
 * format is present, including zero-length components. Lengths are plaintext
 * bytes; backend_metadata_bytes excludes this header. No key or codec payload
 * validation is implied. The backend must validate them when opening.
 */
struct IndexHeader {
    InvertedIndexInfo index;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    std::optional<uint64_t> position_bytes;
    uint64_t backend_metadata_bytes;
};

inline constexpr size_t kIndexHeaderPrefixBytes = 16;
inline constexpr size_t kMaxIndexHeaderBytes = 849;

/** @brief Recognize the envelope magic without reading past a borrowed prefix. */
bool
IsIndexHeader(std::span<const uint8_t> prefix) noexcept;

/** @brief Validate version/length from at least 16 bytes; no allocation or I/O.
 * The returned length is bounded by kMaxIndexHeaderBytes. Full header contents
 * and checksum must still be checked by DecodeIndexHeader.
 */
size_t
IndexHeaderSize(std::span<const uint8_t> prefix);

/** @brief Encode a version-1 header with CRC-32C; append backend metadata after it.
 * IDs are opaque nonempty strings of at most 255 bytes; versions are positive.
 * Borrows the value for this call and returns owned bytes. Does not publish files.
 */
std::vector<uint8_t>
EncodeIndexHeader(const IndexHeader& header);

/** @brief Decode exactly one complete header and verify its CRC-32C.
 * Returns owned fields; borrows bytes only during the call. Component extents,
 * backend metadata and the host's whole-entry checksum are not validated here.
 */
IndexHeader
DecodeIndexHeader(std::span<const uint8_t> bytes);
}  // namespace avocet::extension
