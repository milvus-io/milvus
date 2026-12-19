// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>

#include "avocet/component.h"

namespace milvus {
class InputStream;
}  // namespace milvus

namespace avocet::inverted {

enum class ComponentKind {
    IndexDirectory,
    Dictionary,
    Postings,
    Positions,
    Validity
};
using avocet::ComponentProducer;
using avocet::ComponentWriter;

// The ordinal is local to the inverted family. Only names cross the writer API.
inline constexpr std::array<std::string_view, 5> kComponentNames{
    "index_directory", "dictionary", "postings", "positions", "validity"};

/** @brief Own a stream and identify one immutable plaintext component range.
 * The host supplies the component's CRC-32C from its container metadata. Offsets
 * are host-resolved and relative to this stream, including when several entries
 * share a stream; encrypted containers must expose plaintext ranges here.
 * The stream must support concurrent ReadAt (metadata) and ReadAtAsync (component
 * reads), and outlive any in-flight reads. Async support must be explicit; a
 * missing implementation fails with Unsupported instead of falling back to ReadAt.
 */
struct EntrySource {
    std::shared_ptr<milvus::InputStream> input;
    uint64_t offset;
    uint64_t length;
    uint32_t crc32c;
};

/** @brief All entries of one immutable inverted index. Entries may share a stream. */
struct IndexSource {
    EntrySource index_directory;
    EntrySource dictionary;
    EntrySource postings;

    // Required exactly when the directory declares positions, even if empty.
    std::optional<EntrySource> positions;
    // Host-owned container metadata identifies this optional facade component.
    std::optional<EntrySource> validity = std::nullopt;
};

}  // namespace avocet::inverted
