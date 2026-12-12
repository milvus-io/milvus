// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

namespace milvus {

class OutputStream;
class InputStream;
}  // namespace milvus

namespace avocet::inverted {

enum class ComponentKind { IndexDirectory, Dictionary, Postings, Positions };
using ComponentProducer = std::function<void(milvus::OutputStream&)>;

/** @brief Host opens one entry and synchronously invokes its producer exactly once.
 * Neither the producer nor its borrowed output may be retained. Avocet writes
 * positions (when present), postings, dictionary, then index_directory, completing
 * each callback before starting the next. The host owns entry names, offsets,
 * lengths, integrity metadata, close and publication. On failure discard all
 * outputs; the build result remains reusable. No callback publishes the index.
 */
using ComponentWriter =
    std::function<void(ComponentKind, const ComponentProducer&)>;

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

struct ComponentSource {
    EntrySource index_directory;
    EntrySource dictionary;
    EntrySource postings;

    // Required exactly when the directory declares positions, even if empty.
    std::optional<EntrySource> positions;
};

}  // namespace avocet::inverted
