// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include "folly/coro/Task.h"

namespace milvus {
class OutputStream;
class InputStream;
}  // namespace milvus

namespace avocet {
enum class CacheBacking { Memory, LocalFile };

/** @brief Host scheduling for a blocking local cache write.
 * Invoke the operation at most once, exactly once on success. If issued, wait for
 * it even on cancellation or error. It borrows its write buffer until completion.
 * It must not require a worker blocked in Open/Prepare/Execute. Empty means inline.
 */
using LocalFileIO =
    std::function<folly::coro::Task<void>(std::function<void()>)>;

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

/** @brief Borrow separate outputs for directory, dictionary, postings and positions.
 * Streams must target independent unpublished entries and remain alive until
 * WriteComponents returns. Avocet appends bytes; the host owns stream creation,
 * entry names, container offsets/lengths, integrity metadata, close and publication.
 * Component-internal references remain relative to their component, independent
 * of container placement. On failure discard all outputs
 * and retry with fresh streams. No Milvus path or container type crosses this API.
 */
struct ComponentSink {
    // Engine-internal dictionary metadata, not the host container entry directory.
    milvus::OutputStream& index_directory;
    milvus::OutputStream& dictionary;
    milvus::OutputStream& postings;

    // Required exactly when the built dictionary has positions, even if empty.
    milvus::OutputStream* positions = nullptr;
};

/** @brief Own a stream and identify one immutable plaintext component range.
 * The host supplies the component's CRC-32C from its container metadata. Offsets
 * are host-resolved and relative to this stream, including when several entries
 * share a stream; encrypted containers must expose plaintext ranges here.
 * The stream must support concurrent ReadAt (metadata) and ReadAtAsync (cache
 * loads), and outlive any in-flight reads. Async support must be explicit; a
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

}  // namespace avocet
