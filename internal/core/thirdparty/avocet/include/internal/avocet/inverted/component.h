// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <memory>

#include "avocet/index_file.h"

namespace avocet::inverted {

/** @brief Immutable plaintext range supplied to a backend by the file reader.
 * The stream owns its backing storage. CRC32C covers exactly this range.
 */
struct FileRange {
    std::shared_ptr<milvus::InputStream> input;
    uint64_t offset;
    uint64_t length;
    uint32_t crc32c;
};

// Ordinals are persisted in the file footer as one-based component IDs.
enum class ComponentKind : uint8_t {
    IndexDirectory = 0,
    Dictionary = 1,
    Postings = 2,
    Positions = 3,
    Validity = 4
};

/** @brief Backend hook for emitting one component into the index file.
 * The encoder calls the producer synchronously once with a component-relative
 * stream. The backend must not close or retain the stream.
 */
using ComponentProducer = std::function<void(milvus::OutputStream&)>;
using ComponentWriter =
    std::function<void(ComponentKind, const ComponentProducer&)>;

}  // namespace avocet::inverted
