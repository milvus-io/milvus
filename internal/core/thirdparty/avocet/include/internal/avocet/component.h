// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <string>

namespace milvus {
class InputStream;
}

namespace avocet::internal {

/** @brief Immutable plaintext range supplied to a backend by the file reader.
 * The stream owns its backing storage. CRC32C covers exactly this range.
 */
struct FileRange {
    std::shared_ptr<milvus::InputStream> input;
    uint64_t offset;
    uint64_t length;
    uint32_t crc32c;
};

/** @brief Owned component format identifier. Versions start at one. */
struct ComponentFormat {
    std::string id;
    uint32_t version = 0;

    bool
    Valid() const noexcept {
        return !id.empty() && version != 0;
    }

    bool
    operator==(const ComponentFormat&) const = default;
};

}  // namespace avocet::internal
