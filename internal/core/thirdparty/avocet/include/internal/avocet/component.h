// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <type_traits>

namespace milvus {
class InputStream;
class OutputStream;
}  // namespace milvus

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

/** @brief Write one component. Do not close or retain the borrowed stream. */
using ComponentProducer = std::function<void(milvus::OutputStream&)>;

/** @brief Select the output for a family-specific kind. Invoke the producer
 * exactly once, synchronously, without retaining it.
 */
template <typename Kind>
    requires std::is_enum_v<Kind>
using ComponentSink = std::function<void(Kind, const ComponentProducer&)>;

}  // namespace avocet::internal
