// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <type_traits>

#include "avocet/storage/file_range.h"

namespace milvus {
class OutputStream;
}  // namespace milvus

namespace avocet::internal {

/** @brief One complete plaintext component and its expected CRC32C. */
struct ComponentSource {
    storage::FileRange range;
    uint32_t crc32c = 0;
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
