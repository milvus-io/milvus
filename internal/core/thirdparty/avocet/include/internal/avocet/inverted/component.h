// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>

#include "avocet/component.h"
#include "avocet/index_file.h"

namespace avocet::inverted {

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
