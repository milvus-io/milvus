// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>

#include "avocet/component.h"

namespace avocet::inverted {

// Ordinals are persisted in the file footer as one-based component IDs.
enum class ComponentKind : uint8_t {
    IndexDirectory = 0,
    Dictionary = 1,
    Postings = 2,
    Positions = 3,
    Validity = 4
};

using ComponentWriter = internal::ComponentWriter<ComponentKind>;

}  // namespace avocet::inverted
