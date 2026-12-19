// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace avocet::inverted {

/** @brief Owned component wire-format identity; versions start at one. */
struct ComponentFormat {
    std::string id;
    uint32_t version = 0;

    bool
    operator==(const ComponentFormat&) const = default;
};

struct InvertedIndexInfo {
    uint64_t row_count;
    ComponentFormat dictionary_format;
    ComponentFormat posting_format;
    // Absence means no positions, including for empty indexes.
    std::optional<ComponentFormat> position_format;
    // Zero identifies the legacy directory; positive versions use an envelope.
    uint32_t envelope_version = 0;
};

}  // namespace avocet::inverted
