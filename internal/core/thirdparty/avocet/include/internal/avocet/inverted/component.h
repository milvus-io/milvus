// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <optional>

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

using ComponentSink = internal::ComponentSink<ComponentKind>;

/** @brief Component sources selected by the inverted file reader. */
struct Components {
    internal::ComponentSource index_directory;
    internal::ComponentSource dictionary;
    internal::ComponentSource postings;

    // Required exactly when the directory declares positions, even if empty.
    std::optional<internal::ComponentSource> positions;
    // The inverted family handles validity before backend dispatch.
    std::optional<internal::ComponentSource> validity = std::nullopt;
};

struct IndexInfo {
    uint64_t row_count;
    internal::ComponentFormat dictionary_format;
    internal::ComponentFormat posting_format;
    // Absence means no positions, including for empty indexes.
    std::optional<internal::ComponentFormat> position_format;
    // Zero indicates a built-in directory. Envelopes have positive versions.
    uint32_t envelope_version = 0;

    bool
    Valid() const noexcept {
        return row_count <= (uint64_t{1} << 32) && dictionary_format.Valid() &&
               posting_format.Valid() &&
               (!position_format || position_format->Valid());
    }
};

/** @brief Facts about the serialized components, in plaintext bytes.
 * An absent position format requires zero position bytes. The inverted
 * family accounts for the validity bitmap separately.
 */
struct ComponentStats {
    IndexInfo info;
    uint64_t directory_bytes;
    uint64_t dictionary_bytes;
    uint64_t posting_bytes;
    uint64_t position_bytes = 0;

    bool
    Valid() const noexcept {
        return info.Valid() && directory_bytes &&
               directory_bytes <= INT64_MAX && dictionary_bytes <= INT64_MAX &&
               posting_bytes <= INT64_MAX && position_bytes <= INT64_MAX &&
               (info.position_format || position_bytes == 0);
    }
};

}  // namespace avocet::inverted
