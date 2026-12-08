// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "avocet/key.h"
#include "avocet/properties.h"

namespace folly {

class Executor;
}

namespace avocet::inverted {
template <typename Key>
concept InvertedKey = NumericKey<Key> || ByteStringKey<Key>;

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

/** @brief Host resources and complete backend options, owned through async open.
 * Cache layout, batch sizes, directories and backend-specific budgets belong in
 * options. The executor must not depend on a blocked caller's worker to make
 * progress. A null executor means inline work.
 */
struct LoadConfig {
    std::shared_ptr<folly::Executor> read_executor;
    Properties options;
};

/** @brief Limit in bytes for query scratch charged to one View.
 * The backend documents which buffers count toward this limit. Retained scratch
 * capacity remains charged until released. This limit covers scratch only.
 * SIZE_MAX means unlimited. Zero allows no charged scratch allocations.
 * CreateView rejects a finite limit the backend cannot enforce.
 */
struct QueryConfig {
    size_t max_scratch_bytes = SIZE_MAX;
};

/** @brief Row domain, positions and host execution resources.
 * A backend must honor the requested semantics or reject them. Dictionary
 * formats, block sizes, spill strategies, concurrency and backend-specific
 * budgets belong in build_options, which the facade forwards unchanged.
 */
struct BuildSpec {
    uint64_t row_count;
    // Utf8 only, including empty indexes.
    bool with_positions = false;
    std::shared_ptr<folly::Executor> build_executor;
};

}  // namespace avocet::inverted
