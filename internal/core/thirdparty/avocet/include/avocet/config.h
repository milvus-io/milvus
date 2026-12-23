// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

#include "avocet/result.h"
#include "cachinglayer/LoadingOverhead.h"

namespace folly {
class Executor;
}

namespace avocet {

// Each consumer owns its option keys and validation.
// Do not put credentials or resource owners in this map.
using Properties = std::unordered_map<std::string, std::string>;

/** @brief Inverted index requirements and host execution resources.
 * A backend must honor the requested semantics or reject them. Dictionary
 * formats, block sizes, spill strategies, concurrency and backend-specific
 * budgets belong in options. The writer forwards them unchanged.
 */
struct InvertedBuildConfig {
    // The inverted family accepts 0 through 2^32 rows (uint32_t row IDs).
    uint64_t row_count;
    // Require token positions even for an empty index.
    bool with_positions = false;
    std::shared_ptr<folly::Executor> build_executor;
    // Retain top-level Arrow validity independently of indexed keys.
    bool store_validity = false;
    Properties options;
};

// Retain the original spelling for existing inverted index callers.
using BuildConfig = InvertedBuildConfig;

using LoadingResourceUsage = milvus::cachinglayer::LoadingResourceUsage;

enum class IndexFamily { Inverted };

/** @brief Identify the family from saved properties without opening a stream.
 * Only the family is checked. EstimateResources validates the remaining metadata.
 */
[[nodiscard]] Result<IndexFamily>
GetIndexFamily(const Properties& metadata) noexcept;

/** @brief Host resources and complete backend options, owned through async open.
 * Cache layout, batch sizes, directories and backend-specific budgets belong in
 * options. The executor must not depend on a blocked caller's worker to make
 * progress. A null executor means inline work.
 */
struct LoadConfig {
    std::shared_ptr<folly::Executor> read_executor;
    Properties options;
};

/** @brief Settings for one searcher. The scratch limit includes retained capacity.
 * Backends document the buffers charged to this budget. CreateSearcher rejects
 * a finite limit if the backend cannot enforce it. Zero forbids charged scratch.
 */
struct SearchConfig {
    size_t max_scratch_bytes = SIZE_MAX;
    // Backend-specific search options. The backend is fixed at open or build.
    Properties options;
};

}  // namespace avocet
