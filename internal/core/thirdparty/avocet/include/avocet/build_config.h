// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>

#include "avocet/properties.h"

namespace folly {
class Executor;
}

namespace avocet {

/** @brief Row domain, indexing requirements and host execution resources.
 * A backend must honor the requested semantics or reject them. Dictionary
 * formats, block sizes, spill strategies, concurrency and backend-specific
 * budgets belong in options, which the facade forwards unchanged.
 */
struct BuildConfig {
    uint64_t row_count;
    // Require token positions even for an empty index.
    bool with_positions = false;
    std::shared_ptr<folly::Executor> build_executor;
    // Retain top-level Arrow validity independently of indexed keys.
    bool store_validity = false;
    Properties options;
};

}  // namespace avocet
