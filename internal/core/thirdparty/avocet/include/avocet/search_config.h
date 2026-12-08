// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>

#include "avocet/properties.h"

namespace avocet {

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
