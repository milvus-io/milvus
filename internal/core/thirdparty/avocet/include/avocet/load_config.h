// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>

#include "avocet/properties.h"

namespace folly {
class Executor;
}

namespace avocet {

/** @brief Host resources and complete backend options, owned through async open.
 * Cache layout, batch sizes, directories and backend-specific budgets belong in
 * options. The executor must not depend on a blocked caller's worker to make
 * progress. A null executor means inline work.
 */
struct LoadConfig {
    std::shared_ptr<folly::Executor> read_executor;
    Properties options;
};

}  // namespace avocet
