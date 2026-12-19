// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/status.h"
#include "folly/Expected.h"
#include "folly/Unit.h"

namespace avocet {

/** @brief A successful value or an owned status. Check before accessing either.
 * Folly represents successful void operations with its empty Unit type.
 */
template <typename T>
using Result = folly::Expected<folly::lift_unit_t<T>, Status>;

}  // namespace avocet
