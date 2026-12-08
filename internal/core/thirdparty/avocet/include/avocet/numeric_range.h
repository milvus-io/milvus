// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <variant>
#include "avocet/range.h"

namespace avocet {
using NumericValue = std::variant<int64_t, uint64_t, double>;

/** @brief Compare numeric values exactly, retaining each bound's original type.
 * Missing bounds cover the numeric domain. NaN keys never match, and a NaN
 * bound matches nothing. Signed zeros are equal. This is not JSON's compatibility comparison after conversion to double.
 */
using NumericRange = Range<NumericValue>;
}  // namespace avocet
