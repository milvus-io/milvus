// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <optional>
#include "avocet/key.h"

namespace avocet {
template <typename Key>
struct RangeBound {
    KeyValue<Key> value;
    bool inclusive = true;
};

/** @brief Missing bounds are unbounded; reversed/open equal bounds in key order are empty.
 * Floating keys use term order, including NaN payloads; NumericRange instead
 * uses numeric comparison and excludes NaN keys. Matches indexed keys only. Empty/null documents do not become matches for an
 * unbounded range; validity and negation remain the host's responsibility.
 */
template <typename Key>
struct Range {
    std::optional<RangeBound<Key>> lower;
    std::optional<RangeBound<Key>> upper;
};
}  // namespace avocet
