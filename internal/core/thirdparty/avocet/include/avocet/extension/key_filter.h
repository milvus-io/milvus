// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <functional>
#include <string_view>
#include <folly/Function.h>

namespace avocet::extension {
/** @brief A key decision, optionally excluding every extension of its first N bytes.
 * A positive count requires !matched and must not exceed the examined key's size.
 * For a rejection, zero excludes only this key. Boolean predicates provide no skip hint.
 */
struct KeyFilterResult {
    bool matched;
    size_t rejected_prefix_bytes;

    KeyFilterResult(bool matches, size_t rejected_bytes = 0) noexcept
        : matched(matches), rejected_prefix_bytes(rejected_bytes) {
    }
};

using KeyFilter = std::function<KeyFilterResult(std::string_view)>;

// Borrowed for one Next call. False excludes every extension, including partial UTF-8 scalars.
using PrefixFilter = folly::FunctionRef<bool(std::string_view)>;
}  // namespace avocet::extension
