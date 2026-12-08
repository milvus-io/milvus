// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/builtin_backend.h"
#include "engine/resident_numeric_index.h"
#include "engine/resident_byte_index.h"
#include "engine/resident_sorted_index.h"
#include "engine/resident_inline_index.h"

namespace avocet::detail {
// Keep pinned reader definitions separate from other reader policies.
template <>
struct BuiltinReaders<ReadPolicy::Pinned> {
    using ResidentNumericIndex = detail::ResidentNumericIndex;
    using ResidentByteIndex = detail::ResidentByteIndex;
    using ResidentSortedIndex = detail::ResidentSortedIndex;
    using ResidentInlineIndex = detail::ResidentInlineIndex;
};
}  // namespace avocet::detail
