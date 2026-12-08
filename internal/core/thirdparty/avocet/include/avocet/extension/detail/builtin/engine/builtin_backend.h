// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "avocet/extension/inverted_backend.h"

namespace avocet::detail {
// Each backend defines only its own reader types in its implementation unit.
template <ReadPolicy Mode>
struct BuiltinReaders;

// Construct a built-in composition without exposing its concrete implementation.
template <EngineKey Key, ReadPolicy Mode>
std::shared_ptr<const extension::InvertedBackend<Key>>
MakeBuiltinBackend();
}  // namespace avocet::detail
