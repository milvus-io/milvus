// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <chrono>
#include <cstdint>

#include "cachinglayer/Manager.h"

namespace example {
// Process-wide milvus-common setup for a standalone executable.
// An embedded caller uses the host's existing cache configuration.
inline void
InitializeRuntime() {
    constexpr int64_t cap = 128 * 1024 * 1024;
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {cap, cap, cap, cap, cap, cap},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
}
}  // namespace example
