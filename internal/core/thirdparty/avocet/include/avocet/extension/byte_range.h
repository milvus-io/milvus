// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>

namespace avocet::extension {
/** @brief Byte extent relative to the component or group specified by its owner. */
struct ByteRange {
    uint64_t offset;
    uint64_t length;
};
}  // namespace avocet::extension
