// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>

namespace milvus::cachinglayer {
class Manager;
}

namespace avocet::detail {
/** @brief Own cache metadata charges until the associated allocations are freed.
 * Grow admits bytes before allocation; destruction refunds all successful growth.
 * The owner is stationary and must outlive the charged allocations.
 */
struct MetadataCharge {
    MetadataCharge();
    ~MetadataCharge();
    MetadataCharge(const MetadataCharge&) = delete;
    MetadataCharge&
    operator=(const MetadataCharge&) = delete;
    void
    Grow(uint64_t extra);
    milvus::cachinglayer::Manager& manager;
    uint64_t bytes = 0;
};
}  // namespace avocet::detail
