// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/components.h"
#include "cachinglayer/Manager.h"

namespace avocet::test {
// Measure available cache budget without guessing the owner's metadata layout.
inline int64_t
CacheHeadroom(CacheBacking backing, int64_t capacity) {
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    int64_t low = 0, high = capacity;
    while (low < high) {
        const auto mid = low + (high - low + 1) / 2;
        const milvus::cachinglayer::ResourceUsage usage{
            backing == CacheBacking::Memory ? mid : 0,
            backing == CacheBacking::LocalFile ? mid : 0};
        if (manager.ReserveLoadingResourceWithTimeout(
                usage, std::chrono::milliseconds(0))) {
            manager.ReleaseLoadingResource(usage);
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    return low;
}

}  // namespace avocet::test
