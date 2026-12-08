// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "base/loading_memory.h"
#include "cachinglayer/Manager.h"
#include "folly/ScopeGuard.h"

namespace avocet::detail {
LoadingMemoryResource::LoadingMemoryResource()
    : manager_(milvus::cachinglayer::Manager::GetInstance()),
      upstream_(std::pmr::get_default_resource()) {
}

void*
LoadingMemoryResource::do_allocate(size_t bytes, size_t alignment) {
    if (bytes > static_cast<size_t>(INT64_MAX))
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet open scratch exceeds resource limits");

    const milvus::cachinglayer::ResourceUsage usage{static_cast<int64_t>(bytes),
                                                    0};
    if (!manager_.ReserveLoadingResourceWithTimeout(
            usage, std::chrono::milliseconds(0)))
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet open scratch exceeds available memory");

    auto refund =
        folly::makeGuard([&] { manager_.ReleaseLoadingResource(usage); });
    auto* p = upstream_->allocate(bytes, alignment);
    refund.dismiss();
    return p;
}

void
LoadingMemoryResource::do_deallocate(void* p, size_t bytes, size_t alignment) {
    upstream_->deallocate(p, bytes, alignment);
    manager_.ReleaseLoadingResource({static_cast<int64_t>(bytes), 0});
}

bool
LoadingMemoryResource::do_is_equal(
    const std::pmr::memory_resource& other) const noexcept {
    return this == &other;
}
}  // namespace avocet::detail
