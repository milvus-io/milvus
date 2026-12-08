// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <memory_resource>

namespace milvus::cachinglayer {
class Manager;
}

namespace avocet::detail {
/** @brief Open-time scratch charged to common's shared loading budget.
 * Borrow the current default PMR resource; it and this resource must outlive
 * every allocation. Deallocation refunds requested bytes, not allocator overhead.
 */
class LoadingMemoryResource final : public std::pmr::memory_resource {
 public:
    LoadingMemoryResource();
    LoadingMemoryResource(const LoadingMemoryResource&) = delete;
    LoadingMemoryResource&
    operator=(const LoadingMemoryResource&) = delete;

 private:
    void*
    do_allocate(size_t bytes, size_t alignment) override;
    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override;
    bool
    do_is_equal(const std::pmr::memory_resource& other) const noexcept override;
    milvus::cachinglayer::Manager& manager_;
    std::pmr::memory_resource* const upstream_;
};
}  // namespace avocet::detail
