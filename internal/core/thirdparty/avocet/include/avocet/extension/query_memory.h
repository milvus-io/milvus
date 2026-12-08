// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <memory_resource>
#include "common/EasyAssert.h"

namespace avocet::detail {
/** @brief View-owned heap budget; serialize allocations and outlive all users.
 * Charges actual requested bytes, including old/new buffers during growth. The
 * upstream is borrowed and must outlive this resource. Does not account allocator
 * metadata, caller-owned output or shared cache storage.
 */
class QueryMemoryResource final : public std::pmr::memory_resource {
 public:
    explicit QueryMemoryResource(
        size_t limit,
        std::pmr::memory_resource* upstream = std::pmr::get_default_resource())
        : limit_(limit), upstream_(upstream) {
    }

    QueryMemoryResource(const QueryMemoryResource&) = delete;
    QueryMemoryResource&
    operator=(const QueryMemoryResource&) = delete;

    size_t
    Used() const noexcept {
        return used_;
    }

 private:
    void*
    do_allocate(size_t bytes, size_t alignment) override {
        if (bytes > limit_ - used_)
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet query scratch exceeds its byte limit");

        void* result;
        try {
            result = upstream_->allocate(bytes, alignment);
        } catch (const std::bad_alloc&) {
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet query scratch allocation failed");
        }

        // Charge only successful allocations so an upstream failure leaves the budget intact.
        used_ += bytes;
        return result;
    }

    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        upstream_->deallocate(p, bytes, alignment);
        used_ -= bytes;
    }

    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }

    const size_t limit_;
    std::pmr::memory_resource* const upstream_;
    size_t used_ = 0;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::QueryMemoryResource;
}  // namespace avocet::extension
