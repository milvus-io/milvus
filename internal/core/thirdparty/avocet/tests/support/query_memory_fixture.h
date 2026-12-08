// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <memory_resource>
#include <stdexcept>
#include "common/OpContext.h"

namespace avocet::test {
class Trace final : public std::pmr::memory_resource {
 public:
    size_t used = 0, peak = 0, calls = 0, fail_at = SIZE_MAX,
           cancel_at = SIZE_MAX;
    folly::CancellationSource* cancel = nullptr;

    void
    Reset() {
        peak = used;
        calls = 0;
        fail_at = cancel_at = SIZE_MAX;
        cancel = nullptr;
    }

    void*
    do_allocate(size_t bytes, size_t alignment) override {
        const auto index = calls++;
        if (index == fail_at)
            throw std::bad_alloc();

        auto* out = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        used += bytes;
        peak = std::max(peak, used);
        if (index == cancel_at)
            cancel->requestCancellation();
        return out;
    }

    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        used -= bytes;
        std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
    }

    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

struct DefaultResource {
    explicit DefaultResource(std::pmr::memory_resource* resource)
        : previous(std::pmr::set_default_resource(resource)) {
    }

    ~DefaultResource() {
        std::pmr::set_default_resource(previous);
    }

    std::pmr::memory_resource* previous;
};

template <class Action>
size_t
MeasurePeak(Action action) {
    Trace trace;
    DefaultResource scoped(&trace);

    action();
    if (trace.used)
        throw std::runtime_error("measured query retained memory");
    return trace.peak;
}
}  // namespace avocet::test
