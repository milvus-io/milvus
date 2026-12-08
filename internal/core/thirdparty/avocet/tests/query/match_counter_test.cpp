// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "query/match_counter.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <array>
#include <cstring>
#include <iostream>
#include <limits>
#include <new>
#include <memory_resource>
#include <vector>

namespace {
size_t fail_size = 0;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

namespace {
class FaultMemoryResource final : public std::pmr::memory_resource {
 public:
    bool poison = false;

    void*
    do_allocate(size_t size, size_t alignment) override {
        if (fail_size && size == fail_size) {
            fail_size = 0;
            if (cancel_on_allocation)
                cancel_on_allocation->requestCancellation();
            else
                throw std::bad_alloc();
        }

        auto* result =
            std::pmr::new_delete_resource()->allocate(size, alignment);
        if (poison)
            std::memset(result, 0xff, size);
        return result;
    }

    void
    do_deallocate(void* p, size_t size, size_t alignment) override {
        std::pmr::new_delete_resource()->deallocate(p, size, alignment);
    }

    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

class DefaultMemoryResource {
 public:
    DefaultMemoryResource()
        : previous_(std::pmr::set_default_resource(&resource_)) {
    }

    ~DefaultMemoryResource() {
        std::pmr::set_default_resource(previous_);
    }

 private:
    FaultMemoryResource resource_;
    std::pmr::memory_resource* previous_;
};
}  // namespace

namespace {
using avocet::detail::MatchCounter;

template <class F>
bool
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

bool
Counts() {
    const auto max = std::numeric_limits<uint32_t>::max();
    for (uint32_t minimum : {2u, 3u, 255u, 256u, 257u, 65535u, 65536u, max}) {
        MatchCounter counts(137, minimum, nullptr);
        std::array<uint64_t, 137> totals{};
        for (uint32_t round = 0; round < 20; ++round)
            for (uint32_t doc = 0; doc < totals.size(); ++doc) {
                const uint32_t weight =
                    round == 19 ? max : (doc * 12347 + round * 123) % 10000;
                const auto before = totals[doc];
                totals[doc] += weight;
                if (counts.Add(doc, weight) !=
                    (before < minimum && totals[doc] >= minimum))
                    return false;
            }

        MatchCounter edges(3, minimum, nullptr);
        if (edges.Add(0, minimum - 1) || !edges.Add(0, 1) ||
            edges.Add(0, max) || !edges.Add(1, max) || edges.Add(1, 1) ||
            edges.Add(2, 0))
            return false;
    }
    return true;
}

// Compare mixed singleton/batch consumption with independent per-row totals.
bool
Batches() {
    constexpr uint32_t documents = 4099;
    FaultMemoryResource memory;
    memory.poison = true;
    for (uint32_t minimum : {2u, 3u, 255u, 256u, 65536u, UINT32_MAX}) {
        MatchCounter counts(documents, minimum, nullptr, &memory);
        std::vector<uint64_t> totals(documents);
        std::vector<uint64_t> bitmap((documents + 63) / 64);
        bitmap.back() = UINT64_MAX << (documents % 64);
        counts.Collect({}, 1, bitmap);
        for (uint32_t round = 0; round < 12; ++round) {
            const uint32_t weight = round == 11 ? UINT32_MAX : round % 3;
            std::vector<uint32_t> batch;
            for (uint32_t doc = round % 4; doc < documents;
                 doc += round % 5 + 1) {
                totals[doc] += weight;
                if (doc % 127 == 0) {
                    if (counts.Add(doc, weight))
                        bitmap[doc / 64] |= uint64_t{1} << (doc % 64);
                } else {
                    batch.push_back(doc);
                    if (batch.size() == 128) {
                        counts.Collect(batch, weight, bitmap);
                        batch.clear();
                    }
                }
            }

            counts.Collect(batch, weight, bitmap);
            for (uint32_t doc = 0; doc < documents; ++doc)
                if (bool((bitmap[doc / 64] >> (doc % 64)) & 1) !=
                    (totals[doc] >= minimum))
                    return false;
            if ((bitmap.back() >> (documents % 64)) !=
                (UINT64_MAX >> (documents % 64)))
                return false;
        }
    }
    return true;
}

bool
Failures() {
    if (!Fails(
            [&] { MatchCounter invalid((uint64_t{1} << 32) + 1, 2, nullptr); },
            milvus::UnexpectedError))
        return false;
    for (uint32_t minimum : {0u, 1u})
        if (!Fails([&] { MatchCounter invalid(0, minimum, nullptr); },
                   milvus::UnexpectedError))
            return false;

    for (uint32_t minimum : {2u, 256u, 65536u}) {
        const size_t width = minimum <= 255 ? 1 : minimum <= 65535 ? 2 : 4;
        const size_t allocation =
            minimum == 2 ? ((4099 + 63) / 64) * 16 : 4099 * width;
        fail_size = allocation;
        bool failed = false;
        try {
            MatchCounter counts(4099, minimum, nullptr);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_size = 0;
        if (!failed)
            return false;

        folly::CancellationSource cancelled;
        milvus::OpContext context(cancelled.getToken());
        cancel_on_allocation = &cancelled;
        fail_size = allocation;
        const bool was_cancelled =
            Fails([&] { MatchCounter counts(4099, minimum, &context); },
                  milvus::FollyCancel);
        fail_size = 0;
        cancel_on_allocation = nullptr;
        if (!was_cancelled ||
            !Fails([&] { MatchCounter counts(0, minimum, &context); },
                   milvus::FollyCancel))
            return false;

        MatchCounter recovered(4099, minimum, nullptr);
        if (!recovered.Add(4098, minimum))
            return false;
    }
    return true;
}
}  // namespace

TEST(AvocetMatchCounter, Contracts) {
    DefaultMemoryResource resource;
    if (!Counts() || !Failures())
        throw std::runtime_error("MatchCounter contract failed");
    if (!Batches())
        throw std::runtime_error("MatchCounter batch differs from row totals");
}
