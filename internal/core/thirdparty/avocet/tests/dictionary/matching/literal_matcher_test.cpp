// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/matching/literal_matcher.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <array>
#include <iostream>
#include <new>
#include <memory_resource>
#include <string>

namespace {
bool deny_allocations = false;
size_t fail_size = 0;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (deny_allocations ||
        (fail_size && size == fail_size && !cancel_on_allocation)) {
        deny_allocations = false;
        fail_size = 0;
        throw std::bad_alloc();
    }
    auto* result = __real__Znwm(size);
    if (fail_size && size == fail_size && cancel_on_allocation) {
        fail_size = 0;
        cancel_on_allocation->requestCancellation();
    }
    return result;
}

namespace {
class FaultMemoryResource final : public std::pmr::memory_resource {
 public:
    void*
    do_allocate(size_t size, size_t alignment) override {
        if (deny_allocations ||
            (fail_size && size == fail_size && !cancel_on_allocation)) {
            deny_allocations = false;
            fail_size = 0;
            throw std::bad_alloc();
        }
        auto* result =
            std::pmr::new_delete_resource()->allocate(size, alignment);
        if (fail_size && size == fail_size && cancel_on_allocation) {
            fail_size = 0;
            cancel_on_allocation->requestCancellation();
        }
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

struct DefaultMemoryResource {
    FaultMemoryResource resource;
    std::pmr::memory_resource* previous =
        std::pmr::set_default_resource(&resource);

    ~DefaultMemoryResource() {
        std::pmr::set_default_resource(previous);
    }
};

using namespace avocet;
using avocet::detail::LiteralMatcher;
static_assert(!std::is_copy_constructible_v<LiteralMatcher>);
static_assert(std::is_nothrow_move_constructible_v<LiteralMatcher>);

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
Exhaustive() {
    std::vector<std::string> values{std::string{}};
    size_t begin = 0, end = 1;
    for (size_t length = 1; length <= 5; ++length) {
        for (size_t i = begin; i < end; ++i)
            for (char byte : std::array<char, 3>{0, 'a', char(0xff)})
                values.push_back(values[i] + byte);
        begin = end;
        end = values.size();
    }

    for (const auto& literal : values) {
        if (literal.size() > 4)
            continue;
        for (auto kind : {PatternKind::Suffix, PatternKind::Contains}) {
            LiteralMatcher original({kind, literal}, nullptr);
            deny_allocations = true;
            const LiteralMatcher matcher(std::move(original));
            deny_allocations = false;
            for (const auto& key : values) {
                const bool expected =
                    kind == PatternKind::Suffix
                        ? key.ends_with(literal)
                        : key.find(literal) != std::string::npos;
                deny_allocations = true;
                const bool match = matcher.Matches(key);
                deny_allocations = false;
                if (match != expected)
                    return false;
            }
        }
    }
    return true;
}

bool
LongAndFailures() {
    const std::string needle = std::string(262144, 'a') + 'b';
    std::string key(4 * 1024 * 1024, 'a');
    fail_size = needle.size() * sizeof(size_t);
    bool failed = false;
    try {
        LiteralMatcher matcher({PatternKind::Contains, needle}, nullptr);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_size = 0;
    if (!failed)
        return false;

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    cancel_on_allocation = &source;
    fail_size = needle.size() * sizeof(size_t);
    const bool cancelled = Fails(
        [&] {
            LiteralMatcher matcher({PatternKind::Contains, needle}, &context);
        },
        milvus::FollyCancel);
    cancel_on_allocation = nullptr;
    fail_size = 0;
    if (!cancelled)
        return false;

    const LiteralMatcher matcher({PatternKind::Contains, needle}, nullptr);
    if (matcher.Matches(key))
        return false;

    key += 'b';
    if (!matcher.Matches(key))
        return false;

    key += 'a';
    if (!matcher.Matches(key))
        return false;

    folly::CancellationSource scanning;
    milvus::OpContext scan_context(scanning.getToken());
    const LiteralMatcher stoppable({PatternKind::Contains, needle},
                                   &scan_context);
    scanning.requestCancellation();
    if (!Fails([&] { (void)stoppable.Matches(key); }, milvus::FollyCancel))
        return false;

    return Fails(
        [] {
            LiteralMatcher invalid({PatternKind::Prefix, "a"}, nullptr);
        },
        milvus::UnexpectedError);
}
}  // namespace

TEST(AvocetLiteralMatcher, Contracts) {
    DefaultMemoryResource resource;
    try {
        if (!Exhaustive() || !LongAndFailures())
            throw std::runtime_error("literal matcher contract failed");
    } catch (const std::exception& error) {
        deny_allocations = false;
        std::cerr << error.what() << '\n';
        FAIL() << "contract check failed";
    }
}
