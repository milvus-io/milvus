// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Standalone only: replacing operator new in index_tests would affect other tests.
#include <nlohmann/json.hpp>
#include "storage/JsonStorage.h"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <new>
#include <string>

namespace {
struct Counters {
    size_t live = 0, peak = 0, calls = 0;
    bool enabled = false;
    bool reject = false;
} counters;

struct alignas(std::max_align_t) Allocation {
    size_t bytes;
    bool tracked;
};
}  // namespace

// Count requested bytes through destruction, even after capture is disabled.
void*
operator new(std::size_t size) {
    if (counters.enabled && counters.reject)
        throw std::bad_alloc();
    if (size > SIZE_MAX - sizeof(Allocation))
        throw std::bad_alloc();

    auto* allocation =
        static_cast<Allocation*>(std::malloc(sizeof(Allocation) + size));
    if (!allocation)
        throw std::bad_alloc();

    allocation->bytes = size;
    allocation->tracked = counters.enabled;
    if (allocation->tracked) {
        counters.live += size;
        counters.peak = std::max(counters.peak, counters.live);
        ++counters.calls;
    }
    return allocation + 1;
}

void
operator delete(void* pointer) noexcept {
    if (!pointer)
        return;

    auto* allocation = static_cast<Allocation*>(pointer) - 1;
    if (allocation->tracked)
        counters.live -= allocation->bytes;
    std::free(allocation);
}

void*
operator new[](std::size_t size) {
    return ::operator new(size);
}

void
operator delete[](void* pointer) noexcept {
    ::operator delete(pointer);
}

void
operator delete(void* pointer, std::size_t) noexcept {
    ::operator delete(pointer);
}

void
operator delete[](void* pointer, std::size_t) noexcept {
    ::operator delete(pointer);
}

namespace {
using Json = nlohmann::json;

// The selected JSON types use ordinary new, not over-aligned allocations.
static_assert(alignof(Json) <= alignof(std::max_align_t));
static_assert(alignof(Json::object_t) <= alignof(std::max_align_t));
static_assert(alignof(Json::array_t) <= alignof(std::max_align_t));
static_assert(alignof(Json::string_t) <= alignof(std::max_align_t));

bool
CounterCheck() {
    counters.enabled = true;
    void* first = ::operator new(17);
    void* second = ::operator new(31);
    const bool correct =
        counters.live == 48 && counters.peak == 48 && counters.calls == 2 &&
        reinterpret_cast<uintptr_t>(first) % alignof(std::max_align_t) == 0;

    counters.enabled = false;
    ::operator delete(first);
    ::operator delete(second);
    return correct && counters.live == 0;
}

// Generate input before capture; raw input and probe bookkeeping are excluded.
std::string
Input(const std::string& shape) {
    if (shape == "string")
        return "{\"x\":\"" + std::string(262144, 'x') + "\"}";
    if (shape == "bad-string")
        return "{\"x\":\"" + std::string(262144, 'x');
    if (shape == "padding")
        return "{\"x\":0}" + std::string(262144, '\n');
    if (shape == "bad-padding")
        return "{\"x\":0" + std::string(262144, '\n');
    if (shape == "nested")
        return "{\"x\":" + std::string(1024, '[') + "0" +
               std::string(1024, ']') + "}";
    if (shape == "numbers") {
        std::string raw = "{\"x\":[0";
        for (size_t i = 1; i < 131072; ++i) raw += ",0";
        return raw + "]}";
    }

    std::string raw = "{";
    for (size_t i = 0; i < 32768; ++i) {
        if (i)
            raw += ',';
        raw += shape == "duplicate" ? "\"same\":0"
                                    : '"' + std::to_string(i) + "\":0";
    }
    return raw + '}';
}

bool
Matches(const Json& parsed, const std::string& shape, bool error) {
    if (shape.starts_with("bad-"))
        return error && parsed.is_null();
    if (error || !parsed.is_object())
        return false;
    if (shape == "objects")
        return parsed.size() == 32768 && parsed.at("32767") == 0;
    if (shape == "duplicate")
        return parsed.size() == 1 && parsed.at("same") == 0;

    const auto& value = parsed.at("x");
    if (shape == "string")
        return value.get_ref<const std::string&>().size() == 262144;
    if (shape == "numbers")
        return value.size() == 131072 && value.front() == 0 &&
               value.back() == 0;
    if (shape == "padding")
        return value == 0;

    const Json* node = &value;
    for (size_t i = 0; i < 1024; ++i) {
        if (!node->is_array() || node->size() != 1)
            return false;
        node = &node->front();
    }
    return *node == 0;
}
}  // namespace

int
main(int argc, char** argv) {
    const bool reserved_cleanup =
        argc == 2 && std::string_view(argv[1]) == "--reserved-cleanup";
    if (argc != 1 && !reserved_cleanup)
        return 3;
    if (!CounterCheck())
        return 1;

    std::cout << "nlohmann=" << NLOHMANN_JSON_VERSION_MAJOR << '.'
              << NLOHMANN_JSON_VERSION_MINOR << '.'
              << NLOHMANN_JSON_VERSION_PATCH << '\n';
    for (const std::string shape : {"string",
                                    "numbers",
                                    "objects",
                                    "nested",
                                    "duplicate",
                                    "bad-string",
                                    "padding",
                                    "bad-padding"}) {
        const auto raw = Input(shape);

        // These fixed fixtures need two levels, except the 1024 nested arrays.
        std::vector<Json*> cleanup(
            reserved_cleanup ? (shape == "nested" ? 1025 : 2) : 0);
        counters = {};
        counters.enabled = true;
        Json parsed;
        bool error = false;
        try {
            parsed = Json::parse(raw);
        } catch (const Json::exception&) {
            error = true;
        }

        counters.enabled = false;
        const auto retained = counters.live;
        const auto parse_peak = counters.peak;
        const auto parse_calls = counters.calls;
        const bool valid = Matches(parsed, shape, error);

        counters.peak = counters.live;
        counters.calls = 0;
        counters.enabled = true;
        counters.reject = reserved_cleanup;
        if (reserved_cleanup)
            milvus::storage::detail::ClearParsedJson(parsed, cleanup);
        else
            parsed = Json();

        counters.enabled = false;
        if (!valid || counters.live || parse_peak < retained ||
            (reserved_cleanup && counters.calls))
            return 2;

        std::cout << shape << " raw=" << raw.size() << " retained=" << retained
                  << " parse_peak=" << parse_peak
                  << " parse_calls=" << parse_calls
                  << " cleanup_peak=" << counters.peak
                  << " cleanup_calls=" << counters.calls << " error=" << error
                  << '\n';
    }
}
