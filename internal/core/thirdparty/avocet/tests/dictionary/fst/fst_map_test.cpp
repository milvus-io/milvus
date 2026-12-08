// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "avocet/extension/fst_builder.h"

#include "dictionary/fst/fst_map.h"
#include "base/context.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <random>
#include <stdexcept>
#include <sys/mman.h>
#include <unistd.h>
#include <cstring>

namespace {
thread_local size_t allocations = 0, fail_at = 0;
thread_local folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (++allocations == fail_at)
        throw std::bad_alloc();
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using Model = std::map<std::string, uint64_t>;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong FST error category");
        return;
    }
    throw std::runtime_error("expected FST failure");
}

// Compare every value and absent probes with an independently ordered map.
void
Check(const Model& model) {
    std::vector<FstMapEntry> entries;
    for (const auto& [key, value] : model) entries.push_back({key, value});

    const auto bytes = BuildFstMap(entries);

    QueryMemoryResource memory(16 * 1024 * 1024);
    const FstMapView view(bytes, nullptr, &memory);
    Require(memory.Used() == 0, "FST view retained open scratch");
    Require(view.TermCount() == model.size(), "FST term count differs");

    for (const auto& [key, value] : model) {
        const auto before = allocations;
        Require(view.Find(key) == value, "FST lookup lost a key/output");
        Require(allocations == before, "FST exact lookup allocated");
        const auto probe = key + "absent";
        const auto expected = model.find(probe);
        Require(view.Find(probe) == (expected == model.end()
                                         ? std::nullopt
                                         : std::optional(expected->second)),
                "FST absent probe differs");
    }

    if (!model.contains(""))
        Require(!view.Find(""), "empty key falsely present");

    {
        auto cursor = view.Select({}, nullptr, &memory);
        for (const auto& [key, value] : model) {
            const auto actual = cursor.Next();
            Require(actual && actual->key == key && actual->value == value,
                    "FST ordered cursor differs");
        }
        Require(!cursor.Next() && !cursor.Next(),
                "FST cursor restarted after EOF");
    }
    Require(memory.Used() == 0, "FST cursor leaked scratch");

    size_t probe_count = 0;
    for (const auto& [key, value] : model) {
        if (++probe_count > 50)
            break;
        for (const auto& probe :
             {key, key + "\x01", key.substr(0, key.size() / 2)}) {
            auto cursor = view.Select(probe, nullptr, &memory);
            const auto expected = model.lower_bound(probe);
            const auto found = cursor.Next();
            Require(found.has_value() == (expected != model.end()),
                    "FST lower-bound presence differs");
            if (found)
                Require(found->key == expected->first &&
                            found->value == expected->second,
                        "FST lower-bound value differs");
        }
    }
}

// Cover node fanout boundaries, shared tails, zero/max outputs and binary ordering.
void
RoundTrip() {
    Check({});
    Check({{"", 0}});
    Check({{"", UINT64_MAX}});
    Check({{"a", 0},
           {"ab", 7},
           {"abc", UINT64_MAX},
           {"abd", 256},
           {"b", 1},
           {"bb", 3}});

    for (const size_t count : {1, 2, 31, 32, 33, 63, 64, 255, 256}) {
        Model model;
        for (size_t i = 0; i < count; ++i) {
            const std::string key(1, static_cast<char>(i));
            model.emplace(key, i);
            model.emplace(key + "same-tail", UINT64_MAX - i);
        }
        Check(model);
    }

    std::mt19937_64 random(53526);
    Model model;
    for (size_t i = 0; i < 6000; ++i) {
        std::string key(random() % 70, '\0');
        for (auto& byte : key) byte = static_cast<char>(random());
        model[key] = random();
    }

    Check(model);
    Check({{std::string(131073, 'x'), 123},
           {std::string(131073, 'x') + "y", 456}});
}

// Construction contract violations must keep internal error categories.
void
InvalidInput() {
    const std::array<FstMapEntry, 2> duplicate{{{"a", 1}, {"a", 2}}};
    const std::array<FstMapEntry, 2> unsorted{{{"b", 1}, {"a", 2}}};

    Fails([&] { BuildFstMap(duplicate); }, milvus::UnexpectedError);
    Fails([&] { BuildFstMap(unsorted); }, milvus::UnexpectedError);
}

// Generated by Rust fst =0.4.7 MapBuilder, not this C++ writer. Verify both
// decoding and byte-for-byte output; pairs exercise a final root and uint64 max.
void
RustFixture() {
    const std::vector<uint8_t> bytes{
        3,   0,  0,  0, 0,  0, 0, 0,   0,   0,   0,   0,   0,   0,   0,   0, 0,
        0,   0,  0,  0, 0,  0, 0, 255, 254, 255, 255, 255, 255, 255, 255, 0, 0,
        100, 99, 24, 2, 0,  0, 0, 1,   1,   98,  18,  65,  4,   0,   0,   0, 17,
        65,  99, 1,  3, 0,  0, 1, 7,   255, 98,  97,  17,  67,  7,   0,   0, 0,
        0,   0,  0,  0, 63, 0, 0, 0,   0,   0,   0,   0,   67,  221, 146, 22};
    const Model model{{"", 99},
                      {"a", 0},
                      {"abc", UINT64_MAX},
                      {"abd", 256},
                      {"b", 7},
                      {std::string("b\0", 2), 3},
                      {std::string(1, '\xff'), 1}};

    std::vector<FstMapEntry> entries;
    for (const auto& [key, value] : model) entries.push_back({key, value});

    Require(BuildFstMap(entries) == bytes,
            "C++ bytes differ from Rust fst 0.4.7 fixture");

    const FstMapView view(bytes);
    auto cursor = view.Select();

    for (const auto& [key, value] : model) {
        Require(view.Find(key) == value, "Rust fixture lookup differs");
        const auto actual = cursor.Next();
        Require(actual && actual->key == key && actual->value == value,
                "Rust fixture traversal differs");
    }
    Require(!cursor.Next(), "Rust fixture cursor has extra keys");
}

// Independent polynomial CRC lets mutations reach structural validation instead
// of failing only the checksum. This is deliberately not the production helper.
void
RepairChecksum(std::vector<uint8_t>& bytes) {
    uint32_t crc = UINT32_MAX;
    for (size_t i = 0; i < bytes.size() - 4; ++i) {
        crc ^= bytes[i];
        for (size_t bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ ((crc & 1) ? 0x82f63b78U : 0);
    }

    crc = ~crc;
    crc = ((crc >> 15) | (crc << 17)) + 0xa282ead8U;
    for (size_t i = 0; i < 4; ++i)
        bytes[bytes.size() - 4 + i] = static_cast<uint8_t>(crc >> (8 * i));
}

// Truncation, metadata corruption and checksummed payload mutations may never
// read outside a borrowed mapping or throw an untyped codec exception.
void
Corruption() {
    const std::array<FstMapEntry, 3> entries{{{"a", 3}, {"ab", 1}, {"zz", 9}}};
    const auto bytes = BuildFstMap(entries);

    for (size_t length = 0; length < bytes.size(); ++length)
        Fails([&] { FstMapView(std::span(bytes).first(length)); },
              milvus::DataFormatBroken);

    auto bad = bytes;
    bad[0] = 4;
    Fails([&] { FstMapView view(bad); }, milvus::Unsupported);

    bad = bytes;
    bad.back() ^= 1;
    Fails([&] { FstMapView view(bad); }, milvus::DataFormatBroken);

    bad = bytes;
    bad[bytes.size() - 12] = 1;
    RepairChecksum(bad);
    Fails([&] { FstMapView view(bad); }, milvus::DataFormatBroken);

    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void* const mapping = mmap(nullptr,
                               page * 2,
                               PROT_READ | PROT_WRITE,
                               MAP_PRIVATE | MAP_ANONYMOUS,
                               -1,
                               0);
    Require(mapping != MAP_FAILED, "guard mapping failed");
    Require(
        mprotect(static_cast<uint8_t*>(mapping) + page, page, PROT_NONE) == 0,
        "guard page failed");

    auto* const start = static_cast<uint8_t*>(mapping) + page - bytes.size();
    for (size_t at = 16; at < bytes.size() - 20; ++at) {
        for (size_t value = 0; value < 256; ++value) {
            bad = bytes;
            bad[at] = value;
            RepairChecksum(bad);
            std::memcpy(start, bad.data(), bad.size());
            try {
                const FstMapView view({start, bad.size()});
                for (const auto& term : entries) (void)view.Find(term.key);
                auto cursor = view.Select();
                size_t count = 0;
                while (cursor.Next())
                    Require(++count <= 10000,
                            "mutated FST traversal did not terminate");
            } catch (const milvus::SegcoreError& e) {
                Require(e.get_error_code() == milvus::DataFormatBroken,
                        "mutated payload lost data error category");
            }
        }
    }

    Require(munmap(mapping, page * 2) == 0, "guard unmap failed");
}

// Long deterministic paths need key bytes, but not one backtracking frame per byte.
void
LongPathScratch() {
    const std::string prefix(131073, 'a');
    const Model model{{"", 4},
                      {prefix, 2},
                      {prefix + std::string(1, '\0'), UINT64_MAX},
                      {prefix + "a", 17},
                      {prefix + "a" + std::string(4096, 'x'), 1},
                      {prefix + "b", 99},
                      {"z", 7}};
    std::vector<FstMapEntry> entries;
    for (const auto& [key, value] : model) entries.push_back({key, value});

    const auto bytes = BuildFstMap(entries);
    const FstMapView view(bytes);

    const std::vector<std::string> bounds{"",
                                          prefix.substr(0, 65536),
                                          prefix,
                                          prefix + std::string(1, '\0'),
                                          prefix + "aa",
                                          prefix + "b",
                                          prefix + "c",
                                          "zz"};

    for (const auto& bound : bounds) {
        QueryMemoryResource memory(1024 * 1024);
        {
            auto cursor = view.Select(bound, nullptr, &memory);
            for (auto expected = model.lower_bound(bound);
                 expected != model.end();
                 ++expected) {
                const auto actual = cursor.Next();
                Require(actual && actual->key == expected->first &&
                            actual->value == expected->second,
                        "bounded long path differs from ordered model");
            }
            Require(!cursor.Next() && !cursor.Next(),
                    "long path has trailing terms");
        }
        Require(memory.Used() == 0, "long path retained cursor scratch");
    }
}

// Resource failure and cancellation leave no retained open/cursor scratch. Test
// cancellation before work and at the first actual allocation during work.
void
Resources() {
    const std::array<FstMapEntry, 2> entries{{{"abcdef", 1}, {"z", 2}}};
    const auto bytes = BuildFstMap(entries);
    const FstMapView view(bytes);

    QueryMemoryResource none(0);
    Fails([&] { FstMapView checked(bytes, nullptr, &none); },
          milvus::InsufficientResource);
    Fails([&] { view.Select({}, nullptr, &none); },
          milvus::InsufficientResource);
    Require(none.Used() == 0, "failed open/cursor leaked budget");
    Fails([&] { FstMapView checked(bytes, nullptr, nullptr); },
          milvus::UnexpectedError);
    Fails([&] { view.Select({}, nullptr, nullptr); }, milvus::UnexpectedError);

    const auto before = allocations;
    (void)BuildFstMap(entries);
    const auto build_allocations = allocations - before;

    for (size_t i = 1; i <= build_allocations; ++i) {
        fail_at = allocations + i;
        Fails([&] { BuildFstMap(entries); }, milvus::InsufficientResource);
        fail_at = 0;
    }

    for (bool pre_cancel : {false, true}) {
        for (size_t action = 0; action < 4; ++action) {
            folly::CancellationSource cancellation;
            milvus::OpContext context(cancellation.getToken());
            avocet::test::Trace trace;
            trace.cancel = &cancellation;
            trace.cancel_at = 0;
            if (pre_cancel)
                cancellation.requestCancellation();
            else
                cancel_on_allocation = &cancellation;
            if (action == 0)
                Fails([&] { BuildFstMap(entries, &context); },
                      milvus::FollyCancel);
            if (action == 1)
                Fails([&] { FstMapView checked(bytes, &context, &trace); },
                      milvus::FollyCancel);
            if (action == 2)
                Fails([&] { view.Select({}, &context, &trace); },
                      milvus::FollyCancel);
            if (action == 3) {
                cancel_on_allocation = nullptr;
                cancellation.requestCancellation();
                Fails([&] { (void)view.Find("z", &context); },
                      milvus::FollyCancel);
            }
            cancel_on_allocation = nullptr;
            Require(trace.used == 0, "cancelled operation retained scratch");
        }
    }

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    auto cursor = view.Select({}, &context);

    cancellation.requestCancellation();
    Fails([&] { cursor.Next(); }, milvus::FollyCancel);
}
}  // namespace

TEST(AvocetFstMap, Contracts) {
    RoundTrip();
    InvalidInput();
    RustFixture();
    LongPathScratch();
    Resources();
    Corruption();

    std::cout << "FST map tests passed\n";
}

TEST(AvocetFstMap, StreamAllocationFailurePoisonsPayload) {
    avocet::extension::BuildPayload payload;
    fail_at = allocations + 1;
    Fails(
        [&] {
            avocet::extension::AppendFstMap(
                payload,
                []() -> std::optional<FstMapEntry> { return std::nullopt; });
        },
        milvus::InsufficientResource);
    fail_at = 0;
    Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError);
}
