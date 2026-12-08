// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "build/byte_build_sort.h"
#include "engine/built/byte_dictionary.h"
#include <array>
#include <iostream>
#include <numeric>
#include <random>
#include <tuple>

namespace {
thread_local bool capture = false;
thread_local size_t allocations = 0;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (capture)
        ++allocations;
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

using Row = std::tuple<std::string_view, uint32_t, uint32_t>;

// Compare against independent tuple ordering, including every duplicate occurrence.
void
Check(const std::vector<std::string>& keys, std::mt19937_64& random) {
    std::vector<ByteKeyDocument> records;
    records.reserve(keys.size());
    std::vector<Row> expected;
    expected.reserve(keys.size());
    std::vector<char> arena;
    std::vector<ByteKeyOffsetDocument> offsets;
    offsets.reserve(keys.size());
    for (const auto& key : keys) {
        const uint32_t doc = random() % 71, position = random() % 5 == 0
                                                           ? UINT32_MAX
                                                           : random() % 31;
        records.push_back({key, doc, position});
        expected.emplace_back(key, doc, position);
        offsets.push_back({.offset = arena.size(),
                           .length = static_cast<uint32_t>(key.size()),
                           .document = doc,
                           .position = position});
        arena.insert(arena.end(), key.begin(), key.end());
    }

    std::sort(expected.begin(), expected.end());
    const auto offset_key = [&](const auto& record) {
        return record.length ? std::string_view(arena.data() + record.offset,
                                                record.length)
                             : std::string_view{};
    };

    allocations = 0;
    capture = true;
    SortByteBuildRecords(
        std::span(records),
        [](const auto& record) { return record.key; },
        nullptr);
    SortByteBuildRecords(std::span(offsets), offset_key, nullptr);
    capture = false;

    Require(!allocations,
            "byte partition sort allocated another record buffer");

    for (size_t i = 0; i < records.size(); ++i) {
        Require(Row{records[i].key, records[i].document, records[i].position} ==
                    expected[i],
                "view record sort differs");
        Require(Row{offset_key(offsets[i]),
                    offsets[i].document,
                    offsets[i].position} == expected[i],
                "offset record sort differs");
    }
}

void
Differential() {
    std::mt19937_64 random(128419);
    Check({}, random);
    Check({"", "", "x", std::string("\0\xff", 2), std::string(1, char(0xff))},
          random);
    for (size_t trial = 0; trial < 160; ++trial) {
        std::vector<std::string> keys;
        const size_t count = trial < 70 ? trial : 100 + random() % 3000;
        keys.reserve(count);
        const std::string prefix(trial % 3 == 0 ? 257 : 0, 'p');
        for (size_t i = 0; i < count; ++i) {
            std::string key = prefix;
            for (size_t j = 0, n = random() % 20; j < n; ++j)
                key += char(random() % (trial % 2 ? 256 : 4));
            if (i && random() % 3 == 0)
                key = keys[random() % i];
            keys.push_back(std::move(key));
        }
        Check(keys, random);
    }

    std::vector<std::string> nested;
    for (size_t i = 0; i < 2048; ++i) nested.emplace_back(i, 'a');
    Check(nested, random);

    std::vector<std::string> long_keys(80, std::string(256 * 1024, 'x'));
    for (size_t i = 0; i < long_keys.size(); ++i) long_keys[i] += char(i % 3);
    Check(long_keys, random);
}

// Unsigned docID/position lexicographic order must survive both 32-bit boundaries.
void
DocumentPositionEdges(bool dense) {
    const std::array<uint32_t, 6> values{
        0, 1, 0x7fffffff, 0x80000000, 0xfffffffe, 0xffffffff};
    std::vector<ByteKeyDocument> records;
    records.reserve(4 * values.size() * values.size());
    for (size_t repeat = 0; repeat < 4; ++repeat)
        for (size_t i = 0; i < values.size(); ++i)
            for (auto position : values)
                records.push_back({"",
                                   dense ? static_cast<uint32_t>(i) : values[i],
                                   position});

    std::mt19937 random(3851);
    std::shuffle(records.begin(), records.end(), random);
    std::vector<ByteKeyOffsetDocument> offsets;
    std::vector<Row> expected;
    offsets.reserve(records.size());
    expected.reserve(records.size());
    for (const auto& r : records) {
        offsets.push_back({.offset = 0,
                           .length = 0,
                           .document = r.document,
                           .position = r.position});
        expected.emplace_back(r.key, r.document, r.position);
    }

    std::sort(expected.begin(), expected.end());
    const auto key = [](const auto&) { return std::string_view{}; };
    const uint64_t documents = dense ? values.size() : uint64_t{1} << 32;
    SortByteBuildRecords(
        std::span(records), key, nullptr, nullptr, 1, documents);
    SortByteBuildRecords(
        std::span(offsets), key, nullptr, nullptr, 1, documents);

    for (size_t i = 0; i < records.size(); ++i) {
        Require(Row{records[i].key, records[i].document, records[i].position} ==
                    expected[i],
                "unsigned view document/position order differs");
        Require(
            Row{key(offsets[i]), offsets[i].document, offsets[i].position} ==
                expected[i],
            "unsigned offset document/position order differs");
    }
}

// Many occurrences of a few terms must not repeatedly compare full strings in doc sorting.
void
WorkAndCancellation() {
    std::array<std::string, 4> keys{
        "prefix:a", "prefix:b", "prefix:c", "prefix:d"};
    std::vector<ByteKeyDocument> records;
    records.reserve(32768);
    for (size_t i = 0; i < 32768; ++i)
        records.push_back({keys[(i * 17) % 4],
                           static_cast<uint32_t>((i * 7919) % 32768),
                           static_cast<uint32_t>(i % 3)});

    size_t calls = 0;
    auto input = records;
    SortByteBuildRecords(
        std::span(input),
        [&](const auto& record) {
            ++calls;
            return record.key;
        },
        nullptr);
    std::cout << "PARTITION_KEY_ACCESSES " << calls << '\n';
    Require(calls < records.size() * 12,
            "byte build still repeatedly compares equal keys");

    for (size_t trigger : {size_t{1}, 4095UL, 4096UL, 8193UL, 32769UL}) {
        input = records;
        calls = 0;
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        bool failed = false;
        try {
            SortByteBuildRecords(
                std::span(input),
                [&](const auto& record) {
                    if (++calls == trigger)
                        source.requestCancellation();
                    return record.key;
                },
                &context);
        } catch (const milvus::SegcoreError& error) {
            failed = error.get_error_code() == milvus::FollyCancel;
        }
        Require(failed && calls >= trigger && calls - trigger <= 8192,
                "partition cancellation is missing or unbounded");
    }

    input = records;
    folly::CancellationSource source;
    source.requestCancellation();
    milvus::OpContext context(source.getToken());
    calls = 0;
    bool failed = false;
    try {
        SortByteBuildRecords(
            std::span(input),
            [&](const auto& record) {
                ++calls;
                return record.key;
            },
            &context);
    } catch (const milvus::SegcoreError& error) {
        failed = error.get_error_code() == milvus::FollyCancel;
    }
    Require(failed && !calls, "pre-cancelled sort inspected input");
}

// Repeated byte partitions should not keep chasing offsets into the key arena.
void
OffsetWorkAndCancellation() {
    std::mt19937 random(9918);
    for (size_t prefix : {size_t{0}, size_t{129}}) {
        std::vector<std::string> keys;
        keys.reserve(256);
        for (size_t i = 0; i < 256; ++i)
            keys.push_back(std::string(prefix, 'p') + char(i));
        std::vector<char> arena;
        std::vector<ByteKeyOffsetDocument> original;
        std::vector<Row> expected;
        original.reserve(65536);
        expected.reserve(65536);
        for (size_t i = 0; i < 65536; ++i) {
            const auto& key = keys[(i * 7919) % keys.size()];
            const uint32_t doc = random(), position = random();
            original.push_back({.offset = arena.size(),
                                .length = static_cast<uint32_t>(key.size()),
                                .document = doc,
                                .position = position});
            arena.insert(arena.end(), key.begin(), key.end());
            expected.emplace_back(key, doc, position);
        }

        std::sort(expected.begin(), expected.end());
        const auto key = [&](const auto& record) {
            return std::string_view(arena.data() + record.offset,
                                    record.length);
        };

        size_t calls = 0;
        auto actual = original;
        allocations = 0;
        capture = true;
        SortByteBuildRecords(
            std::span(actual),
            [&](const auto& record) {
                ++calls;
                return key(record);
            },
            nullptr);
        capture = false;

        std::cout << "OFFSET_KEY_ACCESSES " << prefix << ' ' << calls << '\n';
        Require(!allocations, "offset sorting allocated scratch records");
        for (size_t i = 0; i < actual.size(); ++i)
            Require(
                Row{key(actual[i]), actual[i].document, actual[i].position} ==
                    expected[i],
                "cached offset order differs");
        Require(calls <= 3 * original.size() + 1024,
                "offset sort repeatedly rereads key bytes for partitioning");

        for (size_t trigger : {size_t{1}, 4095UL, 8193UL, 32769UL}) {
            actual = original;
            calls = 0;
            folly::CancellationSource source;
            milvus::OpContext context(source.getToken());
            bool cancelled = false;
            try {
                SortByteBuildRecords(
                    std::span(actual),
                    [&](const auto& record) {
                        if (++calls == trigger)
                            source.requestCancellation();
                        return key(record);
                    },
                    &context);
            } catch (const milvus::SegcoreError& error) {
                cancelled = error.get_error_code() == milvus::FollyCancel;
            }
            Require(cancelled && calls >= trigger && calls - trigger <= 8192,
                    "offset sort cancellation is unbounded");
        }
    }
}
}  // namespace

TEST(AvocetByteBuildSort, Contracts) {
    try {
        Differential();
        DocumentPositionEdges(false);
        DocumentPositionEdges(true);
        WorkAndCancellation();
        OffsetWorkAndCancellation();
        std::cout << "byte build partition sort passed\n";
    } catch (...) {
        capture = false;
        throw;
    }
}
