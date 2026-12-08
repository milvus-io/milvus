// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "base/query_memory.h"
#include "query/match_counter.h"
#include "engine/byte_query.h"
#include "engine/int64_query.h"
#include "engine/built/int64_dictionary.h"
#include "engine/built/byte_dictionary.h"
#include <cstring>
#include <algorithm>
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <array>
#include <functional>
#include <iostream>
#include <memory_resource>
#include <vector>

namespace {
using avocet::detail::QueryMemoryResource;
static_assert(!std::is_copy_constructible_v<avocet::detail::MatchCounter>);
static_assert(
    std::is_nothrow_move_constructible_v<avocet::detail::MatchCounter>);
static_assert(!std::is_copy_constructible_v<avocet::detail::ByteQueryExecutor>);
static_assert(
    std::is_nothrow_move_constructible_v<avocet::detail::ByteQueryExecutor>);
static_assert(
    !std::is_copy_constructible_v<avocet::detail::Int64QueryExecutor>);
static_assert(
    std::is_nothrow_move_constructible_v<avocet::detail::Int64QueryExecutor>);

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::InsufficientResource,
                "wrong memory failure code");
        return;
    }
    throw std::runtime_error("expected memory failure");
}

class Upstream final : public std::pmr::memory_resource {
 public:
    bool fail = false;
    std::function<void()> on_allocate;
    size_t used = 0, calls = 0;

    void*
    do_allocate(size_t bytes, size_t alignment) override {
        ++calls;
        if (on_allocate)
            on_allocate();
        if (fail)
            throw std::bad_alloc();
        auto* out = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        used += bytes;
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

void
Limits() {
    Upstream upstream;
    QueryMemoryResource memory(64, &upstream), independent(64, &upstream);
    Require(memory.is_equal(memory) && !memory.is_equal(independent),
            "distinct budgets compare equal");

    auto* first = memory.allocate(40, 64);
    Require(reinterpret_cast<uintptr_t>(first) % 64 == 0,
            "lost requested alignment");
    auto* second = memory.allocate(24);
    Require(memory.Used() == 64 && upstream.used == 64, "wrong charged bytes");

    Fails([&] { (void)memory.allocate(1); });
    volatile size_t oversized = SIZE_MAX;
    Fails([&] { (void)memory.allocate(oversized); });
    Require(upstream.calls == 2 && memory.Used() == 64,
            "over-limit reached upstream or changed charge");

    memory.deallocate(first, 40, 64);
    auto* reused = memory.allocate(40);
    memory.deallocate(reused, 40);
    memory.deallocate(second, 24);
    Require(!memory.Used() && !upstream.used, "failed refund");

    // Upstream failure must preserve existing charges without adding a new one.
    upstream.fail = true;
    Fails([&] { (void)memory.allocate(32); });
    Require(!memory.Used() && !upstream.used,
            "upstream failure retained charge");

    upstream.fail = false;
    upstream.on_allocate = [] {
        throw milvus::SegcoreError(milvus::FollyCancel,
                                   "injected typed failure");
    };
    bool cancelled = false;
    try {
        (void)memory.allocate(32);
    } catch (const milvus::SegcoreError& e) {
        cancelled = e.get_error_code() == milvus::FollyCancel;
    }
    Require(cancelled && !memory.Used(),
            "upstream error category or charge changed");

    upstream.on_allocate = {};
    auto* retry = memory.allocate(64);
    memory.deallocate(retry, 64);

    QueryMemoryResource zero(0, &upstream);
    Fails([&] { (void)zero.allocate(1); });
    Require(!zero.Used(), "zero budget changed");
}

void
CancelCounter() {
    for (uint32_t minimum : {2u, 256u, 65536u}) {
        Upstream upstream;
        QueryMemoryResource memory(65536, &upstream);
        auto* retained = memory.allocate(8);
        folly::CancellationSource cancelled;
        milvus::OpContext context(cancelled.getToken());
        upstream.on_allocate = [&] { cancelled.requestCancellation(); };
        bool failed = false;
        try {
            avocet::detail::MatchCounter counts(
                4099, minimum, &context, &memory);
        } catch (const milvus::SegcoreError& e) {
            failed = e.get_error_code() == milvus::FollyCancel;
        }
        Require(failed && memory.Used() == 8 && upstream.used == 8,
                "cancelled counter retained charge");

        upstream.on_allocate = {};
        {
            avocet::detail::MatchCounter recovered(
                4099, minimum, nullptr, &memory);
            Require(recovered.Add(4098, minimum), "counter retry failed");
        }

        Require(memory.Used() == 8 && upstream.used == 8,
                "counter release lost retained charge");
        memory.deallocate(retained, 8);
    }
}

// A two-clause counter must fit a quarter byte per row, including a partial word.
void
CompactTwoClauseCounter() {
    constexpr uint32_t documents = 1'000'001;
    Upstream upstream;
    QueryMemoryResource memory(300 * 1024, &upstream);
    {
        avocet::detail::MatchCounter counts(documents, 2, nullptr, &memory);
        Require(memory.Used() <= 250'016,
                "two-clause counts exceed packed budget");
        for (uint32_t doc = 0; doc < documents; ++doc)
            Require(!counts.Add(doc, 1),
                    "first clause reached two-clause threshold");
        for (uint32_t doc = documents; doc-- > 0;) {
            Require(counts.Add(doc, 1),
                    "second clause did not reach threshold");
            Require(!counts.Add(doc, UINT32_MAX),
                    "saturated count matched twice");
        }
    }
    Require(!memory.Used() && !upstream.used,
            "compact counter retained memory");
}

void
Containers() {
    Upstream upstream;
    QueryMemoryResource memory(32, &upstream);
    {
        std::pmr::vector<uint64_t> words(&memory);
        words.resize(2);
        words[0] = 7;

        // Growth needs both old and new allocations until the old buffer is released.
        Fails([&] { words.reserve(3); });
        Require(words.size() == 2 && words[0] == 7 && memory.Used() == 16,
                "failed growth changed old data/charge");

        std::pmr::vector<uint64_t> second(&memory);
        second.resize(2);
        Require(memory.Used() == 32,
                "separate allocations did not share budget");
        second.clear();
        Require(memory.Used() == 32, "clear falsely refunded capacity");
    }
    Require(!memory.Used() && !upstream.used,
            "container destruction retained charge");
}

// Borrowing output must eliminate bitmap allocation without consuming borrowed keys.
void
InPlaceQueries() {
    using namespace avocet;
    using namespace avocet::detail;
    const Int64Dictionary numbers({{6, 1}, {6, 127}}, 128);
    const ByteDictionary strings({{"alpha", 1}, {"alpha", 127}}, 128);
    Upstream numeric_memory, byte_memory;
    Int64QueryExecutor numeric(numbers, nullptr, &numeric_memory);
    ByteQueryExecutor bytes(strings, nullptr, &byte_memory);
    const std::array<int64_t, 2> numeric_keys{6, 6};
    const std::array<std::string_view, 2> byte_keys{"alpha", "alpha"};
    std::array<uint64_t, 4> output;
    const auto check = [&] {
        Require(output ==
                    std::array<uint64_t, 4>{
                        UINT64_MAX, 2, uint64_t{1} << 63, UINT64_MAX},
                "direct IN changed matches or outside words");
    };

    for (int repeat = 0; repeat < 3; ++repeat) {
        output.fill(UINT64_MAX);
        numeric.In(numeric_keys, {output, 128, 64}, ResultMode::Overwrite);
        check();
        output.fill(UINT64_MAX);
        bytes.In(byte_keys, {output, 128, 64}, ResultMode::Overwrite);
        check();
    }
    Require(numeric_memory.calls == 0 && byte_memory.calls == 0,
            "aligned overwrite IN allocated a temporary bitmap");

    numeric.In({}, {output, 128, 64}, ResultMode::Overwrite);
    Require(output == std::array<uint64_t, 4>{UINT64_MAX, 0, 0, UINT64_MAX},
            "empty direct IN retained matches");

    // A signed query value may borrow the corresponding unsigned output storage.
    output.fill(UINT64_MAX);
    output[1] = 6;
    numeric.In(
        std::span(reinterpret_cast<const int64_t*>(output.data() + 1), 1),
        {output, 128, 64},
        ResultMode::Overwrite);
    check();
    output.fill(UINT64_MAX);
    std::memcpy(output.data() + 1, "alpha", 5);
    const std::string_view aliased(
        reinterpret_cast<const char*>(output.data() + 1), 5);
    bytes.In({&aliased, 1}, {output, 128, 64}, ResultMode::Overwrite);
    check();
    Require(numeric_memory.calls == 1 && byte_memory.calls == 1,
            "aliased IN did not use scratch");

    output.fill(UINT64_MAX);
    bytes.In(byte_keys, {output, 128, 64}, ResultMode::Intersect);
    check();

    output.fill(UINT64_MAX);
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext context(cancelled.getToken());
    ByteQueryExecutor stopped_bytes(strings, &context, &byte_memory);
    const std::vector<std::string_view> many_keys(8193, "alpha");
    try {
        stopped_bytes.In(many_keys, {output, 128, 64}, ResultMode::Overwrite);
        Require(false, "cancelled byte IN succeeded");
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::FollyCancel,
                "cancelled byte IN changed error");
    }

    Int64QueryExecutor stopped(numbers, &context, &numeric_memory);
    try {
        stopped.In(numeric_keys, {output, 128, 64}, ResultMode::Overwrite);
        Require(false, "cancelled IN succeeded");
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == milvus::FollyCancel,
                "cancelled IN changed error");
    }
    Require(std::all_of(output.begin(),
                        output.end(),
                        [](auto word) { return word == UINT64_MAX; }),
            "pre-cancelled IN wrote output");
}

// Union must not change a later borrowed key before its lookup.
void
UnionAliasing() {
    using namespace avocet;
    using namespace avocet::detail;
    const Int64Dictionary numbers({{6, 64}, {8, 127}}, 128);
    const ByteDictionary strings({{"alpha", 64}, {"beta", 127}}, 128);
    Upstream numeric_memory, byte_memory;
    Int64QueryExecutor numeric(numbers, nullptr, &numeric_memory);
    ByteQueryExecutor bytes(strings, nullptr, &byte_memory);
    std::array<uint64_t, 2> output{6, 8};
    numeric.In(std::span(reinterpret_cast<const int64_t*>(output.data()), 2),
               {output, 128},
               ResultMode::Union);
    Require(output == std::array<uint64_t, 2>{6, 9 | (uint64_t{1} << 63)},
            "numeric union changed a borrowed key before lookup");

    output.fill(0);
    std::memcpy(output.data(), "alpha", 5);
    std::memcpy(output.data() + 1, "beta", 4);
    const auto before = output;
    const std::array<std::string_view, 2> keys{
        std::string_view(reinterpret_cast<const char*>(output.data()), 5),
        std::string_view(reinterpret_cast<const char*>(output.data() + 1), 4)};
    bytes.In(keys, {output, 128}, ResultMode::Union);
    Require(output[0] == before[0] &&
                output[1] == (before[1] | 1 | (uint64_t{1} << 63)),
            "byte union changed a borrowed key before lookup");
    Require(numeric_memory.calls == 1 && byte_memory.calls == 1,
            "aliased union did not use scratch");
}

// The caller's aligned output removes one bitmap from the query budget.
void
DirectMatchBudget() {
    using namespace avocet;
    using namespace avocet::detail;
    const ByteDictionary dictionary({{"alpha", 0},
                                     {"alpha", 64},
                                     {"alpha", 128},
                                     {"beta", 64},
                                     {"beta", 128}},
                                    129);

    // A general threshold query retains the counter and direct-output path.
    const std::array<std::string_view, 3> terms{"alpha", "beta", "missing"};
    for (const auto mode : {ResultMode::Overwrite, ResultMode::Union}) {
        Upstream upstream;

        // Three pairs of counter words plus three borrowed-key descriptors.
        QueryMemoryResource memory(48 + 3 * sizeof(std::string_view),
                                   &upstream);
        ByteQueryExecutor query(dictionary, nullptr, &memory);
        std::array<uint64_t, 5> output;
        output.fill(UINT64_C(0xa53c91e786b24d0e));
        const auto before = output;

        query.Match(terms, 2, {output, 129, 64}, mode);
        for (size_t bit = 0; bit < output.size() * 64; ++bit) {
            const bool old = (before[bit / 64] >> (bit % 64)) & 1;
            const bool hit = bit == 128 || bit == 192;
            const bool expected =
                bit < 64 || bit >= 193
                    ? old
                    : hit || (mode == ResultMode::Union && old);
            Require(bool((output[bit / 64] >> (bit % 64)) & 1) == expected,
                    "budgeted Match changed hits or guard bits");
        }
        Require(!memory.Used() && !upstream.used,
                "direct Match retained temporary bitmap memory");
    }
}

// Duplicate clauses also expose a later borrowed key being overwritten by Union.
void
MatchAliasing() {
    using namespace avocet;
    using namespace avocet::detail;
    const ByteDictionary dictionary({{"alpha", 64}, {"beta", 127}}, 128);
    for (const auto mode : {ResultMode::Overwrite, ResultMode::Union}) {
        Upstream memory;
        ByteQueryExecutor query(dictionary, nullptr, &memory);
        std::array<uint64_t, 2> output{};
        std::memcpy(output.data(), "alpha", 5);
        std::memcpy(output.data() + 1, "beta", 4);
        const auto before = output;
        const std::string_view alpha(
            reinterpret_cast<const char*>(output.data()), 5);
        const std::string_view beta(
            reinterpret_cast<const char*>(output.data() + 1), 4);
        const std::array<std::string_view, 4> terms{alpha, alpha, beta, beta};

        query.Match(terms, 2, {output, 128}, mode);
        const auto hits = uint64_t{1} | (uint64_t{1} << 63);
        Require(output[0] == (mode == ResultMode::Union ? before[0] : 0) &&
                    output[1] ==
                        (hits | (mode == ResultMode::Union ? before[1] : 0)),
                "Match consumed a modified borrowed key");
        Require(memory.used == 16,
                "aliased Match did not retain its scratch bitmap");
    }
}

// Exercise direct output and scratch fallback against a per-bit result oracle.
void
MatchOutputBoundaries() {
    using namespace avocet;
    using namespace avocet::detail;
    const std::array<std::string_view, 2> terms{"alpha", "alpha"};
    for (const size_t count :
         {0u, 1u, 2u, 63u, 64u, 65u, 127u, 128u, 129u, 4097u}) {
        std::vector<ByteKeyDocument> records;
        if (count)
            records = {{"alpha", 0},
                       {"alpha", static_cast<uint32_t>(count - 1)}};
        const ByteDictionary dictionary(std::move(records), count);
        for (const auto mode :
             {ResultMode::Overwrite, ResultMode::Union, ResultMode::Intersect})
            for (const size_t offset : {0u, 1u, 63u, 64u, 65u}) {
                Upstream memory;
                ByteQueryExecutor query(dictionary, nullptr, &memory);
                std::vector<uint64_t> output((offset + count + 63) / 64 + 1);
                for (size_t i = 0; i < output.size(); ++i)
                    output[i] = UINT64_C(0xa53c91e786b24d0e) ^ i;
                const auto before = output;
                for (int operation = 0; operation < 3; ++operation) {
                    output = before;
                    query.Match(operation == 1
                                    ? std::span<const std::string_view>{}
                                    : terms,
                                operation == 2 ? 3 : 2,
                                {output, count, offset},
                                mode);

                    for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                        const bool old = (before[bit / 64] >> (bit % 64)) & 1;
                        bool expected = old;
                        if (bit >= offset && bit - offset < count) {
                            const bool hit =
                                operation == 0 &&
                                (bit == offset || bit - offset == count - 1);
                            expected = mode == ResultMode::Union ? old || hit
                                       : mode == ResultMode::Intersect
                                           ? old && hit
                                           : hit;
                        }
                        Require(bool((output[bit / 64] >> (bit % 64)) & 1) ==
                                    expected,
                                "Match boundary/mode result differs");
                    }
                    if (offset % 64 == 0 && mode != ResultMode::Intersect)
                        Require(!memory.used, "direct Match retained a bitmap");
                }
            }
    }
}

// Every unused tail bit remains caller-owned, even when IN borrows the final word.
void
PartialWordQueries(avocet::ResultMode mode) {
    using namespace avocet;
    using namespace avocet::detail;
    std::vector<size_t> counts;
    for (size_t count = 0; count <= 65; ++count) counts.push_back(count);
    for (const auto count : {127u, 128u, 129u, 4097u, 262145u})
        counts.push_back(count);
    for (const auto count : counts) {
        std::vector<KeyDocument> numeric_records;
        std::vector<ByteKeyDocument> byte_records;
        if (count) {
            numeric_records = {{6, 0}, {6, static_cast<uint32_t>(count - 1)}};
            byte_records = {{"alpha", 0},
                            {"alpha", static_cast<uint32_t>(count - 1)}};
        }
        const Int64Dictionary numbers(std::move(numeric_records), count);
        const ByteDictionary strings(std::move(byte_records), count);
        const std::array<int64_t, 2> numeric_keys{6, 7};
        const std::array<std::string_view, 2> byte_keys{"alpha", "missing"};
        for (const size_t offset : {size_t{0}, size_t{64}}) {
            Upstream numeric_memory, byte_memory;
            Int64QueryExecutor numeric(numbers, nullptr, &numeric_memory);
            ByteQueryExecutor bytes(strings, nullptr, &byte_memory);
            std::vector<uint64_t> output((offset + count + 63) / 64 + 1);
            for (size_t i = 0; i < output.size(); ++i)
                output[i] = UINT64_C(0xa53c91e786b24d0f) ^ i;
            const auto before = output;
            const auto check = [&](bool matches = true) {
                for (size_t bit = 0; bit < output.size() * 64; ++bit) {
                    const bool expected =
                        bit >= offset && bit - offset < count
                            ? (matches &&
                               (bit == offset || bit - offset == count - 1)) ||
                                  (mode == ResultMode::Union &&
                                   bool((before[bit / 64] >> (bit % 64)) & 1))
                            : bool((before[bit / 64] >> (bit % 64)) & 1);
                    Require(
                        bool((output[bit / 64] >> (bit % 64)) & 1) == expected,
                        "partial IN changed matches or outside bits");
                }
            };

            numeric.In(numeric_keys, {output, count, offset}, mode);
            check();
            output = before;
            bytes.In(byte_keys, {output, count, offset}, mode);
            check();

            numeric.In({}, {output, count, offset}, mode);
            check(mode == ResultMode::Union);
            output = before;
            bytes.In({}, {output, count, offset}, mode);
            check(false);
            Require(numeric_memory.calls == 0 && byte_memory.calls == 0,
                    "direct IN allocated a temporary bitmap");
        }
    }
}
}  // namespace

TEST(AvocetQueryMemory, Contracts) {
    Limits();
    Containers();
    CancelCounter();
    CompactTwoClauseCounter();
    InPlaceQueries();
    UnionAliasing();
    DirectMatchBudget();
    MatchAliasing();
    MatchOutputBoundaries();
    PartialWordQueries(avocet::ResultMode::Overwrite);
    PartialWordQueries(avocet::ResultMode::Union);
}
