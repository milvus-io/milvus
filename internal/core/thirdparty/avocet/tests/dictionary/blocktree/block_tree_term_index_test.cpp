// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_term_index.h"
#include "support/query_memory_fixture.h"
#include "base/query_memory.h"
#include <algorithm>
#include <array>
#include <future>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>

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
using avocet::test::Trace;
using Bytes = std::vector<uint8_t>;
using Floors = std::vector<BlockTreeIndexFloor>;
using Entries = std::vector<BlockTreeIndexEntry>;
using Keys = std::vector<std::string>;

void
Require(bool value, const char* why) {
    if (!value)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code, "wrong terms-index error category");
        return;
    }
    throw std::runtime_error("expected terms-index failure");
}

void
Append(Bytes& out, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        out.push_back(value % 256);
        value /= 256;
    }
}

void
Write(Bytes& out, size_t at, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; ++i) {
        out[at + i] = value % 256;
        value /= 256;
    }
}

Bytes
Node(std::string_view label,
     const Floors& floors,
     const std::vector<std::pair<uint8_t, Bytes>>& children = {}) {
    const size_t own = 16 + label.size() +
                       (floors.empty() ? 0 : 8 + 9 * (floors.size() - 1)) +
                       children.size() * 9;
    size_t total = own;
    for (const auto& child : children) total += child.second.size();

    Bytes out;
    Append(out, total, 8);
    Append(out, label.size(), 4);
    Append(out, children.size(), 2);
    Append(out, floors.size(), 2);
    out.insert(out.end(), label.begin(), label.end());

    for (const auto& floor : floors) {
        if (floor.lead)
            out.push_back(*floor.lead);
        Append(out, floor.offset, 8);
    }

    size_t relative = own;
    for (const auto& child : children) {
        out.push_back(child.first);
        Append(out, relative, 8);
        relative += child.second.size();
    }

    for (const auto& child : children)
        out.insert(out.end(), child.second.begin(), child.second.end());
    return out;
}

Bytes
Index(Bytes node) {
    Bytes out{'A', 'V', 'O', 'T', 'I', 'P', 1, 0};
    out.insert(out.end(), node.begin(), node.end());
    return out;
}

Entries
MakeEntries(const Keys& keys, const std::vector<Floors>& floors) {
    Entries entries;
    entries.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        entries.push_back({keys[i], floors[i]});
    return entries;
}

void
Lookup(const BlockTreeTermIndexView& index,
       const Entries& entries,
       std::string_view key) {
    size_t best = 0;
    for (size_t i = 0; i < entries.size(); ++i)
        if (key.starts_with(entries[i].prefix) &&
            entries[i].prefix.size() >= entries[best].prefix.size())
            best = i;

    const auto& entry = entries[best];
    uint64_t offset = entry.floors[0].offset;
    if (key.size() > entry.prefix.size())
        for (size_t i = 1; i < entry.floors.size(); ++i)
            if (*entry.floors[i].lead <=
                static_cast<uint8_t>(key[entry.prefix.size()]))
                offset = entry.floors[i].offset;

    const auto before = allocations;
    const auto found = index.Lookup(key);
    Require(found.PrefixLength() == entry.prefix.size() &&
                found.BlockOffset() == offset &&
                found.FloorCount() == entry.floors.size(),
            "trie lookup differs from flat prefix/floor model");

    for (size_t i = 0; i < entry.floors.size(); ++i)
        Require(found.Floor(i) == entry.floors[i],
                "borrowed floor table differs");
    Require(allocations == before, "terms-index lookup allocated heap memory");
}

void
Check(const Entries& entries, uint64_t dictionary_bytes = 1000000) {
    const auto bytes = BuildBlockTreeTermIndex(entries, dictionary_bytes);
    const auto before = allocations;
    const BlockTreeTermIndexView index(bytes, dictionary_bytes);
    Require(index.ValueCount() == entries.size() && allocations == before,
            "index validation allocated or lost values");

    for (const auto& entry : entries) {
        Lookup(index, entries, entry.prefix);
        const auto parent =
            index.Lookup(entry.prefix.substr(0, entry.prefix.size() / 2));
        const auto before_descend = allocations;
        const auto child =
            index.Descend(parent, entry.prefix.substr(parent.PrefixLength()));
        Require(child.PrefixLength() == entry.prefix.size() &&
                    child.BlockOffset() == entry.floors[0].offset &&
                    child.FloorCount() == entry.floors.size(),
                "child continuation differs from independent group");
        for (size_t i = 0; i < entry.floors.size(); ++i)
            Require(child.Floor(i) == entry.floors[i],
                    "continued floors differ");
        Require(allocations == before_descend, "child continuation allocated");
        Lookup(index, entries, std::string(entry.prefix) + "suffix");
        if (!entry.prefix.empty())
            Lookup(index,
                   entries,
                   entry.prefix.substr(0, entry.prefix.size() - 1));
    }

    for (size_t i = 0; i < 256; ++i)
        Lookup(index, entries, std::string(1, static_cast<char>(i)));
}

void
Fixtures() {
    const Floors root{{{}, 42}};
    const Entries entries{{"", root}};
    const Bytes expected{'A', 'V', 'O', 'T', 'I', 'P', 1, 0, 24, 0, 0,
                         0,   0,   0,   0,   0,   0,   0, 0, 0,  0, 0,
                         1,   0,   42,  0,   0,   0,   0, 0, 0,  0};
    const Bytes compact{'A', 'V', 'O', 'T', 'I', 'P', 2, 0, 0, 6, 0, 0, 1, 42};

    Require(BuildBlockTreeTermIndex(entries, 100) == compact,
            "compact term-index root fixture differs");
    Lookup(BlockTreeTermIndexView(expected, 100), entries, "");
    Check(entries, 100);

    const Floors a{{{}, 10}}, b{{{}, 20}};
    const Entries split{{"", root}, {"abx", a}, {"aby", b}};
    const auto branch = Index(Node(
        "",
        root,
        {{'a', Node("ab", {}, {{'x', Node("x", a)}, {'y', Node("y", b)}})}}));
    Require(BuildBlockTreeTermIndex(split, 100).size() < branch.size(),
            "branch index did not shrink");

    const BlockTreeTermIndexView legacy(branch, 100);
    for (const auto& entry : split) Lookup(legacy, split, entry.prefix);
    for (const auto& entry : split) {
        const auto found = legacy.Descend(legacy.Lookup(""), entry.prefix);
        Require(found.PrefixLength() == entry.prefix.size() &&
                    found.BlockOffset() == entry.floors[0].offset,
                "legacy index continuation differs");
    }

    Fails([&] { legacy.Descend(legacy.Lookup(""), "ab"); },
          milvus::UnexpectedError);
    Fails([&] { legacy.Descend(legacy.Lookup(""), "abz"); },
          milvus::UnexpectedError);

    const auto other_bytes = BuildBlockTreeTermIndex(split, 100);
    const BlockTreeTermIndexView other(other_bytes, 100);
    Fails([&] { legacy.Descend(other.Lookup(""), "abx"); },
          milvus::UnexpectedError);

    folly::CancellationSource stopped;
    stopped.requestCancellation();
    milvus::OpContext stopped_context(stopped.getToken());
    Fails([&] { legacy.Descend(legacy.Lookup(""), "abx", &stopped_context); },
          milvus::FollyCancel);
    Check(split, 100);

    const Floors boundary{
        {{}, 0}, {uint8_t{0}, 1}, {uint8_t{127}, 2}, {uint8_t{255}, 3}};
    Check({{"", boundary}, {"\x7f", a}}, 100);

    Floors full{{{}, 0}};
    for (size_t i = 0; i < 256; ++i)
        full.push_back({static_cast<uint8_t>(i), i + 1});
    Check({{"", full}}, 257);

    const auto old_floors = Index(Node("", full));
    const BlockTreeTermIndexView old_view(old_floors, 257);
    for (size_t i = 0; i < 256; ++i)
        Lookup(old_view,
               Entries{{"", full}},
               std::string(1, static_cast<char>(i)));
}

void
CompactRouting() {
    std::vector<std::vector<uint8_t>> labels{
        {0, 127, 255}, {3, 5, 8, 12}, {}, {}};
    for (size_t i = 0; i < 256; ++i) labels[2].push_back(i);
    for (size_t i = 10; i < 74; ++i)
        if (i != 30)
            labels[3].push_back(i);
    for (size_t shape = 0; shape < labels.size(); ++shape) {
        Keys keys{""};
        std::vector<Floors> floors{{{{}, 0}}};
        for (auto label : labels[shape]) {
            keys.emplace_back(1, static_cast<char>(label));
            floors.push_back({{{}, uint64_t{label} + 1}});
        }

        const auto entries = MakeEntries(keys, floors);
        const auto bytes = BuildBlockTreeTermIndex(entries, 1000);
        const uint8_t expected[] = {1, 2, 0, 0};
        Require(bytes[6] == 2 && bytes[8] >> 6 == expected[shape],
                "adaptive child routing was not selected");
        Require(bytes.size() < (shape >= 2 ? 3000u : 80u),
                "compact routing exceeded byte budget");
        Check(entries, 1000);

        std::vector<std::pair<uint8_t, Bytes>> old_children;
        for (size_t i = 1; i < keys.size(); ++i)
            old_children.push_back(
                {labels[shape][i - 1], Node(keys[i], floors[i])});
        const auto old_bytes = Index(Node("", floors[0], old_children));
        const BlockTreeTermIndexView old_view(old_bytes, 1000);
        for (size_t lead = 0; lead < 256; ++lead)
            Lookup(old_view, entries, std::string(1, static_cast<char>(lead)));
        Require(bytes.size() < old_bytes.size(),
                "v2 routing did not shrink relative to v1");

        for (size_t length = 0; length < bytes.size(); ++length)
            Fails(
                [&] {
                    BlockTreeTermIndexView truncated{
                        std::span(bytes).first(length), 1000};
                },
                milvus::DataFormatBroken);

        // Accepted mutations must still be safe for every possible first-byte query.
        for (size_t at = 8; at < bytes.size(); ++at)
            for (uint8_t mask : {1u, 128u, 255u}) {
                auto changed = bytes;
                changed[at] ^= mask;
                try {
                    const BlockTreeTermIndexView view(changed, 1000);
                    for (unsigned lead = 0; lead < 256; ++lead) {
                        const char key = lead;
                        const auto match =
                            view.Lookup(std::string_view(&key, 1));
                        for (size_t floor = 0; floor < match.FloorCount();
                             ++floor)
                            match.Floor(floor);
                    }
                } catch (const milvus::SegcoreError& error) {
                    Require(error.get_error_code() == milvus::DataFormatBroken,
                            "compact corruption lost its category");
                }
            }
        std::cout << "routing shape " << shape << ": " << old_bytes.size()
                  << " -> " << bytes.size() << " bytes\n";
    }
    for (unsigned width = 1; width <= 8; ++width) {
        const uint64_t at = uint64_t{1} << (8 * (width - 1));
        const Floors floors{{{}, at}, {uint8_t{255}, at + 1}};
        const Entries entries{{"", floors}};
        const auto bytes = BuildBlockTreeTermIndex(entries, at + 2);
        Require(((bytes[8] >> 3) & 7) + 1 == width,
                "floor pointer width differs");
        Check(entries, at + 2);
    }

    const Floors root{{{}, 42}};
    const auto valid = BuildBlockTreeTermIndex(Entries{{"", root}}, 100);
    for (auto [at, value] : std::array<std::array<size_t, 2>, 6>{
             {{8, 192}, {9, 0}, {10, 255}, {11, 1}, {12, 0}, {13, 100}}}) {
        auto bad = valid;
        bad[at] = value;
        Fails([&] { BlockTreeTermIndexView view(bad, 100); },
              milvus::DataFormatBroken);
    }
}

void
Shapes() {
    Keys keys{""};
    std::vector<Floors> floors{{{{}, 0}}};
    for (size_t i = 0; i < 256; ++i) {
        keys.emplace_back(1, static_cast<char>(i));
        floors.push_back({{{}, i + 1}});
    }

    Check(MakeEntries(keys, floors));

    const std::string shared((1 << 20) + 5, 'p');
    Keys long_keys{""};
    std::vector<Floors> long_floors{{{{}, 0}}};
    for (size_t i = 0; i < 40; ++i) {
        long_keys.push_back(shared + static_cast<char>(i));
        long_floors.push_back({{{}, i + 1}});
    }

    const auto long_entries = MakeEntries(long_keys, long_floors);
    Trace scratch;
    const auto long_bytes =
        BuildBlockTreeTermIndex(long_entries, 100, nullptr, &scratch);
    Require(!scratch.used && scratch.peak < 32768 &&
                long_bytes.size() < shared.size() + 4096,
            "long prefix was expanded or duplicated");

    const BlockTreeTermIndexView long_index(long_bytes, 100);
    for (const auto& entry : long_entries)
        Lookup(long_index, long_entries, entry.prefix);

    std::string chain(5000, 'a');
    std::vector<Floors> chain_floors(chain.size() + 1);
    Entries chain_entries;
    for (size_t i = 0; i <= chain.size(); ++i)
        chain_floors[i].push_back({{}, i});
    for (size_t i = 0; i <= chain.size(); ++i)
        chain_entries.push_back(
            {std::string_view(chain).substr(0, i), chain_floors[i]});

    const auto chain_bytes = BuildBlockTreeTermIndex(chain_entries, 10000);
    Require(chain_bytes.size() < 40 * (chain.size() + 1),
            "prefix chain labels were not compressed");

    const BlockTreeTermIndexView chain_index(chain_bytes, 10000);
    for (size_t i = 0; i <= chain.size(); i += 79)
        Lookup(chain_index, chain_entries, chain_entries[i].prefix);
    Lookup(chain_index, chain_entries, chain);

    const Floors large{{{}, UINT64_MAX - 2}, {uint8_t{0}, UINT64_MAX - 1}};
    Check({{"", large}}, UINT64_MAX);
}

void
RandomIndexes() {
    std::mt19937_64 random(345187);
    for (size_t trial = 0; trial < 180; ++trial) {
        std::set<std::string> unique{""};
        const size_t count = 20 + random() % 200;
        while (unique.size() < count) {
            std::string key(trial % 5, 'p');
            for (size_t i = 1 + random() % 10; i; --i)
                key.push_back(static_cast<char>(random() % 32));
            unique.insert(std::move(key));
        }
        const Keys keys(unique.begin(), unique.end());
        std::vector<Floors> floors;
        for (size_t i = 0; i < keys.size(); ++i) {
            Floors value{{{}, i * 100}};
            for (size_t j = 0; j < random() % 10; ++j)
                value.push_back(
                    {static_cast<uint8_t>(j * 25), i * 100 + j + 1});
            floors.push_back(std::move(value));
        }
        const auto entries = MakeEntries(keys, floors);
        Check(entries);
        const auto bytes = BuildBlockTreeTermIndex(entries, 1000000);
        const BlockTreeTermIndexView index(bytes, 1000000);
        for (size_t i = 0; i < 100; ++i) {
            auto key = keys[random() % keys.size()];
            key.push_back(static_cast<char>(random()));
            Lookup(index, entries, key);
        }
    }
}

void
Broken(const Bytes& bytes,
       uint64_t domain = 200,
       milvus::ErrorCode code = milvus::DataFormatBroken) {
    Fails([&] { BlockTreeTermIndexView index(bytes, domain); }, code);
}

void
Corruption() {
    const Floors root{{{}, 100}}, a{{{}, 10}}, b{{{}, 20}};
    const auto valid =
        Index(Node("", root, {{'a', Node("a", a)}, {'b', Node("b", b)}}));

    for (size_t length = 0; length < valid.size(); ++length)
        Broken(Bytes(valid.begin(), valid.begin() + length));

    auto bad = valid;
    bad.push_back(0);
    Broken(bad);

    bad = valid;
    bad[0] = 'X';
    Broken(bad);

    bad = valid;
    bad[6] = 3;
    Broken(bad, 200, milvus::Unsupported);

    bad = valid;
    bad[7] = 1;
    Broken(bad, 200, milvus::Unsupported);

    for (auto [at, width, value] :
         std::array<std::array<uint64_t, 3>, 11>{{{8, 8, 0},
                                                  {8, 8, UINT64_MAX},
                                                  {16, 4, 1},
                                                  {16, 4, UINT32_MAX},
                                                  {20, 2, 257},
                                                  {22, 2, 258},
                                                  {33, 8, 0},
                                                  {33, 8, UINT64_MAX},
                                                  {42, 8, 42},
                                                  {50, 8, 26},
                                                  {75, 8, 26}}}) {
        bad = valid;
        Write(bad, at, value, width);
        Broken(bad);
    }

    bad = valid;
    bad[41] = 'a';
    Broken(bad);  // duplicate child label

    bad = valid;
    bad[66] = 'c';
    Broken(bad);  // edge/label mismatch

    Broken(Index(Node("x", root)));
    Broken(Index(Node("", {}, {{'a', Node("a", a)}, {'b', Node("b", b)}})));
    Broken(Index(Node("", root, {{'a', Node("", a)}})));
    Broken(
        Index(Node("", root, {{'a', Node("a", {}, {{'b', Node("b", b)}})}})));

    Broken(Index(Node("", Floors{{{}, 200}})));
    Broken(Index(Node("", Floors{{{}, 0}, {uint8_t{3}, 0}})));
    Broken(Index(Node("", Floors{{{}, 0}, {uint8_t{3}, 1}, {uint8_t{3}, 2}})));
    Broken(Index(Node("", Floors{{{}, 0}, {uint8_t{4}, 1}, {uint8_t{3}, 2}})));
    Broken(Index(Node("", Floors{{{}, 0}, {uint8_t{3}, 200}})));
    Broken(Index(Node("", Floors{{{}, 0}})), 0);
}

void
InvalidBuilds() {
    const Floors root{{{}, 0}};
    const auto bad = [](const Entries& entries) {
        Fails([&] { BuildBlockTreeTermIndex(entries, 100); },
              milvus::UnexpectedError);
    };

    bad({});
    bad({{"a", root}});
    bad({{"", root}, {"b", root}, {"a", root}});
    bad({{"", root}, {"", root}});
    bad({{"", {}}});
    for (const Floors floors :
         {Floors{{uint8_t{0}, 0}},
          Floors{{{}, 100}},
          Floors{{{}, 0}, {std::nullopt, 1}},
          Floors{{{}, 0}, {uint8_t{2}, 0}},
          Floors{{{}, 0}, {uint8_t{2}, 1}, {uint8_t{1}, 2}},
          Floors(258, {{}, 0})})
        bad({{"", floors}});

    Fails(
        [&] {
            BuildBlockTreeTermIndex(Entries{{"", root}}, 100, nullptr, nullptr);
        },
        milvus::UnexpectedError);

    const auto bytes = BuildBlockTreeTermIndex(Entries{{"", root}}, 100);
    const BlockTreeTermIndexView index(bytes, 100);
    Fails([&] { index.Lookup("").Floor(1); }, milvus::UnexpectedError);
}

void
LifetimeAndFailures() {
    Keys keys{""};
    std::vector<Floors> floors{{{{}, 0}}};
    for (size_t i = 1; i <= 80; ++i) {
        keys.emplace_back(i, 'a');
        floors.push_back({{{}, i}});
    }
    for (size_t i = 0; i < 100; ++i) {
        keys.push_back(std::string("prefix") + static_cast<char>(i));
        floors.push_back({{{}, i * 10}, {uint8_t{127}, i * 10 + 1}});
    }

    const auto entries = MakeEntries(keys, floors);
    const auto bytes = BuildBlockTreeTermIndex(entries, 2000);

    const auto detached = [&] {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        const BlockTreeTermIndexView index(bytes, 2000, &context);
        auto match = index.Lookup(keys.back());
        source.requestCancellation();
        return match;
    }();

    Require(detached.Floor(0) == floors.back()[0],
            "match depends on destroyed View or context");

    const BlockTreeTermIndexView index(bytes, 2000);
    std::array<std::future<void>, 4> tasks;
    for (auto& task : tasks)
        task = std::async(std::launch::async, [&] {
            for (size_t i = 0; i < entries.size(); ++i)
                Lookup(index, entries, entries[i].prefix);
        });
    for (auto& task : tasks) task.get();

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    Fails([&] { BuildBlockTreeTermIndex(entries, 2000, &context); },
          milvus::FollyCancel);
    Fails([&] { BlockTreeTermIndexView cancelled(bytes, 2000, &context); },
          milvus::FollyCancel);
    Fails([&] { index.Lookup("", &context); }, milvus::FollyCancel);

    Trace trace;
    BuildBlockTreeTermIndex(entries, 2000, nullptr, &trace);
    const auto count = trace.calls, peak = trace.peak;
    Require(count && !trace.used, "build scratch retained or not exercised");

    QueryMemoryResource exact(peak, &trace);
    BuildBlockTreeTermIndex(entries, 2000, nullptr, &exact);

    QueryMemoryResource short_budget(peak - 1, &trace);
    Fails(
        [&] { BuildBlockTreeTermIndex(entries, 2000, nullptr, &short_budget); },
        milvus::InsufficientResource);
    Require(!trace.used && !exact.Used() && !short_budget.Used(),
            "scratch budget retained bytes");

    for (size_t i = 0; i < count; ++i) {
        trace.Reset();
        trace.fail_at = i;
        bool failed = false;
        try {
            BuildBlockTreeTermIndex(entries, 2000, nullptr, &trace);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        Require(failed && !trace.used,
                "scratch failure leaked or was swallowed");
        folly::CancellationSource during;
        milvus::OpContext during_context(during.getToken());
        trace.Reset();
        trace.cancel_at = i;
        trace.cancel = &during;
        Fails(
            [&] {
                BuildBlockTreeTermIndex(entries, 2000, &during_context, &trace);
            },
            milvus::FollyCancel);
        Require(!trace.used, "cancelled scratch retained bytes");
    }

    allocations = 0;
    fail_at = 1;
    bool failed = false;
    try {
        BuildBlockTreeTermIndex(entries, 2000);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_at = 0;
    Require(failed, "output allocation failure was swallowed");

    folly::CancellationSource during;
    milvus::OpContext during_context(during.getToken());
    cancel_on_allocation = &during;
    Fails([&] { BuildBlockTreeTermIndex(entries, 2000, &during_context); },
          milvus::FollyCancel);
    cancel_on_allocation = nullptr;

    Check(entries, 2000);
}
}  // namespace

TEST(AvocetBlockTreeTermIndex, Contracts) {
    try {
        Fixtures();
        CompactRouting();
        Shapes();
        RandomIndexes();
        Corruption();
        InvalidBuilds();
        LifetimeAndFailures();
        std::cout << "Mapped term-index fixtures, 180 flat-model trials, "
                     "corruption and allocation checks passed\n";
    } catch (...) {
        fail_at = 0;
        cancel_on_allocation = nullptr;
        throw;
    }
}
