// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/byte_dictionary_view.h"
#include "engine/byte_query.h"
#include "support/query_memory_fixture.h"
#include "base/query_memory.h"
#include <algorithm>
#include <array>
#include <future>
#include <map>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <cstring>
#include <sys/mman.h>
#include <unistd.h>

namespace {
thread_local size_t allocations = 0, fail_at = 0, cancel_at = 0;
thread_local folly::CancellationSource* cancellation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    if (allocations == fail_at)
        throw std::bad_alloc();
    if (allocations == cancel_at && cancellation)
        cancellation->requestCancellation();
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
using avocet::test::Trace;
using Terms = std::vector<DictionaryTerm>;
using Keys = std::vector<std::string>;
using Bytes = std::vector<uint8_t>;
constexpr DictionaryDomain kDomain{1024, 10000000, {}};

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
        Require(e.get_error_code() == code, "wrong dictionary error category");
        return;
    }
    throw std::runtime_error("expected dictionary failure");
}

DictionaryTermMetadata
Meta(size_t i, bool positions = false) {
    return {i % 7 == 0 ? 2u : 1u,
            i * 17,
            i % 7 == 0 ? std::nullopt
                       : std::optional(static_cast<uint32_t>(i % 1024)),
            positions ? std::optional<uint64_t>(i * 19) : std::nullopt};
}

Terms
MakeTerms(const Keys& keys, bool positions = false) {
    Terms terms;
    terms.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        terms.push_back({keys[i], Meta(i, positions)});
    return terms;
}

size_t
Check(const Terms& terms, DictionaryDomain domain = kDomain, bool all = true) {
    const auto tree = BuildBlockTree(terms, domain);
    Trace scratch;
    const BlockTreeDictionaryView view(tree.bytes,
                                       tree.root_offset,
                                       tree.terms_index,
                                       domain,
                                       nullptr,
                                       &scratch);

    Require(!scratch.used && view.TermCount() == terms.size(),
            "dictionary retained scratch or lost terms");

    size_t blocks = 0, count = 0;
    for (size_t offset = 0; offset < tree.bytes.size();) {
        const auto remaining = std::span(tree.bytes).subspan(offset);
        const auto length = BlockTreeBlockEncodedSize(remaining);
        const BlockTreeBlockView block(remaining.first(length), offset, domain);
        Require(block.EntryCount() <= 48, "builder exceeded block capacity");
        count += block.TermCount();
        ++blocks;
        offset += length;
    }
    Require(count == terms.size(), "physical terms duplicated or missing");

    const size_t before = allocations;
    for (size_t i = 0; i < terms.size();
         i += all ? 1 : std::max(size_t{1}, terms.size() / 64))
        Require(view.Find(terms[i].key) == terms[i].metadata,
                "dictionary lookup differs from input model");
    if (!terms.empty())
        Require(view.Find(terms.back().key) == terms.back().metadata,
                "last key missing");
    Require(allocations == before, "dictionary lookup allocated heap memory");

    for (size_t i = 0; i < 100; ++i) {
        std::string key(1, static_cast<char>(i * 31));
        key += "missing";
        const auto found =
            std::lower_bound(terms.begin(),
                             terms.end(),
                             key,
                             [](const auto& term, std::string_view value) {
                                 return term.key.compare(value) < 0;
                             });
        const auto expected = found != terms.end() && found->key == key
                                  ? std::optional(found->metadata)
                                  : std::nullopt;
        Require(view.Find(key) == expected,
                "missing-key lookup differs from flat model");
    }

    for (size_t stride : {1u, 3u, 17u}) {
        auto cursor = view.Select({});
        size_t visited = 0, expected = stride - 1;
        const KeyFilter filter = [&](std::string_view key) {
            Require(visited < terms.size() && key == terms[visited].key,
                    "filter did not receive each complete key in order");
            return KeyFilterResult{++visited % stride == 0};
        };
        while (const auto term = cursor.Next({}, filter)) {
            Require(expected < terms.size() &&
                        term->key == terms[expected].key &&
                        term->metadata == terms[expected].metadata,
                    "filtered metadata differs from input model");
            expected += stride;
        }
        Require(visited == terms.size() && expected >= terms.size(),
                "filter lost terms");
    }

    if (!terms.empty()) {
        for (size_t ordinal : {terms.size() / 2, terms.size() - 1}) {
            const auto rejected = terms[ordinal].key.substr(0, 3);
            if (rejected.empty())
                continue;
            auto cursor = view.Select({});
            size_t expected = 0;
            const KeyFilter filter = [&](std::string_view key) {
                return key.starts_with(rejected)
                           ? KeyFilterResult{false, rejected.size()}
                           : KeyFilterResult{true};
            };
            while (const auto term = cursor.Next({}, filter)) {
                while (expected < terms.size() &&
                       terms[expected].key.starts_with(rejected))
                    ++expected;
                Require(expected < terms.size() &&
                            term->key == terms[expected].key &&
                            term->metadata == terms[expected].metadata,
                        "prefix-pruned traversal differs from flat model");
                ++expected;
            }
            while (expected < terms.size() &&
                   terms[expected].key.starts_with(rejected))
                ++expected;
            Require(expected == terms.size(),
                    "prefix-pruned traversal ended early");
        }
    }
    return blocks;
}

void
FixturesAndShapes() {
    const Terms single{{"a", {1, 0, 7, {}}}};
    const Bytes expected{
        3, 0, 0, 0, 0, 2, 0, 0, 0, 1, 0, 2, 0, 2, 'a', 1, 0, 7};

    const auto tree = BuildBlockTree(single, {10, 0, {}});
    Require(tree.root_offset == 0 && tree.bytes == expected,
            "BlockTree single-leaf fixture differs");

    BlockTreeDictionaryView view(expected, 0, tree.terms_index, {10, 0, {}});
    Require(view.TermCount() == 1 && view.Find("a") == single[0].metadata &&
                !view.Find("b"),
            "single-leaf query differs");

    Check({}, {0, 0, {}});
    Check({}, {0, 0, 0});
    Check({{"", {1, 0, 0, {}}}}, {1, 0, {}});
    for (size_t count : {24u, 25u, 48u, 49u, 50u, 255u, 256u}) {
        Keys keys;
        keys.reserve(count);
        for (size_t i = 0; i < count; ++i)
            keys.push_back(std::string("p") + static_cast<char>(i));
        Check(MakeTerms(keys));
    }

    Keys broad;
    for (size_t first = 0; first < 256; ++first)
        for (size_t second = 0; second < 26; ++second)
            broad.push_back(std::string(1, static_cast<char>(first)) +
                            static_cast<char>(second));
    Require(Check(MakeTerms(broad), kDomain, false) > 256,
            "broad tree did not form child groups and floors");

    Keys mixed{"", "a", "aa", "ab", "b"};
    for (size_t i = 0; i < 70; ++i)
        mixed.push_back(std::string("branch") + static_cast<char>(i));
    mixed.push_back("z");
    std::sort(mixed.begin(), mixed.end());
    Check(MakeTerms(mixed));
    Check(MakeTerms(mixed, true), {1024, 10000000, 10000000});

    std::string chain(5000, 'a');
    Terms chain_terms;
    chain_terms.reserve(chain.size());
    for (size_t i = 1; i <= chain.size(); ++i)
        chain_terms.push_back({std::string_view(chain).substr(0, i), Meta(i)});

    const auto count = Check(chain_terms, kDomain, false);
    Require(count <= chain.size() / 24 + 2,
            "prefix chain generated one block per character");

    const std::string shared((1 << 20) + 3, 'q');
    Keys long_keys;
    for (size_t i = 0; i < 50; ++i)
        long_keys.push_back(shared + static_cast<char>(i));

    const auto long_terms = MakeTerms(long_keys);
    Trace scratch;
    const auto long_tree =
        BuildBlockTree(long_terms, kDomain, nullptr, &scratch);

    Require(!scratch.used && scratch.peak < 16384,
            "long shared prefix expanded per-byte builder state");

    const BlockTreeDictionaryView long_view(
        long_tree.bytes, long_tree.root_offset, long_tree.terms_index, kDomain);
    for (const auto& term : long_terms)
        Require(long_view.Find(term.key) == term.metadata,
                "long prefix lookup differs");

    const Keys binary{"",
                      std::string(1, '\0'),
                      std::string("\0x", 2),
                      std::string("\xe4\xb8\xad", 3),
                      std::string(1, static_cast<char>(0xff))};
    Check(MakeTerms(binary));
}

void
RandomTrees() {
    std::mt19937_64 random(571892);
    for (size_t trial = 0; trial < 120; ++trial) {
        std::set<std::string> unique;
        const size_t count = 50 + random() % 750;
        while (unique.size() < count) {
            std::string key(trial % 8, 'p');
            const size_t length = 1 + random() % 12;
            for (size_t i = 0; i < length; ++i)
                key.push_back(static_cast<char>(random() % 32));
            unique.insert(std::move(key));
        }
        const Keys keys(unique.begin(), unique.end());
        Check(MakeTerms(keys, trial % 2),
              {1024,
               10000000,
               trial % 2 ? std::optional<uint64_t>(10000000) : std::nullopt});
    }
}

// Logical validation sees complete real terms, never routing prefixes or duplicate floors.
void
KeyValidation() {
    Keys keys{"", "a"};
    for (size_t i = 0; i < 256; ++i)
        for (size_t j = 0; j < 26; ++j)
            keys.push_back("branch" + std::string(1, static_cast<char>(i)) +
                           static_cast<char>(j));

    const auto terms = MakeTerms(keys);
    const auto tree = BuildBlockTree(terms, kDomain);
    std::map<std::string, size_t> visits;
    Trace scratch;

    {
        const BlockTreeDictionaryView view(
            tree.bytes,
            tree.root_offset,
            tree.terms_index,
            kDomain,
            nullptr,
            &scratch,
            [&](std::string_view prefix, std::string_view suffix) {
                ++visits[std::string(prefix) + std::string(suffix)];
            });
        Require(view.TermCount() == keys.size(), "validated key count differs");
    }

    Require(!scratch.used && visits.size() == keys.size(),
            "validator saw routing entries or retained scratch");
    for (const auto& key : keys)
        Require(visits.at(key) == 1,
                "validator skipped or repeated a real key");

    for (const size_t stop : {size_t{1}, keys.size() / 2, keys.size()}) {
        size_t seen = 0;
        Fails(
            [&] {
                const BlockTreeDictionaryView view(
                    tree.bytes,
                    tree.root_offset,
                    tree.terms_index,
                    kDomain,
                    nullptr,
                    &scratch,
                    [&](std::string_view, std::string_view) {
                        if (++seen == stop)
                            throw milvus::SegcoreError(milvus::DataFormatBroken,
                                                       "injected key failure");
                    });
            },
            milvus::DataFormatBroken);
        Require(seen == stop && !scratch.used,
                "key failure was swallowed or leaked scratch");
        seen = 0;
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());

        Fails(
            [&] {
                const BlockTreeDictionaryView view(
                    tree.bytes,
                    tree.root_offset,
                    tree.terms_index,
                    kDomain,
                    &context,
                    &scratch,
                    [&](std::string_view, std::string_view) {
                        if (++seen == stop)
                            source.requestCancellation();
                    });
            },
            milvus::FollyCancel);
        Require(seen == stop && !scratch.used,
                "key cancellation was ignored or leaked scratch");
    }
}

Bytes
RootIndex(uint64_t bytes, uint64_t root) {
    const std::array<BlockTreeIndexFloor, 1> floors{
        {{std::nullopt, root == UINT64_MAX ? 0 : root}}};
    const std::array<BlockTreeIndexEntry, 1> entries{{{"", floors}}};
    return BuildBlockTreeTermIndex(entries,
                                   std::max(bytes, floors[0].offset + 1));
}

struct Graph {
    Bytes bytes;

    Bytes
    Index() const {
        std::map<std::string_view, std::vector<BlockTreeIndexFloor>> groups;
        for (size_t offset = 0; offset < bytes.size();) {
            const auto rest = std::span(bytes).subspan(offset);
            const auto length = BlockTreeBlockEncodedSize(rest);
            if (length > rest.size())
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "truncated graph fixture");
            const BlockTreeBlockView block(rest.first(length), offset, kDomain);
            auto& floors = groups[block.Prefix()];
            std::optional<uint8_t> lead;
            if (!floors.empty()) {
                const auto first = block.Iterate().Next();
                if (!first || first->suffix.empty())
                    throw milvus::SegcoreError(
                        milvus::DataFormatBroken,
                        "empty graph fixture floor boundary");
                lead = static_cast<uint8_t>(first->suffix.front());
            }
            floors.push_back({lead, offset});
            offset += length;
        }
        std::vector<BlockTreeIndexEntry> entries;
        for (const auto& [prefix, floors] : groups)
            entries.push_back({prefix, floors});
        return BuildBlockTreeTermIndex(entries, bytes.size());
    }

    uint64_t
    Add(std::string_view prefix,
        std::initializer_list<BlockTreeEntry> entries,
        bool last = true) {
        const auto offset = bytes.size();
        const auto block =
            EncodeBlockTreeBlock(prefix,
                                 std::span(entries.begin(), entries.size()),
                                 offset,
                                 kDomain,
                                 last);
        bytes.insert(bytes.end(), block.begin(), block.end());
        return offset;
    }
};

DictionaryTermMetadata
Singleton(uint32_t doc = 0) {
    return {1, 0, doc, {}};
}

void
Broken(const Graph& graph, uint64_t root) {
    Trace scratch;
    auto index = RootIndex(graph.bytes.size(), root);

    // Keep matching mappings when testing locally valid blocks with malformed graph relationships.
    try {
        index = graph.Index();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == milvus::DataFormatBroken ||
                    error.get_error_code() == milvus::UnexpectedError,
                "unexpected fixture index failure");
    }

    Fails(
        [&] {
            BlockTreeDictionaryView view(
                graph.bytes, root, index, kDomain, nullptr, &scratch);
        },
        milvus::DataFormatBroken);
    Require(!scratch.used, "invalid graph retained validation scratch");
}

void
Corruption() {
    Graph valid;
    auto a = valid.Add("a", {{"", Singleton(0)}});
    auto b = valid.Add("b", {{"", Singleton(1)}});
    auto root =
        valid.Add("", {{"a", BlockTreeChild{a}}, {"b", BlockTreeChild{b}}});

    const auto valid_index = valid.Index();
    BlockTreeDictionaryView view(valid.bytes, root, valid_index, kDomain);

    Require(view.TermCount() == 2 && view.Find("a") == Singleton(0) &&
                view.Find("b") == Singleton(1),
            "hand-built tree differs");

    for (size_t length = 0; length < valid.bytes.size(); ++length) {
        Graph short_graph{
            Bytes(valid.bytes.begin(), valid.bytes.begin() + length)};
        Broken(short_graph, root);
    }

    Broken(valid, root + 1);
    Broken(valid, a);
    Broken(valid, UINT64_MAX);

    Trace root_scratch;
    Fails(
        [&] {
            BlockTreeDictionaryView invalid(valid.bytes,
                                            UINT64_MAX,
                                            valid_index,
                                            kDomain,
                                            nullptr,
                                            &root_scratch);
        },
        milvus::DataFormatBroken);
    Require(!root_scratch.calls,
            "out-of-range root allocated validation frontier");

    Graph trailing = valid;
    trailing.bytes.push_back(0);
    Broken(trailing, root);

    Graph prefix = valid;
    prefix.bytes[13] = 'z';
    Broken(prefix, root);

    Graph orphan;
    orphan.Add("z", {{"", Singleton()}});
    a = orphan.Add("a", {{"", Singleton()}});
    root = orphan.Add("", {{"a", BlockTreeChild{a}}});
    Broken(orphan, root);

    Graph duplicate;
    a = duplicate.Add("a", {{"", Singleton()}});
    duplicate.Add("b", {{"", Singleton()}});
    root =
        duplicate.Add("", {{"a", BlockTreeChild{a}}, {"b", BlockTreeChild{a}}});
    Broken(duplicate, root);

    Graph interior;
    a = interior.Add("a", {{"", Singleton()}});
    root = interior.Add("", {{"a", BlockTreeChild{a + 1}}});
    Broken(interior, root);

    Graph reversed;
    b = reversed.Add("b", {{"", Singleton()}});
    a = reversed.Add("a", {{"", Singleton()}});
    root =
        reversed.Add("", {{"a", BlockTreeChild{a}}, {"b", BlockTreeChild{b}}});
    Broken(reversed, root);

    Graph wrong_root;
    root = wrong_root.Add("nonempty", {{"", Singleton()}});
    Broken(wrong_root, root);

    Graph empty_child;
    empty_child.Add("", {});
    root = empty_child.Add("", {{"a", BlockTreeChild{0}}});
    Broken(empty_child, root);

    Graph floors;
    a = floors.Add("a", {{"x", Singleton(0)}}, false);
    b = floors.Add("a", {{"y", Singleton(1)}});
    root = floors.Add("", {{"a", BlockTreeChild{a}}});

    const auto floor_index = floors.Index();
    BlockTreeDictionaryView floor_view(
        floors.bytes, root, floor_index, kDomain);
    Require(floor_view.Find("ay") == Singleton(1),
            "valid child floor chain failed");

    Graph middle{Bytes(floors.bytes.begin(), floors.bytes.begin() + root)};
    root = middle.Add("", {{"a", BlockTreeChild{b}}});
    Broken(middle, root);

    Graph no_last;
    no_last.Add("", {{"a", Singleton()}}, false);
    Broken(no_last, 0);

    Graph floor_prefix;
    floor_prefix.Add("", {{"a", Singleton()}}, false);
    floor_prefix.Add("b", {{"c", Singleton()}});
    Broken(floor_prefix, 0);

    Graph same_lead;
    same_lead.Add("", {{"aa", Singleton()}}, false);
    same_lead.Add("", {{"ab", Singleton()}});
    Broken(same_lead, 0);

    Graph overlap;
    a = overlap.Add("a", {{"", Singleton()}});
    root = overlap.Add("", {{"a", BlockTreeChild{a}}}, false);
    overlap.Add("", {{"ab", Singleton()}});
    Broken(overlap, root);

    Graph cycle;
    cycle.Add("a", {{"", Singleton()}}, false);
    cycle.Add("a", {{"b", BlockTreeChild{0}}});
    root = cycle.Add("", {{"a", BlockTreeChild{0}}});
    Broken(cycle, root);

    Graph wrong_domain;
    root = wrong_domain.Add("", {{"a", Meta(0)}});
    Fails(
        [&] {
            BlockTreeDictionaryView invalid(
                wrong_domain.bytes,
                root,
                RootIndex(wrong_domain.bytes.size(), root),
                {1, 100, {}});
        },
        milvus::DataFormatBroken);
}

// Parent floors may mix terms and children while consuming only a frontier suffix.
void
FrontierConsumption() {
    Graph graph;
    const auto a = graph.Add("a", {{"", Singleton(0)}});
    const auto ba = graph.Add("ba", {{"", Singleton(1)}});
    const auto bc = graph.Add("bc", {{"", Singleton(3)}});
    const auto b =
        graph.Add("b", {{"a", BlockTreeChild{ba}}, {"b", Singleton(2)}}, false);
    graph.Add("b", {{"c", BlockTreeChild{bc}}, {"d", Singleton(4)}});
    const auto c = graph.Add("c", {{"", Singleton(5)}});
    const auto root = graph.Add(
        "", {{"a", BlockTreeChild{a}}, {"b", BlockTreeChild{b}}}, false);
    graph.Add("", {{"c", BlockTreeChild{c}}, {"d", Singleton(6)}});

    const auto index = graph.Index();
    const BlockTreeDictionaryView view(graph.bytes, root, index, kDomain);
    const std::array<std::string_view, 7> keys{
        "a", "ba", "bb", "bc", "bd", "c", "d"};

    Require(view.TermCount() == keys.size(), "mixed parent term count differs");
    for (size_t i = 0; i < keys.size(); ++i)
        Require(view.Find(keys[i]) == Singleton(i),
                "mixed parent lookup differs");

    auto cursor = view.Select({});
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto term = cursor.Next();
        Require(term && term->key == keys[i] && term->metadata == Singleton(i),
                "mixed parent range differs");
    }
    Require(!cursor.Next(), "mixed parent range has extra terms");

    Graph middle;
    const auto ma = middle.Add("a", {{"", Singleton()}});
    middle.Add("b", {{"", Singleton()}});
    const auto mc = middle.Add("c", {{"", Singleton()}});
    auto broken_root =
        middle.Add("", {{"a", BlockTreeChild{ma}}, {"c", BlockTreeChild{mc}}});
    Broken(middle, broken_root);

    Graph trailing;
    const auto ta = trailing.Add("a", {{"", Singleton()}});
    trailing.Add("b", {{"", Singleton()}});
    broken_root = trailing.Add("", {{"a", BlockTreeChild{ta}}});
    Broken(trailing, broken_root);

    Graph exhausted;
    const auto ea = exhausted.Add("a", {{"", Singleton()}});
    broken_root = exhausted.Add("", {{"a", BlockTreeChild{ea}}}, false);
    exhausted.Add("", {{"b", BlockTreeChild{ea}}});
    Broken(exhausted, broken_root);
}

void
IndexBinding() {
    using Floors = std::vector<BlockTreeIndexFloor>;
    using Entries = std::vector<BlockTreeIndexEntry>;
    Graph graph;
    const auto a = graph.Add("a", {{"x", Singleton(1)}}, false);
    const auto ay = graph.Add("a", {{"y", Singleton(2)}});
    const auto root =
        graph.Add("", {{"a", BlockTreeChild{a}}, {"z", Singleton(3)}});
    const Floors root_floors{{{}, root}}, a_floors{{{}, a}, {uint8_t{'y'}, ay}};

    const auto good = graph.Index();
    const BlockTreeDictionaryView view(graph.bytes, root, good, kDomain);
    Require(view.Find("ax") == Singleton(1) &&
                view.Find("ay") == Singleton(2) &&
                view.Find("z") == Singleton(3) && !view.Find("a") &&
                !view.Find("az"),
            "bound floors differ");

    const auto bad = [&](const Entries& entries) {
        const auto index = BuildBlockTreeTermIndex(entries, graph.bytes.size());
        Fails(
            [&] {
                BlockTreeDictionaryView invalid(
                    graph.bytes, root, index, kDomain);
            },
            milvus::DataFormatBroken);
    };

    const Floors wrong_root{{{}, 0}};
    bad({{"", wrong_root}, {"a", a_floors}});
    bad({{"", root_floors}});                   // missing child group
    bad({{"", root_floors}, {"b", a_floors}});  // same offset, wrong prefix
    bad({{"", root_floors},
         {"a", a_floors},
         {"ax", a_floors}});  // extra overlapping group

    for (const Floors floors :
         {Floors{{{}, a + 1},
                 {uint8_t{'y'}, ay}},  // first floor points into a real block
          Floors{{{}, a}},             // missing floor
          Floors{{{}, a},
                 {uint8_t{'x'},
                  ay}},  // valid byte boundary, wrong dictionary boundary
          Floors{{{}, a},
                 {uint8_t{'y'}, ay + 1}},  // in-range offset, not a block start
          Floors{{{}, a},
                 {uint8_t{'y'}, ay},
                 {uint8_t{'z'}, root}}})  // extra floor
        bad({{"", root_floors}, {"a", floors}});

    Graph other;
    const auto b = other.Add("b", {{"x", Singleton(1)}}, false);
    other.Add("b", {{"y", Singleton(2)}});
    other.Add("", {{"b", BlockTreeChild{b}}, {"z", Singleton(3)}});
    const auto wrong = other.Index();
    Fails(
        [&] {
            BlockTreeDictionaryView invalid(graph.bytes, root, wrong, kDomain);
        },
        milvus::DataFormatBroken);
    Fails(
        [&] {
            BlockTreeDictionaryView invalid(graph.bytes, root, {}, kDomain);
        },
        milvus::DataFormatBroken);
}

void
DirectBlockAccess() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    const std::string prefix(page * 3, 'g');
    Graph graph;
    const auto leaf = graph.Add(prefix, {{"w", Singleton(6)}}, false);
    graph.Add(prefix, {{"x", Singleton(7)}});
    const auto root = graph.Add("", {{prefix, BlockTreeChild{leaf}}});
    const auto index = graph.Index();

    const size_t length = (graph.bytes.size() + page - 1) / page * page;
    void* mapping = mmap(nullptr,
                         length,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(mapping != MAP_FAILED, "dictionary mmap failed");

    struct Unmap {
        void* data;
        size_t size;

        ~Unmap() {
            munmap(data, size);
        }
    } unmap{mapping, length};

    std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
    Require(mprotect(mapping, length, PROT_READ) == 0,
            "dictionary readonly protection failed");

    const BlockTreeDictionaryView view(
        {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
        root,
        index,
        kDomain);

    const size_t protected_offset = (root + page - 1) / page * page;
    Require(protected_offset + page <= graph.bytes.size(),
            "parent lacks an isolated page");
    Require(mprotect(static_cast<uint8_t*>(mapping) + protected_offset,
                     page,
                     PROT_NONE) == 0,
            "parent protection failed");
    Require(mprotect(mapping, page, PROT_NONE) == 0,
            "earlier floor protection failed");

    // Immutable bytes are unchanged; parent traversal or an earlier-floor scan now faults.
    Require(view.Find(prefix + "x") == Singleton(7) && !view.Find(prefix + "y"),
            "direct leaf lookup differs");
}

void
LazyMetadata() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    // Header + prefix + two two-byte suffix records end exactly at a page boundary.
    const std::string prefix(page - kBlockTreeBlockHeaderBytes - 4, 'g');
    Graph graph;
    const auto leaf =
        graph.Add(prefix, {{"a", Singleton(6)}, {"b", Singleton(7)}});
    const auto root = graph.Add("", {{prefix, BlockTreeChild{leaf}}});
    const auto index = graph.Index();
    const size_t length = (graph.bytes.size() + page - 1) / page * page;
    void* mapping = mmap(nullptr,
                         length,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(mapping != MAP_FAILED, "metadata mmap failed");

    struct Unmap {
        void* data;
        size_t size;

        ~Unmap() {
            munmap(data, size);
        }
    } unmap{mapping, length};

    std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
    Require(mprotect(mapping, length, PROT_READ) == 0,
            "metadata readonly protection failed");

    const std::span<const uint8_t> bytes(static_cast<const uint8_t*>(mapping),
                                         graph.bytes.size());
    const BlockTreeBlockView block(bytes.first(root), 0, kDomain);
    const BlockTreeDictionaryView view(bytes, root, index, kDomain);
    const auto directory = EncodeBlockTreeDirectory({kDomain.document_count,
                                                     2,
                                                     graph.bytes.size(),
                                                     0,
                                                     index,
                                                     ByteKeyType::Utf8,
                                                     {}});
    const ByteDictionaryView byte_view(
        directory, bytes, {}, {}, ByteKeyType::Utf8);

    const auto lower = prefix + "a", upper = prefix + "z";
    const avocet::Range<std::string_view> range{{{lower, true}},
                                                {{upper, true}}};

    Require(view.Find(prefix + "b") == Singleton(7),
            "metadata fixture lookup differs");
    Require(
        mprotect(static_cast<uint8_t*>(mapping) + page, page, PROT_NONE) == 0,
        "metadata protection failed");

    // Opening validated the unchanged bytes; rejected terms must never touch stats/meta.
    Require(!block.FindEntry(prefix + "c"), "missing block term found");
    Require(!view.Find(prefix + "c"), "missing dictionary term found");

    size_t checked = 0;
    const KeyFilter reject = [&](std::string_view key) {
        Require(key == prefix + (checked == 0 ? "a" : "b"),
                "filtered key order differs");
        ++checked;
        return KeyFilterResult{false};
    };

    auto cursor = byte_view.Select(range);
    Require(!cursor.Next(reject) && checked == 2,
            "rejected terms were decoded or skipped");
    Require(
        mprotect(static_cast<uint8_t*>(mapping) + page, page, PROT_READ) == 0,
        "metadata unprotection failed");

    auto resumed = byte_view.Select(range);
    const KeyFilter second = [&](std::string_view key) {
        return KeyFilterResult{key == prefix + "b"};
    };

    const auto term = resumed.Next(second);
    Require(term && term->key == prefix + "b" && term->min_docid == 7 &&
                term->max_docid == 7,
            "deferred metadata lost term position");
    Require(!resumed.Next(second), "filtered cursor did not end");
}

void
RejectedPrefixes() {
    const Keys keys{"aa", "ab", "ac", "b", "ba", "c"};
    const auto terms = MakeTerms(keys, true);
    const DictionaryDomain domain{1024, 10000000, 10000000};

    const auto tree = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView view(
        tree.bytes, tree.root_offset, tree.terms_index, domain);

    auto cursor = view.Select({});
    size_t checked = 0;
    const KeyFilter reject_a = [&](std::string_view key) {
        ++checked;
        return key.starts_with("a") ? KeyFilterResult{false, 1}
                                    : KeyFilterResult{true};
    };

    const auto term = cursor.Next({}, reject_a);
    Require(term && term->key == "b" && term->metadata == terms[3].metadata,
            "prefix rejection lost delta state");
    Require(checked == 2, "rejected prefix was matched again");

    const auto next = cursor.Next();
    Require(next && next->key == "ba" && next->metadata == terms[4].metadata,
            "prefix rejection leaked into the next call");

    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    const std::string prefix(page - 18, 'g');
    Graph graph;
    const auto leaf = graph.Add(prefix, {{"w", Singleton(6)}}, false);
    const auto second_floor = graph.Add(prefix, {{"x", Singleton(7)}});
    Require(second_floor == page, "floor fixture is not page aligned");
    const auto root =
        graph.Add("", {{prefix, BlockTreeChild{leaf}}, {"z", Singleton(8)}});
    const auto index = graph.Index();

    const size_t length = (graph.bytes.size() + page - 1) / page * page;
    void* mapping = mmap(nullptr,
                         length,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(mapping != MAP_FAILED, "prefix mmap failed");

    struct Unmap {
        void* data;
        size_t size;

        ~Unmap() {
            munmap(data, size);
        }
    } unmap{mapping, length};

    std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
    Require(mprotect(mapping, length, PROT_READ) == 0,
            "prefix readonly protection failed");

    const BlockTreeDictionaryView mapped(
        {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
        root,
        index,
        kDomain);
    Require(
        mprotect(static_cast<uint8_t*>(mapping) + page, page, PROT_NONE) == 0,
        "rejected floor protection failed");

    auto pruned = mapped.Select({});
    checked = 0;
    const KeyFilter reject_group = [&](std::string_view key) {
        ++checked;
        return key.starts_with(prefix) ? KeyFilterResult{false, prefix.size()}
                                       : KeyFilterResult{true};
    };

    const auto accepted = pruned.Next({}, reject_group);
    Require(accepted && accepted->key == "z" &&
                accepted->metadata == Singleton(8) && checked == 2,
            "rejected group was revisited or parent progress was lost");
    Require(!pruned.Next({}, reject_group), "pruned cursor did not finish");
}

void
PrefixComparisonPageBoundary() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    for (size_t width : {1u, 2u, 3u, 4u, 5u, 6u, 7u, 8u, 9u, 16u}) {
        for (bool matches : {false, true}) {
            std::string stem(width, '\0');
            for (size_t i = 1; i < width; i += 2)
                stem[i] = static_cast<char>(0xff);
            auto first = stem, second = stem;
            if (matches) {
                first += 'a';
                second += 'b';
            } else {
                first.back() = 0x7f;
                second.back() = static_cast<char>(0x80);
            }
            const std::string prefix(
                page - kBlockTreeBlockHeaderBytes - 2 * (1 + first.size()),
                'g');
            Graph graph;
            const auto leaf = graph.Add(
                prefix, {{first, Singleton(6)}, {second, Singleton(7)}});
            const auto root = graph.Add("", {{prefix, BlockTreeChild{leaf}}});
            const auto index = graph.Index();
            const size_t length = (graph.bytes.size() + page - 1) / page * page;
            void* mapping = mmap(nullptr,
                                 length,
                                 PROT_READ | PROT_WRITE,
                                 MAP_PRIVATE | MAP_ANONYMOUS,
                                 -1,
                                 0);
            Require(mapping != MAP_FAILED, "prefix comparison mmap failed");

            struct Unmap {
                void* data;
                size_t size;

                ~Unmap() {
                    munmap(data, size);
                }
            } unmap{mapping, length};

            std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
            Require(mprotect(mapping, length, PROT_READ) == 0,
                    "prefix comparison readonly protection failed");
            const BlockTreeDictionaryView view(
                {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
                root,
                index,
                kDomain);
            const auto lower = prefix + first,
                       upper = matches ? prefix + second : lower;
            const avocet::Range<std::string_view> range{{{lower, true}},
                                                        {{upper, true}}};
            Require(mprotect(static_cast<uint8_t*>(mapping) + page,
                             page,
                             PROT_NONE) == 0,
                    "prefix comparison guard protection failed");

            // The final suffix ends at the page boundary; its stats and the root cannot be read.
            auto cursor = view.Select(range);
            size_t checked = 0;
            const KeyFilter reject = [&](std::string_view key) {
                Require(key == lower,
                        "prefix comparison checked an excluded or out-of-range "
                        "key");
                ++checked;
                return KeyFilterResult{false, prefix.size() + width};
            };
            Require(!cursor.Next({}, reject) && checked == 1,
                    "prefix comparison changed matches");
        }
    }
}

void
BoundedRejectedPrefixes() {
    Keys keys;
    for (char group : {'a', 'b'})
        for (size_t i = 0; i < 128; ++i)
            keys.push_back(std::string(1, group) + static_cast<char>(i / 4) +
                           static_cast<char>(i % 4));

    const auto terms = MakeTerms(keys, true);
    const DictionaryDomain domain{1024, 10000000, 10000000};
    const auto tree = BuildBlockTree(terms, domain);
    const BlockTreeDictionaryView view(
        tree.bytes, tree.root_offset, tree.terms_index, domain);

    for (size_t lower : {0u, 31u, 127u, 128u, 254u}) {
        for (size_t upper : {0u, 32u, 127u, 129u, 255u}) {
            for (bool inclusive : {false, true}) {
                const avocet::Range<std::string_view> range{
                    {{keys[lower], inclusive}}, {{keys[upper], inclusive}}};
                const auto rejected =
                    std::string_view(keys[std::min(lower + 1, keys.size() - 1)])
                        .substr(0, 2);
                const KeyFilter filter = [&](std::string_view key) {
                    return key.starts_with(rejected)
                               ? KeyFilterResult{false, rejected.size()}
                               : KeyFilterResult{true};
                };
                auto cursor = view.Select(range);
                for (const auto& expected : terms) {
                    const auto low = expected.key.compare(keys[lower]),
                               high = expected.key.compare(keys[upper]);
                    if (low < 0 || high > 0 ||
                        (!inclusive && (low == 0 || high == 0)) ||
                        expected.key.starts_with(rejected))
                        continue;
                    const auto term = cursor.Next({}, filter);
                    Require(term && term->key == expected.key &&
                                term->metadata == expected.metadata,
                            "bounded prefix rejection differs from flat model");
                }
                Require(!cursor.Next({}, filter),
                        "bounded prefix rejection returned an extra term");
            }
        }
    }
}

void
LongRejectedSuffixes() {
    for (size_t length : {65536u, 65537u, 1048579u}) {
        const std::string prefix(length, 'a');
        auto other = prefix;
        other.back() = 'b';
        const Keys keys{prefix + "x", prefix + "y", other + "z", "z"};
        const auto terms = MakeTerms(keys, true);
        const DictionaryDomain domain{1024, 10000000, 10000000};

        const auto tree = BuildBlockTree(terms, domain);
        const BlockTreeBlockView root(
            std::span(tree.bytes).subspan(tree.root_offset),
            tree.root_offset,
            domain);
        Require(root.Prefix().empty() && root.EntryCount() == keys.size(),
                "long suffix fixture did not keep keys in one root block");

        const BlockTreeDictionaryView view(
            tree.bytes, tree.root_offset, tree.terms_index, domain);

        auto cursor = view.Select({});
        size_t checked = 0;
        const KeyFilter filter = [&](std::string_view key) {
            ++checked;
            return key.starts_with(prefix)
                       ? KeyFilterResult{false, prefix.size()}
                       : KeyFilterResult{true};
        };

        for (size_t ordinal : {2u, 3u}) {
            const auto term = cursor.Next({}, filter);
            Require(term && term->key == keys[ordinal] &&
                        term->metadata == terms[ordinal].metadata,
                    "long rejected suffix changed matches or metadata");
        }

        Require(!cursor.Next({}, filter) && checked == 3,
                "long rejected suffix was matched again");
    }
}

void
RejectedPrefixBytes() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    const std::string prefix(page * 3, 'g');
    Graph graph;
    const auto leaf =
        graph.Add(prefix, {{"aa", Singleton(6)}, {"ab", Singleton(7)}});
    const auto root =
        graph.Add("", {{prefix, BlockTreeChild{leaf}}, {"z", Singleton(8)}});
    const auto index = graph.Index();

    for (size_t extra : {0u, 1u}) {
        const size_t length = (graph.bytes.size() + page - 1) / page * page;
        void* mapping = mmap(nullptr,
                             length,
                             PROT_READ | PROT_WRITE,
                             MAP_PRIVATE | MAP_ANONYMOUS,
                             -1,
                             0);
        Require(mapping != MAP_FAILED, "prefix ancestry mmap failed");

        struct Unmap {
            void* data;
            size_t size;

            ~Unmap() {
                munmap(data, size);
            }
        } unmap{mapping, length};

        std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
        Require(mprotect(mapping, length, PROT_READ) == 0,
                "prefix ancestry protection failed");
        const BlockTreeDictionaryView view(
            {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
            root,
            index,
            kDomain);
        auto cursor = view.Select({});
        size_t checked = 0;
        const KeyFilter filter = [&](std::string_view key) {
            ++checked;
            if (key.starts_with(prefix)) {
                // The complete key has been copied; subsequent pruning needs no ancestor prefix bytes.
                Require(mprotect(static_cast<uint8_t*>(mapping) + page,
                                 page,
                                 PROT_NONE) == 0,
                        "ancestor prefix protection failed");
                return KeyFilterResult{false, prefix.size() + extra};
            }
            return KeyFilterResult{true};
        };
        const auto term = cursor.Next({}, filter);
        Require(term && term->key == "z" && term->metadata == Singleton(8) &&
                    checked == 2,
                "prefix ancestry pruning changed matches");
        Require(!cursor.Next({}, filter),
                "prefix ancestry cursor did not finish");
    }

    const BlockTreeDictionaryView view(graph.bytes, root, index, kDomain);
    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    auto cursor = view.Select({}, &context);
    const KeyFilter cancel = [&](std::string_view) {
        source.requestCancellation();
        return KeyFilterResult{false, prefix.size()};
    };
    Fails([&] { cursor.Next({}, cancel); }, milvus::FollyCancel);
}

void
SubtreePruning() {
    const auto page_size = sysconf(_SC_PAGESIZE);
    Require(page_size > 0, "page size unavailable");
    const size_t page = static_cast<size_t>(page_size);

    const std::string prefix(page * 3, 'g');
    Graph graph;
    const auto leaf = graph.Add(prefix, {{"w", Singleton(6)}}, false);
    graph.Add(prefix, {{"x", Singleton(7)}});
    const auto root =
        graph.Add("", {{prefix, BlockTreeChild{leaf}}, {"z", Singleton(8)}});
    const auto index = graph.Index();

    const size_t length = (graph.bytes.size() + page - 1) / page * page;
    void* mapping = mmap(nullptr,
                         length,
                         PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS,
                         -1,
                         0);
    Require(mapping != MAP_FAILED, "subtree mmap failed");

    struct Unmap {
        void* data;
        size_t size;

        ~Unmap() {
            munmap(data, size);
        }
    } unmap{mapping, length};

    std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
    Require(mprotect(mapping, length, PROT_READ) == 0,
            "subtree readonly protection failed");

    const BlockTreeDictionaryView view(
        {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
        root,
        index,
        kDomain);

    const auto metadata = EncodeBlockTreeDirectory({kDomain.document_count,
                                                    3,
                                                    graph.bytes.size(),
                                                    0,
                                                    index,
                                                    ByteKeyType::Utf8,
                                                    {}});
    const ByteDictionaryView byte_view(
        metadata,
        {static_cast<const uint8_t*>(mapping), graph.bytes.size()},
        {},
        {},
        ByteKeyType::Utf8);
    auto check = [&] {
        size_t checked = 0;
        auto reject = [&](std::string_view key) {
            Require(key == prefix, "unexpected subtree prefix");
            ++checked;
            return false;
        };
        auto cursor = view.Select({});
        const auto term = cursor.Next(reject);
        Require(term && term->key == "z" && term->metadata == Singleton(8),
                "rejected subtree was enumerated");
        Require(!cursor.Next(reject) && checked == 1,
                "subtree predicate was skipped or repeated");
    };

    check();
    Require(root >= page, "root shares protected child page");
    Require(mprotect(mapping, page, PROT_NONE) == 0,
            "subtree protection failed");
    check();  // Reading even the rejected child's header now faults.

    ByteQueryExecutor executor(byte_view, nullptr);
    std::vector<uint64_t> like_output((kDomain.document_count + 63) / 64);
    executor.Filter(avocet::Pattern{avocet::PatternKind::Like, "z%"},
                    {like_output, kDomain.document_count},
                    avocet::ResultMode::Overwrite);

    Require(like_output[0] == (uint64_t{1} << 8) &&
                std::all_of(like_output.begin() + 1,
                            like_output.end(),
                            [](uint64_t word) { return word == 0; }),
            "LIKE read an excluded subtree or returned wrong rows");

    const std::array<std::string_view, 1> queries{"z"};
    for (uint32_t distance : {1u, 2u}) {
        std::vector<uint64_t> output((kDomain.document_count + 63) / 64);
        executor.Fuzzy(queries,
                       distance,
                       {output, kDomain.document_count},
                       avocet::ResultMode::Overwrite);
        Require(output[0] == (uint64_t{1} << 8) &&
                    std::all_of(output.begin() + 1,
                                output.end(),
                                [](uint64_t word) { return word == 0; }),
                "fuzzy subtree traversal returned wrong rows");
    }
}

void
InvalidBuilds() {
    const Terms duplicate{{"a", Singleton()}, {"a", Singleton()}};
    const Terms reversed{{"b", Singleton()}, {"a", Singleton()}};
    const Terms prefix{{"ab", Singleton()}, {"a", Singleton()}};
    for (const auto* terms : {&duplicate, &reversed, &prefix})
        Fails([&] { BuildBlockTree(*terms, kDomain); },
              milvus::UnexpectedError);
    Fails(
        [] {
            BuildBlockTree(Terms{{"a", {0, 0, {}, {}}}}, kDomain);
        },
        milvus::UnexpectedError);
    Fails(
        [] {
            BuildBlockTree({}, {(uint64_t{1} << 32) + 1, 0, {}});
        },
        milvus::UnexpectedError);
    Fails([] { BuildBlockTree({}, kDomain, nullptr, nullptr); },
          milvus::UnexpectedError);
}

void
LifetimeAndFailures() {
    std::string chain(300, 'x');
    Terms terms;
    terms.reserve(chain.size());
    for (size_t i = 1; i <= chain.size(); ++i)
        terms.push_back({std::string_view(chain).substr(0, i), Meta(i)});

    const auto tree = BuildBlockTree(terms, kDomain);

    std::optional<BlockTreeDictionaryView> detached;
    {
        Trace scratch;
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        detached.emplace(tree.bytes,
                         tree.root_offset,
                         tree.terms_index,
                         kDomain,
                         &context,
                         &scratch);
        Require(!scratch.used, "open retained scratch");
        source.requestCancellation();
    }

    Require(detached->Find(chain) == terms.back().metadata,
            "View retained open context or scratch");

    std::array<std::future<void>, 4> readers;
    for (auto& reader : readers)
        reader = std::async(std::launch::async, [&] {
            for (size_t i = 0; i < terms.size(); ++i)
                Require(detached->Find(terms[i].key) == terms[i].metadata,
                        "concurrent tree query differs");
        });
    for (auto& reader : readers) reader.get();

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    Fails([&] { BuildBlockTree(terms, kDomain, &context); },
          milvus::FollyCancel);
    Fails(
        [&] {
            BlockTreeDictionaryView view(tree.bytes,
                                         tree.root_offset,
                                         tree.terms_index,
                                         kDomain,
                                         &context);
        },
        milvus::FollyCancel);
    Fails([&] { detached->Find("", &context); }, milvus::FollyCancel);
    Fails(
        [&] {
            BlockTreeDictionaryView view(tree.bytes,
                                         tree.root_offset,
                                         tree.terms_index,
                                         kDomain,
                                         nullptr,
                                         nullptr);
        },
        milvus::UnexpectedError);

    Keys wide_keys;
    for (size_t i = 0; i < 64; ++i)
        for (size_t j = 0; j < 25; ++j)
            wide_keys.push_back(std::string(1, static_cast<char>(i * 4)) +
                                static_cast<char>(j));

    const auto wide_terms = MakeTerms(wide_keys);
    const auto wide_tree = BuildBlockTree(wide_terms, kDomain);

    for (bool build : {false, true}) {
        auto action = [&](std::pmr::memory_resource* scratch,
                          milvus::OpContext* ctx = nullptr) {
            if (build)
                (void)BuildBlockTree(terms, kDomain, ctx, scratch);
            else
                (void)BlockTreeDictionaryView(wide_tree.bytes,
                                              wide_tree.root_offset,
                                              wide_tree.terms_index,
                                              kDomain,
                                              ctx,
                                              scratch);
        };

        Trace trace;
        action(&trace);
        const auto count = trace.calls, peak = trace.peak;
        Require(count && !trace.used, "scratch was not exercised or retained");
        QueryMemoryResource exact(peak, &trace);
        action(&exact);
        Require(!exact.Used() && !trace.used,
                "exact scratch budget retained bytes");
        QueryMemoryResource short_budget(peak - 1, &trace);
        Fails([&] { action(&short_budget); }, milvus::InsufficientResource);
        Require(!short_budget.Used() && !trace.used,
                "failed scratch budget retained bytes");

        for (size_t i = 0; i < count; ++i) {
            trace.Reset();
            trace.fail_at = i;
            bool failed = false;
            try {
                action(&trace);
            } catch (const std::bad_alloc&) {
                failed = true;
            }
            Require(failed && !trace.used,
                    "scratch allocation failure leaked or was swallowed");
            trace.Reset();
            action(&trace);
            Require(!trace.used, "scratch retry leaked");
            folly::CancellationSource during;
            milvus::OpContext during_context(during.getToken());
            trace.Reset();
            trace.cancel_at = i;
            trace.cancel = &during;
            Fails([&] { action(&trace, &during_context); },
                  milvus::FollyCancel);
            Require(!trace.used, "cancelled scratch retained bytes");
        }
    }

    const auto before = allocations;
    BuildBlockTree(terms, kDomain);
    const auto count = allocations - before;

    for (size_t i = 1; i <= count; ++i) {
        allocations = 0;
        fail_at = i;
        bool failed = false;
        try {
            BuildBlockTree(terms, kDomain);
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        fail_at = 0;
        Require(failed, "ordinary allocation failure was swallowed");
        folly::CancellationSource during;
        milvus::OpContext during_context(during.getToken());
        allocations = 0;
        cancel_at = i;
        cancellation = &during;
        Fails([&] { BuildBlockTree(terms, kDomain, &during_context); },
              milvus::FollyCancel);
        cancel_at = 0;
        cancellation = nullptr;
    }

    Check(terms, kDomain, false);
}
}  // namespace

TEST(AvocetBlockTreeDictionary, Contracts) {
    try {
        PrefixComparisonPageBoundary();
        BoundedRejectedPrefixes();
        LongRejectedSuffixes();
        RejectedPrefixBytes();
        RejectedPrefixes();
        LazyMetadata();
        SubtreePruning();
        KeyValidation();
        FrontierConsumption();
        IndexBinding();
        DirectBlockAccess();
        FixturesAndShapes();
        RandomTrees();
        Corruption();
        InvalidBuilds();
        LifetimeAndFailures();
        std::cout << "BlockTree construction, 120 random trees, malformed "
                     "graphs and resource failures passed\n";
    } catch (...) {
        fail_at = cancel_at = 0;
        cancellation = nullptr;
        throw;
    }
}
