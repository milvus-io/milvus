// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/blocktree/block_tree_dictionary.h"
#include "dictionary/matching/levenshtein_automaton.h"
#include "dictionary/byte_dictionary_view.h"
#include "engine/byte_query.h"
#include "support/fuzzy_oracle.h"
#include "support/query_memory_fixture.h"
#include "base/query_memory.h"
#include <boost/locale/encoding_utf.hpp>
#include <algorithm>
#include <array>
#include <cstring>
#include <iostream>
#include <map>
#include <set>
#include <sys/mman.h>
#include <unistd.h>

namespace {
using namespace avocet::detail;
using Bytes = std::vector<uint8_t>;
using avocet::test::Trace;
constexpr DictionaryDomain kDomain{100000, 1u << 30, {}};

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
        Require(e.get_error_code() == code, "wrong intersection error");
        return;
    }
    throw std::runtime_error("expected intersection failure");
}

std::string
Encode(std::u32string_view text) {
    if (text.empty())
        return {};
    return boost::locale::conv::utf_to_utf<char>(text.data(),
                                                 text.data() + text.size());
}

DictionaryTermMetadata
Singleton(uint32_t doc) {
    return {1, 0, doc, {}};
}

struct Fixture {
    std::vector<std::u32string> words;
    std::vector<std::string> keys;
    std::vector<DictionaryTerm> terms;
    BlockTreeData tree;

    Fixture(std::vector<std::u32string> input) : words(std::move(input)) {
        std::sort(words.begin(), words.end());
        words.erase(std::unique(words.begin(), words.end()), words.end());
        keys.reserve(words.size());
        terms.reserve(words.size());
        for (const auto& word : words) keys.push_back(Encode(word));
        for (size_t i = 0; i < keys.size(); ++i)
            terms.push_back({keys[i],
                             {i % 7 ? 1u : 2u,
                              i * 17,
                              i % 7 ? std::optional<uint32_t>(i) : std::nullopt,
                              {}}});
        tree = BuildBlockTree(terms, kDomain);
    }

    auto
    View() const {
        return BlockTreeDictionaryView(
            tree.bytes, tree.root_offset, tree.terms_index, kDomain);
    }

    void
    Check(std::span<const std::u32string> queries, unsigned edits) const {
        const auto view = View();
        std::vector<LevenshteinAutomaton> automata;
        automata.reserve(queries.size());
        for (const auto& query : queries)
            automata.emplace_back(Encode(query), edits);
        Trace trace;
        {
            auto cursor = view.Intersect(automata, nullptr, &trace);
            for (size_t i = 0; i < words.size(); ++i) {
                bool matches = false;
                for (const auto& query : queries)
                    matches = matches ||
                              avocet::test::Distance(query, words[i]) <= edits;
                if (!matches)
                    continue;
                const auto term = cursor.Next();
                Require(term && term->key == keys[i] &&
                            term->metadata == terms[i].metadata,
                        "intersection differs from independent OR oracle");
            }
            Require(!cursor.Next() && !cursor.Next(),
                    "intersection EOF not stable");
        }
        Require(!trace.used, "intersection retained scratch");
    }
};

void
Independent() {
    std::vector<std::u32string> words{U""};
    size_t begin = 0, end = 1;
    for (unsigned depth = 0; depth < 4; ++depth) {
        for (size_t i = begin; i < end; ++i)
            for (char32_t c : std::u32string_view(U"ab中😀"))
                words.push_back(words[i] + c);
        begin = end;
        end = words.size();
    }

    // Many shared leading UTF-8 bytes force block prefixes ending inside a scalar.
    for (char32_t c = 0x800; c < 0xa00; ++c)
        words.push_back(std::u32string(1, c) + U"xy");

    // Repeated sibling labels straddle child/floor changes, including empty child suffixes.
    words.push_back(U"p");
    for (char32_t c : std::u32string_view(U"ab中😀")) {
        const auto prefix = U"p" + std::u32string(1, c);
        words.push_back(prefix);
        for (char32_t tail = 0x780; tail < 0x880; ++tail)
            words.push_back(prefix + std::u32string(1, tail));
    }

    words.push_back(U"a" + std::u32string(100, U'中'));
    words.push_back(std::u32string{0, 0x10ffff});

    const Fixture fixture(std::move(words));
    const std::array<std::u32string, 1> long_query{U"aaaaaaaaaaaa"};
    Fixture({U"aaaaaaaa", long_query[0], long_query[0] + U"a"})
        .Check(long_query, 2);

    const std::array<std::u32string, 12> queries{U"",
                                                 U"a",
                                                 U"ab",
                                                 U"中a",
                                                 U"😀中",
                                                 U"aba",
                                                 U"\u0811xy",
                                                 U"aa😀",
                                                 U"absent",
                                                 U"p",
                                                 U"pa\u0800",
                                                 U"p😀\u07ff"};

    for (unsigned edits = 0; edits <= 2; ++edits) {
        for (const auto& query : queries)
            fixture.Check(std::span(&query, 1), edits);
        fixture.Check(queries, edits);
        const std::array<std::u32string, 3> duplicate{U"ab", U"ab", U"a"};
        fixture.Check(duplicate, edits);
        fixture.Check({}, edits);
        Fixture({}).Check(queries, edits);
    }
}

void
LeadingByteGaps() {
    std::vector<std::u32string> words{U""};
    std::vector<char32_t> alphabet;
    for (char32_t c = 0; c < 128; ++c) alphabet.push_back(c);
    for (auto c : {0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0x10000, 0x10ffff})
        alphabet.push_back(c);

    for (auto c : alphabet)
        for (size_t length = 1; length <= 4; ++length)
            words.emplace_back(length, c);

    const Fixture fixture(std::move(words));
    const std::array<std::u32string, 8> queries{U"",
                                                std::u32string(1, 0),
                                                U"a",
                                                U"z",
                                                U"\u0080",
                                                U"\u0081",
                                                U"\uffff",
                                                U"\U0010ffff"};

    for (unsigned edits = 0; edits <= 2; ++edits) {
        for (const auto& query : queries)
            fixture.Check(std::span(&query, 1), edits);
        fixture.Check(queries, edits);
    }
}

struct Graph {
    Bytes bytes;

    uint64_t
    Add(std::string_view prefix,
        std::initializer_list<BlockTreeEntry> entries,
        bool last = true) {
        const auto offset = bytes.size();
        const auto encoded = EncodeBlockTreeBlock(
            prefix, {entries.begin(), entries.size()}, offset, kDomain, last);
        bytes.insert(bytes.end(), encoded.begin(), encoded.end());
        return offset;
    }

    Bytes
    Index() const {
        std::map<std::string_view, std::vector<BlockTreeIndexFloor>> groups;
        for (size_t at = 0; at < bytes.size();) {
            const auto rest = std::span(bytes).subspan(at);
            const auto size = BlockTreeBlockEncodedSize(rest);
            const BlockTreeBlockView block(rest.first(size), at, kDomain);
            auto& floors = groups[block.Prefix()];
            std::optional<uint8_t> lead;
            if (!floors.empty())
                lead = static_cast<uint8_t>(
                    block.Iterate().Next()->suffix.front());
            floors.push_back({lead, at});
            at += size;
        }
        std::vector<BlockTreeIndexEntry> entries;
        entries.reserve(groups.size());
        for (const auto& [prefix, floors] : groups)
            entries.push_back({prefix, floors});
        return BuildBlockTreeTermIndex(entries, bytes.size());
    }
};

void
ProtectedPruning() {
    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    for (bool floor : {false, true}) {
        Graph graph;
        const std::string large(page * 3, 'g');
        const auto child =
            floor ? graph.Add("ax", {{"a" + large, Singleton(1)}}, false)
                  : graph.Add(large, {{"w", Singleton(1)}});
        if (floor)
            graph.Add("ax", {{"bz", Singleton(2)}});
        const auto root = graph.Add(
            "",
            {{floor ? std::string_view("ax") : std::string_view(large),
              BlockTreeChild{child}},
             {"z", Singleton(3)}});
        const auto index = graph.Index();
        const auto length = (graph.bytes.size() + page - 1) / page * page;
        auto* mapping = static_cast<uint8_t*>(mmap(nullptr,
                                                   length,
                                                   PROT_READ | PROT_WRITE,
                                                   MAP_PRIVATE | MAP_ANONYMOUS,
                                                   -1,
                                                   0));
        Require(mapping != MAP_FAILED, "mmap failed");

        struct Unmap {
            void* p;
            size_t n;

            ~Unmap() {
                munmap(p, n);
            }
        } unmap{mapping, length};

        std::memcpy(mapping, graph.bytes.data(), graph.bytes.size());
        const BlockTreeDictionaryView view(
            {mapping, graph.bytes.size()}, root, index, kDomain);
        const auto metadata = EncodeBlockTreeDirectory({kDomain.document_count,
                                                        floor ? 3u : 2u,
                                                        graph.bytes.size(),
                                                        0,
                                                        index,
                                                        ByteKeyType::Utf8,
                                                        {}});
        const ByteDictionaryView byte_view(
            metadata, {mapping, graph.bytes.size()}, {}, {}, ByteKeyType::Utf8);
        Require(root > page && mprotect(mapping, page, PROT_NONE) == 0,
                "cannot protect rejected block");
        const LevenshteinAutomaton automaton(floor ? "abz" : "z", 1);
        Trace trace;
        {
            auto cursor =
                view.Intersect(std::span(&automaton, 1), nullptr, &trace);
            const auto found = cursor.Next();
            Require(found && found->key == (floor ? "axbz" : "z"),
                    "pruning returned wrong term");
            Require(!cursor.Next(), "pruning produced extra terms");
        }
        Require(trace.used == 0 && trace.peak < page,
                "rejected long key was materialized");

        // The public query executor must choose intersection, not the old whole-key callback.
        ByteQueryExecutor executor(byte_view, nullptr);
        const std::array<std::string_view, 1> queries{floor ? "abz" : "z"};
        std::vector<uint64_t> bitmap((kDomain.document_count + 63) / 64);
        executor.Fuzzy(queries,
                       1,
                       {bitmap, kDomain.document_count},
                       avocet::ResultMode::Overwrite);
        Require(bitmap[0] == (uint64_t{1} << (floor ? 2 : 3)) &&
                    std::all_of(bitmap.begin() + 1,
                                bitmap.end(),
                                [](auto word) { return word == 0; }),
                "query executor failed protected intersection");
        const std::array<std::string_view, 2> duplicate{queries[0], queries[0]};
        const auto hit = uint64_t{1} << (floor ? 2 : 3);
        for (auto mode : {avocet::ResultMode::Overwrite,
                          avocet::ResultMode::Union,
                          avocet::ResultMode::Intersect}) {
            std::fill(bitmap.begin(), bitmap.end(), 0);
            bitmap[0] = hit | (uint64_t{1} << 5);
            executor.Fuzzy(
                duplicate, 1, {bitmap, kDomain.document_count}, mode);
            Require(bitmap[0] == (mode == avocet::ResultMode::Union
                                      ? hit | (uint64_t{1} << 5)
                                      : hit) &&
                        std::all_of(bitmap.begin() + 1,
                                    bitmap.end(),
                                    [](auto word) { return word == 0; }),
                    "fuzzy result mode or OR dedup changed");
        }
    }
}

void
Resources() {
    std::vector<std::u32string> words;
    for (size_t i = 0; i < 1024; ++i)
        words.push_back(U"abc" + std::u32string(i % 5, U'中') +
                        std::u32string(1, 0x800 + i));

    const Fixture fixture(std::move(words));
    const auto view = fixture.View();
    const std::array<LevenshteinAutomaton, 2> automata{
        LevenshteinAutomaton("abc中", 2), LevenshteinAutomaton("abc", 2)};

    auto run = [&](std::pmr::memory_resource* scratch,
                   milvus::OpContext* context = nullptr) {
        auto cursor = view.Intersect(automata, context, scratch);
        while (cursor.Next()) {
        }
    };

    Trace trace;
    run(&trace);
    const auto calls = trace.calls, peak = trace.peak;
    Require(!trace.used && calls && peak, "invalid scratch measurement");

    for (size_t i = 0; i < calls; ++i) {
        trace.Reset();
        trace.fail_at = i;
        QueryMemoryResource budget(SIZE_MAX, &trace);
        Fails([&] { run(&budget); }, milvus::InsufficientResource);
        Require(!trace.used && !budget.Used(),
                "failed intersection leaked scratch");
        trace.Reset();
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        trace.cancel_at = i;
        trace.cancel = &cancel;
        Fails([&] { run(&trace, &context); }, milvus::FollyCancel);
        Require(!trace.used, "cancelled intersection leaked scratch");
    }

    trace.Reset();
    QueryMemoryResource exact(peak, &trace);
    run(&exact);

    QueryMemoryResource small(peak - 1, &trace);
    Fails([&] { run(&small); }, milvus::InsufficientResource);
    Require(!trace.used, "budget failure leaked");
    Fails([&] { run(nullptr); }, milvus::UnexpectedError);

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    auto cursor = view.Intersect(automata, &context);
    Require(cursor.Next().has_value(), "fixture has no match");

    cancel.requestCancellation();
    Fails([&] { cursor.Next(); }, milvus::FollyCancel);
    Fails([&] { run(&trace, &context); }, milvus::FollyCancel);
}
}  // namespace

TEST(AvocetBlockTreeIntersect, Contracts) {
    Independent();
    LeadingByteGaps();
    ProtectedPruning();
    Resources();
    std::cout << "BlockTree intersection checks passed\n";
}
