// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/matching/levenshtein_automaton.h"
#include "support/fuzzy_oracle.h"
#include "base/query_memory.h"
#include "support/query_memory_fixture.h"
#include <boost/locale/encoding_utf.hpp>
#include <algorithm>
#include <array>
#include <future>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
thread_local size_t allocations = 0;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    ++allocations;
    return __real__Znwm(size);
}

namespace {
using avocet::detail::LevenshteinAutomaton;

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
        Require(e.get_error_code() == code, "wrong automaton error category");
        return;
    }
    throw std::runtime_error("expected automaton failure");
}

std::string
Encode(std::u32string_view text) {
    if (text.empty())
        return {};
    return boost::locale::conv::utf_to_utf<char>(text.data(),
                                                 text.data() + text.size());
}

auto
Advance(const LevenshteinAutomaton& automaton,
        LevenshteinAutomaton::State state,
        std::string_view bytes) {
    const auto bulk = automaton.Advance(state, bytes);
    for (unsigned char byte : bytes) state = automaton.Step(state, byte);
    Require(bulk.state == state && bulk.consumed <= bytes.size(),
            "bulk advance differs from byte transitions");
    Require(!state.Alive() || bulk.consumed == bytes.size(),
            "live bulk advance left unconsumed bytes");
    return state;
}

bool
Matches(const LevenshteinAutomaton& automaton, std::string_view bytes) {
    const bool matched =
        automaton.Accept(Advance(automaton, automaton.Start(), bytes));
    Require(!matched || automaton.MayMatchByteLength(bytes.size()),
            "byte length bound rejected an accepted word");
    return matched;
}

void
CheckRanges(const LevenshteinAutomaton& automaton,
            LevenshteinAutomaton::State state) {
    const auto ranges = automaton.NextRanges(state);
    Require(ranges.count <= ranges.ranges.size(), "range capacity exceeded");

    std::array<bool, 256> accepted{};
    for (size_t i = 0; i < ranges.count; ++i) {
        auto [lo, hi] = ranges.ranges[i];
        Require(lo <= hi, "inverted transition range");
        if (i)
            Require(unsigned(ranges.ranges[i - 1].max) + 1 < lo,
                    "ranges overlap or were not merged");
        for (unsigned byte = lo; byte <= hi; ++byte) accepted[byte] = true;
    }

    for (unsigned byte = 0; byte < 256; ++byte)
        Require(automaton.Step(state, byte).Alive() == accepted[byte],
                "byte ranges disagree with transitions");
}

void
PermissiveRanges() {
    for (const auto& query :
         {std::string{},
          std::string("abcde"),
          std::string(65, 'a'),
          Encode(U"\x7f\x80\x7ff\x800\xd7ff\xe000\x10000\x10ffff")}) {
        for (uint32_t edits : {1u, 2u}) {
            const LevenshteinAutomaton automaton(query, edits);
            const auto ranges = automaton.NextRanges(automaton.Start());
            Require(ranges.count == 2 && ranges.ranges[0].min == 0 &&
                        ranges.ranges[0].max == 0x7f &&
                        ranges.ranges[1].min == 0xc2 &&
                        ranges.ranges[1].max == 0xf4,
                    "initial edit budget omitted a valid UTF-8 lead or "
                    "admitted an invalid one");
            for (const auto prefix : {"",
                                      "x",
                                      "xx",
                                      "ab",
                                      "\xc2",
                                      "\xe0",
                                      "\xed",
                                      "\xed\xa0",
                                      "\xf0\x90",
                                      "\xf4\x8f\xbf",
                                      "\xf4\x90"}) {
                const auto state =
                    Advance(automaton, automaton.Start(), prefix);
                CheckRanges(automaton, state);
            }
        }
    }

    const LevenshteinAutomaton constrained("ab", 1);
    const auto state = Advance(constrained, constrained.Start(), "x");
    Require(state.Alive() && !constrained.Step(state, 'x').Alive(),
            "spent edit budget still admits an arbitrary scalar");
    CheckRanges(constrained, state);

    const auto dead = constrained.Step(state, 'x');
    Require(!dead.Alive() && constrained.NextRanges(dead).count == 0,
            "dead state retained byte ranges");
}

void
Exhaustive() {
    std::vector<std::u32string> words{U""};
    size_t begin = 0, end = 1;
    for (unsigned depth = 0; depth < 4; ++depth) {
        for (size_t i = begin; i < end; ++i)
            for (auto c : std::u32string_view(U"ab中😀"))
                words.push_back(words[i] + c);
        begin = end;
        end = words.size();
    }

    std::vector<std::string> encoded;
    encoded.reserve(words.size());
    for (const auto& word : words) encoded.push_back(Encode(word));

    for (size_t i = 0; i < words.size(); ++i)
        for (unsigned edits = 0; edits <= 2; ++edits) {
            const LevenshteinAutomaton automaton(encoded[i], edits);
            CheckRanges(automaton, automaton.Start());
            for (size_t j = 0; j < words.size(); ++j) {
                const bool expected =
                    avocet::test::Distance(words[i], words[j]) <= edits;
                if (Matches(automaton, encoded[j]) != expected)
                    throw std::runtime_error(
                        "exhaustive OSA mismatch: " + std::to_string(i) + "," +
                        std::to_string(j) + "," + std::to_string(edits));
                if (i % 37 == 0 && j % 19 == 0) {
                    auto state = automaton.Start();
                    for (unsigned char byte : encoded[j]) {
                        state = automaton.Step(state, byte);
                        CheckRanges(automaton, state);
                    }
                }
            }
        }
}

void
Boundaries() {
    for (size_t length : {63u, 64u, 65u}) {
        std::u32string query;
        for (size_t i = 0; i < length; ++i)
            query += std::u32string_view(U"a中b😀\x7f")[i % 5];
        for (size_t at : {size_t{0}, length / 2, length - 1}) {
            auto changed = query;
            changed[at] = 0;
            auto removed = query;
            removed.erase(at, 1);
            auto inserted = query;
            inserted.insert(at, 1, U'z');
            for (unsigned edits = 0; edits <= 2; ++edits) {
                const LevenshteinAutomaton automaton(Encode(query), edits);
                for (const auto& key : {query, changed, removed, inserted})
                    Require(Matches(automaton, Encode(key)) ==
                                (avocet::test::Distance(query, key) <= edits),
                            "word-width boundary differs from OSA oracle");
            }
        }
    }

    const LevenshteinAutomaton length_bound("abcdefghijkl", 2);
    Require(!length_bound.MayMatchByteLength(9) &&
                length_bound.MayMatchByteLength(10) &&
                length_bound.MayMatchByteLength(56) &&
                !length_bound.MayMatchByteLength(57) &&
                !length_bound.MayMatchByteLength(SIZE_MAX),
            "UTF-8 full-key length bounds differ");
    const std::u32string scalars{
        0, 0x7f, 0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0xffff, 0x10000, 0x10ffff};
    for (auto query : scalars)
        for (unsigned edits = 0; edits <= 2; ++edits) {
            const LevenshteinAutomaton automaton(
                Encode(std::u32string(1, query)), edits);
            for (auto key : scalars) {
                const auto bytes = Encode(std::u32string(1, key));
                for (size_t split = 0; split <= bytes.size(); ++split) {
                    const auto saved =
                        Advance(automaton,
                                automaton.Start(),
                                std::string_view(bytes).substr(0, split));
                    CheckRanges(automaton, saved);
                    const auto result =
                        Advance(automaton,
                                saved,
                                std::string_view(bytes).substr(split));
                    Require(
                        automaton.Accept(result) == (query == key || edits > 0),
                        "UTF-8 boundary changed acceptance");

                    // Exploring another branch must not mutate the saved parent state.
                    (void)Advance(automaton, saved, "other branch");
                    Require(result ==
                                Advance(automaton,
                                        saved,
                                        std::string_view(bytes).substr(split)),
                            "state restore changed transition");
                }
            }
        }

    const LevenshteinAutomaton permissive("", 2);
    for (const std::string invalid : {std::string("\x80", 1),
                                      std::string("\xc0\x80", 2),
                                      std::string("\xc1\xbf", 2),
                                      std::string("\xe0\x80\x80", 3),
                                      std::string("\xed\xa0\x80", 3),
                                      std::string("\xf0\x80\x80\x80", 4),
                                      std::string("\xf4\x90\x80\x80", 4),
                                      std::string("\xf5\x80\x80\x80", 4),
                                      std::string("\xff", 1)}) {
        Require(!Advance(permissive, permissive.Start(), invalid).Alive(),
                "invalid UTF-8 retained a live state");
        Fails([&] { LevenshteinAutomaton bad(invalid, 2); },
              milvus::UnexpectedError);
    }

    for (const auto prefix : {"\xc2", "\xe4\xb8", "\xf0\x9f\x98"}) {
        const auto state = Advance(permissive, permissive.Start(), prefix);
        Require(state.Alive() && !permissive.Accept(state),
                "partial scalar accepted or pruned");
        CheckRanges(permissive, state);
    }

    LevenshteinAutomaton moved = LevenshteinAutomaton("ab", 1);
    Require(Matches(moved, "ba"), "adjacent swap is not one edit");

    const LevenshteinAutomaton osa("CA", 2);
    Require(!Matches(osa, "ABC"),
            "OSA changed to unrestricted Damerau distance");
}

void
RandomLong() {
    std::mt19937 random(87172);
    for (size_t trial = 0; trial < 4000; ++trial) {
        const auto length = trial % 4 == 0 ? 64 + random() % 90 : random() % 30;
        std::u32string query;
        query.reserve(length);
        const std::u32string alphabet = U"abc中😀";
        for (size_t i = 0; i < length; ++i)
            query += alphabet[random() % alphabet.size()];

        auto key = query;
        for (size_t i = 0; i < trial % 5; ++i) {
            const auto at = random() % (key.size() + 1);
            switch (random() % 4) {
                case 0:
                    key.insert(key.begin() + at,
                               alphabet[random() % alphabet.size()]);
                    break;
                case 1:
                    if (at < key.size())
                        key.erase(key.begin() + at);
                    break;
                case 2:
                    if (at < key.size())
                        key[at] = alphabet[random() % alphabet.size()];
                    break;
                case 3:
                    if (at + 1 < key.size())
                        std::swap(key[at], key[at + 1]);
                    break;
            }
        }

        const auto distance = avocet::test::Distance(query, key);
        for (unsigned edits = 0; edits <= 2; ++edits) {
            const LevenshteinAutomaton automaton(Encode(query), edits);
            Require(Matches(automaton, Encode(key)) == (distance <= edits),
                    "long/random independent distance mismatch");
        }
    }
}

void
Resources() {
    using avocet::test::Trace;
    Fails([] { LevenshteinAutomaton a("", 3); }, milvus::InvalidParameter);
    Fails([] { LevenshteinAutomaton a("a", 1, nullptr, nullptr); },
          milvus::UnexpectedError);

    folly::CancellationSource cancel;
    cancel.requestCancellation();
    milvus::OpContext context(cancel.getToken());
    Fails([&] { LevenshteinAutomaton a("abc", 1, &context); },
          milvus::FollyCancel);
    const LevenshteinAutomaton cancellable("abc", 1);
    Fails([&] { cancellable.Advance(cancellable.Start(), "abc", &context); },
          milvus::FollyCancel);

    const std::string query(200, 'a');
    Trace trace;
    {
        LevenshteinAutomaton a(query, 2, nullptr, &trace);
        const auto calls = trace.calls;
        trace.fail_at = calls;
        const auto heap_before = allocations;
        for (unsigned i = 0; i < 100; ++i) {
            Require(Matches(a, query), "matching allocated scratch");
            CheckRanges(a, a.Start());
        }
        Require(trace.calls == calls && allocations == heap_before,
                "state operations allocated memory");
        std::array<std::future<bool>, 4> workers;
        for (auto& worker : workers)
            worker = std::async(std::launch::async,
                                [&] { return Matches(a, query); });
        for (auto& worker : workers)
            Require(worker.get(), "immutable concurrent matching failed");
    }
    Require(trace.used == 0, "destroyed automaton leaked memory");

    avocet::detail::QueryMemoryResource too_small(
        query.size() * sizeof(char32_t) - 1, &trace);
    Fails([&] { LevenshteinAutomaton a(query, 2, nullptr, &too_small); },
          milvus::InsufficientResource);
    Require(trace.used == 0 && too_small.Used() == 0,
            "denied query budget leaked");

    trace.Reset();
    trace.fail_at = 0;
    avocet::detail::QueryMemoryResource budget(SIZE_MAX, &trace);
    Fails([&] { LevenshteinAutomaton a(query, 2, nullptr, &budget); },
          milvus::InsufficientResource);
    Require(trace.used == 0 && budget.Used() == 0,
            "failed automaton allocation leaked");

    trace.Reset();
    folly::CancellationSource during;
    milvus::OpContext during_context(during.getToken());
    trace.cancel_at = 0;
    trace.cancel = &during;
    Fails([&] { LevenshteinAutomaton a(query, 2, &during_context, &trace); },
          milvus::FollyCancel);
    Require(trace.used == 0, "cancelled automaton allocation leaked");

    const auto a = [&] {
        milvus::OpContext temporary;
        return LevenshteinAutomaton("中ab", 2, &temporary);
    }();
    Require(Matches(a, "中ba"), "opening context was retained");
}
}  // namespace

TEST(AvocetLevenshteinAutomaton, Contracts) {
    PermissiveRanges();
    Exhaustive();
    Boundaries();
    RandomLong();
    Resources();
    std::cout << "Levenshtein automaton checks passed\n";
}
