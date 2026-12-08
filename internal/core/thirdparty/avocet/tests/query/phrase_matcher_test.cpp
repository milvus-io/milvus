// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/position_reads.h"
#include <gtest/gtest.h>

#include "query/phrase_matcher.h"
#include "query/phrase_query.h"
#include "position/position_list.h"
#include "posting/posting_list.h"
#include "position/cached_positions.h"
#include "support/position_driver.h"
#include "position/document_positions.h"
#include "storage/query_batch.h"
#include "base/query_memory.h"
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include <array>
#include <functional>
#include <iostream>
#include <random>

namespace {
thread_local bool reject_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
class GuardMemoryResource final : public std::pmr::memory_resource {
 public:
    void*
    do_allocate(size_t bytes, size_t alignment) override {
        if (reject_allocation)
            throw std::bad_alloc();
        return std::pmr::new_delete_resource()->allocate(bytes, alignment);
    }

    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
    }

    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

using namespace avocet;
using namespace avocet::detail;
using avocet::test::OpenPositionCursor;
using Lists = std::vector<std::vector<uint32_t>>;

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
        Require(e.get_error_code() == code, "wrong error category");
        return;
    }
    throw std::runtime_error("expected failure");
}

// Enumerate all choices, without assuming ordered assignments for repeated terms.
bool
Model(const Lists& lists,
      const std::vector<size_t>& terms,
      const std::vector<uint32_t>& offsets,
      uint32_t slop) {
    if (terms.empty())
        return false;

    std::vector<uint32_t> selected(terms.size());
    const auto enumerate =
        [&](auto&& self, size_t index, int64_t low, int64_t high) -> bool {
        if (index == terms.size())
            return uint64_t(high - low) <= slop;

        for (auto raw : lists[terms[index]]) {
            bool used = false;
            for (size_t j = 0; j < index; ++j)
                if (terms[j] == terms[index] && selected[j] == raw)
                    used = true;
            if (used)
                continue;

            selected[index] = raw;
            const int64_t adjusted = int64_t(raw) - offsets[index];
            if (self(self,
                     index + 1,
                     index ? std::min(low, adjusted) : adjusted,
                     index ? std::max(high, adjusted) : adjusted))
                return true;
        }
        return false;
    };

    return enumerate(enumerate, 0, 0, 0);
}

// Model two-occurrence disk groups; record the groups actually needed by Seek.
struct TracedPositionCursor {
    std::span<const uint32_t> values;
    size_t current = 0;
    std::vector<size_t> reads;
    static inline size_t batches = 0;
    bool plan_continuations = true;

    const uint32_t*
    SeekBuffered(uint32_t) const noexcept {
        return nullptr;
    }

    bool
    HasLazyGroups() const noexcept {
        return values.size() > 2;
    }

    std::optional<uint32_t>
    Seek(uint32_t target) {
        const auto found =
            std::lower_bound(values.begin() + current, values.end(), target);
        current = found - values.begin();
        if (found == values.end())
            return std::nullopt;

        const auto group = current / 2;
        if (HasLazyGroups() && (reads.empty() || reads.back() != group))
            reads.push_back(group);
        return *found;
    }

    bool
    NeedsGroup(uint32_t target) const noexcept {
        return plan_continuations && HasLazyGroups() &&
               current < values.size() && target <= values.back() &&
               (reads.empty() ||
                target > values[std::min<size_t>(reads.back() * 2 + 1,
                                                 values.size() - 1)]);
    }

    std::optional<uint32_t>
    SeekUpperBound(uint32_t minimum, uint32_t maximum) const {
        if (current == values.size() || maximum > values.back())
            return std::nullopt;
        if (!HasLazyGroups())
            return values.back();

        const auto first =
            std::lower_bound(values.begin() + current, values.end(), minimum) -
            values.begin();
        const auto last =
            std::lower_bound(values.begin() + current, values.end(), maximum) -
            values.begin();
        if (first / 2 != last / 2)
            return std::nullopt;
        return values[std::min<size_t>(first / 2 * 2 + 1, values.size() - 1)];
    }

    static void
    SeekBatch(std::span<TracedPositionCursor> cursors,
              std::span<const std::optional<uint32_t>> targets,
              std::span<std::optional<uint32_t>> results,
              std::pmr::memory_resource&) {
        ++batches;
        for (size_t i = 0; i < cursors.size(); ++i)
            results[i] =
                targets[i] ? cursors[i].Seek(*targets[i]) : std::nullopt;
    }
};

// Exercise both query operations while preserving the traced reference seek.
struct TracedReads {
    size_t& requests;

    std::optional<uint32_t>
    operator()(TracedPositionCursor& cursor, uint32_t target) const {
        return cursor.Seek(target);
    }

    void
    operator()(std::span<TracedPositionCursor> cursors,
               std::span<const std::optional<uint32_t>> targets,
               std::span<std::optional<uint32_t>> results,
               std::pmr::memory_resource& memory) const {
        ++requests;
        TracedPositionCursor::SeekBatch(cursors, targets, results, memory);
    }
};

bool
Run(const Lists& lists,
    const std::vector<size_t>& ids,
    const std::vector<uint32_t>& offsets,
    uint32_t slop) {
    const std::array<std::string_view, 3> names{"a", "b", "c"};
    std::vector<std::string_view> terms;
    std::vector<std::vector<uint8_t>> bytes;
    for (auto id : ids) {
        terms.push_back(names[id]);
        bytes.push_back(EncodePositionList(lists[id]));
    }

    GuardMemoryResource memory;
    PhraseMatcher matcher(terms, offsets, slop, nullptr, &memory);
    for (int repeat = 0; repeat < 2; ++repeat) {
        std::vector<PositionCursor> cursors;
        cursors.reserve(ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            const auto& values = lists[ids[i]];
            cursors.emplace_back(
                bytes[i], values.size(), values.empty() ? 0 : values.back());
        }

        reject_allocation = true;
        const bool actual = matcher.Matches(std::span(cursors), nullptr);
        reject_allocation = false;
        Require(actual == Model(lists, ids, offsets, slop),
                "phrase disagrees with exhaustive assignment model");

        if (repeat == 1) {
            std::vector<TracedPositionCursor> primed, plain;
            primed.reserve(ids.size());
            plain.reserve(ids.size());
            for (const auto id : ids) {
                primed.push_back({lists[id]});
                plain.push_back({lists[id]});
                plain.back().plan_continuations = false;
            }

            size_t requests = 0;
            const auto batches = TracedPositionCursor::batches;
            const TracedReads read_batch{requests};
            matcher.PrimePositions(std::span(primed), nullptr, read_batch);
            Require(matcher.Matches(std::span(primed), nullptr, read_batch) ==
                        actual,
                    "query-owned priming changed exhaustive assignment result");
            Require(TracedPositionCursor::batches == batches + requests,
                    "matching bypassed query-owned batch operation");
            Require(matcher.Matches(std::span(plain), nullptr) == actual,
                    "traced cursors changed exhaustive assignment result");
            for (size_t i = 0; i < ids.size(); ++i)
                Require(primed[i].reads == plain[i].reads,
                        "priming changed required body groups");

            if (ids.size() >= 2) {
                struct Posting {
                    std::optional<uint32_t>
                    Seek(uint32_t target) {
                        return target == 0 ? std::optional<uint32_t>(0)
                                           : std::nullopt;
                    }
                };

                const auto check = [&]<bool SplitLoops>() {
                    std::vector<Posting> postings(ids.size());
                    std::array<uint64_t, 1> bitmap{};
                    AddPhraseMatches<PositionCursor, SplitLoops>(
                        std::span(postings),
                        0,
                        matcher,
                        [&]<bool, bool>(auto& positions,
                                        size_t i,
                                        uint64_t minimum,
                                        uint32_t) {
                            const auto& values = lists[ids[i]];
                            if (values.size() < minimum)
                                return false;
                            positions.emplace_back(
                                bytes[i],
                                values.size(),
                                values.empty() ? 0 : values.back());
                            return true;
                        },
                        bitmap,
                        std::nullopt,
                        nullptr);
                    Require(
                        (bitmap[0] != 0) == actual,
                        "frequency pruning disagrees with exhaustive model");
                };

                check.template operator()<false>();
                check.template operator()<true>();
            }

            return actual;
        }
    }
    return false;
}

// The third clause overshoots both earlier groups; their next groups are certain.
void
ExactContinuationBatch() {
    // Two-value fake groups force both followers to cross a boundary in the same matching round.
    const Lists lists{{0, 1, 10, 12}, {3, 4, 11, 14}, {10, 12}};
    const std::array<std::string_view, 3> terms{"z", "x", "y"};
    const std::array<uint32_t, 3> offsets{2, 0, 1};
    PhraseMatcher matcher(terms, offsets, 0, nullptr);
    std::array<TracedPositionCursor, 3> cursors{
        {{lists[2]}, {lists[0]}, {lists[1]}}};
    size_t requests = 0;
    const TracedReads read_batch{requests};
    const auto before = TracedPositionCursor::batches;

    Require(matcher.Matches(std::span(cursors), nullptr, read_batch),
            "continuation fixture did not match");
    Require(requests == 1, "exact continuation bypassed query batch operation");
    Require(TracedPositionCursor::batches == before + 1,
            "exact continuation did not batch its two proven groups");
    Require(cursors[1].reads == std::vector<size_t>{0, 1} &&
                cursors[2].reads == std::vector<size_t>{0, 1},
            "continuation changed required body groups");
    Run(lists, {2, 0, 1}, {2, 0, 1}, 0);

    // The first clause overshoots the third; the other two must catch up.
    const Lists later{{1, 2, 11, 13}, {3, 4, 12, 15}, {0, 10}};
    PhraseMatcher after_left(terms, offsets, 0, nullptr);
    std::array<TracedPositionCursor, 3> following{
        {{later[1]}, {later[2]}, {later[0]}}};
    const auto before_left = TracedPositionCursor::batches;

    Require(after_left.Matches(std::span(following), nullptr, read_batch),
            "left-overshoot fixture did not match");
    Require(requests == 2,
            "left-overshoot continuation bypassed query batch operation");
    Require(TracedPositionCursor::batches == before_left + 1,
            "left overshoot did not batch its two proven groups");
    Run(later, {1, 2, 0}, {2, 0, 1}, 0);

    const auto skipped = [&](const Lists& values) {
        PhraseMatcher plain(std::array<std::string_view, 3>{"a", "b", "c"},
                            std::array<uint32_t, 3>{0, 0, 0},
                            0,
                            nullptr);
        std::array<TracedPositionCursor, 3> selected{
            {{values[0]}, {values[1]}, {values[2]}}};
        const auto batches = TracedPositionCursor::batches;
        Require(plain.Matches(std::span(selected), nullptr),
                "uncertain continuation fixture did not match");
        Require(TracedPositionCursor::batches == batches,
                "uncertain or unnecessary continuation was primed");
        Run(values, {0, 1, 2}, {0, 0, 0}, 0);
    };

    skipped({{0, 1, 10, 12}, {2, 3, 9, 10, 13, 14}, {8, 10}});
    skipped({{0, 1, 8, 12}, {8, 9, 20, 21}, {8, 10}});
    Run({{0, 1, UINT32_MAX - 2, UINT32_MAX},
         {2, 3, UINT32_MAX - 1, UINT32_MAX},
         {8, UINT32_MAX}},
        {0, 1, 2},
        {0, 1, 2},
        0);

    std::mt19937 random(84119);
    for (size_t trial = 0; trial < 3000; ++trial) {
        Lists values(3);
        for (auto& list : values) {
            list.resize(random() % 13);
            for (auto& value : list) value = random() % 64;
            std::sort(list.begin(), list.end());
        }

        const std::vector<size_t> ids{random() % 3, random() % 3, random() % 3};
        Run(values,
            ids,
            {uint32_t(random() % 12),
             uint32_t(random() % 12),
             uint32_t(random() % 12)},
            0);
    }
}

void
Exhaustive() {
    for (unsigned a = 0; a < 8; ++a)
        for (unsigned b = 0; b < 8; ++b) {
            Lists lists(2);
            for (uint32_t p = 0; p < 3; ++p) {
                if (a & (1u << p))
                    lists[0].push_back(p);
                if (b & (1u << p))
                    lists[1].push_back(p);
            }

            for (size_t n = 0, patterns = 1; n <= 3; ++n, patterns *= 6)
                for (size_t code = 0; code < patterns; ++code) {
                    auto bits = code;
                    std::vector<size_t> terms(n);
                    std::vector<uint32_t> offsets(n);
                    for (size_t i = 0; i < n; ++i) {
                        terms[i] = bits % 2;
                        bits /= 2;
                        offsets[i] = bits % 3;
                        bits /= 3;
                    }

                    for (uint32_t slop = 0; slop <= 3; ++slop)
                        Run(lists, terms, offsets, slop);
                }
        }

    std::mt19937 rng(1729);
    for (size_t trial = 0; trial < 3000; ++trial) {
        Lists lists(3);
        for (auto& list : lists) {
            list.resize(rng() % 5);
            for (auto& p : list) p = rng() % 12;
            std::sort(list.begin(), list.end());
        }

        const size_t n = rng() % 6;
        std::vector<size_t> terms(n);
        std::vector<uint32_t> offsets(n);
        for (size_t i = 0; i < n; ++i) {
            terms[i] = rng() % 3;
            offsets[i] = rng() % 10;
        }

        Run(lists, terms, offsets, rng() % 12);
    }

    Require(TracedPositionCursor::batches > 0,
            "assignment oracle did not exercise batched priming");
}

void
Edges() {
    Require(Run({{0}, {1}, {2}}, {0, 1, 2}, {0, 1, 2}, 0),
            "exact phrase missed");
    Require(!Run({{1}, {0}}, {0, 1}, {0, 1}, 1) &&
                Run({{1}, {0}}, {0, 1}, {0, 1}, 2),
            "transposition slop differs");
    Require(!Run({{0, 0}}, {0, 0}, {0, 1}, UINT32_MAX),
            "duplicate position reused");
    Require(Run({{0, 1}}, {0, 0}, {0, 1}, 0), "repeated term missed");
    Require(!Run({{0, 0, 1}}, {0, 0}, {2, 2}, 0),
            "equal-offset repeated term reused a position");

    Require(Run({{0}, {4}}, {1, 0}, {UINT32_MAX, UINT32_MAX - 4}, 0),
            "large reordered offsets missed");
    Require(!Run({{UINT32_MAX}, {UINT32_MAX}}, {0, 1}, {0, 1}, 0),
            "exact target overflowed");
    Require(!Run({{UINT32_MAX}}, {0, 0}, {0, 1}, UINT32_MAX),
            "max position reused/overflowed");
    Run({{0, UINT32_MAX}, {0, UINT32_MAX}},
        {0, 1, 0},
        {UINT32_MAX, 0, 0},
        UINT32_MAX);
    Run({{UINT32_MAX}, {UINT32_MAX}}, {0, 1}, {0, UINT32_MAX}, UINT32_MAX - 1);
    Run({{UINT32_MAX}, {UINT32_MAX}}, {0, 1}, {0, UINT32_MAX}, UINT32_MAX);

    const auto before = TracedPositionCursor::batches;
    Require(Run({{0, 1, 2, 3}, {0, 1, 2, 3}}, {0, 1, 0}, {0, 0, 0}, 1),
            "equal-offset slop repetition missed");
    Require(TracedPositionCursor::batches > before,
            "equal-offset slop repetition skipped proven groups");

    const auto before_tail = TracedPositionCursor::batches;
    Require(Run({{0, 1, 2, 3}, {0, 1, 4, 5}}, {0, 1}, {0, 4}, 1),
            "slop tail-group phrase missed");
    Require(TracedPositionCursor::batches > before_tail,
            "slop planning ignored its known target minimum");
    Run({{0, 0, UINT32_MAX - 1, UINT32_MAX}, {0, 1, UINT32_MAX}},
        {0, 1, 0},
        {UINT32_MAX, 0, UINT32_MAX},
        UINT32_MAX);

    Lists many(2);
    many[0].resize(65536);
    many[1] = {65535};
    for (uint32_t i = 0; i < many[0].size(); ++i) many[0][i] = i;

    // Avoid the Cartesian helper for a large repeated list; one final anchor selects it.
    Require(Run(many, {0, 1}, {0, 0}, 0), "long list seek missed");
}

void
PrimeFailures() {
    const std::array<uint32_t, 4> values{0, 1, 2, 3};
    const std::array<std::string_view, 2> terms{"a", "b"};
    const std::array<uint32_t, 2> offsets{0, 0};
    GuardMemoryResource memory;
    PhraseMatcher plan(terms, offsets, 0, nullptr, &memory);
    std::array<TracedPositionCursor, 2> cursors{{{values}, {values}}};

    Fails([&] { plan.PrimePositions(std::span(cursors).first(1), nullptr); },
          milvus::UnexpectedError);

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    Fails([&] { plan.PrimePositions(std::span(cursors), &context); },
          milvus::FollyCancel);

    bool rejected = false;
    reject_allocation = true;
    try {
        plan.PrimePositions(std::span(cursors), nullptr);
    } catch (const std::bad_alloc&) {
        rejected = true;
    }
    reject_allocation = false;
    Require(rejected && cursors[0].reads.empty() && cursors[1].reads.empty(),
            "priming read groups before scratch allocation succeeded");

    plan.PrimePositions(std::span(cursors), nullptr);
    Require(plan.Matches(std::span(cursors), nullptr),
            "plan could not retry after priming failure");

    PhraseMatcher slop(terms, offsets, 1, nullptr, &memory);
    std::array<TracedPositionCursor, 2> skipped{{{values}, {values}}};
    const auto before = TracedPositionCursor::batches;
    rejected = false;
    reject_allocation = true;
    try {
        slop.PrimePositions(std::span(skipped), nullptr);
    } catch (const std::bad_alloc&) {
        rejected = true;
    }
    reject_allocation = false;
    Require(rejected && skipped[0].reads.empty() && skipped[1].reads.empty(),
            "slop priming read before scratch admission");

    slop.PrimePositions(std::span(skipped), nullptr);
    Require(TracedPositionCursor::batches == before + 1 &&
                skipped[0].reads.size() == 1 && skipped[1].reads.size() == 1,
            "slop query did not batch its proven first groups");
    Require(slop.Matches(std::span(skipped), nullptr),
            "slop priming changed matching");

    PhraseMatcher repeated(std::array<std::string_view, 2>{"a", "a"},
                           offsets,
                           1,
                           nullptr,
                           &memory);
    std::array<TracedPositionCursor, 2> single{{{values}, {values}}};

    reject_allocation = true;
    repeated.PrimePositions(std::span(single), nullptr);
    reject_allocation = false;
    Require(single[0].reads.empty() && single[1].reads.empty(),
            "single-cursor pair primed independent positions");
}

struct Stub {
    std::function<std::optional<uint32_t>(uint32_t)> action;

    std::optional<uint32_t>
    Seek(uint32_t target) {
        return action(target);
    }
};

void
SingleCursorPairExecution() {
    struct Posting {
        size_t seeks = 0;
        uint32_t document = 0;

        std::optional<uint32_t>
        Seek(uint32_t target) {
            ++seeks;
            document = target;
            return target < 5 ? std::optional(target) : std::nullopt;
        }
    };

    struct Case {
        std::array<uint32_t, 2> offsets;
        uint32_t slop;
        bool repeated, single;
    };

    const std::array<Case, 10> cases{
        {{{0, 1}, 0, true, true},
         {{1, 0}, 0, true, true},
         {{7, 0}, 6, true, true},
         {{0, 0}, 1, true, true},
         {{0, UINT32_MAX}, UINT32_MAX - 1, true, true},
         {{UINT32_MAX, 0}, UINT32_MAX, true, true},
         {{0, 7}, 5, true, false},
         {{0, 0}, 0, true, false},
         {{0, 1}, 0, false, false},
         {{0, 1}, UINT32_MAX, false, false}}};
    const Lists rows{{0}, {0, 0}, {0, 1}, {1, 3}, {UINT32_MAX - 1, UINT32_MAX}};
    std::array<std::vector<uint8_t>, 5> bytes;
    for (size_t i = 0; i < rows.size(); ++i)
        bytes[i] = EncodePositionList(rows[i]);

    for (const auto& test : cases)
        for (size_t lead : {0, 1})
            for (uint64_t admitted : {31, 22}) {
                PhraseMatcher matcher(
                    std::array<std::string_view, 2>{"a",
                                                    test.repeated ? "a" : "b"},
                    test.offsets,
                    test.slop,
                    nullptr);

                uint64_t expected = 0;
                size_t expected_made = 0;
                for (size_t doc = 0; doc < rows.size(); ++doc)
                    if ((admitted >> doc) & 1) {
                        if (Model({rows[doc], rows[doc]},
                                  {0, test.repeated ? size_t{0} : size_t{1}},
                                  {test.offsets[0], test.offsets[1]},
                                  test.slop))
                            expected |= uint64_t{1} << doc;
                        expected_made += test.repeated && rows[doc].size() < 2
                                             ? 0
                                         : test.single ? 1
                                                       : 2;
                    }

                const auto run = [&]<bool SplitLoops>() {
                    std::array<Posting, 2> postings{};
                    std::array<uint64_t, 1> bitmap{}, candidates{admitted << 3};
                    size_t made = 0;
                    AddPhraseMatches<PositionCursor, SplitLoops>(
                        std::span<Posting>(postings),
                        lead,
                        matcher,
                        [&]<bool, bool>(auto& positions,
                                        size_t i,
                                        uint64_t minimum,
                                        uint32_t) {
                            const auto doc = postings[i].document;
                            if (rows[doc].size() < minimum)
                                return false;
                            ++made;
                            positions.emplace_back(
                                bytes[doc], rows[doc].size(), rows[doc].back());
                            return true;
                        },
                        bitmap,
                        BitmapView{candidates, rows.size(), 3},
                        nullptr);
                    Require(
                        bitmap[0] == expected,
                        "single-cursor pair changed candidate/model results");
                    Require(
                        made == expected_made,
                        "repeated pair constructed an unused position cursor");
                    Require(!test.single || postings[1].seeks == 0,
                            "repeated pair sought an unused posting cursor");
                };

                run.template operator()<false>();
                run.template operator()<true>();
            }
}

void
RepeatedPairScans() {
    const Lists cases{{0, 3, 6, 7},
                      {},
                      {0},
                      {0, 0},
                      {UINT32_MAX},
                      {UINT32_MAX - 1, UINT32_MAX},
                      {0, 0, 1, 2, UINT32_MAX}};
    for (const auto& values : cases)
        for (uint32_t delta : {0u, 1u, 2u, 7u, UINT32_MAX})
            for (uint32_t slop : {0u, 1u, 2u, 7u, UINT32_MAX})
                for (bool reverse : {false, true}) {
                    const std::vector<uint32_t> offsets =
                        reverse ? std::vector<uint32_t>{delta, 0}
                                : std::vector<uint32_t>{0, delta};
                    const bool expected =
                        Model({values}, {0, 0}, offsets, slop);
                    PhraseMatcher plan(
                        std::array<std::string_view, 2>{"a", "a"},
                        offsets,
                        slop,
                        nullptr);
                    std::array<size_t, 2> calls{};
                    std::array<Stub, 2> cursors;
                    for (size_t i = 0; i < cursors.size(); ++i) {
                        cursors[i].action = [&, i](uint32_t target) {
                            ++calls[i];
                            const auto found = std::lower_bound(
                                values.begin(), values.end(), target);
                            return found == values.end()
                                       ? std::nullopt
                                       : std::optional(*found);
                        };
                    }

                    reject_allocation = true;
                    const bool actual =
                        plan.Matches(std::span(cursors), nullptr);
                    reject_allocation = false;
                    Require(actual == expected,
                            "repeated pair differs from assignment model");
                    if (uint64_t{delta} <= uint64_t{slop} + 1)
                        Require(!calls[0] || !calls[1],
                                "adjacent repeated pair decoded two position "
                                "streams");

                    if ((delta || slop) &&
                        uint64_t{delta} <= uint64_t{slop} + 1) {
                        calls.fill(0);
                        reject_allocation = true;
                        const bool single =
                            plan.MatchesSingleCursor(cursors[0], nullptr);
                        reject_allocation = false;
                        Require(
                            single == expected && calls[1] == 0,
                            "single-cursor pair differs from assignment model");
                    } else {
                        Fails(
                            [&] {
                                plan.MatchesSingleCursor(cursors[0], nullptr);
                            },
                            milvus::UnexpectedError);
                    }

                    Fails(
                        [&] {
                            plan.Matches(std::span(cursors).first(1), nullptr);
                        },
                        milvus::UnexpectedError);
                }
}

void
RepeatedPairFailures() {
    const std::vector<uint32_t> values{0, 3, 6, 9};
    const std::array<std::string_view, 2> terms{"a", "a"};
    for (size_t cursor_count : {1, 2})
        for (uint32_t slop : {0u, 1u}) {
            PhraseMatcher plan(
                terms, std::array<uint32_t, 2>{0, 1}, slop, nullptr);
            for (auto code : {milvus::DataFormatBroken,
                              milvus::FileReadFailed,
                              milvus::InsufficientResource,
                              milvus::FollyCancel})
                for (size_t at = 1; at <= 5; ++at) {
                    folly::CancellationSource cancel;
                    milvus::OpContext context(cancel.getToken());
                    size_t calls = 0, inject_at = at;
                    const auto make = [&] {
                        std::array<Stub, 2> cursors;
                        for (auto& cursor : cursors)
                            cursor.action = [&](uint32_t target) {
                                if (++calls == inject_at) {
                                    if (code == milvus::FollyCancel)
                                        cancel.requestCancellation();
                                    else
                                        throw milvus::SegcoreError(
                                            code,
                                            "injected repeated position seek "
                                            "failure");
                                }
                                const auto found = std::lower_bound(
                                    values.begin(), values.end(), target);
                                return found == values.end()
                                           ? std::nullopt
                                           : std::optional(*found);
                            };
                        return cursors;
                    };
                    const auto match = [&](auto& cursors,
                                           milvus::OpContext* ctx) {
                        return cursor_count == 1
                                   ? plan.MatchesSingleCursor(cursors[0], ctx)
                                   : plan.Matches(std::span(cursors), ctx);
                    };

                    auto cursors = make();
                    Fails([&] { match(cursors, &context); }, code);

                    inject_at = 0;
                    calls = 0;
                    auto retry = make();
                    Require(!match(retry, nullptr),
                            "failed repeated plan was not reusable");
                }
        }
}

// Compare both clause orders at the full uint32 coordinate and offset boundaries.
void
PairBoundaries() {
    const std::vector<uint32_t> values{
        0, 1, 255, 256, UINT32_MAX - 1, UINT32_MAX};
    for (uint32_t slop : {0u, 1u, 2u, 255u, UINT32_MAX - 1, UINT32_MAX})
        for (uint32_t delta : {0u, 1u, 255u, UINT32_MAX - 1, UINT32_MAX}) {
            for (auto left : values)
                for (auto right : values) {
                    Run({{left}, {right}}, {0, 1}, {0, delta}, slop);
                    Run({{left}, {right}},
                        {1, 0},
                        {UINT32_MAX, UINT32_MAX - delta},
                        slop);
                }

            Run({values}, {0, 0}, {0, delta}, slop);
            Run({{0, 0, 1, UINT32_MAX - 1, UINT32_MAX, UINT32_MAX}},
                {0, 0},
                {UINT32_MAX - delta, UINT32_MAX},
                slop);
        }
}

// Every seek can fail or cancel, including an EOF response; a plan remains reusable.
void
SeekFailures(size_t count) {
    const std::array<std::string_view, 3> terms{"a", "b", "c"};
    const std::array<uint32_t, 3> offsets{0, 0, 0};
    const Lists lists{{0, 4, 8}, {2, 6, 8}, {3, 7, 8}};
    for (uint32_t slop : {0u, 1u}) {
        const size_t seek_count = count == 2 ? 6 : (slop == 0 ? 9 : 8);
        PhraseMatcher plan{std::span(terms).first(count),
                           std::span(offsets).first(count),
                           slop,
                           nullptr};
        for (auto code : {milvus::DataFormatBroken,
                          milvus::FileReadFailed,
                          milvus::InsufficientResource,
                          milvus::FollyCancel}) {
            for (size_t failure_at = 1; failure_at <= seek_count;
                 ++failure_at) {
                for (bool eof : {false, true}) {
                    if (eof && code != milvus::FollyCancel)
                        continue;

                    folly::CancellationSource cancelled;
                    milvus::OpContext context(cancelled.getToken());
                    size_t calls = 0, inject_at = failure_at;
                    const auto make = [&] {
                        std::vector<Stub> cursors(count);
                        for (size_t i = 0; i < cursors.size(); ++i) {
                            cursors[i].action = [&,
                                                 i,
                                                 held =
                                                     std::optional<uint32_t>{}](
                                                    uint32_t target) mutable {
                                Require(!held || target > *held,
                                        "pair repeated a held seek");
                                if (++calls == inject_at) {
                                    if (code != milvus::FollyCancel)
                                        throw milvus::SegcoreError(
                                            code, "injected pair seek failure");
                                    cancelled.requestCancellation();
                                    if (eof)
                                        return std::optional<uint32_t>{};
                                }
                                const auto found = std::lower_bound(
                                    lists[i].begin(), lists[i].end(), target);
                                held = found == lists[i].end()
                                           ? std::nullopt
                                           : std::optional(*found);
                                return held;
                            };
                        }
                        return cursors;
                    };

                    auto cursors = make();
                    Fails([&] { plan.Matches(std::span(cursors), &context); },
                          code);
                    Require(calls == failure_at,
                            "pair continued seeking after failure");

                    calls = inject_at = 0;
                    auto retry = make();
                    Require(plan.Matches(std::span(retry), nullptr),
                            "pair plan retained failed state");
                    Require(calls == seek_count,
                            "phrase catch-up seek sequence differs");
                }
            }
        }
    }
}

void
ExactTripleBoundaries() {
    const std::vector<uint32_t> values{
        0, 1, 2, 255, UINT32_MAX - 1, UINT32_MAX};
    for (const std::vector<uint32_t> offsets :
         {std::vector<uint32_t>{0, 1, 2},
          {UINT32_MAX - 2, UINT32_MAX - 1, UINT32_MAX},
          {0, 0, 0},
          {UINT32_MAX, 0, UINT32_MAX - 1}}) {
        for (auto a : values)
            for (auto b : values)
                for (auto c : values)
                    Run({{a}, {b}, {c}}, {0, 1, 2}, offsets, 0);

        Run({values}, {0, 0, 0}, offsets, 0);
        Run({values, values}, {0, 1, 0}, offsets, 0);
    }
}

// Completion after any cursor advances must still observe cancellation and reuse the plan.
void
ExactTripleCompletion() {
    const std::array<std::string_view, 3> terms{"a", "b", "c"};
    const std::array<uint32_t, 3> offsets{};
    PhraseMatcher plan(terms, offsets, 0, nullptr);
    for (uint32_t end : {4u, UINT32_MAX}) {
        const std::array<Lists, 3> cases{{{{end}, {end}, {end}},
                                          {{0, end}, {end}, {end}},
                                          {{0, end}, {1, end}, {end}}}};
        for (size_t phase = 0; phase < cases.size(); ++phase)
            for (bool cancel : {true, false}) {
                folly::CancellationSource cancellation;
                milvus::OpContext context(cancellation.getToken());
                size_t calls = 0;
                std::array<Stub, 3> cursors;
                for (size_t i = 0; i < cursors.size(); ++i) {
                    cursors[i].action =
                        [&, i, held = std::optional<uint32_t>{}](
                            uint32_t target) mutable {
                            Require(!held || target > *held,
                                    "triple repeated a held position lookup");
                            if (++calls == phase + 3 && cancel)
                                cancellation.requestCancellation();
                            const auto& values = cases[phase][i];
                            const auto found = std::lower_bound(
                                values.begin(), values.end(), target);
                            held = found == values.end()
                                       ? std::nullopt
                                       : std::optional(*found);
                            return held;
                        };
                }

                if (cancel)
                    Fails([&] { plan.Matches(std::span(cursors), &context); },
                          milvus::FollyCancel);
                else
                    Require(plan.Matches(std::span(cursors), &context),
                            "triple completion missed a match");
                Require(calls == phase + 3,
                        "triple completion sought an already held position");
            }
    }
}

// A slop pair may complete when either cursor catches up, including at uint32's end.
void
SlopPairCompletion() {
    const std::array<std::string_view, 2> terms{"a", "b"};
    for (uint32_t end : {8u, UINT32_MAX})
        for (uint32_t delta : {0u, 1u, 3u}) {
            const std::array<uint32_t, 2> offsets{0, delta};
            PhraseMatcher plan(terms, offsets, 1, nullptr);
            for (size_t phase = 0; phase < 2; ++phase)
                for (bool cancel : {true, false}) {
                    const Lists lists{
                        phase ? std::vector<uint32_t>{0, end - delta - 1}
                              : std::vector<uint32_t>{end - delta - 1},
                        {end}};
                    folly::CancellationSource cancellation;
                    milvus::OpContext context(cancellation.getToken());
                    size_t calls = 0;
                    std::array<Stub, 2> cursors;
                    for (size_t i = 0; i < cursors.size(); ++i) {
                        cursors[i].action = [&,
                                             i,
                                             held = std::optional<uint32_t>{}](
                                                uint32_t target) mutable {
                            Require(
                                !held || target > *held,
                                "slop pair repeated a held position lookup");
                            if (++calls == phase + 2 && cancel)
                                cancellation.requestCancellation();
                            const auto& values = lists[i];
                            const auto found = std::lower_bound(
                                values.begin(), values.end(), target);
                            held = found == values.end()
                                       ? std::nullopt
                                       : std::optional(*found);
                            return held;
                        };
                    }

                    if (cancel)
                        Fails(
                            [&] { plan.Matches(std::span(cursors), &context); },
                            milvus::FollyCancel);
                    else
                        Require(plan.Matches(std::span(cursors), &context),
                                "slop pair completion missed a match");
                    Require(
                        calls == phase + 2,
                        "slop pair completion sought an already held position");
                }
        }
}

// Exercise translated-position arithmetic beyond uint32 with repeated clauses.
void
SlopBoundaries() {
    const std::array<uint32_t, 7> values{
        0, 1, 2, 255, 256, UINT32_MAX - 1, UINT32_MAX};
    const std::array<uint32_t, 5> slops{1, 2, 255, UINT32_MAX - 1, UINT32_MAX};
    std::mt19937 random(80231);
    for (size_t trial = 0; trial < 2000; ++trial) {
        Lists lists(3);
        for (auto& list : lists) {
            list.resize(random() % 4);
            for (auto& value : list) value = values[random() % values.size()];
            std::sort(list.begin(), list.end());
        }

        const size_t count = 2 + trial % 3;
        std::vector<size_t> terms(count);
        std::vector<uint32_t> offsets(count);
        for (size_t i = 0; i < count; ++i) {
            terms[i] = random() % lists.size();
            offsets[i] = values[random() % values.size()];
        }

        Run(lists, terms, offsets, slops[trial % slops.size()]);
    }
}

void
AdvancesWithinRound() {
    const std::array<std::string_view, 3> terms{"a", "b", "c"};
    const std::array<uint32_t, 3> offsets{0, 1, 2};
    const Lists lists{{0, 10}, {2, 11}, {0, 1, 12}};
    for (uint32_t slop : {0u, 1u}) {
        PhraseMatcher plan(terms, offsets, slop, nullptr);
        std::array<Stub, 3> cursors;
        for (size_t i = 0; i < cursors.size(); ++i) {
            cursors[i].action =
                [&, i](uint32_t target) -> std::optional<uint32_t> {
                if (i == 2)
                    Require(
                        target >= 3 - slop,
                        "phrase used a stale lower bound for a later clause");
                const auto it =
                    std::lower_bound(lists[i].begin(), lists[i].end(), target);
                return it == lists[i].end() ? std::nullopt
                                            : std::optional<uint32_t>(*it);
            };
        }

        Require(plan.Matches(std::span(cursors), nullptr),
                "advanced phrase lower bound missed a match");
    }
}

void
ExactDoesNotStarveLaterClause() {
    const std::array<std::string_view, 3> terms{"a", "b", "c"};
    const std::array<uint32_t, 3> offsets{0, 0, 0};
    PhraseMatcher plan(terms, offsets, 0, nullptr);
    size_t calls = 0;
    std::array<Stub, 3> cursors;
    for (size_t i = 0; i < 2; ++i) {
        cursors[i].action = [&, i](uint32_t target) -> std::optional<uint32_t> {
            ++calls;
            const auto value = target + (target % 2 != i);
            return value <= 8192 ? std::optional<uint32_t>(value)
                                 : std::nullopt;
        };
    }

    // The last clause ends immediately; alternating earlier lists must not monopolize the loop.
    cursors[2].action = [](uint32_t target) {
        return target == 0 ? std::optional<uint32_t>(0) : std::nullopt;
    };

    Require(!plan.Matches(std::span(cursors), nullptr),
            "disjoint exact prefix matched");
    Require(calls <= 8,
            "exact phrase scanned the prefix before checking an exhausted "
            "later clause");
}

void
HeldPositions() {
    const std::array<std::string_view, 2> terms{"a", "b"};
    const std::array<uint32_t, 2> offsets{0, 0};
    PhraseMatcher plan(terms, offsets, 0, nullptr);
    const auto run = [&](const Lists& lists, bool expected) {
        std::array<size_t, 2> calls{};
        std::array<Stub, 2> cursors;
        for (size_t i = 0; i < cursors.size(); ++i) {
            cursors[i].action = [&, i, held = std::optional<uint32_t>{}](
                                    uint32_t target) mutable {
                Require(!held || *held < target,
                        "phrase repeated a held position lookup");
                ++calls[i];
                const auto it =
                    std::lower_bound(lists[i].begin(), lists[i].end(), target);
                held = it == lists[i].end() ? std::nullopt
                                            : std::optional<uint32_t>(*it);
                return held;
            };
        }

        Require(plan.Matches(std::span(cursors), nullptr) == expected,
                "held position result differs");
        Require(calls[0] && calls[1],
                "phrase reused positions from a previous document");
    };

    run({{0, 2, 4}, {1, 3, 4}}, true);
    run({{0}, {1}}, false);
    run({{2}, {2}}, true);

    std::array<Stub, 2> fail{{
        {[](uint32_t) { return std::optional<uint32_t>(9); }},
        {[](uint32_t) -> std::optional<uint32_t> {
            throw milvus::SegcoreError(milvus::FileReadFailed, "injected");
        }},
    }};
    Fails([&] { plan.Matches(std::span(fail), nullptr); },
          milvus::FileReadFailed);

    run({{0, 2}, {1, 2}}, true);
}

void
ConstructPositionsInPlace() {
    struct Posting {
        std::optional<uint32_t>
        Seek(uint32_t target) {
            return target < 3 ? std::optional<uint32_t>(target) : std::nullopt;
        }
    };

    struct Position {
        uint32_t value;
        size_t& moves;

        Position(uint32_t value, size_t& moves) : value(value), moves(moves) {
        }

        Position(Position&& other) noexcept
            : value(other.value), moves(other.moves) {
            ++moves;
        }

        uint64_t
        Count() const noexcept {
            return 1;
        }

        std::optional<uint32_t>
        Seek(uint32_t target) {
            return target <= value ? std::optional<uint32_t>(value)
                                   : std::nullopt;
        }
    };

    PhraseMatcher matcher(std::array<std::string_view, 2>{"a", "b"},
                          std::array<uint32_t, 2>{0, 1},
                          0,
                          nullptr);
    std::array<Posting, 2> postings;
    std::array<uint64_t, 1> bitmap{};
    size_t moves = 0, constructed = 0;

    AddPhraseMatches<Position>(
        std::span<Posting>(postings),
        0,
        matcher,
        [&]<bool, bool>(auto& positions, size_t i, uint64_t minimum, uint32_t) {
            Require(minimum == 1, "unique phrase requested a repeated count");
            ++constructed;
            positions.emplace_back(static_cast<uint32_t>(i), moves);
            return true;
        },
        bitmap,
        std::nullopt,
        nullptr);

    Require(bitmap[0] == 7 && constructed == 6,
            "phrase position construction differs");
    Require(moves == 0, "phrase moved a temporary position cursor");
}

void
RepeatedTermCounts() {
    struct Posting {
        std::optional<uint32_t>
        Seek(uint32_t target) {
            return target == 0 ? std::optional<uint32_t>(0) : std::nullopt;
        }
    };

    struct Position {
        uint64_t count;

        uint64_t
        Count() const noexcept {
            return count;
        }

        std::optional<uint32_t>
        Seek(uint32_t) {
            throw std::runtime_error("insufficient count visited positions");
        }
    };

    for (const auto& terms : std::vector<std::vector<std::string_view>>{
             {"a", "a"}, {"a", "b", "a", "b", "a"}, {"b", "a", "a"}}) {
        std::vector<uint32_t> offsets(terms.size());
        for (size_t i = 0; i < terms.size(); ++i)
            offsets[i] = terms.size() - 1 - i;

        for (uint32_t slop : {0u, 1u, UINT32_MAX}) {
            PhraseMatcher matcher(terms, offsets, slop, nullptr);
            std::vector<Posting> postings(terms.size());
            std::array<uint64_t, 1> bitmap{};
            size_t made = 0;

            AddPhraseMatches<Position>(
                std::span(postings),
                0,
                matcher,
                [&]<bool, bool>(
                    auto& positions, size_t i, uint64_t minimum, uint32_t) {
                    const auto count =
                        terms[i] == "a"
                            ? static_cast<uint64_t>(
                                  std::count(terms.begin(), terms.end(), "a") -
                                  1)
                            : 1u;
                    if (count < minimum)
                        return false;
                    ++made;
                    positions.push_back({count});
                    return true;
                },
                bitmap,
                std::nullopt,
                nullptr);

            Require(bitmap[0] == 0 && made == (terms[0] == "a" ? 0 : 1),
                    "insufficient term constructed a cursor");
        }
    }
}

// Count metadata is requested once per repeated term, regardless of clause order.
void
DistinctOccurrenceChecks() {
    const std::array<std::string_view, 6> terms{"a", "b", "a", "c", "b", "a"};
    const std::array<uint32_t, 6> offsets{6, 4, 2, 1, 0, 3};
    const std::array<size_t, 6> groups{0, 1, 0, 2, 1, 0};
    PhraseMatcher plan(terms, offsets, 0, nullptr);
    auto moved = std::move(plan);

    std::array<uint64_t, 3> counts{3, 2, 1};
    std::array<size_t, 3> visits{};
    const auto count = [&](size_t input) {
        ++visits[groups[input]];
        return counts[groups[input]];
    };

    Require(moved.HasRequiredOccurrences(count, nullptr),
            "count preflight rejected sufficient terms");
    Require(visits == std::array<size_t, 3>{1, 1, 0},
            "count preflight revisited a term or checked a unique term");

    counts[0] = 2;
    visits = {};
    Require(!moved.HasRequiredOccurrences(count, nullptr),
            "count preflight accepted too few occurrences");
    Require(visits[0] == 1 && visits[1] <= 1 && visits[2] == 0,
            "rejected count preflight repeated a term");

    Fails(
        [&] {
            moved.HasRequiredOccurrences(
                [](size_t) -> uint64_t {
                    throw milvus::SegcoreError(
                        milvus::FileReadFailed,
                        "injected count metadata failure");
                },
                nullptr);
        },
        milvus::FileReadFailed);

    counts[0] = 3;
    Require(moved.HasRequiredOccurrences(count, nullptr),
            "failed count lookup changed the reusable plan");
}

void
ShortPlanBudget() {
    for (const size_t count : {2, 1, 0})
        for (bool repeated : {false, true}) {
            const std::array<std::string_view, 2> terms{"a",
                                                        repeated ? "a" : "b"};
            for (const auto offsets : {std::array<uint32_t, 2>{0, 1},
                                       {1, 0},
                                       {0, 0},
                                       {UINT32_MAX, 0}}) {
                const auto keys = std::span(terms).first(count);
                const auto positions = std::span(offsets).first(count);
                QueryMemoryResource unlimited(SIZE_MAX);
                size_t retained;
                {
                    PhraseMatcher plan(keys, positions, 0, nullptr, &unlimited);
                    retained = unlimited.Used();
                }
                Require(!unlimited.Used(),
                        "short phrase plan retained scratch");

                // A short plan needs only its retained state, without temporary hash nodes.
                QueryMemoryResource bounded(retained);
                {
                    PhraseMatcher plan(keys, positions, 0, nullptr, &bounded);
                    const auto minimum = plan.MinimumOccurrences();
                    if (repeated && count == 2) {
                        Require(minimum.size() == 2 && minimum[0] == 2 &&
                                    minimum[1] == 2,
                                "short repeated plan lost occurrence counts");
                        size_t visits = 0;
                        Require(plan.HasRequiredOccurrences(
                                    [&](size_t) {
                                        ++visits;
                                        return 2;
                                    },
                                    nullptr) &&
                                    visits == 1,
                                "short repeated plan requested duplicate count "
                                "metadata");
                        Require(
                            !plan.HasRequiredOccurrences(
                                [](size_t) { return 1; }, nullptr),
                            "short repeated plan accepted too few occurrences");
                    } else
                        Require(minimum.empty(),
                                "short unique plan retained occurrence counts");
                }
                Require(!bounded.Used(), "short phrase plan leaked its budget");

                if (retained) {
                    QueryMemoryResource too_small(retained - 1);
                    Fails(
                        [&] {
                            PhraseMatcher plan(
                                keys, positions, 0, nullptr, &too_small);
                        },
                        milvus::InsufficientResource);
                    Require(!too_small.Used(),
                            "failed short phrase plan retained scratch");
                }
            }
        }
}

void
CountPlanScale() {
    PhraseMatcher unique(std::array<std::string_view, 3>{"a", "b", "c"},
                         std::array<uint32_t, 3>{2, 0, 1},
                         0,
                         nullptr);
    Require(unique.MinimumOccurrences().empty(),
            "unique query retained a count table");
    Require(unique.HasRequiredOccurrences(
                [](size_t) -> uint64_t {
                    throw std::runtime_error(
                        "unique query requested count metadata");
                },
                nullptr),
            "unique query requires repeated occurrences");

    // Exceed a uint16 occurrence count and verify repeated clauses share one count lookup.
    const size_t count = 65537;
    std::vector<std::string_view> terms(count, "a");
    std::vector<uint32_t> offsets(count);
    for (size_t i = 0; i < count; ++i) offsets[i] = count - 1 - i;
    PhraseMatcher repeated(terms, offsets, UINT32_MAX, nullptr);
    Require(repeated.MinimumOccurrences().size() == count,
            "count plan has wrong size");
    for (const auto minimum : repeated.MinimumOccurrences())
        Require(minimum == count, "long predecessor chain lost occurrences");

    size_t visits = 0;
    Require(repeated.HasRequiredOccurrences(
                [&](size_t) {
                    ++visits;
                    return count;
                },
                nullptr) &&
                visits == 1,
            "long predecessor chain repeated a count lookup");

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    Fails(
        [&] {
            repeated.HasRequiredOccurrences(
                [&](size_t) {
                    cancel.requestCancellation();
                    return count;
                },
                &context);
        },
        milvus::FollyCancel);

    bool failed = false, succeeded = false;
    for (size_t limit = 0; limit <= 1024; limit += 8) {
        QueryMemoryResource memory(limit + 8);
        auto* retained = memory.allocate(8);
        try {
            PhraseMatcher plan(std::array<std::string_view, 3>{"a", "b", "a"},
                               std::array<uint32_t, 3>{2, 0, 1},
                               0,
                               nullptr,
                               &memory);
            succeeded = true;
        } catch (const milvus::SegcoreError& error) {
            Require(error.get_error_code() == milvus::InsufficientResource,
                    "plan allocation changed error category");
            failed = true;
        }

        Require(memory.Used() == 8,
                "count plan retained charge after destruction or failure");
        memory.deallocate(retained, 8);
    }

    Require(failed && succeeded, "plan budget sweep missed failure or success");
}

void
CountPruningLifecycle() {
    struct Posting {
        uint32_t document = 0;

        std::optional<uint32_t>
        Seek(uint32_t target) {
            document = target;
            return target < 3 ? std::optional<uint32_t>(target) : std::nullopt;
        }
    };

    std::vector<std::string> owned{"a", "a"};
    std::array<std::string_view, 2> terms{owned[0], owned[1]};
    PhraseMatcher plan(terms, std::array<uint32_t, 2>{0, 1}, 0, nullptr);
    auto matcher = std::move(plan);
    owned.assign(2, "changed");

    const std::array<std::vector<uint32_t>, 3> rows{{{0}, {0, 1}, {0}}};
    std::array<std::vector<uint8_t>, 3> bytes;
    for (size_t i = 0; i < rows.size(); ++i)
        bytes[i] = EncodePositionList(rows[i]);

    std::array<Posting, 2> postings{};
    std::array<uint64_t, 1> bitmap{};
    size_t made = 0;

    AddPhraseMatches<PositionCursor>(
        std::span<Posting>(postings),
        0,
        matcher,
        [&]<bool, bool>(
            auto& positions, size_t, uint64_t minimum, uint32_t document) {
            const auto doc = postings[0].document;
            Require(
                document == doc,
                "position preparation received a different common document");
            if (rows[doc].size() < minimum)
                return false;
            ++made;
            positions.emplace_back(
                bytes[doc], rows[doc].size(), rows[doc].back());
            return true;
        },
        bitmap,
        std::nullopt,
        nullptr);

    Require(
        bitmap[0] == 2 && made == 1,
        "pruned prefix survived into next document or plan move lost counts");

    Fails(
        [&] {
            AddPhraseMatches<PositionCursor>(
                std::span<Posting>(postings).first(1),
                0,
                matcher,
                [&]<bool, bool>(auto&, size_t, uint64_t, uint32_t) -> bool {
                    throw std::runtime_error(
                        "invalid query shape opened positions");
                },
                bitmap,
                std::nullopt,
                nullptr);
        },
        milvus::UnexpectedError);

    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    Fails(
        [&] {
            AddPhraseMatches<PositionCursor>(
                std::span<Posting>(postings),
                0,
                matcher,
                [&]<bool, bool>(auto&, size_t, uint64_t, uint32_t) {
                    cancel.requestCancellation();
                    return false;
                },
                bitmap,
                std::nullopt,
                &context);
        },
        milvus::FollyCancel);

    Fails(
        [&] {
            AddPhraseMatches<PositionCursor>(
                std::span<Posting>(postings),
                0,
                matcher,
                [&]<bool, bool>(auto&, size_t, uint64_t, uint32_t) -> bool {
                    throw milvus::SegcoreError(milvus::FileReadFailed,
                                               "injected count source failure");
                },
                bitmap,
                std::nullopt,
                nullptr);
        },
        milvus::FileReadFailed);
}

// Real posting buffers exercise catch-up EOF and candidate filtering before positions.
void
PostingIntersectionCandidates() {
    const std::array<std::string_view, 3> terms{"a", "b", "c"};
    const std::array<uint32_t, 3> offsets{0, 1, 2};
    PhraseMatcher matcher(terms, offsets, 0, nullptr);
    std::array<std::vector<uint8_t>, 3> positions;
    for (size_t i = 0; i < positions.size(); ++i)
        positions[i] = EncodePositionList(
            std::array<uint32_t, 1>{static_cast<uint32_t>(i)});

    const auto check = [&](const std::array<std::vector<uint32_t>, 3>& rows,
                           uint64_t expected) {
        std::array<std::vector<uint8_t>, 3> bytes;
        for (size_t i = 0; i < rows.size(); ++i)
            bytes[i] = EncodePostingList(rows[i]);

        for (size_t lead = 0; lead < rows.size(); ++lead) {
            std::vector<PostingCursor> postings;
            postings.reserve(rows.size());
            for (size_t i = 0; i < rows.size(); ++i)
                postings.emplace_back(bytes[i],
                                      rows[i].size(),
                                      rows[i].empty() ? 0 : rows[i].back());

            std::array<uint64_t, 1> bitmap{}, candidates{uint64_t{1} << 7};
            size_t constructed = 0;

            AddPhraseMatches<PositionCursor>(
                std::span(postings),
                lead,
                matcher,
                [&]<bool, bool>(auto& cursors,
                                size_t i,
                                uint64_t minimum,
                                uint32_t document) {
                    Require(minimum == 1,
                            "unique intersection requested a repeated count");
                    Require(
                        document == 7,
                        "position preparation preceded candidate filtering");
                    ++constructed;
                    cursors.emplace_back(
                        positions[i], 1, static_cast<uint32_t>(i));
                    return true;
                },
                bitmap,
                BitmapView{candidates, 16},
                nullptr);

            Require(bitmap[0] == expected && constructed == (expected ? 3 : 0),
                    "posting intersection or candidate filtering differs");
        }
    };

    check({{{0, 2, 7, 11}, {1, 2, 7, 12}, {2, 5, 7, 14}}}, uint64_t{1} << 7);
    check({{{0, 2, 6}, {1, 2, 7}, {2, 5, 8}}}, 0);
    check({{{}, {1, 2, 7}, {2, 5, 7}}}, 0);
}

void
FailuresAndLifetime() {
    std::vector<std::string> owned{"same", "other", "same"};
    std::vector<std::string_view> terms;
    for (const auto& term : owned) terms.push_back(term);
    std::vector<uint32_t> offsets{0, 1, 2};
    PhraseMatcher plan(terms, offsets, 0, nullptr);
    // Destroy the original query values: the moved plan must own all matching state.
    for (auto& term : owned) term.assign("changed");
    offsets.assign(3, 100);
    auto moved = std::move(plan);

    const std::array<std::vector<uint32_t>, 3> values{{{0, 2}, {1}, {0, 2}}};
    std::vector<std::vector<uint8_t>> bytes;
    for (const auto& v : values) bytes.push_back(EncodePositionList(v));
    std::vector<PositionCursor> cursors;
    for (size_t i = 0; i < 3; ++i)
        cursors.emplace_back(bytes[i], values[i].size(), values[i].back());

    Require(moved.Matches(std::span(cursors), nullptr),
            "plan borrowed inputs after construction");

    const std::array<std::string_view, 1> one{"x"};
    const std::array<uint32_t, 1> zero{0};
    Fails([&] { PhraseMatcher invalid(one, {}, 0, nullptr); },
          milvus::UnexpectedError);
    PhraseMatcher single(one, zero, 0, nullptr);
    Fails([&] { single.Matches(std::span<Stub>{}, nullptr); },
          milvus::UnexpectedError);

    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext ctx(cancelled.getToken());
    Fails([&] { PhraseMatcher invalid(one, zero, 0, &ctx); },
          milvus::FollyCancel);
    std::array<Stub, 1> no_read{{{[](uint32_t) -> std::optional<uint32_t> {
        throw std::runtime_error("pre-cancel read positions");
    }}}};
    Fails([&] { single.Matches(std::span(no_read), &ctx); },
          milvus::FollyCancel);

    for (auto code : {milvus::DataFormatBroken,
                      milvus::FileReadFailed,
                      milvus::InsufficientResource}) {
        std::array<Stub, 1> fail{{{[=](uint32_t) -> std::optional<uint32_t> {
            throw milvus::SegcoreError(code, "injected");
        }}}};
        Fails([&] { single.Matches(std::span(fail), nullptr); }, code);
    }

    folly::CancellationSource active;
    milvus::OpContext active_ctx(active.getToken());
    std::array<Stub, 1> cancel_read{{{[&](uint32_t) -> std::optional<uint32_t> {
        active.requestCancellation();
        return std::nullopt;
    }}}};
    Fails([&] { single.Matches(std::span(cancel_read), &active_ctx); },
          milvus::FollyCancel);

    std::array<Stub, 1> retry{
        {{[](uint32_t) { return std::optional<uint32_t>(7); }}}};
    Require(single.Matches(std::span(retry), nullptr),
            "failed plan could not be reused");
}

struct Input : milvus::MemoryInputStream {
    explicit Input(std::vector<uint8_t> input)
        : MemoryInputStream(input.data(), input.size()),
          bytes(std::move(input)) {
    }

    std::vector<uint8_t> bytes;
    std::vector<Region> reads;

    size_t
    ReadAt(void* dst, size_t offset, size_t count) override {
        reads.push_back({offset, count});
        return MemoryInputStream::ReadAt(dst, offset, count);
    }
};

void
Cached(CacheBacking backing) {
    std::vector<uint32_t> positions(3000000);
    for (size_t i = 0; i < positions.size(); ++i) positions[i] = i * 1024;
    const std::array<std::span<const uint32_t>, 1> large{positions};
    auto data = EncodeDocumentPositionGroup(large);
    const auto first_bytes = data.size();
    const std::array<uint32_t, 1> last{positions.back()};
    const auto tail = EncodeDocumentPositionGroup(
        std::array<std::span<const uint32_t>, 1>{last});
    data.insert(data.end(), tail.begin(), tail.end());
    Require(data.size() > 4 * kSliceBytes, "cache fixture too small");

    auto input = std::make_shared<Input>(std::move(data));
    std::vector<CachedEntry> entries(3, {{input, 0, 0, 0}, true});
    entries.push_back(
        {{input,
          0,
          input->bytes.size(),
          ~folly::crc32c(input->bytes.data(), input->bytes.size())},
         true});
    CachedStorage storage(std::move(entries),
                          backing,
                          backing == CacheBacking::LocalFile ? "/tmp" : "");

    const ByteTermDescriptor a{{"a", 1, 0, 0, {0, 0}}, Region{0, first_bytes}};
    const ByteTermDescriptor b{{"b", 1, 0, 0, {0, 0}},
                               Region{first_bytes, tail.size()}};
    std::array<CachedPositionCursor, 2> cursors{
        OpenPositionCursor(storage,
                           input->bytes.size(),
                           a,
                           0,
                           {0, first_bytes},
                           2 * kSliceBytes,
                           nullptr),
        OpenPositionCursor(storage,
                           input->bytes.size(),
                           b,
                           0,
                           {0, tail.size()},
                           2 * kSliceBytes,
                           nullptr)};
    PhraseMatcher matcher(std::array<std::string_view, 2>{"a", "b"},
                          std::array<uint32_t, 2>{0, 0},
                          0,
                          nullptr);

    Require(matcher.Matches(std::span(cursors), nullptr, PositionReads{}),
            "cached phrase failed");

    uint64_t read_bytes = 0;
    for (auto range : input->reads) {
        read_bytes += range.length;
        Require(range.offset == 0 || range.offset >= 3 * kSliceBytes,
                "matcher read skipped middle slices");
    }

    Require(read_bytes < 3 * kSliceBytes && read_bytes < input->bytes.size(),
            "matcher materialized positions");
}
}  // namespace

TEST(AvocetPhraseMatcher, Contracts) {
    try {
        constexpr int64_t capacity = 128 * kSliceBytes;
        milvus::cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {capacity, capacity, capacity, capacity, capacity, capacity},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));

        ShortPlanBudget();
        ExactContinuationBatch();
        PrimeFailures();

        SingleCursorPairExecution();
        RepeatedPairScans();
        RepeatedPairFailures();

        Edges();
        Exhaustive();
        PairBoundaries();
        ExactTripleBoundaries();
        ExactTripleCompletion();
        SeekFailures(2);
        SeekFailures(3);
        SlopPairCompletion();
        SlopBoundaries();

        AdvancesWithinRound();
        ExactDoesNotStarveLaterClause();
        HeldPositions();

        ConstructPositionsInPlace();
        RepeatedTermCounts();
        DistinctOccurrenceChecks();
        CountPlanScale();
        CountPruningLifecycle();
        PostingIntersectionCandidates();

        FailuresAndLifetime();

        for (auto backing : {CacheBacking::Memory, CacheBacking::LocalFile}) {
            Cached(backing);
            auto& manager = milvus::cachinglayer::Manager::GetInstance();
            Require(manager.ReserveLoadingResourceWithTimeout(
                        {capacity, capacity}, std::chrono::milliseconds(0)),
                    "phrase leaked cache resources");
            manager.ReleaseLoadingResource({capacity, capacity});
        }
    } catch (...) {
        reject_allocation = false;
        throw;
    }
}
