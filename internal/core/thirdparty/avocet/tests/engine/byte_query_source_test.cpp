// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include "avocet/extension/query_dispatch.h"
#include "avocet/extension/match_counter.h"
#include "avocet/extension/levenshtein_automaton.h"
#include <algorithm>
#include <cstring>
#include "avocet/extension/phrase_matcher.h"
#include "common/OpContext.h"

namespace {
using namespace avocet;
using namespace avocet::extension;

// This reader is independent of the built-in dictionary and cache implementations.
struct TwoWords {
    const std::array<std::string_view, 2> words{"cat", "dog"};
    uint64_t
    DocumentCount() const {
        return words.size();
    }
    ByteKeyType
    KeyType() const {
        return ByteKeyType::Utf8;
    }
    bool
    HasPositions() const {
        return false;
    }
    void
    Union(std::span<const std::string_view> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext*,
          std::pmr::memory_resource*) const {
        for (size_t i = 0; i < words.size(); ++i)
            if (std::find(keys.begin(), keys.end(), words[i]) != keys.end())
                bitmap[0] |= uint64_t{1} << i;
    }
    void
    All(std::span<const std::string_view> keys,
        std::span<uint64_t> bitmap,
        milvus::OpContext*,
        std::pmr::memory_resource*) const {
        for (size_t i = 0; i < words.size(); ++i)
            if (std::all_of(keys.begin(), keys.end(), [&](auto key) {
                    return key == words[i];
                }))
                bitmap[0] |= uint64_t{1} << i;
    }
    void
    Match(std::span<const std::string_view> keys,
          std::span<uint64_t> bitmap,
          MatchCounter& counts,
          milvus::OpContext*,
          std::pmr::memory_resource*) const {
        for (size_t i = 0; i < words.size(); ++i)
            for (auto key : keys)
                if (key == words[i] && counts.Add(i, 1))
                    bitmap[0] |= uint64_t{1} << i;
    }
    void
    UnionRange(const Range<std::string_view>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext*,
               const KeyFilter& filter,
               std::pmr::memory_resource*) const {
        for (size_t i = 0; i < words.size(); ++i) {
            const auto word = words[i];
            if ((!range.lower || word > range.lower->value ||
                 (word == range.lower->value && range.lower->inclusive)) &&
                (!range.upper || word < range.upper->value ||
                 (word == range.upper->value && range.upper->inclusive)) &&
                (!filter || filter(word).matched))
                bitmap[0] |= uint64_t{1} << i;
        }
    }
    void
    Phrase(std::span<const std::string_view>,
           PhraseMatcher&,
           std::span<uint64_t>,
           std::optional<BitmapView>,
           milvus::OpContext*) const {
        FAIL()
            << "executor must reject missing positions before calling reader";
    }
};

TEST(AvocetByteQuerySource, BindsAnIndependentReader) {
    const TwoWords reader;
    ByteQueryExecutor query(ByteQuerySource::Bind(reader), nullptr);
    std::array<uint64_t, 1> bits{0};
    const std::array<std::string_view, 2> keys{"cat", "dog"};
    query.In(keys, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 3);
    query.Prefix("ca", {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 1);
    const std::array<std::string_view, 1> fuzzy{"cot"};
    query.Fuzzy(fuzzy, 1, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 1);
    query.Match(keys, 2, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 0);
    const std::array<std::string_view, 3> repeated{"cat", "cat", "dog"};
    query.Match(repeated, 2, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 1);
    const std::array<uint32_t, 2> offsets{0, 1};
    EXPECT_THROW(
        query.Phrase(keys, offsets, 0, {bits, 2}, ResultMode::Overwrite),
        milvus::SegcoreError);
    const std::array<std::string_view, 1> invalid{"\xff"};
    EXPECT_THROW(query.In(invalid, {bits, 2}, ResultMode::Overwrite),
                 milvus::SegcoreError);
}
// The generic binding must not assume a dictionary descriptor or posting codec.
struct AutomatonWords : TwoWords {
    mutable size_t intersections = 0, ranges = 0;
    bool fail = false;
    bool
    SupportsIntersection() const {
        return true;
    }
    void
    Intersect(std::span<const LevenshteinAutomaton> automata,
              std::span<uint64_t> bitmap,
              milvus::OpContext* context,
              std::pmr::memory_resource*) const {
        ++intersections;
        if (fail)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "injected reader failure");
        for (size_t i = 0; i < words.size(); ++i)
            for (const auto& automaton : automata)
                if (automaton.Accept(
                        automaton.Advance(automaton.Start(), words[i], context)
                            .state)) {
                    bitmap[0] |= uint64_t{1} << i;
                    break;
                }
    }
    void
    UnionRange(const avocet::Range<std::string_view>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               const KeyFilter& filter,
               PrefixFilter prefix_filter,
               std::pmr::memory_resource* memory) const {
        ++ranges;
        // A reader may ignore the optional prefix optimization and use the full predicate.
        TwoWords::UnionRange(range, bitmap, context, filter, memory);
    }
};

TEST(AvocetByteQuerySource, DispatchesReaderOwnedIntersectionAndRange) {
    AutomatonWords reader;
    ByteQueryExecutor query(ByteQuerySource::Bind(reader), nullptr);
    std::array<uint64_t, 1> bits{0};
    const std::array<std::string_view, 1> keys{"cot"};
    query.Fuzzy(keys, 1, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 1);
    EXPECT_EQ(reader.intersections, 1);
    EXPECT_EQ(reader.ranges, 0);
    query.Prefix("do", {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], 2);
    EXPECT_EQ(reader.ranges, 1);
    reader.fail = true;
    try {
        query.Fuzzy(keys, 1, {bits, 2}, ResultMode::Overwrite);
        FAIL() << "expected reader failure";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::FileReadFailed);
    }
}
struct PositionedWords : TwoWords {
    bool
    HasPositions() const {
        return true;
    }
    void
    Phrase(std::span<const std::string_view> keys,
           PhraseMatcher& matcher,
           std::span<uint64_t> bitmap,
           std::optional<BitmapView> candidates,
           milvus::OpContext* context) const {
        struct Cursor {
            uint32_t next = 3;
            std::optional<uint32_t>
            Seek(uint32_t target) {
                next = std::max(next, target);
                return next <= 4 ? std::optional(next) : std::nullopt;
            }
        };
        for (size_t i = 0; i < words.size(); ++i) {
            if (candidates) {
                const auto bit = candidates->bit_offset + i;
                if (!(candidates->words[bit / 64] &
                      (uint64_t{1} << (bit % 64))))
                    continue;
            }
            if (!std::all_of(keys.begin(), keys.end(), [&](auto key) {
                    return key == words[i];
                }))
                continue;
            std::pmr::vector<Cursor> cursors(keys.size(),
                                             matcher.MemoryResource());
            if (matcher.Matches(std::span(cursors), context))
                bitmap[0] |= uint64_t{1} << i;
        }
    }
};

TEST(AvocetByteQuerySource, PublicExecutorPreservesOutputModesAndOffsets) {
    PositionedWords reader;
    ByteQueryExecutor query(ByteQuerySource::Bind(reader), nullptr);
    const std::array<std::string_view, 1> dog{"dog"};
    const std::array<std::string_view, 2> cat_pair{"cat", "cat"};
    const std::array<std::string_view, 3> repeated{"cat", "dog", "cat"};
    const std::array<uint32_t, 2> offsets{0, 1};
    for (size_t offset : {size_t{0}, size_t{13}})
        for (auto mode : {ResultMode::Overwrite,
                          ResultMode::Union,
                          ResultMode::Intersect}) {
            const auto check = [&](uint64_t matches, auto execute) {
                std::array<uint64_t, 1> output{0xaaaaaaaaaaaaaaaa};
                const auto before = output[0];
                execute(BitmapView{output, 2, offset}, mode);
                for (size_t bit = 0; bit < 64; ++bit) {
                    bool expected = (before >> bit) & 1;
                    if (bit >= offset && bit < offset + 2) {
                        bool match = (matches >> (bit - offset)) & 1;
                        expected = mode == ResultMode::Overwrite ? match
                                   : mode == ResultMode::Union
                                       ? expected || match
                                       : expected && match;
                    }
                    EXPECT_EQ(bool((output[0] >> bit) & 1), expected) << bit;
                }
            };
            check(2, [&](auto out, auto m) { query.In(dog, out, m); });
            check(1, [&](auto out, auto m) {
                query.Range({{{"cat", true}}, {{"dog", false}}}, out, m);
            });
            check(1, [&](auto out, auto m) { query.Prefix("ca", out, m); });
            check(2, [&](auto out, auto m) {
                query.Filter(Pattern{PatternKind::Like, "d%"}, out, m);
            });
            check(1, [&](auto out, auto m) {
                query.Filter(Pattern{PatternKind::Regex, "cat"}, out, m);
            });
            check(1,
                  [&](auto out, auto m) { query.Match(repeated, 2, out, m); });
            check(1, [&](auto out, auto m) {
                query.Phrase(cat_pair, offsets, 0, out, m);
            });
        }
}

TEST(AvocetByteQuerySource, PublicExecutorAliasingAndFailures) {
    const TwoWords reader;
    ByteQueryExecutor query(ByteQuerySource::Bind(reader), nullptr);
    std::array<uint64_t, 1> bits{0};
    std::memcpy(bits.data(), "cat", 3);
    const auto before = bits[0];
    const std::array<std::string_view, 1> aliased{
        std::string_view(reinterpret_cast<const char*>(bits.data()), 3)};
    query.In(aliased, {bits, 2}, ResultMode::Overwrite);
    EXPECT_EQ(bits[0], (before & ~uint64_t{3}) | 1);
    EXPECT_THROW(query.Range({}, {bits, 3}, ResultMode::Overwrite),
                 milvus::SegcoreError);
    ByteQueryExecutor bounded(ByteQuerySource::Bind(reader),
                              nullptr,
                              std::pmr::null_memory_resource());
    EXPECT_THROW(bounded.Range({}, {bits, 2}, ResultMode::Overwrite),
                 std::bad_alloc);
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    cancellation.requestCancellation();
    ByteQueryExecutor cancelled(ByteQuerySource::Bind(reader), &context);
    try {
        cancelled.Range({}, {bits, 2}, ResultMode::Overwrite);
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::FollyCancel);
    }
}
TEST(AvocetByteQuerySource, DispatchesTypedQueries) {
    PositionedWords reader;
    ByteQueryExecutor executor(ByteQuerySource::Bind(reader), nullptr);
    const std::array<std::string_view, 2> pair{"cat", "cat"};
    const std::array<uint32_t, 2> offsets{0, 1};
    const std::array<Query<Utf8>, 6> queries{
        In<Utf8>{pair},
        Pattern{PatternKind::Prefix, "ca"},
        Match{pair, 2},
        Fuzzy{pair, 1},
        Phrase{pair, offsets, 0},
        Range<Utf8>{{{"cat", true}}, {{"dog", false}}}};
    for (const auto& query : queries) {
        std::array<uint64_t, 1> output{0};
        ExecuteInvertedQuery<Utf8>(
            executor, query, {output, 2}, ResultMode::Overwrite);
        EXPECT_EQ(output[0], 1);
    }
}
}  // namespace
