// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/matching/fuzzy_matcher.h"
#include "support/fuzzy_oracle.h"
#include "support/query_memory_fixture.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <boost/locale/encoding_utf.hpp>
#include <algorithm>
#include <array>
#include <future>
#include <iostream>
#include <limits>
#include <new>
#include <memory_resource>
#include <random>
#include <set>
#include <string>
#include <vector>

namespace {
size_t fail_size = 0;
bool fail_any = false;
folly::CancellationSource* cancel_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_any || (fail_size && size == fail_size && !cancel_allocation)) {
        fail_size = 0;
        throw std::bad_alloc();
    }
    auto* result = __real__Znwm(size);
    if (fail_size && size == fail_size && cancel_allocation) {
        fail_size = 0;
        cancel_allocation->requestCancellation();
    }
    return result;
}

namespace {
class FaultMemoryResource final : public std::pmr::memory_resource {
 public:
    void*
    do_allocate(size_t size, size_t alignment) override {
        if (fail_any ||
            (fail_size && size == fail_size && !cancel_allocation)) {
            fail_size = 0;
            throw std::bad_alloc();
        }
        auto* result =
            std::pmr::new_delete_resource()->allocate(size, alignment);
        if (fail_size && size == fail_size && cancel_allocation) {
            fail_size = 0;
            cancel_allocation->requestCancellation();
        }
        return result;
    }

    void
    do_deallocate(void* p, size_t size, size_t alignment) override {
        std::pmr::new_delete_resource()->deallocate(p, size, alignment);
    }

    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

struct DefaultMemoryResource {
    FaultMemoryResource resource;
    std::pmr::memory_resource* previous =
        std::pmr::set_default_resource(&resource);

    ~DefaultMemoryResource() {
        std::pmr::set_default_resource(previous);
    }
};

using avocet::detail::FuzzyMatcher;
static_assert(!std::is_copy_constructible_v<FuzzyMatcher>);
static_assert(std::is_nothrow_move_constructible_v<FuzzyMatcher>);

template <class F>
bool
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

std::string
Encode(std::u32string_view text) {
    if (text.empty())
        return {};
    return boost::locale::conv::utf_to_utf<char>(text.data(),
                                                 text.data() + text.size());
}

using avocet::test::Distance;

bool
Exhaustive() {
    std::vector<std::u32string> words{U""};
    size_t begin = 0, end = 1;
    for (size_t depth = 0; depth < 4; ++depth) {
        for (size_t i = begin; i < end; ++i)
            for (char32_t c : std::u32string_view(U"ab中😀"))
                words.push_back(words[i] + c);
        begin = end;
        end = words.size();
    }

    std::vector<std::string> encoded;
    encoded.reserve(words.size());
    for (const auto& word : words) encoded.push_back(Encode(word));

    for (size_t i = 0; i < words.size(); ++i)
        for (uint32_t edits = 0; edits <= 2; ++edits) {
            const FuzzyMatcher matcher(encoded[i], edits, nullptr);
            for (size_t j = 0; j < words.size(); ++j)
                if (matcher.Matches(encoded[j]) !=
                    (Distance(words[i], words[j]) <= edits))
                    throw std::runtime_error("fuzzy exhaustive mismatch at " +
                                             std::to_string(i) + "," +
                                             std::to_string(j));
        }
    return true;
}

// Enumerate all possible matching keys: length cannot exceed query length + edits.
bool
RejectedPrefixes() {
    std::vector<std::u32string> words{U""};
    size_t begin = 0, end = 1, queries = 0;
    for (size_t depth = 0; depth < 5; ++depth) {
        for (size_t i = begin; i < end; ++i)
            for (char32_t c : std::u32string_view(U"ab中😀"))
                words.push_back(words[i] + c);
        begin = end;
        end = words.size();
        if (depth == 2)
            queries = end;
    }

    std::vector<std::string> encoded;
    encoded.reserve(words.size());
    for (const auto& word : words) encoded.push_back(Encode(word));

    size_t excluded = 0;
    for (size_t i = 0; i < queries; ++i) {
        std::vector<size_t> distances;
        distances.reserve(words.size());
        for (const auto& word : words)
            distances.push_back(Distance(words[i], word));

        for (uint32_t edits = 0; edits <= 2; ++edits) {
            std::set<std::string_view> possible_prefixes;
            for (size_t j = 0; j < words.size(); ++j)
                if (distances[j] <= edits)
                    for (size_t bytes = 0; bytes <= encoded[j].size(); ++bytes)
                        possible_prefixes.insert(
                            std::string_view(encoded[j]).substr(0, bytes));

            const FuzzyMatcher matcher(encoded[i], edits, nullptr);
            FuzzyMatcher::Cursor cursor(matcher);
            for (auto prefix : possible_prefixes) {
                if (!matcher.MayMatchPrefix(prefix) ||
                    !cursor.MayMatchPrefix(prefix))
                    throw std::runtime_error(
                        "fuzzy subtree excluded a possible continuation");
                if (!cursor.Evaluate(encoded[i]).matched)
                    throw std::runtime_error(
                        "prefix evaluation corrupted full-key state");
            }

            for (size_t j = 0; j < words.size(); ++j) {
                const auto result = matcher.Evaluate(encoded[j]);
                if (result.matched != (distances[j] <= edits))
                    return false;
                const auto bytes = result.rejected_prefix_bytes;
                if (!bytes)
                    continue;
                ++excluded;
                if (result.matched || bytes > encoded[j].size() ||
                    (bytes < encoded[j].size() &&
                     (static_cast<uint8_t>(encoded[j][bytes]) & 0xc0) ==
                         0x80) ||
                    possible_prefixes.contains(
                        std::string_view(encoded[j]).substr(0, bytes)))
                    throw std::runtime_error(
                        "fuzzy prefix skipped a possible Unicode continuation");
            }
        }
    }

    if (!excluded)
        throw std::runtime_error(
            "fuzzy matcher never reported rejected prefixes");
    return true;
}

bool
SubtreePrefixes() {
    for (size_t length :
         {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{129}}) {
        std::u32string query(length, U'é');
        query += U"中😀ab";
        const auto term = Encode(query);
        for (uint32_t edits = 0; edits <= 2; ++edits) {
            const FuzzyMatcher matcher(term, edits, nullptr);
            FuzzyMatcher::Cursor cursor(matcher);
            auto swapped = query;
            std::swap(swapped[swapped.size() - 2], swapped.back());
            for (const auto& key :
                 {term, Encode(swapped), Encode(query + U"é中")}) {
                const auto scalars =
                    boost::locale::conv::utf_to_utf<char32_t>(key);
                const bool matches = Distance(query, scalars) <= edits;
                for (size_t bytes = key.size() + 1; bytes-- > 0;) {
                    const auto prefix = std::string_view(key).substr(0, bytes);
                    const auto immutable = matcher.MayMatchPrefix(prefix);
                    fail_any = true;
                    const auto cached = cursor.MayMatchPrefix(prefix);
                    fail_any = false;
                    if (immutable != cached || (matches && !cached) ||
                        cursor.Evaluate(key).matched != matches)
                        throw std::runtime_error(
                            "fuzzy partial UTF-8 prefix changed matching");
                }
            }
            if (matcher.MayMatchPrefix("zzz") || cursor.MayMatchPrefix("zzz"))
                throw std::runtime_error(
                    "fuzzy subtree never rejects dead prefixes");
        }
    }

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    const FuzzyMatcher matcher("a", 2, &context);
    FuzzyMatcher::Cursor cursor(matcher);
    source.requestCancellation();
    return Fails([&] { cursor.MayMatchPrefix("\xf0"); }, milvus::FollyCancel) &&
           Fails([&] { matcher.MayMatchPrefix(""); }, milvus::FollyCancel);
}

bool
Edges() {
    struct Case {
        std::u32string a, b;
        size_t distance;
    };

    const Case cases[] = {{U"", U"", 0},
                          {U"ab", U"ba", 1},
                          {U"abcd", U"badc", 2},
                          {U"CA", U"ABC", 3},
                          {U"ab", U"bca", 3},
                          {U"abc", U"bca", 2},
                          {U"aab", U"aba", 1},
                          {U"a", U"A", 1},
                          {U"é", U"e\u0301", 2},
                          {U"中😀", U"😀中", 1},
                          {std::u32string{U'a', U'\0', U'b'}, U"ab", 1},
                          {U"a\nb", U"a\nb", 0},
                          {U"\U0010ffff", U"", 1},
                          {U"a", std::u32string(257, U'a'), 256}};

    for (const auto& c : cases) {
        if (Distance(c.a, c.b) != c.distance)
            return false;
        for (uint32_t edits = 0; edits <= 2; ++edits)
            if (FuzzyMatcher(Encode(c.a), edits, nullptr)
                    .Matches(Encode(c.b)) != (c.distance <= edits))
                return false;
    }

    for (uint32_t edits = 0; edits <= 2; ++edits) {
        const FuzzyMatcher empty({}, edits, nullptr);
        if (!empty.Matches({}) || empty.Matches("abc"))
            return false;
    }

    std::string term = "abc";
    const FuzzyMatcher owned(term, 1, nullptr);
    term.assign(8192, 'z');
    if (!owned.Matches("acb") || owned.Matches("zz"))
        return false;

    std::vector<std::future<bool>> tasks;
    for (size_t i = 0; i < 4; ++i)
        tasks.push_back(std::async(std::launch::async, [&] {
            for (size_t n = 0; n < 1000; ++n)
                if (!owned.Matches("acb") || owned.Matches("zz"))
                    return false;
            return true;
        }));
    for (auto& task : tasks)
        if (!task.get())
            return false;
    return true;
}

// NUL/DEL and multibyte neighbors must all count as one scalar.
bool
AsciiScalars() {
    for (char32_t ascii = 0; ascii < 128; ++ascii) {
        for (const auto& query :
             {std::u32string{ascii}, std::u32string{ascii, U'\u0080', U'😀'}}) {
            const std::vector<std::u32string> keys{query,
                                                   query + U"a",
                                                   U"a" + query,
                                                   query.substr(1),
                                                   U"\u0080" + query};
            for (uint32_t edits = 0; edits <= 2; ++edits) {
                const FuzzyMatcher matcher(Encode(query), edits, nullptr);
                FuzzyMatcher::Cursor cursor(matcher);
                for (const auto& key : keys) {
                    const auto bytes = Encode(key);
                    const auto expected = matcher.Evaluate(bytes);
                    const auto actual = cursor.Evaluate(bytes);
                    if (expected.matched != (Distance(query, key) <= edits) ||
                        actual.matched != expected.matched ||
                        actual.rejected_prefix_bytes !=
                            expected.rejected_prefix_bytes)
                        throw std::runtime_error(
                            "ASCII scalar oracle mismatch");
                }
            }
        }
    }
    return true;
}

// Exercise the 64-bit state boundary against the full scalar-matrix oracle.
bool
ShortQueryBoundaries() {
    std::mt19937 random(46163);
    constexpr std::array<char32_t, 7> alphabet{
        0, U'a', U'b', U'é', U'中', U'😀', 0x10ffff};
    for (const size_t length : {1, 2, 7, 31, 32, 62, 63, 64, 65}) {
        for (size_t trial = 0; trial < 32; ++trial) {
            std::u32string query(length, 0);
            for (size_t i = 0; i < length; ++i)
                query[i] = trial % 2 ? 0x10000 + i * 257
                                     : alphabet[random() % alphabet.size()];

            const size_t at = trial % length;
            std::vector<std::u32string> keys{query, query, query, query, query};
            keys[1].insert(at, 1, U'x');
            keys[2].erase(at, 1);
            if (length > 1)
                std::swap(keys[3][at], keys[3][(at + 1) % length]);
            keys[4][at] = U'y';
            keys[4][length / 2] = U'z';
            keys[4].back() = U'w';
            keys.push_back(query);
            if (length > 1)
                std::swap(keys.back()[length - 1], keys.back()[length - 2]);

            const auto encoded_query = Encode(query);
            for (uint32_t edits = 0; edits <= 2; ++edits) {
                const FuzzyMatcher matcher(encoded_query, edits, nullptr);
                for (const auto& key : keys) {
                    const auto encoded = Encode(key);
                    const bool expected = Distance(query, key) <= edits;
                    const auto result = matcher.Evaluate(encoded);
                    if (result.matched != expected)
                        throw std::runtime_error(
                            "short fuzzy boundary result mismatch");
                    if (expected)
                        for (const auto prefix : {size_t{0},
                                                  size_t{1},
                                                  key.size() / 2,
                                                  key.size()}) {
                            if (prefix > key.size())
                                continue;
                            if (matcher
                                    .Evaluate(
                                        Encode(std::u32string_view(key).substr(
                                            0, prefix)))
                                    .rejected_prefix_bytes)
                                throw std::runtime_error(
                                    "short fuzzy prefix excluded a matching "
                                    "continuation");
                        }
                }
            }
        }
    }
    return true;
}

// Every constructor allocation is PMR-owned, refundable and cancellable.
bool
ShortQueryResources() {
    for (const auto& term :
         {std::string("abc"), Encode(std::u32string(63, U'中'))}) {
        avocet::test::Trace trace;
        size_t allocations;
        {
            FuzzyMatcher original(term, 2, nullptr, &trace);
            allocations = trace.calls;
            fail_any = true;
            bool matched;
            try {
                const FuzzyMatcher moved(std::move(original));
                matched = moved.Matches(term);
            } catch (...) {
                fail_any = false;
                throw;
            }
            fail_any = false;
            if (!matched || trace.calls != allocations || trace.peak > 4096)
                return false;
        }
        if (trace.used)
            return false;

        for (size_t allocation = 0; allocation < allocations; ++allocation) {
            trace.Reset();
            trace.fail_at = allocation;
            bool failed = false;
            try {
                FuzzyMatcher matcher(term, 2, nullptr, &trace);
            } catch (const std::bad_alloc&) {
                failed = true;
            }
            if (!failed || trace.used)
                return false;
            trace.Reset();
            folly::CancellationSource source;
            milvus::OpContext context(source.getToken());
            trace.cancel = &source;
            trace.cancel_at = allocation;
            if (!Fails([&] { FuzzyMatcher matcher(term, 2, &context, &trace); },
                       milvus::FollyCancel) ||
                trace.used)
                return false;
        }
    }
    return true;
}

// Reusing scalar states must preserve exact rejection endpoints in any key order.
bool
CursorQueries() {
    static_assert(!std::is_copy_constructible_v<FuzzyMatcher::Cursor>);
    static_assert(std::is_nothrow_move_constructible_v<FuzzyMatcher::Cursor>);
    std::vector<std::u32string> words{U""};
    size_t begin = 0, end = 1;
    for (unsigned depth = 0; depth < 4; ++depth) {
        for (size_t i = begin; i < end; ++i)
            for (char32_t c : std::u32string_view(U"ab中😀"))
                words.push_back(words[i] + c);
        begin = end;
        end = words.size();
    }

    auto ordered = words;
    std::sort(ordered.begin(), ordered.end());
    std::mt19937 random(672611);

    const auto check = [](auto& cursor,
                          const auto& matcher,
                          const auto& query,
                          uint32_t edits,
                          const auto& key) {
        auto bytes = Encode(key);
        const auto actual = cursor.Evaluate(bytes);
        const auto expected = matcher.Evaluate(bytes);
        if (actual.matched != (Distance(query, key) <= edits) ||
            actual.matched != expected.matched ||
            actual.rejected_prefix_bytes != expected.rejected_prefix_bytes)
            throw std::runtime_error("fuzzy cursor changed match or prefix");
        bytes.assign(1024, 'x');
    };

    for (const auto& query : words)
        for (uint32_t edits = 0; edits <= 2; ++edits) {
            const FuzzyMatcher matcher(Encode(query), edits, nullptr);
            FuzzyMatcher::Cursor cursor(matcher), other(matcher);
            for (const auto& key : ordered)
                check(cursor, matcher, query, edits, key);
            for (auto it = ordered.rbegin(); it != ordered.rend(); ++it) {
                check(cursor, matcher, query, edits, *it);
                check(other, matcher, query, edits, *it);
            }
            auto shuffled = ordered;
            std::shuffle(shuffled.begin(), shuffled.end(), random);
            for (const auto& key : shuffled)
                check(cursor, matcher, query, edits, key);
        }

    for (size_t length : {1, 2, 7, 31, 62, 63, 64, 65})
        for (unsigned trial = 0; trial < 32; ++trial) {
            std::u32string query(length, U'a');
            const std::u32string alphabet{
                0, U'a', U'b', U'é', U'中', U'😀', 0x10ffff};
            for (auto& c : query) c = alphabet[random() % alphabet.size()];
            std::vector<std::u32string> keys{query,
                                             query + U"xx",
                                             query + U"xxx",
                                             query.substr(1),
                                             query,
                                             query,
                                             U"",
                                             query};
            keys[4][trial % length] = U'z';
            if (length > 1)
                std::swap(keys[5][length - 1], keys[5][length - 2]);
            for (uint32_t edits = 0; edits <= 2; ++edits) {
                const FuzzyMatcher matcher(Encode(query), edits, nullptr);
                FuzzyMatcher::Cursor cursor(matcher);
                for (const auto& key : keys)
                    check(cursor, matcher, query, edits, key);
            }
        }

    // Fill the entire UTF-8 byte bound, including the first dead scalar.
    for (size_t length : {1, 63}) {
        const std::u32string query(length, 0x10ffff);
        const FuzzyMatcher matcher(Encode(query), 2, nullptr);
        FuzzyMatcher::Cursor cursor(matcher);
        for (size_t extra : {0, 2, 3, 1, 3, 0})
            check(cursor,
                  matcher,
                  query,
                  2,
                  query + std::u32string(extra, 0x10ffff));
    }

    const FuzzyMatcher shared("abcdef", 2, nullptr);
    std::vector<std::future<bool>> tasks;
    for (unsigned worker = 0; worker < 4; ++worker)
        tasks.push_back(std::async(std::launch::async, [&] {
            FuzzyMatcher::Cursor cursor(shared);
            for (unsigned i = 0; i < 1000; ++i)
                if (!cursor.Evaluate("abcedf").matched ||
                    cursor.Evaluate("zzzzzz").matched)
                    return false;
            return true;
        }));
    for (auto& task : tasks)
        if (!task.get())
            return false;
    return true;
}

// Cursor storage is query-owned, length-bounded and fully refundable on failure.
bool
CursorResources() {
    for (size_t length : {0, 1, 8, 63, 64})
        for (uint32_t edits = 0; edits <= 2; ++edits) {
            const auto term = Encode(std::u32string(length, U'中'));
            avocet::test::Trace trace;
            folly::CancellationSource source;
            milvus::OpContext context(source.getToken());
            const FuzzyMatcher matcher(term, edits, &context, &trace);
            const auto initial = trace.used;
            trace.Reset();
            {
                FuzzyMatcher::Cursor original(matcher);
                const auto calls = trace.calls;
                fail_any = true;
                bool matched;
                try {
                    FuzzyMatcher::Cursor cursor(std::move(original));
                    matched = cursor.Evaluate(term).matched &&
                              cursor.Evaluate(term).matched;
                } catch (...) {
                    fail_any = false;
                    throw;
                }
                fail_any = false;
                if (!matched || trace.calls != calls)
                    return false;
            }

            const auto allocations = trace.calls;
            if (trace.used != initial ||
                trace.peak - initial > 64 * (length + 4))
                return false;

            if (edits != 2 || length == 0 || length >= 64) {
                if (allocations)
                    return false;
            } else if (!allocations)
                return false;

            for (size_t allocation = 0; allocation < allocations;
                 ++allocation) {
                trace.Reset();
                trace.fail_at = allocation;
                bool failed = false;
                try {
                    FuzzyMatcher::Cursor cursor(matcher);
                } catch (const std::bad_alloc&) {
                    failed = true;
                }
                if (!failed || trace.used != initial)
                    return false;
                trace.Reset();
                folly::CancellationSource cancelled;
                milvus::OpContext cancelled_context(cancelled.getToken());
                const FuzzyMatcher cancellable(
                    term, edits, &cancelled_context, &trace);
                const auto before = trace.used;
                trace.Reset();
                trace.cancel = &cancelled;
                trace.cancel_at = allocation;
                if (!Fails([&] { FuzzyMatcher::Cursor cursor(cancellable); },
                           milvus::FollyCancel) ||
                    trace.used != before)
                    return false;
            }
            trace.Reset();
            FuzzyMatcher::Cursor cursor(matcher);
            cursor.Evaluate(term);
            source.requestCancellation();
            if (!Fails([&] { cursor.Evaluate(term); }, milvus::FollyCancel) ||
                !Fails([&] { FuzzyMatcher::Cursor cancelled(matcher); },
                       milvus::FollyCancel))
                return false;
        }
    return true;
}

bool
LongKeys() {
    std::u32string query(131072, U'中');
    query[65535] = U'a';
    query[65536] = U'😀';
    const auto term = Encode(query);
    auto swapped = query;
    std::swap(swapped[65535], swapped[65536]);
    auto deleted = query;
    deleted.erase(65535, 1);
    auto two = query;
    two[1] = U'x';
    two.back() = U'y';
    auto three = two;
    three[65535] = U'z';

    const std::vector<std::string> keys{term,
                                        Encode(swapped),
                                        Encode(deleted),
                                        Encode(two),
                                        Encode(three),
                                        "x",
                                        ""};
    const size_t distances[] = {0, 1, 1, 2, 3, 131072, 131072};

    for (uint32_t edits = 0; edits <= 2; ++edits) {
        FuzzyMatcher original(term, edits, nullptr);
        fail_any = true;
        const FuzzyMatcher matcher(std::move(original));
        fail_any = false;
        for (size_t i = 0; i < keys.size(); ++i) {
            fail_any = true;
            bool matched;
            try {
                matched = matcher.Matches(keys[i]);
            } catch (...) {
                fail_any = false;
                throw;
            }
            fail_any = false;
            if (matched != (distances[i] <= edits))
                return false;
        }
    }
    return true;
}

bool
Failures() {
    for (uint32_t edits : {3u, 256u, std::numeric_limits<uint32_t>::max()})
        if (!Fails([&] { FuzzyMatcher invalid("", edits, nullptr); },
                   milvus::InvalidParameter))
            return false;

    for (auto term : {"\xff",
                      "abc\xc0\x80",
                      "\xed\xa0\x80",
                      "\xf4\x90\x80\x80",
                      "\xe4\xb8"})
        if (!Fails([&] { FuzzyMatcher invalid(term, 1, nullptr); },
                   milvus::UnexpectedError))
            return false;

    const std::string term(4096, 'a');
    fail_size = term.size() * sizeof(char32_t);
    bool failed = false;
    try {
        FuzzyMatcher matcher(term, 1, nullptr);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_size = 0;
    if (!failed)
        return false;

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    fail_size = term.size() * sizeof(char32_t);
    cancel_allocation = &source;
    const bool cancelled = Fails(
        [&] { FuzzyMatcher matcher(term, 1, &context); }, milvus::FollyCancel);
    fail_size = 0;
    cancel_allocation = nullptr;
    if (!cancelled || !Fails([&] { FuzzyMatcher matcher("a", 1, &context); },
                             milvus::FollyCancel))
        return false;

    folly::CancellationSource matching;
    milvus::OpContext match_context(matching.getToken());
    const FuzzyMatcher matcher("a", 1, &match_context);
    matching.requestCancellation();
    return Fails([&] { (void)matcher.Matches("a"); }, milvus::FollyCancel) &&
           FuzzyMatcher(term, 1, nullptr).Matches(term);
}
}  // namespace

TEST(AvocetFuzzyMatcher, Contracts) {
    DefaultMemoryResource resource;
    try {
        if (!SubtreePrefixes() || !Exhaustive() || !RejectedPrefixes() ||
            !Edges() || !AsciiScalars() || !ShortQueryBoundaries() ||
            !ShortQueryResources() || !CursorQueries() || !CursorResources() ||
            !LongKeys() || !Failures())
            throw std::runtime_error("fuzzy matcher contract failed");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        FAIL() << "contract check failed";
    }
}
