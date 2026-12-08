// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/matching/regex_matcher.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <array>
#include <cstdlib>
#include <dlfcn.h>
#include <future>
#include <iostream>
#include <limits>
#include <new>
#include <string>
#include <vector>

namespace {
size_t fail_size = 0;
folly::CancellationSource* cancel_allocation = nullptr;
}  // namespace

// Interpose allocations in shared RE2 providers as well as the executable.
void*
operator new(size_t size) {
    static const auto allocate =
        reinterpret_cast<void* (*)(size_t)>(dlsym(RTLD_NEXT, "_Znwm"));
    if (!allocate)
        std::abort();
    if (fail_size && size == fail_size && !cancel_allocation) {
        fail_size = 0;
        throw std::bad_alloc();
    }
    auto* result = allocate(size);
    if (fail_size && size == fail_size && cancel_allocation) {
        fail_size = 0;
        cancel_allocation->requestCancellation();
    }
    return result;
}

namespace {
using namespace avocet::detail;
using namespace std::literals;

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
Quote(std::string_view literal) {
    std::string result;
    for (char byte : literal) {
        if (R"(\.+*?()|[]{}^$)"sv.find(byte) != std::string_view::npos)
            result += '\\';
        result += byte;
    }
    return result;
}

bool
Literals() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        std::vector<std::string> words{"",
                                       "a",
                                       "ab",
                                       "ba",
                                       "\n",
                                       "a\nb",
                                       std::string("a\0b", 3),
                                       "\\",
                                       ".*",
                                       "[a]",
                                       "^$",
                                       "中",
                                       "😀",
                                       "é",
                                       "e\xcc\x81"};
        if (type == ByteKeyType::Bytes)
            for (unsigned byte = 0; byte < 256; ++byte)
                words.emplace_back(1, char(byte));

        const auto literals = words;
        for (const auto& word : literals) {
            words.push_back("x" + word);
            words.push_back(word + "\n");
            words.push_back("x" + word + "z");
        }

        for (const auto& literal : literals) {
            const auto quoted = Quote(literal);
            const RegexMatcher partial(quoted, type, nullptr);
            const RegexMatcher begin("^" + quoted, type, nullptr);
            const RegexMatcher end(quoted + "$", type, nullptr);
            const RegexMatcher exact("^" + quoted + "$", type, nullptr);
            for (const auto& word : words)
                if (partial.Matches(word) !=
                        (word.find(literal) != std::string::npos) ||
                    begin.Matches(word) != word.starts_with(literal) ||
                    end.Matches(word) != word.ends_with(literal) ||
                    exact.Matches(word) != (word == literal))
                    return false;
        }
    }
    return true;
}

bool
Syntax() {
    struct Case {
        std::string_view pattern, key;
        bool expected;
    };

    const Case cases[] = {{"", "", true},
                          {"", "x", true},
                          {"a", "za0", true},
                          {"^a$", "za0", false},
                          {".", "\n", true},
                          {"(?-s:.)", "\n", false},
                          {"(?s:.)", "\n", true},
                          {"^a.b$", "a\0b"sv, true},
                          {"\0"sv, "a\0b"sv, true},
                          {"^b", "a\nb", false},
                          {"(?m)^b$", "a\nb\nc", true},
                          {"b$", "b\n", false},
                          {"(?i)abc", "xAbCy", true},
                          {"abc", "xAbCy", false},
                          {"a|bc", "xbcx", true},
                          {"(?:ab)+", "zababx", true},
                          {"^a{2,3}$", "aa", true},
                          {"^a{2,3}$", "aaaa", false},
                          {"^a?$", "", true},
                          {"a.*?b", "xa\nbx", true},
                          {"^[a-c]+$", "abcc", true},
                          {"^[^a-c]+$", "\nZ", true},
                          {R"(\bcat\b)", "a cat!", true},
                          {R"(\bcat\b)", "scatter", false},
                          {R"(\Aabc\z)", "abc", true},
                          {R"(\Aabc\z)", "abc\n", false},
                          {R"(\d+)", "x42y", true},
                          {R"(\Q.*[x]\E)", "z.*[x]z", true},
                          {"(?P<word>abc)", "zabc", true},
                          {R"(\x{61}\x62)", "zab", true},
                          {"%_", "a%_b", true},
                          {"%_", "ab", false}};
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8})
        for (const auto& c : cases)
            if (RegexMatcher(c.pattern, type, nullptr).Matches(c.key) !=
                c.expected)
                throw std::runtime_error("regex case failed: " +
                                         std::string(c.pattern));

    const Case unicode[] = {{"^.$", "😀", true},
                            {"^.$", "e\xcc\x81", false},
                            {"^..$", "e\xcc\x81", true},
                            {R"(^\p{Greek}+$)", "αβΩ", true},
                            {R"(^\p{Greek}+$)", "α中", false},
                            {"(?i)é", "É", true},
                            {"é", "e\xcc\x81", false},
                            {R"(^\w+$)", "é", false},
                            {R"(\C)", "😀", true},
                            {R"(^\C$)", "😀", false},
                            {"^.$", "\xf4\x8f\xbf\xbf", true}};

    for (const auto& c : unicode)
        if (RegexMatcher(c.pattern, ByteKeyType::Utf8, nullptr)
                .Matches(c.key) != c.expected)
            throw std::runtime_error("Unicode regex case failed: " +
                                     std::string(c.pattern));

    if (RegexMatcher("^.$", ByteKeyType::Bytes, nullptr).Matches("😀"))
        return false;
    return RegexMatcher("^....$", ByteKeyType::Bytes, nullptr).Matches("😀");
}

bool
Ownership() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        const RegexMatcher empty({}, type, nullptr);
        if (!empty.Matches({}) || !empty.Matches("x"))
            return false;
        std::string pattern = "a.*b";
        const RegexMatcher matcher(pattern, type, nullptr);
        pattern.assign(8192, 'z');
        if (!matcher.Matches("xa\nbx") || matcher.Matches("zz"))
            return false;
        std::vector<std::future<bool>> tasks;
        tasks.reserve(8);
        for (size_t i = 0; i < 8; ++i)
            tasks.push_back(std::async(std::launch::async, [&] {
                for (size_t n = 0; n < 1000; ++n)
                    if (!matcher.Matches("xa\nbx") || matcher.Matches("zz"))
                        return false;
                return true;
            }));
        for (auto& task : tasks)
            if (!task.get())
                return false;
    }
    return true;
}

bool
Failures() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        for (auto invalid : {"\\",
                             "[",
                             "(",
                             ")",
                             "[z-a]",
                             "*a",
                             "a{1001}",
                             "a**",
                             "[[:bad:]]",
                             "(?=x)",
                             "(?<=x)",
                             "(a)\\1",
                             "\\q",
                             "(?P<>a)"})
            if (!Fails([&] { RegexMatcher bad(invalid, type, nullptr); },
                       milvus::InvalidParameter))
                throw std::runtime_error("regex accepted invalid pattern: " +
                                         std::string(invalid));

        for (int64_t budget :
             {int64_t{0}, int64_t{-1}, std::numeric_limits<int64_t>::max()})
            if (!Fails([&] { RegexMatcher bad("a", type, nullptr, budget); },
                       milvus::UnexpectedError))
                return false;

        for (int64_t budget : {1, 2, 64})
            if (!Fails([&] { RegexMatcher bad("a.*b", type, nullptr, budget); },
                       milvus::InsufficientResource))
                return false;

        if (!Fails(
                [&] {
                    RegexMatcher bad(
                        std::string(768 * 1024, '.'), type, nullptr);
                },
                milvus::InsufficientResource))
            throw std::runtime_error("large regex did not hit budget");
    }

    if (!Fails(
            [] {
                RegexMatcher bad("x", static_cast<ByteKeyType>(99), nullptr);
            },
            milvus::UnexpectedError) ||
        !Fails([] { RegexMatcher bad("\xff", ByteKeyType::Utf8, nullptr); },
               milvus::UnexpectedError))
        return false;

    if (!RegexMatcher("\xff", ByteKeyType::Bytes, nullptr).Matches("\xff"))
        return false;

    // RE2 first allocates its owned std::string object, including when its
    // implementation is provided by a transitive shared library.
    const std::string pattern(4096, 'a');
    fail_size = sizeof(std::string);
    bool failed = false;
    try {
        RegexMatcher matcher(pattern, ByteKeyType::Bytes, nullptr);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_size = 0;
    if (!failed)
        throw std::runtime_error("allocation injection did not fire");

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    fail_size = sizeof(std::string);
    cancel_allocation = &source;
    const bool cancelled = Fails(
        [&] { RegexMatcher matcher(pattern, ByteKeyType::Bytes, &context); },
        milvus::FollyCancel);
    fail_size = 0;
    cancel_allocation = nullptr;
    if (!cancelled ||
        !Fails([&] { RegexMatcher matcher("[", ByteKeyType::Utf8, &context); },
               milvus::FollyCancel))
        return false;

    folly::CancellationSource matching;
    milvus::OpContext match_context(matching.getToken());
    const RegexMatcher matcher("a", ByteKeyType::Utf8, &match_context);
    matching.requestCancellation();
    return Fails([&] { (void)matcher.Matches("a"); }, milvus::FollyCancel) &&
           RegexMatcher(pattern, ByteKeyType::Bytes, nullptr).Matches(pattern);
}

bool
SmallBudget() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        const RegexMatcher matcher("a.*b.*c.*d.*e.*f.*g", type, nullptr, 4096);
        for (const auto tail :
             {"abcdefg", "aabbccddeeffgg", "abcdef", "gfedcba"}) {
            const std::string key = std::string(5000, 'x') + tail;
            size_t next = 0;
            for (char unit : key)
                if (next < 7 && unit == "abcdefg"[next])
                    ++next;
            if (matcher.Matches(key) != (next == 7))
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetRegexMatcher, Contracts) {
    if (!Literals())
        throw std::runtime_error("regex literal predicates failed");
    if (!Syntax())
        throw std::runtime_error("regex syntax cases failed");
    if (!Ownership())
        throw std::runtime_error("regex ownership failed");
    if (!Failures())
        throw std::runtime_error("regex failure handling failed");
    if (!SmallBudget())
        throw std::runtime_error("regex small-budget matching failed");
}
