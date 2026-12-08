// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/matching/like_matcher.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <limits>
#include <new>
#include <string>
#include <vector>

namespace {
size_t fail_size = 0;
folly::CancellationSource* cancel_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_size && size == fail_size && !cancel_allocation) {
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
using namespace avocet::detail;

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
Encode(std::u32string_view units, ByteKeyType type) {
    std::string bytes;
    bytes.reserve(units.size() * 4);
    for (auto unit : units) {
        if (type == ByteKeyType::Bytes || unit < 0x80)
            bytes += char(unit);
        else if (unit < 0x800) {
            bytes += char(0xc0 | (unit >> 6));
            bytes += char(0x80 | (unit & 63));
        } else if (unit < 0x10000) {
            bytes += char(0xe0 | (unit >> 12));
            bytes += char(0x80 | ((unit >> 6) & 63));
            bytes += char(0x80 | (unit & 63));
        } else {
            bytes += char(0xf0 | (unit >> 18));
            bytes += char(0x80 | ((unit >> 12) & 63));
            bytes += char(0x80 | ((unit >> 6) & 63));
            bytes += char(0x80 | (unit & 63));
        }
    }
    return bytes;
}

std::vector<std::u32string>
Strings(std::u32string_view alphabet, size_t depth) {
    size_t total = 1, level = 1;
    for (size_t i = 0; i < depth; ++i) {
        level *= alphabet.size();
        total += level;
    }

    std::vector<std::u32string> values;
    values.reserve(total);
    values.emplace_back();

    size_t begin = 0, end = 1;
    for (size_t length = 1; length <= depth; ++length) {
        for (size_t i = begin; i < end; ++i)
            for (char32_t unit : alphabet) values.push_back(values[i] + unit);
        begin = end;
        end = values.size();
    }
    return values;
}

bool
Valid(std::u32string_view pattern) {
    bool escaped = false;
    for (auto unit : pattern) escaped = !escaped && unit == U'\\';
    return !escaped;
}

bool
Oracle(std::u32string_view pattern, std::u32string_view key) {
    std::vector<uint8_t> row(key.size() + 1), next(row.size());
    row[0] = 1;
    for (size_t i = 0; i < pattern.size(); ++i) {
        const bool escaped = pattern[i] == U'\\';
        const auto unit = pattern[escaped ? ++i : i];
        std::fill(next.begin(), next.end(), 0);
        if (!escaped && unit == U'%') {
            next[0] = row[0];
            for (size_t j = 1; j < row.size(); ++j)
                next[j] = row[j] || next[j - 1];
        } else {
            for (size_t j = 1; j < row.size(); ++j)
                next[j] = row[j - 1] &&
                          ((!escaped && unit == U'_') || unit == key[j - 1]);
        }
        row.swap(next);
    }
    return row.back();
}

bool
Exhaustive() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        const std::u32string alphabet =
            type == ByteKeyType::Bytes
                ? std::u32string{0, U'a', U'%', U'_', U'\\', 255, U'\n'}
                : std::u32string{0,
                                 U'a',
                                 U'%',
                                 U'_',
                                 U'\\',
                                 U'é',
                                 U'\u0301',
                                 U'中',
                                 U'😀',
                                 U'\n'};

        const auto patterns = Strings(alphabet, 3);
        const auto keys = Strings(alphabet, 2);
        std::vector<std::string> encoded;
        encoded.reserve(keys.size());
        for (const auto& key : keys) encoded.push_back(Encode(key, type));

        for (const auto& pattern : patterns) {
            const auto bytes = Encode(pattern, type);
            if (!Valid(pattern)) {
                if (!Fails([&] { LikeMatcher bad(bytes, type, nullptr); },
                           milvus::ExprInvalid))
                    return false;
                continue;
            }

            const LikeMatcher matcher(bytes, type, nullptr);
            for (size_t i = 0; i < keys.size(); ++i)
                if (matcher.Matches(encoded[i]) != Oracle(pattern, keys[i]))
                    return false;
        }
    }
    return true;
}

bool
Edges() {
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        for (char byte : std::string(R"(\.+*?()|[]{}^$)")) {
            const std::string pattern =
                byte == '\\' ? "\\\\" : std::string(1, byte);
            const LikeMatcher matcher(pattern, type, nullptr);
            if (!matcher.Matches(std::string(1, byte)) ||
                matcher.Matches("a") || matcher.Matches({}))
                return false;
        }
        const LikeMatcher empty({}, type, nullptr), any("%", type, nullptr);
        if (!empty.Matches({}) || empty.Matches("x") || !any.Matches({}))
            return false;
        std::string pattern = "a%";
        const LikeMatcher owned(pattern, type, nullptr);
        pattern.assign("z_");
        if (!owned.Matches("abc") || owned.Matches("zz"))
            return false;
        const LikeMatcher long_pattern(std::string(512, '_'), type, nullptr);
        if (!long_pattern.Matches(std::string(512, 'x')) ||
            long_pattern.Matches(std::string(511, 'x')))
            return false;
    }

    const LikeMatcher byte("_", ByteKeyType::Bytes, nullptr);
    for (unsigned i = 0; i < 256; ++i)
        if (!byte.Matches(std::string(1, char(i))))
            return false;

    const LikeMatcher scalar("_", ByteKeyType::Utf8, nullptr);
    for (char32_t unit : {U'中', U'😀', U'\U0010ffff', U'\u0301', U'\0', U'\n'})
        if (!scalar.Matches(Encode(std::u32string{unit}, ByteKeyType::Utf8)))
            return false;
    if (scalar.Matches("e\xcc\x81") || byte.Matches("😀"))
        return false;

    if (!Fails([] { LikeMatcher bad("\xff", ByteKeyType::Utf8, nullptr); },
               milvus::UnexpectedError))
        return false;
    return LikeMatcher("\xff", ByteKeyType::Bytes, nullptr).Matches("\xff");
}

bool
Failures() {
    for (int64_t budget :
         {int64_t{0}, int64_t{-1}, std::numeric_limits<int64_t>::max()})
        if (!Fails(
                [&] {
                    LikeMatcher bad("%", ByteKeyType::Bytes, nullptr, budget);
                },
                milvus::UnexpectedError))
            return false;

    if (!Fails(
            [] { LikeMatcher bad("%", static_cast<ByteKeyType>(99), nullptr); },
            milvus::UnexpectedError))
        return false;

    for (int64_t budget : {1, 2, 64})
        if (!Fails(
                [&] {
                    LikeMatcher small(
                        "%a_", ByteKeyType::Utf8, nullptr, budget);
                },
                milvus::InsufficientResource))
            throw std::runtime_error("LIKE accepted insufficient budget " +
                                     std::to_string(budget));

    if (!LikeMatcher("%a_", ByteKeyType::Utf8, nullptr).Matches("za0"))
        return false;

    std::string pattern(4096, 'a');
    fail_size = pattern.size() + 1;
    bool failed = false;
    try {
        LikeMatcher matcher(pattern, ByteKeyType::Bytes, nullptr);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_size = 0;
    if (!failed)
        return false;

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    fail_size = pattern.size() + 1;
    cancel_allocation = &source;
    const bool cancelled = Fails(
        [&] { LikeMatcher matcher(pattern, ByteKeyType::Bytes, &context); },
        milvus::FollyCancel);
    fail_size = 0;
    cancel_allocation = nullptr;
    if (!cancelled)
        return false;

    folly::CancellationSource matching;
    milvus::OpContext match_context(matching.getToken());
    const LikeMatcher matcher("%", ByteKeyType::Utf8, &match_context);
    matching.requestCancellation();
    return Fails([&] { (void)matcher.Matches("x"); }, milvus::FollyCancel) &&
           LikeMatcher(pattern, ByteKeyType::Bytes, nullptr).Matches(pattern);
}

bool
SmallBudget() {
    const std::u32string pattern = U"%a%b%c%d%e%f%g%";
    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        const LikeMatcher matcher(Encode(pattern, type), type, nullptr, 4096);
        for (const auto& tail :
             {U"abcdefg", U"aabbccddeeffgg", U"abcdef", U"gfedcba"}) {
            const auto key = std::u32string(5000, U'x') + tail;
            if (matcher.Matches(Encode(key, type)) != Oracle(pattern, key))
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetLikeMatcher, Contracts) {
    if (!Exhaustive() || !Edges() || !Failures() || !SmallBudget())
        throw std::runtime_error("LIKE matcher contract failed");
}
