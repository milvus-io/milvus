// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "base/utf8.h"
#include "common/OpContext.h"
#include <array>
#include <iostream>
#include <new>
#include <string>
#include <vector>

namespace {
thread_local bool no_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (no_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
using avocet::detail::ValidateUtf8;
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

bool
Malformed() {
    for (auto key : {"\x80"sv,
                     "\xbf"sv,
                     "\xc0\x80"sv,
                     "\xc1\xbf"sv,
                     "\xc2"sv,
                     "\xc2\x7f"sv,
                     "\xe0\x80\x80"sv,
                     "\xe0\x9f\xbf"sv,
                     "\xed\xa0\x80"sv,
                     "\xed\xbf\xbf"sv,
                     "\xf0\x80\x80\x80"sv,
                     "\xf0\x8f\xbf\xbf"sv,
                     "\xf4\x90\x80\x80"sv,
                     "\xf5\x80\x80\x80"sv,
                     "\xf8\x88\x80\x80\x80"sv,
                     "\xff"sv,
                     "valid\0\xed\xa0\x80"sv}) {
        for (auto code : {milvus::UnexpectedError, milvus::DataFormatBroken})
            if (!Fails([&] { ValidateUtf8(key, code); }, code))
                return false;
    }
    return true;
}

bool
ScalarValues() {
    // Independent encoding arithmetic, including noncharacters and embedded NUL.
    for (uint32_t cp = 0; cp <= 0x10ffff; ++cp) {
        if (cp >= 0xd800 && cp <= 0xdfff)
            continue;
        std::array<char, 4> key;
        size_t size = 0;
        if (cp <= 0x7f)
            key[size++] = char(cp);
        else if (cp <= 0x7ff) {
            key[size++] = char(0xc0 | (cp >> 6));
            key[size++] = char(0x80 | (cp & 63));
        } else if (cp <= 0xffff) {
            key[size++] = char(0xe0 | (cp >> 12));
            key[size++] = char(0x80 | ((cp >> 6) & 63));
            key[size++] = char(0x80 | (cp & 63));
        } else {
            key[size++] = char(0xf0 | (cp >> 18));
            key[size++] = char(0x80 | ((cp >> 12) & 63));
            key[size++] = char(0x80 | ((cp >> 6) & 63));
            key[size++] = char(0x80 | (cp & 63));
        }

        no_allocation = true;
        ValidateUtf8({key.data(), size}, milvus::UnexpectedError);
        no_allocation = false;

        // Every width/lead boundary; exhaustive valid scalars above avoid shared codec logic.
        if (cp % 4096 == 0 || cp == 0x80 || cp == 0x800 || cp == 0x10000)
            for (size_t length = 1; length < size; ++length)
                if (!Fails(
                        [&] {
                            ValidateUtf8({key.data(), length},
                                         milvus::DataFormatBroken);
                        },
                        milvus::DataFormatBroken))
                    return false;
    }

    for (auto key : {""sv,
                     "a\0b"sv,
                     "中😀é"sv,
                     "e\xcc\x81"sv,
                     "\xef\xbb\xbf"sv,
                     "\xef\xbf\xbf"sv}) {
        no_allocation = true;
        ValidateUtf8(key, milvus::UnexpectedError);
        no_allocation = false;
    }

    std::string long_key(131073, '\0');
    long_key += "中😀";
    no_allocation = true;
    ValidateUtf8(long_key, milvus::UnexpectedError);
    no_allocation = false;

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    return Fails(
               [&] {
                   ValidateUtf8(long_key, milvus::UnexpectedError, &context);
               },
               milvus::FollyCancel) &&
           Fails([&] { ValidateUtf8({}, milvus::UnexpectedError, &context); },
                 milvus::FollyCancel);
}

// Keep the borrowed view's end at the allocation boundary for sanitizer checks.
bool
AsciiBoundaries() {
    for (size_t offset = 0; offset < 16; ++offset) {
        for (size_t length = 0; length < 33; ++length) {
            std::vector<char> data(offset + length, 'a');
            if (length)
                data.back() = '\0';
            const std::string_view view =
                length ? std::string_view(data.data() + offset, length)
                       : std::string_view{};
            no_allocation = true;
            ValidateUtf8(view, milvus::UnexpectedError);
            no_allocation = false;
        }
    }

    for (size_t prefix :
         {0, 1, 7, 8, 9, 15, 16, 4093, 4094, 4095, 4096, 4097}) {
        for (auto bytes : {"中😀é"sv,
                           "\0\x7f"sv,
                           "\x80"sv,
                           "\xc2"sv,
                           "\xe0\x80\x80"sv,
                           "\xed\xa0\x80"sv,
                           "\xf4\x90\x80\x80"sv,
                           "\xff"sv}) {
            const bool valid = bytes == "中😀é"sv || bytes == "\0\x7f"sv;
            for (size_t suffix : {0, 1, 7, 8, 4096}) {
                const auto key = std::string(prefix, 'a') + std::string(bytes) +
                                 std::string(suffix, 'b');
                for (const auto code :
                     {milvus::UnexpectedError, milvus::DataFormatBroken}) {
                    if (valid) {
                        no_allocation = true;
                        ValidateUtf8(key, code);
                        no_allocation = false;
                    } else if (!Fails([&] { ValidateUtf8(key, code); }, code)) {
                        return false;
                    }
                }
            }
        }
    }
    return true;
}
}  // namespace

TEST(AvocetUtf8, Contracts) {
    try {
        if (!Malformed() || !ScalarValues() || !AsciiBoundaries())
            throw std::runtime_error("UTF-8 validation contract failed");
    } catch (...) {
        no_allocation = false;
        throw;
    }
}
