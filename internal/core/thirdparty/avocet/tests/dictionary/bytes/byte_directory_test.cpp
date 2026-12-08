// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_directory.h"
#include "dictionary/bytes/byte_block.h"
#include "dictionary/numeric/directory_format.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <random>
#include <string>

namespace {
thread_local bool reject_allocation = false;

struct NoAllocation {
    NoAllocation() {
        reject_allocation = true;
    }

    ~NoAllocation() {
        reject_allocation = false;
    }
};
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t bytes) {
    if (reject_allocation)
        throw std::bad_alloc();
    return __real__Znwm(bytes);
}

namespace {
using namespace avocet::detail;
using namespace std::literals;
static_assert(sizeof(ByteDirectoryView) <= 4 * sizeof(size_t));

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == code;
    }
    return false;
}

std::string
Key(uint32_t value) {
    std::string key(4, '\0');
    for (size_t i = 0; i < 4; ++i)
        key[i] = static_cast<char>(value >> (24 - i * 8));
    return key;
}

const std::array<ByteDictionaryBlock, 1> kBlock{{{"a", {0, 34}}}};
const std::vector<uint8_t>
    kBytes{'A', 'V', 'O', 'C', 'E', 'T', 'I', 'X', 1,  0, 0, 0, 1,
           8,   1,   0,   5,   0,   0,   0,   0,   0,  0, 0, 1, 0,
           0,   0,   0,   0,   0,   0,   34,  0,   0,  0, 0, 0, 0,
           0,   0,   0,   0,   0,   0,   0,   0,   0,  1, 0, 0, 0,
           1,   0,   0,   0,   0,   0,   0,   0,  // First-key payload size.
           0,   0,   0,   0,   0,   0,   0,   0,   34, 0, 0, 0, 0,
           0,   0,   0,  // Block region.
           0,   0,   0,   0,   0,   0,   0,   0,   1,  0, 0, 0, 0,
           0,   0,   0,   'a'};

bool
CheckFixedAndEmpty() {
    if (EncodeByteDirectory({5, 1, 34, 0, kBlock}) != kBytes ||
        ByteDirectoryEncodedSize(std::span(kBytes).first(60)) != kBytes.size())
        return false;

    const auto empty_bytes = EncodeByteDirectory({7, 0, 0, 0, {}});
    const std::array<ByteDictionaryBlock, 1> empty_key{{{"", {0, 33}}}};
    const auto empty_key_bytes = EncodeByteDirectory({1, 1, 33, 0, empty_key});

    NoAllocation guard;
    const ByteDirectoryView view(kBytes), empty(empty_bytes),
        keyed(empty_key_bytes);
    return empty_bytes.size() == 68 && view.DocumentCount() == 5 &&
           view.TermCount() == 1 && view.DictionaryBytes() == 34 &&
           view.PostingBytes() == 0 && view.BlockCount() == 1 &&
           view.Block(0).first_key == "a" &&
           view.Block(0).first_key.data() ==
               reinterpret_cast<const char*>(kBytes.data() + 92) &&
           !view.FindBlock("") && view.FindBlock("a") == 0 &&
           view.FindBlock("b") == 0 && empty.DocumentCount() == 7 &&
           empty.TermCount() == 0 && empty.BlockCount() == 0 &&
           !empty.FindBlock("a") && keyed.FindBlock("") == 0;
}

bool
CheckNarrowVersions() {
    for (bool positioned : {false, true}) {
        auto blocks = kBlock;
        blocks[0].region.length = positioned ? 50 : 34;
        const ByteIndexDirectory description{
            5,
            1,
            positioned ? 50u : 34u,
            0,
            blocks,
            positioned ? ByteKeyType::Utf8 : ByteKeyType::Bytes,
            positioned ? std::optional<uint64_t>(1) : std::nullopt,
            DictionaryKind::Sorted,
            false,
            false,
            true};

        auto expected = kBytes;
        expected[8] = positioned ? 8 : 7;
        if (positioned) {
            expected[13] = 9;
            expected[32] = 50;
            expected.insert(expected.begin() + 60, 8, 0);
            expected[60] = 1;
            expected[76] = 50;
        }

        if (EncodeByteDirectory(description) != expected)
            return false;

        const ByteDirectoryView view(expected);
        if (!view.AllowsNarrowOffsets() || !view.AllowsFixedWidthKeys() ||
            !view.AllowsCompactDescriptors() ||
            view.PositionBytes() != description.position_bytes)
            return false;
    }
    return true;
}

bool
CheckRejectedPrefixes() {
    std::vector<std::string> keys{"",
                                  "a",
                                  "aa",
                                  "ab",
                                  "b",
                                  "ba",
                                  "bb",
                                  "路径/中",
                                  "路径/丰",
                                  "路径/串",
                                  "\xff"s,
                                  "\xff\0"s,
                                  "\xff\xff"s};
    std::sort(keys.begin(), keys.end());
    std::vector<ByteDictionaryBlock> blocks;
    blocks.reserve(keys.size());
    uint64_t bytes = 0;
    for (const auto& key : keys) {
        blocks.push_back({key, {bytes, 33 + key.size()}});
        bytes += blocks.back().region.length;
    }

    const auto encoded =
        EncodeByteDirectory({1, keys.size(), bytes, 0, blocks});
    const ByteDirectoryView view(encoded);

    NoAllocation guard;
    for (const auto& key : keys) {
        for (size_t length = 0; length <= key.size(); ++length) {
            const auto prefix = std::string_view(key).substr(0, length);
            for (size_t begin = 0; begin <= keys.size(); ++begin) {
                auto expected = begin;
                while (!prefix.empty() && expected + 1 < keys.size() &&
                       keys[expected].starts_with(prefix) &&
                       keys[expected + 1].starts_with(prefix))
                    ++expected;
                if (view.SkipRejectedPrefix(begin, prefix) != expected)
                    return false;
            }
            if (view.SkipRejectedPrefix(SIZE_MAX, prefix) != keys.size())
                return false;
        }
    }
    return true;
}

bool
CheckUtf8() {
    auto expected = kBytes;
    expected[13] = 9;
    if (EncodeByteDirectory({5, 1, 34, 0, kBlock, ByteKeyType::Utf8}) !=
        expected)
        return false;
    {
        NoAllocation guard;
        const ByteDirectoryView view(expected);
        if (view.KeyType() != ByteKeyType::Utf8 || view.FindBlock("a") != 0)
            return false;
    }

    expected.back() = 0xff;
    if (!Fails([&] { ByteDirectoryView view(expected); },
               milvus::DataFormatBroken))
        return false;

    auto invalid = kBlock;
    invalid[0].first_key = "\xff";
    if (!Fails(
            [&] {
                EncodeByteDirectory({5, 1, 34, 0, invalid, ByteKeyType::Utf8});
            },
            milvus::UnexpectedError) ||
        !Fails(
            [&] {
                EncodeByteDirectory(
                    {5, 1, 34, 0, kBlock, static_cast<ByteKeyType>(99)});
            },
            milvus::UnexpectedError))
        return false;

    return ByteDirectoryView(EncodeByteDirectory({5, 1, 34, 0, invalid}))
               .KeyType() == ByteKeyType::Bytes;
}

bool
CheckLarge() {
    constexpr size_t count = 262144;
    std::vector<std::string> keys;
    std::vector<ByteDictionaryBlock> blocks;
    keys.reserve(count);
    blocks.reserve(count);
    for (size_t i = 0; i < count; ++i) keys.push_back(Key(i * 3 + 1));
    for (size_t i = 0; i < count; ++i)
        blocks.push_back({keys[i], {i * 37, 37}});

    const auto bytes = EncodeByteDirectory({1, count, count * 37, 0, blocks});
    const auto before = Key(0), after = Key(UINT32_MAX);

    NoAllocation guard;
    const ByteDirectoryView view(bytes);
    if (view.BlockCount() != count || view.FindBlock(before) ||
        view.FindBlock(after) != count - 1)
        return false;

    for (size_t i = 0; i < count; ++i) {
        const auto b = view.Block(i);
        std::array<char, 4> gap{};
        for (size_t j = 0; j < 4; ++j)
            gap[j] = static_cast<char>((i * 3 + 2) >> (24 - j * 8));
        if (b.first_key != keys[i] || b.region.offset != i * 37 ||
            b.region.length != 37 || view.FindBlock(keys[i]) != i ||
            view.FindBlock({gap.data(), gap.size()}) != i)
            return false;
    }
    return true;
}

bool
CheckActualBlocks() {
    std::vector<std::string> keys;
    keys.reserve(1027);
    for (size_t i = 0; i < 1026; ++i) keys.push_back(Key(i * 3 + 1));
    keys.push_back(std::string(70001, 'z'));

    std::vector<uint8_t> dictionary;
    std::vector<ByteDictionaryBlock> blocks;
    size_t begin = 0;
    for (size_t count : {1, 2, 511, 512, 1}) {
        std::vector<ByteTermDescriptor> terms;
        terms.reserve(count);
        for (size_t i = begin; i < begin + count; ++i)
            terms.push_back({keys[i], 1, 0, 0, {0, 0}});
        const auto bytes = EncodeByteBlock(terms, 1, 0);
        blocks.push_back({keys[begin], {dictionary.size(), bytes.size()}});
        dictionary.insert(dictionary.end(), bytes.begin(), bytes.end());
        begin += count;
    }

    const auto bytes =
        EncodeByteDirectory({1, keys.size(), dictionary.size(), 0, blocks});

    NoAllocation guard;
    const ByteDirectoryView view(bytes);
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto block = view.FindBlock(keys[i]);
        if (!block)
            return false;
        const auto ref = view.Block(*block);
        const ByteBlockView data{
            std::span(dictionary).subspan(ref.region.offset, ref.region.length),
            1,
            0};
        const auto found = data.Find(keys[i]);
        if (data.CompareFirstKey(ref.first_key) != 0 || !found ||
            found->min_docid != 0 || found->document_frequency != 1)
            return false;
    }

    const auto candidate = view.FindBlock("absent");
    if (!candidate)
        return false;
    const auto ref = view.Block(*candidate);
    return !ByteBlockView(std::span(dictionary)
                              .subspan(ref.region.offset, ref.region.length),
                          1,
                          0)
                .Find("absent");
}

bool
CheckFailures() {
    for (size_t n = 0; n < kBytes.size(); ++n)
        if (!Fails([&] { ByteDirectoryView view{std::span(kBytes).first(n)}; },
                   milvus::DataFormatBroken))
            return false;

    for (size_t offset : {0, 23, 24, 32, 48, 52, 60, 68, 76, 84}) {
        auto bytes = kBytes;
        bytes[offset] = 255;
        if (!Fails([&] { ByteDirectoryView view(bytes); },
                   milvus::DataFormatBroken))
            return false;
    }

    for (size_t offset : {8, 12, 13, 14}) {
        auto bytes = kBytes;
        bytes[offset] = 99;
        if (!Fails([&] { ByteDirectoryView view(bytes); }, milvus::Unsupported))
            return false;
    }

    // More empty document coordinates are valid; only out-of-domain counts are corrupt.
    auto more_documents = kBytes;
    more_documents[16] = 255;
    if (ByteDirectoryView(more_documents).DocumentCount() != 255)
        return false;

    auto overflow = kBytes;
    std::fill(overflow.begin() + 52, overflow.begin() + 60, 255);
    if (!Fails([&] { ByteDirectoryEncodedSize(std::span(overflow).first(60)); },
               milvus::DataFormatBroken))
        return false;

    auto trailing = kBytes;
    trailing.push_back(0);
    if (!Fails([&] { ByteDirectoryView view(trailing); },
               milvus::DataFormatBroken))
        return false;

    const ByteDirectoryView view(kBytes);
    if (!Fails([&] { view.Block(SIZE_MAX); }, milvus::UnexpectedError))
        return false;

    for (int change = 0; change < 5; ++change) {
        auto b = kBlock;
        ByteIndexDirectory d{5, 1, 34, 0, b};
        if (change == 0)
            d.document_count = uint64_t{1} << 33;
        if (change == 1)
            d.term_count = 513;
        if (change == 2)
            b[0].region.offset = UINT64_MAX;
        if (change == 3)
            b[0].region.length = 33;
        if (change == 4)
            d.dictionary_bytes = 35;
        if (!Fails([&] { EncodeByteDirectory(d); }, milvus::UnexpectedError))
            return false;
    }

    const std::array<ByteDictionaryBlock, 2> duplicate{
        {{"a", {0, 34}}, {"a", {34, 34}}}};
    if (!Fails(
            [&] {
                EncodeByteDirectory({1, 2, 68, 0, duplicate});
            },
            milvus::UnexpectedError))
        return false;

    // New raw-byte type must never be misread by the numeric decoder, or vice versa.
    const auto numeric = EncodeDirectory({5, 0, 0, 0, {}});
    return Fails([&] { IndexDirectoryView wrong(kBytes); },
                 milvus::Unsupported) &&
           Fails([&] { ByteDirectoryView wrong(numeric); },
                 milvus::Unsupported);
}

bool
CheckCancellation() {
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    return Fails(
               [&] {
                   EncodeByteDirectory({5, 1, 34, 0, kBlock}, &context);
               },
               milvus::FollyCancel) &&
           Fails([&] { ByteDirectoryView view(kBytes, &context); },
                 milvus::FollyCancel) &&
           ByteDirectoryView(kBytes).FindBlock("a") == 0;
}

bool
CheckMutations() {
    const std::array<ByteDictionaryBlock, 3> blocks{
        {{"", {0, 33}}, {"a", {33, 34}}, {"b", {67, 34}}}};

    const auto valid = EncodeByteDirectory({1, 3, 101, 0, blocks});

    std::mt19937 random(72814);
    for (size_t i = 0; i < 10000; ++i) {
        auto bytes = valid;
        for (size_t j = 0; j <= i % 4; ++j)
            bytes[random() % bytes.size()] = random();
        try {
            const ByteDirectoryView view(bytes);
            std::vector<ByteDictionaryBlock> decoded;
            decoded.reserve(view.BlockCount());
            for (size_t k = 0; k < view.BlockCount(); ++k) {
                decoded.push_back(view.Block(k));
                if (view.FindBlock(decoded.back().first_key) != k)
                    return false;
            }

            if (EncodeByteDirectory({view.DocumentCount(),
                                     view.TermCount(),
                                     view.DictionaryBytes(),
                                     view.PostingBytes(),
                                     decoded,
                                     view.KeyType(),
                                     view.PositionBytes(),
                                     view.Kind(),
                                     view.AllowsCompactDescriptors(),
                                     view.AllowsFixedWidthKeys(),
                                     view.AllowsNarrowOffsets()}) != bytes)
                return false;
        } catch (const milvus::SegcoreError& error) {
            if (error.get_error_code() != milvus::DataFormatBroken &&
                error.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}
}  // namespace

TEST(AvocetByteDirectory, Contracts) {
    for (auto [name, check] :
         {std::pair<const char*, bool (*)()>{"fixed/empty", CheckFixedAndEmpty},
          {"utf8", CheckUtf8},
          {"narrow versions", CheckNarrowVersions},
          {"rejected prefixes", CheckRejectedPrefixes},
          {"large", CheckLarge},
          {"actual blocks", CheckActualBlocks},
          {"failures", CheckFailures},
          {"cancellation", CheckCancellation},
          {"mutations", CheckMutations}}) {
        if (!check()) {
            std::cerr << name << " failed\n";
            FAIL() << "contract check failed";
        }
    }
}
