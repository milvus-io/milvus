// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/bytes/byte_directory.h"
#include "dictionary/numeric/directory_format.h"
#include "common/OpContext.h"
#include <array>
#include <iostream>
#include <new>
#include <random>

namespace {
bool fail_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation)
        throw std::bad_alloc();
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;
static_assert(sizeof(ByteDirectoryView) <= 4 * sizeof(size_t));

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

void
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      unsigned width) {
    for (unsigned i = 0; i < width; ++i) bytes[offset + i] = value >> (8 * i);
}

bool
FixedAndEmpty() {
    const std::array<ByteDictionaryBlock, 1> block{{{"a", {0, 50}}}};
    const ByteIndexDirectory directory{
        5, 1, 50, 0, block, ByteKeyType::Utf8, uint64_t{28}};
    const std::vector<uint8_t> expected{
        'A', 'V', 'O', 'C', 'E', 'T', 'I', 'X', 2,  0,  0, 0, 1, 9, 1, 0,  5,
        0,   0,   0,   0,   0,   0,   0,   1,   0,  0,  0, 0, 0, 0, 0, 50, 0,
        0,   0,   0,   0,   0,   0,   0,   0,   0,  0,  0, 0, 0, 0, 1, 0,  0,
        0,   1,   0,   0,   0,   0,   0,   0,   0,  28, 0, 0, 0, 0, 0, 0,  0,
        0,   0,   0,   0,   0,   0,   0,   0,   50, 0,  0, 0, 0, 0, 0, 0,  0,
        0,   0,   0,   0,   0,   0,   0,   1,   0,  0,  0, 0, 0, 0, 0, 'a'};

    if (EncodeByteDirectory(directory) != expected ||
        ByteDirectoryHeaderSize(expected) != 68 ||
        ByteDirectoryEncodedSize(std::span(expected).first(68)) !=
            expected.size())
        return false;

    auto old = directory;
    old.position_bytes.reset();
    const auto legacy = EncodeByteDirectory(old);
    if (legacy[8] != 1 || ByteDirectoryHeaderSize(legacy) != 60 ||
        ByteDirectoryView(legacy).PositionBytes())
        return false;

    for (auto type : {ByteKeyType::Bytes, ByteKeyType::Utf8}) {
        for (uint64_t documents :
             {uint64_t{0}, uint64_t{17}, uint64_t{1} << 32}) {
            const auto empty = EncodeByteDirectory(
                {documents, 0, 0, 0, {}, type, uint64_t{0}});
            const ByteDirectoryView view(empty);
            if (empty.size() != 76 || view.PositionBytes() != 0 ||
                view.DocumentCount() != documents || view.KeyType() != type ||
                view.TermCount() || view.FindBlock("a"))
                return false;
        }
    }

    fail_allocation = true;
    try {
        ByteDirectoryView view(expected);
        if (view.PositionBytes() != 28 || view.KeyType() != ByteKeyType::Utf8 ||
            view.Block(0).first_key != "a" ||
            view.Block(0).region.length != 50 || view.FindBlock("a") != 0 ||
            view.FindBlock(""))
            throw std::runtime_error("position directory differs");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;
    return Fails([&] { IndexDirectoryView numeric(expected); },
                 milvus::Unsupported) &&
           Fails([&] { ValidateDirectoryHeader(expected); },
                 milvus::Unsupported);
}

bool
RoutingAndMutations() {
    constexpr size_t count = 4097;
    std::vector<std::string> keys;
    keys.reserve(count);
    std::vector<ByteDictionaryBlock> blocks;
    blocks.reserve(count);
    for (size_t i = 0; i < count; ++i)
        keys.push_back(std::to_string(100000 + i));
    for (size_t i = 0; i < count; ++i)
        blocks.push_back({keys[i], {i * 55, 55}});

    const auto large = EncodeByteDirectory(
        {1, count, count * 55, 0, blocks, ByteKeyType::Utf8, count * 28});

    fail_allocation = true;
    try {
        ByteDirectoryView view(large);
        for (size_t i = 0; i < count; ++i) {
            if (view.FindBlock(keys[i]) != i ||
                view.Block(i).first_key != keys[i] ||
                view.Block(i).region.offset != i * 55)
                throw std::runtime_error("v2 routing differs");
        }
    } catch (...) {
        fail_allocation = false;
        throw;
    }
    fail_allocation = false;

    const auto good = EncodeByteDirectory({1,
                                           3,
                                           165,
                                           0,
                                           std::span(blocks).first(3),
                                           ByteKeyType::Utf8,
                                           uint64_t{84}});

    std::mt19937_64 random(71219);
    for (size_t trial = 0; trial < 10000; ++trial) {
        auto bytes = good;
        bytes[random() % bytes.size()] ^= 1u << (random() % 8);
        try {
            ByteDirectoryView view(bytes);
            std::vector<ByteDictionaryBlock> parsed;
            parsed.reserve(view.BlockCount());
            for (size_t i = 0; i < view.BlockCount(); ++i)
                parsed.push_back(view.Block(i));
            if (EncodeByteDirectory({view.DocumentCount(),
                                     view.TermCount(),
                                     view.DictionaryBytes(),
                                     view.PostingBytes(),
                                     parsed,
                                     view.KeyType(),
                                     view.PositionBytes(),
                                     view.Kind(),
                                     view.AllowsCompactDescriptors(),
                                     view.AllowsFixedWidthKeys(),
                                     view.AllowsNarrowOffsets()}) != bytes)
                return false;
        } catch (const milvus::SegcoreError& e) {
            if (e.get_error_code() != milvus::DataFormatBroken &&
                e.get_error_code() != milvus::Unsupported)
                return false;
        }
    }
    return true;
}

bool
InvalidAndWide() {
    const std::array<ByteDictionaryBlock, 1> block{{{"a", {0, 50}}}};
    const ByteIndexDirectory directory{
        5, 1, 50, 0, block, ByteKeyType::Bytes, uint64_t{1} << 40};
    const auto bytes = EncodeByteDirectory(directory);
    if (ByteDirectoryView(bytes).PositionBytes() != (uint64_t{1} << 40))
        return false;

    for (size_t n = 0; n < bytes.size(); ++n)
        if (!Fails([&] { ByteDirectoryView bad{std::span(bytes).first(n)}; },
                   milvus::DataFormatBroken))
            return false;

    for (uint32_t version : {0u, 9u, UINT32_MAX}) {
        auto bad = bytes;
        Write(bad, 8, version, 4);
        if (!Fails([&] { ByteDirectoryView view(bad); }, milvus::Unsupported))
            return false;
    }

    for (const auto [offset, width, value] :
         std::array<std::array<uint64_t, 3>, 4>{
             {{60, 8, 0}, {68, 8, 1}, {84, 8, 1}, {92, 8, 0}}}) {
        auto bad = bytes;
        Write(bad, offset, value, width);
        if (!Fails([&] { ByteDirectoryView view(bad); },
                   milvus::DataFormatBroken))
            return false;
    }

    auto downgraded = bytes;
    downgraded[8] = 1;
    if (!Fails([&] { ByteDirectoryView bad(downgraded); },
               milvus::DataFormatBroken))
        return false;

    auto invalid = directory;
    invalid.position_bytes = 0;
    if (!Fails([&] { EncodeByteDirectory(invalid); }, milvus::UnexpectedError))
        return false;

    invalid = directory;
    invalid.dictionary_bytes = 34;
    if (!Fails([&] { EncodeByteDirectory(invalid); }, milvus::UnexpectedError))
        return false;

    if (!Fails(
            [&] {
                EncodeByteDirectory(
                    {0, 0, 0, 0, {}, ByteKeyType::Bytes, uint64_t{1}});
            },
            milvus::UnexpectedError))
        return false;

    auto unknown = bytes;
    unknown[12] = 2;
    if (!Fails([&] { ByteDirectoryView bad(unknown); }, milvus::Unsupported))
        return false;

    unknown = bytes;
    unknown[14] = 2;
    if (!Fails([&] { ByteDirectoryView bad(unknown); }, milvus::Unsupported))
        return false;

    auto invalid_utf8 = bytes;
    invalid_utf8[13] = 9;
    invalid_utf8.back() = 0xff;
    if (!Fails([&] { ByteDirectoryView bad(invalid_utf8); },
               milvus::DataFormatBroken))
        return false;

    folly::CancellationSource cancelled;
    milvus::OpContext context(cancelled.getToken());
    cancelled.requestCancellation();
    if (!Fails([&] { EncodeByteDirectory(directory, &context); },
               milvus::FollyCancel) ||
        !Fails([&] { ByteDirectoryView bad(bytes, &context); },
               milvus::FollyCancel))
        return false;

    fail_allocation = true;
    bool failed = false;
    try {
        EncodeByteDirectory(directory);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    fail_allocation = false;
    return failed && EncodeByteDirectory(directory) == bytes;
}
}  // namespace

TEST(AvocetPositionDirectory, Contracts) {
    try {
        if (!FixedAndEmpty() || !RoutingAndMutations() || !InvalidAndWide())
            throw std::runtime_error("position directory contract failed");
    } catch (...) {
        fail_allocation = false;
        throw;
    }
}
