// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "dictionary/fst/fst_directory.h"
#include "base/context.h"
#include <array>
#include <iostream>
#include <source_location>
#include <stdexcept>

namespace {
thread_local bool fail_allocation = false;
}

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation) {
        fail_allocation = false;
        throw std::bad_alloc();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

template <class F>
void
Fails(F action,
      milvus::ErrorCode code,
      std::source_location where = std::source_location::current()) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == code,
                "FST directory error category differs");
        return;
    }
    throw std::runtime_error("expected FST directory failure at line " +
                             std::to_string(where.line()));
}

void
Write(std::vector<uint8_t>& bytes,
      size_t offset,
      uint64_t value,
      size_t width = 8) {
    for (size_t i = 0; i < width; ++i)
        bytes[offset + i] = static_cast<uint8_t>(value >> (i * 8));
}

// Header is fixed-size, distinguishes positioned UTF-8, and rejects unknown kinds.
void
Header() {
    for (bool positioned : {false, true}) {
        const FstIndexDirectory d{
            10,
            3,
            100,
            42,
            12,
            ByteKeyType::Utf8,
            positioned ? std::optional<uint64_t>(55) : std::nullopt};
        const auto bytes = EncodeFstDirectory(d);
        const FstDirectoryView view(bytes);
        Require(bytes.size() == (positioned ? 64 : 56) &&
                    FstDirectoryEncodedSize(bytes) == bytes.size(),
                "FST header extent differs");
        Require(view.Kind() == DictionaryKind::Fst &&
                    view.KeyType() == d.key_type &&
                    view.DocumentCount() == 10 && view.TermCount() == 3 &&
                    view.DictionaryBytes() == 100 &&
                    view.PostingBytes() == 42 && view.MetadataBytes() == 12 &&
                    view.PositionBytes() == d.position_bytes,
                "FST header values differ");

        // Parsers must not allocate merely to inspect fixed-size metadata.
        fail_allocation = true;
        const FstDirectoryView no_allocate(bytes);
        Require(no_allocate.TermCount() == 3 && fail_allocation,
                "FST directory parse allocated");
        fail_allocation = false;

        for (size_t count = 0; count < bytes.size(); ++count)
            Fails(
                [&] {
                    FstDirectoryView truncated(
                        std::span<const uint8_t>(bytes).first(count));
                },
                milvus::DataFormatBroken);

        auto bad = bytes;
        bad.push_back(0);
        Fails([&] { FstDirectoryView extra(bad); }, milvus::DataFormatBroken);

        for (const auto [offset, value, width] :
             std::array<std::array<uint64_t, 3>, 3>{
                 {{8, 3, 4}, {12, 255, 1}, {13, 255, 1}}}) {
            bad = bytes;
            Write(bad, offset, value, width);
            Fails([&] { FstDirectoryView unsupported(bad); },
                  milvus::Unsupported);
        }

        for (const auto [offset, value] :
             std::array<std::array<uint64_t, 2>, 5>{
                 {{16, uint64_t{UINT32_MAX} + 2},
                  {16, 0},
                  {24, 100},
                  {32, 35},
                  {48, 101}}}) {
            bad = bytes;
            Write(bad, offset, value);
            Fails([&] { FstDirectoryView corrupt(bad); },
                  milvus::DataFormatBroken);
        }

        if (positioned) {
            bad = bytes;
            bad[13] = static_cast<uint8_t>(ByteKeyType::Bytes);
            Fails([&] { FstDirectoryView wrong_type(bad); },
                  milvus::Unsupported);
            bad = bytes;
            Write(bad, 56, 2);
            Fails([&] { FstDirectoryView missing_positions(bad); },
                  milvus::DataFormatBroken);
        }
        folly::CancellationSource cancellation;
        milvus::OpContext context(cancellation.getToken());
        cancellation.requestCancellation();
        Fails([&] { EncodeFstDirectory(d, &context); }, milvus::FollyCancel);
        Fails([&] { FstDirectoryView cancelled(bytes, &context); },
              milvus::FollyCancel);
    }
}

// The only writer allocation must retain the resource-failure category.
void
Allocation() {
    const FstIndexDirectory d{10, 3, 100, 42, 12, ByteKeyType::Bytes, {}};
    fail_allocation = true;
    Fails([&] { EncodeFstDirectory(d); }, milvus::InsufficientResource);
    fail_allocation = false;
}
}  // namespace

TEST(AvocetFstDirectory, Contracts) {
    Header();
    Allocation();

    std::cout << "FST directory tests passed\n";
}
