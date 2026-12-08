// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "posting/posting_list.h"
#include "storage/build_payload.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <new>
#include <numeric>

namespace {
bool fail_allocation = false;
int allocations_until_failure = -1;
folly::CancellationSource* cancel_on_allocation = nullptr;
}  // namespace

extern "C" void* __real__Znwm(size_t);

extern "C" void*
__wrap__Znwm(size_t size) {
    if (fail_allocation || allocations_until_failure == 0)
        throw std::bad_alloc();
    if (allocations_until_failure > 0)
        --allocations_until_failure;
    if (cancel_on_allocation) {
        auto* source = cancel_on_allocation;
        cancel_on_allocation = nullptr;
        source->requestCancellation();
    }
    return __real__Znwm(size);
}

namespace {
using namespace avocet::detail;

void
Require(bool condition, const char* message) {
    if (!condition)
        throw std::runtime_error(message);
}

template <class Action>
void
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        Require(error.get_error_code() == code, "error code differs");
        return;
    }
    throw std::runtime_error("expected typed error");
}

// Reuse and overwrite caller blocks; the encoder must retain no borrowed input.
void
RoundTrip(size_t count, bool positioned, bool near_max) {
    std::vector<uint32_t> expected(count);
    for (size_t i = 0; i < count; ++i)
        expected[i] = near_max ? UINT32_MAX - (count - 1 - i) * 17 : i * 17;

    BuildPayload payload;
    PostingListEncoder encoder(payload, count, positioned);
    std::array<uint32_t, 256> scratch;
    uint64_t total_positions = 0;
    for (size_t begin = 0; begin < count; begin += 256) {
        const auto size = std::min(size_t{256}, count - begin);
        std::copy_n(expected.data() + begin, size, scratch.data());
        const uint64_t length = (uint64_t{1} << 33) + begin + 7;
        encoder.AddBlock(std::span(scratch).first(size),
                         positioned ? std::optional(length) : std::nullopt);
        total_positions += length;
        scratch.fill(0);
    }

    fail_allocation = true;

    const auto region = encoder.Finish();
    auto bytes = payload.TakeHeapBytes(nullptr);
    Require(region.offset == 0 && region.length == bytes.size(),
            "encoded extent differs");
    fail_allocation = false;

    PostingCursor cursor(
        bytes,
        count,
        count ? expected.back() : 0,
        positioned ? std::optional(total_positions) : std::nullopt);
    uint64_t offset = 0;
    for (size_t i = 0; i < count; ++i) {
        Require(cursor.Next() == expected[i], "incremental docIDs differ");
        if (positioned) {
            const uint64_t length = (uint64_t{1} << 33) + (i / 256) * 256 + 7;
            const auto group = cursor.CurrentPositionGroup();
            Require(group && group->offset == offset && group->length == length,
                    "incremental position boundaries differ");
            if (i % 256 == 255)
                offset += length;
        }
    }

    Require(!cursor.Next(), "incremental extra document");
    Fails([&] { encoder.Finish(); }, milvus::UnexpectedError);
    Fails([&] { encoder.AddBlock(std::array<uint32_t, 1>{0}); },
          milvus::UnexpectedError);
}

void
FixedBytes() {
    BuildPayload empty_payload;
    PostingListEncoder empty(empty_payload, 0, false);
    empty.Finish();
    Require(empty_payload.TakeHeapBytes(nullptr) ==
                std::vector<uint8_t>({0, 0, 0, 0}),
            "empty bytes differ");

    BuildPayload one_payload;
    PostingListEncoder one(one_payload, 1, false);
    one.AddBlock(std::array<uint32_t, 1>{UINT32_MAX});
    one.Finish();
    Require(one_payload.TakeHeapBytes(nullptr) == std::vector<uint8_t>({1,
                                                                        0,
                                                                        0,
                                                                        0,
                                                                        255,
                                                                        255,
                                                                        255,
                                                                        255,
                                                                        6,
                                                                        0,
                                                                        3,
                                                                        3,
                                                                        255,
                                                                        255,
                                                                        255,
                                                                        255}),
            "singleton bytes differ");

    BuildPayload payload;
    PostingListEncoder encoder(payload, 8193, false);
    std::array<uint32_t, 256> docs;
    for (uint32_t block = 0; block < 32; ++block) {
        std::iota(docs.begin(), docs.end(), block * 256);
        encoder.AddBlock(docs);
    }
    encoder.AddBlock(std::array<uint32_t, 1>{8192});

    std::vector<uint8_t> expected{33, 0, 0, 0,  255, 31, 0,   0, 224, 0,
                                  0,  0, 0, 32, 0,   0,  233, 0, 0,   0};
    for (size_t i = 0; i < 32; ++i)
        expected.insert(expected.end(), {255, 0, 0, 0, 1, 0, 0});
    expected.insert(expected.end(), {0, 0, 0, 0, 3, 0, 3, 0, 0});

    encoder.Finish();
    Require(payload.TakeHeapBytes(nullptr) == expected,
            "group directory bytes differ");
}

void
InvalidBlocks() {
    Fails(
        [] {
            BuildPayload payload;
            PostingListEncoder invalid(payload, (uint64_t{1} << 32) + 1, false);
        },
        milvus::Unsupported);

    const std::array<uint32_t, 1> one{256};
    for (int scenario = 0; scenario < 10; ++scenario) {
        const bool positioned = scenario >= 5;
        BuildPayload payload;
        PostingListEncoder encoder(payload, 257, positioned);
        std::array<uint32_t, 256> docs;
        std::iota(docs.begin(), docs.end(), 0);

        Fails(
            [&] {
                switch (scenario) {
                    case 0:
                        encoder.Finish();
                        break;
                    case 1:
                        encoder.AddBlock({});
                        break;
                    case 2:
                        encoder.AddBlock(one);
                        break;
                    case 3:
                        encoder.AddBlock(docs);
                        encoder.AddBlock(std::array<uint32_t, 1>{255});
                        break;
                    case 4:
                        docs[128] = 0;
                        encoder.AddBlock(docs);
                        break;
                    case 5:
                        encoder.AddBlock(docs);
                        break;
                    case 6:
                        encoder.AddBlock(docs, 0);
                        break;
                    case 7:
                        encoder.AddBlock(docs, UINT64_MAX);
                        encoder.AddBlock(one, 1);
                        break;
                    case 8:
                        encoder.AddBlock(docs, 1);
                        encoder.Finish();
                        break;
                    case 9:
                        encoder.AddBlock(docs, 1);
                        encoder.AddBlock(one, 1);
                        encoder.AddBlock(one, 1);
                        break;
                }
            },
            milvus::UnexpectedError);
        Fails([&] { encoder.Finish(); }, milvus::UnexpectedError);

        Fails(
            [&] {
                encoder.AddBlock(
                    docs,
                    positioned ? std::optional<uint64_t>(1) : std::nullopt);
            },
            milvus::UnexpectedError);
    }

    BuildPayload plain_payload;
    PostingListEncoder plain(plain_payload, 1, false);
    Fails([&] { plain.AddBlock(one, 1); }, milvus::UnexpectedError);
}

// Fail each allocation in turn, including body, header expansion, and payload insertion.
void
EveryAllocationFailure() {
    bool completed = false;
    int failures = 0;
    for (int fail_at = 0; fail_at < 512 && !completed; ++fail_at) {
        BuildPayload payload;
        std::optional<PostingListEncoder> encoder;
        allocations_until_failure = fail_at;
        try {
            encoder.emplace(payload, 8193, true);
            std::array<uint32_t, 256> docs;
            for (uint32_t block = 0; block < 33; ++block) {
                std::iota(docs.begin(), docs.end(), block * 256);
                encoder->AddBlock(std::span(docs).first(block == 32 ? 1 : 256),
                                  7);
            }
            encoder->Finish();
            auto bytes = payload.TakeHeapBytes(nullptr);
            completed = true;
        } catch (const std::bad_alloc&) {
            allocations_until_failure = -1;
            if (encoder)
                Fails([&] { encoder->Finish(); }, milvus::UnexpectedError);
            Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError);
            ++failures;
        }
        allocations_until_failure = -1;
    }

    Require(completed && failures > 33,
            "did not exercise every encoder allocation");
    std::cout << "ENCODER_ALLOCATION_FAILURES " << failures << '\n';
}

// Multiple lists can start at arbitrary offsets, including a header split across file/buffer.
void
DirectPayload(const std::string& directory, size_t prefix, bool positioned) {
    constexpr uint32_t count = 32769;
    BuildPayload payload(directory);
    payload.Append(std::vector<uint8_t>(prefix, 91), nullptr);
    PostingListEncoder encoder(payload, count, positioned);
    std::array<uint32_t, 256> documents;
    uint64_t position_bytes = 0;
    for (uint32_t base = 0; base < count; base += 256) {
        const auto n = std::min(uint32_t{256}, count - base);
        for (uint32_t i = 0; i < n; ++i) documents[i] = (base + i) * 13;
        const uint64_t length = (uint64_t{1} << 33) + base + 17;
        encoder.AddBlock(std::span(documents).first(n),
                         positioned ? std::optional(length) : std::nullopt);
        position_bytes += length;
    }

    const auto region = encoder.Finish();
    Require(region.offset == prefix, "posting list prefix was overwritten");

    const std::array<uint8_t, 3> tail{5, 4, 3};
    payload.Append(tail, nullptr);
    payload.Seal(nullptr);
    const auto bytes = payload.Bytes();
    Require(bytes.size() == prefix + region.length + tail.size(),
            "posting extent differs");
    Require(std::all_of(bytes.begin(),
                        bytes.begin() + prefix,
                        [](uint8_t v) { return v == 91; }),
            "posting patch overwrote preceding list");
    Require(std::equal(tail.begin(), tail.end(), bytes.end() - tail.size()),
            "posting patch overwrote tail");

    PostingCursor cursor(
        bytes.subspan(region.offset, region.length),
        count,
        (count - 1) * 13,
        positioned ? std::optional(position_bytes) : std::nullopt);
    uint64_t position_offset = 0;
    for (uint32_t doc = 0; doc < count; ++doc) {
        Require(cursor.Next() == doc * 13, "file-backed posting differs");
        if (positioned) {
            const uint64_t length =
                (uint64_t{1} << 33) + (doc / 256) * 256 + 17;
            const auto group = cursor.CurrentPositionGroup();
            Require(group && group->offset == position_offset &&
                        group->length == length,
                    "file-backed position range differs");
            if (doc % 256 == 255)
                position_offset += length;
        }
    }
    Require(!cursor.Next(), "file-backed posting added docID");
}

void
AbandonedWriter() {
    for (const auto directory : {"", "/tmp"}) {
        BuildPayload payload(directory);
        {
            PostingListEncoder encoder(payload, 257, false);
            std::array<uint32_t, 256> docs;
            std::iota(docs.begin(), docs.end(), 0);
            encoder.AddBlock(docs);
        }
        Fails([&] { payload.Seal(nullptr); }, milvus::UnexpectedError);
        Fails([&] { payload.Bytes(); }, milvus::UnexpectedError);
    }
}

void
Failures() {
    const std::array<uint32_t, 1> one{1};
    for (int stage = 0; stage < 3; ++stage) {
        folly::CancellationSource source;
        milvus::OpContext context(source.getToken());
        BuildPayload payload;
        PostingListEncoder encoder(payload, 1, false);
        if (stage == 2)
            encoder.AddBlock(one);
        if (stage == 1)
            cancel_on_allocation = &source;
        else
            source.requestCancellation();

        Fails(
            [&] {
                if (stage == 2)
                    encoder.Finish(&context);
                else
                    encoder.AddBlock(one, std::nullopt, &context);
            },
            milvus::FollyCancel);
        cancel_on_allocation = nullptr;
        Fails([&] { encoder.Finish(); }, milvus::UnexpectedError);
    }

    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    source.requestCancellation();
    Fails(
        [&] {
            BuildPayload payload;
            PostingListEncoder encoder(payload, 1, false, &context);
        },
        milvus::FollyCancel);

    for (const auto directory : {"", "/tmp"})
        for (bool constructor : {false, true}) {
            BuildPayload payload(directory);
            BuildPayload other_payload(directory);
            PostingListEncoder encoder(payload, 1, false);
            bool failed = false;
            fail_allocation = true;
            try {
                if (constructor) {
                    PostingListEncoder other(other_payload, 1, false);
                } else
                    encoder.AddBlock(one);
            } catch (const std::bad_alloc&) {
                failed = true;
            }
            fail_allocation = false;
            Require(failed, "allocation failure was swallowed");
            if (!constructor)
                Fails([&] { encoder.Finish(); }, milvus::UnexpectedError);
        }
    RoundTrip(257, true, true);
}
}  // namespace

TEST(AvocetPostingListBuilder, Contracts) {
    try {
        FixedBytes();
        for (size_t count :
             {0, 1, 255, 256, 257, 8191, 8192, 8193, 16384, 16385, 100000})
            for (bool positioned : {false, true})
                for (bool near_max : {false, true})
                    RoundTrip(count, positioned, near_max);
        InvalidBlocks();
        Failures();
        EveryAllocationFailure();
        AbandonedWriter();
        for (const auto directory : {"", "/tmp"})
            for (size_t prefix : {0, 65530, 131065})
                for (bool positioned : {false, true})
                    DirectPayload(directory, prefix, positioned);
    } catch (...) {
        fail_allocation = false;
        allocations_until_failure = -1;
        cancel_on_allocation = nullptr;
        throw;
    }
}
