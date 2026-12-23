// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/component.h"

#include <algorithm>
#include <array>
#include <type_traits>

#include <gtest/gtest.h>

#include "avocet/storage/write_bytes.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryOutputStream.h"

namespace avocet::internal {
namespace {
enum class Part { Data };
enum class OtherPart { Data };
static_assert(!std::is_invocable_v<ComponentSink<Part>,
                                   OtherPart,
                                   const ComponentProducer&>);

TEST(ComponentSink, AcceptsAnIndexSpecificKind) {
    milvus::MemoryOutputStream output;
    const ComponentSink<Part> sink = [&](Part kind, const auto& produce) {
        EXPECT_EQ(kind, Part::Data);
        produce(output);
    };
    const std::array<uint8_t, 3> data{1, 2, 3};
    WriteComponent(
        sink,
        Part::Data,
        [&](auto& out) { storage::WriteBytes(out, data, nullptr); },
        nullptr);
    EXPECT_TRUE(std::ranges::equal(data, output.GetData()));
}

TEST(ComponentSink, RejectsAMissingSink) {
    try {
        WriteComponent(
            ComponentSink<Part>{}, Part::Data, [](auto&) {}, nullptr);
        FAIL() << "expected missing sink to fail";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::UnexpectedError);
    }
}

TEST(ComponentSink, RequiresExactlyOneProducerInvocation) {
    milvus::MemoryOutputStream output;
    for (int attempts : {0, 2}) {
        int writes = 0;
        const ComponentSink<Part> sink = [&](Part, const auto& produce) {
            for (int i = 0; i < attempts; ++i) produce(output);
        };
        EXPECT_THROW(WriteComponent(
                         sink, Part::Data, [&](auto&) { ++writes; }, nullptr),
                     milvus::SegcoreError);
        EXPECT_EQ(writes, attempts == 0 ? 0 : 1);
    }
}

TEST(ComponentSink, CopiesShareTheInvocationCount) {
    milvus::MemoryOutputStream output;
    int writes = 0;
    const ComponentSink<Part> sink = [&](Part, const auto& produce) {
        auto copy = produce;
        produce(output);
        EXPECT_THROW(copy(output), milvus::SegcoreError);
    };
    EXPECT_THROW(WriteComponent(
                     sink, Part::Data, [&](auto&) { ++writes; }, nullptr),
                 milvus::SegcoreError);
    EXPECT_EQ(writes, 1);
}

TEST(ComponentSink, CancellationPreventsDispatch) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();
    source.requestCancellation();
    const ComponentSink<Part> sink = [](Part, const auto&) {
        FAIL() << "dispatched a cancelled component";
    };
    try {
        WriteComponent(sink, Part::Data, [](auto&) {}, &context);
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FollyCancel);
    }
}

TEST(ComponentSink, RethrowsProducerFailureCaughtBySink) {
    milvus::MemoryOutputStream output;
    const ComponentSink<Part> sink = [&](Part, const auto& produce) {
        try {
            produce(output);
        } catch (const milvus::SegcoreError&) {
        }
    };
    try {
        WriteComponent(
            sink,
            Part::Data,
            [](auto&) {
                throw milvus::SegcoreError(milvus::FileWriteFailed,
                                           "injected write");
            },
            nullptr);
        FAIL() << "sink hid a failed component";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FileWriteFailed);
    }
}
}  // namespace
}  // namespace avocet::internal
