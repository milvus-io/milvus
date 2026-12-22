// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/component_writer.h"

#include <algorithm>
#include <array>
#include <type_traits>

#include <gtest/gtest.h>

#include "filemanager/impl/MemoryOutputStream.h"

namespace avocet::internal {
namespace {
enum class Part { Data };
enum class OtherPart { Data };
static_assert(!std::is_invocable_v<ComponentWriter<Part>,
                                   OtherPart,
                                   const ComponentProducer&>);

TEST(ComponentWriter, AcceptsAnIndexSpecificKind) {
    milvus::MemoryOutputStream output;
    const ComponentWriter<Part> writer = [&](Part kind, const auto& produce) {
        EXPECT_EQ(kind, Part::Data);
        produce(output);
    };
    const std::array<uint8_t, 3> data{1, 2, 3};
    WriteComponent(
        writer,
        Part::Data,
        [&](auto& out) { WriteBytes(out, data, nullptr); },
        nullptr);
    EXPECT_TRUE(std::ranges::equal(data, output.GetData()));
}

TEST(ComponentWriter, RethrowsProducerFailureCaughtByWriter) {
    milvus::MemoryOutputStream output;
    const ComponentWriter<Part> writer = [&](Part, const auto& produce) {
        try {
            produce(output);
        } catch (const milvus::SegcoreError&) {
        }
    };
    try {
        WriteComponent(
            writer,
            Part::Data,
            [](auto&) {
                throw milvus::SegcoreError(milvus::FileWriteFailed,
                                           "injected write");
            },
            nullptr);
        FAIL() << "writer hid a failed component";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::FileWriteFailed);
    }
}
}  // namespace
}  // namespace avocet::internal
