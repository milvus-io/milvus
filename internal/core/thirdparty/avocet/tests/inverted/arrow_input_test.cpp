// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "arrow_helpers.h"
#include "common/OpContext.h"

#include "recording_backend.h"

namespace avocet::test {
namespace {

TEST(InvertedArrowInput, CancellableValidationKeepsUtf8Boundaries) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();

    // A four-byte code point straddles the first validation boundary.
    const std::string prefix((1 << 20) - 1, 'a');
    const auto valid = prefix + "\xf0\x9f\x8c\x8d";
    const auto make_rows =
        [](const std::string& text,
           bool positioned) -> std::shared_ptr<arrow::Array> {
        auto terms = Array<arrow::LargeStringBuilder, std::string>({text});
        if (!positioned)
            return terms;
        auto tokens = Take(arrow::StructArray::Make(
            {terms, Array<arrow::UInt32Builder, uint32_t>({0})},
            std::vector<std::string>{"term", "position"}));
        return Take(arrow::ListArray::FromArrays(
            *Array<arrow::Int32Builder, int32_t>({0, 1}), *tokens));
    };
    for (bool positioned : {false, true}) {
        RecordingState state;
        auto writer = MakeWriter<Utf8>(
            {.row_count = 1, .with_positions = positioned}, state);
        for (const auto& text : {prefix + "\xf0\x9f", valid + "\xff"}) {
            auto bad = writer.AddRows(*make_rows(text, positioned), &context);
            ASSERT_FALSE(bad);
            EXPECT_EQ(bad.error().Code(), ErrorCode::InvalidParameter);
        }
        EXPECT_TRUE(state.calls.empty());
        auto rows = make_rows(valid, positioned);
        ASSERT_TRUE(writer.AddRows(*rows, &context));
        EXPECT_EQ(state.last_rows, rows->data());
    }
}

TEST(InvertedArrowInput, CancellableValidationChecksOffsetsAndNullCounts) {
    folly::CancellationSource source;
    milvus::OpContext context;
    context.cancellation_token = source.getToken();
    RecordingState state;
    auto writer = MakeWriter<Bytes>({.row_count = 3}, state);
    auto input = Array<arrow::BinaryBuilder, std::string>({"a", "b", "c"});
    auto offsets = input->data()->Copy();
    offsets->buffers[1] = arrow::Buffer::FromVector<int32_t>({0, 2, 1, 3});
    auto bitmap = input->data()->Copy();
    bitmap->buffers[0] = arrow::Buffer::FromVector<uint8_t>({0x07});
    bitmap->null_count = 1;
    for (const auto& data : {offsets, bitmap}) {
        auto bad = writer.AddRows(*arrow::MakeArray(data), &context);
        ASSERT_FALSE(bad);
        EXPECT_EQ(bad.error().Code(), ErrorCode::InvalidParameter);
    }
    EXPECT_TRUE(state.calls.empty());
    EXPECT_TRUE(writer.AddRows(*input, &context));
}

}  // namespace
}  // namespace avocet::test
