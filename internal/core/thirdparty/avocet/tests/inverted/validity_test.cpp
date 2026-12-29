// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <array>

#include "arrow_helpers.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "recording_backend.h"
#include "serialization.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedValidity, WritesOnlyWhenRequestedAndAllowsRetry) {
    auto state = StartRecording<int64_t>();
    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    const std::array<int64_t, 2> keys{7, 9};
    std::array<uint64_t, 1> bits{};
    // Validity is emitted by the family before the backend payload.
    for (bool validity : {false, true}) {
        auto concrete =
            InvertedIndexWriter<int64_t>::Create({.row_count = 2,
                                                  .store_validity = validity,
                                                  .options = kOptions})
                .value();
        Family::Writer& input = *concrete;
        input.AddRows(*rows->Slice(0, 1), nullptr).value();
        const auto calls = state->calls;
        ExpectNativeCode(input.AddRows(*rows, nullptr),
                         milvus::InvalidParameter);
        ExpectNativeCode(input.Finish(nullptr), milvus::InvalidParameter);
        EXPECT_EQ(state->calls, calls);
        ASSERT_TRUE(input.IsUsable());
        input.AddRows(*rows->Slice(1, 1), nullptr).value();
        ExpectNativeCode(input.Finish(&cancelled), milvus::FollyCancel);
        ASSERT_TRUE(input.IsUsable());
        input.Finish(nullptr).value();
        ASSERT_TRUE(input.IsUsable());
        const IndexWriter& storage = input;
        EXPECT_GE(storage.FinishedBytes(), 123);
        if (validity) {
            auto failed = EmitComponents(
                input,
                [](inverted::ComponentKind kind,
                   const internal::ComponentProducer&) {
                    EXPECT_EQ(kind, inverted::ComponentKind::Validity);
                    throw milvus::SegcoreError(milvus::FollyCancel, "write");
                },
                nullptr);
            ExpectNativeCode(failed, milvus::FollyCancel);
        }
        milvus::MemoryOutputStream output;
        EmitComponents(
            input,
            [&](inverted::ComponentKind kind,
                const internal::ComponentProducer& produce) {
                EXPECT_EQ(kind, inverted::ComponentKind::Validity);
                produce(output);
            },
            nullptr)
            .value();
        if (validity) {
            std::array<uint8_t, 17> expected{
                'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
            expected[8] = 2;      // Row count, little endian.
            expected[16] = 0x03;  // Both rows are valid.
            EXPECT_TRUE(std::ranges::equal(expected, output.GetData()));
        } else {
            EXPECT_EQ(output.Tell(), 0u);
        }
        ExpectNativeCode(std::move(input).IntoIndex(&cancelled),
                         milvus::FollyCancel);
        ASSERT_TRUE(storage.IsUsable());
        auto opened = std::move(input).IntoIndex(nullptr).value();
        EXPECT_FALSE(storage.IsUsable());
        EXPECT_EQ(storage.FinishedBytes(), 0);
        EXPECT_EQ(opened->Count(), 2);
        EXPECT_EQ(opened->Validity().has_value(), validity);
        auto request = opened->CreateSearcher(nullptr).value();
        request->Search(In<int64_t>{keys}, BitmapCollector{{bits, 2}}).value();
    }
}

TEST(InvertedValidity, CombinesSlicedAndDenseRows) {
    StartRecording<int64_t>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    arrow::Int64Builder nullable;
    CheckArrow(nullable.Append(99));
    CheckArrow(nullable.AppendNull());
    CheckArrow(nullable.Append(7));
    CheckArrow(nullable.Append(9));
    auto slice = Take(nullable.Finish())->Slice(1, 2);
    auto tracking =
        InvertedIndexWriter<int64_t>::Create(
            {.row_count = 4, .store_validity = true, .options = kOptions})
            .value();
    tracking->AddRows(*slice, nullptr).value();
    tracking->AddRows(*rows, nullptr).value();
    EXPECT_EQ(tracking->FinishedBytes(), 0);
    tracking->Finish(nullptr).value();
    EXPECT_GT(tracking->FinishedBytes(), 123);
    auto tracked = std::move(*tracking).IntoIndex(nullptr).value();
    const auto validity = tracked->Validity();
    ASSERT_TRUE(validity);
    EXPECT_EQ(validity->RowCount(), 4);
    EXPECT_FALSE(validity->IsValid(0).value());
    EXPECT_TRUE(validity->IsValid(1).value());
    EXPECT_TRUE(validity->IsValid(2).value());
    EXPECT_TRUE(validity->IsValid(3).value());
    ASSERT_EQ(validity->DenseBitmap().size(), 1);
    EXPECT_EQ(validity->DenseBitmap().front(), 0x0e);
}

}  // namespace
}  // namespace avocet::test
