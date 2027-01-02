// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "arrow_helpers.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "recording_backend.h"
#include "serialization.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedWriter, FinishReleasesEncoderAndRetainsPayloadUntilTransfer) {
    auto state = StartRecording<int64_t>();
    auto concrete =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    Family::Writer& writer = *concrete;
    milvus::MemoryOutputStream output;

    EXPECT_EQ(state->live_builders, 1);
    EXPECT_EQ(writer.FinishedBytes(), 0);
    EXPECT_FALSE(writer.WriteTo(output, nullptr));
    EXPECT_EQ(output.Tell(), 0);
    EXPECT_FALSE(std::move(writer).IntoIndex(nullptr));
    EXPECT_EQ(state->calls, (std::vector<std::string>{"builder"}));
    ASSERT_TRUE(writer.IsUsable());

    ASSERT_TRUE(writer.Finish(nullptr));
    EXPECT_EQ(state->live_builders, 0);
    EXPECT_EQ(state->live_payloads, 1);
    EXPECT_EQ(writer.FinishedBytes(), 123);
    EXPECT_FALSE(writer.Finish(nullptr));
    EXPECT_EQ(state->calls, (std::vector<std::string>{"builder", "finish"}));
    ASSERT_TRUE(writer.IsUsable());

    auto index = std::move(writer).IntoIndex(nullptr);
    ASSERT_TRUE(index);
    EXPECT_EQ(state->live_payloads, 0);
    EXPECT_FALSE(writer.IsUsable());
    EXPECT_EQ(writer.FinishedBytes(), 0);
    EXPECT_FALSE(writer.WriteTo(output, nullptr));
    EXPECT_FALSE(writer.Finish(nullptr));
    EXPECT_FALSE(std::move(writer).IntoIndex(nullptr));
    EXPECT_EQ(state->calls,
              (std::vector<std::string>{"builder", "finish", "index"}));
}

TEST(InvertedWriter, TerminalFailuresReleaseBuildResources) {
    auto state = StartRecording<int64_t>();
    state->fail_finish = true;
    auto first_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& first = *first_owner;
    EXPECT_FALSE(first.Finish(nullptr));
    EXPECT_FALSE(first.IsUsable());
    EXPECT_EQ(state->live_builders, 0);
    EXPECT_EQ(state->live_payloads, 0);

    state->fail_finish = false;
    state->fail_into = true;
    auto second_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& second = *second_owner;
    ASSERT_TRUE(second.Finish(nullptr));
    EXPECT_FALSE(std::move(second).IntoIndex(nullptr));
    EXPECT_FALSE(second.IsUsable());
    EXPECT_EQ(state->live_builders, 0);
    EXPECT_EQ(state->live_payloads, 0);
}

TEST(InvertedWriter, SerializationGuardsReleaseOnFailure) {
    auto state = StartRecording<int64_t>();
    auto writer_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& writer = *writer_owner;
    writer.Finish(nullptr).value();
    milvus::MemoryOutputStream output;
    int callbacks = 0;
    state->emit = [&](const inverted::ComponentSink&) {
        ++callbacks;
        ExpectNativeCode(writer.WriteTo(output, nullptr),
                         milvus::UnexpectedError);
        ExpectNativeCode(std::move(writer).IntoIndex(nullptr),
                         milvus::UnexpectedError);
        EXPECT_TRUE(writer.IsUsable());
    };
    state->fail_write = true;
    const inverted::ComponentSink sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    auto failed = EmitComponents(writer, sink, nullptr);
    ASSERT_FALSE(failed);
    EXPECT_EQ(callbacks, 1);
    EXPECT_EQ(failed.error().NativeCode(), milvus::FollyCancel);
    EXPECT_EQ(state->calls,
              (std::vector<std::string>{"builder", "finish", "write"}));
    state->fail_write = false;
    state->emit = {};
    EXPECT_TRUE(EmitComponents(writer, sink, nullptr));
    EXPECT_TRUE(writer.IsUsable());
}

TEST(InvertedWriter, PartialAppendInvalidatesTheWriter) {
    auto state = StartRecording<int64_t>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    for (bool validity : {false, true}) {
        for (bool cancel : {false, true}) {
            auto writer = InvertedIndexWriter<int64_t>::Create(
                              {.row_count = 2,
                               .store_validity = validity,
                               .options = kOptions})
                              .value();
            state->append_failure =
                cancel ? std::make_exception_ptr(milvus::SegcoreError(
                             milvus::FollyCancel, "injected cancellation"))
                       : std::make_exception_ptr(std::bad_alloc{});
            auto result = writer->AddRows(*rows, nullptr);
            state->append_failure = nullptr;
            ASSERT_FALSE(result);
            EXPECT_FALSE(writer->IsUsable());
            EXPECT_EQ(result.error().Code(),
                      cancel ? ErrorCode::Cancelled : ErrorCode::OutOfMemory);
            EXPECT_EQ(result.error().NativeCode(),
                      cancel ? milvus::FollyCancel : milvus::MemAllocateFailed);
            EXPECT_EQ(state->keys, (std::vector<int64_t>{7}));
            const auto before = state->calls;
            EXPECT_FALSE(writer->AddRows(*rows, nullptr));
            EXPECT_FALSE(writer->Finish(nullptr));
            EXPECT_EQ(state->calls, before);
        }
    }
}

TEST(InvertedWriter, CancellationAndFailedWritesPreserveTheBuild) {
    auto state = StartRecording<int64_t>();
    const auto rows = Array<arrow::Int64Builder, int64_t>({7, 9});
    const inverted::ComponentSink sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    auto validated = InvertedIndexWriter<int64_t>::Create(
                         {.row_count = 2, .options = kOptions})
                         .value();
    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    auto before = state->calls;
    ExpectNativeCode(validated->AddRows(*rows, &cancelled),
                     milvus::FollyCancel);
    ExpectNativeCode(validated->Finish(&cancelled), milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    validated->AddRows(*rows, nullptr).value();
    validated->Finish(nullptr).value();
    before = state->calls;
    auto key = FileKey::FromBytes(std::string(16, char(0))).value();
    milvus::MemoryOutputStream unpublished;
    ExpectNativeCode(validated->WriteTo(unpublished, &cancelled, key.get()),
                     milvus::FollyCancel);
    EXPECT_EQ(unpublished.Tell(), 0);
    EXPECT_TRUE(validated->IsUsable());
    ExpectNativeCode(std::move(*validated).IntoIndex(&cancelled),
                     milvus::FollyCancel);
    EXPECT_EQ(state->calls, before);

    ExpectNativeCode(validated->WriteTo(unpublished, nullptr, key.get()),
                     milvus::NotImplemented);
    EXPECT_EQ(unpublished.Tell(), 0);
    EXPECT_TRUE(validated->IsUsable());
    state->fail_write = true;
    ExpectNativeCode(EmitComponents(*validated, sink, nullptr),
                     milvus::FollyCancel);
    state->fail_write = false;
    EmitComponents(*validated, sink, nullptr).value();
    EXPECT_TRUE(std::move(*validated).IntoIndex(nullptr));
}

TEST(InvertedWriter, FailedFinishClosesTheWriter) {
    auto state = StartRecording<int64_t>();
    const auto empty_rows = Array<arrow::Int64Builder, int64_t>({});
    for (bool return_null : {false, true}) {
        state->fail_finish = !return_null;
        state->null_finish = return_null;
        auto failing = InvertedIndexWriter<int64_t>::Create(
                           {.row_count = 0, .options = kOptions})
                           .value();
        ExpectNativeCode(failing->Finish(nullptr), milvus::UnexpectedError);
        EXPECT_FALSE(failing->IsUsable());
        const auto before = state->calls;
        ExpectNativeCode(failing->Finish(nullptr), milvus::UnexpectedError);
        ExpectNativeCode(failing->AddRows(*empty_rows, nullptr),
                         milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
}

TEST(InvertedWriter, FailedTransferConsumesTheBuild) {
    auto state = StartRecording<int64_t>();
    const inverted::ComponentSink sink =
        [](inverted::ComponentKind, const internal::ComponentProducer&) {};
    for (bool return_null : {false, true}) {
        auto next = InvertedIndexWriter<int64_t>::Create(
                        {.row_count = 0, .options = kOptions})
                        .value();
        next->Finish(nullptr).value();
        state->fail_into = !return_null;
        state->null_into = return_null;
        ExpectNativeCode(
            std::move(*next).IntoIndex(nullptr),
            return_null ? milvus::UnexpectedError : milvus::FollyCancel);
        const auto before = state->calls;
        EXPECT_FALSE(next->IsUsable());
        EXPECT_EQ(next->FinishedBytes(), 0);
        ExpectNativeCode(EmitComponents(*next, sink, nullptr),
                         milvus::UnexpectedError);
        ExpectNativeCode(std::move(*next).IntoIndex(nullptr),
                         milvus::UnexpectedError);
        EXPECT_EQ(state->calls, before);
    }
    EXPECT_EQ(state->indexes, 0);
}

}  // namespace
}  // namespace avocet::test
