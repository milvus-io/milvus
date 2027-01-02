// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include <folly/coro/BlockingWait.h>
#include <limits>

#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "inverted/backend_registry.h"
#include "recording_backend.h"

namespace avocet::test {
namespace {

using Family = InvertedIndex<int64_t>;

TEST(InvertedBackend, RejectedBackendCanReenterRegistration) {
    inverted::BackendRegistry<int64_t> registry;
    auto state = std::make_shared<RecordingState>();
    auto backend = std::make_shared<RecordingBackend<int64_t>>(state);
    registry.Register("recording", backend);
    // A duplicate's last owner can reenter registration on destruction.
    bool reentered = false;
    auto rejected = std::shared_ptr<RecordingBackend<int64_t>>(
        new RecordingBackend<int64_t>(state),
        [&](RecordingBackend<int64_t>* ptr) {
            delete ptr;
            EXPECT_NO_THROW(registry.Register("second", backend));
            reentered = true;
        });
    EXPECT_THROW(registry.Register("recording", std::move(rejected)),
                 milvus::SegcoreError);
    EXPECT_TRUE(reentered);
    EXPECT_EQ(registry.Find("second"), backend);
    EXPECT_THROW(registry.Register("late", backend), milvus::SegcoreError);
}

TEST(InvertedBackend, FirstMissFreezesRegistration) {
    inverted::BackendRegistry<int64_t> registry;
    auto state = std::make_shared<RecordingState>();
    auto backend = std::make_shared<RecordingBackend<int64_t>>(state);
    EXPECT_THROW(registry.Find("missing"), milvus::SegcoreError);
    EXPECT_THROW(registry.Register("late", backend), milvus::SegcoreError);
}

TEST(InvertedBackend, RejectsInvalidOrLateRegistration) {
    auto state = StartRecording<int64_t>();
    auto backend = std::make_shared<RecordingBackend<int64_t>>(state);
    auto rejected = std::make_shared<RecordingBackend<int64_t>>(state);
    ExpectNativeCode(
        inverted::RegisterBackend<int64_t>("recording", std::move(rejected)),
        milvus::Unsupported);
    ExpectNativeCode(inverted::RegisterBackend<int64_t>("", backend),
                     milvus::Unsupported);
    ExpectNativeCode(inverted::RegisterBackend<int64_t>("null", nullptr),
                     milvus::Unsupported);
    ASSERT_TRUE(Family::Writer::Create({.row_count = 0, .options = kOptions}));
    ExpectNativeCode(inverted::RegisterBackend<int64_t>("late", backend),
                     milvus::Unsupported);
}

TEST(InvertedBackend, SelectsRegisteredIDAndForwardsOptions) {
    auto state = StartRecording<int64_t>();
    ASSERT_TRUE(Family::Writer::Create({.row_count = 2, .options = kOptions}));
    EXPECT_EQ(state->build, kOptions);
    EXPECT_FALSE((InvertedIndexWriter<int64_t>::Create({.row_count = 0})));
    EXPECT_FALSE((InvertedIndexWriter<int64_t>::Create(
        {.row_count = 0, .options = {{"inverted_backend", "unknown"}}})));
    const Properties selection{{"index_type", "NGRAM"},
                               {"inverted_backend", "recording"},
                               {"component_option", "opaque"}};
    const Properties long_id{{"inverted_backend", std::string(80, 'x')}};
    EXPECT_TRUE(Family::Writer::Create({.row_count = 0, .options = long_id}));
    ASSERT_TRUE(Family::Writer::Create({.row_count = 0, .options = selection}));
    EXPECT_EQ(state->build, selection);
}

TEST(InvertedBackend, RejectsExcessRowsBeforeDispatch) {
    auto state = StartRecording<int64_t>();
    for (bool validity : {false, true}) {
        auto too_many =
            Family::Writer::Create({.row_count = (uint64_t{1} << 32) + 1,
                                    .store_validity = validity,
                                    .options = kOptions});
        ASSERT_FALSE(too_many);
        EXPECT_EQ(too_many.error().Code(), ErrorCode::InvalidParameter);
    }
    EXPECT_TRUE(state->calls.empty());
}

TEST(InvertedBackend, ChecksSelectorsBeforeOpeningInput) {
    auto state = StartRecording<int64_t>();
    const Properties empty_selector{{"inverted_backend", ""}};
    const auto before_config = state->calls;
    ExpectNativeCode(InvertedIndexWriter<int64_t>::Create(
                         {.row_count = 0, .options = empty_selector}),
                     milvus::ConfigInvalid);
    LoadConfig load;
    load.options = empty_selector;
    ExpectNativeCode(Family::Open(IndexFile{nullptr}, load, nullptr),
                     milvus::ConfigInvalid);
    ExpectNativeCode(folly::coro::blockingWait(
                         Family::OpenAsync(IndexFile{nullptr}, load, nullptr)),
                     milvus::ConfigInvalid);

    load.options = {{"inverted_backend", "missing"}};
    // Backend selection must finish before reading the file size.
    ExpectNativeCode(Family::Open(IndexFile{nullptr}, load, nullptr),
                     milvus::Unsupported);
    ExpectNativeCode(folly::coro::blockingWait(
                         Family::OpenAsync(IndexFile{nullptr}, load, nullptr)),
                     milvus::Unsupported);
    EXPECT_EQ(state->calls, before_config);
}

TEST(InvertedBackend, RejectsInvalidEncoders) {
    auto state = StartRecording<int64_t>();
    state->null_builder = true;
    ExpectNativeCode(
        Family::Writer::Create({.row_count = 0, .options = kOptions}),
        milvus::UnexpectedError);
    state->null_builder = false;
    state->wrong_rows = true;
    ExpectNativeCode(
        Family::Writer::Create({.row_count = 0, .options = kOptions}),
        milvus::UnexpectedError);
}

TEST(InvertedBackend, CancelledOpenSkipsBackendSelection) {
    folly::CancellationSource cancellation;
    milvus::OpContext cancelled;
    cancelled.cancellation_token = cancellation.getToken();
    cancellation.requestCancellation();
    const LoadConfig load{};
    ExpectNativeCode(Family::Open(IndexFile{nullptr}, load, &cancelled),
                     milvus::FollyCancel);
    ExpectNativeCode(folly::coro::blockingWait(Family::OpenAsync(
                         IndexFile{nullptr}, load, &cancelled)),
                     milvus::FollyCancel);
}

TEST(InvertedBackend, RejectsPositionsForIntegerKeys) {
    StartRecording<int64_t>();
    ExpectNativeCode(
        InvertedIndexWriter<int64_t>::Create(
            {.row_count = 0, .with_positions = true, .options = kOptions}),
        milvus::InvalidParameter);
}

TEST(InvertedBackend, RejectsInvalidIndexFileBeforeStorageRead) {
    auto state = StartRecording<int64_t>();
    LoadConfig load{.options = kOptions};
    ExpectNativeCode(Family::Open(IndexFile{nullptr}, load, nullptr),
                     milvus::InvalidParameter);
    ExpectNativeCode(folly::coro::blockingWait(
                         Family::OpenAsync(IndexFile{nullptr}, load, nullptr)),
                     milvus::InvalidParameter);

    auto input = std::make_shared<milvus::MemoryInputStream>(nullptr, 0);
    IndexFile overflow{input};
    overflow.offset = std::numeric_limits<uint64_t>::max();
    overflow.length = 1;
    ExpectNativeCode(Family::Open(overflow, load, nullptr),
                     milvus::InvalidParameter);
    ExpectNativeCode(folly::coro::blockingWait(
                         Family::OpenAsync(overflow, load, nullptr)),
                     milvus::InvalidParameter);

    IndexFile valid{input};
    ExpectNativeCode(Family::Open(valid, load, nullptr),
                     milvus::NotImplemented);
    ExpectNativeCode(
        folly::coro::blockingWait(Family::OpenAsync(valid, load, nullptr)),
        milvus::NotImplemented);
    EXPECT_TRUE(state->calls.empty());
}

TEST(InvertedBackend, DirectoryCodecIsPendingInTheApplicationArchive) {
    struct Directory final : ReadDirectory, WriteDirectory {
        Result<IndexFile>
        OpenInput(std::string_view,
                  milvus::OpContext*) const noexcept override {
            ADD_FAILURE() << "Storage stub must not read";
            return IndexFile{nullptr};
        }
        Result<OutputFile>
        CreateOutput(std::string_view, milvus::OpContext*) noexcept override {
            ADD_FAILURE() << "Storage stub must not write";
            return folly::makeUnexpected(
                Status(ErrorCode::Unexpected, "write"));
        }
        Result<void>
        FinishOutput(std::string_view, milvus::OpContext*) noexcept override {
            ADD_FAILURE() << "Storage stub must not finish an output";
            return folly::makeUnexpected(
                Status(ErrorCode::Unexpected, "finish"));
        }
    };
    StartRecording<int64_t>();
    auto dir = std::make_shared<Directory>();
    LoadConfig config{.options = kOptions};
    ExpectNativeCode(Family::Open(dir, config, nullptr),
                     milvus::NotImplemented);
    ExpectNativeCode(
        folly::coro::blockingWait(Family::OpenAsync(dir, config, nullptr)),
        milvus::NotImplemented);
    auto writer_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& writer = *writer_owner;
    writer.Finish(nullptr).value();
    ExpectNativeCode(writer.WriteTo(*dir, nullptr), milvus::NotImplemented);
    EXPECT_TRUE(writer.IsUsable());
}

}  // namespace
}  // namespace avocet::test
