// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

// The read fixture resolves three fixed-size components. Recording sinks supply
// their bytes independently of the pending WriteTo implementations.
#include <array>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <folly/coro/BlockingWait.h>

#include "capture.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "inverted/index_file.h"
#include "recording_backend.h"
#include "row_validity.h"
#include "serialization.h"

namespace avocet {
namespace {
constexpr std::array<std::string_view, 3> names{"index", "dict", "docs"};
constexpr std::array<size_t, 3> sizes{64, 128, 256};
}  // namespace

namespace inverted {

LoadingResourceUsage
FileOverhead(std::string_view) {
    return {};
}

Result<Components>
ReadComponents(StorageSource source, milvus::OpContext* context) {
    Components parts;
    std::array entries{
        &parts.index_directory, &parts.dictionary, &parts.postings};
    uint64_t offset = 0;
    for (size_t i = 0; i < entries.size(); ++i) {
        if (const auto* single = std::get_if<IndexFile>(&source)) {
            entries[i]->range = {
                single->input, single->offset + offset, sizes[i]};
            offset += sizes[i];
        } else {
            auto file = std::get<1>(source)->OpenInput(names[i], context);
            if (!file)
                return folly::makeUnexpected(std::move(file).error());
            entries[i]->range = {
                file->input, file->offset, file->length.value()};
        }
    }
    // In this fixture, any trailing bytes in a single file hold positions.
    if (const auto* file = std::get_if<IndexFile>(&source);
        file && file->length && *file->length > offset) {
        parts.positions = internal::ComponentSource{
            {file->input, file->offset + offset, *file->length - offset}};
    }
    return parts;
}

folly::coro::Task<Result<Components>>
ReadComponentsAsync(StorageSource source, milvus::OpContext* context) {
    co_return ReadComponents(std::move(source), context);
}

IndexInfo
ReadInfo(const Components& parts, milvus::OpContext*) {
    IndexInfo info{0, {"test.dict", 1}, {"test.post", 1}, std::nullopt};
    if (parts.positions)
        info.position_format = internal::ComponentFormat{"test.positions", 1};
    return info;
}

folly::coro::Task<IndexInfo>
ReadInfoAsync(const Components& source, milvus::OpContext* context) {
    co_return ReadInfo(source, context);
}

std::unique_ptr<internal::RowValidity>
ReadValidity(const internal::ComponentSource&, uint64_t, milvus::OpContext*) {
    throw std::logic_error("test codec has no validity component");
}

folly::coro::Task<std::unique_ptr<internal::RowValidity>>
ReadValidityAsync(const internal::ComponentSource& source,
                  uint64_t rows,
                  milvus::OpContext* context) {
    co_return ReadValidity(source, rows, context);
}

}  // namespace inverted

namespace test {
namespace {

using Family = InvertedIndex<int64_t>;

// Write a component to one shared stream or one stream per kind.
struct RecordingSink {
    std::array<milvus::MemoryOutputStream, 3> streams;
    std::vector<inverted::ComponentKind> kinds;
    bool packed = false;
    bool fail_second = false;

    void
    operator()(inverted::ComponentKind kind,
               const internal::ComponentProducer& produce) {
        kinds.push_back(kind);
        if (fail_second && kinds.size() == 2)
            throw milvus::SegcoreError(milvus::StorageTransientError,
                                       "injected sink failure");
        produce(streams.at(packed ? 0 : static_cast<size_t>(kind)));
    }
};

struct UnusedDirectory final : WriteDirectory {
    Result<OutputFile>
    CreateOutput(std::string_view, milvus::OpContext*) noexcept override {
        ADD_FAILURE()
            << "WriteTo must not create any output before a codec exists";
        return folly::makeUnexpected(Status(ErrorCode::Unexpected, "write"));
    }
    Result<void>
    FinishOutput(std::string_view, milvus::OpContext*) noexcept override {
        ADD_FAILURE()
            << "WriteTo must not finish an output before a codec exists";
        return folly::makeUnexpected(Status(ErrorCode::Unexpected, "finish"));
    }
};

struct Inputs final : ReadDirectory {
    std::array<std::optional<IndexFile>, 3> files;

    Result<IndexFile>
    OpenInput(std::string_view name,
              milvus::OpContext*) const noexcept override {
        for (size_t i = 0; i < names.size(); ++i) {
            if (name == names[i] && files[i])
                return *files[i];
        }
        return folly::makeUnexpected(Status(ErrorCode::IO, "missing", 456));
    }
};

IndexFile
Input(const milvus::MemoryOutputStream& output) {
    auto bytes = output.GetData();
    IndexFile file{std::make_shared<milvus::MemoryInputStream>(bytes.data(),
                                                               bytes.size())};
    file.length = bytes.size();
    return file;
}

void
EmitPayload(const inverted::ComponentSink& sink) {
    for (size_t i = 0; i < names.size(); ++i) {
        internal::WriteComponent(
            sink,
            static_cast<inverted::ComponentKind>(i),
            [i](milvus::OutputStream& output) {
                std::vector<uint8_t> bytes(sizes[i], i + 1);
                EXPECT_EQ(output.Write(bytes.data(), bytes.size()), sizes[i]);
            },
            nullptr);
    }
}

TEST(Directory, SinkReleasesOneOutputBeforeCreatingTheNext) {
    // A host with room for only one open stream. The test sink assigns
    // one component to each file and ends the borrow after the producer.
    struct Outputs final : WriteDirectory {
        std::unique_ptr<milvus::MemoryOutputStream> stream;
        size_t created = 0;
        size_t finished = 0;
        bool fail_second = false;

        Result<OutputFile>
        CreateOutput(std::string_view name,
                     milvus::OpContext*) noexcept override {
            return internal::Capture([&] {
                ++created;
                if (stream || name != names.at(finished))
                    internal::InvalidState("Unexpected file creation");
                stream = std::make_unique<milvus::MemoryOutputStream>();
                return OutputFile{*stream, nullptr};
            });
        }

        Result<void>
        FinishOutput(std::string_view name,
                     milvus::OpContext*) noexcept override {
            return internal::Capture([&] {
                if (!stream || name != names.at(finished) ||
                    stream->Tell() != sizes.at(finished))
                    internal::InvalidState("Incomplete file");
                auto closing = std::move(stream);
                if (fail_second && finished == 1)
                    throw milvus::SegcoreError(milvus::StorageTransientError,
                                               "injected close failure");
                closing->Close();
                ++finished;
            });
        }
    };

    auto state = StartRecording<int64_t>();
    auto writer =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    ASSERT_TRUE(writer->Finish(nullptr));
    state->emit = EmitPayload;
    const auto emit = [&](WriteDirectory& directory) {
        // This fixture uses Capture for both callbacks, so its native codes
        // are Milvus errors. Stop the synchronous sink on the first failure.
        const auto check = [](const auto& result) {
            if (!result)
                throw milvus::SegcoreError(
                    static_cast<milvus::ErrorCode>(result.error().NativeCode()),
                    std::string(result.error().Message()));
        };
        const auto sink = [&](inverted::ComponentKind kind,
                              const internal::ComponentProducer& produce) {
            auto name = names.at(static_cast<size_t>(kind));
            auto file = directory.CreateOutput(name, nullptr);
            check(file);
            produce(file->output);
            check(directory.FinishOutput(name, nullptr));
        };
        return EmitComponents(*writer, sink, nullptr);
    };

    Outputs partial;
    partial.fail_second = true;
    auto failure = emit(partial);
    ASSERT_FALSE(failure);
    EXPECT_EQ(failure.error().Code(), ErrorCode::TransientStorage);
    EXPECT_EQ(failure.error().NativeCode(), milvus::StorageTransientError);
    EXPECT_EQ(partial.created, 2);
    EXPECT_EQ(partial.finished, 1);
    EXPECT_FALSE(partial.stream);
    EXPECT_TRUE(writer->IsUsable());

    Outputs retry;
    ASSERT_TRUE(emit(retry));
    EXPECT_EQ(retry.created, names.size());
    EXPECT_EQ(retry.finished, names.size());
    EXPECT_FALSE(retry.stream);
    EXPECT_TRUE(std::move(*writer).IntoIndex(nullptr));
}

TEST(Directory, SameBuildAndBackendAcrossLayouts) {
    auto state = StartRecording<int64_t>();
    auto writer_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& writer = *writer_owner;
    writer.Finish(nullptr).value();
    state->emit = EmitPayload;
    RecordingSink packed{.packed = true};
    RecordingSink separate;
    ASSERT_TRUE(EmitComponents(writer, std::ref(packed), nullptr));
    ASSERT_TRUE(EmitComponents(writer, std::ref(separate), nullptr));

    using Kind = inverted::ComponentKind;
    const std::vector<Kind> expected{
        Kind::IndexDirectory, Kind::Dictionary, Kind::Postings};
    EXPECT_EQ(packed.kinds, expected);
    EXPECT_EQ(separate.kinds, expected);
    EXPECT_EQ(packed.streams[0].Tell(), sizes[0] + sizes[1] + sizes[2]);
    EXPECT_FALSE(DescribeBuild(writer).value().contains("avocet.layout"));
    auto dir = std::make_shared<Inputs>();
    for (size_t i = 0; i < names.size(); ++i) {
        EXPECT_EQ(separate.streams[i].Tell(), sizes[i]);
        dir->files[i] = Input(separate.streams[i]);
    }

    state->inspect = [](const inverted::Components& parts) {
        size_t i = 0;
        for (auto* entry :
             {&parts.index_directory, &parts.dictionary, &parts.postings}) {
            const auto& range = entry->range;
            ASSERT_EQ(range.length, sizes[i]);
            std::vector<uint8_t> bytes(range.length);
            ASSERT_EQ(
                range.input->ReadAt(bytes.data(), range.offset, range.length),
                range.length);
            EXPECT_EQ(bytes, std::vector<uint8_t>(sizes[i], i + 1));
            ++i;
        }
    };
    const LoadConfig config{.options = kOptions};
    EXPECT_TRUE(Family::Open(Input(packed.streams[0]), config, nullptr));
    EXPECT_TRUE(Family::Open(dir, config, nullptr));

    // Two logical files share a stream. Keep the task as the only directory owner.
    auto shared = Input(packed.streams[0]);
    shared.length = sizes[0];
    dir->files[0] = shared;
    shared.offset = sizes[0];
    shared.length = sizes[1];
    dir->files[1] = shared;
    auto task = Family::OpenAsync(dir, config, nullptr);
    std::weak_ptr<Inputs> weak = dir;
    dir.reset();
    EXPECT_FALSE(weak.expired());
    EXPECT_TRUE(folly::coro::blockingWait(std::move(task)));
    EXPECT_TRUE(weak.expired());
    EXPECT_TRUE(std::move(writer).IntoIndex(nullptr));
}

TEST(Directory, RejectsEmptyAndMixedFileMetadataBeforeDescribe) {
    auto state = StartRecording<int64_t>();
    auto writer =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    writer->Finish(nullptr).value();
    int calls = 0;
    state->on_describe = [&] {
        ++calls;
        UnusedDirectory output;
        ExpectNativeCode(writer->WriteTo(output, nullptr),
                         milvus::UnexpectedError);
        ExpectNativeCode(std::move(*writer).IntoIndex(nullptr),
                         milvus::UnexpectedError);
    };
    std::vector<WrittenFile> files;
    ExpectNativeCode(DescribeBuild(*writer, files), milvus::UnexpectedError);
    files = {{"index", 64, true}, {"dict", 128, false}, {"docs", 256, false}};
    ExpectNativeCode(DescribeBuild(*writer, files), milvus::UnexpectedError);
    EXPECT_EQ(calls, 0);
    files[0].encrypted = false;
    EXPECT_EQ(DescribeBuild(*writer, files).value(),
              DescribeBuild(*writer).value());
    for (auto& file : files) file.encrypted = true;
    auto metadata = DescribeBuild(*writer, files).value();
    EXPECT_EQ(metadata.at("avocet.file"), "encrypted.v1");
    EXPECT_EQ(calls, 3);
    state->on_describe = {};
    EXPECT_TRUE(std::move(*writer).IntoIndex(nullptr));
}

TEST(Directory, FailedAndCancelledSinksPreserveTheFinishedBuild) {
    auto state = StartRecording<int64_t>();
    auto writer =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    writer->Finish(nullptr).value();
    state->emit = EmitPayload;

    RecordingSink partial{.fail_second = true};
    auto failure = EmitComponents(*writer, std::ref(partial), nullptr);
    ASSERT_FALSE(failure);
    EXPECT_EQ(failure.error().Code(), ErrorCode::TransientStorage);
    EXPECT_EQ(failure.error().NativeCode(), milvus::StorageTransientError);
    EXPECT_EQ(partial.streams[0].Tell(), sizes[0]);
    EXPECT_EQ(partial.streams[1].Tell(), 0);
    EXPECT_EQ(partial.kinds.size(), 2);
    ASSERT_TRUE(writer->IsUsable());

    folly::CancellationSource stop;
    milvus::OpContext ctx;
    ctx.cancellation_token = stop.getToken();
    RecordingSink cancelled;
    UnusedDirectory directory;
    state->emit = [&](const inverted::ComponentSink& sink) {
        ExpectNativeCode(writer->WriteTo(directory, nullptr),
                         milvus::UnexpectedError);
        ExpectNativeCode(std::move(*writer).IntoIndex(nullptr),
                         milvus::UnexpectedError);
        EmitPayload(sink);
        stop.requestCancellation();
    };
    ExpectNativeCode(EmitComponents(*writer, std::ref(cancelled), &ctx),
                     milvus::FollyCancel);
    EXPECT_EQ(cancelled.kinds.size(), names.size());

    state->emit = EmitPayload;
    RecordingSink retry;
    ASSERT_TRUE(EmitComponents(*writer, std::ref(retry), nullptr));
    EXPECT_EQ(retry.kinds.size(), names.size());
    EXPECT_TRUE(std::move(*writer).IntoIndex(nullptr));
}

TEST(Directory, OpenChecksBackendPositionsAgainstStoredFormat) {
    using Text = InvertedIndex<Utf8>;
    const LoadConfig config{.options = kOptions};
    for (bool positioned : {false, true}) {
        RecordingSink packed{.packed = true};
        EmitPayload(std::ref(packed));
        if (positioned)
            packed.streams[0].Write("p", 1);
        for (bool reported : {false, true}) {
            auto state = StartRecording<Utf8>();
            state->caps.positions = reported;
            state->inspect = [positioned](const inverted::Components& parts) {
                EXPECT_EQ(parts.positions.has_value(), positioned);
            };
            auto file = Input(packed.streams[0]);
            auto sync = Text::Open(file, config, nullptr);
            auto async = folly::coro::blockingWait(
                Text::OpenAsync(file, config, nullptr));
            for (const auto* result : {&sync, &async}) {
                if (positioned == reported) {
                    ASSERT_TRUE(*result);
                    EXPECT_EQ(result->value()->Caps().positions, positioned);
                } else {
                    ExpectNativeCode(*result, milvus::UnexpectedError);
                    EXPECT_EQ(state->indexes, 0);
                }
            }
        }
    }
}

TEST(Directory, PreflightAndLookupFailures) {
    StartRecording<int64_t>();
    const LoadConfig config{.options = kOptions};
    Family::DirectorySource missing;
    ExpectNativeCode(Family::Open(missing, config, nullptr),
                     milvus::InvalidParameter);
    auto dir = std::make_shared<Inputs>();
    auto sync = Family::Open(dir, config, nullptr);
    auto async =
        folly::coro::blockingWait(Family::OpenAsync(dir, config, nullptr));
    for (const auto* result : {&sync, &async}) {
        ASSERT_FALSE(*result);
        EXPECT_EQ(result->error().Code(), ErrorCode::IO);
        EXPECT_EQ(result->error().NativeCode(), 456);
    }
    folly::CancellationSource stop;
    milvus::OpContext ctx;
    ctx.cancellation_token = stop.getToken();
    stop.requestCancellation();
    ExpectNativeCode(
        folly::coro::blockingWait(Family::OpenAsync(dir, config, &ctx)),
        milvus::FollyCancel);
    UnusedDirectory output;
    auto writer_owner =
        Family::Writer::Create({.row_count = 0, .options = kOptions}).value();
    auto& writer = *writer_owner;
    ExpectNativeCode(writer.WriteTo(output, nullptr), milvus::UnexpectedError);
    writer.Finish(nullptr).value();
    ExpectNativeCode(writer.WriteTo(output, &ctx), milvus::FollyCancel);
    ExpectNativeCode(writer.WriteTo(output, nullptr), milvus::NotImplemented);
    EXPECT_TRUE(writer.IsUsable());
}

}  // namespace
}  // namespace test
}  // namespace avocet
