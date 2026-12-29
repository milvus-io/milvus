// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

// Test codec: three fixed-size payloads. No production file format, keys,
// checksums or storage adapter are needed to exercise the public entry points.
#include <array>
#include <string_view>

#include <folly/coro/BlockingWait.h>

#include "common/OpContext.h"
#include "avocet/cancellation.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "inverted/index_file.h"
#include "recording_backend.h"
#include "row_validity.h"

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

uint64_t
WriteFile(milvus::OutputStream& output,
          milvus::OpContext*,
          const FileKey*,
          folly::FunctionRef<void(const ComponentSink&)> write) {
    const auto start = output.Tell();
    write([&](auto, const auto& produce) { produce(output); });
    return output.Tell() - start;
}

Result<std::vector<WrittenFile>>
WriteFiles(WriteDirectory& directory,
           milvus::OpContext* context,
           folly::FunctionRef<void(const ComponentSink&)> write) {
    std::vector<WrittenFile> files;
    try {
        write([&](ComponentKind kind, const auto& produce) {
            auto name = names.at(static_cast<size_t>(kind));
            auto file = directory.CreateOutput(name, context);
            if (!file)
                throw std::move(file).error();
            internal::CheckCancelled(context);
            produce(file->output);
            files.push_back(
                {std::string(name), file->output.Tell(), file->key != nullptr});
        });
    } catch (Status& failure) {
        return folly::makeUnexpected(std::move(failure));
    }
    return files;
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
    return parts;
}

folly::coro::Task<Result<Components>>
ReadComponentsAsync(StorageSource source, milvus::OpContext* context) {
    co_return ReadComponents(std::move(source), context);
}

IndexInfo
ReadInfo(const Components&, milvus::OpContext*) {
    return {0, {"test.dict", 1}, {"test.post", 1}, std::nullopt};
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

struct Outputs final : WriteDirectory {
    std::array<milvus::MemoryOutputStream, 3> streams;
    size_t calls = 0;
    bool fail_second = false;
    std::shared_ptr<const FileKey> first_key;

    Result<OutputFile>
    CreateOutput(std::string_view name, milvus::OpContext*) noexcept override {
        const auto i = calls++;
        if (i >= names.size() || names[i] != name)
            return folly::makeUnexpected(
                Status(ErrorCode::Unexpected, "unexpected output"));
        if (fail_second && i == 1)
            return folly::makeUnexpected(
                Status(ErrorCode::TransientStorage, "retry me", 345));
        return OutputFile{streams[i], i == 0 ? first_key : nullptr};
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

TEST(Directory, SameBuildAndBackendAcrossLayouts) {
    auto state = StartRecording<int64_t>();
    auto writer_owner = MakeWriter<int64_t>({.row_count = 0}, *state);
    auto& writer = *writer_owner;
    writer.Finish(nullptr).value();
    const IndexWriterBase& base = writer;
    state->emit = EmitPayload;
    Outputs partial;
    partial.fail_second = true;
    auto failure = base.WriteTo(partial, nullptr);
    ASSERT_FALSE(failure);
    EXPECT_EQ(failure.error().Code(), ErrorCode::TransientStorage);
    EXPECT_EQ(failure.error().NativeCode(), 345);
    EXPECT_EQ(partial.streams[0].Tell(), sizes[0]);
    EXPECT_EQ(partial.calls, 2);
    ASSERT_TRUE(base.IsUsable());

    milvus::MemoryOutputStream packed;
    auto one = base.WriteTo(packed, nullptr).value();
    Outputs separate;
    auto many = base.WriteTo(separate, nullptr).value();
    ASSERT_EQ(many.files.size(), names.size());
    EXPECT_EQ(one.metadata, many.metadata);
    EXPECT_FALSE(many.metadata.contains("avocet.layout"));
    auto dir = std::make_shared<Inputs>();
    for (size_t i = 0; i < names.size(); ++i) {
        EXPECT_EQ(many.files[i].name, names[i]);
        EXPECT_EQ(many.files[i].bytes, sizes[i]);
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
    EXPECT_TRUE(Family::Open(Input(packed), config, nullptr));
    EXPECT_TRUE(Family::Open(dir, config, nullptr));

    // Two logical files share a stream. Keep the task as the only directory owner.
    auto shared = Input(packed);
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

TEST(Directory, RejectsUnpublishableSetsAndProtectsTheFinishedBuild) {
    auto state = StartRecording<int64_t>();
    auto writer_owner = MakeWriter<int64_t>({.row_count = 0}, *state);
    auto& writer = *writer_owner;
    writer.Finish(nullptr).value();
    Outputs empty;
    ExpectNativeCode(writer.WriteTo(empty, nullptr), milvus::UnexpectedError);

    Outputs mixed;
    mixed.first_key = FileKey::FromBytes(std::string(16, 'x')).value();
    state->emit = EmitPayload;
    ExpectNativeCode(writer.WriteTo(mixed, nullptr), milvus::UnexpectedError);

    folly::CancellationSource stop;
    milvus::OpContext ctx;
    ctx.cancellation_token = stop.getToken();
    Outputs cancelled;
    state->emit = [&](const inverted::ComponentSink& sink) {
        ExpectNativeCode(writer.WriteTo(empty, nullptr),
                         milvus::UnexpectedError);
        ExpectNativeCode(std::move(writer).IntoIndex(nullptr),
                         milvus::UnexpectedError);
        EmitPayload(sink);
        stop.requestCancellation();
    };
    ExpectNativeCode(writer.WriteTo(cancelled, &ctx), milvus::FollyCancel);
    EXPECT_EQ(cancelled.calls, names.size());
    EXPECT_EQ(empty.calls, 0);
    state->emit = EmitPayload;
    EXPECT_TRUE(writer.WriteTo(empty, nullptr));
    EXPECT_TRUE(writer.IsUsable());
}

TEST(Directory, PreflightAndLookupFailures) {
    auto state = StartRecording<int64_t>();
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
    Outputs output;
    auto writer_owner = MakeWriter<int64_t>({.row_count = 0}, *state);
    auto& writer = *writer_owner;
    EXPECT_FALSE(writer.WriteTo(output, nullptr));
    writer.Finish(nullptr).value();
    ExpectNativeCode(writer.WriteTo(output, &ctx), milvus::FollyCancel);
    EXPECT_EQ(output.calls, 0);
    EXPECT_TRUE(writer.IsUsable());
}

}  // namespace
}  // namespace test
}  // namespace avocet
