// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>

#include <array>
#include <csignal>
#include <fcntl.h>
#include <filesystem>
#include <sys/resource.h>
#include <sys/stat.h>
#include <cstring>
#include <fstream>
#include <map>
#include <future>
#include <latch>
#include "config/ConfigKnowhere.h"
#include "knowhere/thread_pool.h"
#include <thread>
#include "folly/ScopeGuard.h"
#include "folly/system/ThreadName.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "avocet/inverted_index.h"
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "index/Meta.h"
#include "index/scalar/AvocetArtifact.h"
#include "index/Families.h"
#include "index/contracts/Registry.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/inverted/InvertedIndexArtifact.h"
#include "index/scalar/inverted/InvertedIndexBuilder.h"
#include "index/scalar/inverted/InvertedIndexReader.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/ngram/NgramIndexBuilder.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "index/scalar/text/TextIndexReader.h"
#include "tokenizer.h"
#include "storage/Crc32cUtil.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryFormat.h"
#include "storage/PackedIndexFile.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index::test {
namespace {
TEST(AvocetArtifactTest, LocalCacheIoUsesHostPoolAndDrains) {
    auto& pool = storage::LocalFileIOPool::GetInstance();
    pool.Configure(1);
    auto reset = folly::makeGuard([&] { pool.Configure(0); });
    // Retaining the scheduler must not retain an executor across reconfiguration.
    auto schedule = MakeAvocetLocalFileIO(nullptr);
    for (const bool fail : {false, true}) {
        std::promise<void> entered, release;
        auto released = release.get_future().share();
        folly::CancellationSource cancel;
        auto loader = std::make_shared<folly::CPUThreadPoolExecutor>(1);
        auto result =
            folly::coro::co_withCancellation(
                cancel.getToken(), schedule([&] {
                    entered.set_value();
                    released.wait();
                    if (fail)
                        ThrowInfo(FileWriteFailed,
                                  "injected local cache write failure");
                }))
                .semi()
                .via(loader.get());
        const bool started =
            entered.get_future().wait_for(std::chrono::seconds(2)) ==
            std::future_status::ready;
        auto other = std::make_shared<std::promise<void>>();
        loader->add([other] { other->set_value(); });
        const bool worker_free =
            other->get_future().wait_for(std::chrono::seconds(2)) ==
            std::future_status::ready;
        cancel.requestCancellation();
        const bool drained = !result.isReady();
        release.set_value();
        if (fail) {
            try {
                std::move(result).get();
                ADD_FAILURE() << "expected local write failure";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), FileWriteFailed);
            }
        } else {
            EXPECT_NO_THROW(std::move(result).get());
        }
        EXPECT_TRUE(started);
        EXPECT_TRUE(worker_free);
        EXPECT_TRUE(drained);
    }
    pool.Configure(0);
    const auto caller = std::this_thread::get_id();
    bool ran = false;
    folly::coro::blockingWait(schedule([&] {
        ran = true;
        EXPECT_NE(std::this_thread::get_id(), caller);
        EXPECT_TRUE(folly::getCurrentThreadName().value_or("").starts_with(
            "MILVUS_ASYNC"));
    }));
    EXPECT_TRUE(ran);
}

std::unique_ptr<InvertedIndexArtifact>
NativeArtifact(avocet::IndexBuildResult result,
               std::vector<size_t> nulls = {},
               int64_t version = 6) {
    return std::make_unique<InvertedIndexArtifact>(
        std::move(result), std::move(nulls), version);
}
class Output final : public OutputStream {
 public:
    std::vector<uint8_t> bytes;
    bool closed = false;
    size_t fail_after = SIZE_MAX;
    folly::CancellationSource* cancel_on_write = nullptr;
    size_t
    Tell() const override {
        return bytes.size();
    }
    size_t
    Write(const void* data, size_t size) override {
        if (bytes.size() >= fail_after)
            ThrowInfo(FileWriteFailed, "injected packed write failure");
        const auto count =
            std::min({size, size_t{29}, fail_after - bytes.size()});
        const auto* p = static_cast<const uint8_t*>(data);
        bytes.insert(bytes.end(), p, p + count);
        if (cancel_on_write)
            cancel_on_write->requestCancellation();
        return count;
    }
    size_t
    Write(int, size_t) override {
        throw std::logic_error("unexpected fd copy");
    }
    void
    Close() override {
        closed = true;
    }
};
class LegacySink final : public storage::FileSink {
 public:
    std::map<std::string, std::vector<uint8_t>> entries;
    bool finished = false;
    storage::Generation
    Gen() const override {
        return storage::Generation::V1V2;
    }
    void
    WriteEntry(std::string_view name, const void* data, size_t size) override {
        const auto* bytes = static_cast<const uint8_t*>(data);
        entries.emplace(name, std::vector<uint8_t>(bytes, bytes + size));
    }
    void
    WriteEntryFromLocalFile(std::string_view name,
                            const std::string& path) override {
        std::ifstream input(path, std::ios::binary);
        if (!input)
            throw std::runtime_error("cannot read artifact fixture file");
        entries.emplace(
            name,
            std::vector<uint8_t>(std::istreambuf_iterator<char>(input),
                                 std::istreambuf_iterator<char>()));
    }
    void
    WriteRawEntryFromLocalFile(std::string_view, const std::string&) override {
        throw std::logic_error("unexpected raw entry");
    }
    storage::ArtifactStats
    Finish() override {
        finished = true;
        return {};
    }
    void
    ReleaseLocalStaging() override {
        throw std::logic_error("artifact released host staging");
    }
};
class Input final : public MemoryInputStream {
 public:
    explicit Input(std::vector<uint8_t> data)
        : MemoryInputStream(data.data(), data.size()), bytes(std::move(data)) {
    }
    size_t
    ReadAt(void* output, size_t offset, size_t count) override {
        if (async_only)
            ThrowInfo(Unsupported, "sidecar requires asynchronous reads");
        return MemoryInputStream::ReadAt(output, offset, count);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* output, size_t offset, size_t count) override {
        return folly::makeSemiFutureWith([&] {
            return on_async_read
                       ? on_async_read(output, offset, count)
                       : MemoryInputStream::ReadAt(output, offset, count);
        });
    }
    bool async_only = false;
    std::function<size_t(void*, size_t, size_t)> on_async_read;
    std::vector<uint8_t> bytes;
};
template <class F>
void
ExpectCode(F action, ErrorCode code) {
    try {
        action();
        FAIL() << "expected error " << code;
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), code);
    }
}
std::shared_ptr<Input>
Pack(const storage::Artifact& artifact) {
    auto output = std::make_shared<Output>();
    storage::IndexEntryDirectStreamWriter writer(output, 31);
    artifact.Serialize(writer);
    EXPECT_FALSE(output->closed);
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
    writer.Finish();
    EXPECT_TRUE(output->closed);
    EXPECT_EQ(writer.GetTotalBytesWritten(), output->bytes.size());
    return std::make_shared<Input>(std::move(output->bytes));
}
// Keep the backing bytes alive while the opened packed file borrows them.
std::shared_ptr<Input>
PackSidecar(std::span<const uint8_t> bytes) {
    auto output = std::make_shared<Output>();
    storage::IndexEntryDirectStreamWriter writer(output, 1024 * 1024);
    writer.PutMeta(HAS_NULL, true);
    writer.WriteEntry(INDEX_NULL_OFFSET, bytes.data(), bytes.size());
    writer.Finish();
    return std::make_shared<Input>(std::move(output->bytes));
}
TEST(AvocetArtifactTest, SidecarReadsAreBoundedAndHandleShortReads) {
    constexpr size_t window = 8 * 1024 * 1024;
    for (const size_t size : {size_t{0}, size_t{97}, window + 13}) {
        const std::vector<uint8_t> expected(size, 0x5a);
        auto input = PackSidecar(expected);
        auto file = storage::PackedIndexFile::Open(input);
        const auto begin = std::get<storage::PlainEntrySource>(
                               file->Directory().At(INDEX_NULL_OFFSET).source)
                               .remote_offset;
        input->async_only = true;
        size_t read = 0, calls = 0;
        input->on_async_read = [&](void* output, size_t offset, size_t count) {
            EXPECT_EQ(offset, begin + read);
            EXPECT_LE(count, window);
            ++calls;
            const auto actual = input->MemoryInputStream::ReadAt(
                output,
                offset,
                std::min(count, size == 97 ? size_t{17} : window));
            read += actual;
            return actual;
        };
        std::vector<uint8_t> actual(size);
        folly::coro::blockingWait(ReadAvocetSidecarAsync(
            *file, INDEX_NULL_OFFSET, actual.data(), actual.size(), {}));
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(calls, size == 0 ? 0 : size == 97 ? 6 : 2);
    }
}
TEST(AvocetArtifactTest, SidecarValidatesReadLengthCrcAndTargetSize) {
    const std::array<uint8_t, 37> bytes{};
    for (const auto code :
         {FileReadFailed, DataFormatBroken, InsufficientResource}) {
        for (const bool over_report : {false, true}) {
            auto input = PackSidecar(bytes);
            auto file = storage::PackedIndexFile::Open(input);
            input->async_only = true;
            size_t calls = 0;
            input->on_async_read =
                [&](void* output, size_t offset, size_t count) -> size_t {
                ++calls;
                if (code == FileReadFailed)
                    return over_report ? count + 1 : 0;
                if (code == InsufficientResource)
                    ThrowInfo(InsufficientResource,
                              "injected sidecar resource rejection");
                const auto n =
                    input->MemoryInputStream::ReadAt(output, offset, count);
                static_cast<uint8_t*>(output)[0] ^= 1;
                return n;
            };
            std::array<uint8_t, 37> target{};
            ExpectCode(
                [&] {
                    folly::coro::blockingWait(
                        ReadAvocetSidecarAsync(*file,
                                               INDEX_NULL_OFFSET,
                                               target.data(),
                                               target.size() - 1,
                                               {}));
                },
                UnexpectedError);
            EXPECT_EQ(calls, 0);
            ExpectCode(
                [&] {
                    folly::coro::blockingWait(
                        ReadAvocetSidecarAsync(*file,
                                               INDEX_NULL_OFFSET,
                                               target.data(),
                                               target.size(),
                                               {}));
                },
                code);
            EXPECT_EQ(calls, 1);
        }
    }
}
TEST(AvocetArtifactTest, SidecarZeroReadFailurePrecedesCancellation) {
    auto input = PackSidecar(std::array<uint8_t, 37>{});
    auto file = storage::PackedIndexFile::Open(input);
    input->async_only = true;
    folly::CancellationSource cancel;
    input->on_async_read = [&](void*, size_t, size_t) {
        cancel.requestCancellation();
        return size_t{0};
    };
    std::array<uint8_t, 37> output{};
    ExpectCode(
        [&] {
            folly::coro::blockingWait(
                ReadAvocetSidecarAsync(*file,
                                       INDEX_NULL_OFFSET,
                                       output.data(),
                                       output.size(),
                                       cancel.getToken()));
        },
        FileReadFailed);
}
TEST(AvocetArtifactTest, SidecarCancellationStopsFurtherReads) {
    for (const size_t bytes : {size_t{0}, size_t{37}})
        for (const bool before : {false, true})
            for (const bool inherited : {false, true}) {
                if (bytes == 0 && !before)
                    continue;
                auto input = PackSidecar(std::vector<uint8_t>(bytes));
                auto file = storage::PackedIndexFile::Open(input);
                input->async_only = true;
                folly::CancellationSource cancel;
                size_t calls = 0;
                input->on_async_read =
                    [&](void* output, size_t offset, size_t count) {
                        ++calls;
                        const auto n = input->MemoryInputStream::ReadAt(
                            output, offset, std::min(count, size_t{1}));
                        cancel.requestCancellation();
                        return n;
                    };
                if (before)
                    cancel.requestCancellation();
                std::vector<uint8_t> output(bytes);
                ExpectCode(
                    [&] {
                        folly::coro::blockingWait(
                            folly::coro::co_withCancellation(
                                inherited ? cancel.getToken()
                                          : folly::CancellationToken{},
                                ReadAvocetSidecarAsync(
                                    *file,
                                    INDEX_NULL_OFFSET,
                                    output.data(),
                                    bytes,
                                    inherited ? folly::CancellationToken{}
                                              : cancel.getToken())));
                    },
                    FollyCancel);
                EXPECT_EQ(calls, before ? 0 : 1);
            }
}
struct Packed {
    std::shared_ptr<Input> input;
    storage::IndexEntryDirectory directory;
    nlohmann::json metadata;
    explicit Packed(std::shared_ptr<Input> bytes) : input(std::move(bytes)) {
        auto parsed =
            storage::ReadIndexEntryDirectory(input, input->bytes.size(), {});
        EXPECT_FALSE(parsed.second);
        directory = std::move(parsed.first);
        for (const auto& entry : directory.Entries()) {
            const auto data = Read(entry.name);
            EXPECT_EQ(storage::Crc32cValue(data.data(), data.size()),
                      entry.expected_crc);
        }
        const auto data = Read(storage::MILVUS_V3_META_ENTRY_NAME);
        metadata = nlohmann::json::parse(data.begin(), data.end());
    }
    std::vector<uint8_t>
    Read(std::string_view name) const {
        const auto& entry = directory.At(name);
        const auto offset =
            std::get<storage::PlainEntrySource>(entry.source).remote_offset;
        std::vector<uint8_t> data(entry.plaintext_size);
        if (!data.empty()) {
            EXPECT_EQ(input->ReadAt(data.data(), offset, data.size()),
                      data.size());
        }
        return data;
    }
    avocet::ComponentSource
    Source(bool positions = false) const {
        auto entry = [&](std::string_view name) {
            const auto& meta = directory.At(name);
            return avocet::EntrySource{
                input,
                std::get<storage::PlainEntrySource>(meta.source).remote_offset,
                meta.plaintext_size,
                meta.expected_crc};
        };
        return {entry("avocet.index_directory"),
                entry("avocet.dictionary"),
                entry("avocet.postings"),
                positions ? std::optional(entry("avocet.positions"))
                          : std::nullopt};
    }
};
class InvertedAvocetArtifactTest
    : public testing::TestWithParam<avocet::ReadPolicy> {
 protected:
    static void
    SetUpTestSuite() {
        constexpr int64_t cap = 128 * 1024 * 1024;
        cachinglayer::Manager::ConfigureTieredStorage(
            {},
            {cap, cap, cap, cap, cap, cap},
            false,
            true,
            {0, false, 1000},
            std::chrono::milliseconds(0));
    }
    avocet::IndexBuildResult
    Numeric(size_t inline_budget = 4096) {
        avocet::BuildSpec spec{GetParam(), 6};
        spec.max_inline_dictionary_bytes = inline_budget;
        avocet::InvertedIndexBuilder<int64_t> builder(
            spec,
            {{"avocet_backend",
              spec.read_policy == avocet::ReadPolicy::Pinned
                  ? "resident"
                  : AVOCET_TEST_BACKEND_ID}});
        const int64_t values[] = {2, -3, 2, 8};
        const uint64_t offsets[] = {0, 1, 1, 2, 3, 3, 4};
        builder.AddDocuments({values, offsets}, nullptr);
        return std::move(builder).Finish(nullptr);
    }
};
TEST_P(InvertedAvocetArtifactTest, RegistrySelectsBackendByString) {
    Config params{
        {FIELD_ID, 7},
        {SCALAR_INDEX_ENGINE_VERSION, 6},
        {"avocet_backend",
         GetParam() == avocet::ReadPolicy::Pinned ? "resident"
                                                  : AVOCET_TEST_BACKEND_ID},
        {"private.option", "retained"}};
    auto& registry = BuilderRegistry<ScalarBuildInput<int64_t>>::Instance();
    auto builder = registry.Create(families::kInverted, params);
    auto artifact = std::move(*builder).Build({});
    Packed packed(Pack(*artifact));
    EXPECT_EQ(
        avocet::InspectInvertedIndex(packed.Source(), nullptr).read_policy,
        GetParam());

    params[AVOCET_BUILD_MODE] = GetParam() == avocet::ReadPolicy::Pinned
                                    ? AVOCET_TEST_BACKEND_ID
                                    : "resident";
    builder = registry.Create(families::kInverted, params);
    ExpectCode([&] { (void)std::move(*builder).Build({}); }, InvalidParameter);
    params.erase(AVOCET_BUILD_MODE);
    params["avocet_backend"] = "missing-backend";
    builder = registry.Create(families::kInverted, params);
    ExpectCode([&] { (void)std::move(*builder).Build({}); }, Unsupported);
}

TEST_P(InvertedAvocetArtifactTest, NumericRoundTripKeepsMetadataAndNullDomain) {
    auto artifact = NativeArtifact(Numeric(), {1});
    Packed packed(Pack(*artifact));
    artifact.reset();
    EXPECT_EQ(packed.metadata["inverted_engine"], "avocet");
    EXPECT_EQ(packed.metadata[SCALAR_INDEX_ENGINE_VERSION], 6);
    EXPECT_EQ(packed.metadata[HAS_NULL], true);
    EXPECT_EQ(packed.metadata[FILE_NAMES],
              nlohmann::json({"avocet.postings",
                              "avocet.dictionary",
                              "avocet.index_directory"}));
    auto null_bytes = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(null_bytes.size(), sizeof(size_t));
    std::vector<size_t> nulls(1);
    std::memcpy(nulls.data(), null_bytes.data(), null_bytes.size());
    EXPECT_EQ(nulls[0], 1);
    auto source = packed.Source();
    EXPECT_EQ(source.dictionary.length, 0);
    EXPECT_GE(source.index_directory.offset, source.dictionary.offset);
    EXPECT_GE(source.dictionary.offset,
              source.postings.offset + source.postings.length);
    auto engine =
        avocet::OpenInvertedIndex<int64_t>(std::move(source), {}, nullptr);
    auto storage = std::make_shared<InvertedIndexStorage<int64_t>>(
        nullptr,
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(std::move(nulls)),
        CppDataType<int64_t>(),
        false,
        false,
        0,
        0);
    auto index = std::make_shared<InvertedIndex<int64_t>>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    index.reset();
    auto* predicate =
        dynamic_cast<IScalarPredicateReader<int64_t>*>(reader.get());
    auto* nullable = dynamic_cast<INullReader*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    ASSERT_NE(nullable, nullptr);
    const int64_t key = 2;
    auto in = predicate->In(1, &key), not_in = predicate->NotIn(1, &key);
    EXPECT_EQ(reader->Count(), 6);
    EXPECT_EQ(in.count(), 2);
    EXPECT_TRUE(in[0]);
    EXPECT_TRUE(in[3]);
    EXPECT_EQ(not_in.count(), 3);
    EXPECT_TRUE(not_in[2]);
    EXPECT_TRUE(not_in[4]);
    EXPECT_TRUE(not_in[5]);
    auto is_null = nullable->IsNull();
    EXPECT_EQ(is_null.count(), 1);
    EXPECT_TRUE(is_null[1]);
}
TEST_P(InvertedAvocetArtifactTest, ReopensComponentsThroughPackedFileStreams) {
    auto artifact = NativeArtifact(Numeric(), {1});
    auto file = storage::PackedIndexFile::Open(Pack(*artifact));
    auto source = OpenAvocetComponents(*file, 6);
    size_t null_row = 0;
    folly::coro::blockingWait(ReadAvocetSidecarAsync(
        *file, INDEX_NULL_OFFSET, &null_row, sizeof(null_row), {}));
    EXPECT_EQ(null_row, 1);
    file.reset();
    artifact.reset();
    auto engine = avocet::OpenInvertedIndex<int64_t>(std::move(source), {}, nullptr);
    std::array<uint64_t, 1> bits{};
    const int64_t key = 2;
    engine->CreateView(nullptr)->Execute(avocet::In<int64_t>{{&key, 1}}, {bits, 6});
    EXPECT_EQ(bits[0], 9);
}
TEST_P(InvertedAvocetArtifactTest, Utf8PositionsAndEmptyIndexesRoundTrip) {
    for (bool empty : {false, true})
        for (bool positions : {false, true}) {
            SCOPED_TRACE(::testing::Message() << empty << positions);
            avocet::InvertedIndexBuilder<avocet::Utf8> builder(
                {GetParam(), empty ? 0u : 2u, 1024, positions},
                {{"avocet_backend",
                  GetParam() == avocet::ReadPolicy::Pinned
                      ? "resident"
                      : AVOCET_TEST_BACKEND_ID}});
            if (!empty) {
                const std::string_view keys[] = {"a", "b", "b", "a"};
                const uint64_t offsets[] = {0, 2, 4};
                const uint32_t pos[] = {0, 1, 0, 1};
                avocet::DocumentBatch<avocet::Utf8> batch{keys, offsets};
                if (positions)
                    batch.positions = pos;
                builder.AddDocuments(batch, nullptr);
            }
            auto artifact = NativeArtifact(std::move(builder).Finish(nullptr));
            Packed packed(Pack(*artifact));
            EXPECT_EQ(packed.metadata[HAS_NULL], false);
            EXPECT_FALSE(packed.directory.HasEntry(INDEX_NULL_OFFSET));
            EXPECT_EQ(packed.directory.HasEntry("avocet.positions"), positions);
            EXPECT_EQ(packed.metadata[FILE_NAMES].size(), positions ? 4 : 3);
            EXPECT_EQ(packed.Source(positions).dictionary.length, 0);
            const auto directory = packed.Read("avocet.index_directory");
            ASSERT_GE(directory.size(), positions ? 60 : 52);
            EXPECT_EQ(directory[12],
                      GetParam() == avocet::ReadPolicy::Pinned ? 4 : 3);
            EXPECT_EQ(
                avocet::InspectInvertedIndex(packed.Source(positions), nullptr)
                    .read_policy,
                GetParam());
            auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
                packed.Source(positions), {}, nullptr);
            EXPECT_EQ(engine->Count(), empty ? 0 : 2);
            std::array<uint64_t, 1> bits{0};
            const std::string_view terms[] = {"a", "b"};
            const uint32_t offsets[] = {0, 1};
            if (positions)
                engine->CreateView(nullptr)->Execute(
                    avocet::Phrase{terms, offsets}, {bits, empty ? 0u : 2u});
            else
                engine->CreateView(nullptr)->Execute(
                    avocet::In<avocet::Utf8>{terms}, {bits, empty ? 0u : 2u});
            EXPECT_EQ(bits[0], empty ? 0 : positions ? 1 : 3);
        }
}
TEST_P(InvertedAvocetArtifactTest,
       SerializationCancellationAllowsFreshOutputRetry) {
    avocet::InvertedIndexBuilder<avocet::Utf8> builder(
        {GetParam(), 1, 4096, true},
        {{"avocet_backend",
          GetParam() == avocet::ReadPolicy::Pinned ? "resident"
                                                   : AVOCET_TEST_BACKEND_ID}});
    const std::string_view words[] = {"alpha", "beta"};
    const uint64_t offsets[] = {0, 2};
    const uint32_t positions[] = {0, 1};
    builder.AddDocuments({words, offsets, positions}, nullptr);
    auto result = std::move(builder).Finish(nullptr);
    folly::CancellationSource cancelled;
    OpContext context(cancelled.getToken());
    auto output = std::make_shared<Output>();
    storage::IndexEntryDirectStreamWriter writer(output, 31);
    output->cancel_on_write = &cancelled;
    ExpectCode([&] { WriteAvocetArtifact(result, {}, 6, writer, &context); },
               FollyCancel);
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
    ExpectCode([&] { writer.Finish(); }, UnexpectedError);
    auto retry_output = std::make_shared<Output>();
    storage::IndexEntryDirectStreamWriter retry(retry_output, 31);
    WriteAvocetArtifact(result, {}, 6, retry);
    retry.Finish();
    Packed packed(std::make_shared<Input>(std::move(retry_output->bytes)));
    EXPECT_EQ(avocet::OpenInvertedIndex<avocet::Utf8>(
                  packed.Source(true), {}, nullptr)
                  ->Count(),
              1);
}

TEST_P(InvertedAvocetArtifactTest, WriteFailureLeavesArtifactReusable) {
    auto artifact = NativeArtifact(Numeric());
    const auto expected = Pack(*artifact)->bytes;
    for (size_t fail_after : {size_t{9}, expected.size() / 2}) {
        auto output = std::make_shared<Output>();
        storage::IndexEntryDirectStreamWriter writer(output);
        output->fail_after = fail_after;
        ExpectCode(
            [&] {
                artifact->Serialize(writer);
                writer.Finish();
            },
            FileWriteFailed);
        EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
        ExpectCode([&] { writer.Finish(); }, UnexpectedError);
        EXPECT_EQ(Pack(*artifact)->bytes, expected);
    }
}
TEST_P(InvertedAvocetArtifactTest,
       ComponentCorruptionDoesNotBecomeEmptyResults) {
    for (size_t budget : {size_t{0}, size_t{4096}}) {
        auto artifact = NativeArtifact(Numeric(budget));
        Packed packed(Pack(*artifact));
        const auto source = packed.Source();
        const auto& corrupt =
            budget ? source.index_directory : source.dictionary;
        ASSERT_GT(corrupt.length, 0);
        packed.input->bytes[corrupt.offset] ^= 0x80;
        ExpectCode(
            [&] {
                auto engine =
                    avocet::OpenInvertedIndex<int64_t>(source, {}, nullptr);
                const int64_t key = 2;
                std::array<uint64_t, 1> bits{0};
                engine->CreateView(nullptr)->Execute(
                    avocet::In<int64_t>{{&key, 1}}, {bits, 6});
            },
            DataFormatBroken);
    }
}
TEST_P(InvertedAvocetArtifactTest, RejectsOldScalarVersion) {
    for (int64_t version : {0, 1, 5})
        ExpectCode([&] { NativeArtifact(Numeric(), {}, version); },
                   UnexpectedError);
}
TEST_P(InvertedAvocetArtifactTest, RejectsLegacySinkBeforeWriting) {
    auto artifact = NativeArtifact(Numeric());
    LegacySink sink;
    ExpectCode([&] { artifact->Serialize(sink); }, Unsupported);
    EXPECT_TRUE(sink.entries.empty());
    EXPECT_FALSE(sink.finished);
}
TEST(InvertedAvocetArtifactCompatibilityTest,
     ExistingDirectoryArtifactKeepsMetadata) {
    auto directory = CreateInvertedIndexDirectory({});
    {
        std::ofstream file(directory->Path() + "/old-index", std::ios::binary);
        file << "legacy tantivy data";
    }
    InvertedIndexArtifact artifact(directory, {2});
    Packed packed(Pack(artifact));
    EXPECT_FALSE(packed.metadata.contains("inverted_engine"));
    EXPECT_FALSE(packed.metadata.contains(SCALAR_INDEX_ENGINE_VERSION));
    EXPECT_EQ(packed.metadata[FILE_NAMES], nlohmann::json({"old-index"}));
    EXPECT_EQ(packed.metadata[HAS_NULL], true);
    auto bytes = packed.Read("old-index");
    EXPECT_EQ(std::string(bytes.begin(), bytes.end()), "legacy tantivy data");
    LegacySink sink;
    artifact.Serialize(sink);
    EXPECT_EQ(sink.entries.size(), 2);
    EXPECT_EQ(sink.entries.at("old-index"), bytes);
    EXPECT_EQ(sink.entries.at(INDEX_NULL_OFFSET),
              packed.Read(INDEX_NULL_OFFSET));
    EXPECT_FALSE(sink.finished);
}
template <typename T>
void
CheckRegistryBuild(avocet::ReadPolicy mode, T key, T other) {
    using Key = std::
        conditional_t<std::is_same_v<T, std::string_view>, avocet::Utf8, T>;
    auto root = CreateInvertedIndexDirectory({});
    auto parent = root->Path() + "/build";
    Config params{{FIELD_ID, 7},
                  {SCALAR_INDEX_ENGINE_VERSION, "6"},
                  {"avocet_build_mode",
                   mode == avocet::ReadPolicy::Pinned ? "resident"
                                                      : AVOCET_TEST_BACKEND_ID},
                  {"local_dir", parent}};
    auto builder = BuilderRegistry<ScalarBuildInput<T>>::Instance().Create(
        families::kInverted, params);
    ASSERT_NE(builder, nullptr);
    std::array<T, 6> values{key, other, other, key, other, key};
    if constexpr (std::is_same_v<T, std::string_view>)
        values[1] = std::string_view("\xff", 1);
    const bool valid[] = {true, false, true, true, false, true};
    const std::array<ScalarBuildBatch<T>, 3> batches{
        {{{}, {}},
         {{values.data(), 3}, ValidityView::FromExpanded(valid)},
         {{values.data() + 3, 3}, ValidityView::FromExpanded(valid + 3)}}};
    auto artifact = std::move(*builder).Build({batches});
    values.fill(other);
    Packed packed(Pack(*artifact));
    if constexpr (std::is_arithmetic_v<T> || std::is_same_v<T, std::string_view>) {
        EXPECT_TRUE(packed.Read("avocet.dictionary").empty());
        const auto directory = packed.Read("avocet.index_directory");
        ASSERT_GE(directory.size(), 53);
        EXPECT_EQ(directory[12], mode == avocet::ReadPolicy::Pinned ? 4 : 3);
        if constexpr (std::is_same_v<T, bool>)
            EXPECT_EQ(directory[52], 3);  // Both keys, without a key array.
        EXPECT_EQ(
            avocet::InspectInvertedIndex(packed.Source(), nullptr).read_policy,
            mode);
    }
    ASSERT_EQ(packed.metadata.value("inverted_engine", ""), "avocet");
    EXPECT_TRUE(std::filesystem::is_empty(parent));
    EXPECT_EQ(packed.metadata[SCALAR_INDEX_ENGINE_VERSION], 6);
    avocet::InvertedIndexBuilder<Key> reference(
        {mode, 6},
        {{"avocet_backend",
          mode == avocet::ReadPolicy::Pinned ? "resident"
                                             : AVOCET_TEST_BACKEND_ID}});
    const std::array<T, 4> keys{key, other, key, key};
    const uint64_t offsets[] = {0, 1, 1, 2, 3, 3, 4};
    reference.AddDocuments({keys, offsets}, nullptr);
    auto expected =
        NativeArtifact(std::move(reference).Finish(nullptr), {1, 4});
    EXPECT_EQ(packed.input->bytes, Pack(*expected)->bytes);
    auto engine = avocet::OpenInvertedIndex<Key>(packed.Source(), {}, nullptr);
    std::array<uint64_t, 1> bits{0};
    engine->CreateView(nullptr)->Execute(avocet::In<Key>{{&key, 1}}, {bits, 6});
    EXPECT_EQ(bits[0], uint64_t{41});
    ExpectCode([&] { std::move(*builder).Build({batches}); }, UnexpectedError);
}
TEST_P(InvertedAvocetArtifactTest, RegistryBuildsAllScalarKeyTypes) {
    CheckRegistryBuild<bool>(GetParam(), true, false);
    CheckRegistryBuild<int8_t>(GetParam(), 2, -3);
    CheckRegistryBuild<int16_t>(GetParam(), 2, -3);
    CheckRegistryBuild<int32_t>(GetParam(), 2, -3);
    CheckRegistryBuild<int64_t>(GetParam(), 2, -3);
    CheckRegistryBuild<float>(GetParam(), 2.25f, -3.5f);
    CheckRegistryBuild<double>(GetParam(), 2.25, -3.5);
    CheckRegistryBuild<std::string_view>(GetParam(), "猫", "dog");
}
TEST_P(InvertedAvocetArtifactTest,
       RegistryPreservesCoordinatesAcrossBuildChunks) {
    constexpr size_t count = 8203;
    std::vector<int64_t> values(count);
    auto valid = std::make_unique<bool[]>(count);
    std::vector<uint64_t> expected((count + 63) / 64);
    std::vector<size_t> nulls;
    for (size_t i = 0; i < count; ++i) {
        values[i] = i % 29;
        valid[i] = i % 13 != 0;
        if (!valid[i])
            nulls.push_back(i);
        if (valid[i] && values[i] == 7)
            expected[i / 64] |= uint64_t{1} << (i % 64);
    }
    Config params{
        {FIELD_ID, 1},
        {SCALAR_INDEX_ENGINE_VERSION, 6},
        {"avocet_build_mode",
         GetParam() == avocet::ReadPolicy::Pinned ? "resident"
                                                  : AVOCET_TEST_BACKEND_ID}};
    auto builder =
        BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
            families::kInverted, params);
    const ScalarBuildBatch<int64_t> batches[] = {
        {values, ValidityView::FromExpanded(valid.get())}};
    auto artifact = std::move(*builder).Build({batches});
    values.clear();
    valid.reset();
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value("inverted_engine", ""), "avocet");
    auto raw_nulls = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(raw_nulls.size(), nulls.size() * sizeof(size_t));
    EXPECT_EQ(std::memcmp(raw_nulls.data(), nulls.data(), raw_nulls.size()), 0);
    auto engine =
        avocet::OpenInvertedIndex<int64_t>(packed.Source(), {}, nullptr);
    std::vector<uint64_t> bits(expected.size());
    const int64_t key = 7;
    engine->CreateView(nullptr)->Execute(avocet::In<int64_t>{{&key, 1}},
                                         {bits, count});
    EXPECT_EQ(bits, expected);
}
TEST_P(InvertedAvocetArtifactTest, RegistryEmptyAndNestedInputs) {
    Config params{
        {FIELD_ID, 1},
        {SCALAR_INDEX_ENGINE_VERSION, 6},
        {"avocet_build_mode",
         GetParam() == avocet::ReadPolicy::Pinned ? "resident"
                                                  : AVOCET_TEST_BACKEND_ID}};
    auto& registry = BuilderRegistry<ScalarBuildInput<int64_t>>::Instance();
    auto empty = registry.Create(families::kInverted, params);
    auto artifact = std::move(*empty).Build({});
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value("inverted_engine", ""), "avocet");
    EXPECT_EQ(avocet::OpenInvertedIndex<int64_t>(packed.Source(), {}, nullptr)
                  ->Count(),
              0);
    params["field_type"] = static_cast<int>(DataType::ARRAY);
    params["array_element_type"] = static_cast<int>(DataType::INT64);
    params["nested"] = true;
    auto builder = registry.Create(families::kInverted, params);
    const int64_t keys[] = {2, 3};
    const bool valid[] = {true, true};
    const ScalarBuildBatch<int64_t> batches[] = {
        {{keys, 2}, ValidityView::FromExpanded(valid)}};
    artifact = std::move(*builder).Build({batches});
    Packed nested(Pack(*artifact));
    EXPECT_FALSE(nested.metadata[HAS_NULL].get<bool>());
    EXPECT_EQ(avocet::OpenInvertedIndex<int64_t>(nested.Source(), {}, nullptr)
                  ->Count(),
              2);
    const bool invalid[] = {true, false};
    const ScalarBuildBatch<int64_t> bad[] = {
        {{keys, 2}, ValidityView::FromExpanded(invalid)}};
    builder = registry.Create(families::kInverted, params);
    ExpectCode([&] { std::move(*builder).Build({bad}); }, UnexpectedError);

    Config defaults{{FIELD_ID, 1}, {SCALAR_INDEX_ENGINE_VERSION, 6}};
    builder = registry.Create(families::kInverted, defaults);
    const ScalarBuildBatch<int64_t> plain[] = {{{keys, 2}, {}}};
    artifact = std::move(*builder).Build({plain});
    avocet::InvertedIndexBuilder<int64_t> reference(
        {avocet::ReadPolicy::Pinned, 2}, {});
    const uint64_t offsets[] = {0, 1, 2};
    reference.AddDocuments({keys, offsets}, nullptr);
    auto expected = NativeArtifact(std::move(reference).Finish(nullptr));
    EXPECT_EQ(Pack(*artifact)->bytes, Pack(*expected)->bytes);

    const bool all_null[] = {false, false};
    const ScalarBuildBatch<int64_t> null_batch[] = {
        {{keys, 2}, ValidityView::FromExpanded(all_null)}};
    builder = registry.Create(families::kInverted, defaults);
    artifact = std::move(*builder).Build({null_batch});
    Packed null_index(Pack(*artifact));
    auto native =
        avocet::OpenInvertedIndex<int64_t>(null_index.Source(), {}, nullptr);
    EXPECT_EQ(native->Count(), 2);
    EXPECT_EQ(native->TermCount(), 0);
    EXPECT_EQ(null_index.Read(INDEX_NULL_OFFSET).size(), 2 * sizeof(size_t));
}
TEST(InvertedAvocetBuilderParamsTest, RejectsConflictingOrInvalidSettings) {
    auto& registry = BuilderRegistry<ScalarBuildInput<int64_t>>::Instance();
    const Config base{{FIELD_ID, 1}, {SCALAR_INDEX_ENGINE_VERSION, 6}};
    for (const auto& mode : {nlohmann::json(1), nlohmann::json(nullptr)}) {
        auto params = base;
        params["avocet_build_mode"] = mode;
        ExpectCode([&] { registry.Create(families::kInverted, params); },
                   InvalidParameter);
    }
    auto unknown = base;
    unknown["avocet_build_mode"] = "unknown";
    auto builder = registry.Create(families::kInverted, unknown);
    ExpectCode(
        [&] { (void)std::move(*builder).Build(ScalarBuildInput<int64_t>{}); },
        Unsupported);
    for (int version : {5, 7}) {
        auto params = base;
        params[TANTIVY_INDEX_VERSION] = version;
        ExpectCode([&] { registry.Create(families::kInverted, params); },
                   DataTypeInvalid);
    }
    auto old = base;
    old[SCALAR_INDEX_ENGINE_VERSION] = 5;
    old["avocet_build_mode"] = AVOCET_TEST_BACKEND_ID;
    ExpectCode([&] { registry.Create(families::kInverted, old); },
               DataTypeInvalid);

}
TEST(InvertedAvocetBuilderParamsTest, LegacyVersionsKeepTantivy) {
    for (int version = 0; version <= 5; ++version) {
        Config params{{FIELD_ID, 1}, {SCALAR_INDEX_ENGINE_VERSION, version}};
        auto builder =
            BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                families::kInverted, params);
        const int64_t key = 7;
        const ScalarBuildBatch<int64_t> batches[] = {{{&key, 1}, {}}};
        auto artifact = std::move(*builder).Build({batches});
        Packed packed(Pack(*artifact));
        EXPECT_FALSE(packed.metadata.contains("inverted_engine"));
        EXPECT_FALSE(packed.directory.HasEntry("avocet.index_directory"));
        EXPECT_FALSE(packed.metadata[FILE_NAMES].empty());
        ExpectCode([&] { std::move(*builder).Build({batches}); },
                   UnexpectedError);
    }
}

Config
ArrayParams(avocet::ReadPolicy mode, DataType type) {
    return {{FIELD_ID, 1},
            {SCALAR_INDEX_ENGINE_VERSION, 6},
            {"field_type", static_cast<int>(DataType::ARRAY)},
            {"array_element_type", static_cast<int>(type)},
            {AVOCET_BUILD_MODE,
             mode == avocet::ReadPolicy::Pinned ? "resident"
                                                : AVOCET_TEST_BACKEND_ID}};
}
template <typename T>
Array
ArrayValues(std::initializer_list<T> values) {
    ScalarFieldProto proto;
    for (const auto value : values) {
        if constexpr (std::is_same_v<T, bool>)
            proto.mutable_bool_data()->add_data(value);
        else if constexpr (std::is_same_v<T, std::string_view>)
            proto.mutable_string_data()->add_data(std::string(value));
        else if constexpr (std::is_same_v<T, float>)
            proto.mutable_float_data()->add_data(value);
        else if constexpr (std::is_same_v<T, double>)
            proto.mutable_double_data()->add_data(value);
        else if constexpr (std::is_same_v<T, int64_t>)
            proto.mutable_long_data()->add_data(value);
        else
            proto.mutable_int_data()->add_data(value);
    }
    return Array(proto);
}
template <typename T>
void
CheckArrayRegistryBuild(avocet::ReadPolicy mode,
                        T key,
                        T other,
                        DataType type = CppDataType<T>()) {
    using Key = std::
        conditional_t<std::is_same_v<T, std::string_view>, avocet::Utf8, T>;
    auto both = ArrayValues<T>({key, other, key});
    auto partial = ArrayValues<T>({other, key, other});
    auto one = ArrayValues<T>({key});
    const uint64_t partial_valid = 5, none_valid = 0;
    auto view = [&](Array& array, const uint64_t* valid = nullptr) {
        return ArrayView(const_cast<char*>(array.data()),
                         array.length(),
                         array.byte_size(),
                         type,
                         array.get_offsets_data(),
                         valid,
                         valid != nullptr,
                         valid != nullptr);
    };
    const std::array<ArrayView, 7> rows{
        view(both),
        ArrayView{},
        ArrayView(nullptr, 0, 0, type, nullptr),
        view(partial, &partial_valid),
        view(one, &none_valid),
        view(one),
        ArrayView(nullptr, 0, 0, type, nullptr)};
    const bool valid[] = {true, false, true, true, true, true, true};
    const ScalarBuildBatch<ArrayView> batches[] = {
        {{}, {}},
        {{rows.data(), 3}, ValidityView::FromExpanded(valid)},
        {{rows.data() + 3, 4}, ValidityView::FromExpanded(valid + 3)}};
    auto builder =
        BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance().Create(
            families::kInverted, ArrayParams(mode, type));
    auto artifact = std::move(*builder).Build({batches});
    both = Array{};
    partial = Array{};
    one = Array{};
    Packed packed(Pack(*artifact));
    if constexpr (std::is_arithmetic_v<T> || std::is_same_v<T, std::string_view>) {
        EXPECT_TRUE(packed.Read("avocet.dictionary").empty());
        const auto directory = packed.Read("avocet.index_directory");
        ASSERT_GE(directory.size(), 53);
        EXPECT_EQ(directory[12], mode == avocet::ReadPolicy::Pinned ? 4 : 3);
        if constexpr (std::is_same_v<T, bool>)
            EXPECT_EQ(directory[52], 3);  // Both keys, without a key array.
        EXPECT_EQ(
            avocet::InspectInvertedIndex(packed.Source(), nullptr).read_policy,
            mode);
    }
    ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
    const auto null_bytes = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(null_bytes.size(), sizeof(size_t));
    size_t null_row = 0;
    std::memcpy(&null_row, null_bytes.data(), sizeof(size_t));
    EXPECT_EQ(null_row, 1);
    auto engine = avocet::OpenInvertedIndex<Key>(packed.Source(), {}, nullptr);
    auto storage = std::make_shared<InvertedIndexStorage<T>>(
        nullptr,
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(std::vector<size_t>{1}),
        type,
        false,
        false,
        0,
        0);
    auto index = std::make_shared<InvertedIndex<T>>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    auto* predicate = dynamic_cast<IScalarPredicateReader<T>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    EXPECT_EQ(reader->Count(), rows.size());
    auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i)
        EXPECT_EQ(hits[i], i == 0 || i == 5) << i;
    auto others = predicate->In(1, &other);
    for (size_t i = 0; i < rows.size(); ++i)
        EXPECT_EQ(others[i], i == 0 || i == 3) << i;
    auto not_in = predicate->NotIn(1, &key);
    for (size_t i = 0; i < rows.size(); ++i)
        EXPECT_EQ(not_in[i], i != 0 && i != 1 && i != 5) << i;
    ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
}
TEST_P(InvertedAvocetArtifactTest, ArrayRegistryBuildsAllElementTypes) {
    CheckArrayRegistryBuild<bool>(GetParam(), true, false);
    CheckArrayRegistryBuild<int8_t>(GetParam(), -128, 127);
    CheckArrayRegistryBuild<int16_t>(GetParam(), -32768, 32767);
    CheckArrayRegistryBuild<int32_t>(GetParam(), -123456, 456789);
    CheckArrayRegistryBuild<int64_t>(GetParam(), INT64_MIN, INT64_MAX);
    CheckArrayRegistryBuild<float>(GetParam(), 2.25f, -3.5f);
    CheckArrayRegistryBuild<double>(GetParam(), 2.25, -3.5);
    CheckArrayRegistryBuild<std::string_view>(GetParam(), "猫", "");
    CheckArrayRegistryBuild<std::string_view>(
        GetParam(), "猫", "", DataType::STRING);
    CheckArrayRegistryBuild<std::string_view>(
        GetParam(), "猫", "", DataType::TEXT);
    CheckArrayRegistryBuild<int64_t>(
        GetParam(), INT64_MIN, INT64_MAX, DataType::TIMESTAMPTZ);
}
TEST_P(InvertedAvocetArtifactTest, ArrayRegistryEmptyAndInvalidInputs) {
    auto& registry = BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance();
    auto params = ArrayParams(GetParam(), DataType::INT8);
    for (bool all_null : {false, true}) {
        auto builder = registry.Create(families::kInverted, params);
        const ArrayView rows[] = {ArrayView{}, ArrayView{}};
        const bool valid[] = {false, false};
        const ScalarBuildBatch<ArrayView> batches[] = {
            {{rows, all_null ? 2u : 0u}, ValidityView::FromExpanded(valid)}};
        Packed packed(Pack(*std::move(*builder).Build({batches})));
        auto native =
            avocet::OpenInvertedIndex<int8_t>(packed.Source(), {}, nullptr);
        EXPECT_EQ(native->Count(), all_null ? 2 : 0);
        EXPECT_EQ(native->TermCount(), 0);
    }
    for (int32_t value : {-129, 128}) {
        ArrayView row(reinterpret_cast<char*>(&value),
                      1,
                      sizeof(value),
                      DataType::INT8,
                      nullptr);
        const ScalarBuildBatch<ArrayView> batches[] = {{{&row, 1}, {}}};
        auto builder = registry.Create(families::kInverted, params);
        ExpectCode([&] { std::move(*builder).Build({batches}); },
                   UnexpectedError);
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
    int64_t value = 2;
    ArrayView wrong(reinterpret_cast<char*>(&value),
                    1,
                    sizeof(value),
                    DataType::INT64,
                    nullptr);
    const ScalarBuildBatch<ArrayView> bad[] = {{{&wrong, 1}, {}}};
    auto builder = registry.Create(families::kInverted, params);
    ExpectCode([&] { std::move(*builder).Build({bad}); }, UnexpectedError);
}
TEST_P(InvertedAvocetArtifactTest, ArrayRegistryPreservesRowsAcrossChunks) {
    constexpr size_t count = 8203;
    std::vector<int32_t> long_row(5001, 7);
    int32_t other = -3;
    std::vector<ArrayView> rows;
    rows.reserve(count);
    auto valid = std::make_unique<bool[]>(count);
    std::vector<uint64_t> expected((count + 63) / 64);
    for (size_t i = 0; i < count; ++i) {
        valid[i] = i % 13 != 0;
        const bool hit = i % 29 == 0;
        rows.emplace_back(
            reinterpret_cast<char*>(hit ? long_row.data() : &other),
            hit ? long_row.size() : 1,
            hit ? long_row.size() * sizeof(int32_t) : sizeof(other),
            DataType::INT16,
            nullptr);
        if (valid[i] && hit)
            expected[i / 64] |= uint64_t{1} << (i % 64);
    }
    auto builder =
        BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance().Create(
            families::kInverted, ArrayParams(GetParam(), DataType::INT16));
    const ScalarBuildBatch<ArrayView> batches[] = {
        {rows, ValidityView::FromExpanded(valid.get())}};
    Packed packed(Pack(*std::move(*builder).Build({batches})));
    auto engine =
        avocet::OpenInvertedIndex<int16_t>(packed.Source(), {}, nullptr);
    std::vector<uint64_t> bits(expected.size());
    const int16_t key = 7;
    engine->CreateView(nullptr)->Execute(avocet::In<int16_t>{{&key, 1}},
                                         {bits, count});
    EXPECT_EQ(bits, expected);
}

TEST_P(InvertedAvocetArtifactTest, ArrayRegistryIgnoresInvalidNullPayloads) {
    auto& registry = BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance();
    int32_t value = 32768;
    const uint64_t none_valid = 0;
    ArrayView narrow(reinterpret_cast<char*>(&value),
                     1,
                     sizeof(value),
                     DataType::INT16,
                     nullptr,
                     &none_valid,
                     true,
                     true);
    auto strings = ArrayValues<std::string_view>({std::string_view("\xff", 1)});
    ArrayView text(const_cast<char*>(strings.data()),
                   1,
                   strings.byte_size(),
                   DataType::VARCHAR,
                   strings.get_offsets_data(),
                   &none_valid,
                   true,
                   true);
    for (auto& row : {narrow, text}) {
        const ScalarBuildBatch<ArrayView> batches[] = {{{&row, 1}, {}}};
        auto builder =
            registry.Create(families::kInverted,
                            ArrayParams(GetParam(), row.get_element_type()));
        Packed packed(Pack(*std::move(*builder).Build({batches})));
        EXPECT_FALSE(packed.metadata[HAS_NULL].get<bool>());
        if (row.get_element_type() == DataType::INT16) {
            auto engine = avocet::OpenInvertedIndex<int16_t>(
                packed.Source(), {}, nullptr);
            EXPECT_EQ(engine->Count(), 1);
            EXPECT_EQ(engine->TermCount(), 0);
        } else {
            auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
                packed.Source(), {}, nullptr);
            EXPECT_EQ(engine->Count(), 1);
            EXPECT_EQ(engine->TermCount(), 0);
        }
    }
}
TEST(InvertedAvocetBuilderParamsTest, LegacyArrayVersionsKeepTantivy) {
    auto array = ArrayValues<int32_t>({-3, 7, 7});
    const ArrayView rows[] = {
        ArrayView(const_cast<char*>(array.data()),
                  array.length(),
                  array.byte_size(),
                  DataType::INT16,
                  nullptr),
        ArrayView{},
        ArrayView(nullptr, 0, 0, DataType::INT16, nullptr)};
    const bool valid[] = {true, false, true};
    const ScalarBuildBatch<ArrayView> batches[] = {
        {rows, ValidityView::FromExpanded(valid)}};
    for (int version = 0; version <= 5; ++version) {
        auto params =
            ArrayParams(avocet::ReadPolicy::OnDemand, DataType::INT16);
        params.erase(AVOCET_BUILD_MODE);
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        auto builder =
            BuilderRegistry<ScalarBuildInput<ArrayView>>::Instance().Create(
                families::kInverted, params);
        Packed packed(Pack(*std::move(*builder).Build({batches})));
        EXPECT_FALSE(packed.metadata.contains(INVERTED_ENGINE));
        EXPECT_FALSE(packed.directory.HasEntry(AVOCET_INDEX_DIRECTORY));
        EXPECT_FALSE(packed.metadata[FILE_NAMES].empty());
        const auto nulls = packed.Read(INDEX_NULL_OFFSET);
        ASSERT_EQ(nulls.size(), sizeof(size_t));
        size_t null_row = 0;
        std::memcpy(&null_row, nulls.data(), sizeof(size_t));
        EXPECT_EQ(null_row, 1);
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
}

// Exercise the text builder with the same real packed writer and entry streams.
class TextAvocetBuilderTest : public InvertedAvocetArtifactTest {};

Config
NativeTextParams(avocet::ReadPolicy mode) {
    return {{"field_type", DataType::VARCHAR},
            {"nested", false},
            {"field_name", "text"},
            {SCALAR_INDEX_ENGINE_VERSION, 6},
            {AVOCET_BUILD_MODE,
             mode == avocet::ReadPolicy::Pinned ? "resident"
                                                : AVOCET_TEST_BACKEND_ID},
            {"analyzer_params", R"({"type":"standard","stop_words":["the"]})"}};
}

TEST_P(TextAvocetBuilderTest,
       RegistryBuildPersistsAnalysisPositionsAndNullRows) {
    auto params = NativeTextParams(GetParam());
    params["avocet_backend"] = params.at(AVOCET_BUILD_MODE);
    params.erase(AVOCET_BUILD_MODE);
    params["private.option"] = "preserved";
    auto builder =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Create(
            families::kText, params);
    std::vector<std::string> values{
        "QUICK the fox", "quick fox", "ignored", "", "quick quick", "猫咪"};
    std::vector<std::string_view> views;
    for (const auto& value : values) views.emplace_back(value);
    const bool valid[] = {true, true, false, true, true, true};
    const ScalarBuildBatch<std::string_view> batches[] = {
        {{}, {}},
        {{views.data(), 3}, ValidityView::FromExpanded(valid)},
        {{views.data() + 3, 3}, ValidityView::FromExpanded(valid + 3)}};
    auto artifact = std::move(*builder).Build({batches});
    values.clear();
    views.clear();
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
    EXPECT_EQ(packed.metadata.at(SCALAR_INDEX_ENGINE_VERSION), 6);
    EXPECT_EQ(packed.metadata.at("text_analyzer").at("params"),
              params.at("analyzer_params"));
    EXPECT_EQ(packed.metadata.at("text_analyzer").at("name"),
              "milvus_tokenizer");
    EXPECT_EQ(packed.metadata.at("text_analyzer").at("extra_info"), "");
    EXPECT_EQ(packed.metadata.at(HAS_NULL), true);
    EXPECT_EQ(packed.directory.Entries().size(), 6);
    auto null_bytes = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(null_bytes.size(), sizeof(size_t));
    size_t null_row = 0;
    std::memcpy(&null_row, null_bytes.data(), sizeof(size_t));
    EXPECT_EQ(null_row, 2);
    auto source = packed.Source(true);
    EXPECT_EQ(source.dictionary.length, 0);
    const auto directory = packed.Read("avocet.index_directory");
    ASSERT_GE(directory.size(), 60);
    EXPECT_EQ(directory[12], GetParam() == avocet::ReadPolicy::Pinned ? 4 : 3);
    EXPECT_EQ(avocet::InspectInvertedIndex(source, nullptr).read_policy,
              GetParam());
    auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(source, {}, nullptr);
    EXPECT_EQ(engine->Count(), 6);
    auto view = engine->CreateView(nullptr);
    const std::string_view terms[] = {"quick", "fox"};
    const uint32_t adjacent[] = {0, 1}, gap[] = {0, 2};
    std::array<uint64_t, 1> bits{};
    view->Execute(avocet::Match{terms, 2}, {bits, 6});
    EXPECT_EQ(bits[0], 3);
    bits.fill(0);
    view->Execute(avocet::Phrase{terms, adjacent, 0}, {bits, 6});
    EXPECT_EQ(bits[0], 2);
    bits.fill(0);
    view->Execute(avocet::Phrase{terms, gap, 0}, {bits, 6});
    EXPECT_EQ(bits[0], 1);
    ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    LegacySink legacy;
    ExpectCode([&] { artifact->Serialize(legacy); }, Unsupported);
    EXPECT_TRUE(legacy.entries.empty());
    auto failing = std::make_shared<Output>();
    failing->fail_after = 20;
    storage::IndexEntryDirectStreamWriter writer(failing, 31);
    ExpectCode([&] { artifact->Serialize(writer); }, FileWriteFailed);
    EXPECT_FALSE(failing->closed);
    Packed retry(Pack(*artifact));
    EXPECT_EQ(retry.metadata, packed.metadata);
    for (const auto& entry : packed.directory.Entries())
        EXPECT_EQ(retry.Read(entry.name), packed.Read(entry.name));
}

TEST_P(TextAvocetBuilderTest, EmptyAndAllNullKeepPositionComponent) {
    for (const size_t count : {0, 1, 65}) {
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kText, NativeTextParams(GetParam()));
        const std::vector<std::string_view> values(count,
                                                   std::string_view("\xff", 1));
        auto valid = std::make_unique<bool[]>(count);
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid.get())};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
        EXPECT_EQ(packed.metadata.at(HAS_NULL), count != 0);
        EXPECT_EQ(packed.directory.HasEntry(INDEX_NULL_OFFSET), count != 0);
        auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
            packed.Source(true), {}, nullptr);
        EXPECT_EQ(engine->Count(), count);
        EXPECT_EQ(engine->TermCount(), 0);
        auto* text = dynamic_cast<TextIndexArtifact*>(artifact.get());
        ASSERT_NE(text, nullptr);
        auto storage = std::move(*text).IntoStorage();
        EXPECT_GT(storage->CellByteSize().memory_bytes, 0);
        EXPECT_EQ(storage->CellByteSize().file_bytes, 0);
        auto reader = std::make_shared<TextIndex>(std::move(storage))->CreateReader(nullptr);
        EXPECT_EQ(reader->Count(), count);
        EXPECT_EQ(dynamic_cast<INullReader&>(*reader).IsNull().count(), count);
        EXPECT_EQ(dynamic_cast<ITextMatchReader&>(*reader).MatchQuery("x", 1).count(), 0);
    }
}

TEST_P(TextAvocetBuilderTest,
       DirectConsumptionRetainsAnalyzedRowsAndChargesDictionary) {
    std::unique_ptr<TextIndexStorage> storage;
    size_t component_bytes = 0;
    {
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kText, NativeTextParams(GetParam()));
        std::vector<std::string> values{"QUICK the fox", "quick fox", "ignored", ""};
        for (size_t i = 0; i < 256; ++i) {
            values.push_back("token" + std::to_string(i) + std::string(96, 'x'));
        }
        std::vector<std::string_view> views;
        views.reserve(values.size());
        for (const auto& value : values) views.emplace_back(value);
        auto valid = std::make_unique<bool[]>(values.size());
        std::fill_n(valid.get(), values.size(), true);
        valid[2] = false;
        const ScalarBuildBatch<std::string_view> batch{
            views, ValidityView::FromExpanded(valid.get())};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        const auto source = packed.Source(true);
        component_bytes = source.index_directory.length + source.dictionary.length +
                          source.postings.length + source.positions->length;
        auto* text = dynamic_cast<TextIndexArtifact*>(artifact.get());
        ASSERT_NE(text, nullptr);
        storage = std::move(*text).IntoStorage();
        ExpectCode([&] { std::move(*text).IntoStorage(); }, UnexpectedError);
    }
    ASSERT_NE(storage, nullptr);
    ASSERT_EQ(std::get<TextIndexStorage::Native>(storage->engine_).engine->TermCount(), 258);
    EXPECT_GT(component_bytes, 4096);
    EXPECT_GE(storage->CellByteSize().memory_bytes,
              component_bytes + sizeof(TextIndexStorage));
    EXPECT_EQ(storage->CellByteSize().file_bytes, 0);
    auto reader = std::make_shared<TextIndex>(std::move(storage))->CreateReader(nullptr);
    EXPECT_EQ(reader->Count(), 260);
    auto& query = dynamic_cast<ITextMatchReader&>(*reader);
    const auto matches = query.MatchQuery("QUICK fox", 2);
    EXPECT_EQ(matches.count(), 2);
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[1]);
    const auto phrase = query.PhraseMatchQuery("quick fox", 0);
    EXPECT_EQ(phrase.count(), 1);
    EXPECT_TRUE(phrase[1]);
    const auto fuzzy = query.FuzzyMatchQuery("quik", 1);
    EXPECT_EQ(fuzzy.count(), 2);
    auto& nulls = dynamic_cast<INullReader&>(*reader);
    EXPECT_EQ(nulls.IsNull().count(), 1);
    EXPECT_TRUE(nulls.IsNull()[2]);
}

TEST_P(TextAvocetBuilderTest, RejectsConflictingBuildParameters) {
    auto& registry =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance();
    for (const auto& override : {Config{{SCALAR_INDEX_ENGINE_VERSION, 5}},
                                 Config{{TANTIVY_INDEX_VERSION, 7}}}) {
        auto params = NativeTextParams(GetParam());
        params.update(override);
        ExpectCode([&] { registry.Create(families::kText, params); },
                   DataTypeInvalid);
    }
    auto malformed = NativeTextParams(GetParam());
    malformed[AVOCET_BUILD_MODE] = 1;
    ExpectCode([&] { registry.Create(families::kText, malformed); },
               InvalidParameter);
    malformed[AVOCET_BUILD_MODE] = "auto";
    auto unknown = registry.Create(families::kText, malformed);
    ExpectCode([&] { (void)std::move(*unknown).Build({}); }, Unsupported);
}

TEST_P(TextAvocetBuilderTest,
       StreamingBatchesAreBorrowedOnlyDuringConsumption) {
    auto directory = CreateInvertedIndexDirectory({});
    const auto parent = directory->Path() + "/build";
    TextIndexBuildParams params{
        .field_name = "text",
        .analyzer_params = R"({"type":"standard"})",
        .local_dir = parent,
        .scalar_version = 6,
        .avocet_options = {{"avocet_backend",
                            GetParam() == avocet::ReadPolicy::Pinned
                                ? "resident"
                                : AVOCET_TEST_BACKEND_ID}}};
    TextIndexBuilder builder(params);
    auto artifact = std::move(builder).Build(TextIndexBuildSource{
        3, [](const auto& consume) {
            std::string value = "FIRST word";
            std::string_view view = value;
            consume({{&view, 1}, {}});
            value = "second word";
            view = value;
            consume({{&view, 1}, {}});
            const bool invalid = false;
            consume({{&view, 1}, ValidityView::FromExpanded(&invalid)});
            value.assign(100, 'x');
        }});
    EXPECT_TRUE(std::filesystem::is_empty(parent));
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
    auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
        packed.Source(true), {}, nullptr);
    std::array<uint64_t, 1> bits{};
    const std::string_view first = "first", second = "second";
    auto view = engine->CreateView(nullptr);
    view->Execute(avocet::In<avocet::Utf8>{{&first, 1}}, {bits, 3});
    EXPECT_EQ(bits[0], 1);
    bits.fill(0);
    view->Execute(avocet::In<avocet::Utf8>{{&second, 1}}, {bits, 3});
    EXPECT_EQ(bits[0], 2);
}

TEST_P(TextAvocetBuilderTest, StreamingFailuresPreserveCodesAndConsumeBuilder) {
    const TextIndexBuildParams params{
        .field_name = "text",
        .scalar_version = 6,
        .avocet_options = {{"avocet_backend",
                            GetParam() == avocet::ReadPolicy::Pinned
                                ? "resident"
                                : AVOCET_TEST_BACKEND_ID}}};
    for (size_t declared : {0, 2}) {
        TextIndexBuilder builder(params);
        const TextIndexBuildSource source{declared, [](const auto& consume) {
                                              const std::string_view value =
                                                  "x";
                                              consume({{&value, 1}, {}});
                                          }};
        ExpectCode([&] { std::move(builder).Build(source); }, UnexpectedError);
        ExpectCode([&] { std::move(builder).Build(source); }, UnexpectedError);
    }
    TextIndexBuilder builder(params);
    const TextIndexBuildSource failure{
        1, [](const auto&) {
            ThrowInfo(FileReadFailed, "injected text source failure");
        }};
    ExpectCode([&] { std::move(builder).Build(failure); }, FileReadFailed);
    ExpectCode([&] { std::move(builder).Build(failure); }, UnexpectedError);
    bool called = false;
    TextIndexBuilder oversized(params);
    ExpectCode(
        [&] {
            std::move(oversized).Build(TextIndexBuildSource{
                size_t{UINT32_MAX} + 1, [&](const auto&) { called = true; }});
        },
        DataTypeInvalid);
    EXPECT_FALSE(called);
}

TEST_P(TextAvocetBuilderTest,
       PersistedAnalyzerPreservesNulTermsAndStringTypes) {
    auto params = NativeTextParams(GetParam());
    params["analyzer_params"] = R"({"tokenizer":"whitespace","filter":[
        {"type":"synonym","expand":false,
         "synonyms":["left => a\u0000b","right => a\\\\0b"]}]})";
    params["analyzer_extra_info"] = "{}";
    for (auto type : {DataType::STRING, DataType::VARCHAR, DataType::TEXT}) {
        params["field_type"] = type;
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kText, params);
        const std::string_view values[] = {"left", "right", "left right"};
        const ScalarBuildBatch<std::string_view> batch{values, {}};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
        auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
            packed.Source(true), {}, nullptr);
        const auto& analyzer_meta = packed.metadata.at("text_analyzer");
        auto analyzer = std::make_shared<tantivy::Tokenizer>(
            analyzer_meta.at("params").get<std::string>(),
            analyzer_meta.at("extra_info").get<std::string>());
        auto storage = std::make_shared<TextIndexStorage>(
            nullptr,
            TextIndexStorage::Native{std::move(engine), std::move(analyzer)},
            std::make_shared<const std::vector<size_t>>(),
            3,
            type,
            false,
            0);
        auto reader = std::make_shared<TextIndex>(std::move(storage))
                          ->CreateReader(nullptr);
        EXPECT_EQ(reader->ValueType(), type);
        auto& query = dynamic_cast<ITextMatchReader&>(*reader);
        const auto left = query.MatchQuery("left", 1);
        const auto right = query.MatchQuery("right", 1);
        EXPECT_EQ(left.count(), 2);
        EXPECT_TRUE(left[0]);
        EXPECT_FALSE(left[1]);
        EXPECT_TRUE(left[2]);
        EXPECT_EQ(right.count(), 2);
        EXPECT_FALSE(right[0]);
        EXPECT_TRUE(right[1]);
        EXPECT_TRUE(right[2]);
    }
}

TEST_P(TextAvocetBuilderTest, LegacyVersionsKeepTantivyArtifacts) {
    auto directory = CreateInvertedIndexDirectory({});
    for (int version = 0; version <= 5; ++version) {
        auto params = NativeTextParams(GetParam());
        params.erase(AVOCET_BUILD_MODE);
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        params["local_dir"] = directory->Path();
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kText, params);
        const std::string_view values[] = {"hello", "ignored"};
        const bool valid[] = {true, false};
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid)};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        EXPECT_FALSE(packed.metadata.contains(INVERTED_ENGINE));
        EXPECT_FALSE(packed.metadata.contains("text_analyzer"));
        EXPECT_FALSE(packed.directory.HasEntry(AVOCET_INDEX_DIRECTORY));
        EXPECT_FALSE(packed.metadata.at(FILE_NAMES).empty());
        EXPECT_EQ(packed.Read(INDEX_NULL_OFFSET).size(), sizeof(size_t));
        auto* text = dynamic_cast<TextIndexArtifact*>(artifact.get());
        ASSERT_NE(text, nullptr);
        auto storage = std::move(*text).IntoStorage();
        EXPECT_EQ(storage->count_, 2);
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
}

class NgramAvocetBuilderTest : public InvertedAvocetArtifactTest {};

Config
NativeNgramParams(avocet::ReadPolicy mode) {
    return {{FIELD_ID, 101},
            {"field_type", DataType::VARCHAR},
            {MIN_GRAM, 2},
            {MAX_GRAM, 3},
            {SCALAR_INDEX_ENGINE_VERSION, 6},
            {AVOCET_BUILD_MODE,
             mode == avocet::ReadPolicy::Pinned ? "resident"
                                                : AVOCET_TEST_BACKEND_ID}};
}

TEST_P(NgramAvocetBuilderTest, PersistsGramBoundsNulUnicodeAndNullRows) {
    auto directory = CreateInvertedIndexDirectory({});
    const auto parent = directory->Path() + "/build";
    auto params = NativeNgramParams(GetParam());
    params["avocet_backend"] = params.at(AVOCET_BUILD_MODE);
    params.erase(AVOCET_BUILD_MODE);
    params["private.option"] = "preserved";
    params["local_dir"] = parent;
    auto builder =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Create(
            families::kNgram, params);
    std::vector<std::string> values{
        std::string("ab\0cd", 5), "猫咪😀", "ignored", "", "ABCabc"};
    std::vector<std::string_view> views;
    for (const auto& value : values) views.emplace_back(value);
    const bool valid[] = {true, true, false, true, true};
    const ScalarBuildBatch<std::string_view> batches[] = {
        {{}, {}},
        {{views.data(), 2}, ValidityView::FromExpanded(valid)},
        {{views.data() + 2, 3}, ValidityView::FromExpanded(valid + 2)}};
    auto artifact = std::move(*builder).Build({batches});
    values.clear();
    views.clear();
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
    EXPECT_TRUE(std::filesystem::is_empty(parent));
    EXPECT_EQ(packed.metadata.at(MIN_GRAM), 2);
    EXPECT_EQ(packed.metadata.at(MAX_GRAM), 3);
    EXPECT_EQ(packed.metadata.at("ngram_avg_row_size"), 5);
    EXPECT_EQ(packed.metadata.at(SCALAR_INDEX_ENGINE_VERSION), 6);
    EXPECT_FALSE(packed.directory.HasEntry(AVOCET_POSITIONS));
    EXPECT_FALSE(packed.directory.HasEntry("ngram_avg_row_size"));
    const auto null_bytes = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(null_bytes.size(), sizeof(size_t));
    size_t null_row;
    std::memcpy(&null_row, null_bytes.data(), sizeof(null_row));
    EXPECT_EQ(null_row, 2);
    EXPECT_EQ(
        avocet::InspectInvertedIndex(packed.Source(), nullptr).read_policy,
        GetParam());
    auto engine =
        avocet::OpenInvertedIndex<avocet::Utf8>(packed.Source(), {}, nullptr);
    EXPECT_EQ(engine->Count(), 5);
    auto view = engine->CreateView(nullptr);
    std::array<uint64_t, 1> bits{};
    for (const auto& [term, expected] :
         std::vector<std::pair<std::string, uint64_t>>{
             {std::string("b\0c", 3), 1}, {"咪😀", 2}, {"AB", 16}, {"ab", 17}}) {
        const std::string_view key = term;
        view->Execute(avocet::In<avocet::Utf8>{{&key, 1}}, {bits, 5});
        EXPECT_EQ(bits[0], expected);
    }
    LegacySink legacy;
    ExpectCode([&] { artifact->Serialize(legacy); }, Unsupported);
    EXPECT_TRUE(legacy.entries.empty());
    auto failing = std::make_shared<Output>();
    failing->fail_after = 20;
    storage::IndexEntryDirectStreamWriter writer(failing, 31);
    ExpectCode([&] { artifact->Serialize(writer); }, FileWriteFailed);
    EXPECT_FALSE(failing->closed);
    Packed retry(Pack(*artifact));
    EXPECT_EQ(retry.metadata, packed.metadata);
    for (const auto& entry : packed.directory.Entries())
        EXPECT_EQ(retry.Read(entry.name), packed.Read(entry.name));
}

TEST_P(NgramAvocetBuilderTest,
       JsonProjectionKeepsFieldNullSeparateFromNoValue) {
    auto params = NativeNgramParams(GetParam());
    params["field_type"] = DataType::JSON;
    params[JSON_PATH] = "/a";
    params[JSON_CAST_TYPE] = "VARCHAR";
    auto builder =
        BuilderRegistry<ScalarBuildInput<JsonProjectedString>>::Instance()
            .Create(families::kNgram, params);
    using State = JsonProjectedStringState;
    const JsonProjectedString values[] = {
        {std::string_view("\xff", 1), State::FieldNull},
        {std::string_view("\xff", 1), State::NoValue},
        {"", State::Value},
        {"ab猫", State::Value}};
    const ScalarBuildBatch<JsonProjectedString> batch{values, {}};
    auto artifact = std::move(*builder).Build({{&batch, 1}});
    Packed packed(Pack(*artifact));
    ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
    EXPECT_EQ(packed.metadata.at("ngram_avg_row_size"), 2);
    EXPECT_FALSE(packed.directory.HasEntry(INDEX_NON_EXIST_OFFSET_FILE_NAME));
    const auto null_bytes = packed.Read(INDEX_NULL_OFFSET);
    ASSERT_EQ(null_bytes.size(), sizeof(size_t));
    size_t null_row;
    std::memcpy(&null_row, null_bytes.data(), sizeof(null_row));
    EXPECT_EQ(null_row, 0);
    auto engine =
        avocet::OpenInvertedIndex<avocet::Utf8>(packed.Source(), {}, nullptr);
    auto index = std::make_shared<NgramIndex>(
        nullptr,
        engine,
        std::make_shared<const std::vector<size_t>>(std::vector<size_t>{0}),
        DataType::VARCHAR,
        2,
        3,
        2,
        false,
        0);
    auto reader = index->CreateReader(nullptr);
    EXPECT_EQ(reader->Count(), 4);
    TargetBitmap candidates(4, true);
    dynamic_cast<INgramReader&>(*reader).Candidates(
        "ab猫", PatternOp::InnerMatch, candidates);
    EXPECT_EQ(candidates.count(), 1);
    EXPECT_TRUE(candidates[3]);
    const auto nulls = dynamic_cast<INullReader&>(*reader).IsNull();
    EXPECT_EQ(nulls.count(), 1);
    EXPECT_TRUE(nulls[0]);
    EXPECT_FALSE(nulls[1]);
}

TEST_P(NgramAvocetBuilderTest, RejectsConflictingNativeParameters) {
    auto& registry =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance();
    for (const auto& override : {Config{{SCALAR_INDEX_ENGINE_VERSION, 5}},
                                 Config{{TANTIVY_INDEX_VERSION, 7}}}) {
        auto params = NativeNgramParams(GetParam());
        params.update(override);
        ExpectCode([&] { registry.Create(families::kNgram, params); },
                   DataTypeInvalid);
    }
    auto malformed = NativeNgramParams(GetParam());
    malformed[AVOCET_BUILD_MODE] = 1;
    ExpectCode([&] { registry.Create(families::kNgram, malformed); },
               InvalidParameter);
    malformed[AVOCET_BUILD_MODE] = "auto";
    auto unknown = registry.Create(families::kNgram, malformed);
    ExpectCode([&] { (void)std::move(*unknown).Build({}); }, Unsupported);

    auto defaults = NativeNgramParams(GetParam());
    defaults.erase(AVOCET_BUILD_MODE);
    auto builder = registry.Create(families::kNgram, defaults);
    auto artifact = std::move(*builder).Build({});
    Packed packed(Pack(*artifact));
    EXPECT_EQ(
        avocet::InspectInvertedIndex(packed.Source(), nullptr).read_policy,
        avocet::ReadPolicy::Pinned);
}

TEST_P(NgramAvocetBuilderTest, RejectsInvalidJsonStateAndSeparateValidity) {
    auto params = NativeNgramParams(GetParam());
    params["field_type"] = DataType::JSON;
    params[JSON_PATH] = "/a";
    params[JSON_CAST_TYPE] = "VARCHAR";
    for (const bool separate_validity : {false, true}) {
        auto builder =
            BuilderRegistry<ScalarBuildInput<JsonProjectedString>>::Instance()
                .Create(families::kNgram, params);
        const JsonProjectedString value{
            "abc",
            separate_validity ? JsonProjectedStringState::Value
                              : static_cast<JsonProjectedStringState>(99)};
        const bool valid = true;
        const ScalarBuildBatch<JsonProjectedString> batch{
            {&value, 1},
            separate_validity ? ValidityView::FromExpanded(&valid)
                              : ValidityView{}};
        ExpectCode(
            [&] {
                std::move(*builder).Build({{&batch, 1}});
            },
            UnexpectedError);
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
}

TEST_P(NgramAvocetBuilderTest, EmptyAndAllNullPreserveDocumentDomain) {
    for (const size_t count : {0, 1, 65}) {
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kNgram, NativeNgramParams(GetParam()));
        const std::vector<std::string_view> values(count,
                                                   std::string_view("\xff", 1));
        const auto valid = std::make_unique<bool[]>(count);
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid.get())};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        ASSERT_EQ(packed.metadata.value(INVERTED_ENGINE, ""), AVOCET_ENGINE);
        EXPECT_EQ(packed.metadata.at(HAS_NULL), count != 0);
        EXPECT_EQ(packed.metadata.at("ngram_avg_row_size"), 0);
        auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
            packed.Source(), {}, nullptr);
        EXPECT_EQ(engine->Count(), count);
        EXPECT_EQ(engine->TermCount(), 0);
    }
}

TEST_P(NgramAvocetBuilderTest, BuilderIsConsumedAfterSuccessOrInvalidInput) {
    for (const bool invalid : {false, true}) {
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kNgram, NativeNgramParams(GetParam()));
        const std::string_view value =
            invalid ? std::string_view("\xff", 1) : "abc";
        const ScalarBuildBatch<std::string_view> batch{{&value, 1}, {}};
        if (invalid) {
            ExpectCode(
                [&] {
                    std::move(*builder).Build({{&batch, 1}});
                },
                UnexpectedError);
        } else {
            ASSERT_NE(std::move(*builder).Build({{&batch, 1}}), nullptr);
        }
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
}

TEST_P(NgramAvocetBuilderTest, LegacyVersionsKeepTantivyArtifacts) {
    for (int version = 0; version < AVOCET_MINIMUM_SCALAR_INDEX_VERSION;
         ++version) {
        auto params = NativeNgramParams(GetParam());
        params.erase(AVOCET_BUILD_MODE);
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        params[TANTIVY_INDEX_VERSION] = 5;
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kNgram, params);
        const std::string_view values[] = {"abc", "ignored"};
        const bool valid[] = {true, false};
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid)};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        Packed packed(Pack(*artifact));
        EXPECT_FALSE(packed.metadata.contains(INVERTED_ENGINE));
        EXPECT_TRUE(packed.directory.HasEntry("ngram_avg_row_size"));
        EXPECT_EQ(packed.Read(INDEX_NULL_OFFSET).size(), sizeof(size_t));
        ExpectCode([&] { std::move(*builder).Build({}); }, UnexpectedError);
    }
}

TEST(AvocetHostBuildConfigurationTest,
     PublishesOnlyConfiguredPoolAndAllowsResize) {
    const auto previous_size =
        knowhere::ThreadPool::GetGlobalBuildThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        config::KnowhereInitBuildThreadPool(std::max<size_t>(1, previous_size));
    });
    const bool unconfigured = !config::GetKnowhereBuildExecutor();
    RecordProperty("started_unconfigured", unconfigured ? "true" : "false");
    if (unconfigured) {
        config::KnowhereInitBuildThreadPool(0);
        EXPECT_FALSE(config::GetKnowhereBuildExecutor());
        const auto spec = MakeAvocetBuildSpec(100);
        EXPECT_FALSE(spec.build_executor);
        EXPECT_EQ(spec.build_concurrency, 1);
        EXPECT_EQ(knowhere::ThreadPool::GetGlobalBuildThreadPoolSize(),
                  previous_size);
    }
    config::KnowhereInitBuildThreadPool(1);
    EXPECT_FALSE(MakeAvocetBuildSpec(100).build_executor);
    auto executor = config::GetKnowhereBuildExecutor();
    ASSERT_NE(executor, nullptr);
    for (const uint32_t size : {4, 8, 2}) {
        config::KnowhereInitBuildThreadPool(size);
        const auto spec = MakeAvocetBuildSpec(100);
        EXPECT_NE(spec.build_executor, nullptr);
        EXPECT_EQ(config::GetKnowhereBuildExecutor().get(), executor.get());
        EXPECT_EQ(spec.build_concurrency, std::min<size_t>(4, size));
        EXPECT_EQ(spec.read_policy, avocet::ReadPolicy::Pinned);
        EXPECT_EQ(spec.document_count, 100);
    }
    config::KnowhereInitBuildThreadPool(4);
    std::latch active(4), release(1);
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    std::array<std::promise<bool>, 4> completed;
    for (auto& done : completed) {
        executor->add([&done, &active, &release] {
            active.count_down();
            release.wait();
            done.set_value(bool(config::GetKnowhereBuildExecutor()));
        });
    }
    active.wait();
    auto resize = std::async(std::launch::async,
                             [] { config::KnowhereInitBuildThreadPool(1); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (executor->numThreads() != 1 &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const bool resizing = executor->numThreads() == 1;
    unblock.dismiss();
    release.count_down();
    for (auto& done : completed) EXPECT_TRUE(done.get_future().get());
    resize.get();
    EXPECT_TRUE(resizing);
    EXPECT_EQ(config::GetKnowhereBuildExecutor().get(), executor.get());
}

TEST(AvocetHostBuildConfigurationTest, SharesAndReleasesHelperBudget) {
    const auto previous_size =
        knowhere::ThreadPool::GetGlobalBuildThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        config::KnowhereInitBuildThreadPool(std::max<size_t>(1, previous_size));
    });
    config::KnowhereInitBuildThreadPool(4);
    auto pool = config::GetKnowhereBuildExecutor();
    // Invalid input must also release its build's admission slot.
    NgramBuildParams params{.field_name = "ngram",
                            .min_gram = 2,
                            .max_gram = 3,
                            .scalar_version = 6,
                            .avocet_options = {{"avocet_backend", "resident"}}};
    const std::string_view invalid("\xff", 1);
    const ScalarBuildBatch<std::string_view> batch{{&invalid, 1}, {}};
    ExpectCode(
        [&] {
            NgramIndexBuilder<std::string_view>(params).Build({{&batch, 1}});
        },
        UnexpectedError);
    for (const size_t callers : {4, 3, 3}) {
        std::vector<avocet::BuildSpec> specs;
        specs.reserve(callers);
        for (size_t i = 0; i < callers; ++i)
            specs.push_back(MakeAvocetBuildSpec(100));
        std::latch entered(4), release(1);
        std::array<std::promise<void>, 4> blockers;
        auto unblock = folly::makeGuard([&] { release.count_down(); });
        for (auto& done : blockers)
            pool->add([&done, &entered, &release] {
                entered.count_down();
                release.wait();
                done.set_value();
            });
        entered.wait();
        std::array<std::promise<void>, 2> completed;
        std::array<std::future<void>, 2> results;
        for (size_t i = 0; i < completed.size(); ++i) {
            results[i] = completed[i].get_future();
            specs[i].build_executor->add(
                [&done = completed[i]] { done.set_value(); });
        }
        const auto queued = pool->getTaskQueueSize();
        const bool first_inline = results[0].wait_for(
                                      std::chrono::milliseconds(0)) ==
                                  std::future_status::ready;
        const bool second_inline = results[1].wait_for(
                                       std::chrono::milliseconds(0)) ==
                                   std::future_status::ready;
        // Only exercise the throwing inline path after observing inline dispatch.
        if (callers == 4 && second_inline)
            EXPECT_THROW(specs[0].build_executor->add(
                             [] { throw std::bad_alloc(); }),
                         std::bad_alloc);
        unblock.dismiss();
        release.count_down();
        for (auto& done : blockers) done.get_future().get();
        for (auto& result : results) result.get();
        EXPECT_EQ(queued, callers == 4 ? 0 : 1);
        EXPECT_EQ(first_inline, callers == 4);
        EXPECT_TRUE(second_inline);
    }
}

class AvocetHostBuildPoolTest
    : public testing::TestWithParam<std::tuple<avocet::ReadPolicy, int>> {};

TEST_P(AvocetHostBuildPoolTest, UsesSharedPoolAndMatchesSerial) {
    const auto [mode, family] = GetParam();
    const auto previous_size =
        knowhere::ThreadPool::GetGlobalBuildThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        config::KnowhereInitBuildThreadPool(std::max<size_t>(1, previous_size));
    });
    std::vector<std::string> values;
    values.reserve(40000);
    for (size_t i = 0; i < 40000; ++i) {
        std::string key(1, 'a' + i % 26);
        key += std::to_string(i % 997);
        values.push_back(std::move(key));
    }
    std::vector<std::string_view> views;
    views.reserve(values.size());
    for (const auto& value : values) views.emplace_back(value);
    const ScalarBuildBatch<std::string_view> batch{views, {}};
    auto array = ArrayValues<std::string_view>({"alpha", "beta", "zeta"});
    const ArrayView view(const_cast<char*>(array.data()),
                         array.length(),
                         array.byte_size(),
                         DataType::VARCHAR,
                         array.get_offsets_data());
    const std::vector<ArrayView> arrays(12000, view);
    const ScalarBuildBatch<ArrayView> array_batch{arrays, {}};
    const auto build = [&]() -> storage::ArtifactPtr {
        if (family < 2) {
            InvertedBuildParams params{
                .field_name = "string",
                .field_type = family == 1 ? DataType::ARRAY : DataType::VARCHAR,
                .value_type = DataType::VARCHAR,
                .scalar_version = 6,
                .avocet_options = {{"avocet_backend",
                                    mode == avocet::ReadPolicy::Pinned
                                        ? "resident"
                                        : AVOCET_TEST_BACKEND_ID}}};
            if (family == 1)
                return InvertedArrayIndexBuilder(params).Build(
                    {{&array_batch, 1}});
            return InvertedIndexBuilder<std::string_view>(params).Build(
                {{&batch, 1}});
        }
        if (family == 2) {
            TextIndexBuildParams params{
                .field_name = "text",
                .scalar_version = 6,
                .avocet_options = {{"avocet_backend",
                                    mode == avocet::ReadPolicy::Pinned
                                        ? "resident"
                                        : AVOCET_TEST_BACKEND_ID}}};
            return TextIndexBuilder(params).Build(
                ScalarBuildInput<std::string_view>{{&batch, 1}});
        }
        if (family == 3) {
            NgramBuildParams params{
                .field_name = "ngram",
                .min_gram = 2,
                .max_gram = 3,
                .scalar_version = 6,
                .avocet_options = {{"avocet_backend",
                                    mode == avocet::ReadPolicy::Pinned
                                        ? "resident"
                                        : AVOCET_TEST_BACKEND_ID}}};
            return NgramIndexBuilder<std::string_view>(params).Build(
                {{&batch, 1}});
        }
        ThrowInfo(UnexpectedError, "unknown build pool test family {}", family);
    };
    config::KnowhereInitBuildThreadPool(1);
    const auto serial = Pack(*build())->bytes;
    config::KnowhereInitBuildThreadPool(4);
    auto pool = knowhere::ThreadPool::GetGlobalBuildThreadPool();
    std::latch entered(4), release(1);
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    for (size_t i = 0; i < 4; ++i)
        pool->GetPool().add([&] {
            entered.count_down();
            release.wait();
        });
    entered.wait();
    auto parallel = std::async(std::launch::async, build);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (pool->GetPool().getTaskQueueSize() == 0 &&
           parallel.wait_for(std::chrono::milliseconds(0)) !=
               std::future_status::ready &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const bool queued = pool->GetPool().getTaskQueueSize() != 0;
    unblock.dismiss();
    release.count_down();
    const auto result = parallel.get();
    ASSERT_TRUE(queued) << "host Builder never submitted sorting work";
    EXPECT_EQ(Pack(*result)->bytes, serial);
    auto first = std::async(std::launch::async, build);
    auto second = std::async(std::launch::async, build);
    EXPECT_EQ(Pack(*first.get())->bytes, serial);
    EXPECT_EQ(Pack(*second.get())->bytes, serial);
    if (family == 0) {
        // All workers enter a Builder together: a nested submission would deadlock.
        std::latch start(4);
        std::array<std::promise<storage::ArtifactPtr>, 4> completed;
        for (auto& done : completed) {
            pool->GetPool().add([&done, &start, &build] {
                start.count_down();
                start.wait();
                try {
                    done.set_value(build());
                } catch (...) {
                    done.set_exception(std::current_exception());
                }
            });
        }
        for (auto& done : completed)
            EXPECT_EQ(Pack(*done.get_future().get())->bytes, serial);
    }
}

// Inspect only this fixture's private tree; unrelated background fds may change.
std::vector<int>
PayloadFiles(const std::string& parent) {
    std::vector<int> result;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
        std::error_code error;
        const auto target = std::filesystem::read_symlink(entry.path(), error);
        if (!error && target.string().starts_with(parent + "/"))
            result.push_back(std::stoi(entry.path().filename().string()));
    }
    return result;
}

class AvocetHostPayloadTest
    : public testing::TestWithParam<std::tuple<avocet::ReadPolicy, int>> {
 protected:
    storage::ArtifactPtr
    Build(const std::string& parent,
          milvus::OpContext* context = nullptr,
          size_t rows = 2048) {
        const auto [mode, family] = GetParam();
        InvertedBuildParams params{
            .field_name = "value",
            .field_type = DataType::VARCHAR,
            .value_type = DataType::VARCHAR,
            .local_dir = parent,
            .scalar_version = 6,
            .avocet_options = {{"avocet_backend",
                                mode == avocet::ReadPolicy::Pinned
                                    ? "resident"
                                    : AVOCET_TEST_BACKEND_ID}}};
        if (family == 5) {
            params.field_type = params.value_type = DataType::INT64;
            std::vector<int64_t> values(rows);
            for (size_t i = 0; i < rows; ++i) values[i] = i % 17;
            const ScalarBuildBatch<int64_t> batch{values, {}};
            return InvertedIndexBuilder<int64_t>(params).Build(
                {{&batch, 1}, context});
        }
        if (family == 1 || family == 6) {
            params.field_type = DataType::ARRAY;
            params.value_type = family == 1 ? DataType::VARCHAR : DataType::INT64;
            auto first = family == 1
                             ? ArrayValues<std::string_view>({"alpha", "one"})
                             : ArrayValues<int64_t>({1, 3});
            auto second = family == 1
                              ? ArrayValues<std::string_view>({"beta", "two"})
                              : ArrayValues<int64_t>({2, 4});
            std::vector<ArrayView> values;
            values.reserve(rows);
            for (size_t i = 0; i < rows; ++i) {
                auto& array = i % 2 ? first : second;
                values.emplace_back(const_cast<char*>(array.data()),
                                    array.length(), array.byte_size(),
                                    params.value_type, array.get_offsets_data());
            }
            const ScalarBuildBatch<ArrayView> batch{values, {}};
            return InvertedArrayIndexBuilder(params).Build(
                {{&batch, 1}, context});
        }
        if (family == 7) {
            const std::vector<JsonProjectedString> values(
                rows, {"alpha beta", JsonProjectedStringState::Value});
            const ScalarBuildBatch<JsonProjectedString> batch{values, {}};
            return NgramIndexBuilder<JsonProjectedString>(
                       {.field_name = "json_ngram",
                        .min_gram = 2,
                        .max_gram = 3,
                        .local_dir = parent,
                        .scalar_version = 6,
                        .avocet_options = {{"avocet_backend",
                                            mode == avocet::ReadPolicy::Pinned
                                                ? "resident"
                                                : AVOCET_TEST_BACKEND_ID}}})
                .Build({{&batch, 1}, context});
        }
        const std::string_view first = "alpha";
        const std::string_view second = "beta";
        std::vector<std::string_view> values(rows);
        for (size_t i = 0; i < rows; ++i) values[i] = i % 2 ? first : second;
        const ScalarBuildBatch<std::string_view> batch{values, {}};
        if (family == 0)
            return InvertedIndexBuilder<std::string_view>(params).Build(
                {{&batch, 1}, context});
        if (family == 2)
            return TextIndexBuilder(
                       {.field_name = "text",
                        .local_dir = parent,
                        .scalar_version = 6,
                        .avocet_options = {{"avocet_backend",
                                            mode == avocet::ReadPolicy::Pinned
                                                ? "resident"
                                                : AVOCET_TEST_BACKEND_ID}}})
                .Build(
                    ScalarBuildInput<std::string_view>{{&batch, 1}, context});
        if (family == 3)
            return NgramIndexBuilder<std::string_view>(
                       {.field_name = "ngram",
                        .min_gram = 2,
                        .max_gram = 3,
                        .local_dir = parent,
                        .scalar_version = 6,
                        .avocet_options = {{"avocet_backend",
                                            mode == avocet::ReadPolicy::Pinned
                                                ? "resident"
                                                : AVOCET_TEST_BACKEND_ID}}})
                .Build({{&batch, 1}, context});
        ThrowInfo(UnexpectedError, "unknown payload test family {}", family);
    }
};

TEST_P(AvocetHostPayloadTest, BuildContextCancelsAndPreservesOutput) {
    auto root = CreateInvertedIndexDirectory({});
    for (const bool files : {false, true}) {
        for (const size_t rows : {0, 2048}) {
            SCOPED_TRACE(testing::Message()
                         << "files=" << files << " rows=" << rows);
            const auto parent = files ? root->Path() : std::string{};
            folly::CancellationSource cancelled;
            milvus::OpContext cancelled_context(cancelled.getToken());
            cancelled.requestCancellation();
            ExpectCode([&] { Build(parent, &cancelled_context, rows); },
                       FollyCancel);
            EXPECT_TRUE(PayloadFiles(root->Path()).empty());
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));

            folly::CancellationSource active;
            milvus::OpContext context(active.getToken());
            const auto expected = Pack(*Build(parent, nullptr, rows))->bytes;
            EXPECT_EQ(Pack(*Build(parent, &context, rows))->bytes, expected);
            EXPECT_TRUE(PayloadFiles(root->Path()).empty());
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        }
    }
}

class AvocetHostBuildCancellationTest : public AvocetHostPayloadTest {};

TEST_P(AvocetHostBuildCancellationTest, CancelDuringFinishDrainsWorkers) {
    const auto previous_size =
        knowhere::ThreadPool::GetGlobalBuildThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        config::KnowhereInitBuildThreadPool(std::max<size_t>(1, previous_size));
    });
    config::KnowhereInitBuildThreadPool(4);
    auto pool = knowhere::ThreadPool::GetGlobalBuildThreadPool();
    auto root = CreateInvertedIndexDirectory({});
    for (const bool files : {false, true}) {
        SCOPED_TRACE(files);
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        std::latch entered(4), release(1), exited(4);
        auto unblock = folly::makeGuard([&] { release.count_down(); });
        for (size_t i = 0; i < 4; ++i) {
            pool->GetPool().add([&] {
                entered.count_down();
                release.wait();
                exited.count_down();
            });
        }
        entered.wait();
        auto pending = std::async(std::launch::async, [&] {
            return Build(files ? root->Path() : std::string{}, &context, 40000);
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (pool->GetPool().getTaskQueueSize() == 0 &&
               pending.wait_for(std::chrono::milliseconds(0)) !=
                   std::future_status::ready &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const bool queued = pool->GetPool().getTaskQueueSize() != 0;
        cancel.requestCancellation();
        if (queued)
            EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(20)),
                      std::future_status::timeout);
        unblock.dismiss();
        release.count_down();
        exited.wait();
        ExpectCode([&] { pending.get(); }, FollyCancel);
        EXPECT_TRUE(queued) << "Builder never submitted sorting work";
        EXPECT_TRUE(PayloadFiles(root->Path()).empty());
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    }
}

INSTANTIATE_TEST_SUITE_P(
    ModesAndFamilies,
    AvocetHostBuildCancellationTest,
    testing::Combine(
        ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()),
        testing::Values(0, 1, 2, 3, 7)));

TEST_P(AvocetHostPayloadTest, FilesOutliveBuilderAndDirectory) {
    auto root = CreateInvertedIndexDirectory({});
    const auto path = root->Path();
    const auto parent = path + "/build";
    const auto marker = path + "/keep";
    { std::ofstream output(marker); output << "keep"; }
    const auto expected = Pack(*Build({}))->bytes;
    auto artifact = Build(parent);
    const auto files = PayloadFiles(path);
    ASSERT_EQ(files.size(), std::get<1>(GetParam()) == 2 ? 2 : 1)
        << "host build did not create anonymous payload files";
    for (const auto fd : files) {
        struct stat status {};
        ASSERT_EQ(fstat(fd, &status), 0);
        EXPECT_EQ(status.st_nlink, 0);
        EXPECT_EQ(status.st_mode & 0777, 0600);
        EXPECT_NE(fcntl(fd, F_GETFD) & FD_CLOEXEC, 0);
    }
    EXPECT_TRUE(std::filesystem::is_empty(parent));
    ExpectCode([&] { Build(marker); }, FileCreateFailed);
    EXPECT_TRUE(std::filesystem::is_regular_file(marker));
    EXPECT_EQ(PayloadFiles(path).size(), files.size());
    root.reset();
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_EQ(Pack(*artifact)->bytes, expected);
    auto output = std::make_shared<Output>();
    output->fail_after = expected.size() / 2;
    storage::IndexEntryDirectStreamWriter writer(output);
    ExpectCode([&] { artifact->Serialize(writer); writer.Finish(); },
               FileWriteFailed);
    EXPECT_EQ(Pack(*artifact)->bytes, expected);
    artifact.reset();
    EXPECT_TRUE(PayloadFiles(path).empty());
}

TEST_P(AvocetHostPayloadTest, InvalidParentDoesNotCreateDirectories) {
    for (const bool nul : {false, true}) {
        auto root = CreateInvertedIndexDirectory({});
        const auto parent = nul
                                ? root->Path() + "/nul" + std::string("\0child", 6)
                                : std::filesystem::relative(
                                      root->Path() + "/relative").string();
        ExpectCode([&] { Build(parent); }, UnexpectedError);
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        EXPECT_TRUE(PayloadFiles(root->Path()).empty());
    }
}

TEST_P(AvocetHostPayloadTest, FileSizeFailureReleasesFilesAndDirectory) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    auto root = CreateInvertedIndexDirectory({});
    const auto parent = root->Path();
    ASSERT_EXIT(
        {
            rlimit limit;
            limit.rlim_cur = 1;
            limit.rlim_max = 1;
            int outcome = 1;
            if (signal(SIGXFSZ, SIG_IGN) != SIG_ERR &&
                setrlimit(RLIMIT_FSIZE, &limit) == 0) {
                try {
                    Build(parent);
                } catch (const SegcoreError& error) {
                    if (error.get_error_code() == InsufficientResource &&
                        PayloadFiles(parent).empty() &&
                        std::filesystem::is_empty(parent))
                        outcome = 0;
                }
            }
            root.reset();
            _exit(outcome);
        },
        testing::ExitedWithCode(0), "");
}

INSTANTIATE_TEST_SUITE_P(
    ModesAndFamilies,
    AvocetHostPayloadTest,
    testing::Combine(
        ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()),
        testing::Values(0, 1, 2, 3, 5, 6, 7)));

INSTANTIATE_TEST_SUITE_P(
    ModesAndFamilies,
    AvocetHostBuildPoolTest,
    testing::Combine(
        ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()),
        testing::Values(0, 1, 2, 3)));

INSTANTIATE_TEST_SUITE_P(
    Modes,
    NgramAvocetBuilderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()));

INSTANTIATE_TEST_SUITE_P(
    Modes,
    TextAvocetBuilderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()));

INSTANTIATE_TEST_SUITE_P(
    Modes,
    InvertedAvocetArtifactTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestReadPolicies()));
}  // namespace
}  // namespace milvus::index::test
