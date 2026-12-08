// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include <chrono>
#include <thread>
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"
#include "index/Families.h"
#include "index/IndexLoadInput.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/LoadResource.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/INgramReader.h"
#include "index/scalar/ngram/JsonProjectedString.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/scalar/json/JsonProjectedIndexArtifact.h"
#include "index/scalar/json/JsonPathIndexReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Util.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/test_utils/LoaderTestAccess.h"
#include "index/scalar/inverted/InvertedIndexLoader.h"
#include "index/scalar/inverted/InvertedIndexReader.h"
#include "index/scalar/text/TextIndexLoader.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/scalar/ngram/NgramIndexLoader.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/ManualExecutor.h"

namespace milvus::index::test {
namespace {
struct LoaderReadGate {
    folly::Executor* expected_executor;
    std::vector<std::pair<size_t, size_t>> ranges;
    size_t directory_reads = 0;
    size_t read_calls = 0;
    bool skip_inspection = true;
    bool waiting = false;
    bool fail = false;
    folly::Promise<folly::Unit> release;
};
class LoaderMemoryInput final : public MemoryInputStream {
 public:
    explicit LoaderMemoryInput(std::shared_ptr<MemoryOutputStream> output)
        : MemoryInputStream(output->GetData().data(), output->GetData().size()),
          output_(std::move(output)) {
    }
    size_t
    ReadAt(void* output, size_t offset, size_t bytes) override {
        if (async_prefix_offset && offset == *async_prefix_offset &&
            bytes <= 68)
            ThrowInfo(Unsupported, "L1 inspection requires asynchronous reads");
        if (read_gate && !read_gate->skip_inspection) {
            const auto [begin, length] = read_gate->ranges.front();
            if (offset >= begin && bytes <= length &&
                offset - begin <= length - bytes)
                ThrowInfo(Unsupported, "sidecar requires asynchronous reads");
        }
        return ReadData(output, offset, bytes);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* output, size_t offset, size_t bytes) override {
        if (read_gate) {
            for (const auto& [begin, length] : read_gate->ranges) {
                if (offset >= begin && bytes <= length &&
                    offset - begin <= length - bytes) {
                    const bool inspection =
                        read_gate->skip_inspection &&
                        offset == read_gate->ranges[0].first &&
                        read_gate->directory_reads++ == 0;
                    if (!inspection)
                        return ReadGatedData(output, offset, bytes).semi();
                    break;
                }
            }
        }
        return folly::makeSemiFutureWith([&] {
            if (async_prefix_offset && offset == *async_prefix_offset &&
                bytes <= 68)
                ++async_prefix_reads;
            return ReadData(output, offset, bytes);
        });
    }
    size_t
    ReadData(void* output, size_t offset, size_t bytes) {
        requested_bytes += bytes;
        if (observe_read)
            observe_read(offset, bytes);
        if (fail_reads)
            ThrowInfo(FileReadFailed, "injected Avocet load read failure");
        if (on_read)
            on_read();
        const auto count = MemoryInputStream::ReadAt(output, offset, bytes);
        if (corrupt_at && *corrupt_at >= offset && *corrupt_at - offset < count)
            static_cast<uint8_t*>(output)[*corrupt_at - offset] ^= 1;
        return count;
    }
    // Pause the selected component while its caller owns the read destination.
    folly::coro::Task<size_t>
    ReadGatedData(void* output, size_t offset, size_t bytes) {
        auto gate = read_gate;
        if ((co_await folly::coro::co_current_executor) !=
            gate->expected_executor)
            ThrowInfo(Unsupported, "read left the loader coroutine executor");
        if (++gate->read_calls == 1) {
            gate->waiting = true;
            co_await gate->release.getSemiFuture();
            if (gate->fail)
                ThrowInfo(FileReadFailed, "injected delayed load read failure");
        }
        co_return ReadData(output, offset, bytes);
    }
    std::shared_ptr<LoaderReadGate> read_gate;
    size_t requested_bytes{0}, async_prefix_reads{0};
    std::optional<size_t> async_prefix_offset;
    bool fail_reads{false};
    std::function<void()> on_read;
    std::function<void(size_t, size_t)> observe_read;
    std::optional<size_t> corrupt_at;

 private:
    std::shared_ptr<MemoryOutputStream> output_;
};
class LoaderTestWriter final : public storage::IndexEntryDirectStreamWriter {
 public:
    using IndexEntryDirectStreamWriter::IndexEntryDirectStreamWriter;
    using IndexEntryDirectStreamWriter::WriteEntry;
    std::optional<std::string> null_bytes;
    bool omit_positions{false};
    void
    WriteEntryStream(
        const std::string& name,
        const std::function<void(OutputStream&)>& produce) override {
        if (omit_positions && name == AVOCET_POSITIONS) {
            MemoryOutputStream discarded;
            produce(discarded);
            return;
        }
        IndexEntryDirectStreamWriter::WriteEntryStream(name, produce);
    }
    void
    WriteEntry(const std::string& name,
               const void* data,
               size_t bytes) override {
        if (name == INDEX_NULL_OFFSET && null_bytes) {
            data = null_bytes->data();
            bytes = null_bytes->size();
        }
        IndexEntryDirectStreamWriter::WriteEntry(name, data, bytes);
    }
    void
    RewriteMetadata(const Config& overrides) {
        meta_json_.merge_patch(overrides);
    }
};
// A native handle stays resident while Avocet owns payload eviction. Host
// sidecars must still load lazily and remain included in the cache charge.
template <typename Index>
void
CheckNativeInitialization(std::shared_ptr<storage::PackedIndexFile> file,
                          const Config& params,
                          const IndexFamily& family) {
    for (const bool warmup : {false, true}) {
        storage::LoadOptions options;
        options.params = params;
        auto cache = TestIndexCacheConfig();
        cache.meta.support_eviction = true;
        cache.meta.cache_warmup_policy =
            warmup ? CacheWarmupPolicy::CacheWarmupPolicy_Sync
                   : CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        auto index = std::dynamic_pointer_cast<Index>(
            LoaderRegistry::Instance().Lookup(family).Load(
                {OpenedIndexSource{PackedIndexSource{file}}, options, cache}));
        ASSERT_NE(index, nullptr);
        auto slot = LoaderTestAccess::InitializationSlot(*index);
        EXPECT_FALSE(slot->meta()->support_eviction);
        EXPECT_EQ(slot->IsCached(0), warmup);
        {
            auto reader = index->CreateReader(nullptr);
            EXPECT_EQ(slot->IsCached(0), warmup);
            reader->Prefetch();
        }
        auto first_pin =
            cachinglayer::SemiInlineGet(slot->PinCells(nullptr, {0}));
        const auto* initialized = first_pin->get_ith_cell(0);
        first_pin.reset();
        ASSERT_NE(initialized, nullptr);
        if (warmup)
            EXPECT_EQ(slot->TryBorrowCell(0), initialized);
        EXPECT_GT(slot->size_of_cell(0).memory_bytes, 0);
        EXPECT_EQ(slot->size_of_cell(0).file_bytes, 0);
        auto next = index->CreateReader(nullptr);
        next->Prefetch();
        auto next_pin =
            cachinglayer::SemiInlineGet(slot->PinCells(nullptr, {0}));
        EXPECT_EQ(next_pin->get_ith_cell(0), initialized);
    }
}

class InvertedAvocetLoaderTest : public testing::TestWithParam<const char*> {
 protected:
    std::weak_ptr<LoaderMemoryInput> last_input_;
    std::shared_ptr<storage::LocalDirectory> file_root_;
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
    Config
    Params() const {
        return Config{{FIELD_ID, 1},
                      {"field_type", static_cast<int>(DataType::INT64)},
                      {"value_type", static_cast<int>(DataType::INT64)},
                      {"nested", false},
                      {SCALAR_INDEX_ENGINE_VERSION, 6},
                      {AVOCET_BUILD_MODE, GetParam()},
                      {INDEX_NUM_ROWS_KEY, 4}};
    }
    template <typename T>
    storage::ArtifactPtr
    BuildArtifact(const Config& params,
                  const IndexFamily& family = families::kInverted) {
        auto builder = BuilderRegistry<ScalarBuildInput<T>>::Instance().Create(
            family, params);
        AssertInfo(builder != nullptr, "inverted builder is not registered");
        const T values[] = {2, 99, 3, 2};
        const bool valid[] = {true, false, true, true};
        const ScalarBuildBatch<T> batches[] = {
            {values, ValidityView::FromExpanded(valid)}};
        return std::move(*builder).Build({batches});
    }
    std::shared_ptr<storage::PackedIndexFile>
    BuildFile(const Config& overrides = Config::object(),
              std::optional<std::string> null_bytes = std::nullopt,
              bool projected = false) {
        auto params = Params();
        if (projected) {
            params["field_type"] = static_cast<int>(DataType::DOUBLE);
            params["value_type"] = static_cast<int>(DataType::DOUBLE);
        }
        auto artifact = projected ? BuildArtifact<double>(params)
                                  : BuildArtifact<int64_t>(params);
        if (projected)
            artifact = std::make_unique<JsonProjectedIndexArtifact>(
                std::move(artifact),
                "/x",
                JsonCastType::FromString("DOUBLE"),
                4,
                std::vector<size_t>{1},
                true);
        auto output = std::make_shared<MemoryOutputStream>();
        {
            LoaderTestWriter writer(output);
            writer.null_bytes = std::move(null_bytes);
            artifact->Serialize(writer);
            writer.RewriteMetadata(overrides);
            writer.Finish();
        }
        auto input = std::make_shared<LoaderMemoryInput>(output);
        last_input_ = input;
        auto file = storage::PackedIndexFile::Open(std::move(input));
        output.reset();
        artifact.reset();
        return file;
    }
    // Reject only the inspection prefix; full engine/sidecar async work is separate.
    std::shared_ptr<LoaderMemoryInput>
    RequireAsyncInspection(const storage::PackedIndexFile& file) {
        auto input = last_input_.lock();
        input->async_prefix_offset =
            std::get<storage::PlainEntrySource>(
                file.Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        return input;
    }
    template <typename Loader, typename... Types, typename Check>
    void
    CheckReadAwait(std::shared_ptr<storage::PackedIndexFile> file,
                   const Config& params,
                   bool mmap,
                   bool fail,
                   bool cancel,
                   bool inherited,
                   Check check,
                   std::string_view sidecar = {}) {
        folly::ManualExecutor executor;
        auto input = last_input_.lock();
        ASSERT_NE(input, nullptr);
        auto gate = std::make_shared<LoaderReadGate>();
        gate->expected_executor = &executor;
        gate->fail = fail;
        gate->skip_inspection = sidecar.empty();
        for (const auto* name : {AVOCET_INDEX_DIRECTORY,
                                 AVOCET_DICTIONARY,
                                 AVOCET_POSTINGS,
                                 AVOCET_POSITIONS}) {
            if (!file->Directory().HasEntry(name))
                continue;
            const auto& entry = file->Directory().At(name);
            gate->ranges.emplace_back(
                std::get<storage::PlainEntrySource>(entry.source).remote_offset,
                entry.plaintext_size);
        }
        if (!sidecar.empty()) {
            const auto& entry = file->Directory().At(sidecar);
            gate->ranges = {{std::get<storage::PlainEntrySource>(entry.source)
                                 .remote_offset,
                             entry.plaintext_size}};
        }
        input->read_gate = gate;
        storage::LoadOptions options;
        options.params = params;
        options.enable_mmap = mmap;
        OpenedIndexSource source{PackedIndexSource{std::move(file)}};
        folly::CancellationSource cancellation;
        OpContext context(cancellation.getToken());
        auto result = folly::coro::co_withCancellation(
                          inherited ? cancellation.getToken()
                                    : folly::CancellationToken{},
                          LoaderTestAccess::StorageLoader<Loader, Types...>()(
                              source, options, inherited ? nullptr : &context))
                          .semi()
                          .via(&executor);
        // Local file setup may finish on the host pool before the gated read starts.
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!gate->waiting && !result.isReady() &&
               std::chrono::steady_clock::now() < deadline) {
            executor.drain();
            std::this_thread::yield();
        }
        // A synchronous engine adapter fails the executor guard before it can block.
        if (result.isReady()) {
            try {
                (void)std::move(result).get();
            } catch (const std::exception& error) {
                ADD_FAILURE() << "load did not suspend: " << error.what();
                return;
            }
            FAIL() << "loader returned before delayed read";
        }
        EXPECT_TRUE(gate->waiting);
        EXPECT_EQ(gate->read_calls, 1);
        bool other = false;
        executor.add([&] { other = true; });
        executor.drain();
        EXPECT_TRUE(other);
        if (cancel)
            cancellation.requestCancellation();
        executor.drain();
        EXPECT_FALSE(result.isReady())
            << "cancel released a pending read destination";
        gate->release.setValue();
        try {
            auto loaded = std::move(result).getVia(&executor);
            input->read_gate.reset();
            ASSERT_FALSE(fail || cancel) << "failure/cancellation was ignored";
            ASSERT_NE(loaded, nullptr);
            check(*loaded);
        } catch (const SegcoreError& error) {
            EXPECT_TRUE(fail || cancel) << error.what();
            EXPECT_EQ(error.get_error_code(),
                      fail ? FileReadFailed : FollyCancel);
        }
        input->read_gate.reset();
    }
    IndexPtr
    Load(std::shared_ptr<storage::PackedIndexFile> file,
         const Config& params,
         bool mmap = false) {
        auto loader = LoaderRegistry::Instance().Lookup(families::kInverted);
        storage::LoadOptions options;
        options.params = params;
        options.enable_mmap = mmap;
        return loader.Load({OpenedIndexSource{PackedIndexSource{file}},
                            options,
                            TestIndexCacheConfig()});
    }
    IndexFiles
    WriteFile(const Config& params,
              bool async,
              const IndexFamily& family = families::kInverted) {
        file_root_ = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "avocet-load-route-XXXXXX",
            "Avocet load routing test");
        auto config = std::make_shared<milvus_storage::api::Properties>();
        (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*config)[PROPERTY_FS_ROOT_PATH] = std::string(file_root_->Path());
        storage::FieldDataMeta field{1, 2, 3, 101};
        field.field_schema.set_data_type(proto::schema::DataType::Int64);
        storage::FileManagerContext context(
            field,
            storage::IndexMeta{3, 101, 1, 1},
            storage::CreateChunkManager(config),
            storage::InitArrowFileSystem(config));
        context.use_async_load = async;
        storage::MemFileManagerImpl manager(context);
        auto artifact = BuildArtifact<int64_t>(params, family);
        auto writer = manager.CreateIndexEntryWriterUnified("avocet.v3");
        artifact->Serialize(*writer);
        writer->Finish();
        return {context,
                {manager.GetRemoteIndexObjectPrefix() + "/avocet.v3"},
                PackedIndexStorageConfig{}};
    }
    void
    CheckFileQuery(const Config& params,
                   const IndexFamily& family = families::kInverted) {
        for (const bool async : {false, true}) {
            for (const bool mmap : {false, true}) {
                SCOPED_TRACE(::testing::Message() << async << mmap);
                auto files = WriteFile(params, async, family);
                storage::LoadOptions options;
                options.params = params;
                options.enable_mmap = mmap;
                auto reader =
                    LoaderRegistry::Instance()
                        .Lookup(family)
                        .Load(
                            {std::move(files), options, TestIndexCacheConfig()})
                        ->CreateReader(nullptr);
                const auto* predicate =
                    dynamic_cast<const IScalarPredicateReader<int64_t>*>(
                        reader.get());
                ASSERT_NE(predicate, nullptr);
                const int64_t key = 2;
                EXPECT_EQ(predicate->In(1, &key).count(), 2);
                EXPECT_EQ(predicate->NotIn(1, &key).count(), 1);
            }
        }
    }
    void
    CheckQuery(bool mmap) {
        auto file = BuildFile();
        auto index = Load(file, Params(), mmap);
        file.reset();
        auto reader = index->CreateReader(nullptr);
        index.reset();
        EXPECT_EQ(reader->Count(), 4);
        auto* predicate =
            dynamic_cast<IScalarPredicateReader<int64_t>*>(reader.get());
        auto* nulls = dynamic_cast<INullReader*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        ASSERT_NE(nulls, nullptr);
        const int64_t key = 2;
        auto hits = predicate->In(1, &key);
        EXPECT_EQ(hits.count(), 2);
        EXPECT_TRUE(hits[0]);
        EXPECT_TRUE(hits[3]);
        auto miss = predicate->NotIn(1, &key);
        EXPECT_EQ(miss.count(), 1);
        EXPECT_TRUE(miss[2]);
        EXPECT_EQ(nulls->IsNull().count(), 1);
        EXPECT_TRUE(nulls->IsNull()[1]);
    }
    void
    ExpectBroken(std::shared_ptr<storage::PackedIndexFile> file,
                 const Config& params,
                 ErrorCode code = ErrorCode::DataFormatBroken) {
        try {
            (void)Load(std::move(file), params);
            FAIL() << "invalid Avocet artifact was accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
    }
    Config
    ProjectedParams(const storage::PackedIndexFile& file) const {
        auto params = Params();
        params["field_type"] = static_cast<int>(DataType::JSON);
        params["value_type"] = static_cast<int>(DataType::DOUBLE);
        params[INDEX_TYPE] = INVERTED_INDEX_TYPE;
        params[JSON_PATH] = "/x";
        params[JSON_CAST_TYPE] = "DOUBLE";
        return AnnotateJsonProjectionCompleteness(
            std::move(params), file.Directory(), file.IndexMeta());
    }
};
TEST_P(InvertedAvocetLoaderTest, RetainsInitializedHandleWithHostAccounting) {
    CheckNativeInitialization<InvertedIndex<int64_t>>(
        BuildFile(), Params(), families::kInverted);
}

TEST_P(InvertedAvocetLoaderTest, HostDataEvictsWithoutReopeningAvocet) {
    for (const bool mmap : {false, true}) {
        auto file = BuildFile();
        auto input = last_input_.lock();
        storage::LoadOptions options;
        options.params = Params();
        options.enable_mmap = mmap;
        auto cache = TestIndexCacheConfig();
        cache.meta.support_eviction = true;
        cache.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        auto index = std::dynamic_pointer_cast<InvertedIndex<int64_t>>(
            LoaderRegistry::Instance()
                .Lookup(families::kInverted)
                .Load({OpenedIndexSource{PackedIndexSource{file}},
                       options,
                       cache}));
        ASSERT_NE(index, nullptr);
        auto init = LoaderTestAccess::InitializationSlot(*index);
        auto data = LoaderTestAccess::HostDataSlot(*index);
        ASSERT_NE(data, nullptr);
        EXPECT_FALSE(init->IsCached(0));
        EXPECT_FALSE(data->IsCached(0));
        auto reader = index->CreateReader(nullptr);
        auto* nulls = dynamic_cast<INullReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        EXPECT_TRUE(nulls->IsNull()[1]);
        EXPECT_FALSE(data->ManualEvict(0));
        reader.reset();
        auto init_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        const auto* original = init_pin->get_ith_cell(0);
        EXPECT_TRUE(original->data_.valid_bitmap_.empty());
        const auto init_bytes = init->size_of_cell(0);
        EXPECT_GT(data->size_of_cell(0).memory_bytes,
                  sizeof(InvertedIndexData));
        EXPECT_TRUE(data->ManualEvict(0));
        EXPECT_FALSE(data->IsCached(0));
        EXPECT_TRUE(init->IsCached(0));
        init_pin.reset();

        reader = index->CreateReader(nullptr);
        nulls = dynamic_cast<INullReader*>(reader.get());
        input->fail_reads = true;
        EXPECT_THROW(nulls->IsNull(), SegcoreError);
        input->fail_reads = false;
        std::vector<std::pair<size_t, size_t>> reads;
        input->observe_read = [&](size_t offset, size_t bytes) {
            reads.emplace_back(offset, bytes);
        };
        EXPECT_TRUE(nulls->IsNull()[1]);
        input->observe_read = {};
        ASSERT_FALSE(reads.empty());
        const auto header =
            std::get<storage::PlainEntrySource>(
                file->Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        const auto& offsets = file->Directory().At(INDEX_NULL_OFFSET);
        const auto offset_start =
            std::get<storage::PlainEntrySource>(offsets.source).remote_offset;
        for (const auto& [offset, bytes] : reads) {
            EXPECT_TRUE(
                (offset == header && bytes <= 68) ||
                (offset >= offset_start && bytes <= offsets.plaintext_size &&
                 offset - offset_start <= offsets.plaintext_size - bytes));
        }
        auto next_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        EXPECT_EQ(next_pin->get_ith_cell(0), original);
        EXPECT_EQ(init->size_of_cell(0).memory_bytes, init_bytes.memory_bytes);
        const int64_t key = 2;
        EXPECT_EQ(dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader)
                      .In(1, &key)
                      .count(),
                  2);
        EXPECT_EQ(dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader)
                      .NotIn(1, &key)
                      .count(),
                  1);
        index.reset();
        EXPECT_TRUE(nulls->IsNull()[1]);
    }
}

TEST_P(InvertedAvocetLoaderTest, JsonExistenceRetainsIndependentHostPin) {
    auto file = BuildFile(Config::object(), std::nullopt, true);
    storage::LoadOptions options;
    options.params = ProjectedParams(*file);
    auto cache = TestIndexCacheConfig();
    cache.meta.support_eviction = true;
    auto index =
        LoaderRegistry::Instance()
            .Lookup(families::kInverted)
            .Load({OpenedIndexSource{PackedIndexSource{file}}, options, cache});
    auto projected = std::dynamic_pointer_cast<JsonPathIndex>(index);
    ASSERT_NE(projected, nullptr);
    auto child = std::dynamic_pointer_cast<InvertedIndex<double>>(
        LoaderTestAccess::ChildIndex(*projected));
    ASSERT_NE(child, nullptr);
    auto data = LoaderTestAccess::HostDataSlot(*child);
    auto reader = index->CreateReader(nullptr);
    auto* json = dynamic_cast<IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    EXPECT_EQ(json->Exists("/x").count(), 3);
    EXPECT_FALSE(data->ManualEvict(0));
    reader.reset();
    EXPECT_TRUE(data->ManualEvict(0));
    reader = index->CreateReader(nullptr);
    json = dynamic_cast<IJsonIndexReader*>(reader.get());
    EXPECT_EQ(json->Exists("/x").count(), 3);
    auto resolved = json->Resolve("/x", JsonCastType::FromString("DOUBLE"));
    auto* predicate =
        dynamic_cast<const IScalarPredicateReader<double>*>(resolved.get());
    ASSERT_NE(predicate, nullptr);
    const double key = 2;
    EXPECT_EQ(predicate->NotIn(1, &key).count(), 1);
}

TEST_P(InvertedAvocetLoaderTest, RegistryBuildPersistLoadQuery) {
    CheckQuery(false);
}
TEST_P(InvertedAvocetLoaderTest, MmapRegistryBuildPersistLoadQuery) {
    CheckQuery(true);
}
TEST_P(InvertedAvocetLoaderTest, LoadsNativeFilesThroughRegistry) {
    CheckFileQuery(Params());
}
TEST_P(InvertedAvocetLoaderTest, KeepsVersionFiveTantivyFileLoading) {
    auto params = Params();
    params[SCALAR_INDEX_ENGINE_VERSION] = 5;
    params.erase(AVOCET_BUILD_MODE);
    CheckFileQuery(params);
}
TEST_P(InvertedAvocetLoaderTest, KeepsOtherFamiliesAtVersionSix) {
    auto params = Params();
    params.erase(AVOCET_BUILD_MODE);
    CheckFileQuery(params, families::kSort);
}
TEST_P(InvertedAvocetLoaderTest, RejectsLegacyFileWithNativeVersion) {
    auto legacy = Params();
    legacy[SCALAR_INDEX_ENGINE_VERSION] = 5;
    legacy.erase(AVOCET_BUILD_MODE);
    for (const bool async : {false, true}) {
        auto files = WriteFile(legacy, async);
        storage::LoadOptions options;
        options.params = Params();
        try {
            (void)LoaderRegistry::Instance()
                .Lookup(families::kInverted)
                .Load({std::move(files), options, TestIndexCacheConfig()});
            FAIL() << "native scalar version accepted a Tantivy source";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
    }
}
TEST_P(InvertedAvocetLoaderTest, SourceCancellationPrecedesIoAndAllowsRetry) {
    auto file = BuildFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    for (const bool async : {false, true}) {
        input->fail_reads = true;
        try {
            (void)folly::coro::blockingWait(
                OpenPackedIndexStream(input,
                                      0,
                                      6,
                                      async,
                                      proto::common::LoadPriority::LOW,
                                      cancelled.getToken()));
            FAIL() << "cancelled source open succeeded";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
        input->fail_reads = false;
        auto retry = folly::coro::blockingWait(OpenPackedIndexStream(
            input, 0, 6, async, proto::common::LoadPriority::LOW));
        EXPECT_TRUE(
            std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                retry.reader));
    }
}
TEST_P(InvertedAvocetLoaderTest, InspectionSelectsNativeSource) {
    for (const bool async : {false, true}) {
        auto files = WriteFile(Params(), async);
        auto source =
            InspectPackedIndexFile(files.paths,
                                   files.context,
                                   storage::ArtifactStorageNamespace::Index,
                                   nullptr,
                                   6);
        ASSERT_TRUE(
            std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                source.reader));
        storage::LoadOptions options;
        options.params = Params();
        auto reader = LoaderRegistry::Instance()
                          .Lookup(families::kInverted)
                          .Load({OpenedIndexSource{std::move(source)},
                                 options,
                                 TestIndexCacheConfig()})
                          ->CreateReader(nullptr);
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        const int64_t key = 2;
        EXPECT_EQ(predicate->In(1, &key).count(), 2);
    }
}
TEST_P(InvertedAvocetLoaderTest, FileInspectionRejectsVersionMismatch) {
    for (const bool async : {false, true}) {
        auto files = WriteFile(Params(), async);
        for (const int version : {0, 5, 7}) {
            try {
                (void)InspectPackedIndexFile(
                    files.paths,
                    files.context,
                    storage::ArtifactStorageNamespace::Index,
                    nullptr,
                    version);
                FAIL()
                    << "native file accepted with incompatible scalar version";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
            }
        }
    }
}
TEST_P(InvertedAvocetLoaderTest, SourceSelectionRejectsInvalidMarkers) {
    const Config overrides[] = {{{INVERTED_ENGINE, nullptr}},
                                {{INVERTED_ENGINE, "unknown"}},
                                {{SCALAR_INDEX_ENGINE_VERSION, nullptr}},
                                {{SCALAR_INDEX_ENGINE_VERSION, "6"}}};
    for (const auto& metadata : overrides) {
        auto file = BuildFile(metadata);
        for (const bool async : {false, true}) {
            try {
                (void)folly::coro::blockingWait(
                    OpenPackedIndexStream(last_input_.lock(),
                                          0,
                                          6,
                                          async,
                                          proto::common::LoadPriority::HIGH));
                FAIL() << "invalid marker accepted by source selection";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
            }
        }
    }
}
TEST_P(InvertedAvocetLoaderTest, RejectsVersionAndCountMismatch) {
    auto file = BuildFile();
    for (const auto version : {0, 5, 7}) {
        auto params = Params();
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        ExpectBroken(file, params);
    }
    auto params = Params();
    params[INDEX_NUM_ROWS_KEY] = 3;
    ExpectBroken(file, params);
}
TEST_P(InvertedAvocetLoaderTest, PreflightRejectsConflictsBeforePayloadReads) {
    auto file = BuildFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    for (bool mmap : {false, true}) {
        for (const auto& conflict :
             {Config{{INDEX_NUM_ROWS_KEY, 100}},
              Config{{AVOCET_BUILD_MODE,
                      std::string_view(GetParam()) == "resident"
                          ? AVOCET_TEST_BACKEND_ID
                          : "resident"}}}) {
            if (!kHasAdditionalAvocetBackend &&
                conflict.contains(AVOCET_BUILD_MODE))
                continue;
            auto params = Params();
            params.merge_patch(conflict);
            input->requested_bytes = 0;
            try {
                Load(file, params, mmap)->CreateReader(nullptr)->Prefetch();
                FAIL() << "conflicting metadata accepted";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), DataFormatBroken);
            }
            // Packed metadata was opened above; only the bounded engine header is needed.
            EXPECT_GT(input->requested_bytes, 0);
            EXPECT_LE(input->requested_bytes, 68);
        }
    }
}
TEST_P(InvertedAvocetLoaderTest, AwaitsNativeEngineOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<InvertedIndexLoader, int64_t>(
                        BuildFile(),
                        Params(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(std::get<std::shared_ptr<
                                          avocet::InvertedIndex<int64_t>>>(
                                          storage.engine_)
                                          ->Count(),
                                      4);
                        });
                }
}
TEST_P(InvertedAvocetLoaderTest, AwaitsNullSidecarOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<InvertedIndexLoader, int64_t>(
                        BuildFile(),
                        Params(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(std::get<std::shared_ptr<
                                          avocet::InvertedIndex<int64_t>>>(
                                          storage.engine_)
                                          ->Count(),
                                      4);
                        },
                        INDEX_NULL_OFFSET);
                }
}
TEST_P(InvertedAvocetLoaderTest, AwaitsProjectedSidecarsOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    auto file = BuildFile(Config::object(), std::nullopt, true);
                    const auto params = ProjectedParams(*file);
                    CheckReadAwait<InvertedIndexLoader, double>(
                        std::move(file),
                        params,
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(std::get<std::shared_ptr<
                                          avocet::InvertedIndex<double>>>(
                                          storage.engine_)
                                          ->Count(),
                                      4);
                        },
                        INDEX_NON_EXIST_OFFSET_FILE_NAME);
                }
}
TEST_P(InvertedAvocetLoaderTest, LoadsPersistedModeWithoutBuildParameter) {
    auto file = BuildFile();
    auto params = Params();
    params.erase(AVOCET_BUILD_MODE);
    for (bool mmap : {false, true}) {
        auto input = RequireAsyncInspection(*file);
        auto reader = Load(file, params, mmap)->CreateReader(nullptr);
        EXPECT_EQ(reader->Count(), 4);
        EXPECT_GT(input->async_prefix_reads, 0);
        const int64_t key = 2;
        const auto hits =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get())
                ->In(1, &key);
        EXPECT_EQ(hits.count(), 2);
        EXPECT_TRUE(hits[0]);
        EXPECT_TRUE(hits[3]);
    }
}
TEST_P(InvertedAvocetLoaderTest, NativeResourceEstimateCountsHostSidecars) {
    for (bool projected : {false, true}) {
        auto file = BuildFile(Config::object(), std::nullopt, projected);
        auto input = last_input_.lock();
        ASSERT_NE(input, nullptr);
        const PackedIndexSource source{file};
        for (bool mmap : {false, true}) {
            for (bool async : {false, true}) {
                if (async)
                    input = RequireAsyncInspection(*file);
                else
                    input->async_prefix_offset.reset();
                input->async_prefix_reads = 0;
                input->requested_bytes = 0;
                const auto resources = PackedScalarIndexLoadResource(
                    projected ? DataType::JSON : DataType::INT64,
                    uint64_t{1} << 30,
                    {{INDEX_TYPE, INVERTED_INDEX_TYPE},
                     {SCALAR_INDEX_ENGINE_VERSION, "6"}},
                    mmap,
                    0,
                    {},
                    source,
                    async);
                const auto& cost = resources.request;
                const auto bitmaps = projected ? 16 : 8;
                EXPECT_GE(cost.final_memory_cost,
                          kScalarIndexFixedResidentBytes + bitmaps);
                EXPECT_LT(cost.max_memory_cost, 4096);
                auto sidecars =
                    file->Directory().At(INDEX_NULL_OFFSET).plaintext_size;
                if (projected)
                    sidecars += file->Directory()
                                    .At(INDEX_NON_EXIST_OFFSET_FILE_NAME)
                                    .plaintext_size;
                EXPECT_GE(cost.max_memory_cost - cost.final_memory_cost,
                          sidecars);
                EXPECT_EQ(cost.max_disk_cost, 0);
                EXPECT_EQ(cost.final_disk_cost, 0);
                EXPECT_FALSE(resources.overhead.has_value());
                EXPECT_EQ(resources.shared_overhead.memory_bytes, 0);
                EXPECT_FALSE(cost.has_raw_data);
                EXPECT_EQ(input->async_prefix_reads > 0, async);
                EXPECT_GT(input->requested_bytes, 0);
                EXPECT_LE(input->requested_bytes, 68);
            }
        }
    }
}
TEST_P(InvertedAvocetLoaderTest, NativeResourceInspectionAwaitsCallerExecutor) {
    const std::map<std::string, std::string> params{
        {INDEX_TYPE, INVERTED_INDEX_TYPE}, {SCALAR_INDEX_ENGINE_VERSION, "6"}};
    const std::vector<std::string> paths;
    for (bool projected : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << projected << fail << cancel << inherited);
                    auto file =
                        BuildFile(Config::object(), std::nullopt, projected);
                    const PackedIndexSource source{file};
                    const auto field =
                        projected ? DataType::JSON : DataType::INT64;
                    const auto expected = PackedScalarIndexLoadResource(
                        field, 0, params, false, 0, paths, source, false);
                    auto input = last_input_.lock();
                    ASSERT_NE(input, nullptr);
                    folly::ManualExecutor executor;
                    auto gate = std::make_shared<LoaderReadGate>();
                    gate->expected_executor = &executor;
                    gate->skip_inspection = false;
                    gate->fail = fail;
                    const auto& entry =
                        file->Directory().At(AVOCET_INDEX_DIRECTORY);
                    gate->ranges = {
                        {std::get<storage::PlainEntrySource>(entry.source)
                             .remote_offset,
                         entry.plaintext_size}};
                    input->read_gate = gate;
                    input->requested_bytes = 0;
                    folly::CancellationSource cancellation;
                    OpContext context(cancellation.getToken());
                    auto pending = folly::coro::co_withCancellation(
                                       inherited ? cancellation.getToken()
                                                 : folly::CancellationToken{},
                                       PackedScalarIndexLoadResourceAsync(
                                           field,
                                           0,
                                           params,
                                           false,
                                           0,
                                           paths,
                                           source,
                                           inherited ? nullptr : &context))
                                       .semi()
                                       .via(&executor);
                    executor.drain();
                    if (pending.isReady()) {
                        try {
                            (void)std::move(pending).get();
                            ADD_FAILURE() << "estimate completed before "
                                             "delayed inspection";
                        } catch (const std::exception& error) {
                            ADD_FAILURE()
                                << "estimate did not suspend: " << error.what();
                        }
                        continue;
                    }
                    EXPECT_TRUE(gate->waiting);
                    EXPECT_EQ(gate->read_calls, 1);
                    bool other = false;
                    executor.add([&] { other = true; });
                    executor.drain();
                    EXPECT_TRUE(other);
                    if (cancel)
                        cancellation.requestCancellation();
                    executor.drain();
                    EXPECT_FALSE(pending.isReady());
                    gate->release.setValue();
                    try {
                        const auto actual =
                            std::move(pending).getVia(&executor);
                        EXPECT_FALSE(fail || cancel);
                        EXPECT_EQ(actual.request.max_memory_cost,
                                  expected.request.max_memory_cost);
                        EXPECT_EQ(actual.request.final_memory_cost,
                                  expected.request.final_memory_cost);
                        EXPECT_FALSE(actual.overhead.has_value());
                    } catch (const SegcoreError& error) {
                        EXPECT_TRUE(fail || cancel) << error.what();
                        EXPECT_EQ(error.get_error_code(),
                                  fail ? FileReadFailed : FollyCancel);
                    }
                    EXPECT_EQ(gate->read_calls, 1);
                    EXPECT_LE(input->requested_bytes, 68);
                    input->read_gate.reset();
                    const auto retried = folly::coro::blockingWait(
                        PackedScalarIndexLoadResourceAsync(
                            field, 0, params, false, 0, paths, source));
                    EXPECT_EQ(retried.request.final_memory_cost,
                              expected.request.final_memory_cost);
                }
}
TEST_P(InvertedAvocetLoaderTest,
       NativeResourceInspectionHonorsInheritedPreCancellation) {
    auto file = BuildFile();
    const PackedIndexSource source{file};
    const std::map<std::string, std::string> params{
        {INDEX_TYPE, INVERTED_INDEX_TYPE}, {SCALAR_INDEX_ENGINE_VERSION, "6"}};
    const std::vector<std::string> paths;
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->requested_bytes = 0;
    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    try {
        folly::coro::blockingWait(folly::coro::co_withCancellation(
            cancellation.getToken(),
            PackedScalarIndexLoadResourceAsync(
                DataType::INT64, 0, params, false, 0, paths, source)));
        FAIL() << "cancelled estimate was accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    EXPECT_EQ(input->requested_bytes, 0);
}
TEST_P(InvertedAvocetLoaderTest, NativeResourceInspectionPreservesFailures) {
    for (bool async : {false, true}) {
        auto file = BuildFile();
        auto input = last_input_.lock();
        ASSERT_NE(input, nullptr);
        if (async)
            input = RequireAsyncInspection(*file);
        auto estimate = [&](OpContext* context = nullptr) {
            return PackedScalarIndexLoadResource(
                DataType::INT64,
                0,
                {{INDEX_TYPE, INVERTED_INDEX_TYPE},
                 {SCALAR_INDEX_ENGINE_VERSION, "6"}},
                false,
                0,
                {},
                PackedIndexSource{file},
                async,
                context);
        };
        auto fails = [&](ErrorCode code, OpContext* context = nullptr) {
            try {
                estimate(context);
                FAIL() << "failed inspection accepted";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), code);
            }
        };
        for (bool before : {false, true}) {
            folly::CancellationSource cancel;
            OpContext context(cancel.getToken());
            if (before)
                cancel.requestCancellation();
            else
                input->on_read = [&] { cancel.requestCancellation(); };
            input->requested_bytes = 0;
            fails(FollyCancel, &context);
            if (before)
                EXPECT_EQ(input->requested_bytes, 0);
            input->on_read = {};
            EXPECT_GT(estimate().request.final_memory_cost, 0);
        }
        input->fail_reads = true;
        fails(FileReadFailed);
        input->fail_reads = false;
        input->corrupt_at =
            std::get<storage::PlainEntrySource>(
                file->Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        fails(DataFormatBroken);
        input->corrupt_at.reset();
        EXPECT_GT(estimate().request.final_memory_cost, 0);
    }
}
TEST_P(InvertedAvocetLoaderTest, RejectsInvalidMetadata) {
    const Config overrides[] = {
        {{INVERTED_ENGINE, "tantivy"}},
        {{INVERTED_ENGINE, nullptr}},
        {{SCALAR_INDEX_ENGINE_VERSION, 5}},
        {{SCALAR_INDEX_ENGINE_VERSION, "6"}},
        {{HAS_NULL, false}},
        {{HAS_NULL, "true"}},
        {{FILE_NAMES,
          Config::array({AVOCET_INDEX_DIRECTORY, AVOCET_DICTIONARY})}},
        {{FILE_NAMES,
          Config::array({AVOCET_INDEX_DIRECTORY,
                         AVOCET_DICTIONARY,
                         AVOCET_DICTIONARY,
                         AVOCET_POSTINGS})}},
        {{FILE_NAMES,
          Config::array(
              {AVOCET_INDEX_DIRECTORY, AVOCET_DICTIONARY, "unknown"})}}};
    for (const auto& metadata : overrides) {
        SCOPED_TRACE(metadata.dump());
        ExpectBroken(BuildFile(metadata), Params());
    }
}
TEST_P(InvertedAvocetLoaderTest, RejectsMalformedNullOffsetsWithValidCrc) {
    ExpectBroken(BuildFile(Config::object(), std::string(1, '\0')), Params());
    for (const auto offsets : {std::vector<size_t>{4},
                               std::vector<size_t>{1, 1},
                               std::vector<size_t>{2, 1},
                               std::vector<size_t>{0, 1, 2, 3, 4}}) {
        const std::string bytes(reinterpret_cast<const char*>(offsets.data()),
                                offsets.size() * sizeof(size_t));
        ExpectBroken(BuildFile(Config::object(), bytes), Params());
    }
}
TEST_P(InvertedAvocetLoaderTest, RejectsNullCrcDamageAndAllowsRetry) {
    auto file = BuildFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at = std::get<storage::PlainEntrySource>(
                            file->Directory().At(INDEX_NULL_OFFSET).source)
                            .remote_offset;
    ExpectBroken(file, Params());
    input->corrupt_at.reset();
    EXPECT_EQ(Load(file, Params())->CreateReader(nullptr)->Count(), 4);
}
TEST_P(InvertedAvocetLoaderTest, PreservesReadFailureAndAllowsRetry) {
    auto file = BuildFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->fail_reads = true;
    ExpectBroken(file, Params(), ErrorCode::FileReadFailed);
    input->fail_reads = false;
    EXPECT_EQ(Load(file, Params())->CreateReader(nullptr)->Count(), 4);
}
TEST_P(InvertedAvocetLoaderTest, PreservesJsonProjectionExistence) {
    auto file = BuildFile(Config::object(), std::nullopt, true);
    const auto params = ProjectedParams(*file);
    for (const bool mmap : {false, true}) {
        auto reader = Load(file, params, mmap)->CreateReader(nullptr);
        const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        auto exists = json->Exists("/x");
        EXPECT_EQ(exists.count(), 3);
        EXPECT_FALSE(exists[1]);
        auto resolved = json->Resolve("/x", JsonCastType::FromString("DOUBLE"));
        ASSERT_TRUE(static_cast<bool>(resolved));
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<double>*>(resolved.get());
        ASSERT_NE(predicate, nullptr);
        const double key = 2;
        EXPECT_EQ(predicate->In(1, &key).count(), 2);
        EXPECT_EQ(predicate->NotIn(1, &key).count(), 1);
    }
}
TEST_P(InvertedAvocetLoaderTest, RejectsJsonExistenceCrcDamage) {
    auto file = BuildFile(Config::object(), std::nullopt, true);
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at =
        std::get<storage::PlainEntrySource>(
            file->Directory().At(INDEX_NON_EXIST_OFFSET_FILE_NAME).source)
            .remote_offset;
    ExpectBroken(file, ProjectedParams(*file));
}

// Share the real packed-file fault injection with the text family.
class TextAvocetLoaderTest : public InvertedAvocetLoaderTest {
 protected:
    Config
    TextParams() const {
        return {
            {"field_type", DataType::VARCHAR},
            {"nested", false},
            {"field_name", "text"},
            {SCALAR_INDEX_ENGINE_VERSION, 6},
            {AVOCET_BUILD_MODE, GetParam()},
            {INDEX_NUM_ROWS_KEY, 5},
            {"analyzer_params", R"({"type":"standard","stop_words":["the"]})"}};
    }
    std::shared_ptr<storage::PackedIndexFile>
    TextFile(const Config& overrides = Config::object(),
             std::optional<std::string> null_bytes = std::nullopt,
             bool omit_positions = false) {
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kText, TextParams());
        const std::string_view values[] = {
            "QUICK the fox", "quick fox", "ignored", "", "quick quick"};
        const bool valid[] = {true, true, false, true, true};
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid)};
        auto artifact = std::move(*builder).Build({{&batch, 1}});
        auto output = std::make_shared<MemoryOutputStream>();
        LoaderTestWriter writer(output);
        writer.null_bytes = std::move(null_bytes);
        writer.omit_positions = omit_positions;
        artifact->Serialize(writer);
        writer.RewriteMetadata(overrides);
        writer.Finish();
        auto input = std::make_shared<LoaderMemoryInput>(output);
        last_input_ = input;
        return storage::PackedIndexFile::Open(std::move(input));
    }
    IndexPtr
    LoadText(std::shared_ptr<storage::PackedIndexFile> file,
             const Config& overrides = Config::object(),
             bool mmap = false,
             OpContext* context = nullptr) {
        storage::LoadOptions options;
        options.params = TextParams();
        options.params.erase(AVOCET_BUILD_MODE);
        options.params.erase("analyzer_params");
        options.params.merge_patch(overrides);
        options.enable_mmap = mmap;
        options.op_ctx = context;
        return LoaderRegistry::Instance()
            .Lookup(families::kText)
            .Load({OpenedIndexSource{PackedIndexSource{std::move(file)}},
                   options,
                   TestIndexCacheConfig()});
    }
    void
    BrokenText(std::shared_ptr<storage::PackedIndexFile> file,
               const Config& params = Config::object(),
               ErrorCode code = DataFormatBroken) {
        try {
            LoadText(std::move(file), params);
            FAIL() << "invalid native text accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
    }
};

TEST_P(TextAvocetLoaderTest, HostDataEvictsWithoutReopeningAvocet) {
    for (const bool mmap : {false, true}) {
        auto file = TextFile();
        auto input = last_input_.lock();
        storage::LoadOptions options;
        options.params = TextParams();
        options.enable_mmap = mmap;
        auto cache = TestIndexCacheConfig();
        cache.meta.support_eviction = true;
        cache.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        auto index = std::dynamic_pointer_cast<TextIndex>(
            LoaderRegistry::Instance()
                .Lookup(families::kText)
                .Load({OpenedIndexSource{PackedIndexSource{file}},
                       options,
                       cache}));
        ASSERT_NE(index, nullptr);
        auto init = LoaderTestAccess::InitializationSlot(*index);
        auto data = LoaderTestAccess::HostDataSlot(*index);
        ASSERT_NE(data, nullptr);
        EXPECT_FALSE(init->IsCached(0));
        EXPECT_FALSE(data->IsCached(0));
        auto reader = index->CreateReader(nullptr);
        auto* nulls = dynamic_cast<INullReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        EXPECT_TRUE(nulls->IsNull()[2]);
        EXPECT_FALSE(data->ManualEvict(0));
        auto validity = dynamic_cast<TextIndexReader&>(*reader).Validity();
        reader.reset();
        EXPECT_FALSE(data->ManualEvict(0));
        EXPECT_EQ(validity->Count(), 5);
        validity.reset();
        auto init_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        const auto* original = init_pin->get_ith_cell(0);
        EXPECT_TRUE(original->validity_.AllValid());
        const auto init_bytes = init->size_of_cell(0);
        EXPECT_GT(data->size_of_cell(0).memory_bytes, sizeof(TextIndexData));
        EXPECT_TRUE(data->ManualEvict(0));
        EXPECT_FALSE(data->IsCached(0));
        EXPECT_TRUE(init->IsCached(0));
        init_pin.reset();

        reader = index->CreateReader(nullptr);
        nulls = dynamic_cast<INullReader*>(reader.get());
        input->fail_reads = true;
        EXPECT_THROW(nulls->IsNull(), SegcoreError);
        input->fail_reads = false;
        std::vector<std::pair<size_t, size_t>> reads;
        input->observe_read = [&](size_t offset, size_t bytes) {
            reads.emplace_back(offset, bytes);
        };
        EXPECT_TRUE(nulls->IsNull()[2]);
        input->observe_read = {};
        ASSERT_FALSE(reads.empty());
        const auto header =
            std::get<storage::PlainEntrySource>(
                file->Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        const auto& offsets = file->Directory().At(INDEX_NULL_OFFSET);
        const auto offset_start =
            std::get<storage::PlainEntrySource>(offsets.source).remote_offset;
        for (const auto& [offset, bytes] : reads) {
            EXPECT_TRUE(
                (offset == header && bytes <= 68) ||
                (offset >= offset_start && bytes <= offsets.plaintext_size &&
                 offset - offset_start <= offsets.plaintext_size - bytes));
        }
        auto next_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        EXPECT_EQ(next_pin->get_ith_cell(0), original);
        EXPECT_EQ(init->size_of_cell(0).memory_bytes, init_bytes.memory_bytes);
        const auto& text = dynamic_cast<ITextMatchReader&>(*reader);
        EXPECT_EQ(text.MatchQuery("quick", 1).count(), 3);
        EXPECT_EQ(text.PhraseMatchQuery("quick fox", 0).count(), 1);
        index.reset();
        EXPECT_TRUE(nulls->IsNull()[2]);
    }
}

TEST_P(TextAvocetLoaderTest, RetainsInitializedHandleWithHostAccounting) {
    CheckNativeInitialization<TextIndex>(
        TextFile(), TextParams(), families::kText);
}

TEST_P(TextAvocetLoaderTest, AwaitsNativeEngineOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<TextIndexLoader>(
                        TextFile(),
                        TextParams(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(std::get<TextIndexStorage::Native>(
                                          storage.engine_)
                                          .engine->Count(),
                                      5);
                        });
                }
}
TEST_P(TextAvocetLoaderTest, AwaitsNullSidecarOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<TextIndexLoader>(
                        TextFile(),
                        TextParams(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(std::get<TextIndexStorage::Native>(
                                          storage.engine_)
                                          .engine->Count(),
                                      5);
                        },
                        INDEX_NULL_OFFSET);
                }
}
TEST_P(TextAvocetLoaderTest, PersistedAnalyzerQueriesSurviveOwners) {
    for (const bool mmap : {false, true}) {
        auto file = TextFile();
        auto input = RequireAsyncInspection(*file);
        auto index = LoadText(file, Config::object(), mmap);
        auto reader = index->CreateReader(nullptr);
        EXPECT_GT(input->async_prefix_reads, 0);
        input.reset();
        file.reset();
        index.reset();
        EXPECT_EQ(reader->Count(), 5);
        auto& query = dynamic_cast<ITextMatchReader&>(*reader);
        const auto match = query.MatchQuery("QUICK fox", 2);
        ASSERT_EQ(match.size(), 5);
        EXPECT_EQ(match.count(), 2);
        EXPECT_TRUE(match[0]);
        EXPECT_TRUE(match[1]);
        const auto adjacent = query.PhraseMatchQuery("quick fox", 0);
        EXPECT_EQ(adjacent.count(), 1);
        EXPECT_TRUE(adjacent[1]);
        const auto gap = query.PhraseMatchQuery("quick the fox", 0);
        EXPECT_EQ(gap.count(), 1);
        EXPECT_TRUE(gap[0]);
        EXPECT_EQ(query.FuzzyMatchQuery("quik", 1).count(), 3);
        const auto nulls = dynamic_cast<INullReader&>(*reader).IsNull();
        EXPECT_EQ(nulls.count(), 1);
        EXPECT_TRUE(nulls[2]);
    }
}

TEST_P(TextAvocetLoaderTest, RejectsAnalyzerAndPositionMetadataDamage) {
    for (const auto& meta : {Config{{TEXT_ANALYZER, nullptr}},
                             Config{{TEXT_ANALYZER, 1}},
                             Config{{TEXT_ANALYZER, {{"name", ""}}}},
                             Config{{TEXT_ANALYZER, {{"params", nullptr}}}},
                             Config{{TEXT_ANALYZER, {{"params", "["}}}},
                             Config{{TEXT_ANALYZER, {{"params", "[]"}}}},
                             Config{{TEXT_ANALYZER, {{"extra_info", 1}}}}}) {
        SCOPED_TRACE(meta.dump());
        BrokenText(TextFile(meta));
    }
    BrokenText(TextFile(
        {{FILE_NAMES,
          Config::array(
              {AVOCET_INDEX_DIRECTORY, AVOCET_DICTIONARY, AVOCET_POSTINGS})}},
        std::nullopt,
        true));
}

TEST_P(TextAvocetLoaderTest, RejectsRuntimeVersionCountAndAnalyzerConflicts) {
    auto file = TextFile();
    for (const auto& params :
         {Config{{SCALAR_INDEX_ENGINE_VERSION, 5}},
          Config{{SCALAR_INDEX_ENGINE_VERSION, 7}},
          Config{{INDEX_NUM_ROWS_KEY, 4}},
          Config{{"analyzer_name", "other"}},
          Config{{"analyzer_params", "{}"}},
          Config{{"analyzer_extra_info", R"({"resource_map":{"x":12}})"}}}) {
        SCOPED_TRACE(params.dump());
        BrokenText(file, params);
    }
    auto same =
        LoadText(file,
                 {{"analyzer_params",
                   R"({ "stop_words" : ["the"], "type" : "standard" })"},
                  {"analyzer_extra_info", "{}"}});
    EXPECT_EQ(same->CreateReader(nullptr)->Count(), 5);
}

TEST_P(TextAvocetLoaderTest, RejectsNullDamageAndPreservesReadFailure) {
    BrokenText(TextFile(Config::object(), std::string(1, '\0')));
    const size_t invalid[] = {2, 2};
    BrokenText(TextFile(
        Config::object(),
        std::string(reinterpret_cast<const char*>(invalid), sizeof(invalid))));
    auto file = TextFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at = std::get<storage::PlainEntrySource>(
                            file->Directory().At(INDEX_NULL_OFFSET).source)
                            .remote_offset;
    BrokenText(file);
    input->corrupt_at.reset();
    input->fail_reads = true;
    BrokenText(file, Config::object(), FileReadFailed);
    input->fail_reads = false;
    EXPECT_EQ(LoadText(file)->CreateReader(nullptr)->Count(), 5);
}

TEST_P(TextAvocetLoaderTest, CancellationDoesNotPoisonRetry) {
    auto file = TextFile();
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    OpContext context(cancel.getToken());
    try {
        LoadText(file, Config::object(), false, &context);
        FAIL() << "cancelled text load succeeded";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    EXPECT_EQ(LoadText(file)->CreateReader(nullptr)->Count(), 5);
}

TEST_P(TextAvocetLoaderTest, RoutesSyncAndAsyncSourcesWithoutEntryDownloads) {
    for (const bool async : {false, true}) {
        auto file = TextFile();
        auto source = folly::coro::blockingWait(OpenPackedIndexStream(
            last_input_.lock(), 0, 6, async, proto::common::LoadPriority::LOW));
        ASSERT_TRUE(
            std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                source.reader));
        storage::LoadOptions options;
        options.params = TextParams();
        options.params.erase(AVOCET_BUILD_MODE);
        auto reader = LoaderRegistry::Instance()
                          .Lookup(families::kText)
                          .Load({OpenedIndexSource{std::move(source)},
                                 options,
                                 TestIndexCacheConfig()})
                          ->CreateReader(nullptr);
        EXPECT_EQ(dynamic_cast<ITextMatchReader&>(*reader)
                      .MatchQuery("QUICK", 1)
                      .count(),
                  3);
    }
}

TEST_P(TextAvocetLoaderTest, CancellationDuringPayloadReadAllowsFreshLoad) {
    auto file = TextFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    folly::CancellationSource cancel;
    OpContext context(cancel.getToken());
    bool read = false;
    input->on_read = [&] {
        read = true;
        cancel.requestCancellation();
    };
    try {
        LoadText(file, Config::object(), false, &context);
        FAIL() << "load ignored cancellation after payload I/O began";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    EXPECT_TRUE(read);
    input->on_read = {};
    EXPECT_EQ(LoadText(file)->CreateReader(nullptr)->Count(), 5);
}

TEST_P(TextAvocetLoaderTest, DamagedPositionsDiscardMmapStaging) {
    auto root = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "text-native-load-XXXXXX",
        "test");
    auto file = TextFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at = std::get<storage::PlainEntrySource>(
                            file->Directory().At(AVOCET_POSITIONS).source)
                            .remote_offset;
    try {
        auto reader = LoadText(file, {{MMAP_FILE_PATH, root->Path()}}, true)
                          ->CreateReader(nullptr);
        dynamic_cast<ITextMatchReader&>(*reader).PhraseMatchQuery("quick quick",
                                                                  0);
        FAIL() << "damaged position header was accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    input->corrupt_at.reset();
    auto reader = LoadText(file, {{MMAP_FILE_PATH, root->Path()}}, true)
                      ->CreateReader(nullptr);
    EXPECT_EQ(dynamic_cast<ITextMatchReader&>(*reader)
                  .PhraseMatchQuery("quick quick", 0)
                  .count(),
              1);
}

TEST_P(TextAvocetLoaderTest, DefaultAnalyzerValidatesExtraInfoBeforeWriting) {
    auto params = TextParams();
    params["analyzer_params"] = "";
    auto& registry =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance();
    for (const auto extra : {"[", "[]", "42"}) {
        params["analyzer_extra_info"] = extra;
        auto builder = registry.Create(families::kText, params);
        try {
            std::move(*builder).Build({});
            FAIL() << "invalid analyzer extra metadata was accepted: " << extra;
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }
    for (const auto extra : {"", "{}"}) {
        params["analyzer_extra_info"] = extra;
        auto builder = registry.Create(families::kText, params);
        auto artifact = std::move(*builder).Build({});
        auto output = std::make_shared<MemoryOutputStream>();
        LoaderTestWriter writer(output);
        artifact->Serialize(writer);
        writer.Finish();
        auto file = storage::PackedIndexFile::Open(
            std::make_shared<LoaderMemoryInput>(output));
        auto reader =
            LoadText(file, {{INDEX_NUM_ROWS_KEY, 0}})->CreateReader(nullptr);
        EXPECT_EQ(reader->Count(), 0);
        EXPECT_EQ(dynamic_cast<ITextMatchReader&>(*reader)
                      .MatchQuery("word", 1)
                      .count(),
                  0);
    }
}

// Reuse the packed-file fault injection across both native modes.
class NgramAvocetLoaderTest : public InvertedAvocetLoaderTest {
 protected:
    Config
    NgramParams(bool projected = false) const {
        Config params{{FIELD_ID, 1},
                      {"field_type", DataType::VARCHAR},
                      {"nested", false},
                      {MIN_GRAM, 2},
                      {MAX_GRAM, 3},
                      {SCALAR_INDEX_ENGINE_VERSION, 6},
                      {AVOCET_BUILD_MODE, GetParam()},
                      {INDEX_NUM_ROWS_KEY, 5}};
        if (projected) {
            params["field_type"] = DataType::JSON;
            params["value_type"] = DataType::VARCHAR;
            params[INDEX_TYPE] = NGRAM_INDEX_TYPE;
            params[JSON_PATH] = "/x";
            params[JSON_CAST_TYPE] = "VARCHAR";
        }
        return params;
    }
    std::shared_ptr<storage::PackedIndexFile>
    NgramFile(const Config& overrides = Config::object(),
              std::optional<std::string> null_bytes = std::nullopt,
              bool projected = false,
              size_t rows = 5) {
        storage::ArtifactPtr artifact;
        const auto params = NgramParams(projected);
        if (projected) {
            auto builder =
                BuilderRegistry<
                    ScalarBuildInput<JsonProjectedString>>::Instance()
                    .Create(families::kNgram, params);
            using State = JsonProjectedStringState;
            const JsonProjectedString values[] = {{"", State::FieldNull},
                                                  {"", State::NoValue},
                                                  {"", State::NoValue},
                                                  {"", State::Value},
                                                  {"猫咪abc", State::Value}};
            const ScalarBuildBatch<JsonProjectedString> batch{values, {}};
            artifact = std::move(*builder).Build({{&batch, 1}});
            artifact = std::make_unique<JsonProjectedIndexArtifact>(
                std::move(artifact),
                "/x",
                JsonCastType::FromString("VARCHAR"),
                5,
                std::vector<size_t>{0, 1},
                false);
        } else {
            auto builder =
                BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                    .Create(families::kNgram, params);
            const std::string_view values[] = {std::string_view("ab\0cd", 5),
                                               "猫咪abc",
                                               "ignored",
                                               "",
                                               "xyzabc"};
            const bool valid[] = {true, true, false, true, true};
            const ScalarBuildBatch<std::string_view> batch{
                {values, rows}, ValidityView::FromExpanded(valid)};
            artifact = std::move(*builder).Build({{&batch, 1}});
        }
        auto output = std::make_shared<MemoryOutputStream>();
        LoaderTestWriter writer(output);
        writer.null_bytes = std::move(null_bytes);
        artifact->Serialize(writer);
        writer.RewriteMetadata(overrides);
        writer.Finish();
        auto input = std::make_shared<LoaderMemoryInput>(output);
        last_input_ = input;
        return storage::PackedIndexFile::Open(std::move(input));
    }
    IndexPtr
    LoadNgram(std::shared_ptr<storage::PackedIndexFile> file,
              const Config& overrides = Config::object(),
              bool mmap = false,
              OpContext* context = nullptr,
              bool projected = false) {
        storage::LoadOptions options;
        options.params = NgramParams(projected);
        options.params.erase(AVOCET_BUILD_MODE);
        options.params.erase(MIN_GRAM);
        options.params.erase(MAX_GRAM);
        options.params.merge_patch(overrides);
        if (projected)
            options.params =
                AnnotateJsonProjectionCompleteness(std::move(options.params),
                                                   file->Directory(),
                                                   file->IndexMeta());
        options.enable_mmap = mmap;
        options.op_ctx = context;
        return LoaderRegistry::Instance()
            .Lookup(families::kNgram)
            .Load({OpenedIndexSource{PackedIndexSource{std::move(file)}},
                   options,
                   TestIndexCacheConfig()});
    }
    void
    BrokenNgram(std::shared_ptr<storage::PackedIndexFile> file,
                const Config& params = Config::object(),
                ErrorCode code = DataFormatBroken) {
        try {
            LoadNgram(std::move(file), params)->CreateReader(nullptr)->Count();
            FAIL() << "invalid native Ngram accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
        }
    }
};

TEST_P(NgramAvocetLoaderTest, HostDataEvictsWithoutReopeningAvocet) {
    for (const bool mmap : {false, true}) {
        auto file = NgramFile();
        auto input = last_input_.lock();
        storage::LoadOptions options;
        options.params = NgramParams();
        options.enable_mmap = mmap;
        auto cache = TestIndexCacheConfig();
        cache.meta.support_eviction = true;
        cache.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        auto index = std::dynamic_pointer_cast<NgramIndex>(
            LoaderRegistry::Instance()
                .Lookup(families::kNgram)
                .Load({OpenedIndexSource{PackedIndexSource{file}},
                       options,
                       cache}));
        ASSERT_NE(index, nullptr);
        auto init = LoaderTestAccess::InitializationSlot(*index);
        auto data = LoaderTestAccess::HostDataSlot(*index);
        ASSERT_NE(data, nullptr);
        EXPECT_FALSE(init->IsCached(0));
        EXPECT_FALSE(data->IsCached(0));
        auto reader = index->CreateReader(nullptr);
        auto* nulls = dynamic_cast<INullReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        EXPECT_TRUE(nulls->IsNull()[2]);
        EXPECT_FALSE(data->ManualEvict(0));
        reader.reset();
        auto init_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        const auto* original = init_pin->get_ith_cell(0);
        EXPECT_TRUE(original->data_.valid_bitmap_.empty());
        const auto init_bytes = init->size_of_cell(0);
        EXPECT_GT(data->size_of_cell(0).memory_bytes, sizeof(NgramIndexData));
        EXPECT_TRUE(data->ManualEvict(0));
        EXPECT_FALSE(data->IsCached(0));
        EXPECT_TRUE(init->IsCached(0));
        init_pin.reset();

        reader = index->CreateReader(nullptr);
        nulls = dynamic_cast<INullReader*>(reader.get());
        input->fail_reads = true;
        EXPECT_THROW(nulls->IsNull(), SegcoreError);
        input->fail_reads = false;
        std::vector<std::pair<size_t, size_t>> reads;
        input->observe_read = [&](size_t offset, size_t bytes) {
            reads.emplace_back(offset, bytes);
        };
        EXPECT_TRUE(nulls->IsNull()[2]);
        input->observe_read = {};
        ASSERT_FALSE(reads.empty());
        const auto header =
            std::get<storage::PlainEntrySource>(
                file->Directory().At(AVOCET_INDEX_DIRECTORY).source)
                .remote_offset;
        const auto& offsets = file->Directory().At(INDEX_NULL_OFFSET);
        const auto offset_start =
            std::get<storage::PlainEntrySource>(offsets.source).remote_offset;
        for (const auto& [offset, bytes] : reads) {
            EXPECT_TRUE(
                (offset == header && bytes <= 68) ||
                (offset >= offset_start && bytes <= offsets.plaintext_size &&
                 offset - offset_start <= offsets.plaintext_size - bytes));
        }
        auto next_pin =
            cachinglayer::SemiInlineGet(init->PinCells(nullptr, {0}));
        EXPECT_EQ(next_pin->get_ith_cell(0), original);
        EXPECT_EQ(init->size_of_cell(0).memory_bytes, init_bytes.memory_bytes);
        TargetBitmap hits(5, true);
        dynamic_cast<INgramReader&>(*reader).Candidates(
            "abc", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.count(), 2);
        EXPECT_TRUE(hits[1]);
        EXPECT_TRUE(hits[4]);
        index.reset();
        EXPECT_TRUE(nulls->IsNull()[2]);
    }
}

TEST_P(NgramAvocetLoaderTest, JsonExistenceRetainsIndependentHostPin) {
    auto file = NgramFile(Config::object(), std::nullopt, true);
    storage::LoadOptions options;
    options.params = AnnotateJsonProjectionCompleteness(
        NgramParams(true), file->Directory(), file->IndexMeta());
    auto cache = TestIndexCacheConfig();
    cache.meta.support_eviction = true;
    auto index =
        LoaderRegistry::Instance()
            .Lookup(families::kNgram)
            .Load({OpenedIndexSource{PackedIndexSource{file}}, options, cache});
    auto projected = std::dynamic_pointer_cast<JsonPathIndex>(index);
    ASSERT_NE(projected, nullptr);
    auto child = std::dynamic_pointer_cast<NgramIndex>(
        LoaderTestAccess::ChildIndex(*projected));
    ASSERT_NE(child, nullptr);
    auto data = LoaderTestAccess::HostDataSlot(*child);
    auto reader = index->CreateReader(nullptr);
    auto* json = dynamic_cast<IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    EXPECT_EQ(json->Exists("/x").count(), 3);
    EXPECT_FALSE(data->ManualEvict(0));
    reader.reset();
    EXPECT_TRUE(data->ManualEvict(0));
    reader = index->CreateReader(nullptr);
    json = dynamic_cast<IJsonIndexReader*>(reader.get());
    EXPECT_EQ(json->Exists("/x").count(), 3);
    auto resolved = json->Resolve("/x", JsonCastType::FromString("VARCHAR"));
    auto* ngram = dynamic_cast<const INgramReader*>(resolved.get());
    ASSERT_NE(ngram, nullptr);
    TargetBitmap hits(5, true);
    ngram->Candidates("abc", PatternOp::InnerMatch, hits);
    EXPECT_EQ(hits.count(), 1);
    EXPECT_TRUE(hits[4]);
}

TEST_P(NgramAvocetLoaderTest, RetainsInitializedHandleWithHostAccounting) {
    CheckNativeInitialization<NgramIndex>(
        NgramFile(), NgramParams(), families::kNgram);
}

TEST_P(NgramAvocetLoaderTest, AwaitsNativeEngineOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<NgramIndexLoader>(
                        NgramFile(),
                        NgramParams(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(
                                std::get<std::shared_ptr<
                                    avocet::InvertedIndex<avocet::Utf8>>>(
                                    storage.engine_)
                                    ->Count(),
                                5);
                        });
                }
}
TEST_P(NgramAvocetLoaderTest, AwaitsNullSidecarOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    CheckReadAwait<NgramIndexLoader>(
                        NgramFile(),
                        NgramParams(),
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(
                                std::get<std::shared_ptr<
                                    avocet::InvertedIndex<avocet::Utf8>>>(
                                    storage.engine_)
                                    ->Count(),
                                5);
                        },
                        INDEX_NULL_OFFSET);
                }
}
TEST_P(NgramAvocetLoaderTest, AwaitsProjectedSidecarsOnCallerExecutor) {
    for (bool mmap : {false, true})
        for (bool fail : {false, true})
            for (bool cancel : {false, true})
                for (bool inherited : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << "mmap=" << mmap << " fail=" << fail
                                 << " cancel=" << cancel
                                 << " inherited=" << inherited);
                    auto file = NgramFile(Config::object(), std::nullopt, true);
                    const auto params =
                        AnnotateJsonProjectionCompleteness(NgramParams(true),
                                                           file->Directory(),
                                                           file->IndexMeta());
                    CheckReadAwait<NgramIndexLoader>(
                        std::move(file),
                        params,
                        mmap,
                        fail,
                        cancel,
                        inherited,
                        [](const auto& storage) {
                            EXPECT_EQ(
                                std::get<std::shared_ptr<
                                    avocet::InvertedIndex<avocet::Utf8>>>(
                                    storage.engine_)
                                    ->Count(),
                                5);
                        },
                        INDEX_NON_EXIST_OFFSET_FILE_NAME);
                }
}
TEST_P(NgramAvocetLoaderTest, PersistedBoundsQueriesSurviveOwners) {
    for (const bool mmap : {false, true}) {
        auto file = NgramFile();
        auto input = RequireAsyncInspection(*file);
        auto index = LoadNgram(file, Config::object(), mmap);
        auto reader = index->CreateReader(nullptr);
        EXPECT_GT(input->async_prefix_reads, 0);
        input.reset();
        file.reset();
        index.reset();
        EXPECT_EQ(reader->Count(), 5);
        const auto& query = dynamic_cast<const INgramReader&>(*reader);
        EXPECT_FALSE(query.CanHandle("a", PatternOp::InnerMatch));
        EXPECT_TRUE(query.CandidatesAreExact("abc", PatternOp::InnerMatch));
        EXPECT_FALSE(query.CandidatesAreExact("abcd", PatternOp::InnerMatch));
        for (const auto& [term, expected] :
             std::vector<std::pair<std::string, size_t>>{
                 {std::string("b\0c", 3), 0}, {"猫咪", 1}, {"xyza", 4}}) {
            TargetBitmap hits(5, true);
            query.Candidates(term, PatternOp::InnerMatch, hits);
            EXPECT_EQ(hits.count(), 1);
            EXPECT_TRUE(hits[expected]);
        }
        const auto nulls = dynamic_cast<const INullReader&>(*reader).IsNull();
        EXPECT_EQ(nulls.count(), 1);
        EXPECT_TRUE(nulls[2]);
    }
}

TEST_P(NgramAvocetLoaderTest, RejectsPersistedMetadataDamage) {
    for (const auto& meta :
         {Config{{MIN_GRAM, nullptr}},
          Config{{MIN_GRAM, "2"}},
          Config{{MIN_GRAM, 0}},
          Config{{MAX_GRAM, -1}},
          Config{{MAX_GRAM, 1}},
          Config{{MAX_GRAM, true}},
          Config{{"ngram_avg_row_size", nullptr}},
          Config{{"ngram_avg_row_size", -1}},
          Config{{"ngram_avg_row_size", 1.5}},
          Config{{INVERTED_ENGINE, "tantivy"}},
          Config{{SCALAR_INDEX_ENGINE_VERSION, 5}},
          Config{{HAS_NULL, false}},
          Config{{FILE_NAMES, Config::array({AVOCET_DICTIONARY})}}}) {
        SCOPED_TRACE(meta.dump());
        BrokenNgram(NgramFile(meta));
    }
}

TEST_P(NgramAvocetLoaderTest, RejectsRuntimeConflicts) {
    auto file = NgramFile();
    for (const auto& params :
         {Config{{SCALAR_INDEX_ENGINE_VERSION, 5}},
          Config{{SCALAR_INDEX_ENGINE_VERSION, 7}},
          Config{{MIN_GRAM, 1}},
          Config{{MAX_GRAM, 4}},
          Config{{INDEX_NUM_ROWS_KEY, 4}},
          Config{{AVOCET_BUILD_MODE,
                  std::string_view(GetParam()) == AVOCET_TEST_BACKEND_ID
                      ? "resident"
                      : AVOCET_TEST_BACKEND_ID}},
          Config{{TANTIVY_INDEX_VERSION, 7}}}) {
        if (!kHasAdditionalAvocetBackend && params.contains(AVOCET_BUILD_MODE))
            continue;
        SCOPED_TRACE(params.dump());
        BrokenNgram(file, params);
    }
    EXPECT_EQ(
        LoadNgram(
            file,
            {{MIN_GRAM, "2"}, {MAX_GRAM, 3}, {AVOCET_BUILD_MODE, GetParam()}})
            ->CreateReader(nullptr)
            ->Count(),
        5);
}

TEST_P(NgramAvocetLoaderTest, RejectsNullDamageAndPreservesReadFailure) {
    BrokenNgram(NgramFile(Config::object(), std::string(1, '\0')));
    for (const auto offsets : {std::vector<size_t>{2, 2},
                               std::vector<size_t>{5},
                               std::vector<size_t>{3, 2}}) {
        BrokenNgram(
            NgramFile(Config::object(),
                      std::string(reinterpret_cast<const char*>(offsets.data()),
                                  offsets.size() * sizeof(size_t))));
    }
    auto file = NgramFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at = std::get<storage::PlainEntrySource>(
                            file->Directory().At(INDEX_NULL_OFFSET).source)
                            .remote_offset;
    BrokenNgram(file);
    input->corrupt_at.reset();
    input->fail_reads = true;
    BrokenNgram(file, Config::object(), FileReadFailed);
    input->fail_reads = false;
    EXPECT_EQ(LoadNgram(file)->CreateReader(nullptr)->Count(), 5);
}

TEST_P(NgramAvocetLoaderTest, CancellationDuringReadAllowsFreshLoad) {
    auto file = NgramFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    for (const bool before : {false, true}) {
        folly::CancellationSource cancel;
        OpContext context(cancel.getToken());
        if (before)
            cancel.requestCancellation();
        else
            input->on_read = [&] { cancel.requestCancellation(); };
        try {
            LoadNgram(file, Config::object(), false, &context);
            FAIL() << "cancelled Ngram load succeeded";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        input->on_read = {};
        EXPECT_EQ(LoadNgram(file)->CreateReader(nullptr)->Count(), 5);
    }
}

TEST_P(NgramAvocetLoaderTest, RoutesSyncAndAsyncSourcesWithoutEntryDownloads) {
    for (const bool async : {false, true}) {
        auto file = NgramFile();
        auto source = folly::coro::blockingWait(OpenPackedIndexStream(
            last_input_.lock(), 0, 6, async, proto::common::LoadPriority::LOW));
        ASSERT_TRUE(
            std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                source.reader));
        storage::LoadOptions options;
        options.params = NgramParams();
        auto reader = LoaderRegistry::Instance()
                          .Lookup(families::kNgram)
                          .Load({OpenedIndexSource{std::move(source)},
                                 options,
                                 TestIndexCacheConfig()})
                          ->CreateReader(nullptr);
        TargetBitmap hits(5, true);
        dynamic_cast<const INgramReader&>(*reader).Candidates(
            "abc", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.count(), 2);
    }
}

TEST_P(NgramAvocetLoaderTest, JsonExistenceAndNullRemainIndependent) {
    auto file = NgramFile(Config::object(), std::nullopt, true);
    auto reader = LoadNgram(file, Config::object(), false, nullptr, true)
                      ->CreateReader(nullptr);
    const auto& json = dynamic_cast<const IJsonIndexReader&>(*reader);
    const auto exists = json.Exists("/x");
    EXPECT_EQ(exists.count(), 3);
    EXPECT_FALSE(exists[0]);
    EXPECT_FALSE(exists[1]);
    EXPECT_TRUE(exists[2]);
    const auto resolved =
        json.Resolve("/x", JsonCastType::FromString("VARCHAR"));
    ASSERT_TRUE(resolved);
    const auto nulls =
        dynamic_cast<const INullReader&>(*resolved.get()).IsNull();
    EXPECT_EQ(nulls.count(), 1);
    EXPECT_TRUE(nulls[0]);
    TargetBitmap hits(5, true);
    dynamic_cast<const INgramReader&>(*resolved.get())
        .Candidates("猫咪", PatternOp::InnerMatch, hits);
    EXPECT_EQ(hits.count(), 1);
    EXPECT_TRUE(hits[4]);
}

TEST_P(NgramAvocetLoaderTest, EmptyArtifactKeepsZeroRowDomain) {
    for (const bool mmap : {false, true}) {
        auto file = NgramFile(Config::object(), std::nullopt, false, 0);
        auto reader = LoadNgram(file, {{INDEX_NUM_ROWS_KEY, 0}}, mmap)
                          ->CreateReader(nullptr);
        EXPECT_EQ(reader->Count(), 0);
        TargetBitmap hits(0, true);
        dynamic_cast<const INgramReader&>(*reader).Candidates(
            "abc", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.size(), 0);
        EXPECT_EQ(dynamic_cast<const INullReader&>(*reader).IsNull().size(), 0);
    }
}

TEST_P(NgramAvocetLoaderTest, DamagedDictionaryDiscardsMmapStaging) {
    auto root = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "ngram-native-load-XXXXXX",
        "test");
    auto file = NgramFile();
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at = std::get<storage::PlainEntrySource>(
                            file->Directory().At(AVOCET_DICTIONARY).source)
                            .remote_offset;
    try {
        auto reader = LoadNgram(file, {{MMAP_FILE_PATH, root->Path()}}, true)
                          ->CreateReader(nullptr);
        TargetBitmap hits(5, true);
        dynamic_cast<const INgramReader&>(*reader).Candidates(
            "ab", PatternOp::InnerMatch, hits);
        FAIL() << "damaged dictionary was accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    input->corrupt_at.reset();
    {
        auto reader = LoadNgram(file, {{MMAP_FILE_PATH, root->Path()}}, true)
                          ->CreateReader(nullptr);
        TargetBitmap hits(5, true);
        dynamic_cast<const INgramReader&>(*reader).Candidates(
            "ab", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.count(), 3);
    }
    EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
}

TEST_P(NgramAvocetLoaderTest, RejectsJsonExistenceCrcDamage) {
    auto file = NgramFile(Config::object(), std::nullopt, true);
    auto input = last_input_.lock();
    ASSERT_NE(input, nullptr);
    input->corrupt_at =
        std::get<storage::PlainEntrySource>(
            file->Directory().At(INDEX_NON_EXIST_OFFSET_FILE_NAME).source)
            .remote_offset;
    try {
        LoadNgram(file, Config::object(), false, nullptr, true)
            ->CreateReader(nullptr)
            ->Count();
        FAIL() << "damaged JSON existence sidecar was accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    input->corrupt_at.reset();
    EXPECT_EQ(LoadNgram(file, Config::object(), false, nullptr, true)
                  ->CreateReader(nullptr)
                  ->Count(),
              5);
}

TEST_P(NgramAvocetLoaderTest, RejectsPositionedTextComponents) {
    auto params = NgramParams();
    params["field_name"] = "text";
    auto builder =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Create(
            families::kText, params);
    auto artifact = std::move(*builder).Build({});
    auto output = std::make_shared<MemoryOutputStream>();
    LoaderTestWriter writer(output);
    artifact->Serialize(writer);
    writer.PutMeta(MIN_GRAM, 2);
    writer.PutMeta(MAX_GRAM, 3);
    writer.PutMeta("ngram_avg_row_size", 0);
    writer.Finish();
    auto file = storage::PackedIndexFile::Open(
        std::make_shared<LoaderMemoryInput>(output));
    BrokenNgram(file, {{INDEX_NUM_ROWS_KEY, 0}});
}

TEST_P(NgramAvocetLoaderTest, VersionFiveLoadsButCannotBecomeNative) {
    auto params = NgramParams();
    params[SCALAR_INDEX_ENGINE_VERSION] = 5;
    params.erase(AVOCET_BUILD_MODE);
    auto builder =
        BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Create(
            families::kNgram, params);
    const std::string_view value = "abc";
    const ScalarBuildBatch<std::string_view> batch{{&value, 1}, {}};
    auto artifact = std::move(*builder).Build({{&batch, 1}});
    auto output = std::make_shared<MemoryOutputStream>();
    LoaderTestWriter writer(output);
    artifact->Serialize(writer);
    writer.Finish();
    for (const bool async : {false, true}) {
        for (const int version : {5, 6}) {
            auto source = folly::coro::blockingWait(OpenPackedIndexStream(
                std::make_shared<LoaderMemoryInput>(output),
                0,
                5,
                async,
                proto::common::LoadPriority::HIGH));
            storage::LoadOptions options;
            options.params = params;
            options.params[INDEX_NUM_ROWS_KEY] = 1;
            options.params[SCALAR_INDEX_ENGINE_VERSION] = version;
            try {
                auto cache = TestIndexCacheConfig();
                cache.meta.support_eviction = true;
                auto index = LoaderRegistry::Instance()
                                 .Lookup(families::kNgram)
                                 .Load({OpenedIndexSource{std::move(source)},
                                        options,
                                        cache});
                auto reader = index->CreateReader(nullptr);
                ASSERT_EQ(version, 5)
                    << "Tantivy file accepted as native Ngram";
                TargetBitmap hits(1, true);
                dynamic_cast<const INgramReader&>(*reader).Candidates(
                    "abc", PatternOp::InnerMatch, hits);
                EXPECT_EQ(hits.count(), 1);
                reader.reset();
                auto typed = std::dynamic_pointer_cast<NgramIndex>(index);
                ASSERT_NE(typed, nullptr);
                auto slot = LoaderTestAccess::TantivyReaderSlot(*typed);
                EXPECT_EQ(slot->TryBorrowCell(0), nullptr);
                EXPECT_TRUE(slot->ManualEvict(0));
                EXPECT_FALSE(slot->IsCached(0));
                reader = index->CreateReader(nullptr);
                reader->Prefetch();
                EXPECT_TRUE(slot->IsCached(0));
            } catch (const SegcoreError& error) {
                EXPECT_EQ(version, 6);
                EXPECT_EQ(error.get_error_code(), DataFormatBroken);
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    Modes,
    NgramAvocetLoaderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestBackendIds()));

INSTANTIATE_TEST_SUITE_P(
    Modes,
    TextAvocetLoaderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestBackendIds()));

INSTANTIATE_TEST_SUITE_P(
    Modes,
    InvertedAvocetLoaderTest,
    ::testing::ValuesIn(milvus::index::test::AvocetTestBackendIds()));
}  // namespace
}  // namespace milvus::index::test
