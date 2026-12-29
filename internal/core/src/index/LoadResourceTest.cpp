// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <algorithm>
#include <cstring>
#include <thread>
#include <filesystem>
#include <arrow/filesystem/localfs.h>
#include <roaring/roaring.hh>
#include "folly/ScopeGuard.h"
#include "index/LoadResource.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/scalar/bitmap/BitmapIndexArtifact.h"
#include "index/scalar/bitmap/BitmapIndexLoader.h"
#include "index/test_utils/TestArtifactIO.h"
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"
#include "monitor/Monitor.h"
#include "index/scalar/spatial/RTreeIndexReader.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/FileWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "cachinglayer/LoadAdmissionMetrics.h"
#include "cachinglayer/LoadOverheadController.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/LocalChunkManager.h"
#include "storage/PluginLoader.h"
#include "storage/Util.h"
#include "storage/LoadConfig.h"
#include "segcore/indexing/SealedIndexLoader.h"
#include "segcore/Types.h"
#include "segcore/SegmentLoadInfo.h"
#include "test_utils/PlannerCipherPlugin.h"
#include "test_utils/AsyncLoadTestUtils.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index {
namespace {
struct ResourceFixture {
    std::shared_ptr<storage::LocalDirectory> root =
        storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "resource-test-XXXXXX",
            "resource estimate test");
    storage::FileManagerContext context;
    ResourceFixture() {
        auto config = std::make_shared<milvus_storage::api::Properties>();
        (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*config)[PROPERTY_FS_ROOT_PATH] = std::string(root->Path());
        context =
            storage::FileManagerContext(storage::FieldDataMeta{1, 2, 3, 101},
                                        storage::IndexMeta{3, 101, 1000, 10000},
                                        storage::CreateChunkManager(config),
                                        storage::InitArrowFileSystem(config));
    }
    std::string
    WritePacked(const std::map<std::string, std::vector<uint8_t>>& entries,
                const Config& metadata = Config::object(),
                std::shared_ptr<storage::plugin::ICipherPlugin> cipher = {}) {
        storage::MemFileManagerImpl manager(context);
        const auto path = manager.GetRemoteIndexObjectPrefix() + "/resource.v3";
        std::unique_ptr<storage::IndexEntryWriter> writer;
        if (cipher) {
            auto status = context.fs->CreateDir(
                manager.GetRemoteIndexObjectPrefix(), true);
            EXPECT_TRUE(status.ok());
            writer = std::make_unique<storage::IndexEntryEncryptedLocalWriter>(
                path,
                context.fs,
                cipher,
                7,
                context.fieldDataMeta.collection_id,
                root->Path(),
                storage::kStreamSliceAlignment);
        } else {
            writer = manager.CreateIndexEntryWriterUnified(path);
        }
        for (const auto& [name, data] : entries) {
            writer->WriteEntry(name, data.data(), data.size());
        }
        for (auto it = metadata.begin(); it != metadata.end(); ++it) {
            writer->PutMeta(it.key(), it.value());
        }
        writer->Finish();
        return path;
    }
    uint64_t
    Size(const std::string& path) {
        return context.fs->GetFileInfo(path).ValueOrDie().size();
    }
};

std::map<std::string, std::string>
V3Params(const std::string& type) {
    return {{INDEX_TYPE, type}, {SCALAR_INDEX_ENGINE_VERSION, "3"}};
}

class RecordingOpenFileSystem : public arrow::fs::LocalFileSystem {
 public:
    explicit RecordingOpenFileSystem(std::shared_ptr<arrow::fs::FileSystem> fs)
        : fs_(std::move(fs)) {
    }
    std::string
    type_name() const override {
        return injected_input ? "metadata_test" : "local";
    }
    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        ++sync_opens;
        return OpenTrackedFile(path);
    }
    arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFileAsync(const std::string& path) override {
        ++async_opens;
        return arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>::
            MakeFinished(OpenTrackedFile(path));
    }
    int sync_opens{0};
    int async_opens{0};
    std::shared_ptr<milvus::test::AsyncTrackingRandomAccessFile> input;
    std::shared_ptr<arrow::io::RandomAccessFile> injected_input;

 private:
    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenTrackedFile(const std::string& path) {
        if (injected_input)
            return injected_input;
        ARROW_ASSIGN_OR_RAISE(auto file, fs_->OpenInputFile(path));
        ARROW_ASSIGN_OR_RAISE(const auto size, file->GetSize());
        ARROW_ASSIGN_OR_RAISE(auto bytes, file->ReadAt(0, size));
        input = std::make_shared<milvus::test::AsyncTrackingRandomAccessFile>(
            std::vector<uint8_t>(bytes->data(), bytes->data() + bytes->size()));
        return input;
    }

    std::shared_ptr<arrow::fs::FileSystem> fs_;
};

class MetadataChunkManager : public storage::LocalChunkManager {
 public:
    using LocalChunkManager::LocalChunkManager;
    uint64_t
    Size(const std::string& path) override {
        ++size_calls;
        return LocalChunkManager::Size(path);
    }
    uint64_t
    Read(const std::string& path, void* data, uint64_t bytes) override {
        return Read(path, 0, data, bytes);
    }
    uint64_t
    Read(const std::string& path,
         uint64_t offset,
         void* data,
         uint64_t bytes) override {
        const auto count = LocalChunkManager::Read(path, offset, data, bytes);
        if (after_read)
            after_read();
        return count;
    }
    std::atomic<size_t> size_calls{0};
    std::function<void()> after_read;
};
}  // namespace

class IndexMetadataContextTest : public ::testing::Test {
 protected:
    segcore::LoadIndexInfo
    Persist(bool packed) {
        segcore::LoadIndexInfo info{};
        info.field_type = DataType::INT64;
        info.element_type = DataType::NONE;
        info.field_id = 101;
        info.num_rows = 1;
        info.index_engine_version = 3;
        info.warmup_policy = "disable";
        info.index_params = {{INDEX_TYPE, HYBRID_INDEX_TYPE},
                             {SCALAR_INDEX_ENGINE_VERSION, packed ? "3" : "1"}};
        if (packed) {
            info.index_files = {fixture.WritePacked(
                {{"index_data", std::vector<uint8_t>(8)}},
                {{INDEX_TYPE,
                  static_cast<uint8_t>(ScalarIndexType::STLSORT)}})};
            info.index_size = fixture.Size(info.index_files.front());
        } else {
            storage::MemFileManagerImpl manager(fixture.context);
            BinarySet payload;
            payload.Append(INDEX_TYPE,
                           std::shared_ptr<uint8_t[]>(new uint8_t[1]{
                               static_cast<uint8_t>(ScalarIndexType::STLSORT)}),
                           1);
            payload.Append(
                "index_data", std::shared_ptr<uint8_t[]>(new uint8_t[8]()), 8);
            EXPECT_TRUE(manager.AddFile(payload));
            for (const auto& [path, size] :
                 manager.GetRemotePathsToFileSize()) {
                info.index_files.push_back(path);
                info.index_size += size;
            }
        }
        return info;
    }

    static void
    ExpectCancelled(const std::function<void()>& run) {
        try {
            run();
            FAIL() << "expected metadata cancellation";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
    }

    void
    Construct(const segcore::LoadIndexInfo& info,
              OpContext& ctx,
              bool resource_only = false) {
        if (resource_only) {
            if (fixture.context.use_async_load.value_or(false) &&
                info.index_params.at(SCALAR_INDEX_ENGINE_VERSION) == "1") {
                storage::LoadOptions options;
                options.estimated_bytes = info.index_size;
                options.params = Config(info.index_params);
                options.op_ctx = &ctx;
                auto estimate =
                    [&]() -> folly::coro::Task<LoadResourceRequest> {
                    auto source = co_await storage::V1RemoteSource::OpenAsync(
                        fixture.context,
                        info.index_files,
                        options,
                        storage::ArtifactStorageNamespace::Index,
                        storage::V1SourceLayout::DiskFiles);
                    co_return co_await LegacyScalarIndexLoadResourceAsync(
                        info.field_type, info.num_rows, *source, options);
                };
                folly::coro::blockingWait(folly::coro::co_withExecutor(
                    storage::ResolveLoadExecutor({}, ResolveLoadPriority(&ctx)),
                    estimate()));
                return;
            }
            ScalarIndexFileLoadResource(
                info.field_type,
                info.index_size,
                info.index_params,
                false,
                info.num_rows,
                info.index_files,
                fixture.context,
                storage::ArtifactStorageNamespace::Index,
                &ctx);
            return;
        }
        Config config(info.index_params);
        config["load_priority"] = 1;
        segcore::SealedIndexLoader translator(&info,
                                              tracer::TraceContext{},
                                              fixture.context,
                                              std::move(config),
                                              &ctx);
    }

    ResourceFixture fixture;
};

TEST_F(IndexMetadataContextTest, CancelledConstructionDoesNotOpenFiles) {
    for (bool packed : {false, true}) {
        const auto info = Persist(packed);
        auto fs = std::make_shared<RecordingOpenFileSystem>(fixture.context.fs);
        fixture.context.fs = fs;
        auto chunks =
            std::make_shared<MetadataChunkManager>(fixture.root->Path());
        fixture.context.chunkManagerPtr = chunks;
        for (bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message() << packed << "/" << async);
            fixture.context.use_async_load = async;
            folly::CancellationSource cancel;
            cancel.requestCancellation();
            OpContext ctx(cancel.getToken());
            ExpectCancelled([&] { Construct(info, ctx); });
            ExpectCancelled([&] { Construct(info, ctx, true); });
            EXPECT_EQ(fs->sync_opens + fs->async_opens, 0);
            EXPECT_EQ(chunks->size_calls.load(), 0);
        }
    }
}

TEST_F(IndexMetadataContextTest, LowPriorityMetadataWaitIsCancellable) {
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto previous_slots = budget.CapacitySlots();
    auto restore =
        folly::makeGuard([&] { budget.SetCapacitySlots(previous_slots); });
    budget.SetCapacitySlots(1);
    for (bool packed : {false, true}) {
        const auto info = Persist(packed);
        for (bool resource_only : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << packed << "/" << resource_only);
            fixture.context.use_async_load = true;
            auto held = folly::coro::blockingWait(
                budget.AcquireAsync({0, 1}, LoadSchedulingPriority::High));
            folly::CancellationSource cancel;
            OpContext ctx(cancel.getToken());
            ctx.runtime_load_priority = LoadSchedulingPriority::Low;
            if (!resource_only)
                ctx.runtime_load_priority.reset();
            const auto original_priority = ctx.runtime_load_priority;
            auto task = std::async(std::launch::async, [&] {
                Construct(info, ctx, resource_only);
            });
            auto release = folly::makeGuard([&] {
                cancel.requestCancellation();
                held.Release();
                task.wait();
            });
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            do {
                budget.UpdateMetrics();
                if (cachinglayer::monitor::
                            internal_load_admission_pending_requests_low
                                .Value() +
                        cachinglayer::monitor::
                            internal_load_admission_pending_requests_high
                                .Value() >
                    0)
                    break;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            } while (std::chrono::steady_clock::now() < deadline);
            EXPECT_EQ(cachinglayer::monitor::
                          internal_load_admission_pending_requests_low.Value(),
                      1);
            EXPECT_EQ(cachinglayer::monitor::
                          internal_load_admission_pending_requests_high.Value(),
                      0);
            cancel.requestCancellation();
            EXPECT_EQ(task.wait_for(std::chrono::seconds(2)),
                      std::future_status::ready);
            held.Release();
            release.dismiss();
            ExpectCancelled([&] { task.get(); });
            EXPECT_EQ(ctx.runtime_load_priority, original_priority);
        }
    }
}

TEST_F(IndexMetadataContextTest, SyncHybridCancellationDoesNotFallBack) {
    const auto info = Persist(false);
    fixture.context.use_async_load = false;
    auto chunks = std::make_shared<MetadataChunkManager>(fixture.root->Path());
    fixture.context.chunkManagerPtr = chunks;
    for (bool resource_only : {false, true}) {
        folly::CancellationSource cancel;
        OpContext ctx(cancel.getToken());
        chunks->after_read = [&] { cancel.requestCancellation(); };
        ExpectCancelled([&] { Construct(info, ctx, resource_only); });
        chunks->after_read = {};
    }
}

TEST_F(IndexMetadataContextTest, AsyncCancellationDrainsIssuedMetadataRead) {
    const auto original_fs = fixture.context.fs;
    for (bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        const auto info = Persist(packed);
        fixture.context.use_async_load = true;
        // The legacy selector is the first payload read during family selection.
        auto path = info.index_files.front();
        if (!packed) {
            for (const auto& file : info.index_files)
                if (std::filesystem::path(file).filename() == INDEX_TYPE)
                    path = file;
        }
        auto file = fixture.context.fs->OpenInputFile(path).ValueOrDie();
        const auto bytes =
            file->ReadAt(0, file->GetSize().ValueOrDie()).ValueOrDie();
        auto input = std::make_shared<milvus::test::ControlledDirectReadFile>(
            std::vector<uint8_t>(bytes->data(), bytes->data() + bytes->size()));
        input->SetAutoComplete(false);
        auto fs = std::make_shared<RecordingOpenFileSystem>(fixture.context.fs);
        fs->injected_input = input;
        fixture.context.fs = fs;
        folly::CancellationSource cancel;
        OpContext ctx(cancel.getToken());
        auto task =
            std::async(std::launch::async, [&] { Construct(info, ctx); });
        const bool started = input->WaitForCallCount(1);
        EXPECT_TRUE(started);
        cancel.requestCancellation();
        EXPECT_EQ(task.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        input->SetAutoComplete(true);
        if (started)
            input->Complete(0);
        ExpectCancelled([&] { task.get(); });
        EXPECT_EQ(input->DirectReadCalls().size(), 1);
        fixture.context.fs = original_fs;
    }
}

TEST(LegacyLoadResourceTest, SegmentMetadataPreservesFileAwareEstimates) {
    ResourceFixture fixture;
    storage::MemFileManagerImpl manager(fixture.context);
    BinarySet payload;
    payload.Append(
        "index_data", std::shared_ptr<uint8_t[]>(new uint8_t[4096]()), 4096);
    ASSERT_TRUE(manager.AddFile(payload));
    for (bool vector : {false, true}) {
        auto schema = std::make_shared<Schema>();
        const auto field =
            vector ? schema->AddDebugField(
                         "value", DataType::VECTOR_FLOAT, int64_t{4}, "L2")
                   : schema->AddDebugField("value", DataType::INT64);
        proto::segcore::SegmentLoadInfo metadata;
        metadata.set_collectionid(1);
        metadata.set_partitionid(2);
        metadata.set_segmentid(3);
        auto* index = metadata.add_index_infos();
        index->set_fieldid(field.get());
        index->set_indexid(1000);
        index->set_buildid(1000);
        index->set_index_version(10000);
        index->set_index_size(4096);
        index->set_num_rows(256);
        for (const auto& [path, size] : manager.GetRemotePathsToFileSize())
            index->add_index_file_paths(path);
        for (const auto& [key, value] : std::map<std::string, std::string>{
                 {INDEX_TYPE, vector ? "FLAT" : ASCENDING_SORT},
                 {METRIC_TYPE, "L2"},
                 {"mmap.enabled", "false"}}) {
            auto* param = index->add_index_params();
            param->set_key(key);
            param->set_value(value);
        }
        segcore::SegmentLoadInfo segment(metadata, schema);
        const auto infos = segment.GetFieldIndexInfos(field);
        ASSERT_EQ(infos.size(), 1);
        const auto& info = infos.front();
        const auto generic = IndexLoadResource(info.field_type,
                                               info.element_type,
                                               info.index_engine_version,
                                               info.index_size,
                                               info.index_params,
                                               info.enable_mmap,
                                               info.num_rows,
                                               info.dim);
        for (bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "vector=" << vector << " async=" << async);
            fixture.context.use_async_load = async;
            auto expected = generic;
            if (async) {
                storage::LoadOptions options;
                options.enable_mmap = info.enable_mmap;
                options.estimated_bytes = info.index_size;
                options.params = Config(info.index_params);
                auto estimate =
                    [&]() -> folly::coro::Task<LoadResourceRequest> {
                    auto source = co_await storage::V1RemoteSource::OpenAsync(
                        fixture.context, info.index_files, options);
                    if (vector) {
                        co_return co_await LegacyVectorFileLoadResourceAsync(
                            generic, false, options, *source);
                    }
                    co_return co_await LegacyScalarIndexLoadResourceAsync(
                        info.field_type, info.num_rows, *source, options);
                };
                expected =
                    folly::coro::blockingWait(folly::coro::co_withExecutor(
                        storage::ResolveLoadExecutor(
                            {}, proto::common::LoadPriority::HIGH),
                        estimate()));
                EXPECT_GT(expected.max_memory_cost, generic.max_memory_cost);
            } else if (!vector) {
                expected = ScalarIndexFileLoadResource(info.field_type,
                                                       info.index_size,
                                                       info.index_params,
                                                       info.enable_mmap,
                                                       info.num_rows,
                                                       info.index_files,
                                                       fixture.context)
                               .request;
            }
            segcore::SealedIndexLoader translator(&info,
                                                  tracer::TraceContext{},
                                                  fixture.context,
                                                  Config(info.index_params));
            const auto [resident, private_overhead, shared_overhead] =
                translator.EstimatedResources();
            const auto transient = private_overhead + shared_overhead;
            EXPECT_EQ(resident,
                      (cachinglayer::ResourceUsage(expected.final_memory_cost,
                                                   expected.final_disk_cost)));
            EXPECT_EQ(
                transient,
                (cachinglayer::ResourceUsage(
                    expected.max_memory_cost - expected.final_memory_cost,
                    2 * expected.max_disk_cost - expected.final_disk_cost)));
        }
    }
}

TEST(LegacyHybridResourceEstimate, ResolvesPersistedChildType) {
    using namespace milvus;
    using namespace milvus::index;
    ResourceFixture fixture;
    auto ctx = fixture.context;
    ctx.indexMeta.build_id = 5348301;
    storage::MemFileManagerImpl manager(ctx);
    auto cleanup = folly::makeGuard([&] {
        for (const auto& [path, size] : manager.GetRemotePathsToFileSize()) {
            ctx.chunkManagerPtr->Remove(path);
        }
    });
    constexpr uint64_t index_size = 1UL << 20;
    constexpr int64_t rows = 10001;
    for (const auto& [type, name] :
         {std::pair{ScalarIndexType::BITMAP, BITMAP_INDEX_TYPE},
          std::pair{ScalarIndexType::INVERTED, INVERTED_INDEX_TYPE},
          std::pair{ScalarIndexType::STLSORT, ASCENDING_SORT},
          std::pair{ScalarIndexType::MARISA, MARISA_TRIE}}) {
        // Use the same standalone binlog encoding as legacy HYBRID uploads.
        BinarySet binary_set;
        std::shared_ptr<uint8_t[]> data(new uint8_t[1]());
        data[0] = static_cast<uint8_t>(type);
        binary_set.Append(INDEX_TYPE, data, 1);
        // Async estimation inspects real legacy envelopes. Bitmap also reads
        // its cardinality/row metadata; the estimator never decodes postings.
        const auto bitmap_meta = Config{
            {BITMAP_INDEX_LENGTH, 2},
            {BITMAP_INDEX_NUM_ROWS,
             rows}}.dump();
        std::shared_ptr<uint8_t[]> meta_bytes(
            new uint8_t[bitmap_meta.size()]());
        std::memcpy(meta_bytes.get(), bitmap_meta.data(), bitmap_meta.size());
        binary_set.Append(BITMAP_INDEX_META, meta_bytes, bitmap_meta.size());
        std::shared_ptr<uint8_t[]> payload(new uint8_t[17]());
        std::fill_n(payload.get(), 17, uint8_t{42});
        binary_set.Append("index_data", payload, 17);
        ASSERT_TRUE(manager.AddFile(binary_set));
        ASSERT_EQ(manager.GetRemotePathsToFileSize().size(), 3);
        std::vector<std::string> async_files;
        std::string selector_path;
        for (const auto& [path, bytes] : manager.GetRemotePathsToFileSize()) {
            async_files.push_back(path);
            if (std::filesystem::path(path).filename() == INDEX_TYPE) {
                selector_path = path;
            }
        }
        ASSERT_FALSE(selector_path.empty());
        // Preserve the synchronous regression: resolving the child must not
        // open any engine payload while using the size-only estimate.
        const std::vector<std::string> sync_files{
            fixture.root->Path() + "/unread_index_payload", selector_path};
        for (const auto* version : {"1", "2", ""}) {
            std::map<std::string, std::string> params{
                {INDEX_TYPE, HYBRID_INDEX_TYPE}};
            if (*version != '\0') {
                params[SCALAR_INDEX_ENGINE_VERSION] = version;
            }
            auto child_params = params;
            child_params[INDEX_TYPE] = name;
            for (bool async : {false, true}) {
                ctx.use_async_load = async;
                for (bool mmap : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << name << " version=" << version
                                 << " async=" << async << " mmap=" << mmap);
                    LoadResourceRequest expected;
                    ScalarIndexLoadResources resources;
                    if (async) {
                        storage::LoadOptions options;
                        options.enable_mmap = mmap;
                        options.estimated_bytes = index_size;
                        options.params = Config(child_params);
                        options.params["field_type"] =
                            static_cast<int32_t>(DataType::INT64);
                        options.params["nested"] = false;
                        auto estimate = [&]() -> folly::coro::Task<void> {
                            auto source =
                                co_await storage::V1RemoteSource::OpenAsync(
                                    ctx,
                                    async_files,
                                    options,
                                    storage::ArtifactStorageNamespace::Index,
                                    storage::V1SourceLayout::DiskFiles);
                            expected =
                                co_await LegacyScalarIndexLoadResourceAsync(
                                    DataType::INT64, rows, *source, options);
                            options.params[INDEX_TYPE] = HYBRID_INDEX_TYPE;
                            resources.request =
                                co_await LegacyScalarIndexLoadResourceAsync(
                                    DataType::INT64, rows, *source, options);
                        };
                        folly::coro::blockingWait(folly::coro::co_withExecutor(
                            storage::ResolveLoadExecutor(
                                {}, proto::common::LoadPriority::HIGH),
                            estimate()));
                    } else {
                        expected = ScalarIndexLoadResource(DataType::INT64,
                                                           0,
                                                           index_size,
                                                           child_params,
                                                           mmap,
                                                           rows);
                        const auto high_tasks =
                            monitor::
                                internal_storage_pool_task_submitted_total_high
                                    .Value();
                        const auto low_tasks =
                            monitor::
                                internal_storage_pool_task_submitted_total_low
                                    .Value();
                        resources = ScalarIndexFileLoadResource(DataType::INT64,
                                                                index_size,
                                                                params,
                                                                mmap,
                                                                rows,
                                                                sync_files,
                                                                ctx);
                        EXPECT_EQ(
                            monitor::
                                internal_storage_pool_task_submitted_total_high
                                    .Value(),
                            high_tasks);
                        EXPECT_EQ(
                            monitor::
                                internal_storage_pool_task_submitted_total_low
                                    .Value(),
                            low_tasks);
                    }
                    EXPECT_EQ(resources.request.final_memory_cost,
                              expected.final_memory_cost);
                    EXPECT_EQ(resources.request.final_disk_cost,
                              expected.final_disk_cost);
                    EXPECT_EQ(resources.request.max_memory_cost,
                              expected.max_memory_cost);
                    EXPECT_EQ(resources.request.max_disk_cost,
                              expected.max_disk_cost);
                    EXPECT_EQ(resources.request.has_raw_data,
                              expected.has_raw_data);
                    EXPECT_FALSE(resources.overhead.has_value());
                }
            }
        }
    }
}

TEST(LegacyHybridResourceEstimate, FallsBackWhenChildTypeIsUnavailable) {
    using namespace milvus;
    using namespace milvus::index;
    ResourceFixture fixture;
    auto ctx = fixture.context;
    ctx.indexMeta.build_id = 5348302;
    storage::MemFileManagerImpl manager(ctx);
    auto cleanup = folly::makeGuard([&] {
        for (const auto& [path, size] : manager.GetRemotePathsToFileSize()) {
            ctx.chunkManagerPtr->Remove(path);
        }
    });
    constexpr uint64_t index_size = 1UL << 20;
    const std::map<std::string, std::string> params{
        {INDEX_TYPE, HYBRID_INDEX_TYPE}};
    auto check_fallback = [&](const std::vector<std::string>& files,
                              const storage::FileManagerContext& context) {
        const auto resources = ScalarIndexFileLoadResource(
            DataType::INT64, index_size, params, false, 10001, files, context);
        EXPECT_EQ(resources.request.final_memory_cost,
                  index_size + kScalarIndexFixedResidentBytes);
        EXPECT_EQ(resources.request.final_disk_cost, index_size);
        EXPECT_EQ(resources.request.max_memory_cost,
                  2 * index_size + kScalarIndexFixedResidentBytes);
        EXPECT_EQ(resources.request.max_disk_cost, index_size);
        EXPECT_FALSE(resources.request.has_raw_data);
        EXPECT_FALSE(resources.overhead.has_value());
    };
    check_fallback({}, ctx);
    check_fallback({fixture.root->Path() + "/missing_legacy_hybrid/index_type"},
                   ctx);
    // Unknown type and invalid payload length must not be decoded as a child.
    for (const size_t size : {1, 2}) {
        BinarySet binary_set;
        std::shared_ptr<uint8_t[]> data(new uint8_t[size]());
        data[0] =
            size == 1 ? 255 : static_cast<uint8_t>(ScalarIndexType::BITMAP);
        binary_set.Append(INDEX_TYPE, data, size);
        ASSERT_TRUE(manager.AddFile(binary_set));
        const auto path = manager.GetRemotePathsToFileSize().begin()->first;
        check_fallback({path}, ctx);
        check_fallback({path}, storage::FileManagerContext{});
    }
}

TEST(ScalarIndexV3ResourceTest,
     ResourceInspectionSelectsStreamOpenAndReadMode) {
    ResourceFixture fixture;
    // Inspection needs real directory bytes, but must never initialize an engine.
    const auto path = fixture.WritePacked({{"index_data", {1, 2, 3}}});
    const auto size = fixture.Size(path);
    auto fs = std::make_shared<RecordingOpenFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    const auto old_enabled = milvus::storage::LoadAsyncReadEnabled();
    auto restore = folly::makeGuard(
        [&] { milvus::storage::SetLoadAsyncReadEnabled(old_enabled); });
    for (const bool enabled : {false, true}) {
        milvus::storage::SetLoadAsyncReadEnabled(enabled);
        for (const auto pinned : {std::optional<bool>{},
                                  std::optional<bool>{false},
                                  std::optional<bool>{true}}) {
            fixture.context.use_async_load = pinned;
            const bool async = pinned.value_or(enabled);
            SCOPED_TRACE(::testing::Message()
                         << "global=" << enabled << ", pinned="
                         << (pinned ? (*pinned ? "async" : "sync") : "unset"));
            fs->sync_opens = fs->async_opens = 0;
            static_cast<void>(
                ScalarIndexFileLoadResource(DataType::INT32,
                                            size,
                                            V3Params(ASCENDING_SORT),
                                            false,
                                            4,
                                            {path},
                                            fixture.context));
            EXPECT_EQ(fs->sync_opens, async ? 0 : 1);
            EXPECT_EQ(fs->async_opens, async ? 1 : 0);
            ASSERT_NE(fs->input, nullptr);
            EXPECT_EQ(fs->input->ReadAtCalls() == 0, async);
            EXPECT_EQ(fs->input->AsyncReadCalls() > 0, async);
        }
    }
}

TEST(ScalarIndexV3ResourceTest,
     ResourceInspectionRejectsTruncatedFilesInBothModes) {
    ResourceFixture fixture;
    for (const auto size :
         {size_t{0},
          storage::MILVUS_V3_MAGIC_SIZE - 1,
          storage::MILVUS_V3_MAGIC_SIZE + storage::MILVUS_V3_FOOTER_SIZE - 1}) {
        const auto path = fixture.WritePacked({{"index_data", {1, 2, 3}}});
        std::filesystem::resize_file(path, size);
        for (const bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "size=" << size << ", async=" << async);
            fixture.context.use_async_load = async;
            try {
                static_cast<void>(
                    ScalarIndexFileLoadResource(DataType::INT32,
                                                size,
                                                V3Params(ASCENDING_SORT),
                                                false,
                                                4,
                                                {path},
                                                fixture.context));
                FAIL() << "expected truncated packed index to be rejected";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest,
     PinnedEstimatesRetainSharedGroupAcrossLiveLimits) {
    ResourceFixture fixture;
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_bytes = budget.CapacityBytes();
    const auto old_slots = budget.CapacitySlots();
    const auto old_workers = storage::GetAsyncLoadThreadPoolSize();
    const auto old_enabled = milvus::storage::LoadAsyncReadEnabled();
    auto restore = folly::makeGuard([&] {
        budget.SetCapacityBytes(old_bytes);
        budget.SetCapacitySlots(old_slots);
        storage::SetAsyncLoadThreadPoolSize(old_workers);
        milvus::storage::SetLoadAsyncReadEnabled(old_enabled);
    });
    constexpr size_t rows = 10001;
    for (const bool nullable : {false, true}) {
        std::map<std::string, std::vector<uint8_t>> entries{
            {"engine", std::vector<uint8_t>(8192)}};
        if (nullable)
            entries[INDEX_NULL_OFFSET] = std::vector<uint8_t>(sizeof(size_t));
        const auto path = fixture.WritePacked(
            entries,
            {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::INVERTED)}});
        const auto size = fixture.Size(path);
        for (const bool mmap : {false, true}) {
            for (const bool async : {false, true}) {
                fixture.context.use_async_load = async;
                auto estimate = [&] {
                    return ScalarIndexFileLoadResource(
                        DataType::VARCHAR,
                        size,
                        V3Params(HYBRID_INDEX_TYPE),
                        mmap,
                        rows,
                        {path},
                        fixture.context);
                };
                const auto baseline = estimate();
                ASSERT_TRUE(baseline.overhead.has_value());
                EXPECT_GT(baseline.shared_overhead.memory_bytes, 0);
                EXPECT_GE(baseline.request.max_memory_cost -
                              baseline.request.final_memory_cost -
                              baseline.shared_overhead.memory_bytes,
                          nullable ? sizeof(size_t) : 0);
                ASSERT_TRUE(baseline.overhead->memory.has_value());
                EXPECT_EQ(
                    baseline.overhead->memory->group,
                    cachinglayer::LoadMemoryOverheadController::GetInstance()
                        .GetOrCreate(milvus::storage::
                                         InitialLoadOverheadExecutorSlots()));
                EXPECT_FALSE(baseline.overhead->file.has_value());
                if (async) {
                    ASSERT_TRUE(baseline.overhead->memory->max_runtime_unit
                                    .has_value());
                    EXPECT_GT(*baseline.overhead->memory->max_runtime_unit, 0);
                    EXPECT_LE(*baseline.overhead->memory->max_runtime_unit,
                              2 * storage::DefaultStreamSliceSize() +
                                  2 * storage::FileWriter::ALIGNMENT_MASK);
                }
                for (const size_t limit :
                     {size_t{1}, size_t{0}, size_t{1024 * 1024}}) {
                    budget.SetCapacityBytes(limit);
                    budget.SetCapacitySlots(limit == 0 ? 0 : 1);
                    for (const bool global_enabled : {false, true}) {
                        milvus::storage::SetLoadAsyncReadEnabled(
                            global_enabled);
                        for (const int workers : {1, 3}) {
                            storage::SetAsyncLoadThreadPoolSize(workers);
                            const auto changed = estimate();
                            EXPECT_EQ(changed.request.final_memory_cost,
                                      baseline.request.final_memory_cost);
                            EXPECT_EQ(changed.request.max_memory_cost,
                                      baseline.request.max_memory_cost);
                            EXPECT_EQ(changed.request.final_disk_cost,
                                      baseline.request.final_disk_cost);
                            EXPECT_EQ(changed.request.max_disk_cost,
                                      baseline.request.max_disk_cost);
                            EXPECT_EQ(changed.shared_overhead,
                                      baseline.shared_overhead);
                            EXPECT_EQ(changed.overhead.has_value(),
                                      baseline.overhead.has_value());
                            if (changed.overhead && baseline.overhead) {
                                EXPECT_EQ(changed.overhead->memory->group,
                                          baseline.overhead->memory->group);
                                EXPECT_EQ(
                                    changed.overhead->memory->max_runtime_unit,
                                    baseline.overhead->memory
                                        ->max_runtime_unit);
                            }
                        }
                    }
                }
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest, RTreeReservesHeapInsteadOfResidentFiles) {
    for (const int64_t rows : {0, 1, 16, 17, 64, 65, 257}) {
        std::vector<rtree_detail::Value> values;
        values.reserve(rows);
        for (int64_t i = 0; i < rows; ++i) {
            values.emplace_back(
                rtree_detail::Box(rtree_detail::Point(i, i),
                                  rtree_detail::Point(i + 1, i + 1)),
                i);
        }
        auto engine = RTreeQueryEngine::Create(std::move(values));
        auto state = RTreeIndexState::Create(
            engine, std::make_shared<const std::vector<size_t>>(), rows);
        ResourceFixture fixture;
        const auto path = fixture.WritePacked({{"tree.bgi", {0}}});
        const auto size = fixture.Size(path);
        for (const bool async : {false, true}) {
            fixture.context.use_async_load = async;
            for (const bool mmap : {false, true}) {
                const auto resources =
                    ScalarIndexFileLoadResource(DataType::GEOMETRY,
                                                size,
                                                V3Params(RTREE_INDEX_TYPE),
                                                mmap,
                                                rows,
                                                {path},
                                                fixture.context);
                EXPECT_GE(resources.request.final_memory_cost,
                          state->MemoryUsage());
                if (rows == 0) {
                    const auto direct =
                        ScalarIndexLoadResource(DataType::GEOMETRY,
                                                0,
                                                size,
                                                V3Params(RTREE_INDEX_TYPE),
                                                mmap,
                                                rows);
                    EXPECT_EQ(resources.request.final_memory_cost,
                              direct.final_memory_cost);
                }
                EXPECT_EQ(resources.request.final_disk_cost, 0);
                EXPECT_GE(resources.request.max_disk_cost, size);
                EXPECT_GT(resources.request.max_memory_cost,
                          resources.request.final_memory_cost);
                EXPECT_TRUE(resources.overhead.has_value());
                EXPECT_GT(resources.shared_overhead.memory_bytes, 0);
                EXPECT_GT(resources.request.max_memory_cost -
                              resources.request.final_memory_cost,
                          resources.shared_overhead.memory_bytes);
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest, RTreeSaturationDoesNotEnableSharedScratch) {
    ResourceFixture fixture;
    fixture.context.use_async_load = true;
    const auto path = fixture.WritePacked({{"tree.bgi", {0}}});
    const auto resources =
        ScalarIndexFileLoadResource(DataType::GEOMETRY,
                                    fixture.Size(path),
                                    V3Params(RTREE_INDEX_TYPE),
                                    false,
                                    std::numeric_limits<int64_t>::max(),
                                    {path},
                                    fixture.context);
    EXPECT_EQ(resources.request.final_memory_cost,
              std::numeric_limits<uint64_t>::max());
    EXPECT_FALSE(resources.overhead.has_value());
}

// A bit-sliced index is a packed V3 file for every scalar index engine
// version, and it is loaded on the heap whether or not mmap is requested.
TEST(ScalarIndexV3ResourceTest, BsiReservesHeapOnly) {
    ResourceFixture fixture;
    constexpr int64_t rows = 100003;
    const auto bitmap_bytes = TargetBitmap(rows).size_in_bytes();
    std::map<std::string, std::vector<uint8_t>> entries;
    entries.emplace(std::string(bsi_format::kExistenceEntry),
                    std::vector<uint8_t>(bitmap_bytes));
    for (size_t slice = 0; slice < 3; ++slice) {
        entries.emplace(bsi_format::SliceEntryName(slice),
                        std::vector<uint8_t>(bitmap_bytes));
    }
    const auto path = fixture.WritePacked(entries);
    const auto size = fixture.Size(path);
    ASSERT_GE(size, 4 * bitmap_bytes);
    const std::map<std::string, std::string> low_version{
        {INDEX_TYPE, BSI_INDEX_TYPE}, {SCALAR_INDEX_ENGINE_VERSION, "1"}};
    for (const bool async : {false, true}) {
        fixture.context.use_async_load = async;
        const auto expected =
            ScalarIndexFileLoadResource(DataType::INT64,
                                        size,
                                        V3Params(BSI_INDEX_TYPE),
                                        false,
                                        rows,
                                        {path},
                                        fixture.context)
                .request;
        EXPECT_EQ(expected.final_memory_cost,
                  size + kScalarIndexFixedResidentBytes);
        EXPECT_EQ(expected.final_disk_cost, 0);
        EXPECT_EQ(expected.max_disk_cost, 0);
        EXPECT_GE(expected.max_memory_cost, size + 2 * bitmap_bytes);
        EXPECT_FALSE(expected.has_raw_data);
        for (const bool mmap : {false, true}) {
            for (const auto& params : {V3Params(BSI_INDEX_TYPE), low_version}) {
                SCOPED_TRACE(::testing::Message()
                             << "async=" << async << ", mmap=" << mmap
                             << ", version="
                             << params.at(SCALAR_INDEX_ENGINE_VERSION));
                const auto request =
                    ScalarIndexFileLoadResource(DataType::INT64,
                                                size,
                                                params,
                                                mmap,
                                                rows,
                                                {path},
                                                fixture.context)
                        .request;
                EXPECT_EQ(request.final_memory_cost,
                          expected.final_memory_cost);
                EXPECT_EQ(request.final_disk_cost, expected.final_disk_cost);
                EXPECT_EQ(request.max_memory_cost, expected.max_memory_cost);
                EXPECT_EQ(request.max_disk_cost, expected.max_disk_cost);
                EXPECT_FALSE(request.has_raw_data);
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapFallbackReservesDenseState) {
    ResourceFixture fixture;
    constexpr size_t rows = 100003;
    constexpr size_t cardinality = DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND;
    const auto path = fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(128)}},
        {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::BITMAP)},
         {BITMAP_INDEX_LENGTH, cardinality},
         {BITMAP_INDEX_NUM_ROWS, rows}});
    const auto size = fixture.Size(path);
    const auto dense_bytes =
        (cardinality + 1) * TargetBitmap(rows).size_in_bytes();
    ASSERT_GT(dense_bytes, 16 * size);
    for (const bool async : {false, true}) {
        fixture.context.use_async_load = async;
        for (const bool mmap : {false, true}) {
            auto estimate = [&](bool cache) {
                auto params = V3Params(HYBRID_INDEX_TYPE);
                params[ENABLE_OFFSET_CACHE] = cache ? "true" : "false";
                return ScalarIndexFileLoadResource(DataType::INT32,
                                                   size,
                                                   params,
                                                   mmap,
                                                   rows,
                                                   {path},
                                                   fixture.context);
            };
            const auto resources = estimate(false);
            EXPECT_EQ(resources.request.final_memory_cost,
                      cardinality * 128 + dense_bytes +
                          kScalarIndexFixedResidentBytes);
            const auto cached = estimate(true);
            EXPECT_EQ(
                cached.request.final_memory_cost,
                resources.request.final_memory_cost + rows * sizeof(void*));
            EXPECT_EQ(cached.shared_overhead, resources.shared_overhead);
            EXPECT_GE(resources.request.max_memory_cost,
                      resources.request.final_memory_cost + 128);
            EXPECT_EQ(resources.request.final_disk_cost, 0);
            EXPECT_FALSE(resources.request.has_raw_data);
            EXPECT_EQ(resources.overhead.has_value(), async);
            EXPECT_EQ(resources.shared_overhead.memory_bytes > 0, async);
            EXPECT_GE(resources.request.max_memory_cost -
                          resources.request.final_memory_cost -
                          resources.shared_overhead.memory_bytes,
                      128);
        }
    }
}

TEST(ScalarIndexV3ResourceTest, HeapBitmapReservesRangeAndOffsetIndexes) {
    constexpr size_t rows = 100003;
    constexpr size_t cardinality = 512;
    constexpr size_t range_bytes =
        cardinality * sizeof(void*) + (cardinality + 1) * sizeof(uint64_t);
    // Cover both sides of the serialized size versus key table estimate.
    for (const size_t bytes : {16 * 1024, 128 * 1024}) {
        SCOPED_TRACE(bytes);
        ResourceFixture fixture;
        const auto path = fixture.WritePacked(
            {{BITMAP_INDEX_DATA, std::vector<uint8_t>(bytes)}},
            {{BITMAP_INDEX_LENGTH, cardinality},
             {BITMAP_INDEX_NUM_ROWS, rows}});
        const auto size = fixture.Size(path);
        const auto base = std::max<uint64_t>(size, cardinality * 128) +
                          TargetBitmap(rows).size_in_bytes() +
                          kScalarIndexFixedResidentBytes;
        for (const bool async : {false, true}) {
            SCOPED_TRACE(async);
            fixture.context.use_async_load = async;
            auto estimate =
                [&](DataType type, bool cache, bool nested = false) {
                    auto params = V3Params(BITMAP_INDEX_TYPE);
                    params[ENABLE_OFFSET_CACHE] = cache ? "true" : "false";
                    params["nested"] = nested ? "true" : "false";
                    return ScalarIndexFileLoadResource(
                        type, size, params, false, 0, {path}, fixture.context);
                };
            const auto plain = estimate(DataType::INT64, false);
            const auto cached = estimate(DataType::INT64, true);
            EXPECT_EQ(plain.request.final_memory_cost, base + range_bytes);
            EXPECT_EQ(cached.request.final_memory_cost,
                      base + range_bytes + rows * sizeof(void*));
            EXPECT_EQ(cached.request.max_memory_cost,
                      plain.request.max_memory_cost + rows * sizeof(void*));
            EXPECT_EQ(cached.shared_overhead, plain.shared_overhead);
            EXPECT_EQ(estimate(DataType::ARRAY, true).request.final_memory_cost,
                      base);
            EXPECT_EQ(
                estimate(DataType::ARRAY, true, true).request.final_memory_cost,
                base + rows * sizeof(void*));
        }
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapResidentBytesMatchLegacyAsync) {
    constexpr size_t rows = 100003;
    constexpr size_t bound = DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND;
    constexpr size_t payload = 128 * 1024;
    for (const auto cardinality : {bound, bound + 1}) {
        SCOPED_TRACE(cardinality);
        ResourceFixture fixture;
        const Config meta{{BITMAP_INDEX_LENGTH, cardinality},
                          {BITMAP_INDEX_NUM_ROWS, rows}};
        const auto path = fixture.WritePacked(
            {{BITMAP_INDEX_DATA, std::vector<uint8_t>(payload)}}, meta);
        const auto size = fixture.Size(path);
        const auto encoded = meta.dump();
        test::TestArtifactData artifact;
        artifact.entries[BITMAP_INDEX_META].assign(encoded.begin(),
                                                   encoded.end());
        test::TestArtifactSource legacy(artifact, storage::Generation::V1V2);
        for (const bool mmap : {false, true}) {
            SCOPED_TRACE(mmap);
            storage::LoadOptions options;
            options.enable_mmap = mmap;
            options.estimated_bytes = size;
            options.params = {
                {"field_type", static_cast<int32_t>(DataType::INT64)},
                {"nested", false},
                {ENABLE_OFFSET_CACHE, true}};
            const auto expected = folly::coro::blockingWait(
                BitmapIndexLoader::EstimateLegacyResource(
                    legacy, options, payload, 0));
            auto params = V3Params(BITMAP_INDEX_TYPE);
            params[ENABLE_OFFSET_CACHE] = "true";
            for (const bool async : {false, true}) {
                SCOPED_TRACE(async);
                fixture.context.use_async_load = async;
                const auto packed =
                    ScalarIndexFileLoadResource(DataType::INT64,
                                                size,
                                                params,
                                                mmap,
                                                0,
                                                {path},
                                                fixture.context);
                EXPECT_EQ(packed.request.final_memory_cost,
                          expected.final_memory_cost);
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapMmapConstructionRemainsPrivate) {
    ResourceFixture fixture;
    const auto mode = storage::FileWriter::GetMode();
    const auto old_size = storage::FileWriter::GetBufferSize();
    auto restore = folly::makeGuard(
        [&] { storage::FileWriter::Configure(mode, old_size); });
    constexpr size_t rows = 100003;
    const auto path = fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)}},
        {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::BITMAP)},
         {BITMAP_INDEX_LENGTH, DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 1},
         {BITMAP_INDEX_NUM_ROWS, rows}});
    for (const bool async : {false, true}) {
        fixture.context.use_async_load = async;
        auto estimate = [&](size_t buffer_size) {
            storage::FileWriter::Configure(mode, buffer_size);
            return ScalarIndexFileLoadResource(DataType::INT32,
                                               fixture.Size(path),
                                               V3Params(HYBRID_INDEX_TYPE),
                                               true,
                                               rows,
                                               {path},
                                               fixture.context);
        };
        const auto resources = estimate(4096);
        const auto larger = estimate(8192);
        EXPECT_GT(resources.request.final_disk_cost, 0);
        EXPECT_EQ(resources.overhead.has_value(), async);
        EXPECT_EQ(resources.shared_overhead.memory_bytes > 0, async);
        const auto private_bytes = resources.request.max_memory_cost -
                                   resources.request.final_memory_cost -
                                   resources.shared_overhead.memory_bytes;
        EXPECT_GE(private_bytes, 2 * kBitmapFrozenBatchBytes + 4096);
        EXPECT_LT(private_bytes, storage::FileWriter::MAX_BUFFER_SIZE);
        EXPECT_EQ(larger.request.max_memory_cost,
                  resources.request.max_memory_cost + 4096);
        EXPECT_EQ(larger.shared_overhead, resources.shared_overhead);
        EXPECT_EQ(resources.shared_overhead.file_bytes, 0);
    }
}

TEST(ScalarIndexV3ResourceTest, ExactJsonReservesBothPathBitmapsEvenWhenEmpty) {
    constexpr int64_t rows = 1 << 20;
    const auto bitmap = TargetBitmap(rows).size_in_bytes();
    for (const bool exact : {false, true}) {
        ResourceFixture fixture;
        Config metadata = {{"has_non_exist", false}};
        if (exact) {
            metadata[JSON_INDEX_HAS_NULL_VALUES] = false;
            metadata[JSON_INDEX_HAS_EMPTY_CONTAINERS] = false;
        }
        // One present value fails the cast. Only typed validity has an offset.
        const auto path = fixture.WritePacked(
            {{"engine", {1}},
             {INDEX_NULL_OFFSET, std::vector<uint8_t>(sizeof(size_t))}},
            metadata);
        for (const bool async : {false, true}) {
            fixture.context.use_async_load = async;
            const auto load =
                ScalarIndexFileLoadResource(DataType::JSON,
                                            fixture.Size(path),
                                            V3Params(INVERTED_INDEX_TYPE),
                                            true,
                                            rows,
                                            {path},
                                            fixture.context);
            const auto resident =
                kScalarIndexFixedResidentBytes + (exact ? 3 : 2) * bitmap;
            EXPECT_EQ(load.request.final_memory_cost, resident);
            EXPECT_GE(load.request.max_memory_cost -
                          load.shared_overhead.memory_bytes,
                      resident + sizeof(size_t));
        }
    }
}

TEST(ScalarIndexV3ResourceTest,
     ExactJsonKeepsRestoredOffsetsPrivateDuringLoad) {
    ResourceFixture fixture;
    const auto indices = [](std::initializer_list<size_t> rows) {
        std::vector<uint8_t> data(rows.size() * sizeof(size_t));
        std::memcpy(data.data(), rows.begin(), data.size());
        return data;
    };
    const auto path = fixture.WritePacked(
        {{"index_data", {1}},
         {INDEX_NON_EXIST_OFFSET_FILE_NAME, indices({0, 1})},
         {INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME, indices({0})},
         {INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME, indices({1})}},
        {{"has_non_exist", true},
         {JSON_INDEX_HAS_NULL_VALUES, true},
         {JSON_INDEX_HAS_EMPTY_CONTAINERS, true}});
    fixture.context.use_async_load = true;
    const auto load = ScalarIndexFileLoadResource(DataType::JSON,
                                                  fixture.Size(path),
                                                  V3Params(ASCENDING_SORT),
                                                  true,
                                                  65,
                                                  {path},
                                                  fixture.context);
    EXPECT_GE(load.request.max_memory_cost - load.request.final_memory_cost -
                  load.shared_overhead.memory_bytes,
              2 * sizeof(size_t));
}

TEST(ScalarIndexV3ResourceTest,
     BitmapExactJsonReservesBothPathBitmapsAndOffsets) {
    ResourceFixture legacy_fixture;
    ResourceFixture exact_empty_fixture;
    ResourceFixture exact_with_offsets_fixture;
    constexpr size_t rows = 10000;
    constexpr size_t cardinality = DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 1;
    const auto indices = [](std::initializer_list<size_t> offsets) {
        std::vector<uint8_t> data(offsets.size() * sizeof(size_t));
        std::memcpy(data.data(), offsets.begin(), data.size());
        return data;
    };
    const auto legacy = legacy_fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)},
         {INDEX_NON_EXIST_OFFSET_FILE_NAME, indices({0, 1})}},
        {{BITMAP_INDEX_LENGTH, cardinality},
         {BITMAP_INDEX_NUM_ROWS, rows},
         {"has_non_exist", true}});
    const auto exact_empty = exact_empty_fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)},
         {INDEX_NON_EXIST_OFFSET_FILE_NAME, indices({0, 1})}},
        {{BITMAP_INDEX_LENGTH, cardinality},
         {BITMAP_INDEX_NUM_ROWS, rows},
         {"has_non_exist", true},
         {JSON_INDEX_HAS_NULL_VALUES, false},
         {JSON_INDEX_HAS_EMPTY_CONTAINERS, false}});
    const auto exact_with_offsets = exact_with_offsets_fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)},
         {INDEX_NON_EXIST_OFFSET_FILE_NAME, indices({0, 1})},
         {INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME, indices({0})},
         {INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME, indices({1})}},
        {{BITMAP_INDEX_LENGTH, cardinality},
         {BITMAP_INDEX_NUM_ROWS, rows},
         {"has_non_exist", true},
         {JSON_INDEX_HAS_NULL_VALUES, true},
         {JSON_INDEX_HAS_EMPTY_CONTAINERS, true}});
    const auto index_size = exact_with_offsets_fixture.Size(exact_with_offsets);
    auto params = V3Params(BITMAP_INDEX_TYPE);
    params[JSON_PATH] = "/a";
    params[JSON_CAST_TYPE] = "VARCHAR";
    params[ENABLE_OFFSET_CACHE] = "false";
    const auto bitmap_bytes = TargetBitmap(rows).size_in_bytes();
    for (const bool mmap : {false, true}) {
        for (const bool async : {false, true}) {
            SCOPED_TRACE(mmap);
            SCOPED_TRACE(async);
            legacy_fixture.context.use_async_load = async;
            exact_empty_fixture.context.use_async_load = async;
            exact_with_offsets_fixture.context.use_async_load = async;
            const auto base =
                ScalarIndexFileLoadResource(DataType::JSON,
                                            index_size,
                                            params,
                                            mmap,
                                            0,
                                            {legacy},
                                            legacy_fixture.context);
            const auto empty =
                ScalarIndexFileLoadResource(DataType::JSON,
                                            index_size,
                                            params,
                                            mmap,
                                            0,
                                            {exact_empty},
                                            exact_empty_fixture.context);
            const auto with_offsets =
                ScalarIndexFileLoadResource(DataType::JSON,
                                            index_size,
                                            params,
                                            mmap,
                                            0,
                                            {exact_with_offsets},
                                            exact_with_offsets_fixture.context);
            EXPECT_EQ(empty.request.final_memory_cost,
                      base.request.final_memory_cost + bitmap_bytes);
            EXPECT_EQ(with_offsets.request.final_memory_cost,
                      empty.request.final_memory_cost);
            const auto empty_private = empty.request.max_memory_cost -
                                       empty.request.final_memory_cost -
                                       empty.shared_overhead.memory_bytes;
            const auto offsets_private =
                with_offsets.request.max_memory_cost -
                with_offsets.request.final_memory_cost -
                with_offsets.shared_overhead.memory_bytes;
            EXPECT_EQ(offsets_private - empty_private, 2 * sizeof(size_t));
        }
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapMmapReservesKeysAndOptionalOffsetCache) {
    ResourceFixture fixture;
    constexpr size_t rows = 1 << 23;
    constexpr size_t cardinality = 512;
    const auto path = fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)}},
        {{BITMAP_INDEX_LENGTH, cardinality}, {BITMAP_INDEX_NUM_ROWS, rows}});
    segcore::LoadIndexInfo info{};
    info.field_id = 101;
    info.index_engine_version = 3;
    info.index_files = {path};
    info.index_size = fixture.Size(path);
    info.enable_mmap = true;
    info.warmup_policy = "disable";
    // Leave num_rows unset so the estimate must use the packed metadata.
    auto estimate = [&](DataType type, bool offset_cache) {
        info.field_type = type;
        info.element_type =
            type == DataType::ARRAY ? DataType::INT64 : DataType::NONE;
        info.index_params = V3Params(BITMAP_INDEX_TYPE);
        info.index_params[ENABLE_OFFSET_CACHE] =
            offset_cache ? "true" : "false";
        segcore::SealedIndexLoader loader(&info,
                                          tracer::TraceContext{},
                                          fixture.context,
                                          Config(info.index_params));
        return loader.EstimatedResources();
    };
    for (const bool async : {false, true}) {
        SCOPED_TRACE(async);
        fixture.context.use_async_load = async;
        const auto plain = estimate(DataType::INT64, false);
        const auto cached = estimate(DataType::INT64, true);
        EXPECT_EQ(
            plain.resident.memory_bytes,
            kScalarIndexFixedResidentBytes + rows / 8 + cardinality * 128);
        EXPECT_EQ(cached.resident.memory_bytes,
                  plain.resident.memory_bytes + rows * sizeof(void*));
        EXPECT_EQ(cached.private_overhead, plain.private_overhead);
        EXPECT_EQ(cached.shared_overhead, plain.shared_overhead);
        // Ordinary arrays cannot look up a unique key for each row.
        EXPECT_EQ(estimate(DataType::ARRAY, true).resident, plain.resident);
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapEstimateUsesJsonProjectionType) {
    ResourceFixture fixture;
    constexpr size_t rows = 10000;
    constexpr size_t cardinality = DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 1;
    constexpr size_t sidecar_bytes = 16;
    const auto path = fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(4096)},
         {INDEX_NON_EXIST_OFFSET_FILE_NAME,
          std::vector<uint8_t>(sidecar_bytes)}},
        {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::BITMAP)},
         {BITMAP_INDEX_LENGTH, cardinality},
         {BITMAP_INDEX_NUM_ROWS, rows}});
    // File-only estimates have no reader-specific JSON annotations.
    auto params = V3Params(HYBRID_INDEX_TYPE);
    params[JSON_PATH] = "/tags";
    params[ENABLE_OFFSET_CACHE] = "true";
    auto estimate = [&](const char* cast) {
        params[JSON_CAST_TYPE] = cast;
        return ScalarIndexFileLoadResource(DataType::JSON,
                                           fixture.Size(path),
                                           params,
                                           true,
                                           0,
                                           {path},
                                           fixture.context)
            .request.final_memory_cost;
    };
    // The packed row count determines both bitmap validity and JSON existence.
    const auto array = estimate("ARRAY_VARCHAR");
    EXPECT_EQ(array,
              kScalarIndexFixedResidentBytes + cardinality * 128 +
                  2 * TargetBitmap(rows).size_in_bytes() + sidecar_bytes);
    EXPECT_EQ(estimate("VARCHAR"), array + rows * sizeof(void*));
}

TEST(ScalarIndexV3ResourceTest, TantivyValidityCrossesWordBoundaryOnce) {
    constexpr int64_t rows = 65;
    constexpr uint64_t index_bytes = 1024;
    const auto validity_bytes = TargetBitmap(rows).size_in_bytes();
    const auto previous_word_bytes = TargetBitmap(rows - 1).size_in_bytes();
    ASSERT_EQ(validity_bytes - previous_word_bytes, sizeof(uint64_t));
    for (bool mmap : {false, true}) {
        for (const auto* family : {INVERTED_INDEX_TYPE, NGRAM_INDEX_TYPE}) {
            SCOPED_TRACE(family);
            SCOPED_TRACE(mmap);
            const auto previous = ScalarIndexLoadResource(DataType::VARCHAR,
                                                          0,
                                                          index_bytes,
                                                          V3Params(family),
                                                          mmap,
                                                          rows - 1);
            const auto actual = ScalarIndexLoadResource(DataType::VARCHAR,
                                                        0,
                                                        index_bytes,
                                                        V3Params(family),
                                                        mmap,
                                                        rows);
            EXPECT_EQ(actual.final_memory_cost,
                      (mmap ? validity_bytes : index_bytes + validity_bytes) +
                          kScalarIndexFixedResidentBytes);
            EXPECT_EQ(actual.final_disk_cost, mmap ? index_bytes : 0);
            EXPECT_EQ(actual.final_memory_cost - previous.final_memory_cost,
                      sizeof(uint64_t));
            EXPECT_EQ(actual.max_memory_cost,
                      mmap ? previous.max_memory_cost + sizeof(uint64_t)
                           : std::max(actual.final_memory_cost,
                                      previous.max_memory_cost));
        }
    }
}

TEST(ScalarIndexV3ResourceTest, BitmapFrozenScratchIsBoundedForRunPayloads) {
    milvus::test::ScopedLoadTransientBudget budget(1);
    constexpr uint64_t mib = 1024 * 1024;
    auto estimate = [](uint64_t bytes, int64_t rows) {
        return ScalarIndexLoadResource(
            DataType::INT32, 0, bytes, V3Params(BITMAP_INDEX_TYPE), true, rows);
    };
    const auto small = estimate(64 * mib, 1000000);
    const auto large = estimate(256 * mib, 1000000);
    EXPECT_EQ(small.max_memory_cost, large.max_memory_cost);
    EXPECT_LT(large.max_memory_cost, 64 * mib);
    EXPECT_EQ(large.final_disk_cost, 256 * mib);

    constexpr uint32_t rows = 1 << 16;
    roaring::Roaring posting;
    posting.addRange(0, rows);
    posting.runOptimize();
    for (uint32_t row = 0; row < rows; row += 2) posting.remove(row);
    const auto frozen_bytes = posting.getFrozenSizeInBytes();
    ASSERT_GT(frozen_bytes, rows / 8);
    constexpr uint64_t index_bytes = 64 * mib;
    const auto request = estimate(index_bytes, rows);
    const auto read_bytes = storage::EntryStreamMaxTransientBytes(
        index_bytes, storage::MaxEntryStreamTaskBytes());
    EXPECT_GE(request.max_memory_cost - request.final_memory_cost - read_bytes,
              2 * kBitmapFrozenBatchBytes + 3 * frozen_bytes);
}

TEST(ScalarIndexV3ResourceTest, KnownPlainIgnoresInstalledCipherPlugin) {
    auto cipher =
        std::make_shared<milvus::test::CollectionBoundPlannerCipherPlugin>(1);
    auto& plugins = storage::PluginLoader::GetInstance();
    plugins.registerPluginForTest(cipher);
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_bytes = budget.CapacityBytes();
    auto restore = folly::makeGuard([&] {
        budget.SetCapacityBytes(old_bytes);
        plugins.unregisterPluginForTest("CipherPlugin");
    });
    budget.SetCapacityBytes(0);
    constexpr uint64_t bytes = 64 * 1024 * 1024;
    for (bool mmap : {false, true}) {
        auto estimate = [&](std::optional<bool> encrypted) {
            return ScalarIndexLoadResource(DataType::INT64,
                                           0,
                                           bytes,
                                           V3Params(ASCENDING_SORT),
                                           mmap,
                                           1000,
                                           encrypted);
        };
        const auto plain = estimate(false);
        const auto encrypted = estimate(true);
        const auto unknown = estimate(std::nullopt);
        EXPECT_LT(plain.max_memory_cost, encrypted.max_memory_cost);
        EXPECT_EQ(unknown.max_memory_cost, encrypted.max_memory_cost);
        EXPECT_EQ(plain.final_memory_cost, encrypted.final_memory_cost);
        EXPECT_EQ(plain.final_disk_cost, encrypted.final_disk_cost);
    }
}

TEST(ScalarIndexV3ResourceTest, EncryptedEstimatesRetainFullScratch) {
    ResourceFixture fixture;
    auto cipher =
        std::make_shared<milvus::test::CollectionBoundPlannerCipherPlugin>(1);
    auto& plugins = storage::PluginLoader::GetInstance();
    plugins.registerPluginForTest(cipher);
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_bytes = budget.CapacityBytes();
    auto restore = folly::makeGuard([&] {
        budget.SetCapacityBytes(old_bytes);
        plugins.unregisterPluginForTest("CipherPlugin");
    });
    budget.SetCapacityBytes(1);
    const std::vector<uint8_t> data(4 * storage::kStreamSliceAlignment, 0x5a);
    for (const auto type :
         {ScalarIndexType::BITMAP, ScalarIndexType::INVERTED}) {
        const auto name =
            type == ScalarIndexType::BITMAP ? BITMAP_INDEX_DATA : "engine";
        const auto path =
            fixture.WritePacked({{name, data}},
                                {{INDEX_TYPE, static_cast<uint8_t>(type)},
                                 {BITMAP_INDEX_LENGTH, 1},
                                 {BITMAP_INDEX_NUM_ROWS, 10001}},
                                cipher);
        const auto size = fixture.Size(path);
        storage::MemFileManagerImpl manager(fixture.context);
        auto input = manager.OpenInputStream(path);
        auto reader = storage::IndexEntryReader::Open(input, input->Size(), 1);
        const auto meta_bytes = reader->Directory()
                                    .At(storage::MILVUS_V3_META_ENTRY_NAME)
                                    .plaintext_size;
        const auto full_scratch = 3 * (data.size() + meta_bytes);
        const auto max_slice = 3 * storage::kStreamSliceAlignment;
        ASSERT_GT(full_scratch, max_slice);
        ASSERT_LT(
            storage::EntryStreamMaxTransientBytes(full_scratch, max_slice),
            full_scratch);
        for (const bool async : {false, true}) {
            fixture.context.use_async_load = async;
            const auto resources =
                ScalarIndexFileLoadResource(DataType::VARCHAR,
                                            size,
                                            V3Params(HYBRID_INDEX_TYPE),
                                            false,
                                            10001,
                                            {path},
                                            fixture.context);
            EXPECT_GE(resources.request.max_memory_cost,
                      resources.request.final_memory_cost + full_scratch);
            EXPECT_EQ(resources.overhead.has_value(),
                      type == ScalarIndexType::INVERTED || async);
            if (resources.overhead) {
                EXPECT_GE(*resources.overhead->memory->max_runtime_unit,
                          max_slice);
            }
        }
    }
}

TEST(ScalarIndexV3ResourceTest, StringValidityDestinationAllowsSyncSharing) {
    ResourceFixture fixture;
    constexpr size_t rows = 9;
    const auto path = fixture.WritePacked(
        {{"index_data", std::vector<uint8_t>(128)},
         {"valid_bitset", std::vector<uint8_t>((rows + 7) / 8)}},
        {{"version", 1}, {"num_rows", rows}});
    for (const bool async : {false, true}) {
        fixture.context.use_async_load = async;
        const auto resources =
            ScalarIndexFileLoadResource(DataType::VARCHAR,
                                        fixture.Size(path),
                                        V3Params(ASCENDING_SORT),
                                        false,
                                        rows,
                                        {path},
                                        fixture.context);
        EXPECT_TRUE(resources.overhead.has_value());
    }
}
TEST(ScalarIndexV3ResourceTest,
     TranslatorPropagatesSharedOverheadAndExplicitEstimate) {
    ResourceFixture fixture;
    fixture.context.use_async_load = true;
    fixture.context.set_for_loading_index(true);
    const auto path = fixture.WritePacked(
        {{"engine", std::vector<uint8_t>(8192)}},
        {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::INVERTED)}});
    segcore::LoadIndexInfo load_info{};
    load_info.collection_id = 1;
    load_info.partition_id = 2;
    load_info.segment_id = 3;
    load_info.field_id = 101;
    load_info.field_type = DataType::VARCHAR;
    load_info.element_type = DataType::NONE;
    load_info.enable_mmap = false;
    load_info.index_id = 1000;
    load_info.index_build_id = 1000;
    load_info.index_version = 10000;
    load_info.index_engine_version = 3;
    load_info.index_params = V3Params(HYBRID_INDEX_TYPE);
    load_info.index_files = {path};
    load_info.index_size = 1024;
    load_info.num_rows = 10001;
    load_info.dim = 0;
    load_info.warmup_policy = "disable";
    load_info.load_resource_request =
        LoadResourceRequest{/*max_memory_cost=*/2048,
                            /*max_disk_cost=*/512,
                            /*final_memory_cost=*/1024,
                            /*final_disk_cost=*/128,
                            /*has_raw_data=*/true};
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_bytes = budget.CapacityBytes();
    auto restore =
        folly::makeGuard([&] { budget.SetCapacityBytes(old_bytes); });
    auto group =
        cachinglayer::LoadMemoryOverheadController::GetInstance().GetOrCreate(
            milvus::storage::InitialLoadOverheadExecutorSlots());
    std::optional<int64_t> max_task;
    auto fs = std::make_shared<RecordingOpenFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    auto check = [&] {
        fs->sync_opens = fs->async_opens = 0;
        // Construction inspects metadata and derives contracts, without engine initialization.
        segcore::SealedIndexLoader translator(&load_info,
                                              tracer::TraceContext{},
                                              fixture.context,
                                              Config(load_info.index_params));
        EXPECT_EQ(fs->sync_opens, 0);
        EXPECT_EQ(fs->async_opens, 1);
        EXPECT_EQ(translator.Family(), families::kInverted);
        const auto estimate = translator.EstimatedResources();
        if (load_info.load_resource_request) {
            EXPECT_FALSE(
                translator.CacheMetadata().loading_overhead_config.has_value());
            EXPECT_EQ(estimate.resident,
                      (cachinglayer::ResourceUsage{1024, 128}));
            EXPECT_EQ(estimate.private_overhead,
                      (cachinglayer::ResourceUsage{1024, 896}));
            EXPECT_EQ(estimate.shared_overhead, cachinglayer::ResourceUsage{});
            return;
        }
        EXPECT_GT(estimate.shared_overhead.memory_bytes, 0);
        EXPECT_EQ(estimate.private_overhead.memory_bytes, 0);
        const auto& overhead =
            translator.CacheMetadata().loading_overhead_config;
        ASSERT_TRUE(overhead.has_value());
        ASSERT_TRUE(overhead->memory.has_value());
        EXPECT_EQ(overhead->memory->group, group);
        ASSERT_TRUE(overhead->memory->max_runtime_unit.has_value());
        const auto current = *overhead->memory->max_runtime_unit;
        EXPECT_GT(current, 0);
        EXPECT_LE(current,
                  2 * storage::DefaultStreamSliceSize() +
                      2 * storage::FileWriter::ALIGNMENT_MASK);
        EXPECT_LT(current,
                  storage::MaxEntryStreamTaskBytes() *
                      storage::kFileStreamBufferMultiplier);
        if (max_task)
            EXPECT_EQ(current, *max_task);
        max_task = current;
        EXPECT_FALSE(overhead->file.has_value());
    };
    check();
    load_info.load_resource_request.reset();
    budget.SetCapacityBytes(0);
    check();
    budget.SetCapacityBytes(storage::kTailMergeGrace);
    check();
    budget.SetCapacityBytes(0);
    auto& plugins = storage::PluginLoader::GetInstance();
    plugins.registerPluginForTest(
        std::make_shared<milvus::test::PlannerCipherPlugin>());
    auto remove_plugin = folly::makeGuard(
        [&] { plugins.unregisterPluginForTest("CipherPlugin"); });
    check();
}

TEST(ScalarIndexV3ResourceTest,
     BitmapTranslatorSeparatesPrivateAndSharedOverhead) {
    ResourceFixture fixture;
    fixture.context.use_async_load = true;
    const auto path = fixture.WritePacked(
        {{BITMAP_INDEX_DATA, std::vector<uint8_t>(128)}},
        {{INDEX_TYPE, static_cast<uint8_t>(ScalarIndexType::BITMAP)},
         {BITMAP_INDEX_LENGTH, 1},
         {BITMAP_INDEX_NUM_ROWS, 10001}});
    segcore::LoadIndexInfo load_info{};
    load_info.collection_id = 1;
    load_info.partition_id = 2;
    load_info.segment_id = 3;
    load_info.field_id = 101;
    load_info.field_type = DataType::INT64;
    load_info.element_type = DataType::NONE;
    load_info.index_engine_version = 3;
    load_info.index_params = V3Params(HYBRID_INDEX_TYPE);
    load_info.index_files = {path};
    load_info.index_size = fixture.Size(path);
    load_info.num_rows = 10001;
    load_info.warmup_policy = "disable";
    auto fs = std::make_shared<RecordingOpenFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    for (bool use_async : {false, true}) {
        SCOPED_TRACE(use_async);
        fixture.context.use_async_load = use_async;
        fs->sync_opens = fs->async_opens = 0;
        segcore::SealedIndexLoader translator(&load_info,
                                              tracer::TraceContext{},
                                              fixture.context,
                                              Config(load_info.index_params));
        EXPECT_EQ(translator.Family(), families::kBitmap);
        EXPECT_EQ(
            translator.CacheMetadata().loading_overhead_config.has_value(),
            use_async);
        const auto [loaded, private_overhead, shared_overhead] =
            translator.EstimatedResources();
        EXPECT_GT(loaded.memory_bytes, 0);
        EXPECT_GE(private_overhead.memory_bytes, 128);
        EXPECT_EQ(shared_overhead.memory_bytes > 0, use_async);
        EXPECT_EQ(fs->sync_opens, use_async ? 0 : 1);
        EXPECT_EQ(fs->async_opens, use_async ? 1 : 0);
        ASSERT_NE(fs->input, nullptr);
        EXPECT_EQ(fs->input->ReadAtCalls() == 0, use_async);
        EXPECT_EQ(fs->input->AsyncReadCalls() > 0, use_async);
    }
}
}  // namespace milvus::index
