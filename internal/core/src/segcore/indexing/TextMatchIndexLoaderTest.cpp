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

#include "index/test_utils/AvocetTestBackends.h"
#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>

#include <arrow/filesystem/localfs.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "folly/ScopeGuard.h"
#include "folly/system/ThreadName.h"
#include "common/OpContext.h"
#include "index/Families.h"
#include "index/LoadResource.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "segcore/indexing/TextMatchIndexLoader.h"
#include "storage/LoadConfig.h"
#include "storage/LoadScheduling.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "storage/test_utils/TextPublicationTestUtils.h"
#include "test_utils/AsyncLoadTestUtils.h"

namespace milvus::segcore {
namespace {

class TextLoadFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    explicit TextLoadFileSystem(std::shared_ptr<arrow::fs::FileSystem> fs)
        : SubTreeFileSystem("", std::move(fs)) {
    }

    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        ++sync_opens;
        if (std::filesystem::path(path).filename().string().starts_with(
                index::INDEX_NULL_OFFSET))
            ++sync_null_opens;
        return SubTreeFileSystem::OpenInputFile(path);
    }

    arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFileAsync(const std::string& path) override {
        ++async_opens;
        const auto thread = folly::getCurrentThreadName().value_or("");
        EXPECT_TRUE(thread.starts_with("MILVUS_ASYNC"));
        if (auto found = controlled.find(path); found != controlled.end()) {
            return arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>::
                MakeFinished(
                    std::static_pointer_cast<arrow::io::RandomAccessFile>(
                        found->second));
        }
        return arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>::
            MakeFinished(SubTreeFileSystem::OpenInputFile(path));
    }

    void
    ResetCounts() {
        sync_opens = 0;
        sync_null_opens = 0;
        async_opens = 0;
    }
    std::atomic<int> sync_opens{};
    std::atomic<int> sync_null_opens{};
    std::atomic<int> async_opens{};
    std::map<std::string, std::shared_ptr<test::ControlledDirectReadFile>>
        controlled;
};

void
CheckTextReader(const index::IIndexReaderBase& reader) {
    ASSERT_EQ(reader.Count(), 3);
    const auto* text = dynamic_cast<const index::ITextMatchReader*>(&reader);
    const auto* nulls = dynamic_cast<const index::INullReader*>(&reader);
    ASSERT_NE(text, nullptr);
    ASSERT_NE(nulls, nullptr);
    const auto alpha = text->MatchQuery("alpha", 1);
    ASSERT_EQ(alpha.size(), 3);
    EXPECT_TRUE(alpha[0]);
    EXPECT_FALSE(alpha[1]);
    EXPECT_FALSE(alpha[2]);
    const auto beta = text->MatchQuery("beta", 1);
    EXPECT_EQ(beta.count(), 1);
    EXPECT_TRUE(beta[2]);
    const auto is_null = nulls->IsNull();
    EXPECT_EQ(is_null.count(), 1);
    EXPECT_TRUE(is_null[1]);
}

class TextMatchIndexLoaderTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        old_enabled_ = milvus::storage::LoadAsyncReadEnabled();
        old_workers_ = storage::GetAsyncLoadThreadPoolSize();
        old_slots_ =
            storage::LoadAdmissionController::GetInstance().CapacitySlots();
        storage::SetAsyncLoadThreadPoolSize(1);
        storage::LoadAdmissionController::GetInstance().SetCapacitySlots(1);
        milvus::storage::SetLoadAsyncReadEnabled(true);
    }
    void
    TearDown() override {
        auto& admission = storage::LoadAdmissionController::GetInstance();
        const bool available =
            admission.TryAcquire({0, 1}, storage::LoadSchedulingPriority::High);
        EXPECT_TRUE(available);
        if (available)
            admission.Release({0, 1});
        admission.SetCapacitySlots(old_slots_);
        storage::SetAsyncLoadThreadPoolSize(old_workers_);
        milvus::storage::SetLoadAsyncReadEnabled(old_enabled_);
    }
    test::ScopedLoadTransientBudget budget_{64 * 1024 * 1024};
    bool old_enabled_{};
    int old_workers_{};
    size_t old_slots_{};
};

TEST_F(TextMatchIndexLoaderTest, CachedIndexCreatesRequestReaders) {
    storage::text_test::TextPublicationFixture fixture;
    for (const bool packed : {false, true}) {
        const auto stats = fixture.Publish(packed);
        for (const bool async : {false, true}) {
            milvus::storage::SetLoadAsyncReadEnabled(async);
            for (const bool warmup : {false, true}) {
                SCOPED_TRACE(::testing::Message() << packed << async << warmup);
                auto config = fixture.LoadConfig(stats, true);
                TextMatchIndexLoader translator({true,
                                                 3,
                                                 101,
                                                 "{}",
                                                 stats.MemSize(),
                                                 3,
                                                 warmup ? "sync" : "disable",
                                                 ""},
                                                fixture.context,
                                                config);
                auto index = translator.CreateIndex(nullptr);
                ASSERT_NE(index, nullptr);
                EXPECT_EQ(index->Metadata().count, 3);
                OpContext context;
                auto reader = index->CreateReader(&context);
                index->CancelWarmup();
                index.reset();
                CheckTextReader(*reader);
            }
        }
    }
}

TEST_F(TextMatchIndexLoaderTest, NativePublicationUsesDeclaredVersion) {
    for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
        storage::text_test::TextPublicationFixture fixture;
        const auto stats = fixture.PublishVersion(6, mode);
        for (bool mmap : {false, true}) {
            for (bool async : {false, true}) {
                milvus::storage::SetLoadAsyncReadEnabled(async);
                auto config = fixture.LoadConfig(stats, mmap);
                config[index::SCALAR_INDEX_ENGINE_VERSION] = 6;
                TextMatchIndexLoader loader(
                    {mmap, 3, 101, "{}", stats.MemSize(), 3, "disable", ""},
                    fixture.context,
                    config);
                const auto usage = loader.EstimatedResources();
                EXPECT_EQ(usage.resident.file_bytes, 0);
                EXPECT_EQ(usage.shared_overhead.memory_bytes, 0);
                auto owner = loader.CreateIndex(nullptr);
                auto reader = owner->CreateReader(nullptr);
                owner.reset();
                CheckTextReader(*reader);
                const auto* text =
                    dynamic_cast<const index::ITextMatchReader*>(reader.get());
                EXPECT_EQ(text->PhraseMatchQuery("alpha", 0).count(), 1);
                EXPECT_EQ(text->FuzzyMatchQuery("alpa", 1).count(), 1);
            }
        }
    }
}

TEST_F(TextMatchIndexLoaderTest, SegmentPreservesNativeTextVersion) {
    auto& settings = SegcoreConfig::default_config();
    const auto old_lazy = settings.get_lazy_index_slot_enabled();
    auto restore = folly::makeGuard(
        [&] { settings.set_lazy_index_slot_enabled(old_lazy); });
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    const auto field = schema->AddDebugVarcharField(FieldName("text"),
                                                    DataType::VARCHAR,
                                                    64,
                                                    true,
                                                    true,
                                                    true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema->set_primary_field_id(pk);
    for (const auto mode : milvus::index::test::AvocetTestBackendIds()) {
        storage::text_test::TextPublicationFixture fixture;
        const auto stats = fixture.PublishVersion(6, mode);
        const auto config = fixture.LoadConfig(stats, false);
        auto info = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
        info->set_collectionid(1);
        info->set_partitionid(2);
        info->set_fieldid(field.get());
        info->set_buildid(1000);
        info->set_version(1);
        info->set_index_size(stats.MemSize());
        info->set_current_scalar_index_version(6);
        info->set_warmup_policy("disable");
        info->set_base_path(config.at(STATS_BASE_PATH_KEY).get<std::string>());
        *info->mutable_schema() = schema->operator[](field).ToProto();
        for (const auto& file : stats.Files()) info->add_files(file.file_name);
        for (bool lazy : {false, true}) {
            settings.set_lazy_index_slot_enabled(lazy);
            for (bool mmap : {false, true}) {
                info->set_enable_mmap(mmap);
                auto segment = CreateSealedSegment(schema, empty_index_meta, 3);
                auto* sealed =
                    dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
                ASSERT_NE(sealed, nullptr);
                proto::segcore::SegmentLoadInfo load;
                load.set_segmentid(3);
                load.set_num_of_rows(3);
                sealed->SetLoadInfo(load);
                auto request =
                    std::make_shared<proto::indexcgo::LoadTextIndexInfo>(*info);
                sealed->TestLoadTextIndexFromFiles(request);
                request.reset();
                const auto entries = sealed->IndexRegistrations(field);
                ASSERT_EQ(entries.size(), 1);
                auto reader =
                    sealed->CreateIndexReader(nullptr, entries.front().key);
                segment.reset();
                CheckTextReader(*reader);
            }
        }
    }
}

TEST_F(TextMatchIndexLoaderTest, NativeVersionConflictsAndCancellation) {
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.PublishVersion(6, "resident");
    const TextMatchIndexLoadInfo info{
        false, 3, 101, "{}", stats.MemSize(), 3, "disable", ""};
    auto config = fixture.LoadConfig(stats, false);
    for (const auto version : {0, 5, 7}) {
        if (version)
            config[index::SCALAR_INDEX_ENGINE_VERSION] = version;
        else
            config.erase(index::SCALAR_INDEX_ENGINE_VERSION);
        try {
            TextMatchIndexLoader loader(info, fixture.context, config);
            loader.CreateIndex(nullptr)->CreateReader(nullptr)->Prefetch();
            FAIL() << "missing or conflicting native version accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }
    config[index::SCALAR_INDEX_ENGINE_VERSION] = 6;
    folly::CancellationSource cancel;
    OpContext operation(cancel.getToken());
    cancel.requestCancellation();
    try {
        TextMatchIndexLoader loader(info, fixture.context, config, &operation);
        FAIL() << "cancelled metadata inspection accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    TextMatchIndexLoader loader(info, fixture.context, config);
    try {
        loader.CreateIndex(&operation);
        FAIL() << "cancelled text load accepted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    CheckTextReader(*loader.CreateIndex(nullptr)->CreateReader(nullptr));
}

TEST_F(TextMatchIndexLoaderTest,
       LegacyVersionsStayReadableAndCannotBecomeNative) {
    for (const auto version : {1, 3, 5}) {
        storage::text_test::TextPublicationFixture fixture;
        const auto stats = fixture.PublishVersion(version);
        const TextMatchIndexLoadInfo info{
            false, 3, 101, "{}", stats.MemSize(), 3, "disable", ""};
        auto config = fixture.LoadConfig(stats, false);
        for (bool explicit_version : {false, true}) {
            if (explicit_version)
                config[index::SCALAR_INDEX_ENGINE_VERSION] = version;
            TextMatchIndexLoader loader(info, fixture.context, config);
            CheckTextReader(
                *loader.CreateIndex(nullptr)->CreateReader(nullptr));
        }
        config[index::SCALAR_INDEX_ENGINE_VERSION] = 6;
        try {
            TextMatchIndexLoader loader(info, fixture.context, config);
            loader.CreateIndex(nullptr)->CreateReader(nullptr)->Prefetch();
            FAIL() << "legacy text file accepted as native";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }
}

TEST_F(TextMatchIndexLoaderTest, LegacyResourceEstimateIncludesNullableBitmap) {
    milvus::storage::SetLoadAsyncReadEnabled(false);
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(false);
    ASSERT_GT(stats.MemSize(), 0);
    const auto bitmap_bytes =
        static_cast<int64_t>(TargetBitmap(3).size_in_bytes());
    for (const bool mmap : {false, true}) {
        auto config = fixture.LoadConfig(stats, mmap);
        TextMatchIndexLoader translator(
            {mmap, 3, 101, "{}", stats.MemSize(), 3, "", ""},
            fixture.context,
            config);
        auto [loaded, private_overhead, shared_overhead] =
            translator.EstimatedResources();
        const auto overhead = private_overhead + shared_overhead;
        EXPECT_EQ(loaded.memory_bytes,
                  (mmap ? bitmap_bytes : stats.MemSize() + bitmap_bytes) +
                      index::kScalarIndexFixedResidentBytes);
        EXPECT_EQ(loaded.file_bytes, mmap ? stats.MemSize() : 0);
        EXPECT_EQ(overhead.memory_bytes, mmap ? stats.MemSize() : 0);
        EXPECT_EQ(overhead.file_bytes, mmap ? 0 : stats.MemSize());
        // Zero index size adds no disk overhead, even with nullable rows.
        TextMatchIndexLoader zero_size_translator(
            {mmap, 3, 101, "{}", 0, 3, "", ""}, fixture.context, config);
        const auto [zero_loaded, zero_private, zero_shared] =
            zero_size_translator.EstimatedResources();
        const auto zero_overhead = zero_private + zero_shared;
        EXPECT_EQ(zero_loaded.memory_bytes,
                  bitmap_bytes + index::kScalarIndexFixedResidentBytes);
        EXPECT_EQ(zero_overhead.file_bytes, 0);
        auto cells = translator.CreateIndex(nullptr)->CreateReader(nullptr);
        ASSERT_NE(cells, nullptr);
        CheckTextReader(*cells);
    }
}

TEST_F(TextMatchIndexLoaderTest, LegacyReloadPinsModeAndRebindsCancellation) {
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(false);
    auto fs = std::make_shared<TextLoadFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    for (const bool mmap : {false, true}) {
        for (const bool planned_async : {false, true}) {
            SCOPED_TRACE(::testing::Message() << mmap << "/" << planned_async);
            milvus::storage::SetLoadAsyncReadEnabled(planned_async);
            fs->ResetCounts();
            auto config = fixture.LoadConfig(stats, mmap);
            TextMatchIndexLoader translator(
                {mmap, 3, 101, "{}", stats.MemSize(), 3, "", ""},
                fixture.context,
                config);
            const auto estimate = translator.EstimatedResources();
            milvus::storage::SetLoadAsyncReadEnabled(!planned_async);
            auto first = translator.CreateIndex(nullptr)->CreateReader(nullptr);
            CheckTextReader(*first);
            EXPECT_EQ(fs->async_opens.load() > 0, planned_async);
            // Only the NULL size probe uses Arrow; payloads use ChunkManager.
            EXPECT_EQ(fs->sync_opens.load(), planned_async ? 0 : 1);
            EXPECT_EQ(fs->sync_null_opens.load(), fs->sync_opens.load());
            fs->ResetCounts();
            folly::CancellationSource cancel;
            cancel.requestCancellation();
            OpContext operation(cancel.getToken());
            EXPECT_THROW(
                translator.CreateIndex(&operation)->CreateReader(&operation),
                SegcoreError);
            EXPECT_EQ(fs->async_opens.load(), 0);
            EXPECT_EQ(fs->sync_opens.load(), 0);
            auto second =
                translator.CreateIndex(nullptr)->CreateReader(nullptr);
            first.reset();
            CheckTextReader(*second);
            EXPECT_EQ(fs->async_opens.load() > 0, planned_async);
            // Only the NULL size probe uses Arrow; payloads use ChunkManager.
            EXPECT_EQ(fs->sync_opens.load(), planned_async ? 0 : 1);
            EXPECT_EQ(fs->sync_null_opens.load(), fs->sync_opens.load());
            const auto repeated = translator.EstimatedResources();
            EXPECT_EQ(estimate.resident, repeated.resident);
            EXPECT_EQ(estimate.private_overhead, repeated.private_overhead);
            EXPECT_EQ(estimate.shared_overhead, repeated.shared_overhead);
        }
    }
    EXPECT_TRUE(!std::filesystem::exists(fixture.root->Path() + "/loaded") ||
                std::filesystem::is_empty(fixture.root->Path() + "/loaded"));
}

TEST_F(TextMatchIndexLoaderTest, LegacyPreparationReleasedWhenWarmupDisabled) {
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(false);
    auto fs = std::make_shared<TextLoadFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    for (const bool mmap : {false, true}) {
        int cold_opens = 0;
        int warm_opens = 0;
        for (const auto* policy : {"disable", "sync"}) {
            TextMatchIndexLoader translator(
                {mmap, 3, 101, "{}", stats.MemSize(), 3, policy, ""},
                fixture.context,
                fixture.LoadConfig(stats, mmap));
            fs->ResetCounts();
            auto cells = translator.CreateIndex(nullptr)->CreateReader(nullptr);
            CheckTextReader(*cells);
            if (std::string_view(policy) == "disable") {
                cold_opens = fs->async_opens.load();
            } else {
                warm_opens = fs->async_opens.load();
            }
        }
        EXPECT_GT(cold_opens, warm_opens);
    }
}

TEST_F(TextMatchIndexLoaderTest, LegacyRemoteWaitDoesNotRetainLocalPool) {
    auto& pool = storage::LocalFileIOPool::GetInstance();
    auto restore = folly::makeGuard([&] { pool.Configure(0); });
    for (const bool mmap : {false, true}) {
        for (const bool sidecar : {false, true}) {
            for (const bool cancel_load : {false, true}) {
                SCOPED_TRACE(::testing::Message()
                             << mmap << "/" << sidecar << "/" << cancel_load);
                pool.Configure(1);
                storage::text_test::TextPublicationFixture fixture;
                const auto stats = fixture.Publish(false);
                auto config = fixture.LoadConfig(stats, mmap);
                auto fs =
                    std::make_shared<TextLoadFileSystem>(fixture.context.fs);
                std::shared_ptr<test::ControlledDirectReadFile> held;
                for (const auto& name : config.at(index::INDEX_FILES)
                                            .get<std::vector<std::string>>()) {
                    const auto path =
                        config.at(STATS_BASE_PATH_KEY).get<std::string>() +
                        "/" + name;
                    auto input =
                        fixture.context.fs->OpenInputFile(path).ValueOrDie();
                    auto bytes = input->ReadAt(0, input->GetSize().ValueOrDie())
                                     .ValueOrDie();
                    auto file =
                        std::make_shared<test::ControlledDirectReadFile>(
                            std::vector<uint8_t>(
                                bytes->data(), bytes->data() + bytes->size()));
                    fs->controlled.emplace(path, file);
                    if (!held && (name.find(index::INDEX_NULL_OFFSET) !=
                                  std::string::npos) == sidecar)
                        held = file;
                }
                ASSERT_NE(held, nullptr);
                fixture.context.fs = fs;
                TextMatchIndexLoader translator(
                    {mmap, 3, 101, "{}", stats.MemSize(), 3, "sync", ""},
                    fixture.context,
                    config);
                held->ResetCounters();
                held->SetAutoComplete(false);
                folly::CancellationSource cancel;
                OpContext operation(cancel.getToken());
                auto pending = std::async(std::launch::async, [&] {
                    auto reader = translator.CreateIndex(&operation)
                                      ->CreateReader(&operation);
                    CheckTextReader(*reader);
                    return reader;
                });
                auto complete = [&] {
                    held->SetAutoComplete(true);
                    for (size_t i = 0; i < held->DirectReadCalls().size(); ++i)
                        held->Complete(i);
                };
                auto drain = folly::makeGuard([&] {
                    complete();
                    if (pending.valid())
                        pending.wait();
                });
                ASSERT_TRUE(held->WaitForCallCount(1));
                auto disable =
                    std::async(std::launch::async, [&] { pool.Configure(0); });
                auto complete_before_join = folly::makeGuard(complete);
                EXPECT_EQ(disable.wait_for(std::chrono::seconds(2)),
                          std::future_status::ready);
                if (cancel_load)
                    cancel.requestCancellation();
                EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
                          std::future_status::timeout);
                complete();
                disable.get();
                const auto loaded =
                    std::filesystem::path(LocalStagingRoot()) /
                    TEXT_LOG_ROOT_PATH /
                    std::to_string(fixture.context.indexMeta.build_id) / "3" /
                    "101" / "index";
                if (cancel_load) {
                    try {
                        static_cast<void>(pending.get());
                        FAIL()
                            << "cancelled text load must not publish a reader";
                    } catch (const SegcoreError& error) {
                        EXPECT_EQ(error.get_error_code(), FollyCancel);
                    }
                } else {
                    auto cells = pending.get();
                    ASSERT_NE(cells, nullptr);
                    CheckTextReader(*cells);
                    EXPECT_EQ(!std::filesystem::is_empty(loaded), mmap);
                }
                EXPECT_TRUE(std::filesystem::is_empty(loaded));
            }
        }
    }
}

TEST_F(TextMatchIndexLoaderTest, LegacyPreparationHonorsCancellation) {
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(false);
    auto fs = std::make_shared<TextLoadFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    OpContext operation(cancel.getToken());
    EXPECT_THROW(
        (TextMatchIndexLoader({false, 3, 101, "{}", stats.MemSize(), 3, "", ""},
                              fixture.context,
                              fixture.LoadConfig(stats, false),
                              &operation)),
        SegcoreError);
    EXPECT_EQ(fs->async_opens.load(), 0);
    EXPECT_EQ(fs->sync_opens.load(), 0);
}

TEST_F(TextMatchIndexLoaderTest,
       PackedReloadPinsPlanningModeAcrossRolloutChanges) {
    storage::text_test::TextPublicationFixture fixture;
    const auto stats = fixture.Publish(true);
    auto fs = std::make_shared<TextLoadFileSystem>(fixture.context.fs);
    fixture.context.fs = fs;
    for (const bool mmap : {false, true}) {
        auto config = fixture.LoadConfig(stats, mmap);
        for (const bool planned_async : {false, true}) {
            milvus::storage::SetLoadAsyncReadEnabled(planned_async);
            TextMatchIndexLoader translator(
                {mmap, 3, 101, "{}", stats.MemSize(), 3, "", ""},
                fixture.context,
                config);
            const auto estimate = translator.EstimatedResources();
            for (const bool current_async : {true, false}) {
                milvus::storage::SetLoadAsyncReadEnabled(current_async);
                fs->ResetCounts();
                auto cells =
                    translator.CreateIndex(nullptr)->CreateReader(nullptr);
                ASSERT_NE(cells, nullptr);
                CheckTextReader(*cells);
                EXPECT_EQ(fs->sync_opens, planned_async ? 0 : 1);
                EXPECT_EQ(fs->async_opens, planned_async ? 1 : 0);
                const auto repeated = translator.EstimatedResources();
                EXPECT_EQ(estimate.resident, repeated.resident);
                EXPECT_EQ(estimate.private_overhead, repeated.private_overhead);
                EXPECT_EQ(estimate.shared_overhead, repeated.shared_overhead);

                // Direct registry callers can pin a mode too; an unpinned
                // context resolves the rollout setting for each complete load.
                for (const bool pinned : {false, true}) {
                    auto context = fixture.context;
                    context.use_async_load =
                        pinned ? std::optional<bool>(planned_async)
                               : std::nullopt;
                    storage::LoadOptions options;
                    options.enable_mmap = mmap;
                    options.params = config;
                    options.params["field_type"] = DataType::VARCHAR;
                    options.params["value_type"] = DataType::VARCHAR;
                    options.params["nested"] = true;
                    options.params["analyzer_params"] = "{}";
                    fs->ResetCounts();
                    auto reader =
                        index::LoaderRegistry::Instance()
                            .Lookup(index::families::kText)
                            .Load({index::IndexFiles{
                                       context,
                                       {stats.Files().front().file_name},
                                       index::PackedIndexStorageConfig{
                                           storage::ArtifactStorageNamespace::
                                               TextLog}},
                                   options,
                                   milvus::index::test::TestIndexCacheConfig()})
                            ->CreateReader(nullptr);
                    EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
                    EXPECT_TRUE(reader->Caps().nested);
                    CheckTextReader(*reader);
                    const bool expected_async =
                        pinned ? planned_async : current_async;
                    EXPECT_EQ(fs->sync_opens, expected_async ? 0 : 1);
                    EXPECT_EQ(fs->async_opens, expected_async ? 1 : 0);
                }
            }
        }
    }
    EXPECT_TRUE(std::filesystem::is_empty(fixture.root->Path() + "/loaded"));
}

TEST_F(TextMatchIndexLoaderTest,
       NativeReadSuspendsAndCancellationDrainsBeforeCleanup) {
    for (const bool mmap : {false, true}) {
        SCOPED_TRACE(mmap);
        storage::text_test::TextPublicationFixture fixture;
        const auto stats = fixture.Publish(true);
        auto config = fixture.LoadConfig(stats, mmap);
        config[LOAD_PRIORITY] = proto::common::LoadPriority::LOW;
        auto fs = std::make_shared<TextLoadFileSystem>(fixture.context.fs);
        for (const auto& name :
             config.at(index::INDEX_FILES).get<std::vector<std::string>>()) {
            const auto path =
                config.at(STATS_BASE_PATH_KEY).get<std::string>() + "/" + name;
            auto input = fixture.context.fs->OpenInputFile(path).ValueOrDie();
            const auto size = input->GetSize().ValueOrDie();
            std::vector<uint8_t> bytes(size);
            ASSERT_EQ(input->ReadAt(0, size, bytes.data()).ValueOrDie(), size);
            fs->controlled.emplace(
                path,
                std::make_shared<test::ControlledDirectReadFile>(
                    std::move(bytes)));
        }
        fixture.context.fs = fs;
        TextMatchIndexLoader translator(
            {mmap, 3, 101, "{}", stats.MemSize(), 3, "", ""},
            fixture.context,
            config);
        auto first = fs->controlled.begin()->second;
        first->ResetCounters();
        first->SetAutoComplete(false);
        folly::CancellationSource cancel;
        OpContext operation(cancel.getToken());
        auto pending = std::async(std::launch::async, [&] {
            auto reader =
                translator.CreateIndex(&operation)->CreateReader(&operation);
            CheckTextReader(*reader);
            return reader;
        });
        auto drain = folly::makeGuard([&] {
            cancel.requestCancellation();
            first->SetAutoComplete(true);
            for (size_t i = 0; i < first->DirectReadCalls().size(); ++i)
                first->Complete(i);
            pending.wait();
        });
        // Magic, footer and directory only reserve a slot; the next read also
        // reserves payload bytes. Keep it outstanding during cancellation.
        for (size_t i = 0; i < 3; ++i) {
            ASSERT_TRUE(first->WaitForCallCount(i + 1));
            first->Complete(i);
        }
        ASSERT_TRUE(first->WaitForCallCount(4));
        auto probe = std::make_shared<std::promise<void>>();
        auto ready = probe->get_future();
        storage::ResolveLoadExecutor({}, proto::common::LoadPriority::LOW)
            ->add([probe] { probe->set_value(); });
        EXPECT_EQ(ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        auto& admission = storage::LoadAdmissionController::GetInstance();
        const bool available =
            admission.TryAcquire({0, 1}, storage::LoadSchedulingPriority::High);
        EXPECT_FALSE(available);
        if (available)
            admission.Release({0, 1});
        cancel.requestCancellation();
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        first->SetAutoComplete(true);
        first->Complete(3);
        pending.wait();
        drain.dismiss();
        try {
            static_cast<void>(pending.get());
            FAIL() << "cancelled text load must not publish a reader";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        for (const auto& [path, file] : fs->controlled) {
            EXPECT_EQ(file->ReadAtCalls(), 0);
            EXPECT_EQ(file->AsyncReadCalls(), 0);
        }
        const auto loaded = fixture.root->Path() + "/loaded";
        EXPECT_TRUE(!std::filesystem::exists(loaded) ||
                    std::filesystem::is_empty(loaded));
    }
}

}  // namespace
}  // namespace milvus::segcore
