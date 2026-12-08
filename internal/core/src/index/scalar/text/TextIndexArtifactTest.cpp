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
#include "index/test_utils/LoaderTestAccess.h"
#include "folly/coro/BlockingWait.h"

#include <gtest/gtest.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <stdexcept>
#include <fstream>

#include "index/scalar/text/TextIndexLoader.h"
#include "index/test_utils/StorageTestUtils.h"

#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "index/Meta.h"
#include "common/OpContext.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/scalar/text/TextIndexLoader.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include "tantivy-wrapper.h"

namespace milvus::index::test {
namespace {

void
CheckCachedText() {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    ScalarTestData<std::string_view> data(
        {"apple", "banana", "banana", "pear"});
    data.validity.reset(3);
    const ScalarTestInput<std::string_view> input(data);
    auto artifact =
        backend.Build(input.View(), {.row_count = data.values.size()});
    for (const bool known_count : {false, true}) {
        for (const bool mmap : {false, true}) {
            for (const bool packed : {false, true}) {
                for (const bool async : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << packed << async << mmap << known_count);
                    auto staging = storage::LocalDirectory::CreateOwned(
                        std::filesystem::temp_directory_path().string(),
                        "text-cache-XXXXXX",
                        "Text cache test");
                    const auto persisted = packed ? SerializeV3(*artifact)
                                                  : SerializeV1V2(*artifact);
                    auto source = [&]() -> OpenedIndexSource {
                        if (!packed) {
                            return LegacyIndexSource{
                                std::make_shared<TestArtifactSource>(
                                    persisted, storage::Generation::V1V2),
                                async};
                        }
                        auto input =
                            std::make_shared<storage::RemoteInputStream>(
                                std::make_shared<arrow::io::BufferReader>(
                                    MakePackedArtifactBuffer(persisted)));
                        if (async) {
                            return PackedIndexSource{std::shared_ptr<
                                storage::AsyncIndexEntryReader>(
                                folly::coro::blockingWait(
                                    folly::coro::co_withExecutor(
                                        storage::ResolveLoadExecutor(
                                            {},
                                            proto::common::LoadPriority::HIGH),
                                        storage::AsyncIndexEntryReader::Open(
                                            input,
                                            0,
                                            proto::common::LoadPriority::
                                                HIGH))))};
                        }
                        return PackedIndexSource{
                            std::shared_ptr<storage::IndexEntryReader>(
                                storage::IndexEntryReader::Open(
                                    input, input->Size()))};
                    }();
                    storage::LoadOptions options;
                    options.params = backend.LoadParams({.row_count = 4});
                    options.enable_mmap = mmap;
                    if (known_count)
                        options.params[INDEX_NUM_ROWS_KEY] = 4;
                    else
                        options.params.erase(INDEX_NUM_ROWS_KEY);
                    options.mmap_dir_path = staging->Path();
                    IndexCacheConfig cache{
                        staging->Path(),
                        cachinglayer::Meta{
                            mmap ? cachinglayer::StorageType::DISK
                                 : cachinglayer::StorageType::MEMORY,
                            cachinglayer::CellIdMappingMode::IDENTICAL,
                            cachinglayer::CellDataType::OTHER,
                            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                            true},
                        {1024 * 1024, 1024 * 1024},
                        {},
                        4096};
                    auto index = LoaderRegistry::Instance()
                                     .Lookup(backend.Family())
                                     .Load({std::move(source), options, cache});
                    EXPECT_EQ(index->Metadata().count.has_value(), known_count);
                    folly::CancellationSource cancellation;
                    cancellation.requestCancellation();
                    OpContext cancelled(cancellation.getToken());
                    auto reader = index->CreateReader(&cancelled);
                    if (known_count)
                        EXPECT_EQ(reader->Count(), 4);
                    else
                        ExpectSegcoreError(ErrorCode::FollyCancel,
                                           [&] { (void)reader->Count(); });
                    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                    const auto* nulls =
                        dynamic_cast<const INullReader*>(reader.get());
                    ASSERT_NE(nulls, nullptr);
                    ExpectSegcoreError(ErrorCode::FollyCancel,
                                       [&] { (void)nulls->IsNull(); });
                    index->CancelWarmup();
                    OpContext retry;
                    reader = index->CreateReader(&retry);
                    index.reset();
                    EXPECT_EQ(reader->Count(), 4);
                    nulls = dynamic_cast<const INullReader*>(reader.get());
                    ASSERT_NE(nulls, nullptr);
                    const auto result = nulls->IsNull();
                    EXPECT_EQ(result.count(), 1);
                    EXPECT_TRUE(result[3]);
                    const auto* text =
                        dynamic_cast<const ITextMatchReader*>(reader.get());
                    ASSERT_NE(text, nullptr);
                    EXPECT_EQ(text->MatchQuery("banana", 1).count(), 2);
                    EXPECT_EQ(text->PhraseMatchQuery("banana", 0).count(), 2);
                    EXPECT_EQ(text->FuzzyMatchQuery("banan", 1).count(), 2);
                }
            }
        }
    }
}

TEST(TextIndexArtifactTest, CachedStorageLoadsWithRequestContext) {
    CheckCachedText();
}

TEST(TextIndexArtifactTest, WarmupRejectsCountMismatchBeforePublication) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    ScalarTestData<std::string_view> data(
        {"apple", "banana", "banana", "pear"});
    data.validity.reset(3);
    const ScalarTestInput<std::string_view> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = 4});
    for (const bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "text-bad-count-XXXXXX",
            "text count test");
        const auto persisted =
            packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
        auto source = [&]() -> OpenedIndexSource {
            if (!packed)
                return LegacyIndexSource{
                    std::make_shared<TestArtifactSource>(
                        persisted, storage::Generation::V1V2),
                    false};
            auto input = std::make_shared<storage::RemoteInputStream>(
                std::make_shared<arrow::io::BufferReader>(
                    MakePackedArtifactBuffer(persisted)));
            return PackedIndexSource{std::shared_ptr<storage::IndexEntryReader>(
                storage::IndexEntryReader::Open(input, input->Size()))};
        }();
        storage::LoadOptions options;
        options.params = backend.LoadParams({.row_count = 4});
        options.params[INDEX_NUM_ROWS_KEY] = 3;
        options.enable_mmap = true;
        options.mmap_dir_path = staging->Path();
        IndexCacheConfig cache{
            staging->Path(),
            cachinglayer::Meta{cachinglayer::StorageType::DISK,
                               cachinglayer::CellIdMappingMode::IDENTICAL,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Sync,
                               true},
            {1024 * 1024, 1024 * 1024},
            {},
            4096};
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            (void)LoaderRegistry::Instance()
                .Lookup(backend.Family())
                .Load({std::move(source), options, cache});
        });
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
    }
}

TEST(TextIndexCacheTest, HostReloadDoesNotReadTantivyPayloads) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    for (const bool nullable : {false, true}) {
        ScalarTestData<std::string_view> data(
            {"apple", "banana", "banana", "pear"});
        if (nullable)
            data.validity.reset(3);
        else
            data.validity_present = false;
        const ScalarTestInput<std::string_view> input(data);
        auto artifact = backend.Build(input.View(), {.row_count = 4});
        for (const bool packed : {false, true}) {
            for (const bool async : {false, true}) {
                for (const bool mmap : {false, true}) {
                    for (const bool known : {false, true}) {
                        SCOPED_TRACE(::testing::Message()
                                     << nullable << packed << async << mmap
                                     << known);
                        auto persisted = packed ? SerializeV3(*artifact)
                                                : SerializeV1V2(*artifact);
                        std::shared_ptr<arrow::Buffer> bytes;
                        std::vector<storage::EntryMeta> entries;
                        auto source = [&]() -> OpenedIndexSource {
                            if (!packed)
                                return LegacyIndexSource{
                                    std::make_shared<TestArtifactSource>(
                                        persisted, storage::Generation::V1V2),
                                    async};
                            bytes = MakePackedArtifactBuffer(persisted);
                            auto input =
                                std::make_shared<storage::RemoteInputStream>(
                                    std::make_shared<arrow::io::BufferReader>(
                                        bytes));
                            auto result =
                                folly::coro::blockingWait(OpenPackedIndexStream(
                                    input,
                                    0,
                                    3,
                                    async,
                                    proto::common::LoadPriority::HIGH));
                            entries = result.Directory().Entries();
                            return result;
                        }();
                        auto staging = storage::LocalDirectory::CreateOwned(
                            "/tmp", "text-host-XXXXXX", "text host reload");
                        storage::LoadOptions options;
                        options.params = backend.LoadParams({.row_count = 4});
                        if (known)
                            options.params[INDEX_NUM_ROWS_KEY] = 4;
                        else
                            options.params.erase(INDEX_NUM_ROWS_KEY);
                        options.enable_mmap = mmap;
                        options.mmap_dir_path = staging->Path();
                        auto config = TestIndexCacheConfig();
                        config.meta.cache_warmup_policy =
                            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                        config.meta.support_eviction = true;
                        config.loading_overhead = {65536, 65536};
                        config.shared_loading_overhead = {65536, 0};
                        auto group =
                            cachinglayer::Manager::CreateLoadingOverheadGroup(
                                cachinglayer::LoadingOverheadDimension::kMemory,
                                cachinglayer::LoadingOverheadPolicy::Executor(
                                    1));
                        config.meta.loading_overhead_config =
                            cachinglayer::LoadingOverheadConfig{
                                cachinglayer::LoadingOverheadGroupBinding{
                                    group, 65536},
                                std::nullopt};
                        auto index = std::dynamic_pointer_cast<TextIndex>(
                            LoaderRegistry::Instance()
                                .Lookup(backend.Family())
                                .Load({std::move(source), options, config}));
                        ASSERT_NE(index, nullptr);
                        EXPECT_EQ(index->Metadata().count.has_value(), known);
                        auto host =
                            LoaderTestAccess::TantivyHostDataSlot(*index);
                        auto reader_slot =
                            LoaderTestAccess::TantivyReaderSlot(*index);
                        ASSERT_NE(host, nullptr);
                        EXPECT_EQ(host->meta()
                                      ->loading_overhead_config->memory->group,
                                  group);
                        auto reader = index->CreateReader(nullptr);
                        auto* text =
                            dynamic_cast<ITextMatchReader*>(reader.get());
                        ASSERT_NE(text, nullptr);
                        EXPECT_EQ(text->MatchQuery("banana", 1).count(), 2);
                        EXPECT_EQ(host->size_of_cell(0).memory_bytes,
                                  sizeof(TextIndexData) + (nullable ? 8 : 0));
                        EXPECT_FALSE(host->ManualEvict(0));
                        reader.reset();
                        ASSERT_TRUE(host->ManualEvict(0));
                        ASSERT_TRUE(reader_slot->ManualEvict(0));
                        uint8_t* null_byte = nullptr;
                        if (packed) {
                            for (const auto& entry : entries) {
                                if (entry.plaintext_size == 0 ||
                                    entry.name ==
                                        storage::MILVUS_V3_META_ENTRY_NAME)
                                    continue;
                                const auto offset =
                                    std::get<storage::PlainEntrySource>(
                                        entry.source)
                                        .remote_offset;
                                if (entry.name == INDEX_NULL_OFFSET)
                                    null_byte = bytes->mutable_data() + offset;
                                else
                                    bytes->mutable_data()[offset] ^= 1;
                            }
                        } else {
                            for (auto& [name, payload] : persisted.entries) {
                                if (name == INDEX_NULL_OFFSET) {
                                    if (!payload.empty())
                                        null_byte = payload.data();
                                } else {
                                    payload.clear();
                                }
                            }
                        }
                        reader = index->CreateReader(nullptr);
                        auto* nulls = dynamic_cast<INullReader*>(reader.get());
                        ASSERT_NE(nulls, nullptr);
                        if (nullable) {
                            ASSERT_NE(null_byte, nullptr);
                            const auto original = *null_byte;
                            *null_byte =
                                4;  // Invalid offset for legacy; checksum mismatch for packed.
                            EXPECT_THROW(nulls->IsNull(), SegcoreError);
                            *null_byte = original;
                        }
                        EXPECT_EQ(nulls->IsNull().count(), nullable ? 1 : 0);
                        EXPECT_FALSE(reader_slot->IsCached(0));
                        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                        text = dynamic_cast<ITextMatchReader*>(reader.get());
                        EXPECT_THROW(text->MatchQuery("banana", 1),
                                     SegcoreError);
                        EXPECT_EQ(nulls->IsNull().count(), nullable ? 1 : 0);
                        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                    }
                }
            }
        }
    }
}

TEST(TextIndexCacheTest, ValidityLoadsIndependentlyAndTextQueriesRetry) {
    using Resource = tantivy::TantivyReaderResource;
    auto writer = std::make_shared<tantivy::TantivyIndexWrapper>(
        "values",
        true,
        "",
        TANTIVY_INDEX_LATEST_VERSION,
        "milvus_tokenizer",
        R"({"tokenizer":"standard"})",
        "");
    const std::string docs[] = {"apple banana", ""};
    writer->add_data<std::string>(docs, 2, 0);
    writer->commit();
    auto snapshot = writer->create_snapshot_reader(SetBitsetSealed);
    snapshot->register_tokenizer("milvus_tokenizer",
                                 R"({"tokenizer":"standard"})");
    writer.reset();
    int reader_loads = 0;
    auto config = TestIndexCacheConfig();
    config.meta.cache_warmup_policy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    config.meta.support_eviction = true;
    auto load_reader =
        [&,
         snapshot](OpContext*) -> folly::coro::Task<std::unique_ptr<Resource>> {
        if (++reader_loads == 1)
            throw std::runtime_error("injected text reader failure");
        co_return std::make_unique<Resource>(
            snapshot->CreateView(), cachinglayer::ResourceUsage{1024, 0});
    };
    auto wrapper = std::make_shared<tantivy::TantivyIndexWrapper>(
        std::make_unique<SingleCellIndexStorageTranslator<Resource>>(
            config, false, std::move(load_reader)));
    int host_loads = 0;
    size_t host_count = 2;
    config.key += ".host";
    auto host =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<TextIndexData>(
            std::make_unique<SingleCellIndexStorageTranslator<TextIndexData>>(
                config,
                false,
                [&](OpContext*)
                    -> folly::coro::Task<std::unique_ptr<TextIndexData>> {
                    ++host_loads;
                    const std::vector<size_t> nulls{1};
                    co_return std::make_unique<TextIndexData>(
                        SharedValidityBitmap::FromValidatedNullOffsets(
                            host_count, nulls));
                }));
    const IndexMetadata metadata{ReaderCaps{.text_match = true},
                                 Domain::Row,
                                 DataType::VARCHAR,
                                 std::nullopt};
    auto index = std::make_shared<TextIndex>(wrapper, host, metadata);
    auto reader = index->CreateReader(nullptr);
    auto* nulls = dynamic_cast<INullReader*>(reader.get());
    auto* text = dynamic_cast<ITextMatchReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    ASSERT_NE(text, nullptr);
    EXPECT_TRUE(nulls->IsNull()[1]);
    EXPECT_EQ(reader_loads, 0);
    EXPECT_EQ(host_loads, 1);
    EXPECT_FALSE(host->ManualEvict(0));
    EXPECT_THROW(text->MatchQuery("apple", 1), std::runtime_error);
    EXPECT_TRUE(text->MatchQuery("apple", 1)[0]);
    EXPECT_TRUE(text->PhraseMatchQuery("apple banana", 0)[0]);
    EXPECT_TRUE(text->FuzzyMatchQuery("appl", 1)[0]);
    EXPECT_EQ(reader_loads, 2);
    EXPECT_EQ(host_loads, 1);
    auto retained_validity =
        dynamic_cast<TextIndexReader*>(reader.get())->Validity();
    reader.reset();
    EXPECT_FALSE(host->ManualEvict(0));
    retained_validity.reset();
    ASSERT_TRUE(host->ManualEvict(0));
    auto reader_slot = LoaderTestAccess::TantivyReaderSlot(*index);
    ASSERT_TRUE(reader_slot->ManualEvict(0));
    reader = index->CreateReader(nullptr);
    nulls = dynamic_cast<INullReader*>(reader.get());
    EXPECT_TRUE(nulls->IsNull()[1]);
    EXPECT_EQ(reader_loads, 2);
    EXPECT_EQ(host_loads, 2);
    reader->Prefetch();
    EXPECT_EQ(reader_loads, 3);
    reader.reset();
    ASSERT_TRUE(host->ManualEvict(0));
    host_count = 3;
    reader = index->CreateReader(nullptr);
    text = dynamic_cast<ITextMatchReader*>(reader.get());
    EXPECT_THROW(reader->Prefetch(), SegcoreError);
    EXPECT_THROW(text->MatchQuery("apple", 1), SegcoreError);
    EXPECT_THROW(text->PhraseMatchQuery("apple banana", 0), SegcoreError);
    EXPECT_THROW(text->FuzzyMatchQuery("appl", 1), SegcoreError);
    auto known_metadata = metadata;
    known_metadata.count = 2;
    auto known = std::make_shared<TextIndex>(wrapper, host, known_metadata);
    auto known_reader = known->CreateReader(nullptr);
    EXPECT_THROW(dynamic_cast<INullReader*>(known_reader.get())->IsNull(),
                 SegcoreError);
    EXPECT_EQ(reader_loads, 3);
}

TEST(TextIndexCacheTest, FreshSlotUsesEachReadersContext) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::vector<int32_t> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<std::unique_ptr<TextIndexStorage>> {
        priorities.push_back(ctx->runtime_load_priority.value_or(-1));
        auto directory = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "text-pin-XXXXXX",
            "text pin test");
        auto engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            "values",
            true,
            "",
            TANTIVY_INDEX_LATEST_VERSION,
            "milvus_tokenizer",
            R"({"tokenizer":"standard"})",
            "");
        const std::string docs[] = {"apple", "banana"};
        engine->add_data<std::string>(docs, 2, 0);
        engine->commit();
        engine = engine->create_snapshot_reader(SetBitsetSealed);
        engine->register_tokenizer("milvus_tokenizer",
                                   R"({"tokenizer":"standard"})");
        co_return std::make_unique<TextIndexStorage>(
            std::move(directory),
            std::move(engine),
            std::make_shared<const std::vector<size_t>>(),
            2,
            DataType::VARCHAR,
            false,
            0);
    };
    IndexCacheConfig cache{
        "text-storage-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        4096};
    std::weak_ptr<cachinglayer::CacheSlot<TextIndexStorage>> slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<cachinglayer::CacheSlot<TextIndexStorage>>(
            std::make_unique<
                SingleCellIndexStorageTranslator<TextIndexStorage>>(
                cache, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return std::make_shared<TextIndex>(
            slot,
            IndexMetadata{ReaderCaps{.text_match = true},
                          Domain::Row,
                          DataType::VARCHAR,
                          2});
    };
    auto index = make_index();
    OpContext first_ctx;
    first_ctx.runtime_load_priority = 0;
    OpContext second_ctx;
    second_ctx.runtime_load_priority = 1;
    auto first = index->CreateReader(&first_ctx);
    EXPECT_EQ(first->Count(), 2);
    EXPECT_TRUE(priorities.empty());
    const auto* text = dynamic_cast<const ITextMatchReader*>(first.get());
    ASSERT_NE(text, nullptr);
    EXPECT_EQ(text->MatchQuery("apple", 1).count(), 1);
    const auto scanned = first_ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned, 0);
    EXPECT_EQ(text->MatchQuery("banana", 1).count(), 1);
    auto validity =
        dynamic_cast<const TextIndexReader*>(first.get())->Validity();
    EXPECT_EQ(validity->Count(), 2);
    EXPECT_EQ(first_ctx.storage_usage.scanned_total_bytes.load(), scanned);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0}));
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    first.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    EXPECT_EQ(validity->Count(), 2);
    validity.reset();
    EXPECT_TRUE(slot_lifetime.expired());
    index = make_index();
    auto second = index->CreateReader(&second_ctx);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0}));
    const auto* nulls = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 0);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0, 1}));
    EXPECT_GT(second_ctx.storage_usage.scanned_total_bytes.load(), 0);
    index.reset();
    second.reset();
    EXPECT_TRUE(slot_lifetime.expired());
}

TEST(TextIndexArtifactTest, WriterBudgetConstantsMatchBuildAndGrowingModes) {
    EXPECT_EQ(tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
              500UL * 1024 * 1024);
    EXPECT_EQ(tantivy::GROWING_TEXT_MEMORY_BUDGET_IN_BYTES, 15UL * 1024 * 1024);
}

storage::ArtifactPtr
BuildText(const ReaderBackend& backend, bool nullable) {
    ScalarTestData<std::string_view> data(
        {"alpha beta", "beta gamma", "alpha"});
    if (nullable) {
        data.validity.reset(1);
    } else {
        data.validity_present = false;
    }
    data.batch_sizes = {1, 2};
    const ScalarTestInput<std::string_view> input(data);
    return backend.Build(input.View(), {.row_count = data.values.size()});
}

TEST(TextIndexArtifactTest, PackedStorageAccountsNullableHeapAndMmap) {
    for (const auto name : {"TextVarcharV7Heap", "TextVarcharV7Mmap"}) {
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>(name);
        auto artifact = BuildText(backend, true);
        auto storage = OpenV3Storage<TextIndexLoader>(
            backend, SerializeV3(*artifact), {.row_count = 3});
        const auto usage = storage->CellByteSize();
        EXPECT_EQ(usage.memory_bytes, storage->MemoryUsage());
        EXPECT_GE(usage.memory_bytes, TargetBitmap(3).size_in_bytes());
        EXPECT_EQ(usage.file_bytes > 0, backend.MmapRequested());
        auto index = std::make_shared<TextIndex>(std::move(storage));
        auto reader = index->CreateReader(nullptr);
        const auto* text = dynamic_cast<const ITextMatchReader*>(reader.get());
        ASSERT_NE(text, nullptr);
        EXPECT_EQ(text->MatchQuery("alpha", 1).count(), 2);
    }
}

TEST(TextIndexArtifactTest, LegacyV5DirectoryAndValidityRoundTrip) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV5Heap");
    auto artifact = BuildText(backend, true);
    auto buffers = SerializeV1V2(*artifact);
    auto reader = OpenV1V2(backend, buffers);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 3);

    const auto* text = dynamic_cast<const ITextMatchReader*>(reader.get());
    ASSERT_NE(text, nullptr);
    const auto alpha = text->MatchQuery("alpha", 1);
    ASSERT_EQ(alpha.size(), 3);
    EXPECT_TRUE(alpha[0]);
    EXPECT_FALSE(alpha[1]);
    EXPECT_TRUE(alpha[2]);

    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    const auto is_null = nulls->IsNull();
    EXPECT_FALSE(is_null[0]);
    EXPECT_TRUE(is_null[1]);
    EXPECT_FALSE(is_null[2]);
}

TEST(TextIndexArtifactTest, LocalBuildStorageOutlivesArtifactAndInput) {
    std::unique_ptr<TextIndexStorage> storage;
    {
        ScalarTestData<std::string_view> data(
            {"alpha", "ignored", "alpha beta"});
        data.validity.reset(1);
        const ScalarTestInput<std::string_view> input(data);
        const auto view = input.View();
        TextIndexBuildParams params{
            .field_name = "text",
            .tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION,
            .unique_id = "local-storage-test"};
        TextIndexBuilder builder(std::move(params));
        for (const auto& batch : view.batches) {
            builder.AddBatch(batch);
        }
        auto artifact = std::move(builder).Finish(3);
        storage = std::move(*artifact).IntoStorage();
    }
    ASSERT_NE(storage, nullptr);
    EXPECT_EQ(storage->count_, 3);
    EXPECT_GT(storage->CellByteSize().memory_bytes, 0);
    EXPECT_EQ(storage->CellByteSize().file_bytes, 0);
    auto index = std::make_shared<TextIndex>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    index.reset();
    const auto* text = dynamic_cast<const ITextMatchReader*>(reader.get());
    ASSERT_NE(text, nullptr);
    const auto matches = text->MatchQuery("alpha", 1);
    ASSERT_EQ(matches.size(), 3);
    EXPECT_TRUE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_TRUE(matches[2]);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    const auto is_null = nulls->IsNull();
    EXPECT_FALSE(is_null[0]);
    EXPECT_TRUE(is_null[1]);
    EXPECT_FALSE(is_null[2]);
}

TEST(TextIndexArtifactTest, IncrementalBuildConsumesBorrowedBatchImmediately) {
    TextIndexBuildParams params{
        .field_name = "text",
        .tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION,
        .unique_id = "incremental-borrowed-input"};
    TextIndexBuilder builder(std::move(params));
    std::string value;
    std::string_view view;
    bool valid = true;
    for (const auto& text : {"alpha", "ignored", "alpha beta"}) {
        value = text;
        view = value;
        valid = value != "ignored";
        builder.AddBatch({std::span<const std::string_view>(&view, 1),
                          ValidityView::FromExpanded(&valid)});
        value.clear();
        view = {};
        valid = false;
    }
    auto artifact = std::move(builder).Finish(3);
    auto storage = std::move(*artifact).IntoStorage();
    auto index = std::make_shared<TextIndex>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    const auto* text = dynamic_cast<const ITextMatchReader*>(reader.get());
    ASSERT_NE(text, nullptr);
    const auto matches = text->MatchQuery("alpha", 1);
    ASSERT_EQ(matches.size(), 3);
    EXPECT_TRUE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_TRUE(matches[2]);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    const auto is_null = nulls->IsNull();
    EXPECT_FALSE(is_null[0]);
    EXPECT_TRUE(is_null[1]);
    EXPECT_FALSE(is_null[2]);
    EXPECT_THROW(builder.AddBatch({}), SegcoreError);
    EXPECT_THROW(std::move(builder).Finish(0), SegcoreError);
}

TEST(TextIndexArtifactTest, IncrementalFinishChecksDeclaredRowCount) {
    for (const size_t expected_rows : {0, 2}) {
        TextIndexBuildParams params{
            .field_name = "text",
            .tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION,
            .unique_id = "incremental-row-count"};
        TextIndexBuilder builder(std::move(params));
        const std::string_view value = "alpha";
        builder.AddBatch({std::span<const std::string_view>(&value, 1), {}});
        EXPECT_THROW(std::move(builder).Finish(expected_rows), SegcoreError);
    }
    TextIndexBuildParams params{
        .field_name = "text",
        .tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION,
        .unique_id = "incremental-empty"};
    TextIndexBuilder builder(std::move(params));
    auto artifact = std::move(builder).Finish(0);
    auto storage = std::move(*artifact).IntoStorage();
    EXPECT_EQ(storage->count_, 0);
}

// Producer buffers expire after each callback; analyzer views expire on advance.
TEST(TextIndexArtifactTest, NativeBatchesOwnTokensAndPreserveRowPositions) {
    constexpr size_t rows = 4099;
    const auto text_for = [](size_t row) {
        if (row == 17) {
            std::string text;
            text.reserve(18000 * 6 + 4);
            for (size_t i = 0; i < 18000; ++i) text += "alpha ";
            return text + "beta";
        }
        if (row == 1023) {
            std::string text;
            text.reserve(20 * 60001);
            for (size_t i = 0; i < 20; ++i)
                text += std::string(60000, 'z') + ' ';
            return text;
        }
        if (row == 2047)
            return "alpha " + std::string(65531, 'z') + " beta";
        const char* values[] = {
            "ignored", "", "alpha", "beta", "alpha beta", "alpha gap beta"};
        return std::string(values[row % 6]);
    };
    for (const auto mode : milvus::index::test::AvocetTestReadPolicies()) {
        std::optional<TestArtifactData> expected;
        for (const size_t chunk : {1, 137}) {
            SCOPED_TRACE(::testing::Message() << int(mode) << '/' << chunk);
            TextIndexBuildSource source{
                .row_count = rows, .produce = [&](const auto& consume) {
                    consume(ScalarBuildBatch<std::string_view>{});
                    for (size_t start = 0; start < rows; start += chunk) {
                        const size_t count = std::min(chunk, rows - start);
                        std::vector<std::string> words;
                        words.reserve(count);
                        auto valid = std::make_unique<bool[]>(count);
                        for (size_t i = 0; i < count; ++i) {
                            words.push_back(text_for(start + i));
                            valid[i] = (start + i) % 6 != 0;
                        }
                        const auto views = MakeStringViews(words);
                        consume(ScalarBuildBatch<std::string_view>{
                            views, ValidityView::FromExpanded(valid.get())});
                        for (auto& word : words) word.assign("poison words");
                    }
                }};
            TextIndexBuildParams params;
            params.field_name = "text";
            params.scalar_version = AVOCET_MINIMUM_SCALAR_INDEX_VERSION;
            params.avocet_options["avocet_backend"] =
                mode == avocet::ReadPolicy::Pinned ? "resident"
                                                   : AVOCET_TEST_BACKEND_ID;
            params.analyzer_params = R"({"tokenizer":"whitespace"})";
            auto artifact = std::move(TextIndexBuilder(params)).Build(source);
            const auto bytes = SerializeV3(*artifact);
            if (expected)
                EXPECT_EQ(bytes.entries, expected->entries);
            else
                expected = bytes;
            auto index =
                std::make_shared<TextIndex>(std::move(*artifact).IntoStorage());
            auto reader = index->CreateReader(nullptr);
            artifact.reset();
            index.reset();
            ASSERT_EQ(reader->Count(), rows);
            const auto& text = dynamic_cast<const ITextMatchReader&>(*reader);
            const auto alpha = text.MatchQuery("alpha", 1);
            const auto phrase = text.PhraseMatchQuery("alpha beta", 0);
            const auto slop = text.PhraseMatchQuery("alpha beta", 1);
            const auto nulls =
                dynamic_cast<const INullReader&>(*reader).IsNull();
            const auto poison = text.MatchQuery("poison", 1);
            EXPECT_EQ(poison.count(), 0);
            for (size_t row = 0; row < rows; ++row) {
                const bool special = row == 17 || row == 2047;
                const bool ordinary = row != 1023 && !special;
                EXPECT_EQ(nulls[row], row % 6 == 0) << row;
                EXPECT_EQ(
                    alpha[row],
                    special || (ordinary &&
                                (row % 6 == 2 || row % 6 == 4 || row % 6 == 5)))
                    << row;
                EXPECT_EQ(phrase[row], row == 17 || (ordinary && row % 6 == 4))
                    << row;
                EXPECT_EQ(
                    slop[row],
                    special || (ordinary && (row % 6 == 4 || row % 6 == 5)))
                    << row;
            }
        }
    }
}

TEST(TextIndexArtifactTest,
     NativeBatchProducerFailureCleansTemporaryDirectory) {
    for (const auto mode : milvus::index::test::AvocetTestReadPolicies()) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "native-batch-failure-XXXXXX", "text batch failure test");
        TextIndexBuildParams params;
        params.field_name = "text";
        params.scalar_version = AVOCET_MINIMUM_SCALAR_INDEX_VERSION;
        params.avocet_options["avocet_backend"] =
            mode == avocet::ReadPolicy::Pinned ? "resident"
                                               : AVOCET_TEST_BACKEND_ID;
        params.local_dir = root->Path();
        const std::vector<std::string_view> values(1536, "alpha beta");
        const TextIndexBuildSource source{
            .row_count = 2048, .produce = [&](const auto& consume) {
                consume(ScalarBuildBatch<std::string_view>{values, {}});
                throw std::runtime_error("producer failed after partial batch");
            }};
        EXPECT_THROW(std::move(TextIndexBuilder(params)).Build(source),
                     std::runtime_error);
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    }
}

TEST(TextIndexArtifactTest, NativeBuildCancellationCleansPartialInput) {
    for (const auto mode : milvus::index::test::AvocetTestReadPolicies()) {
        for (const bool file_backed : {false, true}) {
            for (const int phase : {0, 1, 2, 3}) {
                SCOPED_TRACE(::testing::Message()
                             << int(mode) << '/' << file_backed << '/'
                             << phase);
                auto root = storage::LocalDirectory::CreateOwned(
                    "/tmp",
                    "native-text-cancel-XXXXXX",
                    "text cancellation test");
                folly::CancellationSource cancellation;
                OpContext context(cancellation.getToken());
                TextIndexBuildParams params;
                params.field_name = "text";
                params.scalar_version = AVOCET_MINIMUM_SCALAR_INDEX_VERSION;
                params.avocet_options["avocet_backend"] =
                    mode == avocet::ReadPolicy::Pinned ? "resident"
                                                       : AVOCET_TEST_BACKEND_ID;
                if (file_backed) {
                    params.local_dir = root->Path();
                    params.avocet_input_spill = AvocetInputSpill{4096, 1048576};
                }
                const std::vector<std::string_view> values(1024, "alpha beta");
                bool produced = false;
                bool second_batch_finished = false;
                TextIndexBuildSource source{
                    .row_count = 2048,
                    .produce =
                        [&](const auto& consume) {
                            produced = true;
                            consume(
                                ScalarBuildBatch<std::string_view>{values, {}});
                            if (phase == 1)
                                cancellation.requestCancellation();
                            consume(
                                ScalarBuildBatch<std::string_view>{values, {}});
                            second_batch_finished = true;
                            if (phase == 2)
                                cancellation.requestCancellation();
                        },
                    .op_context = &context};
                if (phase == 0)
                    cancellation.requestCancellation();
                try {
                    auto artifact =
                        std::move(TextIndexBuilder(params)).Build(source);
                    EXPECT_EQ(phase, 3)
                        << "cancelled build returned an artifact";
                    EXPECT_NE(artifact, nullptr);
                } catch (const SegcoreError& error) {
                    EXPECT_NE(phase, 3) << error.what();
                    EXPECT_EQ(error.get_error_code(), FollyCancel);
                }
                EXPECT_EQ(produced, phase != 0);
                EXPECT_EQ(second_batch_finished, phase >= 2);
                EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
            }
        }
    }
}

TEST(TextIndexArtifactTest, NativeLocalStorageOwnsFileAfterBuildRelease) {
    for (const auto* profile :
         {"TextAvocetResidentVarcharRam", "TextAvocetAdditionalVarcharRam"}) {
        if (!kHasAdditionalAvocetBackend &&
            std::string_view(profile).find("Additional") !=
                std::string_view::npos)
            continue;
        for (const auto backing :
             {avocet::CacheBacking::Memory, avocet::CacheBacking::LocalFile}) {
            SCOPED_TRACE(std::string(profile) + "/" +
                         std::to_string(static_cast<int>(backing)));
            auto root = storage::LocalDirectory::CreateOwned(
                "/tmp", "native-local-text-XXXXXX", "native local text test");
            avocet::LoadConfig config;
            config.backing = backing;
            config.local_directory = root->Path();
            auto artifact = BuildText(
                ScalarReaderBackends().Get<std::string_view>(profile), true);
            auto* text_artifact =
                dynamic_cast<TextIndexArtifact*>(artifact.get());
            ASSERT_NE(text_artifact, nullptr);
            auto storage = std::move(*text_artifact)
                               .MaterializeLocalStorage(config, nullptr);
            artifact.reset();
            ASSERT_NE(storage, nullptr);
            ASSERT_TRUE(storage->directory_);
            EXPECT_TRUE(storage->file_backed_);
            EXPECT_TRUE(std::holds_alternative<TextIndexStorage::Native>(
                storage->engine_));
            const auto directory = storage->directory_->Path();
            const auto file = directory + "/index.v3";
            ASSERT_TRUE(std::filesystem::is_regular_file(file));
            EXPECT_EQ(storage->CellByteSize().file_bytes,
                      std::filesystem::file_size(file));
            EXPECT_GT(storage->CellByteSize().memory_bytes, 0);
            auto index = std::make_shared<TextIndex>(std::move(storage));
            auto reader = index->CreateReader(nullptr);
            index.reset();
            const auto& query = dynamic_cast<const ITextMatchReader&>(*reader);
            const auto hits = query.MatchQuery("alpha", 1);
            ASSERT_EQ(hits.size(), 3);
            EXPECT_EQ(hits.count(), 2);
            EXPECT_TRUE(hits[0]);
            EXPECT_TRUE(hits[2]);
            const auto phrase = query.PhraseMatchQuery("alpha beta", 0);
            EXPECT_EQ(phrase.count(), 1);
            EXPECT_TRUE(phrase[0]);
            const auto nulls =
                dynamic_cast<const INullReader&>(*reader).IsNull();
            EXPECT_EQ(nulls.count(), 1);
            EXPECT_TRUE(nulls[1]);
            EXPECT_TRUE(std::filesystem::exists(directory));
            reader.reset();
            EXPECT_FALSE(std::filesystem::exists(directory));
            EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        }
    }
}

TEST(TextIndexArtifactTest,
     NativeLocalStorageFailuresCleanFilesAndPermitRetry) {
    for (const auto* failure : {"cancel", "limit", "parent"}) {
        SCOPED_TRACE(failure);
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "native-local-failure-XXXXXX", "native local text failure");
        auto artifact = BuildText(ScalarReaderBackends().Get<std::string_view>(
                                      "TextAvocetResidentVarcharRam"),
                                  true);
        auto* text_artifact = dynamic_cast<TextIndexArtifact*>(artifact.get());
        ASSERT_NE(text_artifact, nullptr);
        avocet::LoadConfig config;
        config.backing = avocet::CacheBacking::LocalFile;
        config.local_directory = root->Path();
        if (std::string_view(failure) == "cancel") {
            folly::CancellationSource cancelled;
            cancelled.requestCancellation();
            OpContext context(cancelled.getToken());
            ExpectSegcoreError(FollyCancel, [&] {
                std::move(*text_artifact)
                    .MaterializeLocalStorage(config, &context);
            });
        } else if (std::string_view(failure) == "limit") {
            config.max_resident_bytes = 1;
            ExpectSegcoreError(InsufficientResource, [&] {
                std::move(*text_artifact)
                    .MaterializeLocalStorage(config, nullptr);
            });
            config.max_resident_bytes = UINT64_MAX;
        } else {
            const auto blocked = root->Path() + "/blocked";
            {
                std::ofstream output(blocked);
                output << "occupied";
            }
            config.local_directory = blocked;
            ExpectSegcoreError(FileCreateFailed, [&] {
                std::move(*text_artifact)
                    .MaterializeLocalStorage(config, nullptr);
            });
            std::filesystem::remove(blocked);
            config.local_directory = root->Path();
        }
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
        auto storage =
            std::move(*text_artifact).MaterializeLocalStorage(config, nullptr);
        auto index = std::make_shared<TextIndex>(std::move(storage));
        auto reader = index->CreateReader(nullptr);
        EXPECT_EQ(dynamic_cast<const ITextMatchReader&>(*reader)
                      .MatchQuery("alpha", 1)
                      .count(),
                  2);
        const auto nulls = dynamic_cast<const INullReader&>(*reader).IsNull();
        EXPECT_EQ(nulls.count(), 1);
        EXPECT_TRUE(nulls[1]);
        reader.reset();
        index.reset();
        EXPECT_TRUE(std::filesystem::is_empty(root->Path()));
    }
}

TEST(TextIndexArtifactTest,
     NativeLocalStoragePreservesResidentAndAdditionalIo) {
    for (const bool resident : {false, true}) {
        if (!resident && !kHasAdditionalAvocetBackend)
            continue;
        for (const auto backing :
             {avocet::CacheBacking::Memory, avocet::CacheBacking::LocalFile}) {
            SCOPED_TRACE(::testing::Message()
                         << resident << "/" << static_cast<int>(backing));
            auto root = storage::LocalDirectory::CreateOwned(
                "/tmp", "native-local-io-XXXXXX", "native local text I/O");
            const auto* profile = resident ? "TextAvocetResidentVarcharRam"
                                           : "TextAvocetAdditionalVarcharRam";
            auto artifact = BuildText(
                ScalarReaderBackends().Get<std::string_view>(profile), true);
            avocet::LoadConfig config;
            config.backing = backing;
            config.local_directory = root->Path();
            auto storage =
                std::move(*dynamic_cast<TextIndexArtifact*>(artifact.get()))
                    .MaterializeLocalStorage(config, nullptr);
            const auto path = storage->directory_->Path() + "/index.v3";
            auto index = std::make_shared<TextIndex>(std::move(storage));
            auto reader = index->CreateReader(nullptr);
            std::filesystem::resize_file(path, 0);
            const auto query = [&] {
                return dynamic_cast<const ITextMatchReader&>(*reader)
                    .PhraseMatchQuery("alpha beta", 0);
            };
            if (resident) {
                const auto hits = query();
                EXPECT_EQ(hits.count(), 1);
                EXPECT_TRUE(hits[0]);
            } else {
                ExpectSegcoreError(FileReadFailed, [&] { query(); });
            }
        }
    }
}

TEST(TextIndexArtifactTest, RamArtifactExplicitlyRejectsSerialization) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharRamV7NonNull");
    auto artifact = BuildText(backend, false);
    TestArtifactData persisted;
    TestArtifactSink sink(persisted);
    ExpectSegcoreError(ErrorCode::UnexpectedError,
                       [&] { artifact->Serialize(sink); });
    EXPECT_TRUE(persisted.entries.empty());
    EXPECT_TRUE(persisted.metadata.empty());
}

TEST(TextIndexArtifactTest, V3PublishesFileInventoryAndNullState) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    auto artifact = BuildText(backend, true);
    const auto persisted = SerializeV3(*artifact);
    const auto files =
        persisted.metadata.at(FILE_NAMES).get<std::vector<std::string>>();
    EXPECT_FALSE(files.empty());
    EXPECT_EQ(persisted.metadata.at(HAS_NULL), true);
    EXPECT_TRUE(persisted.entries.contains(INDEX_NULL_OFFSET));
    for (const auto& file : files) {
        EXPECT_TRUE(persisted.entries.contains(file));
    }
}

TEST(TextIndexArtifactTest, PackedTargetsRetainMmapFilesAfterPlanRelease) {
    for (const auto name : {"TextVarcharV7Heap", "TextVarcharV7Mmap"}) {
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>(name);
        auto artifact = BuildText(backend, true);
        const auto persisted = SerializeV3(*artifact);
        nlohmann::json encoded = {{"entries", nlohmann::json::array()}};
        size_t offset = 0;
        for (const auto& [entry_name, bytes] : persisted.entries) {
            encoded["entries"].push_back({{"name", entry_name},
                                          {"offset", offset},
                                          {"size", bytes.size()},
                                          {"crc32", "00000000"}});
            offset += bytes.size();
        }
        const auto serialized = encoded.dump();
        auto [directory, encryption] = storage::ParseIndexEntryDirectory(
            std::span(reinterpret_cast<const uint8_t*>(serialized.data()),
                      serialized.size()),
            offset + serialized.size() + 4096);
        storage::LoadOptions opts;
        opts.params = backend.LoadParams({.row_count = 3});
        opts.enable_mmap = backend.MmapRequested();
        const nlohmann::json metadata = persisted.metadata;
        IIndexReaderBasePtr reader;
        std::vector<std::pair<std::string, bool>> paths;
        {
            auto plan = LoaderTestAccess::Plan<TextIndexLoader>(
                directory, metadata, opts);
            for (auto& entry : plan.entries) {
                const auto& bytes = persisted.entries.at(entry.name);
                if (auto* file =
                        std::get_if<storage::FileEntryTarget>(&entry.target)) {
                    paths.emplace_back(file->staging->path,
                                       file->staging->retain_on_success);
                    file->staging->Prepare(storage::io::Priority::MIDDLE);
                    file->staging->WriteAt(0, bytes.data(), bytes.size());
                    file->staging->Finish();
                } else {
                    const auto& memory =
                        std::get<storage::MemoryEntryTarget>(entry.target);
                    ASSERT_EQ(memory.bytes, bytes.size());
                    std::memcpy(memory.data, bytes.data(), bytes.size());
                }
            }
            reader =
                std::make_shared<TextIndex>(
                    folly::coro::blockingWait(
                        LoaderTestAccess::StorageFinisher<TextIndexLoader>()(
                            plan, opts, false)))
                    ->CreateReader(nullptr);
            plan.Commit();
        }
        ASSERT_NE(reader, nullptr);
        const auto* text = dynamic_cast<const ITextMatchReader*>(reader.get());
        ASSERT_NE(text, nullptr);
        const auto matches = text->MatchQuery("alpha", 1);
        ASSERT_EQ(matches.size(), 3);
        EXPECT_TRUE(matches[0]);
        EXPECT_FALSE(matches[1]);
        EXPECT_TRUE(matches[2]);
        const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        EXPECT_TRUE(nulls->IsNull()[1]);
        for (const auto& [path, retained] : paths) {
            EXPECT_EQ(std::filesystem::exists(path), retained);
        }
        reader.reset();
        for (const auto& [path, retained] : paths) {
            EXPECT_FALSE(std::filesystem::exists(path));
        }
    }
}

TEST(TextIndexArtifactTest, MissingFileInventoryIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<std::string_view>(
        "TextVarcharV7HeapNonNull");
    auto artifact = BuildText(backend, false);
    auto persisted = SerializeV3(*artifact);
    persisted.metadata.erase(FILE_NAMES);

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(TextIndexArtifactTest, MissingDeclaredEngineFileIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<std::string_view>(
        "TextVarcharV7HeapNonNull");
    auto artifact = BuildText(backend, false);
    auto persisted = SerializeV3(*artifact);
    const auto files =
        persisted.metadata.at(FILE_NAMES).get<std::vector<std::string>>();
    ASSERT_FALSE(files.empty());
    persisted.entries.erase(files.front());

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(TextIndexArtifactTest, NullSidecarMetadataMismatchIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    auto artifact = BuildText(backend, true);
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[HAS_NULL] = false;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(TextIndexArtifactTest, InvalidEngineFilesAreRejected) {
    const auto& backend = ScalarReaderBackends().Get<std::string_view>(
        "TextVarcharV7HeapNonNull");
    auto artifact = BuildText(backend, false);
    auto persisted = SerializeV3(*artifact);
    const auto files =
        persisted.metadata.at(FILE_NAMES).get<std::vector<std::string>>();
    ASSERT_FALSE(files.empty());
    for (const auto& file : files) {
        persisted.entries[file] = {0x00, 0x01};
    }

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(TextIndexArtifactTest, TextRamArtifactConvertsWithoutPersistence) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharRamV7");
    ScalarTestData<std::string_view> data({"alpha beta", "gamma"});
    data.validity_present = false;
    const ScalarTestInput<std::string_view> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = 2});

    auto* text_artifact = dynamic_cast<TextIndexArtifact*>(artifact.get());
    ASSERT_NE(text_artifact, nullptr);
    auto reader =
        std::make_shared<TextIndex>(std::move(*text_artifact).IntoStorage())
            ->CreateReader(nullptr);
    artifact.reset();
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 2);
    EXPECT_EQ(reader->CoordDomain(), Domain::Row);
    EXPECT_EQ(reader->ValueType(), DataType::VARCHAR);
    EXPECT_TRUE(reader->Caps().text_match);
    EXPECT_NE(dynamic_cast<const INullReader*>(reader.get()), nullptr);
}

TEST(TextIndexArtifactTest, PersistedArtifactCanThenBeConsumed) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("TextVarcharV7Heap");
    ScalarTestData<std::string_view> data({"alpha beta", "gamma"});
    data.validity_present = false;
    const ScalarTestInput<std::string_view> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = 2});
    ASSERT_NE(artifact, nullptr);

    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    EXPECT_FALSE(persisted.entries.empty());

    auto* text_artifact = dynamic_cast<TextIndexArtifact*>(artifact.get());
    ASSERT_NE(text_artifact, nullptr);
    auto reader =
        std::make_shared<TextIndex>(std::move(*text_artifact).IntoStorage())
            ->CreateReader(nullptr);
    artifact.reset();
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 2);
    EXPECT_EQ(reader->CoordDomain(), Domain::Row);
    EXPECT_EQ(reader->ValueType(), DataType::VARCHAR);
    EXPECT_TRUE(reader->Caps().text_match);
    EXPECT_NE(dynamic_cast<const INullReader*>(reader.get()), nullptr);
}

}  // namespace
}  // namespace milvus::index::test
