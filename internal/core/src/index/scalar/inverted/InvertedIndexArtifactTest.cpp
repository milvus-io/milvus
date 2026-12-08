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

#include <cstring>
#include <functional>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "index/Meta.h"
#include "cachinglayer/Metrics.h"
#include "common/Slice.h"
#include "index/scalar/inverted/InvertedIndexReader.h"
#include "index/scalar/json/JsonPathIndexReader.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/test_utils/LoaderTestAccess.h"
#include "index/contracts/query/INullReader.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"

namespace milvus::index::test {
namespace {

// Observe admission before the host decoder creates its validity bitmap.
class HostAdmissionSource final : public TestArtifactSource {
 public:
    using TestArtifactSource::TestArtifactSource;
    std::function<void()> before_null_read;
    std::function<void()> before_reader_read;

    std::vector<std::string>
    ReadEntriesToLocalDir(const std::vector<std::string>& names,
                          const std::string& local_dir) override {
        if (before_reader_read)
            before_reader_read();
        return TestArtifactSource::ReadEntriesToLocalDir(names, local_dir);
    }

    void
    ReadEntryToLocalFile(std::string_view name,
                         const std::string& local_path) override {
        if (name == INDEX_NULL_OFFSET && before_null_read)
            before_null_read();
        TestArtifactSource::ReadEntryToLocalFile(name, local_path);
    }
};

storage::ArtifactPtr
BuildInverted(const ReaderBackend& backend, bool nullable) {
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    if (nullable) {
        data.validity.reset(3);
    } else {
        data.validity_present = false;
    }
    const ScalarTestInput<int64_t> input(data);
    return backend.Build(input.View(), {.row_count = data.values.size()});
}

template <typename T>
void
CheckCachedInverted(std::string_view backend_name,
                    ScalarTestData<T> data,
                    T key) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    const ScalarTestInput<T> input(data);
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
                        "inverted-cache-XXXXXX",
                        "Inverted cache test");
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
                    const auto* predicate =
                        dynamic_cast<const IScalarPredicateReader<T>*>(
                            reader.get());
                    ASSERT_NE(predicate, nullptr);
                    EXPECT_EQ(predicate->In(1, &key).count(), 2);
                    EXPECT_EQ(predicate->NotIn(1, &key).count(), 1);
                    EXPECT_EQ(predicate->Range(key, CompareOp::Equal).count(),
                              2);
                }
            }
        }
    }
}

TEST(InvertedIndexArtifactTest, CachedStorageLoadsWithRequestContext) {
    ScalarTestData<int64_t> numbers({1, 2, 2, 3});
    numbers.validity.reset(3);
    CheckCachedInverted<int64_t>("InvertedInt64", std::move(numbers), 2);
    ScalarTestData<std::string_view> strings({"a", "b", "b", "c"});
    strings.validity.reset(3);
    CheckCachedInverted<std::string_view>(
        "InvertedVarchar", std::move(strings), "b");
}

TEST(InvertedIndexArtifactTest, WarmupRejectsCountMismatchBeforePublication) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    for (const bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "inverted-bad-count-XXXXXX",
            "inverted count test");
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

TEST(InvertedIndexArtifactTest, LegacyHostReloadDoesNotReopenTantivy) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    for (const int external_dimensions : {0, 1, 2, 3}) {
        for (const bool known_count : {false, true}) {
            for (const bool async : {false, true}) {
                for (const bool mmap : {false, true}) {
                    auto persisted = SerializeV1V2(*artifact);
                    auto source = std::make_shared<HostAdmissionSource>(
                        persisted, storage::Generation::V1V2);
                    auto staging = storage::LocalDirectory::CreateOwned(
                        "/tmp",
                        "inverted-host-XXXXXX",
                        "legacy host reload test");
                    storage::LoadOptions options;
                    options.params = backend.LoadParams({.row_count = 4});
                    if (known_count)
                        options.params[INDEX_NUM_ROWS_KEY] = 4;
                    else
                        options.params.erase(INDEX_NUM_ROWS_KEY);
                    options.enable_mmap = mmap;
                    options.mmap_dir_path = staging->Path();
                    auto cache = TestIndexCacheConfig();
                    cache.meta.cache_warmup_policy =
                        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                    cache.meta.support_eviction = true;
                    cache.loading_overhead = {65536, 65536};
                    cache.shared_loading_overhead = {4096, 8192};
                    cachinglayer::LoadingOverheadConfig external;
                    if (external_dimensions & 1) {
                        external
                            .memory = cachinglayer::LoadingOverheadGroupBinding{
                            cachinglayer::Manager::CreateLoadingOverheadGroup(
                                cachinglayer::LoadingOverheadDimension::kMemory,
                                cachinglayer::LoadingOverheadPolicy::Executor(
                                    1)),
                            4096};
                    }
                    if (external_dimensions & 2) {
                        external
                            .file = cachinglayer::LoadingOverheadGroupBinding{
                            cachinglayer::Manager::CreateLoadingOverheadGroup(
                                cachinglayer::LoadingOverheadDimension::kFile,
                                cachinglayer::LoadingOverheadPolicy::Executor(
                                    1)),
                            8192};
                    }
                    if (external_dimensions != 0)
                        cache.meta.loading_overhead_config = external;

                    auto& loading = cachinglayer::monitor::cache_loading_bytes(
                        cachinglayer::CellDataType::OTHER,
                        cachinglayer::StorageType::MEMORY);
                    const auto loading_before = loading.Value();
                    size_t host_reads = 0;
                    size_t reader_reads = 0;
                    source->before_reader_read = [&] {
                        ++reader_reads;
                        // No host reservation may be held while loading the reader.
                        EXPECT_EQ(
                            loading.Value() - loading_before,
                            cache.loaded_usage.memory_bytes -
                                sizeof(InvertedIndexData) -
                                (known_count ? 8 : 0) +
                                cache.loading_overhead.memory_bytes +
                                cache.shared_loading_overhead.memory_bytes);
                    };
                    source->before_null_read = [&] {
                        ++host_reads;
                        EXPECT_EQ(
                            loading.Value() - loading_before,
                            sizeof(InvertedIndexData) + 8 +
                                cache.loading_overhead.memory_bytes +
                                cache.shared_loading_overhead.memory_bytes);
                    };

                    auto index =
                        std::dynamic_pointer_cast<InvertedIndex<int64_t>>(
                            LoaderRegistry::Instance()
                                .Lookup(backend.Family())
                                .Load({OpenedIndexSource{
                                           LegacyIndexSource{source, async}},
                                       options,
                                       cache}));
                    ASSERT_NE(index, nullptr);
                    EXPECT_EQ(index->Metadata().count.has_value(), known_count);
                    auto host = LoaderTestAccess::TantivyHostDataSlot(*index);
                    ASSERT_TRUE(
                        host->meta()->loading_overhead_config.has_value());
                    const auto reader_slot =
                        LoaderTestAccess::TantivyReaderSlot(*index);
                    for (const auto& slot_config :
                         {*host->meta()->loading_overhead_config,
                          *reader_slot->meta()->loading_overhead_config}) {
                        ASSERT_TRUE(slot_config.memory);
                        ASSERT_TRUE(slot_config.file);
                        if (external.memory) {
                            EXPECT_EQ(slot_config.memory->group,
                                      external.memory->group);
                            EXPECT_EQ(slot_config.memory->max_runtime_unit,
                                      4096);
                        } else {
                            EXPECT_EQ(slot_config.memory->max_runtime_unit,
                                      65536 + 4096);
                        }
                        if (external.file) {
                            EXPECT_EQ(slot_config.file->group,
                                      external.file->group);
                            EXPECT_EQ(slot_config.file->max_runtime_unit, 8192);
                        } else {
                            EXPECT_EQ(slot_config.file->max_runtime_unit,
                                      65536 + 8192);
                        }
                    }
                    EXPECT_FALSE(host->IsCached(0));
                    auto reader = index->CreateReader(nullptr);
                    reader->Prefetch();
                    EXPECT_FALSE(host->ManualEvict(0));
                    reader.reset();
                    EXPECT_TRUE(host->ManualEvict(0));
                    // Poison remote engine payloads: only the NULL sidecar may be read again.
                    for (auto& [name, bytes] : persisted.entries) {
                        if (name != INDEX_NULL_OFFSET && name != INDEX_TYPE &&
                            name != INDEX_FILE_SLICE_META)
                            bytes.clear();
                    }
                    auto& nulls = persisted.entries.at(INDEX_NULL_OFFSET);
                    const size_t bad = 4;
                    std::memcpy(nulls.data(), &bad, sizeof(bad));
                    reader = index->CreateReader(nullptr);
                    EXPECT_THROW(reader->Prefetch(), SegcoreError);
                    const size_t good = 3;
                    std::memcpy(nulls.data(), &good, sizeof(good));
                    reader->Prefetch();
                    auto* validity = dynamic_cast<INullReader*>(reader.get());
                    ASSERT_NE(validity, nullptr);
                    EXPECT_TRUE(validity->IsNull()[3]);
                    auto* predicates =
                        dynamic_cast<IScalarPredicateReader<int64_t>*>(
                            reader.get());
                    ASSERT_NE(predicates, nullptr);
                    const int64_t key = 2;
                    EXPECT_EQ(predicates->In(1, &key).count(), 2);
                    reader.reset();
                    ASSERT_TRUE(host->ManualEvict(0));
                    ASSERT_TRUE(reader_slot->ManualEvict(0));
                    reader = index->CreateReader(nullptr);
                    validity = dynamic_cast<INullReader*>(reader.get());
                    ASSERT_NE(validity, nullptr);
                    EXPECT_TRUE(validity->IsNull()[3]);
                    EXPECT_FALSE(reader_slot->IsCached(0));
                    EXPECT_EQ(host_reads, 4);
                    EXPECT_EQ(reader_reads, 1);
                    EXPECT_EQ(loading.Value(), loading_before);
                }
            }
        }
    }
}

TEST(InvertedIndexArtifactTest, PackedHostReloadDoesNotReadReaderPayloads) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    for (const bool known_count : {false, true}) {
        for (const bool async : {false, true}) {
            for (const bool mmap : {false, true}) {
                SCOPED_TRACE(::testing::Message() << async << mmap);
                auto bytes = MakePackedArtifactBuffer(SerializeV3(*artifact));
                auto input = std::make_shared<storage::RemoteInputStream>(
                    std::make_shared<arrow::io::BufferReader>(bytes));
                auto source = folly::coro::blockingWait(OpenPackedIndexStream(
                    input, 0, 3, async, proto::common::LoadPriority::HIGH));
                const auto entries = source.Directory().Entries();
                auto staging = storage::LocalDirectory::CreateOwned(
                    "/tmp",
                    "inverted-packed-host-XXXXXX",
                    "packed host reload");
                storage::LoadOptions options;
                options.params = backend.LoadParams({.row_count = 4});
                if (known_count)
                    options.params[INDEX_NUM_ROWS_KEY] = 4;
                else
                    options.params.erase(INDEX_NUM_ROWS_KEY);
                options.enable_mmap = mmap;
                options.mmap_dir_path = staging->Path();
                auto cache = TestIndexCacheConfig();
                cache.meta.cache_warmup_policy =
                    CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                cache.meta.support_eviction = true;
                cache.loading_overhead = {65536, 65536};
                auto group = cachinglayer::Manager::CreateLoadingOverheadGroup(
                    cachinglayer::LoadingOverheadDimension::kMemory,
                    cachinglayer::LoadingOverheadPolicy::Executor(1));
                cache.meta.loading_overhead_config =
                    cachinglayer::LoadingOverheadConfig{
                        cachinglayer::LoadingOverheadGroupBinding{group, 65536},
                        std::nullopt};
                cache.shared_loading_overhead = {65536, 0};
                auto index = std::dynamic_pointer_cast<InvertedIndex<int64_t>>(
                    LoaderRegistry::Instance()
                        .Lookup(backend.Family())
                        .Load({OpenedIndexSource{source}, options, cache}));
                ASSERT_NE(index, nullptr);
                EXPECT_EQ(index->Metadata().count.has_value(), known_count);
                auto host = LoaderTestAccess::TantivyHostDataSlot(*index);
                ASSERT_NE(host, nullptr);
                ASSERT_TRUE(host->meta()->loading_overhead_config.has_value());
                EXPECT_EQ(host->meta()->loading_overhead_config->memory->group,
                          group);
                auto reader = index->CreateReader(nullptr);
                reader->Prefetch();
                EXPECT_FALSE(host->ManualEvict(0));
                reader.reset();
                EXPECT_TRUE(host->ManualEvict(0));
                uint64_t null_offset = 0;
                for (const auto& entry : entries) {
                    const auto offset =
                        std::get<storage::PlainEntrySource>(entry.source)
                            .remote_offset;
                    if (entry.name == INDEX_NULL_OFFSET) {
                        null_offset = offset;
                    } else if (entry.plaintext_size != 0 &&
                               entry.name !=
                                   storage::MILVUS_V3_META_ENTRY_NAME) {
                        // Any accidental reader reload now fails its checksum.
                        bytes->mutable_data()[offset] ^= 1;
                    }
                }
                const auto original = bytes->mutable_data()[null_offset];
                bytes->mutable_data()[null_offset] ^= 1;
                reader = index->CreateReader(nullptr);
                EXPECT_THROW(reader->Prefetch(), SegcoreError);
                bytes->mutable_data()[null_offset] = original;
                reader->Prefetch();
                auto* validity = dynamic_cast<INullReader*>(reader.get());
                ASSERT_NE(validity, nullptr);
                EXPECT_TRUE(validity->IsNull()[3]);
                const int64_t key = 2;
                auto* predicates =
                    dynamic_cast<IScalarPredicateReader<int64_t>*>(
                        reader.get());
                ASSERT_NE(predicates, nullptr);
                EXPECT_EQ(predicates->In(1, &key).count(), 2);
                reader.reset();
                ASSERT_TRUE(host->ManualEvict(0));
                auto reader_slot = LoaderTestAccess::TantivyReaderSlot(*index);
                ASSERT_TRUE(reader_slot->ManualEvict(0));
                reader = index->CreateReader(nullptr);
                validity = dynamic_cast<INullReader*>(reader.get());
                ASSERT_NE(validity, nullptr);
                EXPECT_TRUE(validity->IsNull()[3]);
                EXPECT_FALSE(reader_slot->IsCached(0));
            }
        }
    }
}

namespace {
template <typename Input>
void
CheckPackedJsonHostReload(std::string_view backend_name,
                          std::string_view dataset_name,
                          const std::vector<size_t>& expected_exists,
                          const std::vector<size_t>& expected_nulls) {
    const auto& backend = ScalarReaderBackends().Get<Input>(backend_name);
    const auto data = ScalarDataSets().Get<Input>(dataset_name).make_data();
    const ScalarTestInput<Input> rows(data);
    const BackendCaseMetadata metadata{data.values.size(), data.metadata};
    auto artifact = backend.Build(rows.View(), metadata);
    for (const bool known_count : {false, true}) {
        for (const bool async : {false, true}) {
            for (const bool mmap : {false, true}) {
                SCOPED_TRACE(::testing::Message() << async << mmap);
                auto bytes = MakePackedArtifactBuffer(SerializeV3(*artifact));
                auto input = std::make_shared<storage::RemoteInputStream>(
                    std::make_shared<arrow::io::BufferReader>(bytes));
                auto source = folly::coro::blockingWait(OpenPackedIndexStream(
                    input, 0, 3, async, proto::common::LoadPriority::HIGH));
                const auto entries = source.Directory().Entries();
                auto staging = storage::LocalDirectory::CreateOwned(
                    "/tmp",
                    "inverted-json-host-XXXXXX",
                    "packed JSON host reload");
                storage::LoadOptions options;
                options.params = AnnotateJsonProjectionCompleteness(
                    backend.LoadParams(metadata),
                    source.Directory(),
                    source.Metadata());
                if (known_count)
                    options.params[INDEX_NUM_ROWS_KEY] = data.values.size();
                else
                    options.params.erase(INDEX_NUM_ROWS_KEY);
                options.enable_mmap = mmap;
                options.mmap_dir_path = staging->Path();
                auto cache = TestIndexCacheConfig();
                cache.meta.cache_warmup_policy =
                    CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                cache.meta.support_eviction = true;
                cache.loading_overhead = {65536, 65536};
                auto outer = std::dynamic_pointer_cast<JsonPathIndex>(
                    LoaderRegistry::Instance()
                        .Lookup(backend.Family())
                        .Load({OpenedIndexSource{source}, options, cache}));
                ASSERT_NE(outer, nullptr);
                auto inner = std::dynamic_pointer_cast<InvertedIndex<double>>(
                    LoaderTestAccess::ChildIndex(*outer));
                ASSERT_NE(inner, nullptr);
                EXPECT_EQ(inner->Metadata().count.has_value(), known_count);
                EXPECT_EQ(inner->Metadata().domain, Domain::Row);
                EXPECT_FALSE(inner->Metadata().caps.nested);
                auto host = LoaderTestAccess::TantivyHostDataSlot(*inner);
                ASSERT_NE(host, nullptr);
                auto reader = outer->CreateReader(nullptr);
                auto check = [&] {
                    const auto* json =
                        dynamic_cast<const IJsonIndexReader*>(reader.get());
                    ASSERT_NE(json, nullptr);
                    auto exists = json->Exists("/a");
                    ASSERT_EQ(exists.size(), data.values.size());
                    ASSERT_EQ(exists.count(), expected_exists.size());
                    for (const auto offset : expected_exists)
                        EXPECT_TRUE(exists[offset]);
                    auto resolved =
                        json->Resolve("/a", json->CastTypesOf("/a").front());
                    ASSERT_TRUE(resolved);
                    EXPECT_EQ(resolved->Count(), data.values.size());
                    const auto* nulls =
                        dynamic_cast<const INullReader*>(resolved.get());
                    ASSERT_NE(nulls, nullptr);
                    const auto null_mask = nulls->IsNull();
                    EXPECT_EQ(null_mask.count(), expected_nulls.size());
                    for (const auto offset : expected_nulls)
                        EXPECT_TRUE(null_mask[offset]);
                    const auto* predicate =
                        dynamic_cast<const IScalarPredicateReader<double>*>(
                            resolved.get());
                    ASSERT_NE(predicate, nullptr);
                    const double key = 1.0;
                    EXPECT_EQ(predicate->In(1, &key).count(), 1);
                };
                check();
                EXPECT_FALSE(host->ManualEvict(0));
                reader.reset();
                EXPECT_TRUE(host->ManualEvict(0));
                for (const auto& entry : entries) {
                    if (entry.name != INDEX_NULL_OFFSET &&
                        entry.name != INDEX_NON_EXIST_OFFSET_FILE_NAME &&
                        entry.name != storage::MILVUS_V3_META_ENTRY_NAME &&
                        entry.plaintext_size != 0) {
                        bytes->mutable_data()
                            [std::get<storage::PlainEntrySource>(entry.source)
                                 .remote_offset] ^= 1;
                    }
                }
                for (const auto* name :
                     {INDEX_NULL_OFFSET, INDEX_NON_EXIST_OFFSET_FILE_NAME}) {
                    const auto offset = std::get<storage::PlainEntrySource>(
                                            source.Directory().At(name).source)
                                            .remote_offset;
                    const auto original = bytes->mutable_data()[offset];
                    bytes->mutable_data()[offset] ^= 1;
                    reader = outer->CreateReader(nullptr);
                    const auto* json =
                        dynamic_cast<const IJsonIndexReader*>(reader.get());
                    EXPECT_THROW(json->Exists("/a"), SegcoreError);
                    bytes->mutable_data()[offset] = original;
                    check();
                    reader.reset();
                    EXPECT_TRUE(host->ManualEvict(0));
                }
                auto reader_slot = LoaderTestAccess::TantivyReaderSlot(*inner);
                ASSERT_TRUE(reader_slot->ManualEvict(0));
                reader = outer->CreateReader(nullptr);
                const auto* json =
                    dynamic_cast<const IJsonIndexReader*>(reader.get());
                ASSERT_NE(json, nullptr);
                EXPECT_EQ(json->Exists("/a").count(), expected_exists.size());
                EXPECT_FALSE(reader_slot->IsCached(0));
            }
        }
    }
}

}  // namespace

TEST(InvertedIndexArtifactTest, PackedJsonHostReloadPreservesExistsAndNulls) {
    CheckPackedJsonHostReload<double>("JsonProjectedInvertedDouble",
                                      "JsonProjectedDoubleTriState",
                                      {0, 3, 5},
                                      {1, 2, 3, 4});
}

TEST(InvertedIndexArtifactTest, PackedJsonArrayHostUsesRowDomain) {
    CheckPackedJsonHostReload<ArrayView>("JsonProjectedInvertedArrayDouble",
                                         "JsonProjectedArrayDouble",
                                         {0, 1, 2, 3},
                                         {4, 5, 6});
}

TEST(InvertedIndexArtifactTest, PackedNestedHostKeepsParentOffsetsSeparate) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
    ScalarTestData<int64_t> values({1, 2, 2, 3, 4, 5});
    values.domain = Domain::Element;
    values.validity_present = false;
    const ScalarTestInput<int64_t> rows(values);
    auto artifact = backend.Build(rows.View(), {.row_count = 6});
    for (const bool has_null : {false, true}) {
        for (const bool known_parent_count : {false, true}) {
            for (const bool async : {false, true}) {
                for (const bool mmap : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << has_null << known_parent_count << async
                                 << mmap);
                    auto persisted = SerializeV3(*artifact);
                    if (has_null) {
                        // More parent NULL rows than indexed elements is valid.
                        const std::vector<size_t> offsets{
                            7, 9, 100, 101, 102, 103, 104};
                        auto& nulls = persisted.entries[INDEX_NULL_OFFSET];
                        nulls.resize(offsets.size() * sizeof(size_t));
                        std::memcpy(nulls.data(), offsets.data(), nulls.size());
                        persisted.metadata[HAS_NULL] = true;
                    }
                    auto bytes = MakePackedArtifactBuffer(persisted);
                    auto input = std::make_shared<storage::RemoteInputStream>(
                        std::make_shared<arrow::io::BufferReader>(bytes));
                    auto source =
                        folly::coro::blockingWait(OpenPackedIndexStream(
                            input,
                            0,
                            3,
                            async,
                            proto::common::LoadPriority::HIGH));
                    auto staging = storage::LocalDirectory::CreateOwned(
                        "/tmp",
                        "inverted-nested-host-XXXXXX",
                        "packed nested host reload");
                    storage::LoadOptions options;
                    options.params = backend.LoadParams({.row_count = 6});
                    options.params.erase(INDEX_NUM_ROWS_KEY);
                    if (known_parent_count)
                        options.params[INDEX_NUM_ROWS_KEY] = 200;
                    options.enable_mmap = mmap;
                    options.mmap_dir_path = staging->Path();
                    auto cache = TestIndexCacheConfig();
                    cache.meta.cache_warmup_policy =
                        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                    cache.meta.support_eviction = true;
                    cache.loading_overhead = {65536, mmap ? 0 : 65536};
                    if (!mmap)
                        cache.loaded_usage.file_bytes = 0;
                    auto index =
                        std::dynamic_pointer_cast<InvertedIndex<int64_t>>(
                            LoaderRegistry::Instance()
                                .Lookup(backend.Family())
                                .Load({OpenedIndexSource{source},
                                       options,
                                       cache}));
                    ASSERT_NE(index, nullptr);
                    EXPECT_FALSE(index->Metadata().count.has_value());
                    auto host = LoaderTestAccess::TantivyHostDataSlot(*index);
                    ASSERT_NE(host, nullptr);
                    auto reader = index->CreateReader(nullptr);
                    auto check = [&] {
                        EXPECT_EQ(reader->Count(), 6);
                        auto* validity =
                            dynamic_cast<INullReader*>(reader.get());
                        ASSERT_NE(validity, nullptr);
                        EXPECT_EQ(validity->IsNull().count(), 0);
                        EXPECT_EQ(validity->IsNotNull().count(), 6);
                        EXPECT_EQ(host->size_of_cell(0).memory_bytes,
                                  sizeof(InvertedIndexData));
                        auto* predicate =
                            dynamic_cast<IScalarPredicateReader<int64_t>*>(
                                reader.get());
                        ASSERT_NE(predicate, nullptr);
                        const int64_t key = 2;
                        EXPECT_EQ(predicate->In(1, &key).count(), 2);
                    };
                    auto directories = [&] {
                        return std::distance(
                            std::filesystem::directory_iterator(
                                staging->Path()),
                            std::filesystem::directory_iterator{});
                    };
                    check();
                    EXPECT_EQ(directories(), mmap ? 1 : 0);
                    EXPECT_FALSE(host->ManualEvict(0));
                    reader.reset();
                    EXPECT_TRUE(host->ManualEvict(0));
                    for (const auto& entry : source.Directory().Entries()) {
                        if (entry.name != INDEX_NULL_OFFSET &&
                            entry.name != storage::MILVUS_V3_META_ENTRY_NAME &&
                            entry.plaintext_size != 0)
                            bytes->mutable_data()
                                [std::get<storage::PlainEntrySource>(
                                     entry.source)
                                     .remote_offset] ^= 1;
                    }
                    reader = index->CreateReader(nullptr);
                    if (has_null) {
                        const auto offset =
                            std::get<storage::PlainEntrySource>(
                                source.Directory().At(INDEX_NULL_OFFSET).source)
                                .remote_offset;
                        const auto original = bytes->mutable_data()[offset];
                        bytes->mutable_data()[offset] ^= 1;
                        EXPECT_THROW(reader->Prefetch(), SegcoreError);
                        EXPECT_EQ(directories(), mmap ? 1 : 0);
                        bytes->mutable_data()[offset] = original;
                    }
                    check();
                    EXPECT_EQ(directories(), mmap ? 1 : 0);
                }
            }
        }
    }
}

TEST(InvertedIndexArtifactTest, LegacyAllValidAndNestedHostsNeedNoRowEstimate) {
    for (const bool nested : {false, true}) {
        const auto& backend = ScalarReaderBackends().Get<int64_t>(
            nested ? "InvertedInt64Nested" : "InvertedInt64NonNull");
        ScalarTestData<int64_t> values({1, 2, 2, 3, 4, 5});
        values.domain = nested ? Domain::Element : Domain::Row;
        values.validity_present = false;
        const ScalarTestInput<int64_t> input(values);
        auto artifact = backend.Build(input.View(), {.row_count = 6});
        for (const bool sidecar : {false, true}) {
            for (const bool async : {false, true}) {
                for (const bool mmap : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << nested << sidecar << async << mmap);
                    auto persisted = SerializeV1V2(*artifact);
                    if (sidecar) {
                        auto& bytes = persisted.entries[INDEX_NULL_OFFSET];
                        // Nested offsets are parent-row offsets, not element IDs.
                        if (nested) {
                            const size_t parent_null = 100;
                            bytes.resize(sizeof(parent_null));
                            std::memcpy(bytes.data(),
                                        &parent_null,
                                        sizeof(parent_null));
                        }
                    }
                    auto source = std::make_shared<TestArtifactSource>(
                        persisted, storage::Generation::V1V2);
                    auto staging = storage::LocalDirectory::CreateOwned(
                        "/tmp",
                        "inverted-domain-XXXXXX",
                        "legacy row domain test");
                    storage::LoadOptions options;
                    options.params = backend.LoadParams({.row_count = 6});
                    options.params.erase(INDEX_NUM_ROWS_KEY);
                    if (nested)
                        options.params[INDEX_NUM_ROWS_KEY] = 3;
                    options.enable_mmap = mmap;
                    options.mmap_dir_path = staging->Path();
                    auto cache = TestIndexCacheConfig();
                    cache.meta.cache_warmup_policy =
                        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                    cache.meta.support_eviction = true;
                    auto index =
                        std::dynamic_pointer_cast<InvertedIndex<int64_t>>(
                            LoaderRegistry::Instance()
                                .Lookup(backend.Family())
                                .Load({OpenedIndexSource{
                                           LegacyIndexSource{source, async}},
                                       options,
                                       cache}));
                    ASSERT_NE(index, nullptr);
                    EXPECT_FALSE(index->Metadata().count.has_value());
                    auto host = LoaderTestAccess::TantivyHostDataSlot(*index);
                    auto reader = index->CreateReader(nullptr);
                    EXPECT_EQ(reader->Count(), 6);
                    auto* validity = dynamic_cast<INullReader*>(reader.get());
                    ASSERT_NE(validity, nullptr);
                    EXPECT_EQ(validity->IsNotNull().count(), 6);
                    EXPECT_EQ(validity->IsNull().count(), 0);
                    EXPECT_EQ(host->size_of_cell(0).memory_bytes,
                              sizeof(InvertedIndexData));
                    reader.reset();
                    EXPECT_TRUE(host->ManualEvict(0));
                    reader = index->CreateReader(nullptr);
                    reader->Prefetch();
                    auto* predicate =
                        dynamic_cast<IScalarPredicateReader<int64_t>*>(
                            reader.get());
                    ASSERT_NE(predicate, nullptr);
                    const int64_t key = 2;
                    EXPECT_EQ(predicate->In(1, &key).count(), 2);
                }
            }
        }
    }
}

TEST(InvertedIndexArtifactTest, LegacyDirectoryRoundTrip) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64NonNull");
    auto artifact = BuildInverted(backend, false);
    auto buffers = SerializeV1V2(*artifact);
    auto reader = OpenV1V2(backend, buffers);
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    const int64_t key = 2;
    const auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), 4);
    EXPECT_EQ(hits.count(), 2);
}

TEST(InvertedIndexArtifactTest, V3PublishesFileInventoryAndNullSidecar) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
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

TEST(InvertedIndexArtifactTest, MissingFileInventoryIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64NonNull");
    auto artifact = BuildInverted(backend, false);
    auto persisted = SerializeV3(*artifact);
    persisted.metadata.erase(FILE_NAMES);

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, EmptyFileInventoryIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64NonNull");
    auto artifact = BuildInverted(backend, false);
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[FILE_NAMES] = std::vector<std::string>{};

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, ReservedFileInventoryEntryIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    auto persisted = SerializeV3(*artifact);
    ASSERT_TRUE(persisted.entries.contains(INDEX_NULL_OFFSET));
    persisted.metadata[FILE_NAMES] =
        std::vector<std::string>{INDEX_NULL_OFFSET};

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, MissingDeclaredEngineFileIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64NonNull");
    auto artifact = BuildInverted(backend, false);
    auto persisted = SerializeV3(*artifact);
    const auto files =
        persisted.metadata.at(FILE_NAMES).get<std::vector<std::string>>();
    ASSERT_FALSE(files.empty());
    persisted.entries.erase(files.front());

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, NullSidecarMetadataMismatchIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[HAS_NULL] = false;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, OutOfRangeNullOffsetIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    auto persisted = SerializeV3(*artifact);
    auto& offsets = persisted.entries.at(INDEX_NULL_OFFSET);
    ASSERT_GE(offsets.size(), sizeof(size_t));
    const size_t invalid = 4;
    std::memcpy(offsets.data(), &invalid, sizeof(invalid));

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, InvalidEnginePayloadIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64NonNull");
    auto artifact = BuildInverted(backend, false);
    auto persisted = SerializeV3(*artifact);
    const auto files =
        persisted.metadata.at(FILE_NAMES).get<std::vector<std::string>>();
    ASSERT_FALSE(files.empty());
    for (const auto& file : files) {
        persisted.entries[file] = {0x00, 0x01, 0x02};
    }

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(InvertedIndexArtifactTest, V3PublishesNestedMetadata) {
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("InvertedInt64");
        auto artifact = BuildInverted(backend, true);
        const auto persisted = SerializeV3(*artifact);
        EXPECT_EQ(persisted.metadata.at("is_nested"), false);
    }
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
        ScalarTestData<int64_t> data({1, 2, 2, 3});
        data.domain = Domain::Element;
        data.validity_present = false;
        const ScalarTestInput<int64_t> input(data);
        auto artifact = backend.Build(input.View(), {.row_count = 4});
        const auto persisted = SerializeV3(*artifact);
        EXPECT_EQ(persisted.metadata.at("is_nested"), true);

        const auto legacy = SerializeV1V2(*artifact);
        EXPECT_FALSE(legacy.entries.contains("is_nested"));
        EXPECT_FALSE(legacy.entries.contains("is_nested_index"));
    }
}

TEST(InvertedIndexArtifactTest,
     V3NestedMetadataValidationAndLegacyVersionGate) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    data.domain = Domain::Element;
    data.validity_present = false;
    const ScalarTestInput<int64_t> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = 4});
    const auto baseline = SerializeV3(*artifact);

    {
        auto disagreed = baseline;
        disagreed.metadata["is_nested"] = false;
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(OpenV3(backend, disagreed));
        });
    }

    {
        auto missing_meta = baseline;
        missing_meta.metadata.erase("is_nested");
        auto open_with_version = [&](int32_t scalar_version) {
            auto input_stream = std::make_shared<storage::RemoteInputStream>(
                std::make_shared<arrow::io::BufferReader>(
                    MakePackedArtifactBuffer(missing_meta)));
            auto source = storage::IndexEntryReader::Open(input_stream,
                                                          input_stream->Size());
            storage::LoadOptions options;
            options.params = backend.LoadParams({.row_count = 4});
            options.params[SCALAR_INDEX_ENGINE_VERSION] = scalar_version;
            return LoaderRegistry::Instance()
                .Lookup(families::kInverted)
                .Load({OpenedIndexSource{PackedIndexSource{
                           std::shared_ptr<storage::IndexEntryReader>(
                               std::move(source))}},
                       options,
                       TestIndexCacheConfig()});
        };
        auto loaded_v3 = open_with_version(3);
        ASSERT_NE(loaded_v3, nullptr);
        EXPECT_EQ(loaded_v3->Metadata().domain, Domain::Element);
        auto loaded = open_with_version(4);
        ASSERT_NE(loaded, nullptr);
        EXPECT_EQ(loaded->Metadata().domain, Domain::Element);
    }
}

}  // namespace
}  // namespace milvus::index::test
