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

#include <chrono>
#include <functional>
#include <future>
#include <cstring>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "folly/ScopeGuard.h"
#include "folly/system/ThreadName.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/LocalFileIOPool.h"
#include "common/JsonCastType.h"
#include "index/Meta.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"

namespace milvus::index::test {
extern std::function<void()> on_json_validity_scan;
extern std::function<void()> on_json_validity_block;
namespace {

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

// Negated predicates must exclude rows without a comparable JSON value even
// when a legacy index records only field-level NULLs.
TEST(InvertedIndexArtifactTest,
     LegacyJsonScalarCastValidityRequiresPostingReconstruction) {
    // Model old files by omitting cast-failure rows from null offsets while
    // retaining their empty Tantivy documents.
    constexpr size_t kRows = 12;
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedInvertedDouble");
    ScalarTestData<double> data(
        {1.0, 2.0, 2.5, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 3.0, 0.0, 0.0});
    for (const size_t row :
         {size_t{3}, size_t{4}, size_t{5}, size_t{6}, size_t{7}, size_t{8},
          size_t{10}, size_t{11}}) {
        data.validity.reset(row);
    }
    const ScalarTestInput<double> input(data);
    const BackendCaseMetadata metadata{
        .row_count = kRows,
        .values = {{"non_exist_offsets", std::vector<size_t>{3, 4, 6}}}};
    auto artifact = backend.Build(input.View(), metadata);

    struct LegacyShape {
        bool packed;
        bool has_non_exist_sidecar;
        bool simulate_legacy_validity = true;
    };
    for (const auto shape :
         {LegacyShape{false, true},
          LegacyShape{false, false},
          LegacyShape{true, true},
          LegacyShape{true, true, false}}) {
        SCOPED_TRACE(::testing::Message()
                     << "packed=" << shape.packed
                     << " has_non_exist_sidecar="
                     << shape.has_non_exist_sidecar
                     << " simulate_legacy_validity="
                     << shape.simulate_legacy_validity);
        auto persisted = shape.packed ? SerializeV3(*artifact)
                                      : SerializeV1V2(*artifact);
        ASSERT_TRUE(persisted.entries.contains(INDEX_NULL_OFFSET));

        if (!shape.has_non_exist_sidecar) {
            // Without field NULLs, early writers emitted neither sidecar.
            persisted.entries.erase(INDEX_NULL_OFFSET);
            persisted.entries.erase(INDEX_NON_EXIST_OFFSET_FILE_NAME);
        } else if (shape.simulate_legacy_validity) {
            auto& null_offsets = persisted.entries.at(INDEX_NULL_OFFSET);
            const size_t field_null = 6;
            null_offsets.resize(sizeof(field_null));
            std::memcpy(null_offsets.data(), &field_null, sizeof(field_null));
        }

        auto reader = shape.packed
                          ? OpenV3(backend, persisted, metadata)
                          : OpenV1V2(backend, persisted, metadata);
        ASSERT_NE(reader, nullptr);

        const auto check_scalar_reader =
            [&](const IIndexReaderBase* scalar_reader) {
                ASSERT_NE(scalar_reader, nullptr);
                const auto* nulls =
                    dynamic_cast<const INullReader*>(scalar_reader);
                const auto* predicates =
                    dynamic_cast<const IScalarPredicateReader<double>*>(
                        scalar_reader);
                ASSERT_NE(nulls, nullptr);
                ASSERT_NE(predicates, nullptr);

                ExpectHits(nulls->IsNotNull(), kRows, {0, 1, 2, 9});

                const double two = 2.0;
                ExpectHits(predicates->In(1, &two), kRows, {1});
                ExpectHits(predicates->NotIn(1, &two), kRows, {0, 2, 9});
                ExpectHits(predicates->Range(two, CompareOp::NotEqual),
                           kRows,
                           {0, 2, 9});
                const double excluded[] = {1.0, 3.0};
                ExpectHits(predicates->NotIn(2, excluded), kRows, {1, 2});
                auto negated = predicates->Range(1.0, CompareOp::GreaterThan);
                negated.flip();
                negated &= nulls->IsNotNull();
                ExpectHits(negated, kRows, {0});
            };

        const auto* json =
            dynamic_cast<const IJsonIndexReader*>(reader.get());
        if (shape.has_non_exist_sidecar) {
            ASSERT_NE(json, nullptr);
            ExpectHits(json->Exists("/a"),
                       kRows,
                       {0, 1, 2, 5, 7, 8, 9, 10, 11});
            auto resolved =
                json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
            ASSERT_TRUE(resolved);
            check_scalar_reader(resolved.get());
        } else {
            EXPECT_EQ(json, nullptr);
            check_scalar_reader(reader.get());
        }
    }
}

// A paused mmap scan must leave the sole async load worker available.
TEST(InvertedIndexArtifactTest, JsonValidityScanUsesLocalIOForAsyncMmap) {
    auto& pool = storage::LocalFileIOPool::GetInstance();
    const auto workers = pool.GetWorkerCount();
    const auto loaders = storage::GetAsyncLoadThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        on_json_validity_scan = {};
        pool.Configure(workers);
        storage::SetAsyncLoadThreadPoolSize(loaders);
    });
    storage::SetAsyncLoadThreadPoolSize(1);
    pool.Configure(1);
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedInvertedDoubleMmap");
    ScalarTestData<double> data({1., 0., 2., 0.});
    data.validity.reset(1);
    data.validity.reset(3);
    const ScalarTestInput<double> input(data);
    const BackendCaseMetadata meta{
        .row_count = 4,
        .values = {{"non_exist_offsets", std::vector<size_t>{3}}}};
    auto artifact = backend.Build(input.View(), meta);
    for (bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        auto files = packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
        // Row 1 failed the cast but was not recorded as null.
        auto& offsets = files.entries.at(INDEX_NULL_OFFSET);
        ASSERT_EQ(offsets.size(), 2 * sizeof(size_t));
        offsets.erase(offsets.begin(), offsets.begin() + sizeof(size_t));
        int scans = 0;
        on_json_validity_scan = [&] {
            ++scans;
            EXPECT_EQ(
                folly::getCurrentThreadName().value_or("").find("SEGC_IO_"), 0);
            auto progress = std::make_shared<std::promise<void>>();
            auto ready = progress->get_future();
            storage::GetDefaultAsyncLoadExecutor()->add(
                [progress] { progress->set_value(); });
            EXPECT_EQ(ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        };
        auto open = [&]() -> IIndexReaderBasePtr {
            if (packed) {
                return OpenV3(backend, files, meta, true);
            }
            auto source = std::make_shared<TestArtifactSource>(
                files, storage::Generation::V1V2);
            storage::LoadOptions opts;
            opts.enable_mmap = true;
            opts.params = AnnotateJsonProjectionCompleteness(
                backend.LoadParams(meta), *source);
            return LoaderRegistry::Instance()
                .Lookup(backend.Family())
                .Load({OpenedIndexSource{LegacyIndexSource{source, true}},
                       opts,
                       TestIndexCacheConfig()})
                ->CreateReader(nullptr);
        };
        auto reader = open();
        on_json_validity_scan = {};
        EXPECT_EQ(scans, 1);
        auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        ExpectHits(json->Exists("/a"), 4, {0, 1, 2});
        auto scalar = json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
        auto* nulls = dynamic_cast<const INullReader*>(scalar.get());
        ASSERT_NE(nulls, nullptr);
        ExpectHits(nulls->IsNotNull(), 4, {0, 2});
    }
}

// After cancellation between posting blocks, a retry must rebuild validity
// from scratch rather than reuse a partial bitmap.
TEST(InvertedIndexArtifactTest, CancelJsonValidityBetweenPostingBlocks) {
    constexpr size_t rows = 2048;
    const auto& backend =
        ScalarReaderBackends().Get<double>("JsonProjectedInvertedDoubleMmap");
    auto reset = folly::makeGuard([] { on_json_validity_block = {}; });
    for (bool distinct : {false, true}) {
        // Exercise both a single multi-block posting list and singleton terms.
        std::vector<double> values(rows, 1.);
        if (distinct) {
            for (size_t i = 0; i < rows; ++i) {
                values[i] = i;
            }
        }
        ScalarTestData<double> data(std::move(values));
        data.validity.reset(1);
        data.validity.reset(3);
        const ScalarTestInput<double> input(data);
        const BackendCaseMetadata meta{
            .row_count = rows,
            .values = {{"non_exist_offsets", std::vector<size_t>{3}}}};
        auto artifact = backend.Build(input.View(), meta);
        for (bool packed : {false, true}) {
            SCOPED_TRACE(::testing::Message() << distinct << packed);
            auto files =
                packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
            auto& offsets = files.entries.at(INDEX_NULL_OFFSET);
            ASSERT_EQ(offsets.size(), 2 * sizeof(size_t));
            offsets.erase(offsets.begin(), offsets.begin() + sizeof(size_t));
            auto staging = storage::LocalDirectory::CreateOwned(
                std::filesystem::temp_directory_path().string(),
                "inverted-cancel-XXXXXX",
                "Inverted cancellation test");
            storage::LoadOptions opts;
            opts.enable_mmap = true;
            opts.mmap_dir_path = staging->Path();
            opts.params = backend.LoadParams(meta);
            auto source = [&]() -> OpenedIndexSource {
                if (!packed) {
                    auto src = std::make_shared<TestArtifactSource>(
                        files, storage::Generation::V1V2);
                    opts.params = AnnotateJsonProjectionCompleteness(
                        std::move(opts.params), *src);
                    return LegacyIndexSource{src, true};
                }
                auto stream = std::make_shared<storage::RemoteInputStream>(
                    std::make_shared<arrow::io::BufferReader>(
                        MakePackedArtifactBuffer(files)));
                auto src =
                    storage::IndexEntryReader::Open(stream, stream->Size());
                opts.params = AnnotateJsonProjectionCompleteness(
                    std::move(opts.params), src->Directory(), src->IndexMeta());
                return PackedIndexSource{
                    std::shared_ptr<storage::IndexEntryReader>(std::move(src))};
            }();
            IndexCacheConfig cache{
                staging->Path(),
                cachinglayer::Meta{cachinglayer::StorageType::DISK,
                                   cachinglayer::CellIdMappingMode::IDENTICAL,
                                   cachinglayer::CellDataType::OTHER,
                                   CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                                   true},
                {1024 * 1024, 1024 * 1024},
                {},
                4096};
            auto index = LoaderRegistry::Instance()
                             .Lookup(backend.Family())
                             .Load({std::move(source), opts, cache});
            folly::CancellationSource cancel;
            OpContext ctx(cancel.getToken());
            size_t blocks = 0;
            on_json_validity_block = [&]() noexcept {
                if (++blocks == 2) {
                    cancel.requestCancellation();
                }
            };
            ExpectSegcoreError(ErrorCode::FollyCancel, [&] {
                auto reader = index->CreateReader(&ctx);
                auto& json = dynamic_cast<const IJsonIndexReader&>(*reader);
                (void)json.Exists("/a");
            });
            EXPECT_EQ(blocks, 2);
            EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));

            // The same slot must reload rather than expose the partial bitmap.
            on_json_validity_block = [&]() noexcept { ++blocks; };
            OpContext retry;
            auto reader = index->CreateReader(&retry);
            auto& json = dynamic_cast<const IJsonIndexReader&>(*reader);
            auto exists = json.Exists("/a");
            auto scalar =
                json.Resolve("/a", JsonCastType::FromString("DOUBLE"));
            auto& nulls = dynamic_cast<const INullReader&>(*scalar.get());
            auto valid = nulls.IsNotNull();
            on_json_validity_block = {};
            EXPECT_GT(blocks, 4);
            for (size_t i = 0; i < rows; ++i) {
                ASSERT_EQ(bool(exists[i]), i != 3) << i;
                ASSERT_EQ(bool(valid[i]), i != 1 && i != 3) << i;
            }
        }
    }
}

// Only JSON scalar projections infer invalidity from missing postings.
TEST(InvertedIndexArtifactTest, PlainScalarUsesPersistedNullOffsets) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("InvertedInt64");
    auto artifact = BuildInverted(backend, true);
    auto files = SerializeV1V2(*artifact);
    ASSERT_EQ(files.entries.erase(INDEX_NULL_OFFSET), 1);
    auto reader = OpenV1V2(backend, files);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    ExpectHits(nulls->IsNotNull(), 4, {0, 1, 2, 3});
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

IndexPtr
LoadNestedInvertedArtifact(const ReaderBackend& backend,
                           const TestArtifactData& target,
                           size_t count,
                           bool element_nullable,
                           bool packed = true,
                           bool mmap = false,
                           bool async = false) {
    auto source = [&]() -> OpenedIndexSource {
        if (!packed) {
            return LegacyIndexSource{std::make_shared<TestArtifactSource>(
                                         target, storage::Generation::V1V2),
                                     async};
        }
        auto stream = std::make_shared<storage::RemoteInputStream>(
            std::make_shared<arrow::io::BufferReader>(
                MakePackedArtifactBuffer(target)));
        if (async) {
            return PackedIndexSource{
                std::shared_ptr<storage::AsyncIndexEntryReader>(
                    folly::coro::blockingWait(folly::coro::co_withExecutor(
                        storage::ResolveLoadExecutor(
                            {}, proto::common::LoadPriority::HIGH),
                        storage::AsyncIndexEntryReader::Open(
                            stream, 0, proto::common::LoadPriority::HIGH))))};
        }
        return PackedIndexSource{std::shared_ptr<storage::IndexEntryReader>(
            storage::IndexEntryReader::Open(stream, stream->Size()))};
    }();
    storage::LoadOptions options;
    options.enable_mmap = mmap;
    options.mmap_dir_path = "/tmp";
    options.params = backend.LoadParams({.row_count = count});
    options.params[ELEMENT_NULLABLE] = element_nullable;
    return LoaderRegistry::Instance()
        .Lookup(families::kInverted)
        .Load({std::move(source), std::move(options), TestIndexCacheConfig()});
}

TEST(InvertedIndexArtifactTest, NestedElementNullableRoundTripAndAllNull) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
    auto build_params = backend.BuildParams();
    build_params[ELEMENT_NULLABLE] = true;

    for (const bool all_null : {false, true}) {
        ScalarTestData<int64_t> data =
            all_null ? ScalarTestData<int64_t>({0, 0, 0})
                     : ScalarTestData<int64_t>({10, 0, 20});
        data.domain = Domain::Element;
        data.validity_present = true;
        if (all_null) {
            data.validity.reset();
        } else {
            data.validity.reset(1);
        }
        const ScalarTestInput<int64_t> input(data);
        auto builder =
            BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                families::kInverted, build_params);
        ASSERT_NE(builder, nullptr);
        const auto persisted =
            SerializeV3(*std::move(*builder).Build(input.View()));
        EXPECT_EQ(persisted.metadata.at("is_nested"), true);
        EXPECT_EQ(persisted.metadata.at(HAS_NULL), true);
        EXPECT_TRUE(persisted.entries.contains(INDEX_NULL_OFFSET));

        for (const bool mmap : {false, true}) {
            for (const bool async : {false, true}) {
                SCOPED_TRACE(::testing::Message()
                             << "all_null=" << all_null << " mmap=" << mmap
                             << " async=" << async);
                auto index = LoadNestedInvertedArtifact(
                    backend, persisted, 3, true, true, mmap, async);
                auto reader = index->CreateReader(nullptr);
                ASSERT_NE(reader, nullptr);
                EXPECT_EQ(reader->Count(), 3);
                const auto* nulls =
                    dynamic_cast<const INullReader*>(reader.get());
                const auto* pred =
                    dynamic_cast<const IScalarPredicateReader<int64_t>*>(
                        reader.get());
                ASSERT_NE(nulls, nullptr);
                ASSERT_NE(pred, nullptr);
                const auto is_null = nulls->IsNull();
                const int64_t key = 10;
                const auto eq = pred->In(1, &key);
                const auto neq = pred->NotIn(1, &key);
                for (size_t i = 0; i < 3; ++i) {
                    EXPECT_EQ(is_null[i], all_null || i == 1) << i;
                    EXPECT_EQ(eq[i], !all_null && i == 0) << i;
                    EXPECT_EQ(neq[i], !all_null && i == 2) << i;
                }
            }
        }
    }
}

TEST(InvertedIndexArtifactTest,
     NestedNullOffsetHandlingDependsOnElementNullable) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
    ScalarTestData<int64_t> data({10, 20});
    data.domain = Domain::Element;
    data.validity_present = false;
    const ScalarTestInput<int64_t> input(data);
    auto persisted =
        SerializeV3(*backend.Build(input.View(), {.row_count = 2}));

    // Inject an out-of-range row-domain null offset (offset == 5 >= count 2),
    // which legacy nested indexes could persist before element-nullable support.
    const size_t row_null_offset = 5;
    std::vector<uint8_t> encoded_nulls(sizeof(row_null_offset));
    std::memcpy(
        encoded_nulls.data(), &row_null_offset, sizeof(row_null_offset));
    persisted.metadata[HAS_NULL] = true;
    persisted.entries[INDEX_NULL_OFFSET] = std::move(encoded_nulls);

    // Legacy nested (element_nullable=false) ignores row-domain null offsets.
    auto legacy_reader =
        LoadNestedInvertedArtifact(backend, persisted, 2, false)
            ->CreateReader(nullptr);
    const auto* nulls = dynamic_cast<const INullReader*>(legacy_reader.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 0);
    const auto shared_validity = nulls->SharedValidity();
    ASSERT_TRUE(shared_validity.has_value());
    EXPECT_EQ(shared_validity->kind, ValidityKind::AllValid);
    EXPECT_FALSE(shared_validity->bits);

    // element_nullable=true enforces element-domain null offsets and rejects
    // out-of-range offsets.
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(
            LoadNestedInvertedArtifact(backend, persisted, 2, true));
    });
}

TEST(InvertedIndexArtifactTest,
     MultiBlockNullOffsetStreamingRoundTripAndValidation) {
    constexpr size_t kTotal = 10000;
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("InvertedInt64Nested");
    ScalarTestData<int64_t> data(std::vector<int64_t>(kTotal, 0));
    data.domain = Domain::Element;
    data.validity_present = true;
    // Leave every 10th element valid so there are 9,000 null offsets, crossing
    // the 8,192-offset (64 KiB) block boundary during decoding.
    for (size_t i = 0; i < kTotal; ++i) {
        if (i % 10 == 0) {
            data.values[i] = static_cast<int64_t>(i % 20 == 0 ? 10 : 20);
        } else {
            data.validity.reset(i);
        }
    }
    const ScalarTestInput<int64_t> input(data);
    auto build_params = backend.BuildParams();
    build_params[ELEMENT_NULLABLE] = true;
    auto builder =
        BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
            families::kInverted, build_params);
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build(input.View());

    for (const bool packed : {false, true}) {
        const auto persisted =
            packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
        auto bad = persisted;
        auto& bytes = bad.entries.at(INDEX_NULL_OFFSET);
        ASSERT_GE(bytes.size(), 8193 * sizeof(size_t));
        size_t prev_offset = 0;
        std::memcpy(
            &prev_offset, bytes.data() + 8191 * sizeof(size_t), sizeof(size_t));
        std::memcpy(
            bytes.data() + 8192 * sizeof(size_t), &prev_offset, sizeof(size_t));

        for (const bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "packed=" << packed << " async=" << async);
            auto reader =
                LoadNestedInvertedArtifact(
                    backend, persisted, kTotal, true, packed, false, async)
                    ->CreateReader(nullptr);
            ASSERT_NE(reader, nullptr);
            ASSERT_EQ(reader->Count(), static_cast<int64_t>(kTotal));
            const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
            const auto* pred =
                dynamic_cast<const IScalarPredicateReader<int64_t>*>(
                    reader.get());
            ASSERT_NE(nulls, nullptr);
            ASSERT_NE(pred, nullptr);
            const auto is_null = nulls->IsNull();
            const auto is_not_null = nulls->IsNotNull();
            const auto shared = nulls->SharedValidity();
            ASSERT_TRUE(shared.has_value());
            ASSERT_EQ(shared->kind, ValidityKind::Mixed);
            ASSERT_NE(shared->bits, nullptr);
            EXPECT_EQ(shared->bits->count(), is_not_null.count());
            const int64_t key = 10;
            const auto eq = pred->In(1, &key);
            const auto neq = pred->NotIn(1, &key);
            EXPECT_EQ(is_null.count(), 9000);
            EXPECT_EQ(is_not_null.count(), 1000);
            EXPECT_EQ(eq.count(), 500);
            EXPECT_EQ(neq.count(), 500);
            for (size_t i = 0; i < kTotal; ++i) {
                EXPECT_EQ(is_null[i], i % 10 != 0) << i;
                EXPECT_EQ(is_not_null[i], i % 10 == 0) << i;
                EXPECT_EQ(eq[i], i % 20 == 0) << i;
                EXPECT_EQ(neq[i], i % 10 == 0 && i % 20 != 0) << i;
            }
            ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
                static_cast<void>(LoadNestedInvertedArtifact(
                    backend, bad, kTotal, true, packed, false, async));
            });
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
