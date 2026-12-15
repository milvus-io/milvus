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

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <numeric>
#include <roaring/roaring.hh>
#include <roaring/memory.h>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "index/Meta.h"
#include "index/contracts/query/INullReader.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/bitmap/BitmapIndexLoader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"

namespace milvus::index::test {
namespace {

template <typename T>
storage::ArtifactPtr
BuildBitmap(const ReaderBackend& backend, ScalarTestData<T> data) {
    const ScalarTestInput<T> input(data);
    return backend.Build(input.View(), {.row_count = data.values.size()});
}

template <typename T>
void
ExpectLegacyRoundTrip(std::string_view backend_name,
                      ScalarTestData<T> data,
                      const T& key,
                      size_t expected_hits) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    auto artifact = BuildBitmap(backend, std::move(data));
    auto buffers = SerializeV1V2(*artifact);
    auto reader = OpenV1V2(backend, buffers);
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    const auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), 4);
    EXPECT_EQ(hits.count(), expected_hits);
}

template <typename T>
void
CheckCachedBitmap(std::string_view backend_name,
                  ScalarTestData<T> data,
                  T key) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    const auto count = data.values.size();
    auto artifact = BuildBitmap(backend, std::move(data));
    for (const bool mmap : {false, true}) {
        for (const bool packed : {false, true}) {
            for (const bool async : {false, true}) {
                SCOPED_TRACE(::testing::Message() << packed << async << mmap);
                auto staging = storage::LocalDirectory::CreateOwned(
                    std::filesystem::temp_directory_path().string(),
                    "bitmap-cache-XXXXXX",
                    "Bitmap cache test");
                const auto persisted =
                    packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
                auto source = [&]() -> OpenedIndexSource {
                    if (!packed) {
                        return LegacyIndexSource{
                            std::make_shared<TestArtifactSource>(
                                persisted, storage::Generation::V1V2),
                            async};
                    }
                    auto input = std::make_shared<storage::RemoteInputStream>(
                        std::make_shared<arrow::io::BufferReader>(
                            MakePackedArtifactBuffer(persisted)));
                    if (async) {
                        return PackedIndexSource{std::shared_ptr<
                            storage::AsyncIndexEntryReader>(
                            folly::coro::blockingWait(
                                folly::coro::co_withExecutor(
                                    storage::ResolveLoadExecutor(
                                        {}, proto::common::LoadPriority::HIGH),
                                    storage::AsyncIndexEntryReader::Open(
                                        input,
                                        0,
                                        proto::common::LoadPriority::HIGH))))};
                    }
                    return PackedIndexSource{
                        std::shared_ptr<storage::IndexEntryReader>(
                            storage::IndexEntryReader::Open(input,
                                                            input->Size()))};
                }();
                storage::LoadOptions options;
                options.params = backend.LoadParams({.row_count = count});
                options.enable_mmap = mmap;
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
                EXPECT_EQ(index->Metadata().count, count);
                folly::CancellationSource cancellation;
                cancellation.requestCancellation();
                OpContext cancelled(cancellation.getToken());
                auto reader = index->CreateReader(&cancelled);
                EXPECT_EQ(reader->Count(), count);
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
                nulls = dynamic_cast<const INullReader*>(reader.get());
                ASSERT_NE(nulls, nullptr);
                const auto result = nulls->IsNull();
                EXPECT_EQ(result.count(), 1);
                EXPECT_TRUE(result[count - 1]);
                const auto* predicate =
                    dynamic_cast<const IScalarPredicateReader<T>*>(
                        reader.get());
                ASSERT_NE(predicate, nullptr);
                EXPECT_EQ(predicate->In(1, &key).count(), 2);
                EXPECT_EQ(predicate->NotIn(1, &key).count(), count - 3);
                EXPECT_EQ(predicate->Range(key, CompareOp::Equal).count(), 2);
            }
        }
    }
}

TEST(BitmapIndexArtifactTest, CachedStorageLoadsWithRequestContext) {
    ScalarTestData<int64_t> numbers({1, 2, 2, 3});
    numbers.validity.reset(3);
    CheckCachedBitmap<int64_t>("BitmapInt64", std::move(numbers), 2);
    ScalarTestData<std::string_view> strings({"a", "b", "b", "c"});
    strings.validity.reset(3);
    CheckCachedBitmap<std::string_view>(
        "BitmapVarchar", std::move(strings), "b");
    std::vector<int64_t> distinct(DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 5);
    std::iota(distinct.begin(), distinct.end(), 0);
    distinct[2] = 1;
    ScalarTestData<int64_t> roaring(std::move(distinct));
    roaring.validity.reset(roaring.values.size() - 1);
    CheckCachedBitmap<int64_t>("BitmapInt64", std::move(roaring), 1);
}

TEST(BitmapIndexArtifactTest, FrozenPostingsPreserveLongStringKeys) {
    const std::string prefix(128, 'x');
    std::vector<std::string> keys;
    // Keep more than 500 distinct keys after one duplicate and one null.
    for (size_t i = 0; i < DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 3; ++i) {
        keys.push_back(prefix + std::to_string(i));
    }
    keys[2] = keys[1];
    ScalarTestData<std::string_view> data(std::move(keys));
    data.validity.reset(data.values.size() - 1);
    CheckCachedBitmap<std::string_view>(
        "BitmapVarchar", std::move(data), prefix + "1");
}

TEST(BitmapIndexArtifactTest, LegacyNumericRoundTrip) {
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    data.validity_present = false;
    ExpectLegacyRoundTrip<int64_t>("BitmapInt64NonNull", std::move(data), 2, 2);
}

TEST(BitmapIndexArtifactTest, EmptyInputIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data(std::vector<int64_t>{});
    data.validity_present = false;
    const ScalarTestInput<int64_t> input(data);
    ExpectSegcoreError(ErrorCode::DataIsEmpty, [&] {
        static_cast<void>(backend.Build(input.View(), {.row_count = 0}));
    });
}

TEST(BitmapIndexArtifactTest, LegacyStringRoundTrip) {
    ScalarTestData<std::string_view> data({"a", "b", "b", "c"});
    data.validity_present = false;
    ExpectLegacyRoundTrip<std::string_view>(
        "BitmapVarcharNonNull", std::move(data), "b", 2);
}

TEST(BitmapIndexArtifactTest, V3PublishesTypedMetadataAndEntries) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("BitmapInt64");
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    data.validity.reset(3);
    auto artifact = BuildBitmap(backend, std::move(data));
    const auto persisted = SerializeV3(*artifact);

    EXPECT_TRUE(persisted.metadata.contains(BITMAP_INDEX_LENGTH));
    EXPECT_EQ(persisted.metadata.at(BITMAP_INDEX_NUM_ROWS), 4);
    EXPECT_EQ(persisted.metadata.at("is_nested"), false);
    EXPECT_TRUE(persisted.entries.contains(BITMAP_INDEX_DATA));
    EXPECT_TRUE(persisted.entries.contains(BITMAP_INDEX_VALID_BITSET));
}

TEST(BitmapIndexArtifactTest, MissingRequiredV3MetadataIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata.erase(BITMAP_INDEX_NUM_ROWS);

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, V3ArrayRejectsInvalidCountsBeforeLoading) {
    const auto& backend =
        ScalarReaderBackends().Get<ArrayView>("BitmapInt64Array");
    const std::vector<int64_t> keys{1, 2};
    ScalarTestData<ArrayView> data(
        {OwnedArrayValue::FromFixed<int64_t>(DataType::INT64, keys)});
    const auto artifact = BuildBitmap(backend, std::move(data));
    const auto persisted = SerializeV3(*artifact);
    storage::LoadOptions options;
    options.params = backend.LoadParams({.row_count = 1});
    const auto open = [](const TestArtifactData& artifact) {
        auto input = std::make_shared<storage::RemoteInputStream>(
            std::make_shared<arrow::io::BufferReader>(
                MakePackedArtifactBuffer(artifact)));
        return PackedIndexSource{std::shared_ptr<storage::IndexEntryReader>(
            storage::IndexEntryReader::Open(input, input->Size()))};
    };

    // Two distinct keys in one row are valid for an ordinary array.
    const auto valid = open(persisted);
    ASSERT_NO_THROW(
        BitmapIndexLoader::EstimatePackedResource(valid, options, false));
    ASSERT_NO_THROW(
        folly::coro::blockingWait(BitmapIndexLoader::Create(valid, options)));

    for (const auto* key : {BITMAP_INDEX_LENGTH, BITMAP_INDEX_NUM_ROWS}) {
        for (const auto& invalid : {Config(-1), Config(1.5), Config(true)}) {
            SCOPED_TRACE(::testing::Message() << key << "=" << invalid.dump());
            auto corrupt = persisted;
            corrupt.metadata[key] = invalid;
            const auto source = open(corrupt);
            for (const bool async : {false, true}) {
                SCOPED_TRACE(async);
                ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
                    BitmapIndexLoader::EstimatePackedResource(
                        source, options, async);
                });
            }
            ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
                folly::coro::blockingWait(
                    BitmapIndexLoader::Create(source, options));
            });
        }
    }
}

TEST(BitmapIndexArtifactTest, MissingRequiredV3EntryIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.entries.erase(BITMAP_INDEX_DATA);

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, InvalidCountRelationshipIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[BITMAP_INDEX_NUM_ROWS] = 0;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, TruncatedValidityIsRejected) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("BitmapInt64");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity.reset(1);
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    auto& validity = persisted.entries.at(BITMAP_INDEX_VALID_BITSET);
    ASSERT_FALSE(validity.empty());
    validity.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, NestedMetadataDisagreementIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata["is_nested"] = true;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, MissingNestedMetadataDefaultsToRowDomain) {
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
        ScalarTestData<int64_t> data({1, 2, 3});
        data.validity_present = false;
        auto artifact = BuildBitmap(backend, std::move(data));
        auto persisted = SerializeV3(*artifact);
        persisted.metadata.erase("is_nested");

        auto reader = OpenV3(backend, persisted);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), Domain::Row);
    }
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("BitmapInt64Nested");
        ScalarTestData<int64_t> data({1, 2, 3});
        data.domain = Domain::Element;
        data.validity_present = false;
        auto artifact = BuildBitmap(backend, std::move(data));
        auto persisted = SerializeV3(*artifact);
        persisted.metadata.erase("is_nested");

        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(OpenV3(backend, persisted));
        });
    }
}

TEST(BitmapIndexArtifactTest, TruncatedPostingPayloadIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildBitmap(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    ASSERT_FALSE(persisted.entries.at(BITMAP_INDEX_DATA).empty());
    persisted.entries.at(BITMAP_INDEX_DATA).pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

std::atomic<bool> bitmap_allocation_failure{false};

void*
BitmapFailingMalloc(size_t size) {
    return bitmap_allocation_failure.load(std::memory_order_relaxed)
               ? nullptr
               : std::malloc(size);
}

void*
BitmapAlignedMalloc(size_t alignment, size_t size) {
    void* result = nullptr;
    return posix_memalign(&result, alignment, size) == 0 ? result : nullptr;
}

class ScopedBitmapAllocationFailure {
 public:
    ScopedBitmapAllocationFailure() {
        roaring_init_memory_hook({BitmapFailingMalloc,
                                  std::realloc,
                                  std::calloc,
                                  std::free,
                                  BitmapAlignedMalloc,
                                  std::free});
        bitmap_allocation_failure.store(true);
    }
    ~ScopedBitmapAllocationFailure() {
        bitmap_allocation_failure.store(false);
        roaring_init_memory_hook({std::malloc,
                                  std::realloc,
                                  std::calloc,
                                  std::free,
                                  BitmapAlignedMalloc,
                                  std::free});
    }
};

TEST(BitmapIndexArtifactTest, PostingAllocationFailuresKeepSystemErrorCode) {
    // Heap loading decodes portable Roaring before choosing the reader layout.
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({7, 7});
    data.validity_present = false;
    const auto persisted = SerializeV3(*BuildBitmap(backend, std::move(data)));
    {
        ScopedBitmapAllocationFailure failure;
        ExpectSegcoreError(ErrorCode::MemAllocateFailed, [&] {
            static_cast<void>(OpenV3(backend, persisted));
        });
    }
    auto corrupt = persisted;
    const uint32_t bad_cookie = 0;
    std::memcpy(corrupt.entries.at(BITMAP_INDEX_DATA).data() + sizeof(int64_t),
                &bad_cookie,
                sizeof(bad_cookie));
    ScopedBitmapAllocationFailure failure;
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, corrupt)); });
}

TEST(BitmapIndexArtifactTest, InternallyUnorderedPostingIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("BitmapInt64NonNull");
    ScalarTestData<int64_t> data({7, 7});
    data.validity_present = false;
    auto persisted = SerializeV3(*BuildBitmap(backend, std::move(data)));
    auto& bytes = persisted.entries.at(BITMAP_INDEX_DATA);
    // One complete two-row array container: duplicate its final coordinate.
    // Keep the framing, key count and remaining payload intact so only the
    // internal sorted-and-unique invariant rejects this input.
    ASSERT_GE(bytes.size(), sizeof(int64_t) + 2 * sizeof(uint16_t));
    std::memcpy(bytes.data() + bytes.size() - sizeof(uint16_t),
                bytes.data() + bytes.size() - 2 * sizeof(uint16_t),
                sizeof(uint16_t));
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(BitmapIndexArtifactTest, MalformedPostingsWithValidPackedCrcAreRejected) {
    const int32_t key = 7;
    roaring::Roaring posting;
    posting.add(0);
    std::vector<uint8_t> valid(sizeof(key) + posting.getSizeInBytes());
    std::memcpy(valid.data(), &key, sizeof(key));
    posting.write(reinterpret_cast<char*>(valid.data() + sizeof(key)));
    std::vector<std::vector<uint8_t>> invalid;
    invalid.emplace_back(valid.begin(), valid.begin() + sizeof(key) - 1);
    invalid.emplace_back(valid.begin(), valid.end() - 1);
    invalid.push_back(valid);
    invalid.back().push_back(0);
    posting = roaring::Roaring();
    posting.add(100);
    invalid.emplace_back(sizeof(key) + posting.getSizeInBytes());
    std::memcpy(invalid.back().data(), &key, sizeof(key));
    posting.write(reinterpret_cast<char*>(invalid.back().data() + sizeof(key)));
    const uint32_t malformed_header[] = {
        static_cast<uint32_t>(key),
        roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER,
        UINT32_MAX};
    const auto* header = reinterpret_cast<const uint8_t*>(malformed_header);
    invalid.emplace_back(header, header + sizeof(malformed_header));

    for (bool mmap : {false, true}) {
        const auto& backend = ScalarReaderBackends().Get<int32_t>(
            mmap ? "BitmapInt32NonNullMmap" : "BitmapInt32NonNull");
        ScalarTestData<int32_t> data({key});
        data.validity_present = false;
        auto artifact = BuildBitmap(backend, std::move(data));
        const auto baseline = SerializeV3(*artifact);
        for (size_t shape = 0; shape < invalid.size(); ++shape) {
            SCOPED_TRACE(mmap);
            SCOPED_TRACE(shape);
            auto corrupted = baseline;
            corrupted.entries[BITMAP_INDEX_DATA] = invalid[shape];
            corrupted.metadata[BITMAP_INDEX_LENGTH] =
                mmap ? DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 1 : 1;
            // OpenV3 packs every mutated entry with a fresh CRC. Failures
            // therefore come from posting validation, not the envelope.
            ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
                static_cast<void>(OpenV3(backend, corrupted));
            });
        }
    }
}

TEST(BitmapIndexArtifactTest, NestedElementNullableRoundTripAndAllNull) {
    auto run_case = [](const bool parent_nullable,
                       const bool all_null,
                       const bool enable_mmap) {
        SCOPED_TRACE(::testing::Message()
                     << "parent_nullable=" << parent_nullable
                     << " all_null=" << all_null << " mmap=" << enable_mmap);
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("BitmapInt64Nested");
        auto build_params = backend.BuildParams();
        build_params["nullable"] = parent_nullable;
        build_params[ELEMENT_NULLABLE] = true;

        ScalarTestData<int64_t> data =
            all_null ? ScalarTestData<int64_t>({0, 0, 0, 0})
                     : ScalarTestData<int64_t>({10, 0, 20, 0});
        data.domain = Domain::Element;
        data.validity_present = true;
        if (all_null) {
            data.validity.reset();
        } else {
            data.validity.reset(1);
            data.validity.reset(3);
        }

        const ScalarTestInput<int64_t> input(data);
        auto builder =
            BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                families::kBitmap, build_params);
        ASSERT_NE(builder, nullptr);
        auto artifact = std::move(*builder).Build(input.View());
        ASSERT_NE(artifact, nullptr);
        const auto persisted = SerializeV3(*artifact);
        EXPECT_EQ(persisted.metadata.at("is_nested"), true);
        EXPECT_TRUE(persisted.entries.contains(BITMAP_INDEX_VALID_BITSET));

        auto stream = std::make_shared<storage::RemoteInputStream>(
            std::make_shared<arrow::io::BufferReader>(
                MakePackedArtifactBuffer(persisted)));
        auto source = storage::IndexEntryReader::Open(stream, stream->Size());
        storage::LoadOptions options;
        options.enable_mmap = enable_mmap;
        options.mmap_dir_path = "/tmp";
        options.params = backend.LoadParams({.row_count = 4});
        options.params["nullable"] = parent_nullable;
        options.params[ELEMENT_NULLABLE] = true;

        auto index = LoaderRegistry::Instance()
                         .Lookup(families::kBitmap)
                         .Load({OpenedIndexSource{PackedIndexSource{
                                    std::shared_ptr<storage::IndexEntryReader>(
                                        std::move(source))}},
                                options,
                                TestIndexCacheConfig()});
        ASSERT_NE(index, nullptr);
        auto reader = index->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), Domain::Element);
        EXPECT_EQ(reader->Count(), 4);

        const auto* null_reader =
            dynamic_cast<const INullReader*>(reader.get());
        const auto* pred_reader =
            dynamic_cast<const IScalarPredicateReader<int64_t>*>(reader.get());
        ASSERT_NE(null_reader, nullptr);
        ASSERT_NE(pred_reader, nullptr);

        const auto is_null = null_reader->IsNull();
        const auto is_not_null = null_reader->IsNotNull();
        const int64_t key = 10;
        const auto eq = pred_reader->In(1, &key);
        const auto neq = pred_reader->NotIn(1, &key);
        ASSERT_EQ(is_null.size(), 4);
        for (size_t i = 0; i < 4; ++i) {
            const bool expected_valid = !all_null && (i == 0 || i == 2);
            EXPECT_EQ(is_not_null[i], expected_valid) << i;
            EXPECT_EQ(is_null[i], !expected_valid) << i;
            EXPECT_EQ(eq[i], !all_null && i == 0) << i;
            EXPECT_EQ(neq[i], !all_null && i == 2) << i;
        }
    };

    for (const bool parent_nullable : {false, true}) {
        for (const bool all_null : {false, true}) {
            for (const bool mmap : {false, true}) {
                run_case(parent_nullable, all_null, mmap);
            }
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
