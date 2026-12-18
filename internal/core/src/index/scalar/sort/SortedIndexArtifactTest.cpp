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

#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <string_view>
#include <utility>
#include <vector>

#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/Meta.h"
#include "index/scalar/sort/SortedIndexArtifact.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include <string>
#include "index/scalar/sort/SortedIndexReader.h"
#include <filesystem>
#include <type_traits>
#include <unistd.h>
#include <variant>
#include <limits>
#include <sys/mman.h>
#include "index/scalar/sort/SortedIndexLoader.h"
#include "index/test_utils/LoaderTestAccess.h"
#include "folly/coro/BlockingWait.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::index::test {
namespace {

template <typename T>
storage::ArtifactPtr
BuildSorted(const ReaderBackend& backend, ScalarTestData<T> data) {
    const ScalarTestInput<T> input(data);
    return backend.Build(input.View(), {.row_count = data.values.size()});
}

template <typename T>
void
ExpectLegacyRoundTrip(std::string_view backend_name,
                      ScalarTestData<T> data,
                      const T& key) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    auto artifact = BuildSorted(backend, std::move(data));
    auto buffers = SerializeV1V2(*artifact);
    auto reader = OpenV1V2(backend, buffers);
    ASSERT_NE(reader, nullptr);
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    const auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), 4);
    EXPECT_EQ(hits.count(), 2);
}

template <typename T>
void
CheckCachedSorted(std::string_view backend_name,
                  ScalarTestData<T> data,
                  T key) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    auto artifact = BuildSorted(backend, std::move(data));
    for (const bool mmap : {false, true}) {
        for (const bool packed : {false, true}) {
            for (const bool async : {false, true}) {
                SCOPED_TRACE(::testing::Message() << packed << async << mmap);
                auto staging = storage::LocalDirectory::CreateOwned(
                    std::filesystem::temp_directory_path().string(),
                    "sorted-cache-XXXXXX",
                    "Sorted cache test");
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
                options.params = backend.LoadParams({.row_count = 4});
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
                EXPECT_EQ(index->Metadata().count, 4);
                folly::CancellationSource cancellation;
                cancellation.requestCancellation();
                OpContext cancelled(cancellation.getToken());
                auto reader = index->CreateReader(&cancelled);
                EXPECT_EQ(reader->Count(), 4);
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
                EXPECT_TRUE(result[3]);
                const auto* predicate =
                    dynamic_cast<const IScalarPredicateReader<T>*>(
                        reader.get());
                ASSERT_NE(predicate, nullptr);
                EXPECT_EQ(predicate->In(1, &key).count(), 2);
                EXPECT_EQ(predicate->NotIn(1, &key).count(), 1);
                EXPECT_EQ(predicate->Range(key, CompareOp::Equal).count(), 2);
            }
        }
    }
}

TEST(SortedIndexArtifactTest, CachedStorageLoadsWithRequestContext) {
    ScalarTestData<int64_t> numbers({1, 2, 2, 3});
    numbers.validity.reset(3);
    CheckCachedSorted<int64_t>("SortedInt64", std::move(numbers), 2);
    ScalarTestData<std::string_view> strings({"a", "b", "b", "c"});
    strings.validity.reset(3);
    CheckCachedSorted<std::string_view>(
        "SortedVarchar", std::move(strings), "b");
}

TEST(SortedIndexArtifactTest, LegacyNumericRoundTripRebuildsAuxiliaryState) {
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    data.validity_present = false;
    ExpectLegacyRoundTrip<int64_t>("SortedInt64NonNull", std::move(data), 2);
}

TEST(SortedIndexArtifactTest, EmptyInputIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data(std::vector<int64_t>{});
    data.validity_present = false;
    const ScalarTestInput<int64_t> input(data);
    ExpectSegcoreError(ErrorCode::DataIsEmpty, [&] {
        static_cast<void>(backend.Build(input.View(), {.row_count = 0}));
    });
}

TEST(SortedIndexArtifactTest, LegacyStringRoundTripRebuildsOffsets) {
    ScalarTestData<std::string_view> data({"a", "b", "b", "c"});
    data.validity_present = false;
    ExpectLegacyRoundTrip<std::string_view>(
        "SortedVarcharNonNull", std::move(data), "b");
}

TEST(SortedIndexArtifactTest, V3NumericPublishesCompleteAuxiliaryState) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    ScalarTestData<int64_t> data({1, 2, 2, 3});
    data.validity.reset(3);
    auto artifact = BuildSorted(backend, std::move(data));
    const auto persisted = SerializeV3(*artifact);

    EXPECT_EQ(persisted.metadata.at(std::string(sort_format::kNumRows)), 4);
    EXPECT_EQ(persisted.metadata.at(std::string(sort_format::kNested)), false);
    EXPECT_TRUE(
        persisted.entries.contains(std::string(sort_format::kIndexData)));
    EXPECT_TRUE(
        persisted.entries.contains(std::string(sort_format::kIdxToOffsets)));
    EXPECT_TRUE(
        persisted.entries.contains(std::string(sort_format::kValidBitset)));
}

TEST(SortedIndexArtifactTest, MissingRequiredEntryIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.entries.erase(std::string(sort_format::kIndexData));

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, NestedMetadataDisagreementIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[std::string(sort_format::kNested)] = true;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, MissingNestedMetadataDefaultsToRowDomain) {
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
        ScalarTestData<int64_t> data({1, 2, 3});
        data.validity_present = false;
        auto artifact = BuildSorted(backend, std::move(data));
        auto persisted = SerializeV3(*artifact);
        persisted.metadata.erase(std::string(sort_format::kNested));

        auto reader = OpenV3(backend, persisted);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), Domain::Row);
    }
    {
        const auto& backend =
            ScalarReaderBackends().Get<int64_t>("SortedInt64Nested");
        ScalarTestData<int64_t> data({1, 2, 3});
        data.domain = Domain::Element;
        data.validity_present = false;
        auto artifact = BuildSorted(backend, std::move(data));
        auto persisted = SerializeV3(*artifact);
        persisted.metadata.erase(std::string(sort_format::kNested));

        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(OpenV3(backend, persisted));
        });
    }
}

TEST(SortedIndexArtifactTest, NumericCountDisagreementIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[std::string(sort_format::kNumRows)] = 0;

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, IncompleteNumericAuxiliaryStateIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.entries.erase(std::string(sort_format::kIdxToOffsets));

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, NumericReverseOffsetSizeIsChecked) {
    const auto& backend =
        ScalarReaderBackends().Get<int64_t>("SortedInt64NonNull");
    ScalarTestData<int64_t> data({1, 2, 3});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    auto& offsets =
        persisted.entries.at(std::string(sort_format::kIdxToOffsets));
    ASSERT_FALSE(offsets.empty());
    offsets.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, UnsupportedStringVersionIsRejectedExactly) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.metadata[std::string(sort_format::kVersion)] =
        sort_format::kStringWrappedVersion + 1;

    ExpectSegcoreError(ErrorCode::Unsupported,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, StringReverseOffsetSizeIsChecked) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    auto& offsets =
        persisted.entries.at(std::string(sort_format::kIdxToOffsets));
    ASSERT_FALSE(offsets.empty());
    offsets.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, StringOffsetRebuildRejectsPostingRowBeyondCount) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    persisted.entries.erase(std::string(sort_format::kIdxToOffsets));
    auto& payload = persisted.entries.at(std::string(sort_format::kIndexData));
    auto read_u32 = [&](size_t offset) {
        EXPECT_LE(offset + sizeof(uint32_t), payload.size());
        uint32_t value = 0;
        if (offset + sizeof(uint32_t) <= payload.size())
            std::memcpy(&value, payload.data() + offset, sizeof(value));
        return value;
    };
    const auto unique = read_u32(0);
    ASSERT_GT(unique, 0);
    const size_t offsets_start = sizeof(uint32_t);
    const size_t strings_start = offsets_start + unique * sizeof(uint32_t);
    ASSERT_LE(strings_start, payload.size());
    const auto last_string =
        read_u32(offsets_start + (unique - 1) * sizeof(uint32_t));
    const size_t last_length_at = strings_start + last_string;
    const size_t postings_offsets_start =
        last_length_at + sizeof(uint32_t) + read_u32(last_length_at);
    ASSERT_LE(postings_offsets_start + unique * sizeof(uint32_t),
              payload.size());
    const size_t first_posting = postings_offsets_start +
                                 unique * sizeof(uint32_t) +
                                 read_u32(postings_offsets_start);
    ASSERT_LE(first_posting + 2 * sizeof(uint32_t), payload.size());
    ASSERT_GT(read_u32(first_posting), 0);
    const uint32_t out_of_range_row = 3;
    std::memcpy(payload.data() + first_posting + sizeof(uint32_t),
                &out_of_range_row,
                sizeof(out_of_range_row));

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, TruncatedStringPayloadIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));
    auto persisted = SerializeV3(*artifact);
    auto& bytes = persisted.entries.at(std::string(sort_format::kIndexData));
    ASSERT_FALSE(bytes.empty());
    bytes.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(OpenV3(backend, persisted)); });
}

TEST(SortedIndexArtifactTest, HeapMemoryCountsInlinePostingStorageOnce) {
    std::vector<std::string> values{"a", "b"};
    std::vector<SortedStringPostingList> postings{{0, 1, 2, 3}, {4}};
    const auto expected = values.capacity() * sizeof(std::string) +
                          postings.capacity() * sizeof(SortedStringPostingList);
    auto layout =
        SortedStringLayout::FromHeap(std::move(values), std::move(postings), 5);
    EXPECT_EQ(layout->MemoryUsage(), expected);
    EXPECT_EQ(layout->Posting(0).size, 4);
    EXPECT_EQ(layout->Posting(0).At(3), 3);
}

TEST(SortedIndexArtifactTest, HeapMemoryIncludesSpilledPostingStorage) {
    std::vector<std::string> values{"a"};
    std::vector<SortedStringPostingList> postings{{0, 1, 2, 3, 4, 5, 6, 7}};
    const auto expected =
        values.capacity() * sizeof(std::string) +
        postings.capacity() * sizeof(SortedStringPostingList) +
        postings.front().capacity() * sizeof(uint32_t);
    auto layout =
        SortedStringLayout::FromHeap(std::move(values), std::move(postings), 8);
    EXPECT_EQ(layout->MemoryUsage(), expected);
    EXPECT_EQ(layout->Posting(0).At(7), 7);
}

template <typename T>
void
ExpectUntouchedMmapFiles(const char* backend_name) {
    const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
    ScalarTestData<T> data = [] {
        if constexpr (std::is_same_v<T, std::string_view>) {
            return ScalarTestData<T>({"c", "a", "b"});
        } else {
            return ScalarTestData<T>({3, 1, 2});
        }
    }();
    const auto artifact = SerializeV3(*BuildSorted(backend, std::move(data)));
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(artifact)));
    auto source = storage::IndexEntryReader::Open(input, input->Size());
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "sorted-aux-unread-XXXXXX",
        "sorted lazy auxiliary test");
    storage::LoadOptions options;
    options.enable_mmap = true;
    options.mmap_dir_path = staging->Path();
    options.params = backend.LoadParams({.row_count = 3});
    auto plan = LoaderTestAccess::Plan<SortedIndexLoader>(
        source->Directory(), source->IndexMeta(), options);
    const auto files = storage::CollectIndexFileTargets(plan.entries);
    for (const auto& file : files) {
        file->Prepare(storage::io::Priority::HIGH);
    }
    for (const auto& entry : plan.entries) {
        const auto& bytes = artifact.entries.at(entry.name);
        if (const auto* memory =
                std::get_if<storage::MemoryEntryTarget>(&entry.target)) {
            std::memcpy(memory->data, bytes.data(), bytes.size());
        } else {
            const auto& file = std::get<storage::FileEntryTarget>(entry.target);
            file.staging->WriteAt(file.offset, bytes.data(), bytes.size());
        }
    }
    for (const auto& file : files) {
        file->Finish();
    }
    const auto& offsets = std::get<storage::FileEntryTarget>(
        plan.At(sort_format::kIdxToOffsets).target);
    ASSERT_EQ(::truncate(offsets.staging->path.c_str(), 0), 0);
    if constexpr (!std::is_same_v<T, std::string_view>) {
        const auto& data = std::get<storage::FileEntryTarget>(
            plan.At(sort_format::kIndexData).target);
        ASSERT_EQ(::truncate(data.staging->path.c_str(), 0), 0);
    }
    // Linux permits these file mappings, but any payload dereference raises
    // SIGBUS. The child must finish and destroy the reader without touching
    // numeric data/offsets or string offsets; string header pages remain valid.
    auto index = std::make_shared<SortedIndex<T>>(folly::coro::blockingWait(
        LoaderTestAccess::StorageFinisher<SortedIndexLoader, T>()(
            plan, options, false)));
    auto reader = index->CreateReader(nullptr);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 3);
}

TEST(SortedIndexArtifactDeathTest,
     MmapNumericFinalizationDoesNotTouchPayloads) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(
        {
            ExpectUntouchedMmapFiles<int64_t>("SortedInt64Mmap");
            ::_exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0),
        "");
}

TEST(SortedIndexArtifactDeathTest, MmapStringFinalizationDoesNotTouchOffsets) {
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(
        {
            ExpectUntouchedMmapFiles<std::string_view>("SortedVarcharMmap");
            ::_exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0),
        "");
}

TEST(SortedIndexArtifactTest, StringValueBoundsAreCheckedWhenConsumed) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto persisted = SerializeV3(*BuildSorted(backend, std::move(data)));
    auto& payload = persisted.entries.at(std::string(sort_format::kIndexData));
    const uint32_t invalid = std::numeric_limits<uint32_t>::max();
    // Damage an interior section entry, leaving the terminal boundaries valid.
    std::memcpy(payload.data() + sizeof(uint32_t), &invalid, sizeof(invalid));
    auto reader = OpenV3(backend, persisted, {.row_count = 3});
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            reader.get());
    ASSERT_NE(predicate, nullptr);
    const std::string_view key = "a";
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(predicate->In(1, &key)); });
}

// Offsets of the sections of a packed string payload whose offsets do not
// wrap.
struct PackedStringSections {
    size_t string_offsets{0};
    size_t string_data{0};
    size_t posting_offsets{0};
    size_t posting_data{0};
    size_t payload_end{0};
};

uint32_t
ReadPayloadU32(const std::vector<uint8_t>& payload, size_t offset) {
    uint32_t value = 0;
    EXPECT_LE(offset + sizeof(value), payload.size());
    if (offset + sizeof(value) <= payload.size()) {
        std::memcpy(&value, payload.data() + offset, sizeof(value));
    }
    return value;
}

void
WritePayloadU32(std::vector<uint8_t>& payload, size_t offset, uint32_t value) {
    ASSERT_LE(offset + sizeof(value), payload.size());
    std::memcpy(payload.data() + offset, &value, sizeof(value));
}

PackedStringSections
LocatePackedStrings(const std::vector<uint8_t>& payload) {
    PackedStringSections sections;
    const auto unique = ReadPayloadU32(payload, 0);
    EXPECT_GT(unique, 0);
    if (unique == 0) {
        return sections;
    }
    sections.string_offsets = sizeof(uint32_t);
    sections.string_data = sections.string_offsets + unique * sizeof(uint32_t);
    const auto last_value =
        sections.string_data +
        ReadPayloadU32(
            payload, sections.string_offsets + (unique - 1) * sizeof(uint32_t));
    sections.posting_offsets =
        last_value + sizeof(uint32_t) + ReadPayloadU32(payload, last_value);
    sections.posting_data =
        sections.posting_offsets + unique * sizeof(uint32_t);
    sections.payload_end = payload.size() - sizeof(uint64_t);
    return sections;
}

// Rows of the damaged string payloads: "apple", "banana" and "cherry" hold
// one row each, "zebra" holds the rest. A query that matches only one of the
// first three values writes its posting rows instead of scanning the
// row -> position map.
constexpr uint32_t kDamagedPayloadRows = 512;

// One damaged field of the first dictionary entry, "apple". Loading checks
// only the last entry of each section, so the damage is found when a query
// reads the entry.
struct StringPayloadDamage {
    const char* name;
    bool damages_value;
    // The posting offset table also gives the row estimate that chooses
    // between writing posting rows and scanning the row -> position map.
    bool damages_posting_offset;
    void (*apply)(std::vector<uint8_t>&, const PackedStringSections&);
};

const StringPayloadDamage kStringPayloadDamages[] = {
    {"value offset past its section",
     true,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload, at.string_offsets, std::numeric_limits<uint32_t>::max());
     }},
    {"value length past its section",
     true,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload,
             at.string_offsets,
             static_cast<uint32_t>(at.posting_offsets - at.string_data - 2));
     }},
    {"value bytes past their section",
     true,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload, at.string_data, std::numeric_limits<uint32_t>::max());
     }},
    {"posting offset past the payload",
     false,
     true,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload, at.posting_offsets, std::numeric_limits<uint32_t>::max());
     }},
    {"posting length past the payload",
     false,
     true,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload,
             at.posting_offsets,
             static_cast<uint32_t>(at.payload_end - at.posting_data - 2));
     }},
    {"posting rows past the payload",
     false,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(payload, at.posting_data, uint32_t{1} << 30);
     }},
    {"posting row equal to the row count",
     false,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(
             payload, at.posting_data + sizeof(uint32_t), kDamagedPayloadRows);
     }},
    {"posting row at the uint32 maximum",
     false,
     false,
     [](std::vector<uint8_t>& payload, const PackedStringSections& at) {
         WritePayloadU32(payload,
                         at.posting_data + sizeof(uint32_t),
                         std::numeric_limits<uint32_t>::max());
     }},
};

// The V3 artifact persists validity and reverse offsets, so loading it reads
// only the payload header and the last entry of each section. Every query
// that reads the damaged entry must fail with DataFormatBroken instead of
// reading outside the payload or writing outside its result.
TEST(SortedIndexArtifactTest, StringPayloadDamageIsRejectedWhenConsumed) {
    for (const auto* name :
         {"SortedVarcharNonNull", "SortedVarcharNonNullMmap"}) {
        for (const auto& damage : kStringPayloadDamages) {
            SCOPED_TRACE(::testing::Message() << name << ": " << damage.name);
            const auto& backend =
                ScalarReaderBackends().Get<std::string_view>(name);
            std::vector<ScalarTestValue<std::string_view>> rows(
                kDamagedPayloadRows, "zebra");
            rows[0] = "apple";
            rows[1] = "banana";
            rows[2] = "cherry";
            ScalarTestData<std::string_view> data(rows);
            data.validity_present = false;
            auto persisted =
                SerializeV3(*BuildSorted(backend, std::move(data)));
            auto& payload =
                persisted.entries.at(std::string(sort_format::kIndexData));
            const auto sections = LocatePackedStrings(payload);
            damage.apply(payload, sections);
            if (::testing::Test::HasFailure()) {
                return;
            }
            auto reader =
                OpenV3(backend, persisted, {.row_count = kDamagedPayloadRows});
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    reader.get());
            const auto* pattern =
                dynamic_cast<const IPatternMatchReader*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            ASSERT_NE(pattern, nullptr);

            const std::string_view apple = "apple";
            const std::string_view banana = "banana";
            auto expect_broken = [&](auto&& query) {
                ExpectSegcoreError(ErrorCode::DataFormatBroken,
                                   [&] { static_cast<void>(query()); });
            };
            // These queries read the posting of every value they match.
            expect_broken(
                [&] { return predicate->Range(apple, CompareOp::Equal); });
            expect_broken(
                [&] { return predicate->Range(apple, CompareOp::NotEqual); });
            expect_broken([&] {
                return pattern->PatternMatch("ap", PatternOp::PrefixMatch);
            });
            expect_broken(
                [&] { return pattern->PatternMatch("a%", PatternOp::Match); });
            expect_broken([&] {
                return pattern->PatternMatch("le", PatternOp::PostfixMatch);
            });
            expect_broken([&] {
                return pattern->PatternMatch("ppl", PatternOp::InnerMatch);
            });
            expect_broken([&] {
                return pattern->PatternMatch("pp", PatternOp::RegexMatch);
            });
            // These queries estimate the matched rows from the posting offset
            // table before reading a posting. A damaged offset makes the
            // estimate meaningless, and the query may scan the
            // row -> position map without reading the posting.
            if (!damage.damages_posting_offset) {
                expect_broken([&] { return predicate->In(1, &apple); });
                expect_broken([&] { return predicate->NotIn(1, &apple); });
                expect_broken([&] {
                    return predicate->Range(banana, CompareOp::LessThan);
                });
                expect_broken([&] {
                    return predicate->Range(apple, true, banana, true);
                });
            }

            if (!damage.damages_value) {
                // Queries that do not read the damaged posting still answer,
                // both by writing posting rows and by scanning.
                EXPECT_EQ(predicate->In(1, &banana).count(), 1);
                EXPECT_EQ(predicate->Range(banana, CompareOp::Equal).count(),
                          1);
                EXPECT_EQ(
                    pattern->PatternMatch("ch", PatternOp::PrefixMatch).count(),
                    1);
                EXPECT_EQ(
                    predicate->Range(banana, CompareOp::GreaterEqual).count(),
                    kDamagedPayloadRows - 1);
            }
        }
    }
}

// A dictionary index at or past UniqueCount() is a caller error, not damaged
// data, so both layouts report it as UnexpectedError.
TEST(SortedIndexArtifactTest, StringLayoutRejectsIndexPastUniqueCount) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"apple", "banana"});
    data.validity_present = false;
    auto persisted = SerializeV3(*BuildSorted(backend, std::move(data)));
    const std::shared_ptr<const SortedStringLayout> layouts[] = {
        SortedStringLayout::FromHeap({"apple", "banana"}, {{0}, {1}}, 2),
        SortedStringLayout::FromPackedHeap(
            persisted.entries.at(std::string(sort_format::kIndexData)))};
    for (const auto& layout : layouts) {
        ASSERT_EQ(layout->UniqueCount(), 2);
        EXPECT_EQ(layout->Value(1), "banana");
        EXPECT_EQ(layout->Posting(1).size, 1);
        ExpectSegcoreError(ErrorCode::UnexpectedError,
                           [&] { static_cast<void>(layout->Value(2)); });
        ExpectSegcoreError(ErrorCode::UnexpectedError,
                           [&] { static_cast<void>(layout->Posting(2)); });
    }
}

std::vector<uint8_t>
PackedBytes(std::initializer_list<uint32_t> words) {
    std::vector<uint8_t> bytes;
    for (const auto word : words) {
        const auto* raw = reinterpret_cast<const uint8_t*>(&word);
        bytes.insert(bytes.end(), raw, raw + sizeof(word));
    }
    return bytes;
}

TEST(SortedIndexArtifactTest, UnwrappedStringPayloadKeepsVersionOneBytes) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "bb", "a"});
    data.validity_present = false;
    auto artifact = BuildSorted(backend, std::move(data));

    // [count][string offsets][(len, bytes)...][posting offsets]
    // [(count, rows)...][magic]
    auto expected = PackedBytes({2, 0, 5});
    expected.insert(expected.end(), {1, 0, 0, 0, 'a', 2, 0, 0, 0, 'b', 'b'});
    const auto postings = PackedBytes({0, 12, 2, 0, 2, 1, 1});
    expected.insert(expected.end(), postings.begin(), postings.end());
    const auto magic = sort_format::kStringMagic;
    const auto* magic_bytes = reinterpret_cast<const uint8_t*>(&magic);
    expected.insert(expected.end(), magic_bytes, magic_bytes + sizeof(magic));

    const auto v3 = SerializeV3(*artifact);
    EXPECT_EQ(v3.entries.at(std::string(sort_format::kIndexData)), expected);
    EXPECT_EQ(v3.metadata.at(std::string(sort_format::kVersion)),
              sort_format::kStringVersion);

    const auto legacy = SerializeV1V2(*artifact);
    EXPECT_EQ(legacy.entries.at(std::string(sort_format::kIndexData)),
              expected);
    EXPECT_EQ(legacy.entries.at(std::string(sort_format::kVersion)),
              PackedBytes({sort_format::kStringVersion}));
}

TEST(SortedIndexArtifactTest, StringLoadersAcceptVersionOneAndTwo) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    for (const auto version :
         {sort_format::kStringVersion, sort_format::kStringWrappedVersion}) {
        SCOPED_TRACE(version);
        ScalarTestData<std::string_view> data({"a", "b", "a"});
        data.validity_present = false;
        auto artifact = BuildSorted(backend, std::move(data));
        const std::string_view key = "a";

        auto v3 = SerializeV3(*artifact);
        v3.metadata[std::string(sort_format::kVersion)] = version;
        auto reader = OpenV3(backend, v3, {.row_count = 3});
        const auto* predicate =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                reader.get());
        ASSERT_NE(predicate, nullptr);
        EXPECT_EQ(predicate->In(1, &key).count(), 2);

        auto legacy = SerializeV1V2(*artifact);
        legacy.entries[std::string(sort_format::kVersion)] =
            PackedBytes({version});
        reader = OpenV1V2(backend, legacy, {.row_count = 3});
        predicate =
            dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                reader.get());
        ASSERT_NE(predicate, nullptr);
        EXPECT_EQ(predicate->In(1, &key).count(), 2);
    }
}

TEST(SortedIndexArtifactTest, UnsupportedLegacyStringVersionIsRejected) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data({"a", "b", "c"});
    data.validity_present = false;
    auto legacy = SerializeV1V2(*BuildSorted(backend, std::move(data)));
    legacy.entries[std::string(sort_format::kVersion)] =
        PackedBytes({sort_format::kStringWrappedVersion + 1});
    ExpectSegcoreError(ErrorCode::Unsupported, [&] {
        static_cast<void>(OpenV1V2(backend, legacy, {.row_count = 3}));
    });
}

// A layout whose values and postings report large sizes without holding data.
// The views point into a lazily mapped anonymous region that is never read.
class SizedStringLayout final : public SortedStringLayout {
 public:
    SizedStringLayout(const uint8_t* region,
                      std::vector<size_t> value_sizes,
                      std::vector<size_t> posting_sizes)
        : region_(region),
          value_sizes_(std::move(value_sizes)),
          posting_sizes_(std::move(posting_sizes)) {
    }

    size_t
    UniqueCount() const override {
        return value_sizes_.size();
    }

    std::string_view
    Value(size_t index) const override {
        return {reinterpret_cast<const char*>(region_), value_sizes_[index]};
    }

    SortedStringPostingView
    Posting(size_t index) const override {
        return {region_, posting_sizes_[index]};
    }

    int64_t
    MemoryUsage() const override {
        return 0;
    }

    int64_t
    FileUsage() const override {
        return 0;
    }

 private:
    const uint8_t* region_;
    std::vector<size_t> value_sizes_;
    std::vector<size_t> posting_sizes_;
};

class SortedStringPlanTest : public ::testing::Test {
 protected:
    static constexpr size_t kRegionBytes = size_t{5} << 30;

    void
    SetUp() override {
        region_ = ::mmap(nullptr,
                         kRegionBytes,
                         PROT_READ,
                         MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                         -1,
                         0);
        ASSERT_NE(region_, MAP_FAILED);
    }

    void
    TearDown() override {
        if (region_ != MAP_FAILED) {
            ::munmap(region_, kRegionBytes);
        }
    }

    SortedStringPackedPlan
    Plan(std::vector<size_t> value_sizes, std::vector<size_t> posting_sizes) {
        const SizedStringLayout layout(static_cast<const uint8_t*>(region_),
                                       std::move(value_sizes),
                                       std::move(posting_sizes));
        return PlanSortedStringPayload(layout);
    }

    void* region_{MAP_FAILED};
};

TEST_F(SortedStringPlanTest, VersionOneWhenNoOffsetWraps) {
    constexpr size_t kMaxValue = std::numeric_limits<uint32_t>::max() - 4;
    // The second value starts at 2^32 - 1, the largest unwrapped offset.
    const auto plan = Plan({kMaxValue, 1}, {1, 1});
    EXPECT_EQ(plan.version, sort_format::kStringVersion);
    EXPECT_EQ(plan.bytes, 4 + 8 + (4 + kMaxValue) + (4 + 1) + 8 + 2 * 8 + 8);
}

TEST_F(SortedStringPlanTest, VersionTwoWhenStringOffsetWraps) {
    constexpr size_t kMaxValue = std::numeric_limits<uint32_t>::max() - 4;
    // The third value starts at 2^32 + 3.
    const auto plan = Plan({kMaxValue, 0, 1}, {1, 1, 1});
    EXPECT_EQ(plan.version, sort_format::kStringWrappedVersion);
    EXPECT_EQ(plan.bytes,
              4 + 12 + (4 + kMaxValue) + 4 + (4 + 1) + 12 + 3 * 8 + 8);
}

TEST_F(SortedStringPlanTest, VersionTwoWhenPostingOffsetWraps) {
    constexpr size_t kMaxRows = (std::numeric_limits<uint32_t>::max() - 4) / 4;
    const auto plan = Plan({1, 1}, {kMaxRows, 1});
    // 4 + 4 * kMaxRows is 2^32 - 4, so the second posting starts below 2^32.
    EXPECT_EQ(plan.version, sort_format::kStringVersion);
    const auto wrapped = Plan({1, 1, 1}, {kMaxRows, 1, 1});
    EXPECT_EQ(wrapped.version, sort_format::kStringWrappedVersion);
}

TEST_F(SortedStringPlanTest, OversizedValueIsUnsupported) {
    constexpr size_t kTooLong = std::numeric_limits<uint32_t>::max() - 3;
    ExpectSegcoreError(ErrorCode::Unsupported,
                       [&] { static_cast<void>(Plan({kTooLong}, {1})); });
}

TEST_F(SortedStringPlanTest, OversizedPostingIsUnsupported) {
    constexpr size_t kTooMany = (size_t{1} << 30) - 1;
    ExpectSegcoreError(ErrorCode::Unsupported,
                       [&] { static_cast<void>(Plan({1}, {kTooMany})); });
}

TEST(SortedIndexArtifactTest, NestedElementNullableNumericAndStringAllNull) {
    auto check_case = []<typename T>(const char* backend_name,
                                     T v0,
                                     T empty,
                                     T v2,
                                     bool all_null,
                                     bool enable_mmap) {
        SCOPED_TRACE(::testing::Message()
                     << backend_name << " all_null=" << all_null
                     << " mmap=" << enable_mmap);
        const auto& backend = ScalarReaderBackends().Get<T>(backend_name);
        auto build_params = backend.BuildParams();
        build_params["nullable"] = true;
        build_params[ELEMENT_NULLABLE] = true;

        using Val = ScalarTestValue<T>;
        ScalarTestData<T> data =
            all_null ? ScalarTestData<T>({Val(empty), Val(empty), Val(empty)})
                     : ScalarTestData<T>({Val(v0), Val(empty), Val(v2)});
        data.domain = Domain::Element;
        data.validity_present = true;
        if (all_null) {
            data.validity.reset();
        } else {
            data.validity.reset(1);
        }

        const ScalarTestInput<T> input(data);
        auto builder = BuilderRegistry<ScalarBuildInput<T>>::Instance().Create(
            families::kSort, build_params);
        ASSERT_NE(builder, nullptr);
        const auto persisted =
            SerializeV3(*std::move(*builder).Build(input.View()));
        EXPECT_EQ(persisted.metadata.at("is_nested"), true);

        auto stream = std::make_shared<storage::RemoteInputStream>(
            std::make_shared<arrow::io::BufferReader>(
                MakePackedArtifactBuffer(persisted)));
        auto source = storage::IndexEntryReader::Open(stream, stream->Size());
        storage::LoadOptions options;
        options.enable_mmap = enable_mmap;
        options.mmap_dir_path = "/tmp";
        options.params = backend.LoadParams({.row_count = 3});
        options.params[ELEMENT_NULLABLE] = true;

        auto reader = LoaderRegistry::Instance()
                          .Lookup(families::kSort)
                          .Load({OpenedIndexSource{PackedIndexSource{
                                     std::shared_ptr<storage::IndexEntryReader>(
                                         std::move(source))}},
                                 options,
                                 TestIndexCacheConfig()})
                          ->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
        const auto* pred =
            dynamic_cast<const IScalarPredicateReader<T>*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        ASSERT_NE(pred, nullptr);

        const auto is_null = nulls->IsNull();
        const auto eq = pred->In(1, &v0);
        const auto neq = pred->NotIn(1, &v0);
        ASSERT_EQ(is_null.size(), 3);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_EQ(is_null[i], all_null || i == 1) << i;
            EXPECT_EQ(eq[i], !all_null && i == 0) << i;
            EXPECT_EQ(neq[i], !all_null && i == 2) << i;
        }
        if constexpr (std::is_same_v<T, int64_t>) {
            const auto gt = pred->Range(15, CompareOp::GreaterThan);
            for (size_t i = 0; i < 3; ++i) {
                EXPECT_EQ(gt[i], !all_null && i == 2) << i;
            }
        }
    };

    for (const bool all_null : {false, true}) {
        for (const bool mmap : {false, true}) {
            check_case.template operator()<int64_t>(
                "SortedInt64Nested", 10, 0, 20, all_null, mmap);
            check_case.template operator()<std::string_view>(
                "SortedVarcharNested", "aa", "", "bb", all_null, mmap);
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
