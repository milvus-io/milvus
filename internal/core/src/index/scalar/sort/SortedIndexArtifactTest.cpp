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
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <initializer_list>
#include <limits>
#include <map>
#include <numeric>
#include <optional>
#include <random>
#include <string_view>
#include <utility>
#include <vector>

#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IPkLookupReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/Meta.h"
#include "cachinglayer/Manager.h"
#include "index/scalar/sort/BlockedSortedIndex.h"
#include "index/scalar/sort/SortedBlockTranslator.h"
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
#include "folly/futures/SharedPromise.h"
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

template <typename T>
TestArtifactData
BuildRows(const ScalarTestData<T>& data, int version, const Config& params) {
    const ScalarTestInput<T> input(data);
    auto config = params;
    config[SCALAR_INDEX_ENGINE_VERSION] = version;
    auto builder = BuilderRegistry<ScalarBuildInput<T>>::Instance().Create(
        families::kSort, config);
    return SerializeV3(*std::move(*builder).Build(input.View()));
}

class CountingSortedStream final : public storage::RemoteInputStream {
 public:
    using RemoteInputStream::RemoteInputStream;
    std::atomic<size_t> calls{0};
    std::atomic<size_t> bytes{0};
    // Optional gate for the first pair of payload reads after open.
    std::optional<folly::SharedPromise<folly::Unit>> pending;

    size_t
    ReadAt(void* dest, size_t off, size_t n) override {
        ++calls;
        bytes += n;
        return RemoteInputStream::ReadAt(dest, off, n);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* dest, size_t off, size_t n) override {
        bytes += n;
        const auto call = ++calls;
        if (pending && call == 1) {
            const auto first_bytes = RemoteInputStream::ReadAt(dest, off, n);
            return pending->getSemiFuture()
                .within(std::chrono::seconds(5))
                .deferValue([first_bytes](folly::Unit) { return first_bytes; });
        }
        if (pending && call == 2) {
            pending->setValue(folly::unit);
        }
        return RemoteInputStream::ReadAtAsync(dest, off, n);
    }
};

IndexPtr
OpenSortedStream(std::shared_ptr<storage::RemoteInputStream> input,
                 Config params,
                 bool async,
                 bool mmap,
                 bool warmup = false) {
    PackedIndexSource source;
    if (async) {
        const auto high = proto::common::LoadPriority::HIGH;
        source.reader = std::shared_ptr<storage::AsyncIndexEntryReader>(
            folly::coro::blockingWait(folly::coro::co_withExecutor(
                storage::ResolveLoadExecutor({}, high),
                storage::AsyncIndexEntryReader::Open(input, 0, high))));
    } else {
        source.reader = std::shared_ptr<storage::IndexEntryReader>(
            storage::IndexEntryReader::Open(input, input->Size()));
    }
    storage::LoadOptions options;
    options.params = AnnotateJsonProjectionCompleteness(
        std::move(params), source.Directory(), source.Metadata());
    options.enable_mmap = mmap;
    options.mmap_dir_path = std::filesystem::temp_directory_path().string();
    auto cache = TestIndexCacheConfig();
    cache.meta.cache_warmup_policy =
        warmup ? CacheWarmupPolicy::CacheWarmupPolicy_Sync
               : CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    cache.meta.storage_type = mmap ? cachinglayer::StorageType::DISK
                                   : cachinglayer::StorageType::MEMORY;
    cache.meta.support_eviction = true;
    return LoaderRegistry::Instance()
        .Lookup(families::kSort)
        .Load({OpenedIndexSource{std::move(source)}, options, cache});
}

IndexPtr
OpenSortedRows(std::shared_ptr<arrow::Buffer> buffer,
               Config params,
               bool async = false,
               bool mmap = false) {
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(buffer));
    return OpenSortedStream(input, std::move(params), async, mmap);
}

TEST(SortedIndexArtifactTest, BlockedEstimatesConcurrentBatches) {
    using Translator = SortedBlockTranslator<int64_t>;
    auto cache = TestIndexCacheConfig();
    cache.meta.loading_overhead_config.emplace();
    // Five full batches. The last one is alone in the second async wave.
    std::vector<Translator::Size> sizes(
        5, {sort_format::kReadBatchBytes, {11, 20}, 100});
    sizes.front().staging = 13;
    for (bool async : {false, true}) {
        Translator translator(cache, sizes, async, {});
        const auto usage = translator.estimated_loading_usage({4, 1, 3, 2, 0});
        EXPECT_EQ(usage.resident, (cachinglayer::ResourceUsage{55, 100}));
        EXPECT_EQ(usage.private_overhead,
                  (cachinglayer::ResourceUsage{13, async ? 80 : 20}));
        EXPECT_EQ(usage.shared_overhead,
                  (cachinglayer::ResourceUsage{async ? 400 : 100, 0}));
    }
}

TEST(SortedIndexArtifactTest, BlockedSingleSlotCoversCoalescedReads) {
    using Translator = SortedBlockTranslator<int64_t>;
    auto cache = TestIndexCacheConfig();
    auto& overhead = cache.meta.loading_overhead_config.emplace();
    overhead.memory.emplace().max_runtime_unit = 65536;
    auto bound = [&](const std::vector<Translator::Size>& blocks, bool async) {
        Translator translator(cache, blocks, async, {});
        return *translator.meta()
                    ->loading_overhead_config->memory->max_runtime_unit;
    };

    constexpr int64_t bytes =
        4096 * (sizeof(IndexStructure<int64_t>) + sizeof(int32_t)) + 512;
    for (bool async : {false, true}) {
        std::vector<Translator::Size> blocks(64, {bytes, {bytes, 0}, bytes});
        EXPECT_EQ(bound(blocks, async), 64 * bytes);
        for (auto& block : blocks) {
            block.resident.file_bytes = bytes - 512;
            block.largest_file = 65536;
        }
        EXPECT_EQ(bound(blocks, async), 64 * bytes + 65536);
        blocks.push_back(blocks.back());
        EXPECT_EQ(bound(blocks, async), 64 * bytes + 65536);
        blocks.pop_back();
        blocks.front().encrypted = true;
        EXPECT_EQ(bound(blocks, async), 63 * bytes + 65536);
        for (auto& block : blocks) {
            block.encrypted = true;
        }
        EXPECT_EQ(bound(blocks, async), 65536);
        // Missing the first cell can produce a larger batch than warmup.
        constexpr int64_t mib = 1 << 20;
        EXPECT_EQ(bound({{2 * mib, {}}, {5 * mib, {}}, {3 * mib, {}}}, async),
                  8 * mib);
        EXPECT_EQ(bound({{9 * mib, {}}}, async), 9 * mib);
        EXPECT_EQ(bound({{17 * mib, {}}}, async), 65536);
    }
}

TEST(SortedIndexArtifactTest, GatherReadsEachDomainOnceInInputOrder) {
    ScalarTestData<int64_t> data({11, 22, 33});
    data.validity.reset(1);
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = 3});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, true, false)->CreateReader(nullptr);
    auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
    stream->calls = 0;
    EXPECT_TRUE(lookup.HasValueLookup());
    lookup.Gather(nullptr, 0, {});
    EXPECT_EQ(stream->calls.load(), 0);
    const int64_t offsets[] = {2, 1, 2, 0};
    int64_t next = 0;
    lookup.Gather(offsets, 4, [&](int64_t i, const int64_t* value, bool valid) {
        EXPECT_EQ(i, next++);
        ASSERT_EQ(valid, i != 1);
        if (valid) {
            EXPECT_EQ(*value, data.values[offsets[i]]);
        }
    });
    EXPECT_EQ(next, 4);
    EXPECT_EQ(stream->calls.load(), 2);
}

TEST(SortedIndexArtifactTest, BlockedDefaultBudgetAndVariableCoordinates) {
    constexpr size_t rows = 600000;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    std::vector<int64_t> values(rows);
    std::iota(values.rbegin(), values.rend(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    data.batch_sizes = {120003, 479997};
    auto artifact = BuildRows(data, 7, params);
    auto& blocks = artifact.metadata.at("sort_blocks");
    ASSERT_EQ(blocks.size(), 2);
    EXPECT_EQ(blocks[0]["index_length"], 524288);
    EXPECT_EQ(blocks[1]["start_ordinal"], 524288);
    size_t bytes = 0;
    for (const auto& [name, payload] : artifact.entries) {
        if (name.starts_with("sort_0_"))
            bytes += payload.size();
    }
    EXPECT_EQ(bytes, 8ULL << 20);
    EXPECT_EQ(artifact.metadata.at("sort_forward_blocks").size(), 1);
    EXPECT_EQ(blocks[0]["bounds"], nlohmann::json::array({0, 524287}));
    EXPECT_EQ(blocks[1]["bounds"], nlohmann::json::array({524288, 599999}));
    size_t next = 0;
    for (size_t id = 0; id < blocks.size(); ++id) {
        const auto& bytes = artifact.entries.at(
            sort_format::BlockEntry(id, sort_format::kIndexData));
        for (size_t i = 0; i < bytes.size();
             i += sizeof(IndexStructure<int64_t>)) {
            IndexStructure<int64_t> pair;
            std::memcpy(&pair, bytes.data() + i, sizeof(pair));
            ASSERT_EQ(pair.a_, next);
            ASSERT_EQ(pair.idx_, rows - 1 - next);
            ++next;
        }
    }
    EXPECT_EQ(next, rows);
    params["sort_block_rows"] = "1024";  // Read using persisted boundaries.
    auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                      ->CreateReader(nullptr);
    const auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
    EXPECT_EQ(lookup.Lookup(75711), 524288);
    EXPECT_EQ(lookup.Lookup(75712), 524287);
    blocks[1]["start_ordinal"] = 524289;
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(artifact), params);
    });
}

TEST(SortedIndexArtifactTest, GlobalDictionaryAndForwardBlocksAreIndependent) {
    constexpr size_t n = 3075;
    std::vector<std::string> values;
    for (size_t i = 0; i < n; ++i) {
        values.push_back(std::to_string(10000 + n - 1 - i));
    }
    ScalarTestData<std::string_view> data(std::move(values));
    data.batch_sizes = {12, 1200, n - 1212};
    data.validity.reset(13);
    auto params = ScalarReaderBackends()
                      .Get<std::string_view>("SortedVarchar")
                      .LoadParams({.row_count = n});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = 1025;
    auto artifact = BuildRows(data, 7, params);
    auto& keys = artifact.metadata.at("sort_blocks");
    ASSERT_EQ(keys.size(), 3);
    ASSERT_EQ(artifact.metadata.at("sort_forward_blocks").size(), 3);
    size_t ordinal = 0;
    for (size_t id = 0; id < keys.size(); ++id) {
        auto layout = SortedStringLayout::FromPackedHeap(artifact.entries.at(
            sort_format::BlockEntry(id, sort_format::kIndexData)));
        for (size_t i = 0; i < layout->UniqueCount(); ++i) {
            if (ordinal == n - 1 - 13) {
                ++ordinal;
            }
            ASSERT_EQ(layout->Value(i), std::to_string(10000 + ordinal));
            ASSERT_EQ(layout->Posting(i).At(0), n - 1 - ordinal);
            ++ordinal;
        }
    }
    ASSERT_EQ(ordinal, n);
    auto packed = MakePackedArtifactBuffer(artifact);
    for (bool warm : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(packed));
        auto reader = OpenSortedStream(stream, params, warm, warm, warm)
                          ->CreateReader(nullptr);
        auto& pk = dynamic_cast<IPkLookupReader<std::string_view>&>(*reader);
        auto& lookup =
            dynamic_cast<IScalarValueReader<std::string_view>&>(*reader);
        stream->calls = 0;
        EXPECT_TRUE(pk.Contain("10000"));
        TargetBitmap mask(n, false);
        EXPECT_EQ(pk.FindFirstN(3, mask.view()),
                  std::make_pair(std::vector<int64_t>{3074, 3073, 3072}, true));
        EXPECT_EQ(stream->calls.load(), warm ? 0 : 1);
        EXPECT_EQ(lookup.Lookup(3074), "10000");
        EXPECT_EQ(stream->calls.load(), warm ? 0 : 2);
        const int64_t rows[] = {0, 3074, 13, 1025, 2049, 1, 3074};
        int64_t seen = 0;
        lookup.Gather(
            rows, 7, [&](int64_t i, const std::string_view* v, bool valid) {
                ASSERT_EQ(seen++, i);
                ASSERT_EQ(valid, rows[i] != 13);
                if (valid) {
                    EXPECT_EQ(*v, data.values[rows[i]]);
                } else {
                    EXPECT_EQ(v, nullptr);
                }
            });
        ASSERT_EQ(seen, 7);
        const auto range = pk.Range("10500", true, "13073", false);
        for (size_t row = 0; row < n; ++row) {
            EXPECT_EQ(bool(range[row]),
                      row != 13 && data.values[row] >= "10500" &&
                          data.values[row] < "13073");
        }
    }
    const auto first_key = keys[1]["bounds"][0];
    keys[1]["bounds"][0] = keys[0]["bounds"][1];
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(artifact), params);
    });
    keys[1]["bounds"][0] = first_key;
    // A valid directory must be ordered even before the first key is pinned.
    std::swap(keys[0]["bounds"], keys[1]["bounds"]);
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(artifact), params);
    });
}

TEST(SortedIndexArtifactTest, NoKeysKeepsForwardValidityAndNoPostings) {
    ScalarTestData<int64_t> data({4, 5, 6});
    data.validity.reset();
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = 3});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    auto artifact = BuildRows(data, 7, params);
    ASSERT_TRUE(artifact.metadata.at("sort_blocks").empty());
    auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                      ->CreateReader(nullptr);
    const auto& pk = dynamic_cast<IPkLookupReader<int64_t>&>(*reader);
    const TargetBitmap all(3, false);
    EXPECT_FALSE(pk.Contain(4));
    EXPECT_EQ(pk.FindFirstN(1, all.view()),
              std::make_pair(std::vector<int64_t>{}, false));
    EXPECT_EQ(pk.Range(0, CompareOp::GreaterThan).count(), 0);
    auto& nulls = dynamic_cast<INullReader&>(*reader);
    EXPECT_EQ(nulls.IsNull().count(), 3);
    auto validity = nulls.SharedValidity();
    ASSERT_TRUE(validity);
    EXPECT_EQ(validity->kind, ValidityKind::AllNull);
    EXPECT_FALSE(dynamic_cast<IScalarValueReader<int64_t>&>(*reader).Lookup(1));
}

TEST(SortedIndexArtifactTest, BlockedParallelReadsDrainAndRetry) {
    constexpr size_t rows = 600000;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    data.batch_sizes = {120003, 479997};
    auto artifact = BuildRows(data, 7, params);
    // Neither read may depend on completion of the other. A serial reader
    // times out instead of hanging the suite.
    auto input = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(artifact)));
    auto parallel =
        OpenSortedStream(input, params, true, false)->CreateReader(nullptr);
    input->calls = 0;
    input->pending.emplace();
    auto& predicate = dynamic_cast<IScalarPredicateReader<int64_t>&>(*parallel);
    // Sparse keys force both key cells, even with adaptive range scans.
    const int64_t keys[] = {0, rows - 1};
    EXPECT_EQ(predicate.In(2, keys).count(), 2);
    EXPECT_EQ(input->calls.load(), 2);

    // A failed read in a multi-batch request must leave the slot retryable.
    auto packed = MakePackedArtifactBuffer(artifact);
    auto stream = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(packed));
    auto directory = storage::IndexEntryReader::Open(stream, stream->Size());
    const auto& entry = directory->Directory().At(
        sort_format::BlockEntry(1, sort_format::kIndexData));
    auto& byte =
        packed->mutable_data()[std::get<storage::PlainEntrySource>(entry.source)
                                   .remote_offset];
    auto retry =
        OpenSortedRows(packed, params, true, true)->CreateReader(nullptr);
    const auto& broad = dynamic_cast<IScalarPredicateReader<int64_t>&>(*retry);
    byte ^= 1;
    ExpectSegcoreError(DataFormatBroken, [&] { (void)broad.In(2, keys); });
    byte ^= 1;
    EXPECT_EQ(broad.In(2, keys).count(), 2);
}

TEST(SortedIndexArtifactTest, BlockedSizesCountDictionaryAndKeepOversizeRows) {
    auto params = ScalarReaderBackends()
                      .Get<std::string_view>("SortedVarchar")
                      .LoadParams({.row_count = 5});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_bytes"] = "65536";
    // The dictionary header, offsets and two postings add 36 bytes.
    const std::string repeated(65536 - 36, 'x');
    ScalarTestData<std::string_view> data(std::vector<std::string>{
        repeated, repeated, std::string(66000, 'a'), "b", "c"});
    data.batch_sizes = {1, 2, 2};
    auto artifact = BuildRows(data, 7, params);
    const auto& blocks = artifact.metadata.at("sort_blocks");
    ASSERT_EQ(blocks.size(), 3);
    EXPECT_EQ(blocks[0]["index_length"], 1);
    EXPECT_EQ(blocks[1]["index_length"], 2);
    EXPECT_EQ(blocks[2]["start_ordinal"], 3);
    EXPECT_EQ(artifact.entries.at("sort_2_index_data").size(), 65536);
    auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                      ->CreateReader(nullptr);
    const auto& lookup =
        dynamic_cast<IScalarValueReader<std::string_view>&>(*reader);
    EXPECT_EQ(lookup.Lookup(2), std::string(66000, 'a'));
    EXPECT_EQ(lookup.Lookup(4), "c");
}

TEST(SortedIndexArtifactTest, BlockedArrayPostingsShareGlobalRowCoordinates) {
    const std::vector<int64_t> values(4097, 2);
    const auto row =
        OwnedArrayValue::FromFixed<int64_t>(DataType::INT64, values);
    const auto empty = OwnedArrayValue::FromFixed<int64_t>(DataType::INT64, {});
    ScalarTestData<ArrayView> data({empty, row, row, empty});
    data.validity.reset(2);
    data.batch_sizes = {1, 0, 3};
    auto params = ScalarReaderBackends()
                      .Get<ArrayView>("SortedInt64Array")
                      .LoadParams({.row_count = 4});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_bytes"] = "65536";
    const auto artifact = BuildRows(data, 7, params);
    const auto& blocks = artifact.metadata.at("sort_blocks");
    ASSERT_EQ(blocks.size(), 2);
    EXPECT_EQ(blocks[0]["index_length"], 4096);
    EXPECT_EQ(blocks[1]["index_length"], 1);
    ASSERT_EQ(artifact.metadata.at("sort_forward_blocks").size(), 1);
    auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                      ->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    auto& nulls = dynamic_cast<INullReader&>(*reader);
    EXPECT_FALSE(
        dynamic_cast<IScalarValueReader<int64_t>&>(*reader).HasValueLookup());
    const auto hits = pred.Range(2, CompareOp::Equal);
    EXPECT_EQ(hits.count(), 1);
    EXPECT_TRUE(hits[1]);
    EXPECT_EQ(nulls.IsNotNull().count(), 3);
    EXPECT_TRUE(nulls.IsNull()[2]);
}

TEST(SortedIndexArtifactTest, ArrayNaNsDoNotMatchOrInvalidateRows) {
    const auto nan = std::numeric_limits<double>::quiet_NaN();
    const auto empty = OwnedArrayValue::FromFixed<double>(DataType::DOUBLE, {});
    std::vector<OwnedArrayValue> rows(1025, empty);
    rows[0] = OwnedArrayValue::FromFixed<double>(DataType::DOUBLE,
                                                 std::vector<double>{1});
    rows[1024] = OwnedArrayValue::FromFixed<double>(DataType::DOUBLE,
                                                    std::vector<double>{nan});
    ScalarTestData<ArrayView> data(std::move(rows));
    auto params = ScalarReaderBackends()
                      .Get<ArrayView>("SortedDoubleArray")
                      .LoadParams({.row_count = 1025});
    for (int version : {5, 6, 7}) {
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        for (int block : {1024, 1025}) {
            params["sort_block_rows"] = std::to_string(block);
            const auto artifact = BuildRows(data, version, params);
            for (bool mmap : {false, true}) {
                auto reader =
                    OpenSortedRows(
                        MakePackedArtifactBuffer(artifact), params, false, mmap)
                        ->CreateReader(nullptr);
                auto& pred =
                    dynamic_cast<IScalarPredicateReader<double>&>(*reader);
                auto& nulls = dynamic_cast<INullReader&>(*reader);
                const double zero = 0;
                EXPECT_EQ(pred.In(1, &zero).count(), 0);
                EXPECT_EQ(pred.NotIn(1, &zero).count(), 1025);
                EXPECT_EQ(pred.Range(zero, CompareOp::GreaterThan).count(), 1);
                EXPECT_EQ(nulls.IsNull().count(), 0);
                EXPECT_TRUE(nulls.IsNotNull()[1024]);
            }
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedArraySizeCountsOnlyComparableElements) {
    const auto nan = std::numeric_limits<float>::quiet_NaN();
    const auto inf = std::numeric_limits<float>::infinity();
    std::vector<float> values(8192, nan);
    values.insert(values.end(), {2, inf, -inf});
    const auto row = OwnedArrayValue::FromFixed<float>(DataType::FLOAT, values);
    ScalarTestData<ArrayView> data({row, row, row});
    data.validity.reset(1);
    auto params = ScalarReaderBackends()
                      .Get<ArrayView>("SortedFloatArray")
                      .LoadParams({.row_count = 3});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_bytes"] = "65536";
    const auto artifact = BuildRows(data, 7, params);
    EXPECT_EQ(artifact.metadata.at("sort_blocks").size(), 1);
    auto reader =
        OpenSortedRows(MakePackedArtifactBuffer(artifact), params, true)
            ->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<float>&>(*reader);
    for (float key : {-inf, 2.0f, inf}) {
        EXPECT_EQ(pred.In(1, &key).count(), 2);
        EXPECT_EQ(pred.NotIn(1, &key).count(), 0);
    }
    EXPECT_TRUE(dynamic_cast<INullReader&>(*reader).IsNull()[1]);
}

TEST(SortedIndexArtifactTest, BlockedRejectsInvalidBuildConfig) {
    ScalarTestData<int64_t> data({1, 2, 3});
    for (const Config& bad : std::vector<Config>{
             {{"sort_block_strategy", "unknown"}},
             {{"sort_block_rows", 0}},
             {{"sort_block_rows", 1023}},
             {{"sort_block_bytes", "65535"}},
             {{"sort_block_rows", "2x"}},
             {{"sort_block_bytes", -1}},
             {{"sort_block_bytes", "2147483648"}},
             {{"sort_block_rows", "1024"}, {"sort_block_bytes", "65536"}},
             {{"sort_block_strategy", "rows"},
              {"sort_block_bytes", "65536"}}}) {
        ExpectSegcoreError(InvalidParameter, [&] { BuildRows(data, 7, bad); });
    }
}

TEST(SortedIndexArtifactTest, BlockedReadCombinesOnlyAdjacentMisses) {
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = 4096});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_strategy"] = "rows";
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(4096);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    auto artifact = BuildRows(data, 7, params);
    ASSERT_EQ(artifact.metadata.at("sort_blocks").size(), 4);
    auto packed = MakePackedArtifactBuffer(artifact);
    constexpr size_t block_bytes = 1024 * 20 + 128;
    for (bool async : {false, true}) {
        for (bool mmap : {false, true}) {
            for (bool warmup : {false, true}) {
                SCOPED_TRACE(::testing::Message() << async << mmap << warmup);
                auto input = std::make_shared<CountingSortedStream>(
                    std::make_shared<arrow::io::BufferReader>(packed));
                auto index =
                    OpenSortedStream(input, params, async, mmap, warmup);
                auto reader = index->CreateReader(nullptr);
                auto& lookup =
                    dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
                auto& predicate =
                    dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
                input->calls = 0;
                input->bytes = 0;
                EXPECT_EQ(lookup.Lookup(1025), 1025);
                EXPECT_EQ(input->calls.load(), warmup ? 0 : 2);
                EXPECT_EQ(input->bytes.load(), warmup ? 0 : block_bytes);
                input->calls = 0;
                input->bytes = 0;
                const int64_t keys[] = {0, 1024, 2048, 4095};
                EXPECT_EQ(predicate.In(4, keys).count(), 4);
                EXPECT_EQ(input->calls.load(), warmup ? 0 : 2);
                EXPECT_EQ(
                    input->bytes.load(),
                    warmup ? 0 : 3 * 1024 * sizeof(IndexStructure<int64_t>));
                // Membership warmed all key cells, but no other forward cell.
                EXPECT_EQ(lookup.Lookup(3073), 3073);
                EXPECT_EQ(input->calls.load(), warmup ? 0 : 3);
            }
            auto input = std::make_shared<CountingSortedStream>(
                std::make_shared<arrow::io::BufferReader>(packed));
            auto reader = OpenSortedStream(input, params, async, mmap)
                              ->CreateReader(nullptr);
            auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
            input->calls = 0;
            const int64_t rows[] = {3072, 1, 1025, 2049, 1025};
            lookup.Gather(
                rows, 5, [&](int64_t i, const int64_t* v, bool valid) {
                    ASSERT_TRUE(valid);
                    EXPECT_EQ(*v, rows[i]);
                });
            EXPECT_EQ(input->calls.load(), 2);
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedWideRangeLoadsForwardOnDemand) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows);
    std::iota(values.rbegin(), values.rend(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    auto buffer = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    for (bool async : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(buffer));
        auto reader = OpenSortedStream(stream, params, async, false)
                          ->CreateReader(nullptr);
        auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
        auto& nulls = dynamic_cast<INullReader&>(*reader);
        stream->bytes = 0;
        auto validity = nulls.SharedValidity();
        ASSERT_TRUE(validity);
        EXPECT_EQ(validity->kind, ValidityKind::AllValid);
        EXPECT_EQ(pred.Range(0, true, rows - 1, true).count(), rows);
        EXPECT_EQ(stream->bytes.load(), 0);
        EXPECT_EQ(pred.Range(42, CompareOp::Equal).count(), 1);
        EXPECT_EQ(stream->bytes.load(), 1024 * sizeof(IndexStructure<int64_t>));
        // A near-total range can clear the excluded rows in the one
        // resident key cell, leaving both other keys and the map cold.
        stream->bytes = 0;
        auto near = pred.Range(10, CompareOp::GreaterEqual);
        EXPECT_EQ(near.count(), rows - 10);
        EXPECT_TRUE(near[rows - 11]);
        EXPECT_FALSE(near[rows - 10]);
        EXPECT_EQ(stream->bytes.load(), 0);
        // Both bounds coincide with cuts. No key cell is needed to scan.
        stream->bytes = 0;
        stream->calls = 0;
        auto wide = pred.Range(1024, true, 3072, false);
        EXPECT_EQ(stream->calls.load(), 1);
        EXPECT_EQ(stream->bytes.load(), rows * sizeof(int32_t) + rows / 8);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(bool(wide[row]), row >= 1024 && row < 3072);
        }
        stream->bytes = 0;
        EXPECT_TRUE(wide == pred.Range(1024, true, 3072, false));
        EXPECT_EQ(stream->bytes.load(), 0);
    }
}

TEST(SortedIndexArtifactTest,
     BlockedForwardScanPropagatesCorruptionAndRetries) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    auto artifact = BuildRows(data, 7, params);
    const auto first_forward = artifact.metadata.at("sort_blocks").size();
    auto packed = MakePackedArtifactBuffer(artifact);
    auto stream = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(packed));
    auto directory = storage::IndexEntryReader::Open(stream, stream->Size());
    const auto& offsets = directory->Directory().At(
        sort_format::BlockEntry(first_forward, sort_format::kIdxToOffsets));
    auto& byte =
        packed->mutable_data()
            [std::get<storage::PlainEntrySource>(offsets.source).remote_offset];
    for (bool async : {false, true}) {
        auto reader =
            OpenSortedRows(packed, params, async)->CreateReader(nullptr);
        auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
        byte ^= 1;
        EXPECT_EQ(pred.Range(42, CompareOp::Equal).count(), 1);
        ExpectSegcoreError(DataFormatBroken,
                           [&] { (void)pred.Range(1024, true, 3072, false); });
        byte ^= 1;
        EXPECT_EQ(pred.Range(1024, true, 3072, false).count(), 2048);
    }
}

TEST(SortedIndexArtifactTest, BlockedMembershipScansMergedGlobalIntervals) {
    constexpr size_t rows = 8197;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    // Subsequent bitmap slices start at non-word-aligned offsets.
    params["sort_block_rows"] = "1025";
    std::vector<int64_t> values(rows);
    for (size_t i = 0; i < rows; ++i) {
        values[i] = i % 6;
    }
    ScalarTestData<int64_t> data(std::move(values));
    for (size_t i = 0; i < rows; i += 13) {
        data.validity.reset(i);
    }
    auto reader =
        OpenSortedRows(MakePackedArtifactBuffer(BuildRows(data, 7, params)),
                       params)
            ->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    EXPECT_FALSE(dynamic_cast<INullReader&>(*reader).SharedValidity());
    const int64_t keys[] = {5, 2, 1, 2, 4, -1, 7};
    auto hits = pred.In(std::size(keys), keys);
    auto misses = pred.NotIn(std::size(keys), keys);
    for (size_t i = 0; i < rows; ++i) {
        EXPECT_EQ(bool(hits[i]), i % 13 != 0 && i % 3 != 0);
        EXPECT_EQ(bool(misses[i]), i % 13 != 0 && i % 3 == 0);
    }
}

TEST(SortedIndexArtifactTest, StringPostingFillChecksInteriorRows) {
    SortedStringPostingList rows(129);
    std::iota(rows.begin(), rows.end(), 3);
    auto repeated = rows;
    // Same endpoints and length as a consecutive posting, with a hole.
    repeated[64] = repeated[63];
    auto layout =
        SortedStringLayout::FromHeap({"a", "b"}, {rows, repeated}, 137);
    sorted_reader_detail::SortedStorageView<std::string_view> values(
        {.layout = layout});
    for (bool set : {false, true}) {
        for (size_t key : {0, 1}) {
            TargetBitmap bits(137, !set);
            values.MarkRange(bits, key, key + 1, set);
            for (size_t i = 0; i < bits.size(); ++i) {
                const bool hit = i >= 3 && i < 132 && !(key == 1 && i == 67);
                EXPECT_EQ(bool(bits[i]), hit ? set : !set);
            }
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedStringScanUsesPostingRows) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<std::string_view>("SortedVarchar")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    std::vector<std::string> values(rows, "b");
    values.front() = "a";
    values.back() = "c";
    ScalarTestData<std::string_view> data(std::move(values));
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    auto& pred =
        dynamic_cast<IScalarPredicateReader<std::string_view>&>(*reader);
    EXPECT_EQ(pred.Range("a", CompareOp::Equal).count(), 1);
    stream->bytes = 0;
    auto hits = pred.Range("b", true, "c", false);
    EXPECT_EQ(hits.count(), rows - 2);
    EXPECT_FALSE(hits[0]);
    EXPECT_FALSE(hits[rows - 1]);
    EXPECT_EQ(stream->bytes.load(), rows * sizeof(int32_t) + rows / 8);
    const std::string_view keys[] = {"b", "b", "missing"};
    EXPECT_TRUE(hits == pred.In(std::size(keys), keys));
}

TEST(SortedIndexArtifactTest, BlockedDenseRangeSkipsScatteredForwardMisses) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    for (bool async : {false, true}) {
        for (bool scattered : {false, true}) {
            auto stream = std::make_shared<CountingSortedStream>(
                std::make_shared<arrow::io::BufferReader>(packed));
            auto reader = OpenSortedStream(stream, params, async, false)
                              ->CreateReader(nullptr);
            auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
            auto& pred =
                dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
            // Key 0 is hot. Missing forward cells are either 1 and 3 or 2 and 3.
            EXPECT_EQ(lookup.Lookup(0), 0);
            const auto other = scattered ? 2048 : 1024;
            EXPECT_EQ(lookup.Lookup(other), other);
            stream->calls = 0;
            stream->bytes = 0;
            EXPECT_EQ(pred.Range(1024, CompareOp::LessThan).count(), 1024);
            EXPECT_EQ(stream->calls.load(), scattered ? 0 : 1);
            EXPECT_EQ(stream->bytes.load(), scattered ? 0 : 2 * (4096 + 128));
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedNullableCoverageUsesCheaperKeyBlock) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    for (size_t i = 0; i < rows; ++i) {
        if (i % 32) {
            data.validity.reset(i);
        }
    }
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    for (bool async : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(packed));
        auto reader = OpenSortedStream(stream, params, async, false)
                          ->CreateReader(nullptr);
        auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
        stream->calls = 0;
        stream->bytes = 0;
        auto full = pred.Range(0, CompareOp::GreaterEqual);
        auto near = pred.Range(1, CompareOp::GreaterEqual);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(bool(full[i]), i % 32 == 0);
            EXPECT_EQ(bool(near[i]), i != 0 && i % 32 == 0);
        }
        EXPECT_EQ(stream->calls.load(), 1);
        EXPECT_EQ(stream->bytes.load(),
                  rows / 32 * sizeof(IndexStructure<int64_t>));
    }
}

TEST(SortedIndexArtifactTest, FullRangeBatchesColdMixedValidity) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    ScalarTestData<int64_t> data(std::vector<int64_t>(rows, 42));
    for (size_t i = 0; i < rows; i += 1024) {
        data.validity.reset(i);
    }
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    stream->calls = 0;
    stream->bytes = 0;
    auto hits = pred.Range(42, CompareOp::Equal);
    EXPECT_TRUE(hits == data.validity);
    EXPECT_EQ(stream->calls.load(), 1);
    EXPECT_EQ(stream->bytes.load(), rows * sizeof(int32_t) + rows / 8);
}

TEST(SortedIndexArtifactTest, SingleNumericInSpansDuplicateBlocks) {
    constexpr size_t rows = 32768;
    constexpr size_t repeated = rows * 3 / 4;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows, 5);
    std::fill_n(values.begin(), repeated, 2);
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(MakePackedArtifactBuffer(
            BuildRows(ScalarTestData<int64_t>(std::move(values)), 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    stream->bytes = 0;
    const int64_t keys[] = {2, 2};
    for (size_t n : {1, 2}) {
        auto hits = pred.In(n, keys);
        EXPECT_EQ(hits.count(), repeated);
        EXPECT_TRUE(hits[repeated - 1]);
        EXPECT_FALSE(hits[repeated]);
        EXPECT_EQ(stream->bytes.load(), rows * sizeof(int32_t) + rows / 8);
    }
}

TEST(SortedIndexArtifactTest, BlockedMembershipCombinesSparseAndDenseRuns) {
    constexpr size_t rows = 8192;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1025";
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    for (size_t i = 0; i < rows; i += 17) {
        data.validity.reset(i);
    }
    auto reader =
        OpenSortedRows(MakePackedArtifactBuffer(BuildRows(data, 7, params)),
                       params)
            ->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    // One dense run crosses a cut after a short prefix. The remaining
    // isolated terms exceed the scan limit, including within a single cell.
    std::vector<int64_t> keys;
    for (int64_t i = 1000; i < 4000; ++i) {
        keys.push_back(i);
    }
    for (int64_t i = 5000; i < 8000; i += 3) {
        keys.push_back(i);
    }
    auto hits = pred.In(keys.size(), keys.data());
    auto misses = pred.NotIn(keys.size(), keys.data());
    for (size_t i = 0; i < rows; ++i) {
        const bool selected = (i >= 1000 && i < 4000) ||
                              (i >= 5000 && i < 8000 && (i - 5000) % 3 == 0);
        EXPECT_EQ(bool(hits[i]), i % 17 != 0 && selected);
        EXPECT_EQ(bool(misses[i]), i % 17 != 0 && !selected);
    }
}

TEST(SortedIndexArtifactTest, BlockedBoolMembershipHandlesDuplicatesAndNulls) {
    ScalarTestData<bool> data({false, true, true, false});
    data.validity.reset(2);
    auto params = ScalarReaderBackends()
                      .Get<bool>("SortedBool")
                      .LoadParams({.row_count = 4});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    auto reader =
        OpenSortedRows(MakePackedArtifactBuffer(BuildRows(data, 7, params)),
                       params)
            ->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<bool>&>(*reader);
    bool keys[1024]{};
    EXPECT_EQ(pred.In(std::size(keys), keys).count(), 2);
    EXPECT_EQ(pred.NotIn(std::size(keys), keys).count(), 1);
    keys[1] = true;
    auto all = pred.In(std::size(keys), keys);
    EXPECT_EQ(all.count(), 3);
    EXPECT_FALSE(all[2]);
    EXPECT_EQ(pred.NotIn(std::size(keys), keys).count(), 0);
}

TEST(SortedIndexArtifactTest,
     BlockedStringEstimateCannotSpendPostingReadsTwice) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<std::string_view>("SortedVarchar")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    // Each key block is larger than a forward block. Its four dictionary
    // entries alone are insufficient to justify a scan.
    std::vector<std::string> values;
    for (size_t i = 0; i < rows; ++i) {
        values.emplace_back(48, 'a' + i / 256);
    }
    ScalarTestData<std::string_view> data(std::move(values));
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    for (bool async : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(packed));
        auto reader = OpenSortedStream(stream, params, async, false)
                          ->CreateReader(nullptr);
        auto& lookup =
            dynamic_cast<IScalarValueReader<std::string_view>&>(*reader);
        auto& pred =
            dynamic_cast<IScalarPredicateReader<std::string_view>&>(*reader);
        ASSERT_TRUE(lookup.Lookup(1024));
        ASSERT_TRUE(lookup.Lookup(3072));
        stream->calls = 0;
        EXPECT_EQ(pred.Range("m", CompareOp::LessThan).count(), 3072);
        // Only key cells 0 and 2. Counting postings cannot also pay for
        // the two disjoint misses in the forward directory.
        EXPECT_EQ(stream->calls.load(), 2);
        stream->calls = 0;
        ASSERT_TRUE(lookup.Lookup(0));
        ASSERT_TRUE(lookup.Lookup(2048));
        EXPECT_EQ(stream->calls.load(), 2);
    }
}

// One key per window, two forward blocks per window. Simulate eviction
// during a later load without changing the process-wide cache capacity.
struct WindowedStringIndex {
    using T = std::string_view;
    using Directory = SortedBlockDirectory<T>;
    using Translator = SortedBlockTranslator<T>;
    static constexpr size_t kRows = 4096;
    static constexpr size_t kBlock = 1024;
    static constexpr size_t kForwardBytes = 4224;

    std::shared_ptr<Directory> directory = std::make_shared<Directory>();
    std::vector<int32_t> positions = std::vector<int32_t>(kRows);
    SortedStringPostingList postings[4];
    std::vector<size_t> reads;
    bool evict_on_c = false;

    explicit WindowedStringIndex(bool nullable = false) {
        directory->pin_budget = kForwardBytes * 2;
        std::vector<Translator::Size> sizes;
        for (size_t i = 0; i < kRows; ++i) {
            if (nullable && i % kBlock == kBlock - 1) {
                positions[i] = -1;
                continue;
            }
            const int32_t key = i < 2048 ? 0 : std::min<size_t>(3, i - 2047);
            positions[i] = key;
            postings[key].push_back(i);
            ++directory->valid_count;
        }
        for (size_t i = 0; i < 4; ++i) {
            const std::string value(1, 'a' + i);
            directory->keys.push_back({.id = i,
                                       .start = i,
                                       .count = 1,
                                       .bytes = 2 * kForwardBytes,
                                       .bounds = std::pair{value, value}});
            sizes.push_back({2 * kForwardBytes, {2 * kForwardBytes, 0}});
        }
        for (size_t i = 0; i < 4; ++i) {
            directory->forward.push_back({.id = 4 + i,
                                          .start = i * kBlock,
                                          .count = kBlock,
                                          .bytes = kForwardBytes,
                                          .valid_count = kBlock - nullable});
            sizes.push_back({kForwardBytes, {kForwardBytes, 0}});
        }
        auto cache = TestIndexCacheConfig();
        cache.meta.support_eviction = true;
        cache.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        auto load = [this](size_t begin, size_t end, OpContext*)
            -> folly::coro::Task<std::unique_ptr<Translator::Batch>> {
            reads.push_back(begin);
            if (begin == 2 && evict_on_c) {
                for (size_t id : {0, 1, 4, 5, 6, 7}) {
                    if (directory->slot->IsCached(id)) {
                        directory->slot->ManualEvict(id);
                    }
                }
            }
            auto result = std::make_unique<Translator::Batch>();
            for (auto id = begin; id < end; ++id) {
                SortedIndexStorage<T>::OpenArgs args;
                if (id < 4) {
                    args.storage.layout = SortedStringLayout::FromHeap(
                        {std::string(1, 'a' + id)}, {postings[id]}, kRows);
                } else {
                    const auto offset = (id - 4) * kBlock;
                    auto valid = std::make_shared<TargetBitmap>(kBlock, true);
                    if (positions[offset + kBlock - 1] < 0) {
                        valid->reset(kBlock - 1);
                    }
                    args.state.valid_bitset = valid;
                    args.state.idx_to_offsets = positions.data() + offset;
                    args.state.idx_to_offsets_size = kBlock;
                }
                result->push_back(
                    std::make_unique<Directory::Cell>(std::move(args)));
            }
            co_return result;
        };
        directory->slot =
            cachinglayer::Manager::GetInstance()
                .CreateCacheSlot<Directory::Cell>(
                    std::make_unique<Translator>(
                        cache, std::move(sizes), false, std::move(load)),
                    nullptr);
    }

    BlockedSortedReader<T>
    Reader(bool warm_forward) {
        if (warm_forward) {
            for (const auto& b : directory->forward) {
                directory->Pin(b.id, nullptr);
            }
            reads.clear();
        }
        IndexMetadata meta;
        meta.count = kRows;
        meta.caps.value_lookup = true;
        return {directory, meta, nullptr};
    }
};

TEST(SortedIndexArtifactTest, SparseStringRangeMarksBeforeEviction) {
    WindowedStringIndex index;
    auto reader = index.Reader(true);
    index.evict_on_c = true;
    auto hits = reader.Range("b", true, "d", false);
    EXPECT_EQ(hits.count(), 2);
    EXPECT_TRUE(hits[2048] && hits[2049]);
    EXPECT_EQ(index.reads, (std::vector<size_t>{1, 2}));
}

TEST(SortedIndexArtifactTest, DenseStringRangeStopsOpeningKeyWindows) {
    WindowedStringIndex index;
    auto reader = index.Reader(true);
    auto hits = reader.Range("a", true, "d", false);
    EXPECT_EQ(hits.count(), 2050);
    EXPECT_EQ(index.reads, (std::vector<size_t>{0}));
}

TEST(SortedIndexArtifactTest, StringScanCreditsOnlyUnopenedWindows) {
    WindowedStringIndex index;
    // Two unopened dictionaries pay for both forward windows.
    auto reader = index.Reader(false);
    auto hits = reader.Range("a", true, "d", false);
    EXPECT_EQ(hits.count(), 2050);
    EXPECT_EQ(index.reads, (std::vector<size_t>{0, 4, 6}));
}

TEST(SortedIndexArtifactTest, StringScanDoesNotCreditRestOfPinnedWindow) {
    WindowedStringIndex index;
    // The first pin fetches a and b together. Only c remains, which
    // cannot pay for two forward windows, even with enough bytes.
    index.directory->keys[0].bytes = WindowedStringIndex::kForwardBytes;
    index.directory->keys[1].bytes = WindowedStringIndex::kForwardBytes;
    index.directory->keys[2].bytes = 4 * WindowedStringIndex::kForwardBytes;
    auto reader = index.Reader(false);
    auto hits = reader.Range("a", true, "d", false);
    EXPECT_EQ(hits.count(), 2050);
    EXPECT_EQ(index.reads, (std::vector<size_t>{0, 2}));
}

TEST(SortedIndexArtifactTest, StringRangeCanSwitchAfterSparsePrefix) {
    WindowedStringIndex index(true);
    auto reader = index.Reader(true);
    // b and c were already marked when the dense posting for d was seen.
    auto hits = reader.Range("b", CompareOp::GreaterEqual);
    for (size_t i = 0; i < hits.size(); ++i) {
        EXPECT_EQ(bool(hits[i]), i >= 2048 && i % 1024 != 1023);
    }
    EXPECT_EQ(index.reads, (std::vector<size_t>{1, 2, 3}));
}

TEST(SortedIndexArtifactTest, NegativeMembershipBatchesMixedValidity) {
    WindowedStringIndex index(true);
    auto reader = index.Reader(false);
    const std::string_view key = "a";
    auto hits = reader.NotIn(1, &key);
    EXPECT_EQ(hits.count(), 2046);
    EXPECT_TRUE(hits[2048]);
    EXPECT_TRUE(hits[2049]);
    EXPECT_FALSE(hits[3071]);
    EXPECT_EQ(index.reads, (std::vector<size_t>{0, 4, 6}));
}

TEST(SortedIndexArtifactTest, MembershipRechecksEvictedForwardWindows) {
    for (bool match : {false, true}) {
        WindowedStringIndex index;
        auto reader = index.Reader(true);
        index.evict_on_c = true;
        const std::string_view keys[] = {"a", "c"};
        auto hits = match ? reader.In(2, keys) : reader.NotIn(2, keys);
        EXPECT_EQ(hits.count(), match ? 2049 : 2047);
        EXPECT_EQ(bool(hits[0]), match);
        EXPECT_EQ(bool(hits[2048]), !match);
        EXPECT_EQ(bool(hits[2049]), match);
        EXPECT_EQ(index.reads, (std::vector<size_t>{0, 2, 0}));
    }
}

TEST(SortedIndexArtifactTest, BlockedBoolClearsRareExclusions) {
    for (size_t nulls : {0, 1024}) {
        const size_t rows = 16384 + nulls;
        auto params = ScalarReaderBackends()
                          .Get<bool>("SortedBool")
                          .LoadParams({.row_count = rows});
        params[SCALAR_INDEX_ENGINE_VERSION] = 7;
        params["sort_block_rows"] = "1024";
        for (bool rare : {false, true}) {
            std::vector<bool> values(rows, !rare);
            std::fill_n(values.begin(), 1024, rare);
            ScalarTestData<bool> data(std::move(values));
            // Uniform blocks can reconstruct validity even with an all-null tail.
            for (size_t i = rows - nulls; i < rows; ++i) {
                data.validity.reset(i);
            }
            auto stream = std::make_shared<CountingSortedStream>(
                std::make_shared<arrow::io::BufferReader>(
                    MakePackedArtifactBuffer(BuildRows(data, 7, params))));
            auto reader = OpenSortedStream(stream, params, false, false)
                              ->CreateReader(nullptr);
            auto& pred = dynamic_cast<IScalarPredicateReader<bool>&>(*reader);
            stream->bytes = 0;
            auto result = pred.NotIn(1, &rare);
            EXPECT_EQ(result.count(), rows - nulls - 1024);
            EXPECT_EQ(bool(result[rows - 1]), nulls == 0);
            EXPECT_FALSE(result[0]);
            EXPECT_TRUE(result[1024]);
            EXPECT_TRUE(result == pred.Range(rare, CompareOp::NotEqual));
            EXPECT_EQ(stream->bytes.load(),
                      1024 * sizeof(IndexStructure<bool>));
        }
    }
}

TEST(SortedIndexArtifactTest, RareBoolExclusionReadsOneMixedBlock) {
    constexpr size_t rows = 32768;
    constexpr size_t rare = 1023;
    auto params = ScalarReaderBackends()
                      .Get<bool>("SortedBool")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<bool> values(rows, false);
    std::fill_n(values.begin(), rare, true);
    ScalarTestData<bool> data(std::move(values));
    data.validity.reset(rare);
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    // Pin a middle row and key so both alternative reads span two runs.
    auto& lookup = dynamic_cast<IScalarValueReader<bool>&>(*reader);
    ASSERT_EQ(lookup.Lookup(rows / 2), false);
    auto& pred = dynamic_cast<IScalarPredicateReader<bool>&>(*reader);
    stream->bytes = 0;
    stream->calls = 0;
    const bool key = true;
    auto hits = pred.NotIn(1, &key);
    EXPECT_EQ(hits.count(), rows - rare - 1);
    EXPECT_FALSE(hits[0]);
    EXPECT_FALSE(hits[rare]);
    EXPECT_TRUE(hits[rare + 1]);
    EXPECT_EQ(stream->calls.load(), 2);
    EXPECT_EQ(
        stream->bytes.load(),
        1024 * sizeof(int32_t) + 128 + rare * sizeof(IndexStructure<bool>));
}

TEST(SortedIndexArtifactTest, BlockedMembershipChargesOnlyUnmarkedSuffix) {
    constexpr size_t rows = 16384;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows, 1);
    std::fill_n(values.begin(), 1025, 0);
    ScalarTestData<int64_t> data(std::move(values));
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    const int64_t key = 0;
    stream->bytes = 0;
    auto hits = pred.In(1, &key);
    EXPECT_EQ(hits.count(), 1025);
    EXPECT_TRUE(hits[1024]);
    hits.flip();
    EXPECT_TRUE(hits == pred.NotIn(1, &key));
    EXPECT_EQ(stream->bytes.load(), 2048 * sizeof(IndexStructure<int64_t>));
}

TEST(SortedIndexArtifactTest, BlockedScansSkipNullBlocksWithoutShiftingRows) {
    constexpr size_t rows = 3072;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    std::vector<int64_t> values(rows, 1);
    std::fill_n(values.begin(), 1024, 0);
    ScalarTestData<int64_t> data(std::move(values));
    for (size_t i = 1024; i < 2048; ++i) {
        data.validity.reset(i);
    }
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    for (bool async : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(packed));
        auto reader = OpenSortedStream(stream, params, async, false)
                          ->CreateReader(nullptr);
        auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
        auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
        ASSERT_EQ(lookup.Lookup(0), 0);
        stream->bytes = 0;
        const int64_t key = 0;
        auto hits = pred.In(1, &key);
        auto misses = pred.NotIn(1, &key);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(bool(hits[i]), i < 1024);
            EXPECT_EQ(bool(misses[i]), i >= 2048);
        }
        EXPECT_EQ(stream->bytes.load(), 1024 * sizeof(int32_t) + 128);
    }
}

TEST(SortedIndexArtifactTest, BlockedNegativeCoverageAvoidsMixedValidity) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    ScalarTestData<int64_t> data(std::vector<int64_t>(rows, 7));
    for (size_t i = 0; i < rows; ++i) {
        if (i % 32) {
            data.validity.reset(i);
        }
    }
    auto stream = std::make_shared<CountingSortedStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(BuildRows(data, 7, params))));
    auto reader =
        OpenSortedStream(stream, params, false, false)->CreateReader(nullptr);
    auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    stream->bytes = 0;
    const int64_t keys[] = {7, 7, 8};
    EXPECT_EQ(pred.NotIn(std::size(keys), keys).count(), 0);
    EXPECT_EQ(stream->bytes.load(),
              rows / 32 * sizeof(IndexStructure<int64_t>));
    EXPECT_EQ(pred.NotIn(1, keys + 2).count(), rows / 32);
}

TEST(SortedIndexArtifactTest, BlockedMembershipUsesPinnedLongStringBounds) {
    constexpr size_t rows = 4096;
    auto params = ScalarReaderBackends()
                      .Get<std::string_view>("SortedVarchar")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = "1024";
    const std::string prefix(65, 'x');
    std::vector<std::string> values;
    for (size_t i = 0; i < rows; ++i) {
        values.push_back(prefix + char('a' + i / 512));
    }
    ScalarTestData<std::string_view> data(std::move(values));
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    const std::string b = prefix + "b", c = prefix + "c", h = prefix + "h";
    const std::string_view keys[] = {"a", h, c, b, b, "z"};
    for (bool mmap : {false, true}) {
        auto stream = std::make_shared<CountingSortedStream>(
            std::make_shared<arrow::io::BufferReader>(packed));
        auto reader = OpenSortedStream(stream, params, false, mmap)
                          ->CreateReader(nullptr);
        auto& pred =
            dynamic_cast<IScalarPredicateReader<std::string_view>&>(*reader);
        auto hits = pred.In(std::size(keys), keys);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(bool(hits[i]), (i >= 512 && i < 1536) || i >= 3584);
        }
        hits.flip();
        EXPECT_TRUE(hits == pred.NotIn(std::size(keys), keys));
    }
}

TEST(SortedIndexArtifactTest, BlockedVersionIsNegotiatedAndValidatedAtOpen) {
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    auto params = backend.LoadParams({.row_count = 3});
    ScalarTestData<int64_t> data({9, 4, 2});
    auto old = BuildRows(data, 6, params);
    auto current = BuildRows(data, 7, params);
    EXPECT_FALSE(
        old.metadata.contains(std::string(sort_format::kBlockVersion)));
    ASSERT_EQ(current.metadata.at(std::string(sort_format::kBlockVersion)), 1);
    params[SCALAR_INDEX_ENGINE_VERSION] = "6";
    EXPECT_TRUE(OpenSortedRows(MakePackedArtifactBuffer(old), params));
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(current), params);
    });
    params[SCALAR_INDEX_ENGINE_VERSION] = "7";
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(old), params);
    });
    auto incompatible = current;
    incompatible.metadata[std::string(sort_format::kValueType)] =
        static_cast<int>(DataType::DOUBLE);
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(incompatible), params);
    });
    incompatible = current;
    incompatible.metadata[std::string(sort_format::kForwardBlocks)][0]
                         [std::string(sort_format::kValidCount)] = 4;
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(incompatible), params);
    });
    incompatible = current;
    incompatible.metadata["sort_blocks"][0].erase("start_ordinal");
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(incompatible), params);
    });
    incompatible = current;
    incompatible.metadata["sort_forward_blocks"][0]["start_row"] = 1;
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(incompatible), params);
    });
    incompatible.metadata.erase("sort_forward_blocks");
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(incompatible), params);
    });
    // A later global engine can keep this family's layout unchanged.
    params[SCALAR_INDEX_ENGINE_VERSION] = "8";
    auto future = BuildRows(data, 8, params);
    ASSERT_EQ(future.metadata.at("sort_block_version"), 1);
    EXPECT_TRUE(OpenSortedRows(MakePackedArtifactBuffer(future), params));
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(old), params);
    });
    future.metadata["sort_block_version"] = 2;
    ExpectSegcoreError(Unsupported, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(future), params);
    });
    params[SCALAR_INDEX_ENGINE_VERSION] = "2147483648";
    ExpectSegcoreError(Unsupported, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(current), params);
    });
    params[SCALAR_INDEX_ENGINE_VERSION] = "7x";
    ExpectSegcoreError(DataFormatBroken, [&] {
        OpenSortedRows(MakePackedArtifactBuffer(current), params);
    });
}

TEST(SortedIndexArtifactTest, BlockedPredicatesAndLookupSkipUnrelatedPayload) {
    const size_t rows = 2 * sort_format::kRowsPerBlock + 3;
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    auto params = backend.LoadParams({.row_count = rows});
    params["sort_block_strategy"] = "rows";
    params[SCALAR_INDEX_ENGINE_VERSION] = "7";
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    ScalarTestData<int64_t> data(std::move(values));
    data.validity.reset(1);
    data.batch_sizes = {
        10, sort_format::kRowsPerBlock, rows - sort_format::kRowsPerBlock - 10};
    auto persisted = BuildRows(data, 7, params);
    auto buffer = MakePackedArtifactBuffer(persisted);
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(buffer));
    auto directory = storage::IndexEntryReader::Open(input, input->Size());
    const auto& entry = directory->Directory().At(
        sort_format::BlockEntry(1, sort_format::kIndexData));
    // Change the bytes after writing the real directory and CRC. A read of
    // this block must fail even if its query result would be discarded.
    auto& corrupt =
        buffer->mutable_data()[std::get<storage::PlainEntrySource>(entry.source)
                                   .remote_offset];
    for (bool async : {false, true}) {
        for (bool mmap : {false, true}) {
            SCOPED_TRACE(::testing::Message() << async << mmap);
            corrupt ^= 1;
            auto index = OpenSortedRows(buffer, params, async, mmap);
            auto reader = index->CreateReader(nullptr);
            reader->Prefetch();
            index.reset();
            ASSERT_EQ(reader->Count(), rows);
            auto& pred =
                dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
            auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
            const int64_t last = rows - 1;
            auto& pk = dynamic_cast<IPkLookupReader<int64_t>&>(*reader);
            EXPECT_TRUE(pk.Contain(last));
            EXPECT_FALSE(pk.Contain(1));
            EXPECT_FALSE(pk.Contain(-1));
            TargetBitmap mask(rows, false);
            EXPECT_EQ(pk.FindFirstN(2, mask.view()),
                      std::make_pair(std::vector<int64_t>{0, 2}, true));
            ExpectSegcoreError(DataFormatBroken, [&] {
                (void)pk.Contain(sort_format::kRowsPerBlock + 1);
            });
            ExpectSegcoreError(DataFormatBroken,
                               [&] { (void)pk.FindFirstN(0, mask.view()); });
            EXPECT_EQ(lookup.Lookup(last), last);
            EXPECT_FALSE(lookup.Lookup(1).has_value());
            const int64_t keys[] = {last, 2, 1};
            const auto hits = pred.In(3, keys);
            EXPECT_EQ(hits.count(), 2);
            EXPECT_TRUE(hits[last]);
            EXPECT_TRUE(hits[2]);
            EXPECT_EQ(pred.NotIn(3, keys).count(), rows - 3);
            EXPECT_EQ(pred.NotIn(0, nullptr).count(), rows - 1);
            EXPECT_EQ(pred.In(0, nullptr).count(), 0);
            EXPECT_EQ(pred.Range(0, true, 4, false).count(), 3);
            EXPECT_EQ(pred.Range(last - 1, CompareOp::GreaterThan).count(), 1);
            lookup.Gather(
                keys, 3, [&](int64_t i, const int64_t* value, bool valid) {
                    EXPECT_EQ(valid, i != 2);
                    if (valid)
                        EXPECT_EQ(*value, keys[i]);
                });
            ExpectSegcoreError(DataFormatBroken, [&] {
                (void)lookup.Lookup(sort_format::kRowsPerBlock + 1);
            });
            auto batch = OpenSortedRows(buffer, params, async, mmap)
                             ->CreateReader(nullptr);
            auto& broad =
                dynamic_cast<IScalarPredicateReader<int64_t>&>(*batch);
            ExpectSegcoreError(DataFormatBroken, [&] {
                (void)broad.Range(sort_format::kRowsPerBlock + 1,
                                  CompareOp::Equal);
            });
            corrupt ^= 1;
            EXPECT_EQ(
                broad.Range(sort_format::kRowsPerBlock + 1, CompareOp::Equal)
                    .count(),
                1);
            folly::CancellationSource cancellation;
            cancellation.requestCancellation();
            OpContext cancelled(cancellation.getToken());
            auto retry_index = OpenSortedRows(buffer, params, async, mmap);
            auto cancelled_reader = retry_index->CreateReader(&cancelled);
            auto& cancelled_pk =
                dynamic_cast<IPkLookupReader<int64_t>&>(*cancelled_reader);
            ExpectSegcoreError(FollyCancel,
                               [&] { (void)cancelled_pk.Contain(0); });
            ExpectSegcoreError(FollyCancel, [&] {
                (void)cancelled_pk.FindFirstN(1, mask.view());
            });
            ExpectSegcoreError(FollyCancel, [&] {
                (void)dynamic_cast<IScalarValueReader<int64_t>&>(
                    *cancelled_reader)
                    .Lookup(0);
            });
            EXPECT_EQ(lookup.Lookup(sort_format::kRowsPerBlock + 1),
                      sort_format::kRowsPerBlock + 1);
            auto cold_lookup = [&](int64_t row) {
                auto fresh = retry_index->CreateReader(nullptr);
                return dynamic_cast<IScalarValueReader<int64_t>&>(*fresh)
                    .Lookup(row);
            };
            auto first = std::async(std::launch::async, cold_lookup, 0);
            auto third = std::async(std::launch::async, cold_lookup, last);
            EXPECT_EQ(first.get(), 0);
            EXPECT_EQ(third.get(), last);
        }
    }
}

template <typename T>
void
CheckBlockedPk(std::string_view name, const std::vector<owned_t<T>>& keys) {
    // Equal keys occur in multiple blocks and in multiple postings per block.
    constexpr size_t rows = 5 * 1025 + 9;
    std::vector<owned_t<T>> values;
    for (size_t i = 0; i < rows; ++i) {
        values.push_back(keys[(i * 7) % (keys.size() - 1)]);
    }
    ScalarTestData<T> data(std::move(values));
    for (size_t i = 1025; i < 2050; ++i) {
        data.validity.reset(i);
    }
    const auto& backend = ScalarReaderBackends().Get<T>(name);
    auto read = [&](int version, bool async, bool mmap) {
        auto params = backend.LoadParams({.row_count = rows});
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        params["sort_block_rows"] = 1025;
        return OpenSortedRows(
                   MakePackedArtifactBuffer(BuildRows(data, version, params)),
                   params,
                   async,
                   mmap)
            ->CreateReader(nullptr);
    };
    const auto old = read(6, false, false);
    const auto& before = dynamic_cast<const IPkLookupReader<T>&>(*old);
    for (bool mmap : {false, true}) {
        auto reader = read(7, mmap, mmap);
        const auto& pk = dynamic_cast<const IPkLookupReader<T>&>(*reader);
        EXPECT_NE(dynamic_cast<const IScalarValueReader<T>*>(reader.get()),
                  nullptr);
        EXPECT_FALSE(pk.Contain(keys.back()));
        for (size_t i = 0; i + 1 < keys.size(); ++i) {
            const T key = keys[i];
            EXPECT_TRUE(pk.Contain(key));
            EXPECT_TRUE(pk.In(1, &key) == before.In(1, &key));
            EXPECT_TRUE(pk.Range(key, CompareOp::GreaterEqual) ==
                        before.Range(key, CompareOp::GreaterEqual));
        }
        TargetBitmap mask(rows + 3, false);
        for (int mode = 0; mode < 3; ++mode) {
            if (mode == 1) {
                for (size_t i = 0; i < rows; ++i) {
                    if (i >= 4100 || i % 3 == 0 || data.values[i] == keys[1]) {
                        mask.set(i + 3);
                    }
                }
            } else if (mode == 2) {
                mask.set();
            }
            for (size_t size : {size_t{0}, size_t{1500}, rows}) {
                const auto view = mask.view(3, size);
                for (auto limit : {-1, 0, 1, 2, 3, 4, 5, 100}) {
                    EXPECT_EQ(pk.FindFirstN(limit, view),
                              before.FindFirstN(limit, view));
                }
            }
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedPkLookupMatchesLegacyAcrossBlocks) {
    CheckBlockedPk<int64_t>("SortedInt64",
                            {INT64_MAX, -4, 0, INT64_MIN, 12, 11});
    // Long dictionary extrema suppress bounds. Keep copies across cell pins.
    CheckBlockedPk<std::string_view>("SortedVarchar",
                                     {"",
                                      "foo",
                                      std::string(96, 'z'),
                                      "bar",
                                      std::string("a\0b", 3),
                                      "missing"});
}

TEST(SortedIndexArtifactTest, BlockedPkBoundaryUsesLatestPassingOffset) {
    std::vector<int64_t> values(2050);
    std::iota(values.begin(), values.end(), 0);
    values[1024] = 1023;
    ScalarTestData<int64_t> data(std::move(values));
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = data.values.size()});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = 1024;
    auto reader =
        OpenSortedRows(MakePackedArtifactBuffer(BuildRows(data, 7, params)),
                       params)
            ->CreateReader(nullptr);
    const auto& pk = dynamic_cast<const IPkLookupReader<int64_t>&>(*reader);
    TargetBitmap mask(data.values.size(), true);
    mask.reset(1023);
    mask.reset(1024);
    EXPECT_EQ(pk.FindFirstN(1, mask.view()),
              std::make_pair(std::vector<int64_t>{1024}, false));
    mask.reset(2048);
    mask.set(1024);
    EXPECT_EQ(pk.FindFirstN(1, mask.view()),
              std::make_pair(std::vector<int64_t>{1023}, true));
}

TEST(SortedIndexArtifactTest, BlockedPredicatesMatchLegacyOnInterleavedRows) {
    const size_t rows = 2 * sort_format::kRowsPerBlock + 17;
    std::vector<double> values(rows);
    for (size_t i = 0; i < rows; ++i) {
        values[i] = static_cast<double>((i * 7) % 31) - 15;
    }
    ScalarTestData<double> data(std::move(values));
    for (size_t i = 0; i < rows; i += 11) {
        data.validity.reset(i);
    }
    auto params = ScalarReaderBackends()
                      .Get<double>("SortedDouble")
                      .LoadParams({.row_count = rows});
    params["sort_block_strategy"] = "rows";
    auto read = [&](int version) {
        params[SCALAR_INDEX_ENGINE_VERSION] = version;
        auto packed =
            MakePackedArtifactBuffer(BuildRows(data, version, params));
        return OpenSortedRows(std::move(packed), params)->CreateReader(nullptr);
    };
    auto old = read(6);
    auto current = read(7);
    const auto& before = dynamic_cast<IScalarPredicateReader<double>&>(*old);
    const auto& after = dynamic_cast<IScalarPredicateReader<double>&>(*current);
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double keys[] = {-17, -1, 2, 2, 18, nan};
    const auto& pk = dynamic_cast<const IPkLookupReader<double>&>(*current);
    EXPECT_FALSE(pk.Contain(nan));
    EXPECT_EQ(after.Range(nan, true, 2, true).count(), 0);
    EXPECT_EQ(after.Range(-1, false, nan, false).count(), 0);
    EXPECT_TRUE(before.In(std::size(keys), keys) ==
                after.In(std::size(keys), keys));
    EXPECT_TRUE(before.NotIn(std::size(keys), keys) ==
                after.NotIn(std::size(keys), keys));
    for (auto op : {CompareOp::LessThan,
                    CompareOp::LessEqual,
                    CompareOp::Equal,
                    CompareOp::NotEqual,
                    CompareOp::GreaterThan,
                    CompareOp::GreaterEqual}) {
        for (double key : keys) {
            EXPECT_TRUE(before.Range(key, op) == after.Range(key, op));
        }
    }
    for (bool lo : {false, true}) {
        for (bool hi : {false, true}) {
            EXPECT_TRUE(before.Range(-1, lo, 2, hi) ==
                        after.Range(-1, lo, 2, hi));
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedNestedOffsetsUseElementCoordinates) {
    const size_t rows = sort_format::kRowsPerBlock + 2;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64Nested")
                      .LoadParams({.row_count = rows});
    params["sort_block_strategy"] = "rows";
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    std::vector<int64_t> values(rows, 17);
    values.back() = 99;
    ScalarTestData<int64_t> data(std::move(values));
    data.domain = Domain::Element;
    data.validity_present = false;
    auto index = OpenSortedRows(
        MakePackedArtifactBuffer(BuildRows(data, 7, params)), params);
    ASSERT_EQ(index->Metadata().domain, Domain::Element);
    auto reader = index->CreateReader(nullptr);
    auto& predicate = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    const auto hits = predicate.Range(99, CompareOp::Equal);
    EXPECT_EQ(hits.count(), 1);
    EXPECT_TRUE(hits[rows - 1]);
    EXPECT_EQ(
        dynamic_cast<IScalarValueReader<int64_t>&>(*reader).Lookup(rows - 1),
        99);
}

TEST(SortedIndexArtifactTest, BlockedNestedNullsPreserveElementCoordinates) {
    // Nulls contribute validity and reverse offsets, but no sorted pairs.
    // With 64 KiB blocks the 8192 null coordinates fit in one block.
    constexpr size_t rows = 8193;
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64Nested")
                      .LoadParams({.row_count = rows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params[ELEMENT_NULLABLE] = true;
    params["nullable"] = true;
    params["sort_block_bytes"] = "65536";
    ScalarTestData<int64_t> data(std::vector<int64_t>(rows, 42));
    data.domain = Domain::Element;
    data.validity.reset();
    data.validity.set(rows - 1);
    auto artifact = BuildRows(data, 7, params);
    ASSERT_EQ(artifact.metadata.at("sort_blocks").size(), 1);
    params.erase("sort_block_bytes");
    params["sort_block_rows"] = "4096";
    artifact = BuildRows(data, 7, params);
    ASSERT_EQ(artifact.metadata.at("sort_blocks").size(), 1);
    ASSERT_EQ(artifact.metadata.at("sort_forward_blocks").size(), 3);
    auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                      ->CreateReader(nullptr);
    const auto& nulls = dynamic_cast<INullReader&>(*reader);
    EXPECT_EQ(nulls.IsNull().count(), rows - 1);
    const auto& lookup = dynamic_cast<IScalarValueReader<int64_t>&>(*reader);
    EXPECT_FALSE(lookup.Lookup(4096).has_value());
    EXPECT_EQ(lookup.Lookup(rows - 1), 42);
    const auto& pred = dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
    EXPECT_EQ(pred.Range(42, CompareOp::Equal).count(), 1);
}

TEST(SortedIndexArtifactTest, BlockedStringsPreserveNullsAndCrossBlockMatches) {
    const size_t rows = sort_format::kRowsPerBlock + 3;
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    auto params = backend.LoadParams({.row_count = rows});
    params["sort_block_strategy"] = "rows";
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    std::vector<std::string> values(rows, "match");
    values[1] = "";
    values[rows - 1] = "xyz";
    ScalarTestData<std::string_view> data(std::move(values));
    data.validity.reset(rows - 2);
    auto packed = MakePackedArtifactBuffer(BuildRows(data, 7, params));
    auto reader = OpenSortedRows(packed, params)->CreateReader(nullptr);
    auto& pred =
        dynamic_cast<IScalarPredicateReader<std::string_view>&>(*reader);
    auto& lookup = dynamic_cast<IScalarValueReader<std::string_view>&>(*reader);
    auto& nulls = dynamic_cast<INullReader&>(*reader);
    auto& patterns = dynamic_cast<IPatternMatchReader&>(*reader);
    const std::string_view key = "match";
    EXPECT_EQ(pred.In(1, &key).count(), rows - 3);
    EXPECT_EQ(pred.NotIn(1, &key).count(), 2);
    EXPECT_EQ(pred.Range(key, CompareOp::NotEqual).count(), 2);
    EXPECT_EQ(pred.Range("", true, "match", true).count(), rows - 2);
    EXPECT_EQ(nulls.IsNull().count(), 1);
    EXPECT_EQ(nulls.IsNotNull().count(), rows - 1);
    EXPECT_EQ(lookup.Lookup(1), "");
    EXPECT_EQ(lookup.Lookup(rows - 1), "xyz");
    EXPECT_EQ(patterns.PatternMatch("m%", PatternOp::Match).count(), rows - 3);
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

// Whether `persisted` carries the exact-map marker of the single-cell layout.
bool
MarkedExact(const TestArtifactData& persisted) {
    const auto it =
        persisted.metadata.find(std::string(sort_format::kIdxToOffsetsExact));
    return it != persisted.metadata.end() && it->second == true;
}

// The builder marks a single-cell numeric map exact where each coordinate
// holds at most one value: rows of a scalar field or of a JSON path, and
// elements of a nested field. Each null coordinate of such a map holds -1 and
// each valid one a position in [0, index_length). String maps, the blocked
// layout and the V1/V2 layout, which persists no map, are not marked; for
// ARRAY rows see SortedIndexLegacyOffsetsTest.ArrayMapIsNotChecked.
TEST(SortedIndexArtifactTest, ExactOffsetsMarkerCoversOneValueMaps) {
    const auto numbers = [] {
        ScalarTestData<int64_t> data({30, 10, 20, 10, 40});
        data.validity.reset(1);
        data.validity.reset(4);
        return data;
    };
    const auto& backend = ScalarReaderBackends().Get<int64_t>("SortedInt64");
    const auto validity = numbers().validity.clone();
    const auto single = SerializeV3(*BuildSorted(backend, numbers()));
    EXPECT_TRUE(MarkedExact(single));
    const auto& bytes =
        single.entries.at(std::string(sort_format::kIdxToOffsets));
    std::vector<int32_t> offsets(bytes.size() / sizeof(int32_t));
    std::memcpy(offsets.data(), bytes.data(), offsets.size() * sizeof(int32_t));
    const auto length =
        single.metadata.at(std::string(sort_format::kIndexLength))
            .get<int64_t>();
    ASSERT_EQ(offsets.size(), validity.size());
    for (size_t row = 0; row < offsets.size(); ++row) {
        if (validity[row]) {
            EXPECT_GE(offsets[row], 0) << row;
            EXPECT_LT(offsets[row], length) << row;
        } else {
            EXPECT_EQ(offsets[row], -1) << row;
        }
    }

    ScalarTestData<double> json_values({2.5, 0.5, 1.5});
    json_values.validity.reset(0);
    EXPECT_TRUE(MarkedExact(SerializeV3(*BuildSorted(
        ScalarReaderBackends().Get<double>("JsonProjectedSortedDouble"),
        std::move(json_values)))));

    const auto& nested =
        ScalarReaderBackends().Get<int64_t>("SortedInt64Nested");
    auto nested_params = nested.BuildParams();
    nested_params["nullable"] = true;
    nested_params[ELEMENT_NULLABLE] = true;
    ScalarTestData<int64_t> elements({10, 0, 20});
    elements.domain = Domain::Element;
    elements.validity_present = true;
    elements.validity.reset(1);
    const ScalarTestInput<int64_t> element_input(elements);
    auto builder =
        BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
            families::kSort, nested_params);
    ASSERT_NE(builder, nullptr);
    const auto nested_persisted =
        SerializeV3(*std::move(*builder).Build(element_input.View()));
    EXPECT_EQ(nested_persisted.metadata.at(std::string(sort_format::kNested)),
              true);
    EXPECT_TRUE(MarkedExact(nested_persisted));

    ScalarTestData<std::string_view> strings({"b", "a", "c"});
    strings.validity.reset(1);
    const auto string_persisted = SerializeV3(*BuildSorted(
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar"),
        std::move(strings)));
    EXPECT_TRUE(string_persisted.entries.contains(
        std::string(sort_format::kIdxToOffsets)));
    EXPECT_FALSE(MarkedExact(string_persisted));

    const auto blocked =
        BuildRows(numbers(), 7, backend.LoadParams({.row_count = 5}));
    EXPECT_TRUE(
        blocked.metadata.contains(std::string(sort_format::kBlockVersion)));
    EXPECT_FALSE(MarkedExact(blocked));

    const auto legacy = SerializeV1V2(*BuildSorted(backend, numbers()));
    EXPECT_FALSE(
        legacy.entries.contains(std::string(sort_format::kIdxToOffsets)));
    EXPECT_FALSE(
        legacy.entries.contains(std::string(sort_format::kIdxToOffsetsExact)));
    EXPECT_FALSE(MarkedExact(legacy));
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

    for (const auto& invalid : std::vector<nlohmann::json>{
             (uint64_t{1} << 32) + sort_format::kStringVersion,
             int64_t{-4294967295},
             1.5,
             true,
             "1",
             nullptr}) {
        SCOPED_TRACE(invalid.dump());
        persisted.metadata[std::string(sort_format::kVersion)] = invalid;
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            static_cast<void>(OpenV3(backend, persisted));
        });
    }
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

std::string
BlockedKey(size_t ordinal) {
    const auto digits = std::to_string(ordinal);
    return "v" + std::string(3 - digits.size(), '0') + digits;
}

// Partial loading answers string queries one dictionary block at a time.
// Queries span several dictionary blocks, null rows sit on both sides of every
// forward block edge, and every load configuration answers as the v6 reader
// and a scan of the rows do. A damaged posting row in one dictionary block
// fails every query that writes that posting, and only those.
TEST(SortedIndexArtifactTest, BlockedStringQueriesSpanBlocksAndRejectDamage) {
    constexpr size_t kForwardRows = 1025;
    constexpr size_t rows = 4 * kForwardRows + 7;
    constexpr size_t kOrdinals = 211;
    std::vector<std::string> values;
    for (size_t row = 0; row < rows; ++row) {
        values.push_back(BlockedKey(row * 37 % kOrdinals));
    }
    ScalarTestData<std::string_view> data(values);
    data.batch_sizes = {700, 2000, rows - 2700};
    data.validity.reset(0);
    data.validity.reset(rows - 1);
    for (size_t edge = kForwardRows; edge < rows; edge += kForwardRows) {
        data.validity.reset(edge - 1);
        data.validity.reset(edge);
    }
    for (size_t row = 0; row < rows; row += 13) {
        data.validity.reset(row);
    }
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarchar");
    auto params = backend.LoadParams({.row_count = rows});
    params["sort_block_rows"] = kForwardRows;
    auto legacy_params = params;
    legacy_params[SCALAR_INDEX_ENGINE_VERSION] = 6;
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    const auto legacy =
        OpenSortedRows(
            MakePackedArtifactBuffer(BuildRows(data, 6, legacy_params)),
            legacy_params)
            ->CreateReader(nullptr);
    const auto& legacy_pk =
        dynamic_cast<const IPkLookupReader<std::string_view>&>(*legacy);
    auto artifact = BuildRows(data, 7, params);
    const auto& blocks = artifact.metadata.at("sort_blocks");
    ASSERT_GE(blocks.size(), 3);
    ASSERT_EQ(artifact.metadata.at("sort_forward_blocks").size(), 5);
    const auto second_block = blocks[1]["start_ordinal"].get<size_t>();
    ASSERT_GT(second_block, 0);

    auto expect_rows = [&](const TargetBitmap& actual, auto hit) {
        ASSERT_EQ(actual.size(), rows);
        for (size_t row = 0; row < rows; ++row) {
            ASSERT_EQ(bool(actual[row]),
                      data.validity[row] && hit(std::string_view(values[row])))
                << row;
        }
    };
    // Per value in order, the largest valid row that the mask passes.
    auto brute_first_n = [&](int64_t limit,
                             const BitsetTypeView& mask,
                             std::optional<size_t> lost_row) {
        std::map<std::string_view, int64_t> latest;
        for (size_t row = 0; row < rows; ++row) {
            if (data.validity[row] && row < mask.size() && !mask[row] &&
                row != lost_row) {
                latest[values[row]] = static_cast<int64_t>(row);
            }
        }
        std::vector<int64_t> offsets;
        for (const auto& entry : latest) {
            offsets.push_back(entry.second);
        }
        const size_t cap = limit > 0 ? static_cast<size_t>(limit) : SIZE_MAX;
        const bool more = offsets.size() > cap;
        if (more) {
            offsets.resize(cap);
        }
        return std::make_pair(offsets, more);
    };
    auto check_first_n = [&](const IPkLookupReader<std::string_view>& pk,
                             std::optional<size_t> lost_row) {
        TargetBitmap mask(rows + 3, false);
        for (int mode = 0; mode < 3; ++mode) {
            if (mode == 1) {
                for (size_t row = 0; row < rows; ++row) {
                    if (row % 3 == 0 || row >= 3000) {
                        mask.set(row + 3);
                    }
                }
            } else if (mode == 2) {
                mask.set();
            }
            for (size_t size : {size_t{1500}, rows}) {
                const auto view = mask.view(3, size);
                for (int64_t limit : {int64_t{-1},
                                      int64_t{0},
                                      int64_t{1},
                                      static_cast<int64_t>(second_block) - 1,
                                      static_cast<int64_t>(second_block),
                                      static_cast<int64_t>(second_block) + 1,
                                      int64_t{500}}) {
                    SCOPED_TRACE(::testing::Message()
                                 << mode << "/" << size << "/" << limit);
                    const auto actual = pk.FindFirstN(limit, view);
                    EXPECT_EQ(actual, brute_first_n(limit, view, lost_row));
                    if (!lost_row) {
                        EXPECT_EQ(actual, legacy_pk.FindFirstN(limit, view));
                    }
                }
            }
        }
    };

    struct PatternCase {
        std::string_view pattern;
        PatternOp op;
        bool (*hit)(std::string_view);
    };
    const PatternCase patterns[] = {
        {"v1",
         PatternOp::PrefixMatch,
         [](std::string_view v) { return v.substr(0, 2) == "v1"; }},
        {"v%7",
         PatternOp::Match,
         [](std::string_view v) { return v.back() == '7'; }},
        {"v1_5",
         PatternOp::Match,
         [](std::string_view v) { return v[1] == '1' && v[3] == '5'; }},
        {"2[01]",
         PatternOp::RegexMatch,
         [](std::string_view v) {
             return v.find("20") != std::string_view::npos ||
                    v.find("21") != std::string_view::npos;
         }},
        {"7",
         PatternOp::PostfixMatch,
         [](std::string_view v) { return v.back() == '7'; }},
        {"11",
         PatternOp::InnerMatch,
         [](std::string_view v) {
             return v.find("11") != std::string_view::npos;
         }},
    };
    const auto lowest = BlockedKey(0);
    const auto highest = BlockedKey(kOrdinals - 1);

    // Check the same ranges before and after loading the validity map.
    auto check_ranges =
        [&](const IScalarPredicateReader<std::string_view>& pred) {
            expect_rows(pred.Range(lowest, true, highest, true),
                        [](std::string_view) { return true; });
            expect_rows(
                pred.Range("v050", false, "v160", true),
                [](std::string_view v) { return "v050" < v && v <= "v160"; });
            expect_rows(pred.Range("v100", CompareOp::GreaterEqual),
                        [](std::string_view v) { return v >= "v100"; });
            expect_rows(pred.Range("v120", CompareOp::LessThan),
                        [](std::string_view v) { return v < "v120"; });
            expect_rows(pred.Range(highest, CompareOp::LessEqual),
                        [](std::string_view) { return true; });
            expect_rows(pred.Range("v105", CompareOp::Equal),
                        [](std::string_view v) { return v == "v105"; });
            EXPECT_EQ(pred.Range("v100", true, "v100", false).count(), 0);
        };

    auto packed = MakePackedArtifactBuffer(artifact);
    for (bool async : {false, true}) {
        for (bool mmap : {false, true}) {
            for (bool warmup : {false, true}) {
                SCOPED_TRACE(::testing::Message() << async << mmap << warmup);
                auto input = std::make_shared<storage::RemoteInputStream>(
                    std::make_shared<arrow::io::BufferReader>(packed));
                auto reader =
                    OpenSortedStream(input, params, async, mmap, warmup)
                        ->CreateReader(nullptr);
                const auto& pred = dynamic_cast<
                    const IScalarPredicateReader<std::string_view>&>(*reader);
                const auto& patterns_reader =
                    dynamic_cast<const IPatternMatchReader&>(*reader);
                const auto& pk =
                    dynamic_cast<const IPkLookupReader<std::string_view>&>(
                        *reader);
                const auto& lookup =
                    dynamic_cast<const IScalarValueReader<std::string_view>&>(
                        *reader);
                const auto& nulls = dynamic_cast<const INullReader&>(*reader);
                check_ranges(pred);
                for (const auto& c : patterns) {
                    SCOPED_TRACE(c.pattern);
                    expect_rows(patterns_reader.PatternMatch(c.pattern, c.op),
                                c.hit);
                }
                const std::vector<std::string_view> keys{
                    highest, lowest, "v105", "missing", "v105", "v073"};
                const auto in_keys = [&](std::string_view v) {
                    return std::find(keys.begin(), keys.end(), v) != keys.end();
                };
                expect_rows(pred.In(keys.size(), keys.data()), in_keys);
                expect_rows(pred.NotIn(keys.size(), keys.data()),
                            [&](std::string_view v) { return !in_keys(v); });
                expect_rows(pred.Range("v105", CompareOp::NotEqual),
                            [](std::string_view v) { return v != "v105"; });
                expect_rows(nulls.IsNotNull(),
                            [](std::string_view) { return true; });
                check_ranges(pred);
                EXPECT_EQ(nulls.IsNull().count(),
                          rows - nulls.IsNotNull().count());
                const int64_t edges[] = {0,
                                         1,
                                         1023,
                                         1024,
                                         1025,
                                         1026,
                                         2049,
                                         2050,
                                         4099,
                                         4100,
                                         rows - 2,
                                         rows - 1};
                for (const auto row : edges) {
                    const auto value = lookup.Lookup(row);
                    ASSERT_EQ(value.has_value(), bool(data.validity[row]))
                        << row;
                    if (value) {
                        EXPECT_EQ(*value, values[row]) << row;
                    }
                }
                int64_t next = 0;
                lookup.Gather(
                    edges,
                    std::size(edges),
                    [&](int64_t i, const std::string_view* v, bool valid) {
                        ASSERT_EQ(next++, i);
                        ASSERT_EQ(valid, bool(data.validity[edges[i]]));
                        if (valid) {
                            EXPECT_EQ(*v, values[edges[i]]);
                        }
                    });
                EXPECT_EQ(next, static_cast<int64_t>(std::size(edges)));
                EXPECT_TRUE(pk.Contain("v105"));
                EXPECT_FALSE(pk.Contain("v1050"));
                EXPECT_FALSE(pk.Contain(""));
                check_first_n(pk, std::nullopt);
            }
        }
    }

    // Point the first posting row of the second dictionary block past the
    // row count. Loading checks only the last entry of each section.
    auto& payload = artifact.entries.at(
        sort_format::BlockEntry(1, sort_format::kIndexData));
    const auto block = SortedStringLayout::FromPackedHeap(payload);
    const std::string damaged(block->Value(0));
    const size_t lost_row = block->Posting(0).At(0);
    WritePayloadU32(
        payload,
        LocatePackedStrings(payload).posting_data + sizeof(uint32_t),
        static_cast<uint32_t>(rows));
    const auto broken = MakePackedArtifactBuffer(artifact);
    for (bool async : {false, true}) {
        for (bool mmap : {false, true}) {
            SCOPED_TRACE(::testing::Message() << "damaged " << async << mmap);
            auto reader = OpenSortedRows(broken, params, async, mmap)
                              ->CreateReader(nullptr);
            const auto& pred =
                dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
                    *reader);
            const auto& patterns_reader =
                dynamic_cast<const IPatternMatchReader&>(*reader);
            const auto& pk =
                dynamic_cast<const IPkLookupReader<std::string_view>&>(*reader);
            const std::string_view key = damaged;
            auto expect_broken = [&](auto&& query) {
                ExpectSegcoreError(ErrorCode::DataFormatBroken,
                                   [&] { static_cast<void>(query()); });
            };
            // A cold covering range can batch the mixed forward blocks
            // without touching the damaged posting. A narrow range must
            // still validate every row it reads from that posting.
            expect_rows(pred.Range(lowest, true, highest, true),
                        [](std::string_view) { return true; });
            expect_broken([&] { return pred.Range(key, true, key, true); });
            expect_broken([&] { return pred.Range(key, CompareOp::Equal); });
            expect_broken([&] { return pred.In(1, &key); });
            expect_broken([&] { return pred.NotIn(1, &key); });
            expect_broken([&] {
                return patterns_reader.PatternMatch(key,
                                                    PatternOp::PrefixMatch);
            });
            expect_broken([&] {
                return patterns_reader.PatternMatch(key, PatternOp::Match);
            });
            expect_broken([&] {
                return patterns_reader.PatternMatch(key, PatternOp::RegexMatch);
            });
            expect_broken([&] {
                return patterns_reader.PatternMatch(key,
                                                    PatternOp::PostfixMatch);
            });
            expect_broken([&] {
                return patterns_reader.PatternMatch(key, PatternOp::InnerMatch);
            });
            // The other dictionary blocks still answer.
            expect_rows(pred.Range(lowest, CompareOp::Equal),
                        [&](std::string_view v) { return v == lowest; });
            expect_rows(pred.Range(highest, CompareOp::Equal),
                        [&](std::string_view v) { return v == highest; });
            EXPECT_TRUE(pk.Contain(key));
            // Recheck the covering range with the validity map resident.
            const auto& nulls = dynamic_cast<const INullReader&>(*reader);
            ASSERT_TRUE(nulls.IsNotNull() == data.validity);
            expect_rows(pred.Range(lowest, true, highest, true),
                        [](std::string_view) { return true; });
            // A posting row past the mask is skipped.
            check_first_n(pk, lost_row);
        }
    }
}

// Replaces the keys at positions [first, end) of a sorted int64 payload, an
// array of IndexStructure<int64_t>, with the lowest int64. Loading does not
// check the order of the keys, so only a search that reads one of them can
// miss the keys it hides.
void
HideNumericKeys(std::vector<uint8_t>& payload, size_t first, size_t end) {
    using Entry = IndexStructure<int64_t>;
    ASSERT_LE(end * sizeof(Entry), payload.size());
    for (size_t i = first; i < end; ++i) {
        Entry entry;
        std::memcpy(&entry, payload.data() + i * sizeof(Entry), sizeof(entry));
        entry.a_ = std::numeric_limits<int64_t>::min();
        std::memcpy(payload.data() + i * sizeof(Entry), &entry, sizeof(entry));
    }
}

// The keys at positions 1, 3, 5, ... from `start` of the keys 0, 2, 4, ...
std::vector<int64_t>
OddPositionKeys(size_t start, size_t count) {
    std::vector<int64_t> keys;
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(2 * static_cast<int64_t>(start + 1 + 2 * i));
    }
    return keys;
}

// Rows r of `rows` rows that hold the key 2 * r and whose key is in `list`.
size_t
EvenKeyHits(size_t rows, const std::vector<int64_t>& list) {
    size_t hits = 0;
    for (size_t r = 0; r < rows; ++r) {
        hits +=
            std::find(list.begin(), list.end(), 2 * static_cast<int64_t>(r)) !=
            list.end();
    }
    return hits;
}

// The lockstep search starts in the middle of its keys, and the keys in the
// middle half of the second key block are hidden, so it finds none of that
// block's keys before them, while the gallop over keys near the block's start
// never reads the hidden ones. Engine 7 chooses the search for the values in
// the key range of each key block: only the second block's values count, even
// in a long list.
TEST(SortedIndexArtifactTest, BlockedNumericSearchIsChosenPerKeyBlock) {
    constexpr size_t kBlockRows = 1024;
    constexpr size_t kRows = 4 * kBlockRows;
    std::vector<int64_t> values(kRows);
    for (size_t r = 0; r < kRows; ++r) {
        values[r] = 2 * static_cast<int64_t>(r);
    }
    ScalarTestData<int64_t> data(values);
    auto params = ScalarReaderBackends()
                      .Get<int64_t>("SortedInt64")
                      .LoadParams({.row_count = kRows});
    params[SCALAR_INDEX_ENGINE_VERSION] = 7;
    params["sort_block_rows"] = std::to_string(kBlockRows);
    auto artifact = BuildRows(data, 7, params);
    const auto& blocks = artifact.metadata.at("sort_blocks");
    ASSERT_EQ(blocks.size(), 4);
    ASSERT_EQ(blocks[1]["start_ordinal"], kBlockRows);
    auto& payload = artifact.entries.at(
        sort_format::BlockEntry(1, sort_format::kIndexData));
    ASSERT_EQ(payload.size(), kBlockRows * sizeof(IndexStructure<int64_t>));
    HideNumericKeys(payload, kBlockRows / 4, 3 * kBlockRows / 4);
    // Every fifth key and the absent values after them, in the blocks before
    // and after the damaged one, and values outside the key range.
    std::vector<int64_t> others{-7,
                                -1,
                                static_cast<int64_t>(2 * kRows + 1),
                                static_cast<int64_t>(3 * kRows)};
    for (const size_t block : {0, 2, 3}) {
        for (size_t i = 0; i < kBlockRows; i += 5) {
            const auto key = 2 * static_cast<int64_t>(block * kBlockRows + i);
            others.push_back(key);
            others.push_back(key + 1);
        }
    }
    // kLockstepMinQueries, written out so that a change of it fails here.
    const size_t threshold = 2;
    for (bool mmap : {false, true}) {
        auto reader =
            OpenSortedRows(
                MakePackedArtifactBuffer(artifact), params, false, mmap)
                ->CreateReader(nullptr);
        ASSERT_NE(
            dynamic_cast<const BlockedSortedReader<int64_t>*>(reader.get()),
            nullptr);
        const auto& pred =
            dynamic_cast<IScalarPredicateReader<int64_t>&>(*reader);
        for (size_t count = threshold - 1; count <= threshold + 1; ++count) {
            SCOPED_TRACE(::testing::Message()
                         << "mmap=" << mmap << " count=" << count);
            const auto in_block = OddPositionKeys(kBlockRows, count);
            auto spread = in_block;
            spread.insert(spread.end(), others.begin(), others.end());
            std::sort(spread.begin(), spread.end());
            for (const auto& list : {in_block, spread}) {
                const size_t lost =
                    count < threshold ? 0 : EvenKeyHits(kRows, in_block);
                const size_t expected = EvenKeyHits(kRows, list) - lost;
                EXPECT_EQ(pred.In(list.size(), list.data()).count(), expected);
                EXPECT_EQ(pred.NotIn(list.size(), list.data()).count(),
                          kRows - expected);
            }
        }
    }
}

// "s" and the decimal digits of 2 * i, zero-padded to five: strictly
// increasing in i, and every odd number lies between two values.
std::string
EvenStringKey(size_t i) {
    const auto digits = std::to_string(2 * i);
    return "s" + std::string(5 - digits.size(), '0') + digits;
}

// Points the offset of the middle value of a packed string payload past its
// section, and returns its value count. Loading checks only the last entry of
// each section, so only a query that reads the middle value fails, with
// DataFormatBroken. The lockstep search reads it at its first level; the
// gallop over values near the start and the trimming, which reads the first
// and the last value, do not.
size_t
DamageMiddleValueOffset(std::vector<uint8_t>& payload) {
    const auto unique = ReadPayloadU32(payload, 0);
    WritePayloadU32(payload,
                    LocatePackedStrings(payload).string_offsets +
                        unique / 2 * sizeof(uint32_t),
                    std::numeric_limits<uint32_t>::max());
    return unique;
}

// Overwrites the bytes of the last value of a packed string payload with '!',
// below every value. Loading does not compare values, so only a search that
// reads the last value, such as the trimming, sees it.
void
LowerLastValue(std::vector<uint8_t>& payload) {
    const auto sections = LocatePackedStrings(payload);
    const auto unique = ReadPayloadU32(payload, 0);
    const auto last =
        sections.string_data +
        ReadPayloadU32(
            payload, sections.string_offsets + (unique - 1) * sizeof(uint32_t));
    const auto length = ReadPayloadU32(payload, last);
    ASSERT_LE(last + sizeof(uint32_t) + length, payload.size());
    std::memset(payload.data() + last + sizeof(uint32_t), '!', length);
}

// Strings of `list` as views, for the readers.
std::vector<std::string_view>
Views(const std::vector<std::string>& list) {
    return {list.begin(), list.end()};
}

// Engine 6 chooses the string search for the whole dictionary: lists of one
// value in its range, and lists with fewer than four dictionary values per
// value, gallop.
// IN and NOT IN trim the list to the dictionary's range first; VisitMatches,
// which the blocked reader calls with the values in a key block's range, does
// not.
TEST(SortedIndexArtifactTest, StringSearchIsChosenByListLengthAndDensity) {
    constexpr size_t kValues = 4096;
    std::vector<std::string> values(kValues);
    for (size_t r = 0; r < kValues; ++r) {
        values[r] = EvenStringKey(r * 7 % kValues);
    }
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("SortedVarcharNonNull");
    ScalarTestData<std::string_view> data(values);
    data.validity_present = false;
    const auto built = SerializeV3(*BuildSorted(backend, std::move(data)));
    // kLockstepMinStringQueries and kLockstepMinValuesPerQuery, written out
    // so that a change of them fails here.
    const size_t threshold = 2;
    const size_t dense = kValues / 4;
    const auto positions = [](size_t first, size_t count, size_t step) {
        std::vector<std::string> list;
        for (size_t i = 0; i < count; ++i) {
            list.push_back(EvenStringKey(first + i * step));
        }
        return list;
    };
    const auto with = [](std::vector<std::string> list,
                         std::initializer_list<const char*> extra) {
        list.insert(list.end(), extra.begin(), extra.end());
        std::sort(list.begin(), list.end());
        return list;
    };
    const auto hits = [&](const std::vector<std::string>& list) {
        TargetBitmap expected(kValues, false);
        for (size_t r = 0; r < kValues; ++r) {
            if (std::find(list.begin(), list.end(), values[r]) != list.end()) {
                expected.set(r);
            }
        }
        return expected;
    };
    const auto ordinals = [&](const std::vector<std::string>& list) {
        std::vector<size_t> expected;
        for (const auto& value : list) {
            const auto digits = value.substr(value.size() - 5);
            expected.push_back(std::stoul(digits) / 2);
        }
        return expected;
    };
    struct Case {
        std::vector<std::string> list;
        // Searched by the gallop after trimming, so the middle value is not
        // read.
        bool gallops;
        // Inside the dictionary's range, so VisitMatches may take it.
        bool in_range;
    };
    const auto short_list = positions(1, threshold - 1, 2);
    const auto long_list = positions(1, threshold, 2);
    const Case cases[] = {
        {short_list, true, true},
        {long_list, false, true},
        {with(short_list, {"a", "t"}), true, false},
        {with(long_list, {"t"}), false, false},
        {positions(1, dense, 1), false, true},
        {positions(1, dense + 1, 1), true, true},
    };

    {
        SCOPED_TRACE("damaged middle value");
        auto persisted = built;
        auto& payload =
            persisted.entries.at(std::string(sort_format::kIndexData));
        ASSERT_EQ(DamageMiddleValueOffset(payload), kValues);
        auto reader = OpenV3(backend, persisted, {.row_count = kValues});
        const auto& pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
                *reader);
        const sorted_reader_detail::SortedStorageView<std::string_view> view(
            sorted_reader_detail::SortedStorageView<std::string_view>::OpenArgs{
                SortedStringLayout::FromPackedHeap(payload)});
        for (const auto& c : cases) {
            SCOPED_TRACE(::testing::Message()
                         << c.list.size() << " values from " << c.list.front());
            const auto keys = Views(c.list);
            if (!c.gallops) {
                ExpectSegcoreError(DataFormatBroken, [&] {
                    (void)pred.In(keys.size(), keys.data());
                });
                ExpectSegcoreError(DataFormatBroken, [&] {
                    (void)pred.NotIn(keys.size(), keys.data());
                });
                ExpectSegcoreError(DataFormatBroken, [&] {
                    TargetBitmap result(kValues, false);
                    view.MarkMembership(result, keys.size(), keys.data(), true);
                });
                if (c.in_range) {
                    ExpectSegcoreError(DataFormatBroken, [&] {
                        view.VisitMatches(keys, [](size_t, size_t) {});
                    });
                }
                continue;
            }
            const auto expected = hits(c.list);
            EXPECT_TRUE(pred.In(keys.size(), keys.data()) == expected);
            auto excluded = expected.clone();
            excluded.flip();
            EXPECT_TRUE(pred.NotIn(keys.size(), keys.data()) == excluded);
            TargetBitmap marked(kValues, false);
            view.MarkMembership(marked, keys.size(), keys.data(), true);
            EXPECT_TRUE(marked == expected);
            if (c.in_range) {
                std::vector<size_t> visited;
                view.VisitMatches(keys, [&](size_t first, size_t) {
                    visited.push_back(first);
                });
                EXPECT_EQ(visited, ordinals(c.list));
            }
        }
    }
    {
        // The trimming reads the last value, which now is below every value:
        // a trimmed list keeps no value. VisitMatches does not trim, and a
        // single value takes the gallop without trimming.
        SCOPED_TRACE("lowered last value");
        auto persisted = built;
        auto& payload =
            persisted.entries.at(std::string(sort_format::kIndexData));
        LowerLastValue(payload);
        auto reader = OpenV3(backend, persisted, {.row_count = kValues});
        const auto& pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
                *reader);
        const sorted_reader_detail::SortedStorageView<std::string_view> view(
            sorted_reader_detail::SortedStorageView<std::string_view>::OpenArgs{
                SortedStringLayout::FromPackedHeap(payload)});
        for (const auto& list : {short_list, long_list}) {
            SCOPED_TRACE(list.size());
            const auto keys = Views(list);
            const bool trimmed = list.size() >= threshold;
            const auto expected =
                trimmed ? TargetBitmap(kValues, false) : hits(list);
            EXPECT_TRUE(pred.In(keys.size(), keys.data()) == expected);
            TargetBitmap marked(kValues, false);
            view.MarkMembership(marked, keys.size(), keys.data(), true);
            EXPECT_TRUE(marked == expected);
            std::vector<size_t> visited;
            view.VisitMatches(
                keys, [&](size_t first, size_t) { visited.push_back(first); });
            EXPECT_EQ(visited, ordinals(list));
        }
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

// IN and NOT IN of the blocked reader against a scan of the rows. Key blocks
// hold 1,024 rows. The shapes put runs of equal keys across block cuts, and
// the nullable variants move the cuts against the keys. The lists hold the
// first and last key of every block, values that all fall into one block,
// values spread over every block, absent values between keys and values
// outside the key range, in increasing, reversed, repeated and shuffled order
// and with NaN. A block receives few or many values of a list, and its matches
// are sparse or dense; the scan checks only the rows, not which search ran.
// The shapes and lists hold values of T, and `encode` turns each into the key
// of the index: the value itself for numeric keys, a string for VARCHAR.
template <typename Key, typename T = Key, typename Encode = std::identity>
void
CheckBlockedMembershipMatchesScan(std::string_view backend_name,
                                  Encode encode = {}) {
    constexpr bool kString = std::is_same_v<Key, std::string_view>;
    constexpr size_t kBlockRows = 1024;
    constexpr size_t rows = 6 * kBlockRows + 300;
    std::mt19937_64 rng(20261227);
    std::vector<std::pair<std::string, std::vector<T>>> shapes;
    {
        std::vector<T> values(rows);
        for (size_t i = 0; i < rows; ++i) {
            values[i] = static_cast<T>(3 * static_cast<int64_t>(i) - 9000);
        }
        std::shuffle(values.begin(), values.end(), rng);
        shapes.emplace_back("unique", std::move(values));
    }
    {
        // Runs of 1 to 2,100 rows; the long ones span two or three cuts.
        const size_t runs[] = {1, 2, 700, 1500, 2100, 33, 1024, 1025, 9};
        std::vector<T> values;
        for (size_t j = 0; values.size() < rows; ++j) {
            const size_t run =
                std::min(runs[j % std::size(runs)], rows - values.size());
            values.insert(values.end(), run, static_cast<T>(5 * j));
        }
        std::shuffle(values.begin(), values.end(), rng);
        shapes.emplace_back("runs", std::move(values));
    }
    {
        std::vector<T> values(rows);
        for (size_t i = 0; i < rows; ++i) {
            values[i] = static_cast<T>(10 * static_cast<int64_t>(i % 12) - 40);
        }
        std::shuffle(values.begin(), values.end(), rng);
        shapes.emplace_back("low_cardinality", std::move(values));
    }
    {
        std::vector<T> values(rows);
        for (size_t i = 0; i < rows; ++i) {
            values[i] =
                static_cast<T>(static_cast<int64_t>(rng() % 2001) - 1000);
        }
        shapes.emplace_back("random", std::move(values));
    }
    const auto& backend = ScalarReaderBackends().Get<Key>(backend_name);
    for (const auto& [shape, values] : shapes) {
        for (const int nulls : {0, 1, 2}) {
            SCOPED_TRACE(::testing::Message()
                         << "shape=" << shape << " nulls=" << nulls);
            std::vector<ScalarTestValue<Key>> stored;
            for (const T v : values) {
                stored.push_back(encode(v));
            }
            ScalarTestData<Key> data(std::move(stored));
            for (size_t i = 0; i < rows; ++i) {
                if ((nulls == 1 && i % 7 == 3) ||
                    (nulls == 2 && i >= 1500 && i < 3600)) {
                    data.validity.reset(i);
                }
            }
            auto params = backend.LoadParams({.row_count = rows});
            params[SCALAR_INDEX_ENGINE_VERSION] = 7;
            params["sort_block_rows"] = std::to_string(kBlockRows);
            const auto artifact = BuildRows(data, 7, params);
            auto reader =
                OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                    ->CreateReader(nullptr);
            ASSERT_NE(
                dynamic_cast<const BlockedSortedReader<Key>*>(reader.get()),
                nullptr);
            const auto& pred =
                dynamic_cast<const IScalarPredicateReader<Key>&>(*reader);

            std::vector<T> sorted;
            for (size_t i = 0; i < rows; ++i) {
                if (data.validity[i]) {
                    sorted.push_back(values[i]);
                }
            }
            std::sort(sorted.begin(), sorted.end());
            std::vector<T> keys = sorted;
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
            // The first and the last key of every key block. A numeric block
            // holds 1,024 entries. A VARCHAR block holds whole values with
            // all their rows, and has directory bounds only when its values
            // are at most 64 bytes long.
            const auto& blocks = artifact.metadata.at("sort_blocks");
            ASSERT_GE(blocks.size(), 2);
            const auto& ordered = kString ? keys : sorted;
            std::vector<std::pair<T, T>> block_keys;
            for (size_t b = 0; b < blocks.size(); ++b) {
                const auto end =
                    b + 1 < blocks.size()
                        ? blocks[b + 1]["start_ordinal"].template get<size_t>()
                        : ordered.size();
                block_keys.emplace_back(
                    ordered.at(
                        blocks[b]["start_ordinal"].template get<size_t>()),
                    ordered.at(end - 1));
                if constexpr (kString) {
                    EXPECT_EQ(blocks[b]["bounds"].is_null(),
                              encode(ordered[end - 1]).size() > 64)
                        << "block " << b;
                }
            }
            std::vector<T> boundaries;
            for (const auto& [first, last] : block_keys) {
                boundaries.push_back(first);
                boundaries.push_back(last);
            }
            // A run can fill a block or continue into the next one.
            boundaries.erase(std::unique(boundaries.begin(), boundaries.end()),
                             boundaries.end());
            std::vector<T> absent;
            for (size_t k = 0; k + 1 < keys.size(); ++k) {
                const T between = static_cast<T>(
                    std::is_floating_point_v<T> ? (keys[k] + keys[k + 1]) / 2
                                                : keys[k] + 1);
                if (keys[k] < between && between < keys[k + 1]) {
                    absent.push_back(between);
                }
            }
            const std::vector<T> outside{static_cast<T>(keys.front() - 100),
                                         static_cast<T>(keys.front() - 1),
                                         static_cast<T>(keys.back() + 1),
                                         static_cast<T>(keys.back() + 100)};
            // Keys of the third block only.
            std::vector<T> one_block;
            const auto [block_first, block_last] =
                block_keys[std::min<size_t>(2, block_keys.size() - 1)];
            for (T key : keys) {
                if (!(key < block_first) && !(block_last < key)) {
                    one_block.push_back(key);
                }
            }
            auto sample = [&](const std::vector<T>& pool, size_t count) {
                std::vector<T> picked = pool;
                std::shuffle(picked.begin(), picked.end(), rng);
                picked.resize(std::min(count, picked.size()));
                std::sort(picked.begin(), picked.end());
                return picked;
            };
            std::vector<std::pair<std::string, std::vector<T>>> lists;
            lists.emplace_back("boundaries", boundaries);
            lists.emplace_back("all_keys", keys);
            for (size_t length : {1, 2, 3, 4, 5, 64, 65, 200}) {
                lists.emplace_back("one_block_" + std::to_string(length),
                                   sample(one_block, length));
            }
            for (size_t length : {1, 2, 3, 4, 5, 63, 64, 65, 129, 1000}) {
                lists.emplace_back("spread_" + std::to_string(length),
                                   sample(keys, length));
            }
            for (size_t length : {64, 1000}) {
                auto list = sample(absent, length - length / 32);
                const auto present = sample(keys, length / 32);
                list.insert(list.end(), present.begin(), present.end());
                std::sort(list.begin(), list.end());
                lists.emplace_back("mostly_absent_" + std::to_string(length),
                                   list);
            }
            {
                auto list = outside;
                const auto present = sample(boundaries, 3);
                list.insert(list.end(), present.begin(), present.end());
                std::sort(list.begin(), list.end());
                lists.emplace_back("outside", list);
            }
            {
                auto list = keys;
                list.insert(list.end(), absent.begin(), absent.end());
                list.insert(list.end(), outside.begin(), outside.end());
                std::sort(list.begin(), list.end());
                lists.emplace_back("everything", list);
            }
            for (const auto& [list_name, increasing] : lists) {
                std::vector<T> reversed(increasing.rbegin(), increasing.rend());
                // Sorted but not strictly increasing: must not be used in
                // place.
                std::vector<T> repeated;
                for (T v : increasing) {
                    repeated.insert(repeated.end(), {v, v});
                }
                std::vector<T> duplicated = increasing;
                duplicated.insert(
                    duplicated.end(), increasing.begin(), increasing.end());
                std::shuffle(duplicated.begin(), duplicated.end(), rng);
                std::vector<std::pair<std::string, std::vector<T>>> orders{
                    {"increasing", increasing},
                    {"reversed", reversed},
                    {"repeated", repeated},
                    {"duplicated", duplicated}};
                if constexpr (std::is_floating_point_v<T>) {
                    auto with_nan = increasing;
                    with_nan.insert(with_nan.begin() + with_nan.size() / 2,
                                    std::numeric_limits<T>::quiet_NaN());
                    orders.emplace_back("nan", with_nan);
                }
                for (const auto& [order, list] : orders) {
                    SCOPED_TRACE(::testing::Message()
                                 << "list=" << list_name << " order=" << order);
                    std::vector<ScalarTestValue<Key>> owned;
                    for (const T v : list) {
                        owned.push_back(encode(v));
                    }
                    const std::vector<Key> query(owned.begin(), owned.end());
                    for (const bool match : {true, false}) {
                        const auto result =
                            match ? pred.In(query.size(), query.data())
                                  : pred.NotIn(query.size(), query.data());
                        ASSERT_EQ(result.size(), rows);
                        size_t wrong = 0;
                        size_t first_wrong = rows;
                        for (size_t i = 0; i < rows; ++i) {
                            const bool found =
                                std::binary_search(increasing.begin(),
                                                   increasing.end(),
                                                   values[i]);
                            const bool expected =
                                data.validity[i] && found == match;
                            if (bool(result[i]) != expected) {
                                first_wrong = std::min(first_wrong, i);
                                ++wrong;
                            }
                        }
                        EXPECT_EQ(wrong, 0u)
                            << (match ? "IN" : "NOT IN") << " first wrong row "
                            << first_wrong;
                    }
                }
            }
        }
    }
}

TEST(SortedIndexArtifactTest, BlockedMembershipMatchesScan) {
    CheckBlockedMembershipMatchesScan<int64_t>("SortedInt64");
    CheckBlockedMembershipMatchesScan<double>("SortedDouble");
    CheckBlockedMembershipMatchesScan<int32_t>("SortedInt32");
    CheckBlockedMembershipMatchesScan<float>("SortedFloat");
    CheckBlockedMembershipMatchesScan<int16_t>("SortedInt16");
}

// An order-preserving string for each integer of [-100000, 100000), longer
// than 64 bytes from `long_from` on: 'x' is above 's', so the long strings are
// above the short ones.
std::string
OrderedString(int64_t v, int64_t long_from) {
    const auto digits = std::to_string(v + 100000);
    return (v >= long_from ? std::string(65, 'x') : std::string()) + "s" +
           std::string(6 - digits.size(), '0') + digits;
}

// Blocks whose values are short enough for directory bounds, blocks of values
// longer than 64 bytes, which have none, and both in one index. The rows hold
// the OrderedString of the values of the numeric shapes.
TEST(SortedIndexArtifactTest, BlockedStringMembershipMatchesScan) {
    for (const int64_t long_from : {std::numeric_limits<int64_t>::max(),
                                    std::numeric_limits<int64_t>::min(),
                                    int64_t{0}}) {
        SCOPED_TRACE(::testing::Message() << "long_from=" << long_from);
        CheckBlockedMembershipMatchesScan<std::string_view, int64_t>(
            "SortedVarchar",
            [long_from](int64_t v) { return OrderedString(v, long_from); });
    }
}

// ARRAY<VARCHAR> rows have no value lookup, so the blocked reader calls
// MarkMembership on each key block with the whole list, and the search trims
// it to the block's values. Rows of zero to three elements. The middle value
// of the second block's dictionary is damaged, so the values of the list in
// that block's range alone choose its search: a list whose search there reads
// the middle value fails, and any other list matches a scan of the rows.
TEST(SortedIndexArtifactTest, BlockedStringArrayMembershipMatchesScan) {
    constexpr size_t kRows = 3000;
    constexpr int64_t kElements = 4000;
    std::mt19937_64 rng(20261229);
    for (const int64_t long_from :
         {std::numeric_limits<int64_t>::max(), int64_t{kElements / 2}}) {
        SCOPED_TRACE(::testing::Message() << "long_from=" << long_from);
        std::vector<std::vector<int64_t>> elements(kRows);
        std::vector<OwnedArrayValue> rows;
        for (auto& row : elements) {
            const size_t length = rng() % 4;
            std::vector<std::string> strings;
            for (size_t i = 0; i < length; ++i) {
                row.push_back(2 * static_cast<int64_t>(rng() % kElements));
                strings.push_back(OrderedString(row.back(), long_from));
            }
            rows.push_back(
                OwnedArrayValue::FromStrings(DataType::VARCHAR, strings));
        }
        ScalarTestData<ArrayView> data(std::move(rows));
        for (size_t r = 0; r < kRows; r += 9) {
            data.validity.reset(r);
        }
        const auto& backend =
            ScalarReaderBackends().Get<ArrayView>("SortedVarcharArray");
        auto params = backend.LoadParams({.row_count = kRows});
        params[SCALAR_INDEX_ENGINE_VERSION] = 7;
        params["sort_block_rows"] = "1024";
        auto artifact = BuildRows(data, 7, params);
        const auto& blocks = artifact.metadata.at("sort_blocks");
        ASSERT_GE(blocks.size(), 3);

        std::vector<int64_t> keys;
        for (size_t r = 0; r < kRows; ++r) {
            if (data.validity[r]) {
                keys.insert(keys.end(), elements[r].begin(), elements[r].end());
            }
        }
        std::sort(keys.begin(), keys.end());
        keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
        // The keys of each dictionary block.
        std::vector<std::vector<int64_t>> block_keys;
        for (size_t b = 0; b < blocks.size(); ++b) {
            const auto first = blocks[b]["start_ordinal"].get<size_t>();
            const auto end = b + 1 < blocks.size()
                                 ? blocks[b + 1]["start_ordinal"].get<size_t>()
                                 : keys.size();
            block_keys.emplace_back(keys.begin() + first, keys.begin() + end);
        }
        // Enough values that 40 of them are not dense: four dictionary values
        // per value, kLockstepMinValuesPerQuery written out.
        ASSERT_GE(block_keys[1].size(), 40 * 4);
        const auto every = [](const std::vector<int64_t>& pool,
                              size_t first,
                              size_t count,
                              size_t step) {
            std::vector<int64_t> picked;
            for (size_t i = 0; i < count; ++i) {
                picked.push_back(pool.at(first + i * step));
            }
            return picked;
        };
        const auto join = [](std::vector<int64_t> list,
                             const std::vector<int64_t>& more) {
            list.insert(list.end(), more.begin(), more.end());
            std::sort(list.begin(), list.end());
            return list;
        };
        // Values of the other blocks, absent values and values outside.
        std::vector<int64_t> others{-1, 2 * kElements + 1};
        for (size_t b = 0; b < block_keys.size(); ++b) {
            if (b == 1) {
                continue;
            }
            for (size_t i = 0; i < block_keys[b].size(); i += 3) {
                others.push_back(block_keys[b][i]);
                others.push_back(block_keys[b][i] + 1);
            }
        }
        std::sort(others.begin(), others.end());
        // kLockstepMinStringQueries, written out so that a change of it
        // fails here.
        const size_t threshold = 2;
        struct Case {
            std::vector<int64_t> list;
            // The search of the second block reads its middle value: the
            // gallop over every value of the block, or the lockstep search
            // of two or more values in its range.
            bool reads_middle;
        };
        std::vector<Case> cases{
            {keys, true},
            {others, false},
            {every(block_keys[1], 1, threshold - 1, 2), false},
            {every(block_keys[1], 1, threshold, 2), true},
            {join(every(block_keys[1], 1, threshold - 1, 2), others), false},
            {join(every(block_keys[1], 1, threshold, 2), others), true},
            {join(every(block_keys[1], 1, 40, 1), others), true},
        };
        auto& payload = artifact.entries.at(
            sort_format::BlockEntry(1, sort_format::kIndexData));
        ASSERT_EQ(SortedStringLayout::FromPackedHeap(payload)->UniqueCount(),
                  block_keys[1].size());
        DamageMiddleValueOffset(payload);
        auto reader = OpenSortedRows(MakePackedArtifactBuffer(artifact), params)
                          ->CreateReader(nullptr);
        EXPECT_FALSE(
            dynamic_cast<IScalarValueReader<std::string_view>&>(*reader)
                .HasValueLookup());
        const auto& pred =
            dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
                *reader);
        for (const auto& c : cases) {
            SCOPED_TRACE(::testing::Message() << "list of " << c.list.size()
                                              << " from " << c.list.front());
            std::vector<std::string> owned;
            for (const auto v : c.list) {
                owned.push_back(OrderedString(v, long_from));
            }
            std::vector<std::string> reversed(owned.rbegin(), owned.rend());
            for (const auto* list : {&owned, &reversed}) {
                const auto views = Views(*list);
                if (c.reads_middle) {
                    ExpectSegcoreError(DataFormatBroken, [&] {
                        (void)pred.In(views.size(), views.data());
                    });
                    continue;
                }
                const auto in = pred.In(views.size(), views.data());
                const auto not_in = pred.NotIn(views.size(), views.data());
                ASSERT_EQ(in.size(), kRows);
                ASSERT_EQ(not_in.size(), kRows);
                for (size_t r = 0; r < kRows; ++r) {
                    const bool any = std::any_of(
                        elements[r].begin(), elements[r].end(), [&](int64_t e) {
                            return std::binary_search(
                                c.list.begin(), c.list.end(), e);
                        });
                    ASSERT_EQ(bool(in[r]), data.validity[r] && any) << r;
                    ASSERT_EQ(bool(not_in[r]), data.validity[r] && !any) << r;
                }
            }
        }
    }
}

}  // namespace
}  // namespace milvus::index::test
