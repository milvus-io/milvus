// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <filesystem>
#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <future>
#include <limits>
#include <random>
#include <tuple>

#include <faiss/IndexFlat.h>
#include <faiss/cppcontrib/knowhere/IndexHNSW.h>
#include <faiss/cppcontrib/knowhere/IndexIVF.h>
#include <faiss/cppcontrib/knowhere/index_io.h>
#include <faiss/cppcontrib/knowhere/invlists/OnDiskInvertedLists.h>
#include <faiss/impl/zerocopy_io.h>

#include "common/Consts.h"
#include "common/Utils.h"
#include "folly/ScopeGuard.h"
#include "index/IndexTypeAdapter.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "index/test_utils/TestArtifactIO.h"
#include "index/test_utils/VectorSideInputFixture.h"
#include "index/vector/VectorIndexValidDataUtils.h"
#include "storage/artifact/Artifact.h"
#include "knowhere/index/index_factory.h"
#include "segcore/Utils.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/indexing/SealedIndexLoader.h"
#include "storage/LocalChunkManager.h"
#include "test_utils/DaxArenaTestPeer.h"

namespace milvus::index::test {
namespace {

class ScopedDaxArena {
 public:
    explicit ScopedDaxArena(size_t bytes)
        : ScopedDaxArena(storage::DaxArenaTestPeer::Create(bytes)) {
    }
    explicit ScopedDaxArena(std::shared_ptr<storage::DaxArena> backing)
        : arena(std::move(backing)),
          previous(storage::DaxArenaTestPeer::ExchangeGlobal(arena)) {
    }
    ~ScopedDaxArena() {
        storage::DaxArenaTestPeer::ExchangeGlobal(std::move(previous));
    }
    std::shared_ptr<storage::DaxArena> arena;

 private:
    std::shared_ptr<storage::DaxArena> previous;
};

constexpr int64_t kRows = 1024;
constexpr int64_t kDim = 16;

Config
Parameters(const std::string& type, const std::string& metric) {
    Config config{{"metric_type", metric}, {"dim", kDim}, {"k", 4}};
    if (type.starts_with("IVF")) {
        config["nlist"] = 8;
        config["nprobe"] = 8;
    }
    if (type == "IVF_PQ") {
        config["m"] = 4;
        config["nbits"] = 4;
    }
    if (type.starts_with("HNSW")) {
        config["M"] = 8;
        config["efConstruction"] = 40;
        config["ef"] = 32;
    }
    if (type == "HNSW_SQ") {
        config["refine"] = true;
        config["refine_type"] = "FLAT";
    }
    return config;
}

storage::LoadOptions
Options(const std::string& type,
        const std::string& metric,
        DataType field = DataType::VECTOR_FLOAT) {
    auto adapted = AdaptIndexType(
        {.index_type = type,
         .field_type = field,
         .element_type = DataType::NONE,
         .index_engine_version =
             knowhere::Version::GetCurrentVersion().VersionNumber(),
         .params = Parameters(type, metric)});
    storage::LoadOptions options;
    options.params = adapted.params;
    options.params[INDEX_NUM_ROWS_KEY] = kRows;
    options.enable_mmap = true;
    // DAX loads must not need a local staging directory.
    options.mmap_dir_path = "";
    return options;
}

IndexPtr
Load(const TestArtifactData& data,
     const storage::LoadOptions& options,
     bool async = false,
     OpContext* ctx = nullptr) {
    auto source =
        std::make_shared<TestArtifactSource>(data, storage::Generation::V1V2);
    auto cache = TestIndexCacheConfig();
    cache.meta.cache_warmup_policy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    cache.meta.support_eviction = true;
    auto opts = options;
    opts.op_ctx = ctx;
    return LoaderRegistry::Instance()
        .Lookup(families::kVectorMem)
        .Load(
            {OpenedIndexSource{LegacyIndexSource{source, async}}, opts, cache});
}

template <typename T>
TestArtifactData
Build(const std::string& type,
      const std::string& metric,
      std::vector<T>& values) {
    std::mt19937 rng(93);
    values.resize(kRows * kDim);
    for (auto& value : values) {
        value = static_cast<T>((static_cast<int>(rng() % 201) - 100) / 16.0f);
    }
    auto built =
        knowhere::IndexFactory::Instance()
            .Create<T>(type,
                       knowhere::Version::GetCurrentVersion().VersionNumber())
            .value();
    auto config = Parameters(type, metric);
    auto status =
        built.Build(knowhere::GenDataSet(kRows, kDim, values.data()), config);
    EXPECT_EQ(status, knowhere::Status::success);
    knowhere::BinarySet entries;
    EXPECT_EQ(built.Serialize(entries), knowhere::Status::success);
    TestArtifactData data;
    for (const auto& [name, binary] : entries.binary_map_) {
        data.entries[name] = std::vector<uint8_t>(
            binary->data.get(), binary->data.get() + binary->size);
    }
    return data;
}

class DaxVectorIndexTest
    : public ::testing::TestWithParam<std::tuple<std::string, std::string>> {};

template <typename T>
void
CheckLoad(DataType field, const std::string& type, const std::string& metric) {
    std::vector<T> values;
    auto data = Build(type, metric, values);
    auto options = Options(type, metric, field);
    auto heap_options = options;
    heap_options.enable_mmap = false;
    // TestIndexCacheConfig's disabled warmup leaves the baseline cold until query.
    auto baseline = Load(data, heap_options);
    auto reference = baseline->CreateReader(nullptr);
    auto* reference_vector = dynamic_cast<IVectorReader*>(reference.get());
    ASSERT_NE(reference_vector, nullptr);
    auto query = GenDataset(3, kDim, values.data());
    VectorSearchParams search{.search_params_ = Parameters(type, metric),
                              .metric_type_ = metric,
                              .topk_ = 4};
    SearchResult expected;
    reference_vector->Search(query, search, BitsetView{}, expected);

    ScopedDaxArena dax(4 * 1024 * 1024);
    for (bool async : {false, true}) {
        auto index = Load(data, options, async);
        // Sync is forced despite the caller's disabled warmup.
        ASSERT_GT(dax.arena->ReservedBytes(), 0);
        storage::DaxArenaTestPeer::SetWritable(dax.arena, false);
        auto reader = index->CreateReader(nullptr);
        index.reset();
        ASSERT_GT(dax.arena->ReservedBytes(), 0);
        auto* vector = dynamic_cast<IVectorReader*>(reader.get());
        ASSERT_NE(vector, nullptr);
        SearchResult actual;
        vector->Search(query, search, BitsetView{}, actual);
        EXPECT_EQ(actual.seg_offsets_, expected.seg_offsets_);
        ASSERT_EQ(actual.distances_.size(), expected.distances_.size());
        for (size_t i = 0; i < actual.distances_.size(); ++i) {
            EXPECT_NEAR(
                actual.distances_[i],
                expected.distances_[i],
                1e-4f * std::max(1.0f, std::abs(expected.distances_[i])));
        }
        reader.reset();
        EXPECT_EQ(dax.arena->ReservedBytes(), 0);
        storage::DaxArenaTestPeer::SetWritable(dax.arena, true);
    }
}

TEST_P(DaxVectorIndexTest, Float32) {
    const auto& [type, metric] = GetParam();
    CheckLoad<knowhere::fp32>(DataType::VECTOR_FLOAT, type, metric);
}
TEST_P(DaxVectorIndexTest, Float16) {
    const auto& [type, metric] = GetParam();
    CheckLoad<knowhere::fp16>(DataType::VECTOR_FLOAT16, type, metric);
}
TEST_P(DaxVectorIndexTest, BFloat16) {
    const auto& [type, metric] = GetParam();
    CheckLoad<knowhere::bf16>(DataType::VECTOR_BFLOAT16, type, metric);
}
TEST_P(DaxVectorIndexTest, Int8) {
    const auto& [type, metric] = GetParam();
    CheckLoad<knowhere::int8>(DataType::VECTOR_INT8, type, metric);
}

TEST_P(DaxVectorIndexTest, TruncatedPayloadReturnsAllocation) {
    const auto& [type, metric] = GetParam();
    std::vector<knowhere::fp32> values;
    auto data = Build(type, metric, values);
    ASSERT_EQ(data.entries.size(), 1);
    auto& image = data.entries.begin()->second;
    ASSERT_GT(image.size(), 4);
    image.pop_back();
    ScopedDaxArena dax(4 * 1024 * 1024);
    EXPECT_THROW(Load(data, Options(type, metric)), SegcoreError);
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
}

TEST_P(DaxVectorIndexTest, SearchArraysBorrowTheDaxImage) {
    namespace native = faiss::cppcontrib::knowhere;
    const auto& [type, metric] = GetParam();
    std::vector<knowhere::fp32> values;
    auto data = Build(type, metric, values);
    ASSERT_EQ(data.entries.size(), 1);
    const auto& image = data.entries.begin()->second;
    auto arena = storage::DaxArenaTestPeer::Create(4 * 1024 * 1024);
    auto allocation = arena->Allocate(image.size());
    std::memcpy(allocation->Data(), image.data(), image.size());
    faiss::ZeroCopyIOReader source(
        reinterpret_cast<const uint8_t*>(allocation->Data()), image.size());
    const bool ivf = type.starts_with("IVF");
    source.copy_vectors = ivf;
    std::unique_ptr<faiss::Index> index(
        native::read_index(&source, ivf ? native::IO_FLAG_MMAP : 0));
    auto contains = [&](const void* ptr, size_t bytes) {
        return storage::DaxArenaTestPeer::Contains(arena, ptr, bytes);
    };
    if (type == "FLAT") {
        auto* flat = dynamic_cast<faiss::IndexFlat*>(index.get());
        ASSERT_NE(flat, nullptr);
        EXPECT_TRUE(contains(flat->codes.data(), flat->codes.size()));
    } else if (type == "HNSW") {
        auto* hnsw = dynamic_cast<native::IndexHNSW*>(index.get());
        ASSERT_NE(hnsw, nullptr);
        EXPECT_TRUE(contains(hnsw->hnsw.neighbors.data(),
                             hnsw->hnsw.neighbors.size() * sizeof(int32_t)));
        auto* flat = dynamic_cast<faiss::IndexFlat*>(hnsw->storage);
        ASSERT_NE(flat, nullptr);
        EXPECT_TRUE(contains(flat->codes.data(), flat->codes.size()));
    } else {
        auto* native_ivf = dynamic_cast<native::IndexIVF*>(index.get());
        ASSERT_NE(native_ivf, nullptr);
        auto* lists =
            dynamic_cast<native::OnDiskInvertedLists*>(native_ivf->invlists);
        ASSERT_NE(lists, nullptr);
        EXPECT_TRUE(lists->borrowed);
        EXPECT_TRUE(lists->read_only);
        for (size_t i = 0; i < lists->nlist; ++i) {
            EXPECT_TRUE(contains(lists->get_codes(i),
                                 lists->list_size(i) * lists->code_size));
            EXPECT_TRUE(contains(lists->get_ids(i),
                                 lists->list_size(i) * sizeof(faiss::idx_t)));
        }
    }
    index.reset();
    // Destroying the native view must neither unmap nor release the arena.
    EXPECT_EQ(std::memcmp(allocation->Data(), image.data(), image.size()), 0);
    EXPECT_GT(arena->ReservedBytes(), 0);
    allocation.reset();
    EXPECT_EQ(arena->ReservedBytes(), 0);
}
INSTANTIATE_TEST_SUITE_P(
    Dense,
    DaxVectorIndexTest,
    ::testing::Combine(
        ::testing::Values("FLAT", "HNSW", "IVF_FLAT", "IVF_SQ8", "IVF_PQ"),
        ::testing::Values("L2", "IP", "COSINE")));

TEST(DaxVectorIndex, BorrowedReaderRejectsPartialAndOverflowingElements) {
    uint8_t bytes[9]{};
    faiss::ZeroCopyIOReader reader(bytes, sizeof(bytes));
    void* view = nullptr;
    EXPECT_EQ(
        reader.get_data_view(&view, 8, std::numeric_limits<size_t>::max()), 1);
    EXPECT_EQ(view, bytes);
    EXPECT_EQ(reader.rp_, 8);
    EXPECT_EQ(reader.get_data_view(&view, 8, 1), 0);
    EXPECT_EQ(reader.rp_, 8);
    uint64_t output = 42;
    EXPECT_EQ(reader(&output, 8, 1), 0);
    EXPECT_EQ(output, 42);
    EXPECT_EQ(
        reader.get_data_view(&view, std::numeric_limits<size_t>::max(), 2), 0);
    EXPECT_EQ(reader.get_data_view(&view, 0, 1), 1);
    EXPECT_EQ(view, nullptr);
    EXPECT_EQ(reader.rp_, 8);
}

TEST(DaxVectorIndex, CapacityFailurePreservesExistingOwnerAndCanRetry) {
    std::vector<knowhere::fp32> values;
    auto data = Build("FLAT", "L2", values);
    auto options = Options("FLAT", "L2");
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-capacity-XXXXXX",
        "DAX capacity test");
    options.mmap_dir_path = staging->Path();
    ScopedDaxArena dax(256 * 1024);
    auto held = dax.arena->Allocate(dax.arena->Capacity());
    held->Data()[0] = 42;
    try {
        (void)Load(data, options);
        FAIL() << "load exceeded DAX capacity";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), InsufficientResource);
    }
    EXPECT_EQ(held->Data()[0], 42);
    EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
    held.reset();
    auto index = Load(data, options);
    EXPECT_GT(dax.arena->ReservedBytes(), 0);
    index.reset();
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
}

TEST(DaxVectorIndex, DisabledIndexMmapDoesNotReserveDax) {
    std::vector<knowhere::fp32> values;
    auto data = Build("FLAT", "L2", values);
    auto options = Options("FLAT", "L2");
    options.enable_mmap = false;
    ScopedDaxArena dax(4096);
    auto index = Load(data, options);
    auto reader = index->CreateReader(nullptr);
    EXPECT_EQ(reader->Count(), kRows);
    const auto* vector = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vector, nullptr);
    SearchResult result;
    vector->Search(
        GenDataset(1, kDim, values.data()),
        VectorSearchParams{.search_params_ = Parameters("FLAT", "L2"),
                           .metric_type_ = "L2",
                           .topk_ = 4},
        BitsetView{},
        result);
    ASSERT_EQ(result.seg_offsets_.size(), 4);
    EXPECT_EQ(result.seg_offsets_[0], 0);
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
}

TEST(DaxVectorIndex, ConcurrentLoadsAndReplacementRetainReaderGeneration) {
    std::vector<knowhere::fp32> values;
    auto data = Build("FLAT", "L2", values);
    auto options = Options("FLAT", "L2");
    ScopedDaxArena dax(1024 * 1024);
    auto first =
        std::async(std::launch::async, [&] { return Load(data, options); });
    auto second =
        std::async(std::launch::async, [&] { return Load(data, options); });
    auto old_index = first.get();
    auto replacement = second.get();
    const auto both_bytes = dax.arena->ReservedBytes();
    EXPECT_GT(both_bytes, 0);
    auto old_reader = old_index->CreateReader(nullptr);
    EXPECT_EQ(old_reader->Count(), kRows);
    old_index.reset();
    EXPECT_EQ(dax.arena->ReservedBytes(), both_bytes);
    replacement.reset();
    EXPECT_EQ(dax.arena->ReservedBytes(), both_bytes / 2);
    EXPECT_EQ(old_reader->Count(), kRows);
    old_reader.reset();
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
}

TEST(DaxVectorIndex, DaxSelectionBypassesLazyEntryCreation) {
    auto& config = segcore::SegcoreConfig::default_config();
    const bool previous = config.get_lazy_index_slot_enabled();
    auto restore =
        folly::makeGuard([&] { config.set_lazy_index_slot_enabled(previous); });
    config.set_lazy_index_slot_enabled(true);
    segcore::LoadIndexInfo info;
    info.field_id = 101;
    info.field_type = DataType::VECTOR_FLOAT;
    info.enable_mmap = true;
    info.warmup_policy = "disable";
    info.index_params[INDEX_TYPE] = "FLAT";
    EXPECT_TRUE(segcore::CanLazyCreateSealedIndexSlot(info));
    ScopedDaxArena dax(4096);
    EXPECT_FALSE(segcore::CanLazyCreateSealedIndexSlot(info));
    info.index_params[INDEX_TYPE] = "HNSW_SQ";
    EXPECT_TRUE(segcore::CanLazyCreateSealedIndexSlot(info));
    info.index_params[INDEX_TYPE] = "FLAT";
    info.enable_mmap = false;
    EXPECT_TRUE(segcore::CanLazyCreateSealedIndexSlot(info));
}

TEST(DaxVectorIndex, DeferredIteratorRetainsAllocationAfterReaderRelease) {
    std::vector<knowhere::fp32> values;
    auto data = Build("HNSW", "L2", values);
    ScopedDaxArena dax(1024 * 1024);
    auto index = Load(data, Options("HNSW", "L2"));
    auto reader = index->CreateReader(nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    auto iterators = vectors->Iterators(GenDataset(1, kDim, values.data()),
                                        {{"metric_type", "L2"}, {"ef", 64}},
                                        BitsetView{});
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 1);
    auto iterator = std::move(iterators.value().front());
    reader.reset();
    index.reset();
    ASSERT_GT(dax.arena->ReservedBytes(), 0);
    storage::DaxArenaTestPeer::SetWritable(dax.arena, false);
    const auto next = iterator->HasNext();
    ASSERT_TRUE(next.has_value());
    ASSERT_TRUE(next.value());
    const auto hit = iterator->Next();
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit.value().first, 0);
    EXPECT_FLOAT_EQ(hit.value().second, 0);
    iterator.reset();
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
}

TEST(DaxVectorIndex, CorruptImagesDoNotFallBackOrRetainAllocations) {
    std::vector<knowhere::fp32> values;
    auto data = Build("FLAT", "L2", values);
    auto options = Options("FLAT", "L2");
    ScopedDaxArena dax(256 * 1024);
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-corrupt-XXXXXX",
        "DAX corruption test");
    options.mmap_dir_path = staging->Path();
    auto mismatched = options;
    mismatched.params[INDEX_NUM_ROWS_KEY] = kRows + 1;
    EXPECT_THROW(Load(data, mismatched), SegcoreError);
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
    auto truncated = data;
    truncated.entries.begin()->second.resize(8);
    EXPECT_THROW(Load(truncated, options), SegcoreError);
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
    data.entries.begin()->second[0] = 0;
    EXPECT_THROW(Load(data, options), SegcoreError);
    EXPECT_EQ(dax.arena->ReservedBytes(), 0);
    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
}

TEST(DaxVectorIndex, UnsupportedTypeAndRefineUseFileWithFullArena) {
    std::vector<knowhere::fp32> values;
    auto data = Build("HNSW_SQ", "L2", values);
    ASSERT_EQ(std::string(data.entries.at("HNSW_SQ").begin(),
                          data.entries.at("HNSW_SQ").begin() + 4),
              "IxRF");
    auto options = Options("HNSW_SQ", "L2");
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-refine-XXXXXX",
        "DAX fallback test");
    options.mmap_dir_path = staging->Path();
    ScopedDaxArena dax(4096);
    auto held = dax.arena->Allocate(dax.arena->Capacity());
    for (bool async : {false, true}) {
        auto index = Load(data, options, async);
        // A file fallback keeps disabled warmup; selecting backing did not
        // allocate DAX space or materialize the local file.
        EXPECT_FALSE(index->Metadata().count.has_value());
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
        auto reader = index->CreateReader(nullptr);
        const auto* vector = dynamic_cast<const IVectorReader*>(reader.get());
        ASSERT_NE(vector, nullptr);
        SearchResult result;
        vector->Search(GenDataset(1, kDim, values.data()),
                       {.search_params_ = Parameters("HNSW_SQ", "L2"),
                        .metric_type_ = "L2",
                        .topk_ = 4},
                       {},
                       result);
        ASSERT_EQ(result.seg_offsets_.size(), 4);
        EXPECT_EQ(result.seg_offsets_[0], 0);
        EXPECT_FLOAT_EQ(result.distances_[0], 0);
        EXPECT_FALSE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
    }
}

TEST(DaxVectorIndex, NullableUsesFileWithFullArenaAndPreservesPublicIds) {
    std::vector<knowhere::fp32> values;
    auto data = Build("FLAT", "L2", values);
    // Persist a leading NULL: compact native id 0 is public row 1.
    const uint64_t count = kRows + 1;
    data.entries[VALID_DATA_COUNT_KEY].resize(sizeof(count));
    std::memcpy(
        data.entries[VALID_DATA_COUNT_KEY].data(), &count, sizeof(count));
    data.entries[VALID_DATA_KEY] = std::vector<uint8_t>((count + 7) / 8, 0xff);
    data.entries[VALID_DATA_KEY][0] &= ~uint8_t{1};
    auto options = Options("FLAT", "L2");
    options.params["nullable"] = true;
    options.params[INDEX_NUM_ROWS_KEY] = count;
    options.params[ENABLE_MMAP_I2O_MAP] = true;
    options.params[ENABLE_MMAP_O2I_MAP] = true;
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-nullable-XXXXXX",
        "DAX fallback test");
    options.mmap_dir_path = staging->Path();
    ScopedDaxArena dax(4096);
    auto held = dax.arena->Allocate(dax.arena->Capacity());
    for (bool async : {false, true}) {
        auto index = Load(data, options, async);
        auto reader = index->CreateReader(nullptr);
        // Count reports indexed (non-NULL) vectors; result IDs use public rows.
        EXPECT_EQ(reader->Count(), kRows);
        const auto* vector = dynamic_cast<const IVectorReader*>(reader.get());
        ASSERT_NE(vector, nullptr);
        SearchResult result;
        vector->Search(GenDataset(1, kDim, values.data()),
                       {.search_params_ = Parameters("FLAT", "L2"),
                        .metric_type_ = "L2",
                        .topk_ = 4},
                       {},
                       result);
        ASSERT_EQ(result.seg_offsets_.size(), 4);
        EXPECT_EQ(result.seg_offsets_[0], 1);
        EXPECT_FLOAT_EQ(result.distances_[0], 0);
        EXPECT_FALSE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
    }
}

TEST(DaxVectorIndex, SealedLoaderRoutesPersistedArtifactsWithFullArena) {
    auto remote = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-sealed-source-XXXXXX",
        "DAX routing test");
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-sealed-local-XXXXXX",
        "DAX routing test");
    for (const std::string type : {"HNSW_SQ", "HNSW"}) {
        std::vector<float> values;
        auto data = Build(type, "L2", values);
        for (bool async : {false, true}) {
            SCOPED_TRACE(type + (async ? "_async" : "_sync"));
            storage::FileManagerContext context(
                {1, 2, 3, 101},
                {3, 101, 1000, 1},
                std::make_shared<storage::LocalChunkManager>(remote->Path()),
                {});
            context.use_async_load = async;
            storage::V1DiskSink sink(context);
            for (const auto& [name, bytes] : data.entries) {
                sink.WriteEntry(name, bytes.data(), bytes.size());
            }
            const auto stats = sink.Finish();
            segcore::LoadIndexInfo info{};
            info.collection_id = 1;
            info.partition_id = 2;
            info.segment_id = 3;
            info.field_id = 101;
            info.index_id = 1;
            info.index_build_id = 1000;
            info.index_version = 1;
            info.field_type = DataType::VECTOR_FLOAT;
            info.element_type = DataType::NONE;
            info.index_engine_version =
                knowhere::Version::GetCurrentVersion().VersionNumber();
            info.num_rows = kRows;
            info.dim = kDim;
            info.enable_mmap = true;
            info.mmap_dir_path = staging->Path();
            info.warmup_policy = "disable";
            info.index_params = {{INDEX_TYPE, type}, {METRIC_TYPE, "L2"}};
            for (const auto& file : stats.Files()) {
                info.index_files.push_back(file.file_name);
                info.index_size += file.file_size;
            }
            ScopedDaxArena dax(4096);
            auto held = dax.arena->Allocate(dax.arena->Capacity());
            auto config = Parameters(type, "L2");
            config[INDEX_TYPE] = type;
            segcore::SealedIndexLoader loader(
                &info, tracer::TraceContext{}, context, std::move(config));
            if (type == "HNSW") {
                try {
                    (void)loader.CreateIndex(nullptr);
                    FAIL() << "supported DAX load must fail when the arena is "
                              "full";
                } catch (const SegcoreError& error) {
                    EXPECT_EQ(error.get_error_code(), InsufficientResource);
                }
            } else {
                auto index = loader.CreateIndex(nullptr);
                EXPECT_FALSE(index->Metadata().count.has_value());
                auto reader = index->CreateReader(nullptr);
                EXPECT_EQ(reader->Count(), kRows);
            }
            EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
        }
    }
}

class DaxPartitionedIndexTest : public VectorSideInputFixture {};

TEST_F(DaxPartitionedIndexTest, HeaderSelectsFileBeforeDaxAllocation) {
    const auto adapted = AdaptedParams("HNSW");
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const PhysicalInput physical;
    const auto categories = physical.CategoryViews();
    const std::array<VectorScalarFieldGroups, 1> fields{
        VectorScalarFieldGroups{FieldId(kFieldId), categories}};
    auto artifact =
        std::move(*builder).Build({.physical_values = physical.values,
                                   .logical_rows = kRows,
                                   .physical_rows = kRows,
                                   .dim = kDim,
                                   .scalar_fields = fields});
    TestArtifactData data;
    TestArtifactSink sink(data, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    ASSERT_EQ(std::string(data.entries.at("HNSW").begin(),
                          data.entries.at("HNSW").begin() + 4),
              "IHMV");
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-partitioned-XXXXXX",
        "DAX fallback test");
    storage::LoadOptions options;
    options.params = adapted.params;
    // A load must not depend on the builder's optional scalar-field metadata.
    options.params.erase(VEC_OPT_FIELDS);
    options.params.erase(PARTITION_KEY_ISOLATION_KEY);
    options.enable_mmap = true;
    options.mmap_dir_path = staging->Path();
    ScopedDaxArena dax(4096);
    auto held = dax.arena->Allocate(dax.arena->Capacity());
    for (bool async : {false, true}) {
        auto index = Load(data, options, async);
        auto reader = index->CreateReader(nullptr);
        ExpectReaderResults(*reader, "HNSW");
        EXPECT_FALSE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
    }
}

TEST(DaxVectorIndex, EmbeddingListsUseFileWithFullArena) {
    auto adapted = AdaptIndexType(
        {.index_type = "HNSW",
         .field_type = DataType::VECTOR_ARRAY,
         .element_type = DataType::VECTOR_FLOAT,
         .index_engine_version =
             knowhere::Version::GetCurrentVersion().VersionNumber(),
         .params = Parameters("HNSW", knowhere::metric::MAX_SIM)});
    adapted.params[INDEX_NUM_ROWS_KEY] = 3;
    const std::array<size_t, 4> offsets{0, 2, 2, 2};
    const std::vector<float> values(2 * kDim, 1.0f);
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build(
        {.physical_values = values,
         .logical_rows = 3,
         .physical_rows = 2,
         .dim = kDim,
         .embedding_offsets = std::span<const size_t>(offsets)});
    TestArtifactData data;
    TestArtifactSink sink(data, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    storage::LoadOptions options;
    options.params = adapted.params;
    options.enable_mmap = true;
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "dax-embedding-XXXXXX",
        "DAX fallback test");
    options.mmap_dir_path = staging->Path();
    ScopedDaxArena dax(4096);
    auto held = dax.arena->Allocate(dax.arena->Capacity());
    for (bool async : {false, true}) {
        auto index = Load(data, options, async);
        auto reader = index->CreateReader(nullptr);
        const auto* vector = dynamic_cast<const IVectorReader*>(reader.get());
        ASSERT_NE(vector, nullptr);
        const int64_t ids[] = {0, 2};
        const auto [bytes, got_offsets] =
            vector->GetEmbListByIds(GenIdsDataset(2, ids), vector->Metric());
        EXPECT_EQ(got_offsets, (std::vector<size_t>{0, 2, 2}));
        ASSERT_EQ(bytes.size(), values.size() * sizeof(float));
        EXPECT_EQ(std::memcmp(bytes.data(), values.data(), bytes.size()), 0);
        EXPECT_FALSE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(dax.arena->ReservedBytes(), dax.arena->Capacity());
    }
}

TEST(DaxVectorIndex, RealDeviceLoadSearchAndRelease) {
    const char* path = std::getenv("MILVUS_TEST_DAX_DEVICE");
    if (path == nullptr || *path == '\0') {
        GTEST_SKIP()
            << "set MILVUS_TEST_DAX_DEVICE to an exclusively assigned device";
    }
    ScopedDaxArena dax(storage::DaxArena::Open(path));
    for (const std::string type :
         {"FLAT", "HNSW", "IVF_FLAT", "IVF_SQ8", "IVF_PQ"}) {
        SCOPED_TRACE(type);
        std::vector<knowhere::fp32> values;
        auto data = Build(type, "L2", values);
        auto index = Load(data, Options(type, "L2"), true);
        ASSERT_GT(dax.arena->ReservedBytes(), 0);
        auto reader = index->CreateReader(nullptr);
        index.reset();
        auto* vector = dynamic_cast<IVectorReader*>(reader.get());
        ASSERT_NE(vector, nullptr);
        SearchResult result;
        vector->Search(
            GenDataset(1, kDim, values.data()),
            VectorSearchParams{.search_params_ = Parameters(type, "L2"),
                               .metric_type_ = "L2",
                               .topk_ = 4},
            BitsetView{},
            result);
        ASSERT_EQ(result.seg_offsets_.size(), 4);
        EXPECT_GE(result.seg_offsets_[0], 0);
        reader.reset();
        EXPECT_EQ(dax.arena->ReservedBytes(), 0);
    }
}

}  // namespace
}  // namespace milvus::index::test
