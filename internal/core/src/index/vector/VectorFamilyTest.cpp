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

#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>
#include <filesystem>
#include "common/OpContext.h"
#include "storage/artifact/LocalDirectory.h"

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "bitset/bitset.h"
#include "common/Consts.h"
#include "common/Utils.h"
#include "config/ConfigKnowhere.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/test_utils/TestArtifactIO.h"
#include "index/test_utils/VectorSideInputFixture.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorMemBuilder.h"
#include "knowhere/build_scheduler.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/feder/IVFFlat.h"
#include "knowhere/version.h"
#include "segcore/segcore_init_c.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::index::test {
namespace {

constexpr int64_t kRows = 512;
constexpr int64_t kDim = 4;
constexpr int64_t kBinaryDim = 64;
constexpr int64_t kSparseDim = 1024;

struct Profile {
    const char* name;
    IndexType type;
    MetricType metric;
    DataType field;
    int64_t dim;
    knowhere::Json build;
    knowhere::Json search;
};

const std::vector<Profile>&
Profiles() {
    static const std::vector<Profile> profiles{
        {"FloatIdMap",
         knowhere::IndexEnum::INDEX_FAISS_IDMAP,
         "L2",
         DataType::VECTOR_FLOAT,
         kDim,
         {},
         {}},
        {"FloatIVFPQ",
         knowhere::IndexEnum::INDEX_FAISS_IVFPQ,
         "L2",
         DataType::VECTOR_FLOAT,
         kDim,
         {{knowhere::indexparam::NLIST, 16},
          {knowhere::indexparam::M, 4},
          {knowhere::indexparam::NBITS, 8}},
         {{knowhere::indexparam::NPROBE, 4}}},
        {"FloatIVFFlat",
         knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
         "L2",
         DataType::VECTOR_FLOAT,
         kDim,
         {{knowhere::indexparam::NLIST, 16}},
         {{knowhere::indexparam::NPROBE, 4}}},
        {"FloatIVFSQ8",
         knowhere::IndexEnum::INDEX_FAISS_IVFSQ8,
         "L2",
         DataType::VECTOR_FLOAT,
         kDim,
         {{knowhere::indexparam::NLIST, 16}},
         {{knowhere::indexparam::NPROBE, 4}}},
        {"BinaryIVFFlat",
         knowhere::IndexEnum::INDEX_FAISS_BIN_IVFFLAT,
         "JACCARD",
         DataType::VECTOR_BINARY,
         kBinaryDim,
         {{knowhere::indexparam::NLIST, 16}},
         {{knowhere::indexparam::NPROBE, 4}}},
        {"BinaryIdMap",
         knowhere::IndexEnum::INDEX_FAISS_BIN_IDMAP,
         "JACCARD",
         DataType::VECTOR_BINARY,
         kBinaryDim,
         {},
         {}},
        {"SparseInverted",
         knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
         "IP",
         DataType::VECTOR_SPARSE_U32_F32,
         kSparseDim,
         {{knowhere::indexparam::DROP_RATIO_BUILD, 0.0}},
         {}},
        {"SparseWand",
         knowhere::IndexEnum::INDEX_SPARSE_WAND,
         "IP",
         DataType::VECTOR_SPARSE_U32_F32,
         kSparseDim,
         {{knowhere::indexparam::DROP_RATIO_BUILD, 0.0}},
         {}},
        {"FloatHNSW",
         knowhere::IndexEnum::INDEX_HNSW,
         "L2",
         DataType::VECTOR_FLOAT,
         kDim,
         {{knowhere::indexparam::M, 16},
          {knowhere::indexparam::EFCONSTRUCTION, 200}},
         {{knowhere::indexparam::EF, 128}}},
    };
    return profiles;
}

AdaptedIndexType
Adapt(const Profile& profile, int64_t rows = kRows) {
    auto params = profile.build;
    params[METRIC_TYPE] = profile.metric;
    params[DIM_KEY] = profile.dim;
    auto adapted = AdaptIndexType({
        .index_type = profile.type,
        .field_type = profile.field,
        .element_type = DataType::NONE,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = std::move(params),
    });
    adapted.params[INDEX_NUM_ROWS_KEY] = rows;
    return adapted;
}

template <typename T>
IIndexReaderBasePtr
BuildAndLoad(const AdaptedIndexType& adapted,
             VectorBuildInput<T>&& input,
             TestArtifactData& persisted,
             bool mmap = false) {
    auto builder = BuilderRegistry<VectorBuildInput<T>>::Instance().Create(
        adapted.family, adapted.params);
    if (!builder) {
        return nullptr;
    }
    auto artifact = std::move(*builder).Build(std::move(input));
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    options.enable_mmap = mmap;
    options.mmap_dir_path = "/tmp";
    return LoaderRegistry::Instance()
        .Lookup(adapted.family)
        .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
               options,
               milvus::index::test::TestIndexCacheConfig()})
        ->CreateReader(nullptr);
}

using SparseRow = VectorBuildInput<sparse_u32_f32>::value_type;

std::vector<float>
FloatData(int64_t rows = kRows) {
    std::vector<float> values(rows * kDim);
    for (int64_t row = 0; row < rows; ++row) {
        for (int64_t dim = 0; dim < kDim; ++dim) {
            values[row * kDim + dim] =
                static_cast<float>((row * (dim * 73 + 41) + dim * 11) % 997) /
                    997.0F +
                static_cast<float>(row) / static_cast<float>(rows * 10);
        }
    }
    return values;
}

std::vector<bin1>
BinaryData() {
    std::vector<bin1> values(kRows * kBinaryDim / 8);
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = static_cast<bin1>((i * 113 + i / 8 * 17) & 0xff);
    }
    return values;
}

std::vector<SparseRow>
SparseData() {
    std::vector<SparseRow> rows;
    rows.reserve(kRows);
    for (int64_t row = 0; row < kRows; ++row) {
        rows.emplace_back(2);
        rows.back().set_at(0, static_cast<uint32_t>(row), 2.0F);
        rows.back().set_at(1, static_cast<uint32_t>(row + kRows), 1.0F);
    }
    return rows;
}

VectorSearchParams
SearchParams(const Profile& profile, bool range = false) {
    auto params = profile.search;
    params[METRIC_TYPE] = profile.metric;
    if (range) {
        if (profile.field == DataType::VECTOR_SPARSE_U32_F32) {
            params[knowhere::meta::RADIUS] = 0.1;
            params[knowhere::meta::RANGE_FILTER] = 0.2;
        } else {
            params[knowhere::meta::RADIUS] = 0.2;
            params[knowhere::meta::RANGE_FILTER] = 0.1;
        }
    }
    return {.search_params_ = std::move(params),
            .metric_type_ = profile.metric,
            .topk_ = 4};
}

void
CheckQuery(const Profile& profile,
           const IIndexReaderBase& base,
           const IVectorReader& reader,
           const DatasetPtr& query,
           bool range,
           int64_t rows = kRows) {
    EXPECT_EQ(base.Count(), rows);
    EXPECT_EQ(reader.Dim(), profile.dim);
    EXPECT_EQ(reader.Metric(), profile.metric);
    EXPECT_EQ(reader.KnowhereIndexType(), profile.type);
    SearchResult result;
    reader.Search(query, SearchParams(profile, range), BitsetView{}, result);
    EXPECT_EQ(result.total_nq_, 1);
    EXPECT_EQ(result.unity_topK_, 4);
    ASSERT_EQ(result.seg_offsets_.size(), 4);
    ASSERT_EQ(result.distances_.size(), 4);
    if (!range) {
        EXPECT_GE(result.seg_offsets_[0], 0);
        EXPECT_LT(result.seg_offsets_[0], rows);
        if (profile.field == DataType::VECTOR_FLOAT &&
            profile.type != knowhere::IndexEnum::INDEX_FAISS_IVFPQ) {
            EXPECT_EQ(result.seg_offsets_[0], 100);
        }
    }
}

class VectorFamilyTest : public ::testing::TestWithParam<Profile> {};

TEST_P(VectorFamilyTest, QueryAndRangeAfterArtifactLoad) {
    const auto& profile = GetParam();
    auto adapted = Adapt(profile);
    TestArtifactData persisted;
    IIndexReaderBasePtr base;
    DatasetPtr query;
    std::vector<float> dense;
    std::vector<bin1> binary;
    std::vector<SparseRow> sparse;
    if (profile.field == DataType::VECTOR_FLOAT) {
        dense = FloatData();
        base = BuildAndLoad(adapted,
                            VectorBuildInput<float>{.physical_values = dense,
                                                    .logical_rows = kRows,
                                                    .physical_rows = kRows,
                                                    .dim = kDim},
                            persisted);
        query = GenDataset(1, kDim, dense.data() + 100 * kDim);
    } else if (profile.field == DataType::VECTOR_BINARY) {
        binary = BinaryData();
        base = BuildAndLoad(adapted,
                            VectorBuildInput<bin1>{.physical_values = binary,
                                                   .logical_rows = kRows,
                                                   .physical_rows = kRows,
                                                   .dim = kBinaryDim},
                            persisted);
        query = GenDataset(1, kBinaryDim, binary.data() + 100 * kBinaryDim / 8);
    } else {
        sparse = SparseData();
        base = BuildAndLoad(
            adapted,
            VectorBuildInput<sparse_u32_f32>{.physical_values = sparse,
                                             .logical_rows = kRows,
                                             .physical_rows = kRows,
                                             .dim = kSparseDim},
            persisted);
        query = GenDataset(1, kSparseDim, sparse.data() + 100);
        query->SetIsSparse(true);
    }
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    CheckQuery(profile, *base, *reader, query, false);
    if (profile.field != DataType::VECTOR_SPARSE_U32_F32) {
        CheckQuery(profile, *base, *reader, query, true);
    }
    for (const bool async : {false, true}) {
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "vector-cache-XXXXXX",
            "vector cache test");
        storage::LoadOptions options;
        options.params = adapted.params;
        // Old load records may not contain a row count.
        options.params.erase(INDEX_NUM_ROWS_KEY);
        options.mmap_dir_path = staging->Path();
        IndexCacheConfig cache{
            staging->Path(),
            cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                               cachinglayer::CellIdMappingMode::IDENTICAL,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                               true},
            {1024 * 1024, 0},
            {},
            4096};
        auto source = std::make_shared<TestArtifactSource>(
            persisted, storage::Generation::V1V2);
        auto index =
            LoaderRegistry::Instance()
                .Lookup(adapted.family)
                .Load({OpenedIndexSource{LegacyIndexSource{source, async}},
                       options,
                       cache});
        EXPECT_FALSE(index->Metadata().count.has_value());
        folly::CancellationSource cancellation;
        cancellation.requestCancellation();
        OpContext cancelled(cancellation.getToken());
        auto cold = index->CreateReader(&cancelled);
        EXPECT_EQ(cold->ValueType(), base->ValueType());
        const auto* cold_vector =
            dynamic_cast<const IVectorReader*>(cold.get());
        ASSERT_NE(cold_vector, nullptr);
        EXPECT_EQ(cold_vector->Metric(), profile.metric);
        EXPECT_EQ(cold_vector->KnowhereIndexType(), profile.type);
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
        try {
            (void)cold->Count();
            FAIL() << "cancelled cold load unexpectedly succeeded";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        try {
            SearchResult rejected;
            cold_vector->Search(
                query, SearchParams(profile, false), BitsetView{}, rejected);
            FAIL() << "query ignored its reader's cancelled context";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        index->CancelWarmup();
        OpContext ctx;
        cold = index->CreateReader(&ctx);
        index.reset();
        const auto* cached = dynamic_cast<const IVectorReader*>(cold.get());
        ASSERT_NE(cached, nullptr);
        CheckQuery(profile, *cold, *cached, query, false);
    }
}

TEST_P(VectorFamilyTest, MmapCapabilityAndQuery) {
#ifdef __APPLE__
    GTEST_SKIP() << "faiss mapped I/O is unavailable on macOS";
#endif
    const auto& profile = GetParam();
    // The HNSW mmap path only exercised native file mapping with a large
    // payload in the legacy suite; retain that threshold here.
    const int64_t rows =
        profile.type == knowhere::IndexEnum::INDEX_HNSW ? 270000 : kRows;
    auto adapted = Adapt(profile, rows);
    TestArtifactData persisted;
    const bool native_mmap = KnowhereMmapSupported(profile.type);
    IIndexReaderBasePtr base;
    DatasetPtr query;
    std::vector<float> dense;
    std::vector<bin1> binary;
    std::vector<SparseRow> sparse;
    if (profile.field == DataType::VECTOR_FLOAT) {
        dense = FloatData(rows);
        base = BuildAndLoad(adapted,
                            VectorBuildInput<float>{.physical_values = dense,
                                                    .logical_rows = rows,
                                                    .physical_rows = rows,
                                                    .dim = kDim},
                            persisted,
                            native_mmap);
        query = GenDataset(1, kDim, dense.data() + 100 * kDim);
    } else if (profile.field == DataType::VECTOR_BINARY) {
        binary = BinaryData();
        base = BuildAndLoad(adapted,
                            VectorBuildInput<bin1>{.physical_values = binary,
                                                   .logical_rows = kRows,
                                                   .physical_rows = kRows,
                                                   .dim = kBinaryDim},
                            persisted,
                            native_mmap);
        query = GenDataset(1, kBinaryDim, binary.data() + 100 * kBinaryDim / 8);
    } else {
        sparse = SparseData();
        base = BuildAndLoad(
            adapted,
            VectorBuildInput<sparse_u32_f32>{.physical_values = sparse,
                                             .logical_rows = kRows,
                                             .physical_rows = kRows,
                                             .dim = kSparseDim},
            persisted,
            native_mmap);
        query = GenDataset(1, kSparseDim, sparse.data() + 100);
        query->SetIsSparse(true);
    }
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(KnowhereMmapSupported(reader->KnowhereIndexType()), native_mmap);
    CheckQuery(profile, *base, *reader, query, false, rows);
    if (native_mmap) {
        CheckQuery(profile, *base, *reader, query, true, rows);
    }
}

TEST_P(VectorFamilyTest, RawVectorCapabilityAndLogicalIds) {
    const auto& profile = GetParam();
    auto adapted = Adapt(profile);
    TestArtifactData persisted;
    IIndexReaderBasePtr base;
    std::vector<float> dense;
    std::vector<bin1> binary;
    std::vector<SparseRow> sparse;
    if (profile.field == DataType::VECTOR_FLOAT) {
        dense = FloatData();
        base = BuildAndLoad(adapted,
                            VectorBuildInput<float>{.physical_values = dense,
                                                    .logical_rows = kRows,
                                                    .physical_rows = kRows,
                                                    .dim = kDim},
                            persisted);
    } else if (profile.field == DataType::VECTOR_BINARY) {
        binary = BinaryData();
        base = BuildAndLoad(adapted,
                            VectorBuildInput<bin1>{.physical_values = binary,
                                                   .logical_rows = kRows,
                                                   .physical_rows = kRows,
                                                   .dim = kBinaryDim},
                            persisted);
    } else {
        sparse = SparseData();
        base = BuildAndLoad(
            adapted,
            VectorBuildInput<sparse_u32_f32>{.physical_values = sparse,
                                             .logical_rows = kRows,
                                             .physical_rows = kRows,
                                             .dim = kSparseDim},
            persisted);
    }
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(base->Count(), kRows);
    const std::array<int64_t, 3> ids{511, 100, 0};
    const auto id_dataset = GenIdsDataset(ids.size(), ids.data());
    if (!reader->HasRawData()) {
        if (profile.field == DataType::VECTOR_SPARSE_U32_F32) {
            EXPECT_ANY_THROW(
                static_cast<void>(reader->GetSparseVector(id_dataset)));
        } else {
            EXPECT_ANY_THROW(static_cast<void>(reader->GetVector(id_dataset)));
        }
        return;
    }
    if (profile.field == DataType::VECTOR_SPARSE_U32_F32) {
        auto got = reader->GetSparseVector(id_dataset);
        ASSERT_NE(got, nullptr);
        for (size_t i = 0; i < ids.size(); ++i) {
            ASSERT_EQ(got[i].size(), sparse[ids[i]].size());
            for (size_t j = 0; j < got[i].size(); ++j) {
                EXPECT_EQ(got[i][j].id, sparse[ids[i]][j].id);
                EXPECT_FLOAT_EQ(got[i][j].val, sparse[ids[i]][j].val);
            }
        }
    } else {
        auto got = reader->GetVector(id_dataset);
        const size_t row_bytes = profile.field == DataType::VECTOR_BINARY
                                     ? kBinaryDim / 8
                                     : kDim * sizeof(float);
        ASSERT_EQ(got.size(), ids.size() * row_bytes);
        for (size_t i = 0; i < ids.size(); ++i) {
            const auto* expected =
                profile.field == DataType::VECTOR_BINARY
                    ? static_cast<const void*>(binary.data() +
                                               ids[i] * row_bytes)
                    : static_cast<const void*>(dense.data() + ids[i] * kDim);
            EXPECT_EQ(
                std::memcmp(got.data() + i * row_bytes, expected, row_bytes),
                0);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(LegacyVectorFamilies,
                         VectorFamilyTest,
                         ::testing::ValuesIn(Profiles()),
                         [](const ::testing::TestParamInfo<Profile>& info) {
                             return std::string(info.param.name);
                         });

TEST(VectorFamilyEdgeTest, BuildClearsOnlyOwnedTensorViews) {
    const auto adapted = Adapt(Profiles().front());
    const auto values = FloatData();
    for (const bool owned : {false, true}) {
        auto builder =
            BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
                adapted.family, adapted.params);
        ASSERT_NE(builder, nullptr);
        VectorBuildInput<float> input{
            .physical_values = values,
            .logical_rows = kRows,
            .physical_rows = kRows,
            .dim = kDim,
        };
        if (owned) {
            const auto bytes = input.physical_values.size_bytes();
            input.owned_tensor = knowhere::DataSet::AllocateTensor(bytes);
            std::memcpy(input.owned_tensor.get(), values.data(), bytes);
            input.physical_values = {
                reinterpret_cast<const float*>(input.owned_tensor.get()),
                values.size()};
        }

        auto artifact = std::move(*builder).Build(std::move(input));
        ASSERT_NE(artifact, nullptr);
        EXPECT_EQ(input.owned_tensor, nullptr);
        if (owned) {
            EXPECT_EQ(input.physical_values.data(), nullptr);
            EXPECT_TRUE(input.physical_values.empty());
        } else {
            EXPECT_EQ(input.physical_values.data(), values.data());
            EXPECT_EQ(input.physical_values.size(), values.size());
        }
    }
}

TEST(VectorFamilyEdgeTest, RejectsMismatchedTensorBeforeTransfer) {
    const auto adapted = Adapt(Profiles().front());
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const auto values = FloatData();
    VectorBuildInput<float> input{
        .physical_values = values,
        .logical_rows = kRows,
        .physical_rows = kRows,
        .dim = kDim,
        .owned_tensor =
            knowhere::DataSet::AllocateTensor(values.size() * sizeof(float)),
    };
    EXPECT_THROW(std::move(*builder).Build(std::move(input)), SegcoreError);
    EXPECT_NE(input.owned_tensor, nullptr);
    EXPECT_EQ(input.physical_values.data(), values.data());
}

TEST(VectorFamilyEdgeTest, EmptyEmbeddingListsReturnDefaultReservation) {
    auto adapted = AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        .field_type = DataType::VECTOR_ARRAY,
        .element_type = DataType::VECTOR_FLOAT,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = {{METRIC_TYPE, knowhere::metric::MAX_SIM_L2},
                   {DIM_KEY, kDim}},
    });
    adapted.params[INDEX_NUM_ROWS_KEY] = 2;
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    ASSERT_TRUE(builder->TryReserveBuild({0, kDim, 2}));
    auto& scheduler = knowhere::BuildScheduler::Instance();
    EXPECT_FALSE(scheduler.TryReserve());
    const std::array<size_t, 3> offsets{0, 0, 0};
    auto artifact = std::move(*builder).Build(VectorBuildInput<float>{
        .logical_rows = 2,
        .physical_rows = 0,
        .dim = kDim,
        .embedding_offsets = std::span<const size_t>(offsets),
    });
    ASSERT_NE(artifact, nullptr);
    EXPECT_TRUE(scheduler.TryReserve());
}

TEST(VectorFamilyEdgeTest, CachedEmbeddingListsKeepEngineCountAndOffsets) {
    auto adapted = AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_HNSW_SQ,
        .field_type = DataType::VECTOR_ARRAY,
        .element_type = DataType::VECTOR_FLOAT,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = {{METRIC_TYPE, knowhere::metric::MAX_SIM},
                   {DIM_KEY, kDim},
                   {knowhere::indexparam::M, 16},
                   {knowhere::indexparam::REFINE, true},
                   {knowhere::indexparam::REFINE_TYPE, "FLAT"}},
    });
    adapted.params[INDEX_NUM_ROWS_KEY] = 3;
    const std::array<size_t, 4> offsets{0, 2, 2, 2};
    const auto values = FloatData(2);
    TestArtifactData persisted;
    auto resident =
        BuildAndLoad(adapted,
                     VectorBuildInput<float>{
                         .physical_values = values,
                         .logical_rows = 3,
                         .physical_rows = 2,
                         .dim = kDim,
                         .embedding_offsets = std::span<const size_t>(offsets)},
                     persisted);
    ASSERT_NE(resident, nullptr);
    for (const bool async : {false, true}) {
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "vector-array-cache-XXXXXX",
            "vector array cache test");
        storage::LoadOptions options;
        options.params = adapted.params;
        options.mmap_dir_path = staging->Path();
        IndexCacheConfig cache{
            staging->Path(),
            cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                               cachinglayer::CellIdMappingMode::IDENTICAL,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                               true},
            {1024 * 1024, 0},
            {},
            4096};
        auto source = std::make_shared<TestArtifactSource>(
            persisted, storage::Generation::V1V2);
        auto index =
            LoaderRegistry::Instance()
                .Lookup(adapted.family)
                .Load({OpenedIndexSource{LegacyIndexSource{source, async}},
                       options,
                       cache});
        EXPECT_FALSE(index->Metadata().count.has_value());
        OpContext ctx;
        auto reader = index->CreateReader(&ctx);
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(reader->Count(), resident->Count());
        const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
        ASSERT_NE(vectors, nullptr);
        const std::array<int64_t, 2> ids{0, 2};
        const auto [bytes, result_offsets] = vectors->GetEmbListByIds(
            GenIdsDataset(ids.size(), ids.data()), vectors->Metric());
        EXPECT_EQ(result_offsets, (std::vector<size_t>{0, 2, 2}));
        ASSERT_EQ(bytes.size(), values.size() * sizeof(float));
        EXPECT_EQ(std::memcmp(bytes.data(), values.data(), bytes.size()), 0);
    }
}

TEST(VectorFamilyEdgeTest, SparseExplicitAndImplicitEmptyRows) {
    for (const auto& type : {knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                             knowhere::IndexEnum::INDEX_SPARSE_WAND}) {
        Profile profile{"SparseEmpty",
                        type,
                        "IP",
                        DataType::VECTOR_SPARSE_U32_F32,
                        3,
                        {{knowhere::indexparam::DROP_RATIO_BUILD, 0.0}},
                        {}};
        auto adapted = Adapt(profile);
        adapted.params[INDEX_NUM_ROWS_KEY] = 3;
        std::array<SparseRow, 3> rows{SparseRow(2), SparseRow(0), SparseRow(1)};
        rows[0].set_at(0, 1, 1.0F);
        rows[0].set_at(1, 2, 2.0F);
        rows[2].set_at(0, 1, 0.0F);
        TestArtifactData persisted;
        auto base = BuildAndLoad(
            adapted,
            VectorBuildInput<sparse_u32_f32>{.physical_values = rows,
                                             .logical_rows = 3,
                                             .physical_rows = 3,
                                             .dim = 3},
            persisted);
        ASSERT_NE(base, nullptr) << type;
        const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(base->Count(), 3);
        if (!reader->HasRawData()) {
            continue;
        }
        const std::array<int64_t, 3> ids{1, 2, 0};
        auto got =
            reader->GetSparseVector(GenIdsDataset(ids.size(), ids.data()));
        ASSERT_NE(got, nullptr);
        EXPECT_EQ(got[0].size(), 0);
        EXPECT_EQ(got[1].size(), rows[2].size());
        for (size_t i = 0; i < got[1].size(); ++i) {
            EXPECT_EQ(got[1][i].id, rows[2][i].id);
            EXPECT_FLOAT_EQ(got[1][i].val, rows[2][i].val);
        }
        ASSERT_EQ(got[2].size(), 2);
        EXPECT_EQ(got[2][0].id, 1);
        EXPECT_FLOAT_EQ(got[2][1].val, 2.0F);
    }
}

TEST(VectorFamilyEdgeTest, ResolveMRLConfig) {
    const auto disabled = ResolveMRLConfig(Config{}, kDim);
    EXPECT_FALSE(disabled.enabled);

    Config explicitly_disabled{{MRL_DIM_KEY, -1}};
    EXPECT_FALSE(ResolveMRLConfig(explicitly_disabled, kDim).enabled);

    Config enabled{{MRL_DIM_KEY, 2}, {WITH_MRL_REFINE_KEY, true}};
    const auto resolved = ResolveMRLConfig(enabled, kDim);
    EXPECT_TRUE(resolved.enabled);
    EXPECT_EQ(resolved.mrl_dim, 2);
    EXPECT_TRUE(resolved.with_refine);

    Config refine_without_mrl{{WITH_MRL_REFINE_KEY, true}};
    EXPECT_ANY_THROW(ResolveMRLConfig(refine_without_mrl, kDim));
    EXPECT_ANY_THROW(ResolveMRLConfig(enabled, std::nullopt));
}

TEST(VectorFamilyEdgeTest, MRLRefinesWithSourceRowsAfterReload) {
    constexpr int64_t rows = 3;
    constexpr int64_t mrl_dim = 2;
    std::array<float, rows * kDim> values{};
    values[kDim + 2] = 10.0F;
    values[2 * kDim] = 1.0F;
    values[2 * kDim + 1] = 1.0F;
    values[2 * kDim + 2] = 10.0F;
    Profile profile{"MRLIdMap",
                    knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                    "L2",
                    DataType::VECTOR_FLOAT,
                    kDim,
                    {},
                    {}};
    auto adapted = Adapt(profile, rows);
    adapted.params[MRL_DIM_KEY] = mrl_dim;
    adapted.params[WITH_MRL_REFINE_KEY] = true;

    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build(VectorBuildInput<float>{
        .physical_values = values,
        .logical_rows = rows,
        .physical_rows = rows,
        .dim = kDim,
    });
    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();

    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    options.vector_data_view_scope = [&values](milvus::OpContext*) {
        return [&values](size_t id) {
            return static_cast<const void*>(values.data() + id * kDim);
        };
    };
    auto base = LoaderRegistry::Instance()
                    .Lookup(adapted.family)
                    .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                           options,
                           milvus::index::test::TestIndexCacheConfig()})
                    ->CreateReader(nullptr);
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Dim(), kDim);
    EXPECT_FALSE(reader->HasRawData());

    VectorSearchParams search{
        .search_params_ = {{METRIC_TYPE, profile.metric}},
        .metric_type_ = profile.metric,
        .topk_ = 2,
    };
    SearchResult result;
    reader->Search(GenDataset(1, kDim, values.data() + kDim),
                   search,
                   BitsetView{},
                   result);
    ASSERT_EQ(result.seg_offsets_.size(), 2);
    EXPECT_EQ(result.seg_offsets_[0], 1);
    EXPECT_FLOAT_EQ(result.distances_[0], 0.0F);

    const auto previous = milvus::config::KnowhereGetMRLRefineRatio();
    EXPECT_FALSE(
        PrepareVectorSearchParams(
            VectorSearchParams{.metric_type_ = profile.metric, .topk_ = 1})
            .contains(knowhere::indexparam::MRL_REFINE_RATIO));
    search.search_params_[knowhere::indexparam::MRL_REFINE_RATIO] = 99.0f;
    search.search_params_[knowhere::indexparam::REFINE_RATIO] = 4.0f;
    search.topk_ = 1;
    for (float ratio : {1.0f, 2.9f}) {
        EXPECT_EQ(SegcoreSetMRLRefineRatio(ratio).error_code, 0);
        const auto prepared = reader->PrepareSearchParams(search);
        EXPECT_FLOAT_EQ(
            prepared.at(knowhere::indexparam::MRL_REFINE_RATIO).get<float>(),
            ratio);
        EXPECT_FLOAT_EQ(
            prepared.at(knowhere::indexparam::REFINE_RATIO).get<float>(), 4.0f);
        result = SearchResult{};
        reader->Search(GenDataset(1, kDim, values.data() + kDim),
                       search,
                       BitsetView{},
                       result);
        EXPECT_EQ(result.seg_offsets_.size(), 1);
        if (result.seg_offsets_.size() == 1) {
            EXPECT_EQ(result.seg_offsets_[0], ratio == 1.0f ? 0 : 1);
        }
    }
    milvus::config::KnowhereSetMRLRefineRatio(previous);
}

TEST(VectorFamilyEdgeTest, MRLDisablesGlobalRefineCapability) {
    constexpr int64_t rows = 64;
    constexpr int64_t dim = 32;
    constexpr int64_t mrl_dim = 16;
    std::vector<float> values(rows * dim);
    for (int64_t i = 0; i < rows * dim; ++i) {
        values[i] = static_cast<float>(i % 19) * 0.25F;
    }

    auto build_and_load = [&](std::optional<bool> mrl_with_refine) {
        Profile profile{"HnswRabitqRefine",
                        knowhere::IndexEnum::INDEX_HNSW_RABITQ,
                        "L2",
                        DataType::VECTOR_FLOAT,
                        dim,
                        {{knowhere::indexparam::M, 16},
                         {knowhere::indexparam::EFCONSTRUCTION, 64},
                         {knowhere::indexparam::REFINE, true},
                         {knowhere::indexparam::REFINE_TYPE, "FP32"}},
                        {{knowhere::indexparam::EF, 32}}};
        auto adapted = Adapt(profile, rows);
        if (mrl_with_refine.has_value()) {
            adapted.params[MRL_DIM_KEY] = mrl_dim;
            adapted.params[WITH_MRL_REFINE_KEY] = *mrl_with_refine;
        }
        auto builder =
            BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
                adapted.family, adapted.params);
        EXPECT_NE(builder, nullptr);
        auto artifact = std::move(*builder).Build(VectorBuildInput<float>{
            .physical_values = values,
            .logical_rows = rows,
            .physical_rows = rows,
            .dim = dim,
        });
        TestArtifactData persisted;
        TestArtifactSink sink(persisted, storage::Generation::V1V2);
        artifact->Serialize(sink);
        sink.Finish();

        auto source = std::make_shared<TestArtifactSource>(
            persisted, storage::Generation::V1V2);
        storage::LoadOptions options;
        options.params = adapted.params;
        if (mrl_with_refine.value_or(false)) {
            options.vector_data_view_scope = [&values,
                                              dim](milvus::OpContext*) {
                return [&values, dim](size_t id) {
                    return static_cast<const void*>(values.data() + id * dim);
                };
            };
        }
        return LoaderRegistry::Instance()
            .Lookup(adapted.family)
            .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                   options,
                   milvus::index::test::TestIndexCacheConfig()})
            ->CreateReader(nullptr);
    };

    auto plain = build_and_load(std::nullopt);
    const auto* plain_reader = dynamic_cast<const IVectorReader*>(plain.get());
    ASSERT_NE(plain_reader, nullptr);
    ASSERT_TRUE(plain_reader->RefineEnabled());
    const VectorSearchParams base_search{
        .search_params_ = {{knowhere::indexparam::EF, 32}},
        .metric_type_ = "L2",
        .topk_ = 4,
    };
    EXPECT_FALSE(plain_reader->PrepareSearchParams(base_search)
                     .contains(knowhere::indexparam::MRL_REFINE_RATIO));

    for (bool with_refine : {false, true}) {
        SCOPED_TRACE(with_refine ? "with_mrl_refine=true"
                                 : "with_mrl_refine=false");
        auto mrl = build_and_load(with_refine);
        const auto* mrl_reader = dynamic_cast<const IVectorReader*>(mrl.get());
        ASSERT_NE(mrl_reader, nullptr);
        EXPECT_FALSE(mrl_reader->RefineEnabled());
        const auto prepared = mrl_reader->PrepareSearchParams(base_search);
        EXPECT_EQ(prepared.contains(knowhere::indexparam::MRL_REFINE_RATIO),
                  with_refine);
    }
}

TEST(VectorFamilyEdgeTest, MRLIvfPqUsesMrlDimForReserveBuildAndLoad) {
    constexpr int64_t rows = 300;
    constexpr int64_t source_dim = 100;
    constexpr int64_t mrl_dim = 64;
    std::vector<float> values(rows * source_dim);
    for (int64_t row = 0; row < rows; ++row) {
        for (int64_t d = 0; d < source_dim; ++d) {
            values[row * source_dim + d] =
                static_cast<float>((row * 31 + d * 17) % 97) * 0.01F;
        }
    }

    for (bool with_refine : {false, true}) {
        SCOPED_TRACE(with_refine ? "with_mrl_refine=true"
                                 : "with_mrl_refine=false");
        Profile profile{"MrlIvfPqNonDivisibleSourceDim",
                        knowhere::IndexEnum::INDEX_FAISS_IVFPQ,
                        "L2",
                        DataType::VECTOR_FLOAT,
                        source_dim,
                        {{knowhere::indexparam::NLIST, 8},
                         {knowhere::indexparam::M, 16},
                         {knowhere::indexparam::NBITS, 8}},
                        {{knowhere::indexparam::NPROBE, 8}}};
        auto adapted = Adapt(profile, rows);
        adapted.params[MRL_DIM_KEY] = mrl_dim;
        adapted.params[WITH_MRL_REFINE_KEY] = with_refine;

        auto builder =
            BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
                adapted.family, adapted.params);
        ASSERT_NE(builder, nullptr);
        EXPECT_TRUE(
            builder->TryReserveBuild({.rows = rows, .dim = source_dim}));
        auto artifact = std::move(*builder).Build(VectorBuildInput<float>{
            .physical_values = values,
            .logical_rows = rows,
            .physical_rows = rows,
            .dim = source_dim,
        });
        ASSERT_NE(artifact, nullptr);

        TestArtifactData persisted;
        TestArtifactSink sink(persisted, storage::Generation::V1V2);
        artifact->Serialize(sink);
        sink.Finish();

        auto source = std::make_shared<TestArtifactSource>(
            persisted, storage::Generation::V1V2);
        storage::LoadOptions options;
        options.params = adapted.params;
        if (with_refine) {
            options.vector_data_view_scope = [&values](milvus::OpContext*) {
                return [&values](size_t id) {
                    return static_cast<const void*>(values.data() +
                                                    id * source_dim);
                };
            };
        }
        auto loaded =
            LoaderRegistry::Instance()
                .Lookup(adapted.family)
                .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                       options,
                       milvus::index::test::TestIndexCacheConfig()})
                ->CreateReader(nullptr);
        const auto* reader = dynamic_cast<const IVectorReader*>(loaded.get());
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->Dim(), source_dim);
        EXPECT_FALSE(reader->HasRawData());

        VectorSearchParams search{
            .search_params_ = {{knowhere::indexparam::NPROBE, 8}},
            .metric_type_ = "L2",
            .topk_ = 3,
        };
        SearchResult result;
        reader->Search(GenDataset(1, source_dim, values.data()),
                       search,
                       BitsetView{},
                       result);
        ASSERT_EQ(result.seg_offsets_.size(), 3);
        if (with_refine) {
            EXPECT_EQ(result.seg_offsets_[0], 0);
            EXPECT_FLOAT_EQ(result.distances_[0], 0.0F);
        }
    }
}

TEST_F(VectorSideInputFixture, MRLRejectsPartitionKeyIsolationWithTwoGroups) {
    // Requesting partition_key_isolation=true on an active MRL HNSW index
    // must be rejected at builder creation rather than silently dropping
    // SCALAR_INFO inside Knowhere.
    auto isolated = AdaptedParams(knowhere::IndexEnum::INDEX_HNSW);
    isolated.params[MRL_DIM_KEY] = 2;
    try {
        auto builder =
            BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
                isolated.family, isolated.params);
        FAIL() << "MRL builder accepted partition_key_isolation=true";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::Unsupported);
    }

    // Passing two qualifying partition groups via scalar_fields into an MRL
    // memory builder must also be rejected instead of building an un-isolated
    // HNSW graph.
    auto non_isolated = AdaptedParams(knowhere::IndexEnum::INDEX_HNSW);
    non_isolated.params[PARTITION_KEY_ISOLATION_KEY] = false;
    non_isolated.params[MRL_DIM_KEY] = 2;
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        non_isolated.family, non_isolated.params);
    ASSERT_NE(builder, nullptr);

    const PhysicalInput physical;
    const auto categories = physical.CategoryViews();
    const std::array<VectorScalarFieldGroups, 1> scalar_fields{
        VectorScalarFieldGroups{FieldId(kFieldId), categories}};
    try {
        static_cast<void>(std::move(*builder).Build(VectorBuildInput<float>{
            .physical_values = physical.values,
            .logical_rows = kRows,
            .physical_rows = kRows,
            .dim = kDim,
            .scalar_fields = scalar_fields,
        }));
        FAIL() << "MRL build accepted scalar_fields for partition groups";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::Unsupported);
    }
}

TEST(VectorFamilyEdgeTest, KnowhereEngineMoveAssignPreservesMRLState) {
    const auto version = knowhere::Version::GetCurrentVersion().VersionNumber();
    KnowhereEngine target(DataType::VECTOR_FLOAT,
                          DataType::NONE,
                          knowhere::IndexEnum::INDEX_HNSW,
                          "L2",
                          version);
    EXPECT_FALSE(target.IsMRLEnabled());
    EXPECT_FALSE(target.IsMRLRefineEnabled());

    KnowhereEngine mrl_source(DataType::VECTOR_FLOAT,
                              DataType::NONE,
                              knowhere::IndexEnum::INDEX_HNSW,
                              "L2",
                              version);
    ASSERT_TRUE(ConfigureMRL(
        mrl_source, 8, Config{{MRL_DIM_KEY, 4}, {WITH_MRL_REFINE_KEY, true}}));
    ASSERT_TRUE(mrl_source.IsMRLEnabled());
    ASSERT_TRUE(mrl_source.IsMRLRefineEnabled());

    target = std::move(mrl_source);
    EXPECT_TRUE(target.IsMRLEnabled());
    EXPECT_TRUE(target.IsMRLRefineEnabled());
    EXPECT_FALSE(mrl_source.IsMRLEnabled());
    EXPECT_FALSE(mrl_source.IsMRLRefineEnabled());

    KnowhereEngine plain_source(DataType::VECTOR_FLOAT,
                                DataType::NONE,
                                knowhere::IndexEnum::INDEX_HNSW,
                                "L2",
                                version);
    target = std::move(plain_source);
    EXPECT_FALSE(target.IsMRLEnabled());
    EXPECT_FALSE(target.IsMRLRefineEnabled());
}

TEST(VectorFamilyEdgeTest, InterimIVFPQChunksBuildAddAndFilteredSearch) {
    auto values = FloatData();
    Profile profile{"InterimIVFPQ",
                    knowhere::IndexEnum::INDEX_FAISS_IVFPQ,
                    "L2",
                    DataType::VECTOR_FLOAT,
                    kDim,
                    {{knowhere::indexparam::NLIST, 16},
                     {knowhere::indexparam::M, 4},
                     {knowhere::indexparam::NBITS, 8}},
                    {{knowhere::indexparam::NPROBE, 4}}};
    auto adapted = Adapt(profile);
    std::array<std::span<const float>, 2> chunks{
        std::span<const float>(values.data(), 256 * kDim),
        std::span<const float>(values.data() + 256 * kDim, 256 * kDim),
    };
    VectorMemBuilder<float> builder(
        DataType::NONE,
        profile.type,
        profile.metric,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        kDim,
        adapted.params);
    auto artifact = std::move(builder).Build(InterimVectorBuildInput<float>{
        .physical_chunks = chunks,
        .logical_rows = kRows,
        .physical_rows = kRows,
        .dim = kDim,
    });
    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    auto base = LoaderRegistry::Instance()
                    .Lookup(adapted.family)
                    .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                           options,
                           milvus::index::test::TestIndexCacheConfig()})
                    ->CreateReader(nullptr);
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(base->Count(), kRows);
    auto filter = BitsetType(kRows, false);
    for (int64_t row = 0; row < kRows / 2; ++row) {
        filter.set(row);
    }
    SearchResult result;
    reader->Search(GenDataset(1, kDim, values.data()),
                   SearchParams(profile),
                   BitsetView(filter),
                   result);
    ASSERT_EQ(result.seg_offsets_.size(), 4);
    for (auto row : result.seg_offsets_) {
        EXPECT_GE(row, kRows / 2);
        EXPECT_LT(row, kRows);
    }
}

TEST(VectorFamilyEdgeTest, InterimNullableIVFFlatTrainsOnMergedPrefix) {
    auto values = FloatData();
    constexpr int64_t logical_rows = 2 * kRows;
    std::array<bool, logical_rows> valid{};
    for (int64_t i = 1; i < logical_rows; i += 2) {
        valid[i] = true;
    }
    using Chunk = std::span<const float>;
    const Chunk data(values);
    const std::vector<float> first(values.begin(), values.begin() + 100 * kDim);
    const std::array<Chunk, 6> chunks{Chunk{},
                                      first,
                                      Chunk{},
                                      data.subspan(100 * kDim, 100 * kDim),
                                      data.subspan(200 * kDim, 100 * kDim),
                                      data.subspan(300 * kDim)};
    Profile profile{"InterimNullableIVFFlat",
                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                    "L2",
                    DataType::VECTOR_FLOAT,
                    kDim,
                    {{knowhere::indexparam::NLIST, 16}},
                    {}};
    VectorMemBuilder<float> builder(
        DataType::NONE,
        profile.type,
        profile.metric,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        kDim,
        Adapt(profile, logical_rows).params);
    auto artifact = std::move(builder).Build(InterimVectorBuildInput<float>{
        .physical_chunks = chunks,
        .logical_rows = logical_rows,
        .physical_rows = kRows,
        .dim = kDim,
        .parent_validity = ValidityView::FromExpanded(valid.data()),
        .build_threshold = 256,
    });
    auto engine = std::move(*artifact).IntoEngine();
    auto& index = engine.native_index;
    auto result = index.GetIndexMeta(knowhere::Json::object());
    ASSERT_TRUE(result.has_value()) << result.what();
    auto meta = knowhere::Json::parse(result.value()->GetJsonInfo())
                    .get<knowhere::feder::ivfflat::IVFFlatMeta>();
    // MatchNlist caps training at one centroid per 39 rows. Training on
    // 100, 300 or all 512 physical rows produces 2, 7 or 13 lists.
    EXPECT_EQ(meta.GetNlist(), 7);
    EXPECT_EQ(meta.GetNtotal(), kRows);

    // The last training row and first appended row straddle the merge.
    const knowhere::Json search{
        {knowhere::meta::METRIC_TYPE, profile.metric},
        {knowhere::meta::TOPK, 1},
        {knowhere::indexparam::NPROBE, meta.GetNlist()}};
    auto hits = index.Search(
        GenDataset(2, kDim, values.data() + 299 * kDim), search, BitsetView{});
    ASSERT_TRUE(hits.has_value()) << hits.what();
    ASSERT_NE(hits.value()->GetIds(), nullptr);
    EXPECT_EQ(hits.value()->GetIds()[0], 599);
    EXPECT_EQ(hits.value()->GetIds()[1], 601);
}

TEST(VectorFamilyEdgeTest, IVFFlatCCIteratorYieldsOffsetsAndDistances) {
    auto values = FloatData();
    Profile profile{"IVFFlatCC",
                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                    "L2",
                    DataType::VECTOR_FLOAT,
                    kDim,
                    {{knowhere::indexparam::NLIST, 16}},
                    {{knowhere::indexparam::NPROBE, 4}}};
    auto adapted = Adapt(profile);
    TestArtifactData persisted;
    auto base = BuildAndLoad(adapted,
                             VectorBuildInput<float>{.physical_values = values,
                                                     .logical_rows = kRows,
                                                     .physical_rows = kRows,
                                                     .dim = kDim},
                             persisted);
    ASSERT_NE(base, nullptr);
    const auto* reader = dynamic_cast<const IVectorReader*>(base.get());
    ASSERT_NE(reader, nullptr);
    auto query = GenDataset(1, kDim, values.data() + 100 * kDim);
    auto prepared = reader->PrepareSearchParams(SearchParams(profile));
    auto iterators = reader->Iterators(query, prepared, BitsetView{});
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 1);
    auto& iterator = iterators.value()[0];
    size_t visited = 0;
    while (true) {
        auto has_next = iterator->HasNext();
        ASSERT_TRUE(has_next.has_value());
        if (!has_next.value()) {
            break;
        }
        auto next = iterator->Next();
        ASSERT_TRUE(next.has_value());
        const auto [offset, distance] = next.value();
        EXPECT_GE(offset, 0);
        EXPECT_LT(offset, kRows);
        EXPECT_TRUE(std::isfinite(distance));
        EXPECT_GE(distance, 0.0F);
        ++visited;
        ASSERT_LE(visited, static_cast<size_t>(kRows));
    }
    EXPECT_GT(visited, 0);
}

}  // namespace
}  // namespace milvus::index::test
