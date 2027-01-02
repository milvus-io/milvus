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

#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/Utils.h"
#include "common/ValidityView.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/test_utils/TestArtifactIO.h"
#include "index/vector/VectorIndexReader.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "cachinglayer/CacheSlot.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/version.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::index::test {
namespace {

constexpr int64_t kDim = 2;
constexpr int64_t kLogicalRows = 4;

IIndexReaderBasePtr
LoadFloatVectors(VectorBuildInput<float>&& input, bool vector_array) {
    auto adapted = AdaptIndexType({
        .index_type =
            vector_array ? knowhere::IndexEnum::INDEX_HNSW_SQ : "FLAT",
        .field_type =
            vector_array ? DataType::VECTOR_ARRAY : DataType::VECTOR_FLOAT,
        .element_type = vector_array ? DataType::VECTOR_FLOAT : DataType::NONE,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = {{METRIC_TYPE,
                    vector_array ? knowhere::metric::MAX_SIM
                                 : knowhere::metric::L2},
                   {DIM_KEY, kDim}},
    });
    if (vector_array) {
        adapted.params[knowhere::indexparam::M] = 16;
        adapted.params[knowhere::indexparam::REFINE] = true;
        adapted.params[knowhere::indexparam::REFINE_TYPE] = "FLAT";
    }
    adapted.params["nullable"] = true;
    adapted.params[INDEX_NUM_ROWS_KEY] = input.logical_rows;
    auto builder = BuilderRegistry<VectorBuildInput<float>>::Instance().Create(
        adapted.family, adapted.params);
    if (!builder) {
        return nullptr;
    }

    auto artifact = std::move(*builder).Build(std::move(input));
    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();

    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    auto entry = LoaderRegistry::Instance().Lookup(adapted.family);
    return entry
        .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
               options,
               milvus::index::test::TestIndexCacheConfig()})
        ->CreateReader(nullptr);
}

IIndexReaderBasePtr
OpenFloatVectors(bool all_null) {
    const std::array<bool, kLogicalRows> valid =
        all_null ? std::array<bool, kLogicalRows>{false, false, false, false}
                 : std::array<bool, kLogicalRows>{true, false, true, true};
    const std::vector<float> values =
        all_null ? std::vector<float>{}
                 : std::vector<float>{0.0F, 0.0F, 3.0F, 3.0F, 9.0F, 9.0F};
    VectorBuildInput<float> input{
        .physical_values = values,
        .logical_rows = kLogicalRows,
        .physical_rows = all_null ? 0 : 3,
        .dim = kDim,
        .parent_validity = ValidityView::FromExpanded(valid.data()),
    };
    return LoadFloatVectors(std::move(input), false);
}

TEST(VectorIndexCacheTest, IteratorPinsExactEngineUntilReleased) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    IndexCacheConfig config{
        "vector-engine-lifetime-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        4096};
    int loads = 0;
    auto load =
        [&](OpContext*) -> folly::coro::Task<std::unique_ptr<KnowhereEngine>> {
        ++loads;
        auto engine = std::make_unique<KnowhereEngine>(
            DataType::VECTOR_FLOAT,
            DataType::NONE,
            knowhere::IndexEnum::INDEX_HNSW,
            knowhere::metric::L2,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            false);
        engine->SetDim(kDim);
        const std::array<float, 6> rows{0, 0, 1, 1, 2, 2};
        const knowhere::Json params{
            {"metric_type", "L2"}, {"M", 16}, {"efConstruction", 64}};
        EXPECT_EQ(
            engine->native_index.Build(
                knowhere::GenDataSet(3, kDim, rows.data()), params, false),
            knowhere::Status::success);
        co_return engine;
    };
    std::weak_ptr<cachinglayer::CacheSlot<KnowhereEngine>> slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<cachinglayer::CacheSlot<KnowhereEngine>>(
            std::make_unique<SingleCellIndexStorageTranslator<KnowhereEngine>>(
                config, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return std::make_shared<VectorIndex>(slot,
                                             DataType::VECTOR_FLOAT,
                                             knowhere::IndexEnum::INDEX_HNSW,
                                             knowhere::metric::L2);
    };
    auto index = make_index();
    OpContext ctx;
    auto reader = index->CreateReader(&ctx);
    EXPECT_EQ(loads, 0);
    EXPECT_EQ(reader->Count(), 3);
    EXPECT_EQ(loads, 1);
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    reader.reset();
    EXPECT_TRUE(slot_lifetime.expired());
    index = make_index();
    reader = index->CreateReader(&ctx);
    const auto* vector = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vector, nullptr);
    reader->Prefetch();
    EXPECT_EQ(loads, 2);
    const auto scanned_bytes = ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned_bytes, 0);
    reader->Prefetch();
    EXPECT_EQ(loads, 2);
    const std::array<float, 2> query{0, 0};
    auto iterators = vector->Iterators(GenDataset(1, kDim, query.data()),
                                       {{"metric_type", "L2"}, {"ef", 64}},
                                       BitsetView{});
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 1);
    EXPECT_EQ(loads, 2);
    EXPECT_EQ(ctx.storage_usage.scanned_total_bytes.load(), scanned_bytes);
    index.reset();
    reader.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    const auto has_next = iterators.value().front()->HasNext();
    ASSERT_TRUE(has_next.has_value());
    ASSERT_TRUE(has_next.value());
    auto hit = iterators.value().front()->Next();
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit.value().first, 0);
    iterators.value().clear();
    EXPECT_TRUE(slot_lifetime.expired());
}

TEST(VectorIndexOwnershipTest, IteratorRetainsEngineAfterReadersAreReleased) {
    KnowhereEngine engine(
        DataType::VECTOR_FLOAT,
        DataType::NONE,
        knowhere::IndexEnum::INDEX_HNSW,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        false);
    engine.SetDim(kDim);
    const std::array<float, 6> rows{0, 0, 1, 1, 2, 2};
    const knowhere::Json config{
        {"metric_type", "L2"}, {"M", 16}, {"efConstruction", 64}};
    ASSERT_EQ(engine.native_index.Build(
                  knowhere::GenDataSet(3, kDim, rows.data()), config, false),
              knowhere::Status::success);
    auto owned_engine =
        std::make_shared<const KnowhereEngine>(std::move(engine));
    std::weak_ptr<const KnowhereEngine> lifetime = owned_engine;
    auto index = std::make_shared<VectorIndex>(std::move(owned_engine));
    auto first = index->CreateReader(nullptr);
    auto second = index->CreateReader(nullptr);
    EXPECT_NE(first.get(), second.get());
    EXPECT_EQ(index->Metadata().count, 3);
    const auto* vectors = dynamic_cast<const IVectorReader*>(second.get());
    ASSERT_NE(vectors, nullptr);
    const std::array<float, 2> query{0, 0};
    auto iterators = vectors->Iterators(GenDataset(1, kDim, query.data()),
                                        {{"metric_type", "L2"}, {"ef", 64}},
                                        BitsetView{});
    ASSERT_TRUE(iterators.has_value()) << iterators.what();
    ASSERT_EQ(iterators.value().size(), 1);
    auto iterator = std::move(iterators.value().front());
    ASSERT_NE(iterator, nullptr);
    index.reset();
    first.reset();
    second.reset();
    EXPECT_FALSE(lifetime.expired());
    const auto has_next = iterator->HasNext();
    ASSERT_TRUE(has_next.has_value());
    ASSERT_TRUE(has_next.value());
    const auto hit = iterator->Next();
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit.value().first, 0);
    EXPECT_FLOAT_EQ(hit.value().second, 0);
    iterator.reset();
    EXPECT_TRUE(lifetime.expired());
}

TEST(VectorReaderContractTest, SearchAndRetrievalUseLogicalRowIds) {
    auto reader = OpenFloatVectors(false);
    ASSERT_NE(reader, nullptr);
    const auto& base = *reader;
    const auto* vectors = dynamic_cast<const IVectorReader*>(&base);
    ASSERT_NE(vectors, nullptr);

    EXPECT_EQ(base.CoordDomain(), Domain::Row);
    EXPECT_EQ(base.ValueType(), DataType::VECTOR_FLOAT);
    EXPECT_EQ(base.Count(), 3);
    EXPECT_EQ(vectors->Dim(), kDim);
    EXPECT_EQ(vectors->Metric(), "L2");
    EXPECT_FALSE(vectors->KnowhereIndexType().empty());
    const bool refine_enabled = vectors->RefineEnabled();
    EXPECT_TRUE(vectors->HasValidData());
    EXPECT_EQ(vectors->ValidCount(), 3);
    for (int64_t row = 0; row < kLogicalRows; ++row) {
        EXPECT_EQ(vectors->IsRowValid(row), row != 1) << "row=" << row;
    }

    const std::array<float, kDim> query{0.0F, 0.0F};
    const VectorSearchParams params{
        .search_params_ = knowhere::Json::object(),
        .metric_type_ = vectors->Metric(),
        .topk_ = 3,
    };
    const auto prepared = vectors->PrepareSearchParams(params);
    EXPECT_TRUE(prepared.is_object());
    const auto dataset = GenDataset(1, kDim, query.data());
    auto iterators = vectors->Iterators(dataset, prepared, BitsetView{});
    if (iterators.has_value()) {
        EXPECT_EQ(iterators.value().size(), 1);
    } else {
        EXPECT_EQ(iterators.error(), knowhere::Status::not_implemented);
    }
    const int64_t refine_id = 2;
    auto refined =
        vectors->CalcDistByIDs(dataset, BitsetView{}, &refine_id, 1, false);
    if (refined.has_value()) {
        EXPECT_EQ(refined.value()->GetRows(), 1);
    } else {
        EXPECT_FALSE(refine_enabled);
        EXPECT_EQ(refined.error(), knowhere::Status::not_implemented);
    }
    SearchResult result;
    vectors->Search(
        GenDataset(1, kDim, query.data()), params, BitsetView{}, result);
    ASSERT_EQ(result.seg_offsets_.size(), 3);
    ASSERT_EQ(result.distances_.size(), 3);
    EXPECT_EQ(result.total_nq_, 1);
    EXPECT_EQ(result.unity_topK_, 3);
    EXPECT_EQ(result.seg_offsets_[0], 0);
    EXPECT_EQ(result.seg_offsets_[1], 2);
    EXPECT_EQ(result.seg_offsets_[2], 3);
    EXPECT_FLOAT_EQ(result.distances_[0], 0.0F);
    VectorSearchParams zero_topk = params;
    zero_topk.topk_ = 0;
    SearchResult invalid_result;
    EXPECT_ANY_THROW(
        vectors->Search(dataset, zero_topk, BitsetView{}, invalid_result));
    EXPECT_ANY_THROW(vectors->Search(
        GenDataset(1, 1, query.data()), params, BitsetView{}, invalid_result));

    const std::array<uint8_t, 1> excluded{1U};
    SearchResult filtered;
    vectors->Search(GenDataset(1, kDim, query.data()),
                    params,
                    BitsetView(excluded.data(), kLogicalRows),
                    filtered);
    ASSERT_EQ(filtered.seg_offsets_.size(), 3);
    EXPECT_EQ(filtered.seg_offsets_[0], 2);
    EXPECT_EQ(filtered.seg_offsets_[1], 3);
    EXPECT_EQ(filtered.seg_offsets_[2], INVALID_SEG_OFFSET);

    ASSERT_TRUE(vectors->HasRawData());
    EXPECT_TRUE(vectors->GetVector(GenIdsDataset(0, nullptr)).empty());
    const int64_t logical_id = 2;
    auto raw = vectors->GetVector(GenIdsDataset(1, &logical_id));
    ASSERT_EQ(raw.size(), kDim * sizeof(float));
    std::array<float, kDim> decoded{};
    std::memcpy(decoded.data(), raw.data(), raw.size());
    EXPECT_EQ(decoded, (std::array<float, kDim>{3.0F, 3.0F}));
    EXPECT_ANY_THROW(static_cast<void>(
        vectors->GetSparseVector(GenIdsDataset(1, &logical_id))));
    EXPECT_ANY_THROW(static_cast<void>(
        vectors->GetEmbListByIds(GenIdsDataset(1, &logical_id), "L2")));
    reader.reset();
    std::array<float, kDim> after_close{};
    std::memcpy(after_close.data(), raw.data(), raw.size());
    EXPECT_EQ(after_close, (std::array<float, kDim>{3.0F, 3.0F}));
}

TEST(VectorReaderContractTest, ValidityIntersectionsPreserveBitmapWindows) {
    const std::array<bool, 10> valid{
        true, false, true, true, false, true, false, true, true, false};
    const std::vector<float> values(6 * kDim, 1.0F);
    auto reader = LoadFloatVectors(
        {.physical_values = values,
         .logical_rows = 10,
         .physical_rows = 6,
         .dim = kDim,
         .parent_validity = ValidityView::FromExpanded(valid.data())},
        false);
    ASSERT_NE(reader, nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    BitsetType range(24, true);
    vectors->ApplyValidDataByRange(-2, 14, range.view(3, 14));
    EXPECT_EQ(range.data()[0] & 0xffffff, 0xfe35a7);
    const int64_t ids[] = {-1, 8, 1, 2, 2, 10, 9, 0};
    BitsetType output(8, false);
    output.data()[0] = 0x55;
    vectors->ApplyValidDataByOffsets(ids, 8, output.view());
    EXPECT_EQ(output.data()[0], 0x10);
    EXPECT_FALSE(vectors->IsRowValid(-1));
    EXPECT_FALSE(vectors->IsRowValid(10));
}

TEST(VectorReaderContractTest, ValidityKeepsFrozenGrowingPrefixAfterAppend) {
    KnowhereEngine engine(
        DataType::VECTOR_FLOAT,
        DataType::NONE,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        false);
    engine.SetDim(kDim);
    const std::array<float, 4> initial{0, 0, 1, 1};
    const uint8_t initial_validity = 0x05;
    auto dataset = knowhere::GenDataSet(2, kDim, initial.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidBitmap(&initial_validity, 3));
    knowhere::BuildOptions options;
    options.growing = true;
    const knowhere::Json config{{"metric_type", "L2"}};
    ASSERT_EQ(engine.native_index.Build(dataset, config, false, options),
              knowhere::Status::success);
    VectorIndexReader frozen(engine, 3, 2, knowhere::Json::object());

    const std::array<float, 2> appended{2, 2};
    const uint8_t appended_validity = 0x01;
    dataset = knowhere::GenDataSet(1, kDim, appended.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidBitmap(&appended_validity, 2));
    ASSERT_EQ(engine.native_index.Add(dataset, config, false),
              knowhere::Status::success);
    EXPECT_TRUE(engine.native_index.IsRowValid(3).value());
    EXPECT_EQ(frozen.ValidCount(), 2);
    EXPECT_TRUE(frozen.IsRowValid(2));
    EXPECT_FALSE(frozen.IsRowValid(3));
    BitsetType range(8, true);
    frozen.ApplyValidDataByRange(0, 5, range.view(0, 5));
    EXPECT_EQ(range.data()[0] & 0xff, 0xe5);
    const int64_t ids[] = {3, 2, -1, 0, 4};
    BitsetType offsets(8, true);
    frozen.ApplyValidDataByOffsets(ids, 5, offsets.view(0, 5));
    EXPECT_EQ(offsets.data()[0] & 0xff, 0xea);
}

TEST(VectorReaderContractTest, AllNullRowsRemainInLogicalValidityDomain) {
    auto reader = OpenFloatVectors(true);
    ASSERT_NE(reader, nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    EXPECT_EQ(reader->Count(), 0);
    EXPECT_TRUE(vectors->HasValidData());
    EXPECT_EQ(vectors->ValidCount(), 0);
    EXPECT_TRUE(vectors->GetVector(GenIdsDataset(0, nullptr)).empty());
    for (int64_t row = 0; row < kLogicalRows; ++row) {
        EXPECT_FALSE(vectors->IsRowValid(row));
    }
    const std::array<float, kDim> query{0.0F, 0.0F};
    const VectorSearchParams params{
        .search_params_ = knowhere::Json::object(),
        .metric_type_ = vectors->Metric(),
        .topk_ = 2,
    };
    SearchResult result;
    vectors->Search(
        GenDataset(1, kDim, query.data()), params, BitsetView{}, result);
    ASSERT_EQ(result.seg_offsets_.size(), 2);
    EXPECT_EQ(result.seg_offsets_[0], INVALID_SEG_OFFSET);
    EXPECT_EQ(result.seg_offsets_[1], INVALID_SEG_OFFSET);
    const int64_t invalid_id = 0;
    EXPECT_ANY_THROW(
        static_cast<void>(vectors->GetVector(GenIdsDataset(1, &invalid_id))));
    const auto iterators =
        vectors->Iterators(GenDataset(1, kDim, query.data()),
                           vectors->PrepareSearchParams(params),
                           BitsetView{});
    ASSERT_TRUE(iterators.has_value());
    ASSERT_EQ(iterators.value().size(), 1);
}

TEST(VectorReaderContractTest, EmbeddingListRetrievalKeepsTerminalOffset) {
    const std::array<bool, 3> valid{true, false, true};
    const std::array<size_t, 3> offsets{0, 2, 2};
    const std::vector<float> values{1.0F, 2.0F, 3.0F, 4.0F};
    VectorBuildInput<float> input{
        .physical_values = values,
        .logical_rows = 3,
        .physical_rows = 2,
        .dim = kDim,
        .parent_validity = ValidityView::FromExpanded(valid.data()),
        .embedding_offsets = std::span<const size_t>(offsets),
    };
    auto reader = LoadFloatVectors(std::move(input), true);
    ASSERT_NE(reader, nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    EXPECT_EQ(reader->CoordDomain(), Domain::Row);
    EXPECT_EQ(vectors->ValidCount(), 2);
    EXPECT_TRUE(vectors->IsRowValid(0));
    EXPECT_FALSE(vectors->IsRowValid(1));
    EXPECT_TRUE(vectors->IsRowValid(2));

    const std::array<int64_t, 2> ids{0, 2};
    const auto [bytes, result_offsets] = vectors->GetEmbListByIds(
        GenIdsDataset(ids.size(), ids.data()), vectors->Metric());
    EXPECT_EQ(result_offsets, (std::vector<size_t>{0, 2, 2}));
    ASSERT_EQ(bytes.size(), values.size() * sizeof(float));
    EXPECT_EQ(std::memcmp(bytes.data(), values.data(), bytes.size()), 0);
    const auto [empty_bytes, empty_offsets] =
        vectors->GetEmbListByIds(GenIdsDataset(0, nullptr), vectors->Metric());
    EXPECT_TRUE(empty_bytes.empty());
    EXPECT_EQ(empty_offsets, (std::vector<size_t>{0}));
    const int64_t missing_id = 3;
    EXPECT_ANY_THROW(static_cast<void>(vectors->GetEmbListByIds(
        GenIdsDataset(1, &missing_id), vectors->Metric())));
}

TEST(VectorReaderContractTest,
     EmptyValidEmbeddingListsHaveLogicalIdsWithoutVectors) {
    const std::array<bool, 3> valid{true, false, true};
    const std::array<size_t, 3> offsets{0, 0, 0};
    const std::vector<float> values;
    VectorBuildInput<float> input{
        .physical_values = values,
        .logical_rows = 3,
        .physical_rows = 0,
        .dim = kDim,
        .parent_validity = ValidityView::FromExpanded(valid.data()),
        .embedding_offsets = std::span<const size_t>(offsets),
    };
    auto reader = LoadFloatVectors(std::move(input), true);
    ASSERT_NE(reader, nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    EXPECT_EQ(reader->Count(), 0);
    EXPECT_TRUE(vectors->HasValidData());
    EXPECT_EQ(vectors->ValidCount(), 2);
    EXPECT_TRUE(vectors->IsRowValid(0));
    EXPECT_FALSE(vectors->IsRowValid(1));
    EXPECT_TRUE(vectors->IsRowValid(2));

    const std::array<int64_t, 2> valid_ids{2, 0};
    const auto [bytes, result_offsets] = vectors->GetEmbListByIds(
        GenIdsDataset(valid_ids.size(), valid_ids.data()), vectors->Metric());
    EXPECT_TRUE(bytes.empty());
    EXPECT_EQ(result_offsets, (std::vector<size_t>{0, 0, 0}));
    const int64_t null_id = 1;
    EXPECT_ANY_THROW(static_cast<void>(vectors->GetEmbListByIds(
        GenIdsDataset(1, &null_id), vectors->Metric())));
    const int64_t out_of_range_id = 3;
    EXPECT_ANY_THROW(static_cast<void>(vectors->GetEmbListByIds(
        GenIdsDataset(1, &out_of_range_id), vectors->Metric())));
}

TEST(VectorReaderContractTest, SparseRetrievalRespectsRuntimeCapability) {
    auto adapted = AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
        .field_type = DataType::VECTOR_SPARSE_U32_F32,
        .element_type = DataType::NONE,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = {{METRIC_TYPE, "IP"}, {DIM_KEY, 8}},
    });
    adapted.params[INDEX_NUM_ROWS_KEY] = 2;
    auto builder =
        BuilderRegistry<VectorBuildInput<sparse_u32_f32>>::Instance().Create(
            adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    using SparseRow = VectorBuildInput<sparse_u32_f32>::value_type;
    std::array<SparseRow, 2> rows{SparseRow(1), SparseRow(1)};
    rows[0].set_at(0, 1, 2.0F);
    rows[1].set_at(0, 3, 4.0F);
    VectorBuildInput<sparse_u32_f32> input{
        .physical_values = rows,
        .logical_rows = 2,
        .physical_rows = 2,
        .dim = 8,
    };
    auto artifact = std::move(*builder).Build(std::move(input));
    ASSERT_NE(artifact, nullptr);
    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    auto reader =
        LoaderRegistry::Instance()
            .Lookup(adapted.family)
            .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                   options,
                   milvus::index::test::TestIndexCacheConfig()})
            ->CreateReader(nullptr);
    ASSERT_NE(reader, nullptr);
    const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
    ASSERT_NE(vectors, nullptr);
    EXPECT_EQ(reader->Count(), 2);
    EXPECT_FALSE(vectors->HasValidData());
    EXPECT_TRUE(vectors->IsRowValid(0));
    EXPECT_TRUE(vectors->IsRowValid(1));
    const std::array<int64_t, 2> ids{1, 0};
    EXPECT_ANY_THROW(
        static_cast<void>(vectors->GetVector(GenIdsDataset(1, ids.data()))));
    if (vectors->HasRawData()) {
        EXPECT_FALSE(vectors->GetSparseVector(GenIdsDataset(0, nullptr)));
        auto retrieved = vectors->GetSparseVector(GenIdsDataset(2, ids.data()));
        ASSERT_NE(retrieved, nullptr);
        ASSERT_EQ(retrieved[0].size(), 1);
        ASSERT_EQ(retrieved[1].size(), 1);
        EXPECT_EQ(retrieved[0][0].id, 3);
        EXPECT_FLOAT_EQ(retrieved[0][0].val, 4.0F);
        EXPECT_EQ(retrieved[1][0].id, 1);
        EXPECT_FLOAT_EQ(retrieved[1][0].val, 2.0F);
        reader.reset();
        EXPECT_EQ(retrieved[0][0].id, 3);
    } else {
        EXPECT_ANY_THROW(static_cast<void>(
            vectors->GetSparseVector(GenIdsDataset(2, ids.data()))));
    }
}

TEST(VectorReaderContractTest, AllNullSparseIndexAcceptsEmptyRetrieval) {
    auto adapted = AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
        .field_type = DataType::VECTOR_SPARSE_U32_F32,
        .element_type = DataType::NONE,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = {{METRIC_TYPE, "IP"}, {DIM_KEY, 8}},
    });
    adapted.params["nullable"] = true;
    adapted.params[INDEX_NUM_ROWS_KEY] = kLogicalRows;
    auto builder =
        BuilderRegistry<VectorBuildInput<sparse_u32_f32>>::Instance().Create(
            adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const std::array<bool, kLogicalRows> valid{};
    VectorBuildInput<sparse_u32_f32> input{
        .physical_values = {},
        .logical_rows = kLogicalRows,
        .physical_rows = 0,
        .dim = 8,
        .parent_validity = ValidityView::FromExpanded(valid.data()),
    };
    auto artifact = std::move(*builder).Build(std::move(input));
    TestArtifactData persisted;
    TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    sink.Finish();
    auto source = std::make_shared<TestArtifactSource>(
        persisted, storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = adapted.params;
    auto check_loaded = [&](int64_t expected_dim) {
        SCOPED_TRACE(options.params.dump());
        auto reader =
            LoaderRegistry::Instance()
                .Lookup(adapted.family)
                .Load({OpenedIndexSource{LegacyIndexSource{source, false}},
                       options,
                       milvus::index::test::TestIndexCacheConfig()})
                ->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        const auto* vectors = dynamic_cast<const IVectorReader*>(reader.get());
        ASSERT_NE(vectors, nullptr);
        EXPECT_EQ(vectors->Dim(), expected_dim);
        EXPECT_TRUE(vectors->HasValidData());
        EXPECT_EQ(vectors->ValidCount(), 0);
        EXPECT_EQ(vectors->GetSparseVector(GenIdsDataset(0, nullptr)), nullptr);
        const int64_t null_id = 0;
        EXPECT_ANY_THROW(static_cast<void>(
            vectors->GetSparseVector(GenIdsDataset(1, &null_id))));
    };
    check_loaded(8);
    options.params[DIM_KEY] = -1;
    check_loaded(0);
    options.params.erase(DIM_KEY);
    check_loaded(0);
}

TEST(VectorReaderContractTest,
     IsDiskIndexReflectsActualIndexTypeAcrossBackends) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    IndexCacheConfig config{
        "vector-is-disk-index-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        4096};
    int loads = 0;
    auto load =
        [&](OpContext*) -> folly::coro::Task<std::unique_ptr<KnowhereEngine>> {
        ++loads;
        co_return nullptr;
    };
    auto make_reader = [&](const IndexType& index_type,
                           std::optional<uint32_t> disk_ann_beamwidth,
                           DataType physical_type = DataType::VECTOR_FLOAT,
                           const MetricType& metric = knowhere::metric::L2) {
        auto slot = std::make_shared<cachinglayer::CacheSlot<KnowhereEngine>>(
            std::make_unique<SingleCellIndexStorageTranslator<KnowhereEngine>>(
                config, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        auto index = std::make_shared<VectorIndex>(
            slot, physical_type, index_type, metric, disk_ann_beamwidth);
        return index->CreateReader(nullptr);
    };

    // Memory-resident indexes routed through VectorDiskLoader via
    // knowhere::UseDiskLoad carry a disk_ann_beamwidth (Backend::Disk) for
    // file-backed deserialization, but must not be classified as disk indexes.
    for (const auto& mem_type :
         {knowhere::IndexEnum::INDEX_HNSW,
          knowhere::IndexEnum::INDEX_CARDINAL_TIERED,
          knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_TIERED}) {
        for (const auto& beamwidth : {std::optional<uint32_t>{std::nullopt},
                                      std::optional<uint32_t>{8}}) {
            auto reader = make_reader(mem_type, beamwidth);
            const auto* vector =
                dynamic_cast<const IVectorReader*>(reader.get());
            ASSERT_NE(vector, nullptr);
            EXPECT_EQ(vector->KnowhereIndexType(), mem_type);
            EXPECT_FALSE(vector->IsDiskIndex())
                << "index_type=" << mem_type
                << ", has_beamwidth=" << beamwidth.has_value();
        }
    }

    for (const auto& disk_type : {knowhere::IndexEnum::INDEX_DISKANN,
                                  knowhere::IndexEnum::INDEX_AISAQ}) {
        for (const auto& beamwidth : {std::optional<uint32_t>{std::nullopt},
                                      std::optional<uint32_t>{8}}) {
            auto reader = make_reader(disk_type, beamwidth);
            const auto* vector =
                dynamic_cast<const IVectorReader*>(reader.get());
            ASSERT_NE(vector, nullptr);
            EXPECT_EQ(vector->KnowhereIndexType(), disk_type);
            EXPECT_TRUE(vector->IsDiskIndex())
                << "index_type=" << disk_type
                << ", has_beamwidth=" << beamwidth.has_value();
        }
    }

    for (const auto& beamwidth :
         {std::optional<uint32_t>{std::nullopt}, std::optional<uint32_t>{8}}) {
        auto minhash_reader =
            make_reader(knowhere::IndexEnum::INDEX_MINHASH_LSH,
                        beamwidth,
                        DataType::VECTOR_BINARY,
                        knowhere::metric::MHJACCARD);
        const auto* minhash_vector =
            dynamic_cast<const IVectorReader*>(minhash_reader.get());
        ASSERT_NE(minhash_vector, nullptr);
        EXPECT_EQ(minhash_vector->KnowhereIndexType(),
                  knowhere::IndexEnum::INDEX_MINHASH_LSH);
        EXPECT_TRUE(minhash_vector->IsDiskIndex())
            << "has_beamwidth=" << beamwidth.has_value();
    }

    // Empty index_type falls back to backend_ == Backend::Disk.
    {
        auto empty_mem = make_reader("", std::nullopt);
        const auto* empty_mem_vec =
            dynamic_cast<const IVectorReader*>(empty_mem.get());
        ASSERT_NE(empty_mem_vec, nullptr);
        EXPECT_FALSE(empty_mem_vec->IsDiskIndex());

        auto empty_disk = make_reader("", std::optional<uint32_t>{8});
        const auto* empty_disk_vec =
            dynamic_cast<const IVectorReader*>(empty_disk.get());
        ASSERT_NE(empty_disk_vec, nullptr);
        EXPECT_TRUE(empty_disk_vec->IsDiskIndex());
    }

    // IsDiskIndex() must read CachedEngine metadata without pinning cold slots.
    EXPECT_EQ(loads, 0);
}

}  // namespace
}  // namespace milvus::index::test
