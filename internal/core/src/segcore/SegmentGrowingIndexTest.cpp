// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <folly/FBVector.h>
#include <gtest/gtest.h>
#include <chrono>
#include <thread>
#include <algorithm>
#include <array>
#include <future>
#include <folly/futures/Future.h>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "exec/expression/ExprCache.h"
#include "common/IndexMeta.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/contracts/query/INullReader.h"
#include "index/growing/KnowhereGrowingVectorIndex.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorIndexReader.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/comp/knowhere_config.h"
#include "knowhere/dataset.h"
#include "knowhere/expected.h"
#include "knowhere/object.h"
#include "knowhere/operands.h"
#include "knowhere/sparse_utils.h"
#include "knowhere/version.h"
#include "pb/common.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "query/Plan.h"
#include "query/PlanProto.h"
#include "query/ExecPlanNodeVisitor.h"
#include "test_utils/GenExprProto.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/Collection.h"
#include "segcore/plan_c.h"
#include "storage/ThreadPools.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/IndexConfigGenerator.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/indexing/GrowingIndexSet.h"
#include "segcore/segcore_init_c.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Util.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

namespace {

class FloatVectorBuildSource final : public index::GrowingVectorSource<float> {
 public:
    FloatVectorBuildSource(std::vector<float> values, int64_t dim)
        : values_(std::move(values)), dim_(dim) {
    }

    std::span<const float>
    ContiguousRows(int64_t physical_begin, int64_t row_count) const override {
        return {values_.data() + physical_begin * dim_,
                static_cast<size_t>(row_count * dim_)};
    }

    void
    CopyRows(int64_t physical_begin,
             int64_t row_count,
             float* output) const override {
        const auto values = ContiguousRows(physical_begin, row_count);
        std::copy(values.begin(), values.end(), output);
    }

    const float*
    Row(int64_t physical_offset) const override {
        return values_.data() + physical_offset * dim_;
    }

 private:
    std::vector<float> values_;
    int64_t dim_;
};

}  // namespace

using Param = std::tuple<DataType,
                         /*index type*/ std::string,
                         knowhere::MetricType,
                         /*dense vector index type*/ std::optional<std::string>,
                         /*refine type*/ std::optional<std::string>>;

class GrowingIndexTest : public ::testing::TestWithParam<Param> {
    void
    SetUp() override {
        auto param = GetParam();
        data_type = std::get<0>(param);
        index_type = std::get<1>(param);
        metric_type = std::get<2>(param);
        dense_vec_intermin_index_type = std::get<3>(param);
        dense_refine_type = std::get<4>(param);
        if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
            is_sparse = true;
            if (metric_type == knowhere::metric::IP) {
                intermin_index_with_raw_data = true;
            } else {
                intermin_index_with_raw_data = false;
            }
        } else {
            if (!dense_vec_intermin_index_type.has_value()) {
                dense_vec_intermin_index_type =
                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
            }
            if (dense_vec_intermin_index_type.value() ==
                knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC) {
                intermin_index_with_raw_data = true;
            } else {
                // scann dvr index
                intermin_index_with_raw_data = false;
            }
        }
    }

 protected:
    std::string index_type;
    knowhere::MetricType metric_type;
    DataType data_type;
    std::optional<std::string> dense_vec_intermin_index_type =
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    bool intermin_index_with_raw_data;
    bool is_sparse = false;
    std::optional<std::string> dense_refine_type = "NONE";
};

INSTANTIATE_TEST_SUITE_P(
    FloatIndexTypeParameters,
    GrowingIndexTest,
    ::testing::Values(
        std::make_tuple(DataType::VECTOR_FLOAT,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::L2,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                        std::nullopt),
        std::make_tuple(DataType::VECTOR_FLOAT,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                        std::nullopt),
        std::make_tuple(DataType::VECTOR_FLOAT,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::L2,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "NONE"),
        std::make_tuple(DataType::VECTOR_FLOAT,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "NONE"),
        std::make_tuple(DataType::VECTOR_FLOAT,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::L2,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "FLOAT16")));

INSTANTIATE_TEST_SUITE_P(
    SparseIndexTypeParameters,
    GrowingIndexTest,
    ::testing::Combine(
        ::testing::Values(DataType::VECTOR_SPARSE_U32_F32),
        // VecIndexConfig will convert INDEX_SPARSE_INVERTED_INDEX/
        // INDEX_SPARSE_WAND to INDEX_SPARSE_INVERTED_INDEX_CC/
        // INDEX_SPARSE_WAND_CC, thus no need to use _CC version here.
        ::testing::Values(knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                          knowhere::IndexEnum::INDEX_SPARSE_WAND),
        ::testing::Values(
            knowhere::metric::
                IP),  // when metric == IP, growing segment will keep data in intermin index
        ::testing::Values(std::nullopt),
        ::testing::Values(std::nullopt)));

INSTANTIATE_TEST_SUITE_P(
    HalfFloatIndexTypeParameters,
    GrowingIndexTest,
    ::testing::Values(
        std::make_tuple(DataType::VECTOR_FLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                        std::nullopt),
        std::make_tuple(DataType::VECTOR_BFLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                        std::nullopt),
        std::make_tuple(DataType::VECTOR_FLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "NONE"),
        std::make_tuple(DataType::VECTOR_BFLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "NONE"),
        std::make_tuple(DataType::VECTOR_FLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "FLOAT16"),
        std::make_tuple(DataType::VECTOR_BFLOAT16,
                        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                        knowhere::metric::COSINE,
                        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR,
                        "FLOAT16")));

TEST(SparseInterimIndexConfigTest, OverridesAreMetricSpecificAndOptional) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_interim_index_target_version(10);
    for (const auto& metric : {knowhere::metric::IP, knowhere::metric::BM25}) {
        for (const auto& origin :
             {knowhere::IndexEnum::INDEX_SPARSE_WAND,
              knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX}) {
            FieldIndexMeta meta(FieldId(101),
                                {{"index_type", origin},
                                 {"metric_type", metric},
                                 {"inverted_index_algo", "TAAT_NAIVE"},
                                 {"inverted_index_codec", "block_maskedvbyte"},
                                 {"drop_ratio_build", "0.2"},
                                 {"bm25_k1", "1.2"},
                                 {"bm25_b", "0.75"},
                                 {"bm25_avgdl", "100"}},
                                {});
            for (auto type : {SegmentType::Growing, SegmentType::Sealed}) {
                config.set_sparse_interim_index_algos("", "");
                VecIndexConfig inherited(100, meta, config, type, true);
                auto params = inherited.GetBuildBaseParams(
                    DataType::VECTOR_SPARSE_U32_F32);
                EXPECT_EQ(params["inverted_index_algo"], "TAAT_NAIVE");
                EXPECT_FALSE(params.contains("drop_ratio_build"));
                EXPECT_FALSE(params.contains("inverted_index_codec"));
                for (const auto* key : {"bm25_k1", "bm25_b", "bm25_avgdl"}) {
                    if (metric == knowhere::metric::BM25) {
                        EXPECT_EQ(params[key], meta.GetIndexParams().at(key));
                    } else {
                        EXPECT_FALSE(params.contains(key));
                    }
                }
                EXPECT_EQ(
                    inherited.GetIndexType(),
                    origin == knowhere::IndexEnum::INDEX_SPARSE_WAND
                        ? knowhere::IndexEnum::INDEX_SPARSE_WAND_CC
                        : knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_CC);

                config.set_sparse_interim_index_algos("SINDI", "DAAT_WAND");
                VecIndexConfig overridden(100, meta, config, type, true);
                params = overridden.GetBuildBaseParams(
                    DataType::VECTOR_SPARSE_U32_F32);
                EXPECT_EQ(
                    params["inverted_index_algo"],
                    metric == knowhere::metric::IP ? "SINDI" : "DAAT_WAND");
                EXPECT_EQ(overridden.GetIndexType(), inherited.GetIndexType());
                EXPECT_FALSE(params.contains("drop_ratio_build"));
                EXPECT_FALSE(params.contains("inverted_index_codec"));
                for (const auto* key : {"bm25_k1", "bm25_b", "bm25_avgdl"}) {
                    if (metric == knowhere::metric::BM25) {
                        EXPECT_EQ(params[key], meta.GetIndexParams().at(key));
                    } else {
                        EXPECT_FALSE(params.contains(key));
                    }
                }
                EXPECT_EQ(meta.GetIndexParams().at("inverted_index_algo"),
                          "TAAT_NAIVE");
            }
        }
    }
}

TEST(SparseInterimIndexConfigTest, UnsetAlgorithmAndDenseDefaultsArePreserved) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_interim_index_target_version(10);
    config.set_sparse_interim_index_algos("", "");
    FieldIndexMeta sparse_meta(
        FieldId(101),
        {{"index_type", knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX},
         {"metric_type", knowhere::metric::IP}},
        {});
    VecIndexConfig sparse(100, sparse_meta, config, SegmentType::Growing, true);
    EXPECT_FALSE(sparse.GetBuildBaseParams(DataType::VECTOR_SPARSE_U32_F32)
                     .contains("inverted_index_algo"));

    config.set_sparse_interim_index_algos("SINDI", "DAAT_WAND");
    FieldIndexMeta dense_meta(FieldId(102),
                              {{"index_type", knowhere::IndexEnum::INDEX_HNSW},
                               {"metric_type", knowhere::metric::IP}},
                              {});
    VecIndexConfig dense(100, dense_meta, config, SegmentType::Growing, false);
    EXPECT_EQ(dense.GetIndexType(),
              config.get_dense_vector_intermin_index_type());
    EXPECT_FALSE(dense.GetBuildBaseParams(DataType::VECTOR_FLOAT)
                     .contains("inverted_index_algo"));
}

TEST(SparseInterimIndexConfigTest, InvalidOverridesPreservePreviousSettings) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_interim_index_target_version(10);
    config.set_sparse_interim_index_algos("DAAT_MAXSCORE", "DAAT_WAND");
    for (const auto& algos :
         {std::pair{"INVALID", "SINDI"}, std::pair{"SINDI", "INVALID"}}) {
        auto status =
            SegcoreSetSparseInterimIndexAlgorithms(algos.first, algos.second);
        ASSERT_EQ(status.error_code, ConfigInvalid);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(config.get_sparse_ip_interim_index_algo(), "DAAT_MAXSCORE");
        EXPECT_EQ(config.get_sparse_bm25_interim_index_algo(), "DAAT_WAND");
    }
    config.set_interim_index_target_version(9);
    for (const auto& algos : {std::pair{"SINDI", ""}, std::pair{"", "SINDI"}}) {
        auto status =
            SegcoreSetSparseInterimIndexAlgorithms(algos.first, algos.second);
        ASSERT_EQ(status.error_code, ConfigInvalid);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(config.get_sparse_ip_interim_index_algo(), "DAAT_MAXSCORE");
        EXPECT_EQ(config.get_sparse_bm25_interim_index_algo(), "DAAT_WAND");
    }
}

class SparseInterimIndexAlgorithmTest
    : public ::testing::TestWithParam<std::tuple<std::string, std::string>> {};

TEST_P(SparseInterimIndexAlgorithmTest, GrowingAppendAndSealedSearch) {
    const auto& [metric, algo] = GetParam();
    // Keep build and query statistics aligned: this test covers algorithm
    // overrides, not pruning behavior when corpus statistics change.
    constexpr float avgdl = 100.0F;
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    InterimIndexConfigForTest options;
    options.target_index_version = 10;
    options.nlist = 1;
    options.chunk_rows = 16;
    ApplyInterimIndexConfigForTest(options, config);
    config.set_sparse_interim_index_algos(
        metric == knowhere::metric::IP ? algo : "TAAT_NAIVE",
        metric == knowhere::metric::BM25 ? algo : "TAAT_NAIVE");

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_SPARSE_U32_F32, 2, metric);
    schema->set_primary_field_id(pk);
    FieldIndexMeta field_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_SPARSE_WAND},
         {"metric_type", metric},
         {"inverted_index_algo", "DAAT_MAXSCORE"},
         {"drop_ratio_build", "0.5"},
         {"bm25_k1", "1.2"},
         {"bm25_b", "0.75"},
         {"bm25_avgdl", std::to_string(avgdl)}},
        {});
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100, std::map<FieldId, FieldIndexMeta>{{vec, field_meta}});
    auto make_data = [&](int64_t begin, int64_t count) {
        auto data = DataGen(schema, count);
        for (auto& field : *data.raw_->mutable_fields_data()) {
            if (field.field_id() != vec.get()) {
                continue;
            }
            auto* sparse =
                field.mutable_vectors()->mutable_sparse_float_vector();
            sparse->clear_contents();
            sparse->set_dim(2);
            for (int64_t i = 0; i < count; ++i) {
                knowhere::sparse::SparseRow<float> row(2);
                row.set_at(0, 0, static_cast<float>(begin + i + 1));
                row.set_at(1, 1, 1.0F);
                sparse->add_contents(row.data(), row.data_byte_size());
            }
        }
        return data;
    };

    milvus::proto::plan::PlanNode node;
    auto* anns = node.mutable_vector_anns();
    anns->set_vector_type(milvus::proto::plan::VectorType::SparseFloatVector);
    anns->set_placeholder_tag("$0");
    anns->set_field_id(vec.get());
    auto* info = anns->mutable_query_info();
    info->set_topk(5);
    info->set_metric_type(metric);
    // QueryInfo defaults to 0 decimal places; compare unrounded BM25 scores.
    info->set_round_decimal(-1);
    info->set_search_params(R"({"drop_ratio_search":0})");
    info->set_bm25_avgdl(avgdl);
    auto placeholders = CreateSparseFloatPlaceholderGroup(1);
    knowhere::sparse::SparseRow<float> query_row(1);
    query_row.set_at(0, 0, 1.0F);
    placeholders.mutable_placeholders(0)->set_values(
        0, query_row.data(), query_row.data_byte_size());
    auto check = [&](SegmentInternalInterface& segment, int64_t count) {
        auto serialized = node.SerializeAsString();
        auto plan = query::CreateSearchPlanByExpr(
            schema, serialized.data(), serialized.size());
        ASSERT_EQ(plan->plan_node_->search_info_.round_decimal_, -1);
        auto parsed =
            ParsePlaceholderGroup(plan.get(), placeholders.SerializeAsString());
        auto result = segment.Search(plan.get(), parsed.get(), MAX_TIMESTAMP);
        ASSERT_EQ(result->seg_offsets_.size(), 5);
        for (int64_t i = 0; i < 5; ++i) {
            EXPECT_EQ(result->seg_offsets_[i], count - 1 - i);
            const float tf = count - i;
            const float expected =
                metric == knowhere::metric::IP
                    ? tf
                    : tf * 2.2F /
                          (tf + 1.2F * (0.25F + 0.75F * (tf + 1) / avgdl));
            EXPECT_NEAR(result->distances_[i], expected, 1e-4);
        }
    };

    auto growing = CreateGrowingSegment(schema, index_meta, 1, config);
    for (const auto& [begin, count] : {std::pair{0, 60}, std::pair{60, 40}}) {
        auto data = make_data(begin, count);
        auto offset = growing->PreInsert(count);
        growing->Insert(offset,
                        count,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.SharedRaw());
        auto pin = growing->PinGrowingIndex(nullptr, vec);
        ASSERT_TRUE(pin)
            << "algorithm must build an index instead of falling back";
        EXPECT_EQ(pin.CoveredRowEnd(), begin + count);
        check(*growing, begin + count);
    }

    auto sealed = CreateSealedSegment(schema, index_meta);
    auto data = make_data(0, 100);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info =
        PrepareInsertBinlog(kCollectionID, kPartitionID, kSegmentID, data, cm);
    sealed->LoadFieldData(load_info);
    ASSERT_TRUE(sealed->HasIndex(vec));
    check(*sealed, 100);
}

INSTANTIATE_TEST_SUITE_P(
    MetricsAndAlgorithms,
    SparseInterimIndexAlgorithmTest,
    ::testing::Combine(::testing::Values(knowhere::metric::IP,
                                         knowhere::metric::BM25),
                       ::testing::Values("TAAT_NAIVE",
                                         "DAAT_WAND",
                                         "DAAT_MAXSCORE",
                                         "BLOCK_MAX_WAND",
                                         "BLOCK_MAX_MAXSCORE",
                                         "SINDI")));

TEST(GrowingIndexVersionTest, SupportsSindiWithConfiguredMaximumVersion) {
    constexpr int64_t dim = kTestSparseDim;
    constexpr int64_t row_count = 100;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField("embeddings",
                                     DataType::VECTOR_SPARSE_U32_F32,
                                     dim,
                                     knowhere::metric::IP);
    schema->set_primary_field_id(pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX},
        {"metric_type", knowhere::metric::IP},
        {knowhere::indexparam::INVERTED_INDEX_ALGO, "SINDI"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta field_index_meta(
        vec, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> field_map = {{vec, field_index_meta}};
    auto index_meta =
        std::make_shared<CollectionIndexMeta>(row_count, std::move(field_map));

    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    InterimIndexConfigForTest interim_config;
    interim_config.target_index_version =
        knowhere::Version::GetMaximumVersion().VersionNumber();
    interim_config.chunk_rows = 16;
    interim_config.nlist = 1;
    ApplyInterimIndexConfigForTest(interim_config, config);

    auto segment = CreateGrowingSegment(schema, index_meta, 1, config);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto dataset = DataGen(schema, row_count);
    auto offset = segment->PreInsert(row_count);
    segment->Insert(offset,
                    row_count,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*dataset.raw_));

    const auto index_pin = segment_impl->PinGrowingIndex(nullptr, vec);
    ASSERT_TRUE(index_pin);
    EXPECT_EQ(index_pin.CoveredRowEnd(), row_count);
    EXPECT_EQ(index_pin.Reader().Count(), row_count);

    milvus::proto::plan::PlanNode plan_node;
    auto* vector_anns = plan_node.mutable_vector_anns();
    vector_anns->set_vector_type(
        milvus::proto::plan::VectorType::SparseFloatVector);
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(vec.get());
    auto* query_info = vector_anns->mutable_query_info();
    query_info->set_topk(5);
    query_info->set_metric_type(knowhere::metric::IP);
    query_info->set_search_params(R"({"drop_ratio_search": 0})");

    auto plan_str = plan_node.SerializeAsString();
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_str.data(), plan_str.size());
    auto ph_group_raw = CreateSparseFloatPlaceholderGroup(1);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto result = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(result->total_nq_, 1);
    EXPECT_EQ(result->unity_topK_, 5);
    EXPECT_EQ(result->distances_.size(), 5);
    EXPECT_EQ(result->seg_offsets_.size(), 5);
}

TEST_P(GrowingIndexTest, Correctness) {
    auto dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("random", DataType::DOUBLE);
    auto vec = schema->AddDebugField("embeddings", data_type, dim, metric_type);
    schema->set_primary_field_id(pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", index_type},
        {"metric_type", metric_type},
        {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta fieldIndexMeta(
        vec, std::move(index_params), std::move(type_params));
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    InterimIndexConfigForTest interim_config;
    interim_config.chunk_rows = 1024;
    interim_config.dense_vector_interim_index_type =
        dense_vec_intermin_index_type;
    if (dense_vec_intermin_index_type.has_value() &&
        dense_vec_intermin_index_type.value() ==
            knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR) {
        interim_config.nprobe = int(0.4 * config.get_nlist());
        interim_config.sub_dim = 4;
        interim_config.refine_ratio = 4.0F;
        if (dense_refine_type.has_value()) {
            interim_config.refine_quant_type = dense_refine_type.value();
            interim_config.refine_with_quant_flag = false;
        }
    }
    ApplyInterimIndexConfigForTest(interim_config, config);
    std::map<FieldId, FieldIndexMeta> filedMap = {{vec, fieldIndexMeta}};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(226985, std::move(filedMap));
    auto segment = CreateGrowingSegment(schema, metaPtr);
    auto segmentImplPtr = dynamic_cast<SegmentGrowingImpl*>(segment.get());

    milvus::proto::plan::PlanNode plan_node;
    auto vector_anns = plan_node.mutable_vector_anns();
    if (is_sparse) {
        vector_anns->set_vector_type(
            milvus::proto::plan::VectorType::SparseFloatVector);
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        vector_anns->set_vector_type(
            milvus::proto::plan::VectorType::Float16Vector);
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        vector_anns->set_vector_type(
            milvus::proto::plan::VectorType::BFloat16Vector);
    } else {
        vector_anns->set_vector_type(
            milvus::proto::plan::VectorType::FloatVector);
    }
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(102);
    auto query_info = vector_anns->mutable_query_info();
    query_info->set_topk(5);
    query_info->set_round_decimal(3);
    query_info->set_metric_type(metric_type);
    query_info->set_search_params(R"({"nprobe": 16})");
    auto plan_str = plan_node.SerializeAsString();

    milvus::proto::plan::PlanNode range_query_plan_node;
    auto vector_range_querys = range_query_plan_node.mutable_vector_anns();
    if (is_sparse) {
        vector_range_querys->set_vector_type(
            milvus::proto::plan::VectorType::SparseFloatVector);
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        vector_range_querys->set_vector_type(
            milvus::proto::plan::VectorType::Float16Vector);
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        vector_range_querys->set_vector_type(
            milvus::proto::plan::VectorType::BFloat16Vector);
    } else {
        vector_range_querys->set_vector_type(
            milvus::proto::plan::VectorType::FloatVector);
    }
    vector_range_querys->set_placeholder_tag("$0");
    vector_range_querys->set_field_id(102);
    auto range_query_info = vector_range_querys->mutable_query_info();
    range_query_info->set_topk(5);
    range_query_info->set_round_decimal(3);
    range_query_info->set_metric_type(metric_type);

    if (PositivelyRelated(metric_type)) {
        range_query_info->set_search_params(
            R"({"nprobe": 10, "radius": 500, "range_filter": 600})");
    } else {
        range_query_info->set_search_params(
            R"({"nprobe": 10, "radius": 600, "range_filter": 500})");
    }
    auto range_plan_str = range_query_plan_node.SerializeAsString();

    int64_t per_batch = 10000;
    int64_t n_batch = 5;
    int64_t top_k = 5;
    for (int64_t i = 0; i < n_batch; i++) {
        auto dataset = DataGen(schema, per_batch);
        auto offset = segment->PreInsert(per_batch);
        auto pks = dataset.get_col<int64_t>(pk);
        segment->Insert(offset,
                        per_batch,
                        dataset.row_ids_.data(),
                        dataset.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*dataset.raw_));
        const VectorBase* field_data = nullptr;
        if (is_sparse) {
            field_data = segmentImplPtr->get_insert_record()
                             .get_data<milvus::SparseFloatVector>(vec);
        } else if (data_type == DataType::VECTOR_FLOAT16) {
            field_data = segmentImplPtr->get_insert_record()
                             .get_data<milvus::Float16Vector>(vec);
        } else if (data_type == DataType::VECTOR_BFLOAT16) {
            field_data = segmentImplPtr->get_insert_record()
                             .get_data<milvus::BFloat16Vector>(vec);
        } else {
            field_data = segmentImplPtr->get_insert_record()
                             .get_data<milvus::FloatVector>(vec);
        }

        auto inserted = (i + 1) * per_batch;
        // once index built, chunk data will be removed.
        // growing index will only be built when num rows reached
        // get_build_threshold(). Both sparse and dense segment buffer the first
        // 2 chunks before building an index in this test case.

        if (i < 2 || !intermin_index_with_raw_data) {
            EXPECT_EQ(field_data->num_chunk(),
                      upper_div(inserted, field_data->get_size_per_chunk()));
        } else {
            EXPECT_EQ(field_data->num_chunk(), 0);
        }
        auto num_queries = 5;
        namespace ser = milvus::proto::common;
        ser::PlaceholderGroup ph_group_raw;
        if (is_sparse) {
            ph_group_raw = CreateSparseFloatPlaceholderGroup(num_queries);
        } else if (data_type == DataType::VECTOR_FLOAT16) {
            ph_group_raw = CreatePlaceholderGroup<milvus::Float16Vector>(
                num_queries, dim, 1024);
        } else if (data_type == DataType::VECTOR_BFLOAT16) {
            ph_group_raw = CreatePlaceholderGroup<milvus::BFloat16Vector>(
                num_queries, dim, 1024);
        } else {
            ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
        }

        auto plan = milvus::query::CreateSearchPlanByExpr(
            schema, plan_str.data(), plan_str.size());
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        Timestamp timestamp = 1000000;
        auto sr = segment->Search(plan.get(), ph_group.get(), timestamp);
        EXPECT_EQ(sr->total_nq_, num_queries);
        EXPECT_EQ(sr->unity_topK_, top_k);
        EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
        EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);

        // range search for sparse is not yet supported
        if (is_sparse) {
            continue;
        }
        auto range_plan = milvus::query::CreateSearchPlanByExpr(
            schema, range_plan_str.data(), range_plan_str.size());
        auto range_ph_group = ParsePlaceholderGroup(
            range_plan.get(), ph_group_raw.SerializeAsString());
        auto range_sr =
            segment->Search(range_plan.get(), range_ph_group.get(), timestamp);
        ASSERT_EQ(range_sr->total_nq_, num_queries);
        for (int j = 0; j < range_sr->seg_offsets_.size(); j++) {
            if (range_sr->seg_offsets_[j] != -1) {
                EXPECT_TRUE(range_sr->distances_[j] >= 500.0 &&
                            range_sr->distances_[j] <= 600.0);
            }
        }
    }
}

class GrowingIndexRawOwnershipTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        pk_ = schema_->AddDebugField("pk", DataType::INT64);
        vec_ = schema_->AddDebugField("embeddings",
                                      DataType::VECTOR_FLOAT,
                                      dim,
                                      knowhere::metric::L2,
                                      true);
        schema_->set_primary_field_id(pk_);

        std::map<std::string, std::string> index_params = {
            {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
            {"metric_type", knowhere::metric::L2},
            {"nlist", "1"}};
        std::map<std::string, std::string> type_params = {
            {"dim", std::to_string(dim)}};
        FieldIndexMeta field_index_meta(
            vec_, std::move(index_params), std::move(type_params));
        std::map<FieldId, FieldIndexMeta> field_map = {
            {vec_, field_index_meta}};
        meta_ =
            std::make_shared<CollectionIndexMeta>(100, std::move(field_map));

        InterimIndexConfigForTest interim_config;
        interim_config.chunk_rows = 16;
        interim_config.nlist = 1;
        interim_config.nprobe = 1;
        interim_config.dense_vector_interim_index_type =
            knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
        interim_config.sub_dim = dim;
        interim_config.refine_ratio = 1.0F;
        interim_config.refine_quant_type = "NONE";
        interim_config.refine_with_quant_flag = false;
        ApplyInterimIndexConfigForTest(interim_config, config_);
        config_.set_storage_v3_enabled(true);
        config_.set_enable_growing_source_flush(true);
    }

    GeneratedData
    InsertBatch(SegmentGrowing* segment, uint64_t seed) const {
        auto dataset = DataGen(schema_, row_count, seed);
        auto offset = segment->PreInsert(row_count);
        segment->Insert(offset,
                        row_count,
                        dataset.row_ids_.data(),
                        dataset.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*dataset.raw_));
        return dataset;
    }

    void
    AssertNullableFloatDataEqual(const DataArray& actual,
                                 const DataArray& expected) const {
        const auto& actual_valid_data = GetFieldDataRowValidData(actual);
        const auto& expected_valid_data = GetFieldDataRowValidData(expected);
        ASSERT_EQ(actual_valid_data.size(), expected_valid_data.size());
        for (int i = 0; i < actual_valid_data.size(); ++i) {
            EXPECT_EQ(actual_valid_data[i], expected_valid_data[i]);
        }

        const auto& actual_values = actual.vectors().float_vector().data();
        const auto& expected_values = expected.vectors().float_vector().data();
        ASSERT_FALSE(expected_values.empty());
        ASSERT_EQ(actual_values.size(), expected_values.size());
        for (int i = 0; i < actual_values.size(); ++i) {
            EXPECT_FLOAT_EQ(actual_values[i], expected_values[i]);
        }
    }

    static constexpr int64_t dim = 4;
    static constexpr int64_t row_count = 100;

    SegcoreConfig& config_ = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore_{config_};
    SchemaPtr schema_;
    FieldId pk_;
    FieldId vec_;
    IndexMetaPtr meta_;
};

TEST_F(GrowingIndexRawOwnershipTest,
       InsertAfterSynchronizationDoesNotRepopulateRawData) {
    auto segment = CreateGrowingSegment(schema_, meta_, 1, config_);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    InsertBatch(segment.get(), 42);
    auto* raw_vector = segment_impl->get_insert_record().get_data_base(vec_);
    ASSERT_EQ(raw_vector->num_chunk(), 0);
    ASSERT_TRUE(segment_impl->CanReadRawVectorFromIndex(vec_));
    const auto raw_logical_count =
        raw_vector->get_offset_mapping().GetTotalCount();
    ASSERT_EQ(raw_logical_count, row_count);

    auto second_batch = InsertBatch(segment.get(), 43);

    EXPECT_EQ(segment->get_row_count(), 2 * row_count);
    EXPECT_EQ(raw_vector->num_chunk(), 0);
    EXPECT_EQ(raw_vector->get_offset_mapping().GetTotalCount(),
              raw_logical_count);
    EXPECT_TRUE(segment->HasFieldData(vec_));

    std::vector<int64_t> offsets(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        offsets[i] = row_count + i;
    }
    auto actual =
        segment_impl->bulk_subscript(nullptr, vec_, offsets.data(), row_count);
    auto expected = second_batch.get_col(vec_);
    AssertNullableFloatDataEqual(*actual, *expected);
}

TEST_F(GrowingIndexRawOwnershipTest,
       LoadAfterSynchronizationPreservesValidityWithoutRawData) {
    auto segment = CreateGrowingSegment(schema_, meta_, 1, config_);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto first_batch = InsertBatch(segment.get(), 42);
    auto* raw_vector = segment_impl->get_insert_record().get_data_base(vec_);
    ASSERT_EQ(raw_vector->num_chunk(), 0);
    ASSERT_TRUE(segment_impl->CanReadRawVectorFromIndex(vec_));
    const auto raw_logical_count =
        raw_vector->get_offset_mapping().GetTotalCount();
    ASSERT_EQ(raw_logical_count, row_count);

    auto second_batch = DataGen(schema_, row_count, 44, row_count);
    auto expected = second_batch.get_col(vec_);
    const auto& expected_valid_data = GetFieldDataRowValidData(*expected);
    ASSERT_EQ(expected_valid_data.size(), row_count);
    ASSERT_EQ(std::count(
                  expected_valid_data.begin(), expected_valid_data.end(), true),
              row_count / 2);
    ASSERT_EQ(expected->vectors().float_vector().data_size(),
              row_count / 2 * dim);

    // The generic binlog helper treats vectors as non-nullable. Preserve the
    // compact values and logical-row validity when serializing this column.
    std::vector<uint8_t> valid_bitmap((row_count + 7) / 8, 0);
    for (int64_t i = 0; i < row_count; ++i) {
        if (expected_valid_data[i]) {
            valid_bitmap[i / 8] |= uint8_t{1} << (i % 8);
        }
    }
    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, true, dim, row_count);
    field_data->FillFieldData(expected->vectors().float_vector().data().data(),
                              valid_bitmap.data(),
                              row_count,
                              0);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareInsertBinlog(kCollectionID,
                                         kPartitionID,
                                         kSegmentID,
                                         second_batch,
                                         cm,
                                         "",
                                         {vec_.get()});
    auto vector_load_info = PrepareSingleFieldInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, vec_.get(), {field_data}, cm);
    load_info.field_infos.merge(vector_load_info.field_infos);
    // Loading publishes the complete row range after staging all columns.
    // The column writer alone does not advance the frozen index reader.
    segment_impl->LoadFieldData(load_info);

    EXPECT_EQ(segment->get_row_count(), 2 * row_count);
    EXPECT_EQ(raw_vector->num_chunk(), 0);
    EXPECT_EQ(raw_vector->get_offset_mapping().GetTotalCount(),
              raw_logical_count);
    EXPECT_TRUE(segment->HasFieldData(vec_));

    std::vector<int64_t> offsets(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        offsets[i] = row_count + i;
    }
    auto actual =
        segment_impl->bulk_subscript(nullptr, vec_, offsets.data(), row_count);
    AssertNullableFloatDataEqual(*actual, *expected);

    for (int64_t i = 0; i < row_count; ++i) {
        offsets[i] = i;
    }
    auto first_actual =
        segment_impl->bulk_subscript(nullptr, vec_, offsets.data(), row_count);
    auto first_expected = first_batch.get_col(vec_);
    AssertNullableFloatDataEqual(*first_actual, *first_expected);
}

TEST_P(GrowingIndexTest, AddWithoutBuildPool) {
    constexpr int N = 1024;
    constexpr int dim = 4;
    constexpr int add_cont = 5;

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("random", DataType::DOUBLE);
    auto vec = schema->AddDebugField("embeddings", data_type, dim, metric_type);
    schema->set_primary_field_id(pk);
    auto dataset = DataGen(schema, N);
    auto build_config = generate_build_conf(index_type, metric_type);
    build_config[knowhere::meta::DIM] = std::to_string(dim);

    auto build_and_add = [&](const knowhere::DataSetPtr& values,
                             const std::string& engine_type) {
        // The growing publisher currently always uses the build pool. Exercise
        // the current engine's explicit no-pool Build/Add boundary directly.
        index::KnowhereEngine engine(
            data_type,
            DataType::NONE,
            engine_type,
            metric_type,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            false);
        ASSERT_FALSE(engine.UseBuildPool());
        ASSERT_EQ(engine.native_index.Build(
                      values, build_config, engine.UseBuildPool()),
                  knowhere::Status::success);
        for (int i = 0; i < add_cont; ++i) {
            ASSERT_EQ(engine.native_index.Add(
                          values, build_config, engine.UseBuildPool()),
                      knowhere::Status::success);
        }
        engine.SetDim(engine.native_index.Dim());
        index::VectorIndexReader reader(std::move(engine));
        EXPECT_EQ(reader.Count(), (add_cont + 1) * N);
    };

    if (data_type == DataType::VECTOR_FLOAT) {
        auto values = dataset.get_col<float>(vec);
        build_and_add(knowhere::GenDataSet(N, dim, values.data()), index_type);
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        auto values = dataset.get_col<float16>(vec);
        build_and_add(knowhere::GenDataSet(N, dim, values.data()), index_type);
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        auto values = dataset.get_col<bfloat16>(vec);
        build_and_add(knowhere::GenDataSet(N, dim, values.data()), index_type);
    } else if (is_sparse) {
        // Sparse incremental Add still requires its concurrent backend.
        const auto cc_index_type =
            index_type == knowhere::IndexEnum::INDEX_SPARSE_WAND
                ? knowhere::IndexEnum::INDEX_SPARSE_WAND_CC
                : knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_CC;
        auto values =
            dataset
                .get_col<knowhere::sparse::SparseRow<milvus::SparseValueType>>(
                    vec);
        auto input = knowhere::GenDataSet(N, dim, values.data());
        input->SetIsSparse(true);
        build_and_add(input, cc_index_type);
    } else {
        throw std::invalid_argument("Unsupported data type");
    }
}

TEST(GrowingIndexBuildThreadRateTest, ResolvedAgainstBuildThreadPoolSize) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);

    const auto pool_size = static_cast<int64_t>(
        knowhere::KnowhereConfig::GetBuildThreadPoolSize());
    ASSERT_GT(pool_size, 0);

    auto build_thread_num = [&]() {
        return ResolveGrowingBuildThreadNum(config);
    };

    // 0 is the default and keeps every growing index build single threaded.
    config.set_growing_index_build_thread_rate(0.0F);
    EXPECT_EQ(build_thread_num(), 1);

    // The rate is a fraction of the build thread pool size, not of cpu num.
    config.set_growing_index_build_thread_rate(1.0F);
    EXPECT_EQ(build_thread_num(), pool_size);

    // A rate too small to reach a whole thread still resolves to one thread.
    config.set_growing_index_build_thread_rate(
        1.0F / static_cast<float>(pool_size * 8));
    EXPECT_EQ(build_thread_num(), 1);

    // knowhere declares num_build_thread without a range and passes it straight
    // to omp_set_num_threads, and this config is refreshable, so an out of range
    // rate must be clamped to the pool size rather than reach that call.
    config.set_growing_index_build_thread_rate(8.0F);
    EXPECT_EQ(build_thread_num(), pool_size);

    // Non-finite values must not reach llround or knowhere either.
    config.set_growing_index_build_thread_rate(
        std::numeric_limits<float>::infinity());
    EXPECT_EQ(build_thread_num(), 1);
    config.set_growing_index_build_thread_rate(
        std::numeric_limits<float>::quiet_NaN());
    EXPECT_EQ(build_thread_num(), 1);
    config.set_growing_index_build_thread_rate(-1.0F);
    EXPECT_EQ(build_thread_num(), 1);
}

TEST(GrowingIndexBuildThreadRateTest, MultiThreadedBuildKeepsSearchCorrect) {
    constexpr int64_t dim = 16;
    constexpr int64_t per_batch = 10000;
    constexpr int64_t n_batch = 3;
    constexpr int64_t top_k = 5;
    constexpr int64_t num_queries = 5;

    auto build_and_search = [&](float build_thread_rate) {
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        auto vec = schema->AddDebugField(
            "embeddings", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
        schema->set_primary_field_id(pk);

        std::map<std::string, std::string> index_params = {
            {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
            {"metric_type", knowhere::metric::L2},
            {"nlist", "128"}};
        std::map<std::string, std::string> type_params = {
            {"dim", std::to_string(dim)}};
        FieldIndexMeta field_index_meta(
            vec, std::move(index_params), std::move(type_params));
        std::map<FieldId, FieldIndexMeta> field_map = {{vec, field_index_meta}};
        IndexMetaPtr meta_ptr =
            std::make_shared<CollectionIndexMeta>(226985, std::move(field_map));

        auto& config = SegcoreConfig::default_config();
        ScopedSegcoreConfigRestore config_restore(config);
        InterimIndexConfigForTest interim_config;
        interim_config.chunk_rows = 1024;
        // Scan every inverted list so that the compared distances are exact and
        // independent of how the coarse quantizer happens to be trained.
        interim_config.nprobe = interim_config.nlist;
        interim_config.growing_index_build_thread_rate = build_thread_rate;
        ApplyInterimIndexConfigForTest(interim_config, config);

        auto segment = CreateGrowingSegment(schema, meta_ptr);

        milvus::proto::plan::PlanNode plan_node;
        auto* vector_anns = plan_node.mutable_vector_anns();
        vector_anns->set_vector_type(
            milvus::proto::plan::VectorType::FloatVector);
        vector_anns->set_placeholder_tag("$0");
        vector_anns->set_field_id(vec.get());
        auto* query_info = vector_anns->mutable_query_info();
        query_info->set_topk(top_k);
        query_info->set_round_decimal(3);
        query_info->set_metric_type(knowhere::metric::L2);
        query_info->set_search_params(R"({})");
        auto plan_str = plan_node.SerializeAsString();

        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema, per_batch, 42 + i);
            auto offset = segment->PreInsert(per_batch);
            segment->Insert(offset,
                            per_batch,
                            dataset.row_ids_.data(),
                            dataset.timestamps_.data(),
                            std::make_shared<InsertRecordProto>(*dataset.raw_));
        }

        // Guard against a vacuous comparison: if the interim index were never
        // built, both runs would fall back to brute force and match trivially.
        auto* growing_segment =
            dynamic_cast<SegmentGrowingImpl*>(segment.get());
        EXPECT_NE(growing_segment, nullptr);
        EXPECT_TRUE(
            growing_segment != nullptr &&
            static_cast<bool>(growing_segment->PinGrowingIndex(nullptr, vec)));
        if (growing_segment != nullptr) {
            const auto pin = growing_segment->PinGrowingIndex(nullptr, vec);
            EXPECT_EQ(pin.CoveredRowEnd(), per_batch * n_batch);
            if (pin) {
                EXPECT_EQ(pin.Reader().Count(), per_batch * n_batch);
            }
        }

        auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
        auto plan = milvus::query::CreateSearchPlanByExpr(
            schema, plan_str.data(), plan_str.size());
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries);
        EXPECT_EQ(sr->unity_topK_, top_k);
        EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
        return sr->distances_;
    };

    // A growing index built with the whole build thread pool must return the
    // same results as the single threaded build: IVF_FLAT_CC partitions the
    // inverted lists across the OMP threads, so parallelism must not drop or
    // duplicate any row.
    auto single_threaded = build_and_search(0.0F);
    auto multi_threaded = build_and_search(1.0F);
    ASSERT_EQ(single_threaded.size(), multi_threaded.size());
    for (size_t i = 0; i < single_threaded.size(); i++) {
        EXPECT_FLOAT_EQ(single_threaded[i], multi_threaded[i]);
    }
}

TEST(GrowingIndexNullableVectorTest, AddAllNullTailAdvancesIdMapLogicalCount) {
    constexpr int64_t dim = 2;
    const auto build_config =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::NLIST, "1"}};
    auto source = std::make_shared<FloatVectorBuildSource>(
        std::vector<float>{0.0F, 0.0F, 2.0F, 0.0F}, dim);
    index::KnowhereGrowingVectorIndex<float> owner(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        dim,
        2,
        build_config,
        {{knowhere::indexparam::NPROBE, "1"}},
        source,
        false);

    const std::array<float, 4> initial_data = {0.0F, 0.0F, 2.0F, 0.0F};
    const std::array<bool, 3> initial_valid = {true, false, true};
    owner.Append(0,
                 index::VectorBatch<float>{initial_valid.size(),
                                           initial_data.data(),
                                           dim,
                                           initial_valid.data()});
    auto initial = owner.PinSnapshot();
    ASSERT_TRUE(static_cast<bool>(initial));
    EXPECT_EQ(initial.CoveredRowEnd(), 3);
    EXPECT_EQ(initial.Reader().Count(), 2);
    const auto* initial_reader =
        dynamic_cast<const index::IVectorReader*>(&initial.Reader());
    ASSERT_NE(initial_reader, nullptr);
    EXPECT_EQ(initial_reader->ValidCount(), 2);
    EXPECT_TRUE(initial_reader->IsRowValid(0));
    EXPECT_FALSE(initial_reader->IsRowValid(1));
    EXPECT_TRUE(initial_reader->IsRowValid(2));

    const std::array<bool, 2> all_null_tail = {false, false};
    owner.Append(3,
                 index::VectorBatch<float>{
                     all_null_tail.size(), nullptr, dim, all_null_tail.data()});
    auto null_tail = owner.PinSnapshot();
    ASSERT_TRUE(static_cast<bool>(null_tail));
    EXPECT_EQ(null_tail.CoveredRowEnd(), 5);
    EXPECT_EQ(null_tail.Reader().Count(), 2);
    const auto* null_tail_reader =
        dynamic_cast<const index::IVectorReader*>(&null_tail.Reader());
    ASSERT_NE(null_tail_reader, nullptr);
    EXPECT_FALSE(null_tail_reader->IsRowValid(3));
    EXPECT_FALSE(null_tail_reader->IsRowValid(4));

    const std::array<float, 4> appended_data = {5.0F, 0.0F, 7.0F, 0.0F};
    const std::array<bool, 3> appended_valid = {true, false, true};
    owner.Append(5,
                 index::VectorBatch<float>{appended_valid.size(),
                                           appended_data.data(),
                                           dim,
                                           appended_valid.data()});
    owner.Flush();
    auto latest = owner.PinSnapshot();
    ASSERT_TRUE(static_cast<bool>(latest));
    EXPECT_EQ(latest.CoveredRowEnd(), 8);
    EXPECT_EQ(latest.Reader().Count(), 4);
    const auto* reader =
        dynamic_cast<const index::IVectorReader*>(&latest.Reader());
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->ValidCount(), 4);
    EXPECT_TRUE(reader->IsRowValid(5));
    EXPECT_FALSE(reader->IsRowValid(6));
    EXPECT_TRUE(reader->IsRowValid(7));

    // Logical id-addressed retrieval proves the same physical-to-logical
    // mapping without exposing the engine's internal mutable IdMap.
    const std::array<int64_t, 4> ids = {0, 2, 5, 7};
    auto raw = reader->GetVector(GenIdsDataset(ids.size(), ids.data()));
    ASSERT_EQ(raw.size(), 8 * sizeof(float));
    std::array<float, 8> decoded{};
    std::memcpy(decoded.data(), raw.data(), raw.size());
    EXPECT_EQ(
        decoded,
        (std::array<float, 8>{0.0F, 0.0F, 2.0F, 0.0F, 5.0F, 0.0F, 7.0F, 0.0F}));
    EXPECT_EQ(initial.CoveredRowEnd(), 3);
    EXPECT_EQ(initial.Reader().Count(), 2);
    EXPECT_EQ(null_tail.CoveredRowEnd(), 5);
    EXPECT_EQ(null_tail.Reader().Count(), 2);
    EXPECT_FALSE(initial_reader->IsRowValid(5));
    EXPECT_FALSE(null_tail_reader->IsRowValid(5));
}

TEST(GrowingIndexNullableVectorTest,
     ScannDvrRefinerUsesCompactPhysicalVectorIds) {
    constexpr int64_t dim = 4;
    constexpr int64_t row_count = 50;

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec = schema->AddDebugField(
        "embeddings", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2, true);
    schema->set_primary_field_id(pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
        {"metric_type", knowhere::metric::L2},
        {"nlist", "1"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta field_index_meta(
        vec, std::move(index_params), std::move(type_params));

    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    InterimIndexConfigForTest interim_config;
    interim_config.chunk_rows = 1024;
    interim_config.nlist = 1;
    interim_config.nprobe = 1;
    interim_config.dense_vector_interim_index_type =
        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR;
    interim_config.sub_dim = dim;
    interim_config.refine_ratio = 1.0F;
    interim_config.refine_quant_type = "NONE";
    interim_config.refine_with_quant_flag = false;
    ApplyInterimIndexConfigForTest(interim_config, config);

    std::map<FieldId, FieldIndexMeta> field_map = {{vec, field_index_meta}};
    IndexMetaPtr meta =
        std::make_shared<CollectionIndexMeta>(100, std::move(field_map));
    auto segment_growing = CreateGrowingSegment(schema, meta, 1, config);

    std::vector<int64_t> pks(row_count);
    std::vector<idx_t> row_ids(row_count);
    std::vector<Timestamp> timestamps(row_count, 100);
    for (int64_t i = 0; i < row_count; ++i) {
        pks[i] = i;
        row_ids[i] = i;
    }

    FixedVector<bool> valid_data(row_count);
    std::fill(valid_data.begin(), valid_data.end(), true);
    valid_data[0] = false;

    std::vector<float> compact_vectors((row_count - 1) * dim, 1000.0f);
    // logical row 1 -> physical 0, intentionally far from the query.
    compact_vectors[0] = 1000.0f;
    compact_vectors[1] = 0.0f;
    compact_vectors[2] = 0.0f;
    compact_vectors[3] = 0.0f;
    // logical row 2 -> physical 1, exactly equal to the query.
    compact_vectors[dim] = 0.0f;
    compact_vectors[dim + 1] = 0.0f;
    compact_vectors[dim + 2] = 0.0f;
    compact_vectors[dim + 3] = 0.0f;

    auto insert_data = std::make_shared<InsertRecordProto>();
    auto pk_array =
        CreateDataArrayFrom(pks.data(), nullptr, row_count, (*schema)[pk]);
    auto vec_array = CreateVectorDataArrayFrom(compact_vectors.data(),
                                               valid_data.data(),
                                               row_count,
                                               row_count - 1,
                                               (*schema)[vec]);
    insert_data->mutable_fields_data()->AddAllocated(pk_array.release());
    insert_data->mutable_fields_data()->AddAllocated(vec_array.release());
    insert_data->set_num_rows(row_count);

    auto reserved_offset = segment_growing->PreInsert(row_count);
    segment_growing->Insert(reserved_offset,
                            row_count,
                            row_ids.data(),
                            timestamps.data(),
                            insert_data);

    milvus::segcore::ScopedSchemaHandle schema_handle(*schema);
    auto plan_str = schema_handle.ParseSearch(
        "", "embeddings", 5, knowhere::metric::L2, R"({"nprobe": 1})", -1);
    auto plan =
        query::CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());

    std::array<float, dim> query = {0.0f, 0.0f, 0.0f, 0.0f};
    auto ph_group_raw = CreatePlaceholderGroupFromBlob(1, dim, query.data());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto result = segment_growing->Search(plan.get(), ph_group.get(), 100);

    ASSERT_EQ(result->seg_offsets_.size(), 5);
    ASSERT_EQ(result->distances_.size(), 5);
    bool found_exact_query_row = false;
    for (size_t i = 0; i < result->seg_offsets_.size(); ++i) {
        if (result->seg_offsets_[i] == 2) {
            EXPECT_FLOAT_EQ(result->distances_[i], 0.0f);
            found_exact_query_row = true;
        }
    }
    EXPECT_TRUE(found_exact_query_row);
}

TEST_P(GrowingIndexTest, MissIndexMeta) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);

    auto dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("random", DataType::DOUBLE);
    schema->AddDebugField("embeddings", data_type, dim, metric_type);
    schema->set_primary_field_id(pk);

    config.set_chunk_rows(1024);
    config.set_enable_interim_segment_index(true);
    auto segment = CreateGrowingSegment(schema, nullptr);
}

TEST_P(GrowingIndexTest, GetVector) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);

    auto dim = 4;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("random", DataType::DOUBLE);
    auto vec = schema->AddDebugField("embeddings", data_type, dim, metric_type);
    schema->set_primary_field_id(pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", index_type},
        {"metric_type", metric_type},
        {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta fieldIndexMeta(
        vec, std::move(index_params), std::move(type_params));
    config.set_chunk_rows(1024);
    config.set_enable_interim_segment_index(true);
    if (dense_vec_intermin_index_type.has_value()) {
        config.set_dense_vector_intermin_index_type(
            dense_vec_intermin_index_type.value());
    }
    std::map<FieldId, FieldIndexMeta> filedMap = {{vec, fieldIndexMeta}};
    IndexMetaPtr metaPtr =
        std::make_shared<CollectionIndexMeta>(100000, std::move(filedMap));
    auto segment_growing = CreateGrowingSegment(schema, metaPtr);
    auto segment = dynamic_cast<SegmentGrowingImpl*>(segment_growing.get());

    int64_t per_batch = 1000;
    int64_t n_batch = 5;
    if (data_type == DataType::VECTOR_FLOAT) {
        // GetVector for VECTOR_FLOAT
        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema, per_batch);
            auto fakevec = dataset.get_col<float>(vec);
            auto offset = segment->PreInsert(per_batch);
            segment->Insert(offset,
                            per_batch,
                            dataset.row_ids_.data(),
                            dataset.timestamps_.data(),
                            std::make_shared<InsertRecordProto>(*dataset.raw_));
            auto num_inserted = (i + 1) * per_batch;
            auto ids_ds = GenRandomIds(num_inserted);
            auto result = segment->bulk_subscript(
                nullptr, vec, ids_ds->GetIds(), num_inserted);

            auto vector =
                result.get()->mutable_vectors()->float_vector().data();
            EXPECT_TRUE(vector.size() == num_inserted * dim);
            for (size_t i = 0; i < num_inserted; ++i) {
                auto id = ids_ds->GetIds()[i];
                for (size_t j = 0; j < dim; ++j) {
                    EXPECT_TRUE(vector[i * dim + j] ==
                                fakevec[(id % per_batch) * dim + j]);
                }
            }
        }
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        // GetVector for VECTOR_FLOAT16
        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema, per_batch);
            auto fakevec = dataset.get_col<float16>(vec);
            auto offset = segment->PreInsert(per_batch);
            segment->Insert(offset,
                            per_batch,
                            dataset.row_ids_.data(),
                            dataset.timestamps_.data(),
                            std::make_shared<InsertRecordProto>(*dataset.raw_));
            auto num_inserted = (i + 1) * per_batch;
            auto ids_ds = GenRandomIds(num_inserted);
            auto result = segment->bulk_subscript(
                nullptr, vec, ids_ds->GetIds(), num_inserted);
            auto vector = result.get()->mutable_vectors()->float16_vector();
            EXPECT_TRUE(vector.size() == num_inserted * dim * sizeof(float16));
            for (size_t i = 0; i < num_inserted; ++i) {
                auto id = ids_ds->GetIds()[i];
                for (size_t j = 0; j < dim; ++j) {
                    EXPECT_TRUE(reinterpret_cast<float16*>(
                                    vector.data())[i * dim + j] ==
                                fakevec[(id % per_batch) * dim + j]);
                }
            }
        }
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        // GetVector for VECTOR_FLOAT16
        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema, per_batch);
            auto fakevec = dataset.get_col<bfloat16>(vec);
            auto offset = segment->PreInsert(per_batch);
            segment->Insert(offset,
                            per_batch,
                            dataset.row_ids_.data(),
                            dataset.timestamps_.data(),
                            std::make_shared<InsertRecordProto>(*dataset.raw_));
            auto num_inserted = (i + 1) * per_batch;
            auto ids_ds = GenRandomIds(num_inserted);
            auto result = segment->bulk_subscript(
                nullptr, vec, ids_ds->GetIds(), num_inserted);

            auto vector = result.get()->mutable_vectors()->bfloat16_vector();
            EXPECT_TRUE(vector.size() == num_inserted * dim * sizeof(bfloat16));
            for (size_t i = 0; i < num_inserted; ++i) {
                auto id = ids_ds->GetIds()[i];
                for (size_t j = 0; j < dim; ++j) {
                    EXPECT_TRUE(reinterpret_cast<bfloat16*>(
                                    vector.data())[i * dim + j] ==
                                fakevec[(id % per_batch) * dim + j]);
                }
            }
        }
    } else if (is_sparse) {
        // GetVector for VECTOR_SPARSE_U32_F32
        for (int64_t i = 0; i < n_batch; i++) {
            auto dataset = DataGen(schema, per_batch);
            auto fakevec = dataset.get_col<
                knowhere::sparse::SparseRow<milvus::SparseValueType>>(vec);
            auto offset = segment->PreInsert(per_batch);
            segment->Insert(offset,
                            per_batch,
                            dataset.row_ids_.data(),
                            dataset.timestamps_.data(),
                            std::make_shared<InsertRecordProto>(*dataset.raw_));
            auto num_inserted = (i + 1) * per_batch;
            auto ids_ds = GenRandomIds(num_inserted);
            auto result = segment->bulk_subscript(
                nullptr, vec, ids_ds->GetIds(), num_inserted);

            auto vector = result.get()
                              ->mutable_vectors()
                              ->sparse_float_vector()
                              .contents();
            EXPECT_TRUE(result.get()
                            ->mutable_vectors()
                            ->sparse_float_vector()
                            .contents_size() == num_inserted);
            auto sparse_rows = SparseBytesToRows(vector);
            for (size_t i = 0; i < num_inserted; ++i) {
                auto id = ids_ds->GetIds()[i];
                auto actual_row = sparse_rows[i];
                auto expected_row = fakevec[(id % per_batch)];
                EXPECT_TRUE(actual_row.size() == expected_row.size());
                for (size_t j = 0; j < actual_row.size(); ++j) {
                    EXPECT_TRUE(actual_row[j].id == expected_row[j].id);
                    EXPECT_TRUE(actual_row[j].val == expected_row[j].val);
                }
            }
        }
    }
}

// Exercise the same factory and reader path used by Expr, including an old
// query inside the sorted prefix and a latest query spanning the raw tail.
namespace {
bool
AwaitGrowingString(SegmentGrowingImpl& segment, FieldId field) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        if (segment.PinGrowingIndex(nullptr, field))
            return true;
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}
}  // namespace

TEST(GrowingScalarIntegration, SortedStringQueryBoundsAndColdReopen) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_chunk_rows(128);
    // Keep the integration comparison independent of expression result caches.
    const auto cache_enabled = exec::ExprResCacheManager::IsEnabled();
    exec::ExprResCacheManager::SetEnabled(false);
    auto cache_restore = std::shared_ptr<void>(nullptr, [cache_enabled](void*) {
        exec::ExprResCacheManager::SetEnabled(cache_enabled);
    });
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto name = schema->AddDebugField("name", DataType::VARCHAR, true);
    schema->set_primary_field_id(pk);
    std::vector<proto::plan::Expr> cases;
    for (auto op : {proto::plan::Equal,
                    proto::plan::LessThan,
                    proto::plan::GreaterEqual,
                    proto::plan::PrefixMatch,
                    proto::plan::PostfixMatch}) {
        proto::plan::Expr expression;
        auto* unary = expression.mutable_unary_range_expr();
        unary->set_op(op);
        unary->mutable_value()->set_string_val("1");
        unary->set_allocated_column_info(
            test::GenColumnInfo(name.get(),
                                proto::schema::VarChar,
                                false,
                                false,
                                proto::schema::None,
                                true));
        cases.push_back(expression);
    }
    proto::plan::Expr terms;
    auto* term = terms.mutable_term_expr();
    term->set_allocated_column_info(test::GenColumnInfo(name.get(),
                                                        proto::schema::VarChar,
                                                        false,
                                                        false,
                                                        proto::schema::None,
                                                        true));
    for (const auto* value : {"1", "2", "1", "tail-only"})
        term->add_values()->set_string_val(value);
    cases.push_back(terms);
    proto::plan::Expr nulls;
    auto* null = nulls.mutable_null_expr();
    null->set_op(proto::plan::NullExpr::IsNull);
    null->set_allocated_column_info(test::GenColumnInfo(name.get(),
                                                        proto::schema::VarChar,
                                                        false,
                                                        false,
                                                        proto::schema::None,
                                                        true));
    cases.push_back(nulls);
    for (auto op : {proto::plan::BinaryExpr::LogicalAnd,
                    proto::plan::BinaryExpr::LogicalOr}) {
        proto::plan::Expr expression;
        auto* binary = expression.mutable_binary_expr();
        binary->set_op(op);
        *binary->mutable_left() = cases[1];
        *binary->mutable_right() = cases[3];
        cases.push_back(expression);
    }
    proto::plan::Expr not_in;
    not_in.mutable_unary_expr()->set_op(proto::plan::UnaryExpr::Not);
    *not_in.mutable_unary_expr()->mutable_child() = terms;
    cases.push_back(not_in);

    for (const int64_t n : {99999, 100000, 100163}) {
        auto data = DataGen(schema, n, 42);
        for (int64_t i = 0; i < n; ++i) data.timestamps_[i] = 1000 + i;
        // Give the final row a unique membership hit and make offset 0 NULL.
        for (auto& field : *data.raw_->mutable_fields_data()) {
            if (field.field_id() != name.get())
                continue;
            field.clear_valid_data();
            auto* strings = field.mutable_scalars()->mutable_string_data();
            strings->clear_data();
            for (int64_t row = 0; row < n; ++row) {
                field.add_valid_data(row == n - 1 || row % 7 != 0);
                strings->add_data(row == n - 1 ? "tail-only"
                                               : std::to_string(row % 16));
            }
        }
        std::vector<BitsetType> reference;
        std::vector<std::vector<bool>> reference_validity;
        for (int mode = 0; mode < 2; ++mode) {
            SCOPED_TRACE(::testing::Message()
                         << "rows=" << n << ", mode=" << mode);
            config.set_growing_string_index(mode != 0, 256);
            auto segment = CreateGrowingSegment(schema, empty_index_meta);
            auto* growing = dynamic_cast<SegmentGrowingImpl*>(segment.get());
            const auto begin = segment->PreInsert(n);
            segment->Insert(begin,
                            n,
                            data.row_ids_.data(),
                            data.timestamps_.data(),
                            data.SharedRaw());
            ASSERT_FALSE(growing->PinGrowingIndex(nullptr, pk));
            auto eligible = std::make_shared<CollectionIndexMeta>(
                1024,
                std::map<FieldId, FieldIndexMeta>{
                    {name,
                     FieldIndexMeta(name, {{"index_type", "INVERTED"}}, {})}});
            growing->PrepareGrowingIndexForQuery(nullptr, name, eligible);
            if (mode != 0 && n >= 100000)
                ASSERT_TRUE(AwaitGrowingString(*growing, name));
            EXPECT_EQ(bool(growing->PinGrowingIndex(nullptr, name)),
                      mode != 0 && n >= 100000);
            size_t result_id = 0;
            for (const int64_t q : {int64_t{31}, n}) {
                for (const auto& expression : cases) {
                    auto plan = std::make_shared<plan::FilterBitsNode>(
                        DEFAULT_PLANNODE_ID,
                        query::ProtoParser(schema).ParseExprs(expression));
                    auto result =
                        query::ExecuteQueryExpr(plan, growing, q, 1000 + q - 1);
                    if (mode == 0)
                        reference.push_back(result.clone());
                    else {
                        ASSERT_EQ(result.size(), reference[result_id].size());
                        for (int64_t row = 0; row < q; ++row)
                            ASSERT_EQ(result[row], reference[result_id][row])
                                << row;
                    }
                    if (expression.has_term_expr() && q == n)
                        EXPECT_TRUE(result[n - 1]);
                    exec::OffsetVector offsets{
                        0, 1, int32_t(q / 2), int32_t(q - 1)};
                    auto gathered = test::gen_filter_res(
                        plan.get(), growing, q, 1000 + q - 1, &offsets);
                    BitsetTypeView bits(gathered->GetRawData(),
                                        gathered->size());
                    BitsetTypeView valid(gathered->GetValidRawData(),
                                         gathered->size());
                    ASSERT_EQ(bits.size(), offsets.size());
                    if (mode == 0)
                        reference_validity.emplace_back(offsets.size());
                    for (size_t i = 0; i < offsets.size(); ++i) {
                        if (mode == 0)
                            reference_validity.back()[i] = valid[i];
                        else
                            EXPECT_EQ(valid[i],
                                      reference_validity[result_id][i]);
                        EXPECT_EQ(bits[i] && valid[i], result[offsets[i]]);
                    }
                    ++result_id;
                }
            }
            if (mode != 0) {
                auto expanded = std::make_shared<Schema>(*schema);
                auto added =
                    expanded->AddDebugField("added", DataType::VARCHAR, true);
                expanded->set_schema_version(schema->get_schema_version() + 1);
                growing->Reopen(expanded);
                EXPECT_FALSE(growing->HasIndex(added));
                auto added_meta = std::make_shared<CollectionIndexMeta>(
                    1024,
                    std::map<FieldId, FieldIndexMeta>{
                        {added,
                         FieldIndexMeta(
                             added, {{"index_type", "INVERTED"}}, {})}});
                growing->PrepareGrowingIndexForQuery(
                    nullptr, added, added_meta);
                if (n >= 100000)
                    ASSERT_TRUE(AwaitGrowingString(*growing, added));
                auto pin = growing->PinGrowingIndex(nullptr, added, n);
                ASSERT_EQ(bool(pin), n >= 100000);
                if (pin)
                    EXPECT_EQ(
                        dynamic_cast<const index::INullReader&>(pin.Reader())
                            .IsNull()
                            .count(),
                        n);
            }
        }
    }
}

TEST(GrowingScalarIntegration, SortedStringLeavesMmapAndPrimaryKeyOnRawPath) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_growing_string_index(true);
    Schema schema;
    auto pk = schema.AddDebugField("pk", DataType::VARCHAR);
    auto name = schema.AddDebugField("name", DataType::VARCHAR);
    schema.set_primary_field_id(pk);
    GrowingIndexSet indexes;
    ConcurrentVector<std::string> heap(16);
    auto meta = std::make_shared<CollectionIndexMeta>(
        1024,
        std::map<FieldId, FieldIndexMeta>{
            {pk, FieldIndexMeta(pk, {{"index_type", "INVERTED"}}, {})},
            {name, FieldIndexMeta(name, {{"index_type", "INVERTED"}}, {})}});
    EXPECT_FALSE(indexes.StageAppender(
        schema, pk, meta, config, 0, &heap, nullptr, true));
    auto manager = storage::MmapManager::GetInstance().GetMmapChunkManager();
    auto descriptor = manager->Register();
    ConcurrentVector<std::string> raw(16, descriptor);
    EXPECT_FALSE(indexes.StageAppender(
        schema, name, meta, config, 0, &raw, nullptr, true));
    EXPECT_THROW(MakeGrowingStringSource(&raw), SegcoreError);
    manager->UnRegister(descriptor);
}

namespace {
IndexMetaPtr
StringReadMeta(FieldId field, FieldId vector, bool include_string) {
    std::map<FieldId, FieldIndexMeta> fields;
    fields.emplace(
        vector,
        FieldIndexMeta(
            vector, {{"index_type", "FLAT"}, {"metric_type", "L2"}}, {}));
    if (include_string)
        fields.emplace(field,
                       FieldIndexMeta(field, {{"index_type", "INVERTED"}}, {}));
    return std::make_shared<CollectionIndexMeta>(1024, std::move(fields));
}

proto::plan::Expr
StringEqual(FieldId field, proto::plan::OpType op = proto::plan::Equal) {
    proto::plan::Expr expression;
    auto* unary = expression.mutable_unary_range_expr();
    unary->set_op(op);
    unary->mutable_value()->set_string_val("alpha");
    unary->set_allocated_column_info(
        test::GenColumnInfo(field.get(), proto::schema::VarChar, false, false));
    return expression;
}

void
InsertStringRows(SegmentGrowingImpl& segment,
                 SchemaPtr schema,
                 FieldId field,
                 int64_t rows) {
    auto data = DataGen(schema, rows, 42);
    const auto begin = segment.PreInsert(rows);
    for (int64_t row = 0; row < rows; ++row) {
        data.row_ids_[row] = begin + row;
        data.timestamps_[row] = begin + row + 1;
    }
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() == field.get()) {
            auto* values = column.mutable_scalars()->mutable_string_data();
            values->clear_data();
            for (int64_t row = 0; row < rows; ++row) values->add_data("alpha");
        }
    }
    segment.Insert(begin,
                   rows,
                   data.row_ids_.data(),
                   data.timestamps_.data(),
                   data.SharedRaw());
}

int64_t
ReadStringView(SegmentGrowingImpl& segment,
               Collection& collection,
               FieldId vector,
               const proto::plan::Expr* expr,
               bool search) {
    proto::plan::PlanNode wire;
    if (search) {
        auto* anns = wire.mutable_vector_anns();
        anns->set_vector_type(proto::plan::VectorType::FloatVector);
        anns->set_placeholder_tag("$0");
        anns->set_field_id(vector.get());
        auto* info = anns->mutable_query_info();
        info->set_topk(1);
        info->set_round_decimal(-1);
        info->set_metric_type("L2");
        info->set_search_params("{}");
        if (expr)
            *anns->mutable_predicates() = *expr;
        auto bytes = wire.SerializeAsString();
        CSearchPlan output = nullptr;
        auto status = ::CreateSearchPlanByExpr(
            &collection, bytes.data(), bytes.size(), &output);
        EXPECT_EQ(status.error_code, Success) << status.error_msg;
        if (status.error_code != Success) {
            free(const_cast<char*>(status.error_msg));
            return -1;
        }
        std::unique_ptr<query::Plan> plan(static_cast<query::Plan*>(output));
        EXPECT_EQ(plan->read_index_meta_, collection.get_index_meta());
        auto result = segment.Search(plan.get(),
                                     nullptr,
                                     MAX_TIMESTAMP,
                                     folly::CancellationToken(),
                                     0,
                                     0,
                                     0,
                                     true,
                                     false,
                                     nullptr);
        return result->valid_count_;
    }
    auto* query = wire.mutable_query();
    auto* count = query->add_aggregates();
    count->set_op(proto::plan::count);
    count->set_field_id(0);
    if (expr)
        *query->mutable_predicates() = *expr;
    auto bytes = wire.SerializeAsString();
    CRetrievePlan output = nullptr;
    auto status = ::CreateRetrievePlanByExpr(
        &collection, bytes.data(), bytes.size(), &output);
    EXPECT_EQ(status.error_code, Success) << status.error_msg;
    if (status.error_code != Success) {
        free(const_cast<char*>(status.error_msg));
        return -1;
    }
    std::unique_ptr<query::RetrievePlan> plan(
        static_cast<query::RetrievePlan*>(output));
    EXPECT_EQ(plan->read_index_meta_, collection.get_index_meta());
    auto result = segment.Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, 1024 * 1024, false);
    EXPECT_EQ(result->fields_data_size(), 1);
    if (result->fields_data_size() != 1)
        return -1;
    const auto& counts = result->fields_data(0).scalars().long_data();
    EXPECT_EQ(counts.data_size(), 1);
    return counts.data_size() == 1 ? counts.data(0) : -1;
}
}  // namespace

TEST(GrowingScalarIntegration,
     LazyAdmissionUsesRequestMetadataForSearchAndRetrieve) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    const auto cache = exec::ExprResCacheManager::IsEnabled();
    exec::ExprResCacheManager::SetEnabled(false);
    auto restore_cache = std::shared_ptr<void>(nullptr, [cache](void*) {
        exec::ExprResCacheManager::SetEnabled(cache);
    });
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto name = schema->AddDebugField("name", DataType::VARCHAR);
    auto vec = schema->AddDebugField("vec", DataType::VECTOR_FLOAT, 2, "L2");
    schema->set_primary_field_id(pk);
    auto indexed = StringReadMeta(name, vec, true);
    Collection v1(schema), v2(schema);
    v1.set_index_meta(indexed);
    v2.set_index_meta(StringReadMeta(name, vec, false));
    auto equal = StringEqual(name);
    for (bool search : {false, true}) {
        config.set_growing_string_index(true);
        auto owned = CreateGrowingSegment(schema, indexed);
        auto& segment = dynamic_cast<SegmentGrowingImpl&>(*owned);
        InsertStringRows(segment, schema, name, 99999);
        EXPECT_EQ(ReadStringView(segment, v1, vec, &equal, search), 99999);
        EXPECT_FALSE(segment.HasIndex(name));
        InsertStringRows(segment, schema, name, 1);
        // G1 still has I in its construction metadata. V2 must not admit it.
        EXPECT_EQ(ReadStringView(segment, v2, vec, &equal, search), 100000);
        EXPECT_FALSE(segment.HasIndex(name));
        config.set_growing_string_index(false);
        EXPECT_EQ(ReadStringView(segment, v1, vec, &equal, search), 100000);
        EXPECT_FALSE(segment.HasIndex(name));
        config.set_growing_string_index(true);
        EXPECT_EQ(ReadStringView(segment, v1, vec, nullptr, search), 100000);
        EXPECT_FALSE(segment.HasIndex(name));
        for (auto op : {proto::plan::PostfixMatch,
                        proto::plan::InnerMatch,
                        proto::plan::Match}) {
            auto unsupported = StringEqual(name, op);
            EXPECT_EQ(ReadStringView(segment, v1, vec, &unsupported, search),
                      100000);
            EXPECT_FALSE(segment.HasIndex(name));
        }
        proto::plan::Expr empty;
        empty.mutable_term_expr()->set_allocated_column_info(
            test::GenColumnInfo(
                name.get(), proto::schema::VarChar, false, false));
        EXPECT_EQ(ReadStringView(segment, v1, vec, &empty, search), 0);
        EXPECT_FALSE(segment.HasIndex(name));
        proto::plan::Expr unused;
        auto* conjunction = unused.mutable_binary_expr();
        conjunction->set_op(proto::plan::BinaryExpr::LogicalAnd);
        *conjunction->mutable_left() = empty;
        *conjunction->mutable_right() = equal;
        EXPECT_EQ(ReadStringView(segment, v1, vec, &unused, search), 0);
        EXPECT_FALSE(segment.HasIndex(name));
        EXPECT_EQ(ReadStringView(segment, v1, vec, &equal, search), 100000);
        ASSERT_TRUE(segment.HasIndex(name));
        ASSERT_TRUE(AwaitGrowingString(segment, name));
        // DROP affects eligibility before admission, never this existing owner.
        InsertStringRows(segment, schema, name, 73000);
        EXPECT_EQ(ReadStringView(segment, v2, vec, &equal, search), 173000);
        ASSERT_TRUE(segment.HasIndex(name));
        EXPECT_EQ(segment.IndexRegistrations(name).size(), 1);
        EXPECT_EQ(ReadStringView(segment, v1, vec, &equal, search), 173000);
    }
}

TEST(GrowingScalarIntegration, OptionalBuildDoesNotGateSegmentVisibility) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    config.set_growing_string_index(true);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto name = schema->AddDebugField("name", DataType::VARCHAR);
    auto vec = schema->AddDebugField("vec", DataType::VECTOR_FLOAT, 2, "L2");
    schema->set_primary_field_id(pk);
    auto indexed = StringReadMeta(name, vec, true);
    auto owned = CreateGrowingSegment(schema, empty_index_meta);
    auto& segment = dynamic_cast<SegmentGrowingImpl&>(*owned);
    InsertStringRows(segment, schema, name, 100000);
    EXPECT_FALSE(segment.HasIndex(name));

    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
    std::mutex mutex;
    std::condition_variable cv;
    size_t entered = 0;
    bool release = false;
    const auto workers = pool.numThreads();
    std::vector<folly::SemiFuture<folly::Unit>> blockers;
    for (size_t i = 0; i < workers; ++i) {
        blockers.push_back(folly::via(&pool, [&] {
                               std::unique_lock lock(mutex);
                               ++entered;
                               cv.notify_all();
                               cv.wait(lock, [&] { return release; });
                           }).semi());
    }
    auto unblock = std::shared_ptr<void>(nullptr, [&](void*) {
        {
            std::lock_guard lock(mutex);
            release = true;
        }
        cv.notify_all();
        for (auto& blocker : blockers) std::move(blocker).get();
    });
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] {
            return entered == workers;
        }));
    }
    // Concurrent first requests share registration; all return without LOW.
    std::vector<std::future<void>> requests;
    for (int i = 0; i < 8; ++i)
        requests.push_back(std::async(std::launch::async, [&] {
            segment.PrepareGrowingIndexForQuery(nullptr, name, indexed);
        }));
    for (auto& request : requests) request.get();
    ASSERT_EQ(segment.IndexRegistrations(name).size(), 1);
    EXPECT_FALSE(segment.PinGrowingIndex(nullptr, name));
    InsertStringRows(segment, schema, name, 73000);
    EXPECT_EQ(segment.get_row_count(), 173000);
    Collection dropped(schema);
    dropped.set_index_meta(StringReadMeta(name, vec, false));
    auto equal = StringEqual(name);
    EXPECT_EQ(ReadStringView(segment, dropped, vec, &equal, false), 173000);
    EXPECT_FALSE(segment.PinGrowingIndex(nullptr, name));
    unblock.reset();
    ASSERT_TRUE(AwaitGrowingString(segment, name));
    EXPECT_EQ(ReadStringView(segment, dropped, vec, &equal, false), 173000);
}
