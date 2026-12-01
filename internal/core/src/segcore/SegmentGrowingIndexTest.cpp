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
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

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
#include "index/IndexInfo.h"
#include "index/VectorMemIndex.h"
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
#include "segcore/ConcurrentVector.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/IndexConfigGenerator.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/segcore_init_c.h"
#include "storage/FileManager.h"
#include "storage/MmapManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Util.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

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
    auto* growing_impl = dynamic_cast<SegmentGrowingImpl*>(growing.get());
    ASSERT_NE(growing_impl, nullptr);
    for (const auto& [begin, count] : {std::pair{0, 60}, std::pair{60, 40}}) {
        auto data = make_data(begin, count);
        auto offset = growing->PreInsert(count);
        growing->Insert(offset,
                        count,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.raw_);
        ASSERT_TRUE(growing_impl->get_indexing_record().SyncDataWithIndex(vec))
            << "algorithm must build an index instead of falling back";
        auto pin = growing_impl->get_indexing_record()
                       .get_vec_field_indexing(vec)
                       .get_segment_indexing();
        ASSERT_NE(pin.get(), nullptr);
        EXPECT_EQ(pin.get()->Count(), begin + count);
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
                    dataset.raw_);

    ASSERT_TRUE(segment_impl->get_indexing_record().SyncDataWithIndex(vec));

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
                        dataset.raw_);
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
                        dataset.raw_);
        return dataset;
    }

    FieldDataPtr
    CreateNullableFloatFieldData(const DataArray& data) const {
        std::vector<uint8_t> valid_bitmap((row_count + 7) / 8, 0);
        const auto& valid_data = GetFieldDataRowValidData(data);
        for (int64_t i = 0; i < row_count; ++i) {
            if (valid_data[i]) {
                valid_bitmap[i / 8] |= uint8_t{1} << (i % 8);
            }
        }

        auto field_data = storage::CreateFieldData(
            DataType::VECTOR_FLOAT, DataType::NONE, true, dim, row_count);
        field_data->FillFieldData(data.vectors().float_vector().data().data(),
                                  valid_bitmap.data(),
                                  row_count,
                                  0);
        return field_data;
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

    InsertBatch(segment.get(), 42);
    auto* raw_vector = segment_impl->get_insert_record().get_data_base(vec_);
    ASSERT_EQ(raw_vector->num_chunk(), 0);
    ASSERT_TRUE(segment_impl->CanReadRawVectorFromIndex(vec_));
    const auto raw_logical_count =
        raw_vector->get_offset_mapping().GetTotalCount();
    ASSERT_EQ(raw_logical_count, row_count);

    auto second_batch = DataGen(schema_, row_count, 44);
    auto expected = second_batch.get_col(vec_);
    auto field_data = CreateNullableFloatFieldData(*expected);
    auto offset = segment->PreInsert(row_count);
    segment_impl->load_field_data_common(
        vec_, offset, {field_data}, pk_, row_count);

    EXPECT_EQ(raw_vector->num_chunk(), 0);
    EXPECT_EQ(raw_vector->get_offset_mapping().GetTotalCount(),
              raw_logical_count);

    std::vector<int64_t> offsets(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        offsets[i] = row_count + i;
    }
    auto actual =
        segment_impl->bulk_subscript(nullptr, vec_, offsets.data(), row_count);
    AssertNullableFloatDataEqual(*actual, *expected);
}

TEST_P(GrowingIndexTest, AddWithoutBuildPool) {
    constexpr int N = 1024;
    constexpr int dim = 4;
    constexpr int add_cont = 5;

    milvus::index::CreateIndexInfo create_index_info;
    create_index_info.field_type = data_type;
    create_index_info.metric_type = metric_type;
    create_index_info.index_type = index_type;
    create_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("random", DataType::DOUBLE);
    auto vec = schema->AddDebugField("embeddings", data_type, dim, metric_type);
    schema->set_primary_field_id(pk);

    auto dataset = DataGen(schema, N);

    auto build_config = generate_build_conf(index_type, metric_type);

    if (data_type == DataType::VECTOR_FLOAT) {
        auto index = std::make_unique<milvus::index::VectorMemIndex<float>>(
            DataType::NONE,
            index_type,
            metric_type,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            false,
            milvus::storage::FileManagerContext());
        auto float_data = dataset.get_col<float>(vec);
        index->BuildWithDataset(knowhere::GenDataSet(N, dim, float_data.data()),
                                build_config);
        for (int i = 0; i < add_cont; i++) {
            index->AddWithDataset(
                knowhere::GenDataSet(N, dim, float_data.data()), build_config);
        }
        EXPECT_EQ(index->Count(), (add_cont + 1) * N);
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        auto index = std::make_unique<milvus::index::VectorMemIndex<float16>>(
            DataType::NONE,
            index_type,
            metric_type,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            false,
            milvus::storage::FileManagerContext());
        auto float16_data = dataset.get_col<float16>(vec);
        index->BuildWithDataset(
            knowhere::GenDataSet(N, dim, float16_data.data()), build_config);
        for (int i = 0; i < add_cont; i++) {
            index->AddWithDataset(
                knowhere::GenDataSet(N, dim, float16_data.data()),
                build_config);
        }
        EXPECT_EQ(index->Count(), (add_cont + 1) * N);
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        auto index = std::make_unique<milvus::index::VectorMemIndex<bfloat16>>(
            DataType::NONE,
            index_type,
            metric_type,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            false,
            milvus::storage::FileManagerContext());
        auto bfloat16_data = dataset.get_col<bfloat16>(vec);
        index->BuildWithDataset(
            knowhere::GenDataSet(N, dim, bfloat16_data.data()), build_config);
        for (int i = 0; i < add_cont; i++) {
            index->AddWithDataset(
                knowhere::GenDataSet(N, dim, bfloat16_data.data()),
                build_config);
        }
        EXPECT_EQ(index->Count(), (add_cont + 1) * N);
    } else if (is_sparse) {
        // Use the CC (concurrent) variant of sparse index types, since
        // non-CC sparse indices do not support incremental Add() after
        // the initial Build().
        auto cc_index_type =
            (index_type == knowhere::IndexEnum::INDEX_SPARSE_WAND)
                ? knowhere::IndexEnum::INDEX_SPARSE_WAND_CC
                : knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_CC;
        auto index =
            std::make_unique<milvus::index::VectorMemIndex<sparse_u32_f32>>(
                DataType::NONE,
                cc_index_type,
                metric_type,
                knowhere::Version::GetCurrentVersion().VersionNumber(),
                false,
                milvus::storage::FileManagerContext());
        auto sparse_data =
            dataset
                .get_col<knowhere::sparse::SparseRow<milvus::SparseValueType>>(
                    vec);
        index->BuildWithDataset(
            knowhere::GenDataSet(N, dim, sparse_data.data()), build_config);
        for (int i = 0; i < add_cont; i++) {
            index->AddWithDataset(
                knowhere::GenDataSet(N, dim, sparse_data.data()), build_config);
        }
        EXPECT_EQ(index->Count(), (add_cont + 1) * N);
    } else {
        throw std::invalid_argument("Unsupported data type");
    }
}

TEST(GrowingIndexBuildThreadRateTest, ResolvedAgainstBuildThreadPoolSize) {
    constexpr int64_t dim = 4;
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
    ApplyInterimIndexConfigForTest(interim_config, config);

    auto segment = CreateGrowingSegment(schema, meta_ptr);
    auto* growing_segment = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_segment, nullptr);
    const auto& indexing =
        growing_segment->get_indexing_record().get_vec_field_indexing(vec);

    const auto pool_size = static_cast<int64_t>(
        knowhere::KnowhereConfig::GetBuildThreadPoolSize());
    ASSERT_GT(pool_size, 0);

    auto build_thread_num = [&]() {
        auto params = indexing.get_build_params(DataType::VECTOR_FLOAT);
        return std::stoll(
            params[knowhere::meta::NUM_BUILD_THREAD].get<std::string>());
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
                            dataset.raw_);
        }

        // Guard against a vacuous comparison: if the interim index were never
        // built, both runs would fall back to brute force and match trivially.
        auto* growing_segment =
            dynamic_cast<SegmentGrowingImpl*>(segment.get());
        EXPECT_NE(growing_segment, nullptr);
        EXPECT_TRUE(
            growing_segment != nullptr &&
            growing_segment->get_indexing_record().SyncDataWithIndex(vec));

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

    auto build_config =
        knowhere::Json{{knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
                       {knowhere::meta::DIM, std::to_string(dim)},
                       {knowhere::indexparam::NLIST, "1"}};

    milvus::index::VectorMemIndex<float> index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        false,
        milvus::storage::FileManagerContext());
    index.SetGrowingMapping();

    std::array<float, 4> initial_data = {0.0F, 0.0F, 2.0F, 0.0F};
    std::array<bool, 3> initial_valid = {true, false, true};
    auto initial_dataset = knowhere::GenDataSet(2, dim, initial_data.data());
    initial_dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        initial_valid.data(), initial_valid.size()));
    index.BuildWithDataset(initial_dataset, build_config);

    ASSERT_EQ(index.GetLogicalCount(), 3);
    ASSERT_EQ(index.GetValidCount(), 2);
    EXPECT_TRUE(index.IsRowValid(0));
    EXPECT_TRUE(index.IsRowValid(2));

    std::array<bool, 2> all_null_tail = {false, false};
    auto all_null_dataset = knowhere::GenDataSet(0, dim, nullptr);
    all_null_dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        all_null_tail.data(), all_null_tail.size()));
    index.AddWithDataset(all_null_dataset, build_config);

    ASSERT_EQ(index.GetLogicalCount(), 5);
    ASSERT_EQ(index.GetValidCount(), 2);
    EXPECT_FALSE(index.IsRowValid(3));
    EXPECT_FALSE(index.IsRowValid(4));

    std::array<float, 4> appended_data = {5.0F, 0.0F, 7.0F, 0.0F};
    std::array<bool, 3> appended_valid = {true, false, true};
    auto appended_dataset = knowhere::GenDataSet(2, dim, appended_data.data());
    appended_dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        appended_valid.data(), appended_valid.size()));
    index.AddWithDataset(appended_dataset, build_config);

    ASSERT_EQ(index.GetLogicalCount(), 8);
    ASSERT_EQ(index.GetValidCount(), 4);
    EXPECT_TRUE(index.IsRowValid(0));
    EXPECT_TRUE(index.IsRowValid(2));
    EXPECT_TRUE(index.IsRowValid(5));
    EXPECT_FALSE(index.IsRowValid(6));
    EXPECT_TRUE(index.IsRowValid(7));
    EXPECT_EQ(index.Count(), 4);

    const std::array<int64_t, 4> logical_ids = {0, 2, 5, 7};
    auto vectors =
        index.GetVector(GenIdsDataset(logical_ids.size(), logical_ids.data()));
    const std::array<float, 8> expected = {
        0.0F, 0.0F, 2.0F, 0.0F, 5.0F, 0.0F, 7.0F, 0.0F};
    ASSERT_EQ(vectors.size(), sizeof(expected));
    EXPECT_EQ(std::memcmp(vectors.data(), expected.data(), sizeof(expected)),
              0);
}

TEST(GrowingIndexNullableVectorTest, LoadSparseEmptyRowsAcrossChunks) {
    constexpr int64_t row_count = 40;
    constexpr auto type = DataType::VECTOR_SPARSE_U32_F32;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vec =
        schema->AddDebugField("vec", type, 2, knowhere::metric::IP, true);
    schema->set_primary_field_id(pk);
    FieldIndexMeta field_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX},
         {"metric_type", knowhere::metric::IP}},
        {});
    auto meta = std::make_shared<CollectionIndexMeta>(
        row_count, std::map<FieldId, FieldIndexMeta>{{vec, field_meta}});

    // Row 0 is NULL, row 1 is present but empty, and the remaining rows
    // have a posting. All 39 physical rows participate in the initial build.
    using Row = knowhere::sparse::SparseRow<float>;
    std::vector<Row> rows(row_count - 1);
    for (size_t i = 1; i < rows.size(); ++i) {
        rows[i] = Row(1);
        rows[i].set_at(0, 1, static_cast<float>(i));
    }
    const uint8_t valid[] = {0xfe, 0xff, 0xff, 0xff, 0xff};
    auto field = storage::CreateFieldData(type, DataType::NONE, true, 1);
    field->FillFieldData(rows.data(), valid, row_count, 0);

    auto& mmap = storage::MmapManager::GetInstance().GetMmapConfig();
    const bool was_mmap = mmap.GetEnableGrowingMmap();
    Defer restore_mmap([&] { mmap.growing_enable_mmap = was_mmap; });
    mmap.growing_enable_mmap = false;
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    for (bool with_index : {false, true}) {
        SCOPED_TRACE(with_index);
        InterimIndexConfigForTest options;
        options.enable_interim_segment_index = with_index;
        options.nlist = 1;
        options.chunk_rows = 16;
        ApplyInterimIndexConfigForTest(options, config);
        auto segment = CreateGrowingSegment(schema, meta, 1, config);
        auto* growing = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(growing, nullptr);
        const auto offset = growing->PreInsert(row_count);
        growing->load_field_data_common(vec, offset, {field}, pk, row_count);
        ASSERT_EQ(growing->get_indexing_record().HasRawData(vec), with_index);

        const int64_t ids[] = {0, 1, row_count - 1};
        auto result = growing->bulk_subscript(nullptr, vec, ids, 3);
        const auto& validity = GetFieldDataRowValidData(*result);
        ASSERT_EQ(validity.size(), 3);
        EXPECT_FALSE(validity[0]);
        EXPECT_TRUE(validity[1]);
        EXPECT_TRUE(validity[2]);
        const auto& sparse = result->vectors().sparse_float_vector();
        ASSERT_EQ(sparse.contents_size(), 2);
        EXPECT_TRUE(sparse.contents(0).empty());
        EXPECT_EQ(sparse.contents(1),
                  std::string(static_cast<const char*>(rows.back().data()),
                              rows.back().data_byte_size()));
    }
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

    auto insert_data = std::make_unique<InsertRecordProto>();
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
                            insert_data.get());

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
                            dataset.raw_);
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
                            dataset.raw_);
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
                            dataset.raw_);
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
                            dataset.raw_);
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
