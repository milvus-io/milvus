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
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "common/FieldData.h"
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
#include "monitor/Monitor.h"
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
#include "index/GrowingIndexCatchupCost.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/segcore_init_c.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/ThreadPool.h"
#include "storage/Util.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/indexbuilder_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

namespace {

// Explicitly overrides asyncGrowingBuild for the lifetime of a test scope.
class ScopedAsyncGrowingBuild {
 public:
    ScopedAsyncGrowingBuild(SegcoreConfig& config, bool value)
        : config_(config),
          previous_(config.get_enable_async_growing_index_build()) {
        config_.set_enable_async_growing_index_build(value);
    }

    ~ScopedAsyncGrowingBuild() {
        config_.set_enable_async_growing_index_build(previous_);
    }

    ScopedAsyncGrowingBuild(const ScopedAsyncGrowingBuild&) = delete;
    ScopedAsyncGrowingBuild&
    operator=(const ScopedAsyncGrowingBuild&) = delete;

 private:
    SegcoreConfig& config_;
    bool previous_;
};

class ScopedAsyncGrowingCatchupPolicy {
 public:
    ScopedAsyncGrowingCatchupPolicy(SegcoreConfig& config,
                                    int64_t finalize_budget_ms,
                                    int64_t catchup_deadline_ms)
        : config_(config),
          previous_finalize_budget_ms_(
              config.get_async_growing_index_finalize_budget_ms()),
          previous_catchup_deadline_ms_(
              config.get_async_growing_index_catchup_deadline_ms()) {
        config_.set_async_growing_index_finalize_budget_ms(finalize_budget_ms);
        config_.set_async_growing_index_catchup_deadline_ms(
            catchup_deadline_ms);
    }

    ~ScopedAsyncGrowingCatchupPolicy() {
        config_.set_async_growing_index_finalize_budget_ms(
            previous_finalize_budget_ms_);
        config_.set_async_growing_index_catchup_deadline_ms(
            previous_catchup_deadline_ms_);
    }

    ScopedAsyncGrowingCatchupPolicy(const ScopedAsyncGrowingCatchupPolicy&) =
        delete;
    ScopedAsyncGrowingCatchupPolicy&
    operator=(const ScopedAsyncGrowingCatchupPolicy&) = delete;

 private:
    SegcoreConfig& config_;
    int64_t previous_finalize_budget_ms_;
    int64_t previous_catchup_deadline_ms_;
};

class ScopedVectorFieldMmap {
 public:
    explicit ScopedVectorFieldMmap(bool value)
        : config_(storage::MmapManager::GetInstance().GetMmapConfig()),
          previous_(config_.GetVectorFieldEnableMmap()) {
        // MmapConfig's setters were removed upstream; the fields are public.
        config_.vector_field_enable_mmap = value;
    }

    ~ScopedVectorFieldMmap() {
        config_.vector_field_enable_mmap = previous_;
    }

    ScopedVectorFieldMmap(const ScopedVectorFieldMmap&) = delete;
    ScopedVectorFieldMmap&
    operator=(const ScopedVectorFieldMmap&) = delete;

 private:
    storage::MmapConfig& config_;
    bool previous_;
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
    // This case asserts the synchronous contract "the batch that crosses the
    // build threshold leaves the index fully synchronized, so its chunks are
    // reclaimed before Insert returns". Async first build is covered by
    // GrowingIndexAsyncBuildTest instead.
    ScopedAsyncGrowingBuild sync_build(config, false);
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
    // Both cases assert raw-data ownership immediately after the insert that
    // crosses the build threshold, which is only defined for the synchronous
    // build path.
    ScopedAsyncGrowingBuild sync_build_{config_, false};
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
    // The assertion below requires the index (and its compact physical ids) to
    // serve the very first search after the triggering insert.
    ScopedAsyncGrowingBuild sync_build(config, false);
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

// ---------------------------------------------------------------------------
// Async first build of the growing interim index.
// Spec: docs/superpowers/specs/2026-07-30-growing-index-async-build-design.md
// ---------------------------------------------------------------------------

namespace {

using milvus::segcore::VectorFieldIndexing;

constexpr int64_t kAsyncDim = 16;
// max_index_row_count 226985 with build_ratio 0.1 and nlist 100 gives
// build_threshold = max(22698, 3900) = 22698, i.e. the third 10k batch
// triggers the first build and two more batches must be caught up.
constexpr int64_t kAsyncMaxIndexRowCount = 226985;
// get_build_threshold() for kAsyncMaxIndexRowCount above. The only
// structurally guaranteed catch-up window is
// [kAsyncBuildThreshold, trigger_batch_end): the triggering batch (the one
// whose insert flips kNotBuilt -> kBuilding) has rows below the threshold
// absorbed by the synchronous Phase 1 build, and the rest of that same
// batch can only reach the index via AddRange -> Copy*Rows during catch-up.
// Anything inserted in a *later* batch may instead land there through
// AddBatch* if the background finalize already published by then, so it
// only *probabilistically* exercises the catch-up slice arithmetic.
constexpr int64_t kAsyncBuildThreshold = 22698;

// Clears the process-wide test hook no matter how the test exits.
class ScopedBuildHook {
 public:
    explicit ScopedBuildHook(
        std::function<void(VectorFieldIndexing::GrowingBuildPhase)> hook) {
        VectorFieldIndexing::growing_build_test_hook_ = std::move(hook);
    }

    ~ScopedBuildHook() {
        VectorFieldIndexing::growing_build_test_hook_ = nullptr;
    }

    ScopedBuildHook(const ScopedBuildHook&) = delete;
    ScopedBuildHook&
    operator=(const ScopedBuildHook&) = delete;
};

struct AsyncBuildFixture {
    SchemaPtr schema;
    FieldId pk;
    FieldId vec;
    IndexMetaPtr meta;
    std::string plan_str;
};

// kAsyncBuildThreshold is hand-computed from build_ratio/nlist/max row count,
// and every async test's row arithmetic is built on it. Re-derive it from the
// production VecIndexConfig -- the exact object the segment's FieldIndexing
// will hold -- so a drift in GetBuildThreshold() fails loudly here instead of
// silently turning the tests' catch-up windows into no-ops. Runs inside
// MakeAsyncBuildFixture, so every async test inherits it. (A helper, not the
// fixture builder itself, because ASSERT_* only returns from a void function.)
void
AssertAsyncBuildThreshold(const FieldIndexMeta& field_index_meta,
                          int64_t max_index_row_count,
                          bool is_sparse) {
    if (max_index_row_count != kAsyncMaxIndexRowCount) {
        // Fixtures that deliberately pick another row count carry their own
        // expectations.
        return;
    }
    milvus::segcore::VecIndexConfig index_config(
        max_index_row_count,
        field_index_meta,
        SegcoreConfig::default_config(),
        SegmentType::Growing,
        is_sparse);
    ASSERT_EQ(kAsyncBuildThreshold, index_config.GetBuildThreshold())
        << "production get_build_threshold() drifted away from the "
           "hand-computed kAsyncBuildThreshold the async tests are built on";
}

AsyncBuildFixture
MakeAsyncBuildFixture(DataType data_type,
                      const std::string& index_type,
                      const knowhere::MetricType& metric,
                      bool nullable,
                      int64_t max_index_row_count = kAsyncMaxIndexRowCount) {
    AsyncBuildFixture fixture;
    fixture.schema = std::make_shared<Schema>();
    fixture.pk = fixture.schema->AddDebugField("pk", DataType::INT64);
    fixture.schema->AddDebugField("random", DataType::DOUBLE);
    fixture.vec = fixture.schema->AddDebugField(
        "embeddings", data_type, kAsyncDim, metric, nullable);
    fixture.schema->set_primary_field_id(fixture.pk);

    std::map<std::string, std::string> index_params = {
        {"index_type", index_type}, {"metric_type", metric}, {"nlist", "128"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(kAsyncDim)}};
    FieldIndexMeta field_index_meta(
        fixture.vec, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> field_map = {
        {fixture.vec, field_index_meta}};
    fixture.meta = std::make_shared<CollectionIndexMeta>(max_index_row_count,
                                                         std::move(field_map));
    AssertAsyncBuildThreshold(
        field_index_meta,
        max_index_row_count,
        /*is_sparse=*/data_type == DataType::VECTOR_SPARSE_U32_F32);

    milvus::proto::plan::PlanNode plan_node;
    auto vector_anns = plan_node.mutable_vector_anns();
    vector_anns->set_vector_type(
        data_type == DataType::VECTOR_SPARSE_U32_F32
            ? milvus::proto::plan::VectorType::SparseFloatVector
            : milvus::proto::plan::VectorType::FloatVector);
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(fixture.vec.get());
    auto query_info = vector_anns->mutable_query_info();
    query_info->set_topk(5);
    query_info->set_round_decimal(3);
    query_info->set_metric_type(metric);
    query_info->set_search_params(R"({"nprobe": 16})");
    fixture.plan_str = plan_node.SerializeAsString();
    return fixture;
}

void
ApplyAsyncBuildConfig(SegcoreConfig& config) {
    InterimIndexConfigForTest interim_config;
    interim_config.chunk_rows = 1024;
    interim_config.dense_vector_interim_index_type =
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    ApplyInterimIndexConfigForTest(interim_config, config);
}

bool
WaitSynced(const SegmentGrowingImpl* segment, FieldId vec, int timeout_ms) {
    for (int waited = 0; waited < timeout_ms; waited += 10) {
        if (segment->get_indexing_record().SyncDataWithIndex(vec)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return segment->get_indexing_record().SyncDataWithIndex(vec);
}

bool
WaitState(const SegmentGrowingImpl* segment,
          FieldId vec,
          VectorFieldIndexing::GrowingIndexState expected,
          int timeout_ms) {
    for (int waited = 0; waited < timeout_ms; waited += 10) {
        if (segment->get_indexing_record()
                .get_vec_field_indexing(vec)
                .get_growing_index_state() == expected) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return segment->get_indexing_record()
               .get_vec_field_indexing(vec)
               .get_growing_index_state() == expected;
}

int64_t
IndexedRowCount(const SegmentGrowingImpl* segment, FieldId vec) {
    const auto& indexing =
        segment->get_indexing_record().get_vec_field_indexing(vec);
    auto pinned = indexing.get_segment_indexing();
    auto* vec_index = dynamic_cast<index::VectorIndex*>(pinned.get());
    if (vec_index == nullptr) {
        return -1;
    }
    return vec_index->Count();
}

// Inserts one batch and returns the generated data (kept alive by the caller
// when the vectors are needed afterwards). `patch` runs on the generated data
// before it is inserted, so a test can plant a known vector in a known row.
GeneratedData
InsertAsyncBatch(SegmentGrowing* segment,
                 const SchemaPtr& schema,
                 int64_t rows,
                 uint64_t seed,
                 const std::function<void(GeneratedData&)>& patch = nullptr) {
    auto dataset = DataGen(schema, rows, seed);
    if (patch) {
        patch(dataset);
    }
    auto offset = segment->PreInsert(rows);
    segment->Insert(offset,
                    rows,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.raw_);
    return dataset;
}

// The first payload read materializes raw chunks. The second hands the
// batch to the index after the preceding batch has already been dispatched.
class NullableFloatLoadBatch : public milvus::FieldData<milvus::FloatVector> {
    using Base = milvus::FieldData<milvus::FloatVector>;

 public:
    NullableFloatLoadBatch(int64_t rows,
                           int seed,
                           std::function<void()> before_index_read = {})
        : Base(kAsyncDim, DataType::VECTOR_FLOAT, /*nullable=*/true, rows),
          before_index_read_(std::move(before_index_read)) {
        std::vector<float> values(rows * kAsyncDim);
        for (size_t i = 0; i < values.size(); ++i) {
            values[i] =
                static_cast<float>((i * 313 + (i / 11) * 17 + seed) % 1021) /
                1021.0f;
        }
        std::vector<uint8_t> validity((rows + 7) / 8, 0xff);
        FillFieldData(values.data(), validity.data(), rows, 0);
    }

    void*
    Data() override {
        if (++reads_ == 2 && before_index_read_) {
            before_index_read_();
        }
        return Base::Data();
    }

 private:
    int reads_ = 0;
    std::function<void()> before_index_read_;
};

void
MakeDenseBatchAllNull(GeneratedData& batch, FieldId vector_field) {
    for (auto& field : *batch.raw_->mutable_fields_data()) {
        if (field.field_id() == vector_field.get()) {
            auto* validity = MutableFieldDataRowValidData(&field);
            std::fill(validity->begin(), validity->end(), false);
            field.mutable_vectors()->mutable_float_vector()->clear_data();
            return;
        }
    }
}

std::unique_ptr<milvus::query::PlaceholderGroup>
MakeAsyncPlaceholders(DataType data_type,
                      const milvus::query::Plan* plan,
                      int num_queries) {
    namespace ser = milvus::proto::common;
    ser::PlaceholderGroup ph_group_raw;
    if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
        ph_group_raw = CreateSparseFloatPlaceholderGroup(num_queries);
    } else {
        ph_group_raw = CreatePlaceholderGroup(num_queries, kAsyncDim, 1024);
    }
    return ParsePlaceholderGroup(plan, ph_group_raw.SerializeAsString());
}

// nq=1 placeholder holding exactly the dim-kAsyncDim vector at `vec`.
std::unique_ptr<milvus::query::PlaceholderGroup>
MakeSingleDensePlaceholder(const milvus::query::Plan* plan, const float* vec) {
    auto raw_group = CreatePlaceholderGroupFromBlob(1, kAsyncDim, vec);
    return ParsePlaceholderGroup(plan, raw_group.SerializeAsString());
}

// nq=1 placeholder holding exactly `row`.
std::unique_ptr<milvus::query::PlaceholderGroup>
MakeSingleSparsePlaceholder(
    const milvus::query::Plan* plan,
    const knowhere::sparse::SparseRow<milvus::SparseValueType>& row) {
    namespace ser = milvus::proto::common;
    ser::PlaceholderGroup raw_group;
    auto* value = raw_group.add_placeholders();
    value->set_tag("$0");
    value->set_type(ser::PlaceholderType::SparseFloatVector);
    value->add_values(row.data(), row.data_byte_size());
    return ParsePlaceholderGroup(plan, raw_group.SerializeAsString());
}

// Sets an atomic flag on every scope exit, including the early return an
// ASSERT_* failure produces. Used to unpark a build thread that a test hook
// is holding: declare it *after* the object whose destructor would otherwise
// block on that thread, so it fires first.
class ScopedFlagOnExit {
 public:
    explicit ScopedFlagOnExit(std::atomic<bool>& flag) : flag_(flag) {
    }

    ~ScopedFlagOnExit() {
        flag_.store(true);
    }

    ScopedFlagOnExit(const ScopedFlagOnExit&) = delete;
    ScopedFlagOnExit&
    operator=(const ScopedFlagOnExit&) = delete;

 private:
    std::atomic<bool>& flag_;
};

// Spins until `flag` is set or the timeout expires; returns the final value.
bool
WaitFlag(const std::atomic<bool>& flag, int timeout_ms) {
    for (int waited = 0; waited < timeout_ms && !flag.load(); waited += 5) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return flag.load();
}

// Spins until `counter` reaches `target` or the timeout expires.
bool
WaitAtLeast(const std::atomic<int>& counter, int target, int timeout_ms) {
    for (int waited = 0; waited < timeout_ms && counter.load() < target;
         waited += 5) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return counter.load() >= target;
}

// For the one hook that writes to the segment (StallFallbackForcesFinalize):
// stops further hook writes and waits until no hook call is inside the segment
// any more. Declare it *after* the segment so it runs before the segment
// destructor on every exit path -- a hook insert racing that destructor would
// touch half-destroyed members. Pairs with HookSegmentGate below.
class ScopedHookQuiesce {
 public:
    ScopedHookQuiesce(std::atomic<bool>& disabled, std::atomic<int>& inflight)
        : disabled_(disabled), inflight_(inflight) {
    }

    ~ScopedHookQuiesce() {
        disabled_.store(true);
        while (inflight_.load() != 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    ScopedHookQuiesce(const ScopedHookQuiesce&) = delete;
    ScopedHookQuiesce&
    operator=(const ScopedHookQuiesce&) = delete;

 private:
    std::atomic<bool>& disabled_;
    std::atomic<int>& inflight_;
};

// Admission ticket for a hook call that is about to touch the segment. The
// counter is incremented *before* `disabled` is read while ScopedHookQuiesce
// sets `disabled` before reading the counter, so under seq_cst at least one
// side always observes the other: either the quiesce waits for this call, or
// this call declines. Releases the ticket on every exit path (an exception out
// of Insert would otherwise strand the quiesce forever).
class HookSegmentGate {
 public:
    HookSegmentGate(const std::atomic<bool>& disabled,
                    std::atomic<int>& inflight)
        : inflight_(inflight) {
        inflight_.fetch_add(1);
        admitted_ = !disabled.load();
        if (!admitted_) {
            inflight_.fetch_sub(1);
        }
    }

    ~HookSegmentGate() {
        if (admitted_) {
            inflight_.fetch_sub(1);
        }
    }

    explicit operator bool() const {
        return admitted_;
    }

    HookSegmentGate(const HookSegmentGate&) = delete;
    HookSegmentGate&
    operator=(const HookSegmentGate&) = delete;

 private:
    std::atomic<int>& inflight_;
    bool admitted_;
};

}  // namespace

TEST(GrowingIndexAsyncBuildTest, BuildOffInsertPathAndCatchesUp) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy catchup_policy(
        config, /*finalize_budget_ms=*/20, /*catchup_deadline_ms=*/30000);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    constexpr int64_t per_batch = 10000;
    constexpr int64_t n_batch = 5;
    // The build threshold (kAsyncBuildThreshold == 22698) is crossed by the
    // third batch (index 2, rows [20000, 30000)), so the last batch is
    // *probabilistically* inside the catch-up range: it only exercises
    // CopyDenseRows with from > 0 if the background finalize hasn't already
    // published by the time it's inserted. The triggering batch itself is
    // the structurally guaranteed catch-up window -- see threshold_batch
    // below.
    static_assert(kAsyncBuildThreshold / per_batch < n_batch - 1,
                  "triggering batch must precede the last batch");
    constexpr int64_t kThresholdBatchIdx = kAsyncBuildThreshold / per_batch;
    std::unique_ptr<GeneratedData> last_batch;
    std::unique_ptr<GeneratedData> threshold_batch;
    for (int64_t i = 0; i < n_batch; i++) {
        // DataGen seeds row n of a batch with (batch seed + n), so batches
        // whose seeds are closer together than per_batch share vectors
        // verbatim. Spacing them apart keeps every inserted vector unique,
        // which is what makes the exact-match probes below unambiguous.
        auto dataset = InsertAsyncBatch(
            segment.get(), fixture.schema, per_batch, 42 + i * 2 * per_batch);
        if (i == n_batch - 1) {
            last_batch = std::make_unique<GeneratedData>(std::move(dataset));
        } else if (i == kThresholdBatchIdx) {
            threshold_batch =
                std::make_unique<GeneratedData>(std::move(dataset));
        }
        // Insert must not wait for the build: the segment stays searchable
        // through the whole build/catch-up window.
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries);
        EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
        EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);
    }

    // The background task eventually catches up and publishes.
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_EQ(segment_impl->get_indexing_record()
                  .get_vec_field_indexing(fixture.vec)
                  .get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kSynced);
    // No row was dropped between the first build and the locked finalize.
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), n_batch * per_batch);

    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);

    // Content check, not just a count: query with the exact vector of a row
    // that was copied during catch-up. A misaligned catch-up slice would put
    // some other row's data at this offset, so the self-match would either
    // land on a different seg_offset or stop being an exact (distance 0) hit.
    ASSERT_NE(last_batch, nullptr);
    constexpr int64_t probe_row = 4237;
    constexpr int64_t probe_offset = (n_batch - 1) * per_batch + probe_row;
    auto probe_vectors = last_batch->get_col<float>(fixture.vec);
    ASSERT_EQ(probe_vectors.size(), per_batch * kAsyncDim);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->total_nq_, 1);
    ASSERT_EQ(probe_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(probe_sr->seg_offsets_[0], probe_offset);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);

    // Second content check, this one at a seg_offset inside the
    // *structurally guaranteed* catch-up window [kAsyncBuildThreshold,
    // threshold-batch end) -- rows here can only have reached the index via
    // AddRange -> CopyDenseRows, unlike the last-batch probe above which
    // depends on winning the race against the background finalize.
    ASSERT_NE(threshold_batch, nullptr);
    constexpr int64_t threshold_probe_offset = 25000;
    static_assert(
        threshold_probe_offset >= kAsyncBuildThreshold &&
            threshold_probe_offset < (kThresholdBatchIdx + 1) * per_batch,
        "threshold probe offset must land inside the structurally "
        "guaranteed catch-up window");
    constexpr int64_t threshold_probe_row =
        threshold_probe_offset - kThresholdBatchIdx * per_batch;
    auto threshold_probe_vectors = threshold_batch->get_col<float>(fixture.vec);
    ASSERT_EQ(threshold_probe_vectors.size(), per_batch * kAsyncDim);
    auto threshold_probe_ph = MakeSingleDensePlaceholder(
        plan.get(),
        threshold_probe_vectors.data() + threshold_probe_row * kAsyncDim);
    auto threshold_probe_sr =
        segment->Search(plan.get(), threshold_probe_ph.get(), 1000000);
    ASSERT_EQ(threshold_probe_sr->total_nq_, 1);
    ASSERT_EQ(threshold_probe_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(threshold_probe_sr->seg_offsets_[0], threshold_probe_offset);
    EXPECT_NEAR(threshold_probe_sr->distances_[0], 0.0f, 1e-5);

    // Later inserts go directly to the published index.
    InsertAsyncBatch(
        segment.get(), fixture.schema, per_batch, 42 + 10 * per_batch);
    auto* field_data =
        segment_impl->get_insert_record().get_data<milvus::FloatVector>(
            fixture.vec);
    EXPECT_EQ(field_data->num_chunk(), 0);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              (n_batch + 1) * per_batch);
    sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);
}

// Watermark-monotonicity regression: SegmentGrowingImpl::Insert takes only a
// shared lock on sch_mutex_, so the segcore API permits two pre-reserved
// inserts to reach AppendingIndex out of offset order. With a plain
// pending_upto_ store the lower batch would REGRESS the watermark, the
// finalize would target the regressed value, and the published index would
// silently miss the higher batch's rows (its AppendingIndex already
// returned). AdvanceWatermarkLocked's max-store is the defense; this test
// reproduces the reordering deterministically in a single thread: reserve
// two ranges up front, insert the HIGHER range first, then the lower one,
// with the background task parked at kBeforeBuild so both updates land in
// the kBuilding arm as pure watermark writes.
TEST(GrowingIndexAsyncBuildTest, OutOfOrderInsertsKeepWatermarkMonotonic) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);

    std::promise<void> parked;
    auto parked_future = parked.get_future();
    std::atomic<bool> release{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            parked.set_value();
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    });
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    // Cross the threshold in one batch; the background task parks at
    // kBeforeBuild, freezing the segment in kBuilding.
    constexpr int64_t trigger_rows = kAsyncBuildThreshold + 302;  // 23000
    InsertAsyncBatch(segment.get(), fixture.schema, trigger_rows, /*seed=*/42);
    parked_future.wait();

    // Reserve both ranges first, then insert them in reverse offset order.
    constexpr int64_t batch_rows = 2000;
    auto low_offset = segment->PreInsert(batch_rows);   // [23000, 25000)
    auto high_offset = segment->PreInsert(batch_rows);  // [25000, 27000)
    ASSERT_EQ(low_offset + batch_rows, high_offset);

    // Seeds spaced so every vector in the segment stays unique (DataGen
    // seeds row n with seed + n).
    auto high_data = DataGen(fixture.schema, batch_rows, /*seed=*/100000);
    auto low_data = DataGen(fixture.schema, batch_rows, /*seed=*/60000);
    segment->Insert(high_offset,
                    batch_rows,
                    high_data.row_ids_.data(),
                    high_data.timestamps_.data(),
                    high_data.raw_);
    segment->Insert(low_offset,
                    batch_rows,
                    low_data.row_ids_.data(),
                    low_data.timestamps_.data(),
                    low_data.raw_);

    release.store(true);
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));

    // Everything the two out-of-order batches wrote must be in the index.
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              trigger_rows + 2 * batch_rows);

    // The high batch's tail row is the discriminator: with a plain-store
    // watermark the finalize target would have regressed to low_offset +
    // batch_rows and rows [25000, 27000) would be missing from the
    // published index.
    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int64_t probe_row = batch_rows - 1;
    auto probe_vectors = high_data.get_col<float>(fixture.vec);
    ASSERT_EQ(probe_vectors.size(), batch_rows * kAsyncDim);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->total_nq_, 1);
    ASSERT_GE(probe_sr->seg_offsets_.size(), 1);
    EXPECT_EQ(probe_sr->seg_offsets_[0], high_offset + probe_row);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);

    // And a low-batch row for completeness.
    auto low_probe_vectors = low_data.get_col<float>(fixture.vec);
    auto low_probe_ph =
        MakeSingleDensePlaceholder(plan.get(), low_probe_vectors.data());
    auto low_probe_sr =
        segment->Search(plan.get(), low_probe_ph.get(), 1000000);
    EXPECT_EQ(low_probe_sr->seg_offsets_[0], low_offset);
    EXPECT_NEAR(low_probe_sr->distances_[0], 0.0f, 1e-5);
}

TEST(GrowingIndexAsyncBuildTest,
     OutOfOrderHighBatchWaitsForLowerHoleDuringActiveCatchUp) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);

    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    using State = VectorFieldIndexing::GrowingIndexState;
    std::atomic<bool> at_after_build{false};
    std::atomic<bool> release_after_build{false};
    std::atomic<int> finalize_checks{0};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kAfterBuild) {
            at_after_build.store(true);
            while (!release_after_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
        } else if (phase == Phase::kBeforeFinalize) {
            finalize_checks.fetch_add(1);
        }
    });
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_after_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    constexpr int64_t trigger_rows = kAsyncBuildThreshold + 302;  // 23000
    InsertAsyncBatch(segment.get(), fixture.schema, trigger_rows, /*seed=*/42);
    ASSERT_TRUE(WaitFlag(at_after_build, /*timeout_ms=*/60000));

    // Reserve two ranges, then insert ONLY the higher range while CatchUp runs
    // unparked. CatchUp must NOT copy or publish the unwritten lower hole or
    // reclaim raw chunks until the lower range completes.
    constexpr int64_t batch_rows = 2000;
    auto low_offset = segment->PreInsert(batch_rows);   // [23000, 25000)
    auto high_offset = segment->PreInsert(batch_rows);  // [25000, 27000)
    ASSERT_EQ(low_offset + batch_rows, high_offset);

    auto high_data = DataGen(fixture.schema, batch_rows, /*seed=*/100000);
    auto low_data = DataGen(fixture.schema, batch_rows, /*seed=*/60000);
    segment->Insert(high_offset,
                    batch_rows,
                    high_data.row_ids_.data(),
                    high_data.timestamps_.data(),
                    high_data.raw_);

    release_after_build.store(true);
    ASSERT_TRUE(WaitAtLeast(finalize_checks, 2, /*timeout_ms=*/10000));
    EXPECT_EQ(segment_impl->get_indexing_record()
                  .get_vec_field_indexing(fixture.vec)
                  .get_growing_index_state(),
              State::kBuilding);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_GT(segment_impl->get_insert_record()
                  .get_data_base(fixture.vec)
                  ->num_chunk(),
              0);

    // Closing the lower reservation unblocks contiguous catch-up through 27000.
    segment->Insert(low_offset,
                    batch_rows,
                    low_data.row_ids_.data(),
                    low_data.timestamps_.data(),
                    low_data.raw_);
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              trigger_rows + 2 * batch_rows);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    auto low_probe_vectors = low_data.get_col<float>(fixture.vec);
    auto low_probe_ph =
        MakeSingleDensePlaceholder(plan.get(), low_probe_vectors.data());
    auto low_probe_sr =
        segment->Search(plan.get(), low_probe_ph.get(), 1000000);
    ASSERT_GE(low_probe_sr->seg_offsets_.size(), 1);
    EXPECT_EQ(low_probe_sr->seg_offsets_[0], low_offset);
    EXPECT_NEAR(low_probe_sr->distances_[0], 0.0f, 1e-5);

    auto high_probe_vectors = high_data.get_col<float>(fixture.vec);
    auto high_probe_ph =
        MakeSingleDensePlaceholder(plan.get(), high_probe_vectors.data());
    auto high_probe_sr =
        segment->Search(plan.get(), high_probe_ph.get(), 1000000);
    ASSERT_GE(high_probe_sr->seg_offsets_.size(), 1);
    EXPECT_EQ(high_probe_sr->seg_offsets_[0], high_offset);
    EXPECT_NEAR(high_probe_sr->distances_[0], 0.0f, 1e-5);
}

// The dividing assertion against async semantics: with async first build
// turned off, the batch that crosses the build threshold must leave the
// index fully synced *before* Insert returns -- no WaitSynced polling
// needed, unlike every other test in this suite.
TEST(GrowingIndexAsyncBuildTest, SyncFallbackBehavesLikeLegacy) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild sync_build(config, false);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segmentImplPtr = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segmentImplPtr, nullptr);

    // A single batch that crosses kAsyncBuildThreshold (22698): in sync mode
    // Insert() builds and adds the interim index inline on the calling
    // thread, so there is no background task to wait for.
    constexpr int64_t rows = kAsyncBuildThreshold + 5000;
    InsertAsyncBatch(segment.get(), fixture.schema, rows, /*seed=*/13);

    // No WaitSynced: the assertion is made immediately after Insert returns.
    // (The kBuilding/kSynced state machine is async-only -- see
    // AppendSegmentIndexDense's "Legacy synchronous path" branch in
    // FieldIndexing.cpp, which drives `built_` instead and never touches
    // state_ -- so this test does not assert on get_growing_index_state().)
    EXPECT_TRUE(
        segmentImplPtr->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_EQ(IndexedRowCount(segmentImplPtr, fixture.vec), rows);

    // try_remove_chunks runs inline on the same insert path in sync mode, so
    // raw chunks are reclaimed immediately too (IVF_FLAT_CC keeps raw data,
    // so the index owns it now) -- matching legacy pre-async behavior.
    auto* field_data =
        segmentImplPtr->get_insert_record().get_data<milvus::FloatVector>(
            fixture.vec);
    EXPECT_EQ(field_data->num_chunk(), 0);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);
    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->total_nq_, num_queries);
    EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);
}

TEST(GrowingIndexAsyncBuildTest, SubmitRejectionKeepsRawDataSearchable) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    using SubmitPhase = milvus::ThreadPool::SubmitPhase;
    using State = VectorFieldIndexing::GrowingIndexState;
    int submissions = 0;
    const milvus::ThreadPool::SubmitHook submit_hook = [&](SubmitPhase phase) {
        if (phase == SubmitPhase::kBeforeEnqueue) {
            ++submissions;
            throw std::runtime_error("injected executor rejection");
        }
    };
    milvus::ThreadPool::SetSubmitHookForTest(&submit_hook);
    auto clear_hook = folly::makeGuard(
        [] { milvus::ThreadPool::SetSubmitHookForTest(nullptr); });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    const auto& indexing =
        impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    const auto submit_failures_before =
        milvus::monitor::internal_core_growing_index_submit_failures.Value();

    constexpr int64_t initial_rows = 25000;
    auto initial =
        InsertAsyncBatch(segment.get(), fixture.schema, initial_rows, 17);
    EXPECT_EQ(impl->get_row_count(), initial_rows);
    EXPECT_EQ(indexing.get_growing_index_state(), State::kDisabled);

    auto next = InsertAsyncBatch(segment.get(), fixture.schema, 2000, 50017);
    EXPECT_EQ(impl->get_row_count(), initial_rows + 2000);
    EXPECT_EQ(submissions, 1);
    EXPECT_EQ(indexing.get_growing_index_state(), State::kDisabled);
    EXPECT_FALSE(impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_GT(impl->get_insert_record().get_data_base(fixture.vec)->num_chunk(),
              0);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_growing_index_submit_failures.Value(),
        submit_failures_before + 1);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    auto expect_exact_hit = [&](const GeneratedData& batch, int64_t offset) {
        auto vectors = batch.get_col<float>(fixture.vec);
        auto probe = MakeSingleDensePlaceholder(plan.get(), vectors.data());
        auto result = segment->Search(plan.get(), probe.get(), 1000000);
        ASSERT_FALSE(result->seg_offsets_.empty());
        EXPECT_EQ(result->seg_offsets_[0], offset);
        EXPECT_NEAR(result->distances_[0], 0.0f, 1e-5);
    };
    expect_exact_hit(initial, 0);
    expect_exact_hit(next, initial_rows);
}

TEST(GrowingIndexAsyncBuildTest, SubmitErrorAfterWorkerStartsKeepsBuild) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    using SubmitPhase = milvus::ThreadPool::SubmitPhase;
    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    std::atomic<bool> worker_started{false};
    ScopedBuildHook build_hook([&](Phase phase) {
        if (phase == Phase::kBeforeBuild) {
            worker_started.store(true);
        }
    });
    int submit_errors = 0;
    const milvus::ThreadPool::SubmitHook submit_hook = [&](SubmitPhase phase) {
        if (phase == SubmitPhase::kAfterEnqueue) {
            ASSERT_TRUE(WaitFlag(worker_started, 10000));
            ++submit_errors;
            throw std::runtime_error("injected error after enqueue");
        }
    };
    milvus::ThreadPool::SetSubmitHookForTest(&submit_hook);
    auto clear_hook = folly::makeGuard(
        [] { milvus::ThreadPool::SetSubmitHookForTest(nullptr); });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    const auto submit_failures_before =
        milvus::monitor::internal_core_growing_index_submit_failures.Value();

    constexpr int64_t initial_rows = 25000;
    InsertAsyncBatch(segment.get(), fixture.schema, initial_rows, 23);
    EXPECT_EQ(impl->get_row_count(), initial_rows);
    EXPECT_EQ(submit_errors, 1);
    ASSERT_TRUE(WaitSynced(impl, fixture.vec, 10000));
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), initial_rows);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_growing_index_submit_failures.Value(),
        submit_failures_before);
}

TEST(GrowingIndexAsyncBuildTest, BuildFailureDisablesIndexPermanently) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<int> hook_calls{0};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            hook_calls.fetch_add(1);
            ThrowInfo(UnexpectedError, "injected build failure");
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    constexpr int64_t per_batch = 25000;
    for (int64_t i = 0; i < 3; i++) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 7 + i);
        ASSERT_TRUE(WaitState(segment_impl,
                              fixture.vec,
                              VectorFieldIndexing::GrowingIndexState::kDisabled,
                              /*timeout_ms=*/30000));
    }

    // Exactly one build attempt: kDisabled has no back edge to kNotBuilt.
    EXPECT_EQ(hook_calls.load(), 1);
    // Never synced, and brute-force search keeps working.
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    auto* field_data =
        segment_impl->get_insert_record().get_data<milvus::FloatVector>(
            fixture.vec);
    EXPECT_GT(field_data->num_chunk(), 0);
    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->total_nq_, num_queries);
    EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);
}

// Spec §7 G2. Failure in *Phase 2*, after Phase 1 already produced a real
// index and the first catch-up round already added rows to it. This is the
// only path that runs handle_failure with a live index in `index_` -- it must
// still land in kDisabled, never publish, never re-trigger, and leave the raw
// chunks (which the index never took ownership of, since sync_with_index_
// stayed false) intact for the brute-force scan.
TEST(GrowingIndexAsyncBuildTest, CatchupFailureDisablesIndexAfterFirstBuild) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<int> build_calls{0};
    std::atomic<int> catchup_calls{0};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            build_calls.fetch_add(1);
            return;
        }
        if (phase ==
            VectorFieldIndexing::GrowingBuildPhase::kAfterCatchupRound) {
            catchup_calls.fetch_add(1);
            ThrowInfo(UnexpectedError, "injected catch-up failure");
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int top_k = 5;

    // Phase 1 builds rows [0, kAsyncBuildThreshold) and leaves a
    // 25000 - 22698 = 2302 row gap, so the catch-up loop is guaranteed to run
    // at least one round with gap > 0 -- i.e. to reach the hook at all.
    constexpr int64_t per_batch = 25000;
    static_assert(per_batch > kAsyncBuildThreshold,
                  "the triggering batch must leave a non-empty catch-up gap");
    auto first_batch =
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 11);
    ASSERT_TRUE(WaitState(segment_impl,
                          fixture.vec,
                          VectorFieldIndexing::GrowingIndexState::kDisabled,
                          /*timeout_ms=*/30000));
    EXPECT_EQ(build_calls.load(), 1) << "Phase 1 must have succeeded";
    EXPECT_EQ(catchup_calls.load(), 1);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), -1);
    EXPECT_FALSE(segment_impl->get_indexing_record()
                     .get_vec_field_indexing(fixture.vec)
                     .has_raw_data());

    // kDisabled has no back edge: later inserts neither re-build nor publish.
    for (int i = 0; i < 2; i++) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 21 + i);
    }
    EXPECT_EQ(segment->get_row_count(), per_batch * 3);
    EXPECT_EQ(build_calls.load(), 1);
    EXPECT_EQ(catchup_calls.load(), 1);
    EXPECT_EQ(segment_impl->get_indexing_record()
                  .get_vec_field_indexing(fixture.vec)
                  .get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kDisabled);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));

    // Content probe below the build threshold: that row *was* inside the
    // torn-down index, so finding it exactly proves the raw chunks it was
    // built from are still there and the brute-force scan covers them.
    constexpr int64_t probe_row = 4242;
    static_assert(probe_row < kAsyncBuildThreshold,
                  "probe must be a row Phase 1 had already absorbed");
    auto probe_vectors = first_batch.get_col<float>(fixture.vec);
    ASSERT_EQ(probe_vectors.size(), per_batch * kAsyncDim);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(probe_sr->seg_offsets_[0], probe_row);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);
}

// A CatchUp that cannot publish within its total deadline must discard the
// unpublished index and permanently use the complete raw-data path. A zero
// deadline is a white-box test value (production config rejects non-positive
// values) that makes the terminal path deterministic.
TEST(GrowingIndexAsyncBuildTest, CatchupDeadlineFallsBackToRawSearch) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy catchup_policy(
        config, /*finalize_budget_ms=*/0, /*catchup_deadline_ms=*/0);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);

    constexpr int64_t trigger_batch = 25000;
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    const auto build_failures_before =
        milvus::monitor::internal_core_growing_index_build_failures.Value();
    const auto deadline_failures_before =
        milvus::monitor::internal_core_growing_index_deadline_failures.Value();

    auto trigger_data =
        InsertAsyncBatch(segment.get(), fixture.schema, trigger_batch, 5);
    ASSERT_TRUE(WaitState(segment_impl,
                          fixture.vec,
                          VectorFieldIndexing::GrowingIndexState::kDisabled,
                          /*timeout_ms=*/120000));
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), -1);
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_growing_index_build_failures.Value(),
        build_failures_before)
        << "a configured catch-up deadline is not a build defect";
    EXPECT_DOUBLE_EQ(
        milvus::monitor::internal_core_growing_index_deadline_failures.Value(),
        deadline_failures_before + 1)
        << "deadline fallback must remain independently observable";

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int64_t probe_row = 137;
    auto probe_vectors = trigger_data.get_col<float>(fixture.vec);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_FALSE(probe_sr->seg_offsets_.empty());
    EXPECT_EQ(probe_sr->seg_offsets_[0], probe_row);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);
}

// A catch-up round must be bounded by one staging slice so the outer loop can
// re-check the absolute deadline between slices. Parking Phase 1 lets the raw
// watermark grow to a deterministic multi-slice backlog before catch-up
// starts; finalize_budget=0 keeps the task in the unlocked catch-up loop until
// that backlog is fully absorbed.
TEST(GrowingIndexAsyncBuildTest, CatchupRechecksPolicyBetweenStagingSlices) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy catchup_policy(
        config, /*finalize_budget_ms=*/0, /*catchup_deadline_ms=*/30000);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> build_parked{false};
    std::atomic<bool> release_build{false};
    std::atomic<int> catchup_rounds{0};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            build_parked.store(true);
            while (!release_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        } else if (phase ==
                   VectorFieldIndexing::GrowingBuildPhase::kAfterCatchupRound) {
            catchup_rounds.fetch_add(1);
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    constexpr int64_t per_batch = 10000;
    // kAsyncDim=16 makes one dense staging slice 131072 rows. Keep the
    // post-threshold backlog above that boundary so at least two unlocked
    // catch-up rounds are required.
    constexpr int64_t n_batch = 20;
    for (int64_t i = 0; i < n_batch; ++i) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 200 + i);
        if (i == 2) {
            ASSERT_TRUE(WaitFlag(build_parked, /*timeout_ms=*/60000));
        }
    }
    release_build.store(true);

    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/120000));
    EXPECT_GE(catchup_rounds.load(), 2)
        << "a multi-slice backlog must return to the policy loop between "
           "staging slices";
}

TEST(GrowingIndexAsyncBuildTest, SparseVectorBuildsAsynchronously) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_SPARSE_U32_F32,
                              knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                              knowhere::metric::IP,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group = MakeAsyncPlaceholders(
        DataType::VECTOR_SPARSE_U32_F32, plan.get(), num_queries);

    constexpr int64_t per_batch = 10000;
    constexpr int64_t n_batch = 4;
    // Planted in the last batch. The build threshold (kAsyncBuildThreshold ==
    // 22698) is crossed by the third batch (index 2), so this last-batch
    // probe only *probabilistically* lands in the catch-up range: it
    // exercises CopySparseRows with from > 0 only if the background finalize
    // hasn't already published by the time this batch is inserted. Values of
    // 100 on three dims make the row's IP self-similarity (3e4) unreachable
    // for any generated row, whose values are all in [0, 1) -- the top-1 hit
    // is deterministic.
    constexpr int64_t probe_row = 4237;
    constexpr int64_t probe_offset = (n_batch - 1) * per_batch + probe_row;
    knowhere::sparse::SparseRow<milvus::SparseValueType> probe(3);
    probe.set_at(0, 3, 100.0f);
    probe.set_at(1, 17, 100.0f);
    probe.set_at(2, 42, 100.0f);
    auto plant_probe = [&](GeneratedData& dataset) {
        for (auto& field_data : *dataset.raw_->mutable_fields_data()) {
            if (field_data.field_id() != fixture.vec.get()) {
                continue;
            }
            field_data.mutable_vectors()
                ->mutable_sparse_float_vector()
                ->set_contents(
                    probe_row,
                    std::string(static_cast<const char*>(probe.data()),
                                probe.data_byte_size()));
        }
    };

    // Second probe, planted in the triggering batch (index 2) at a seg_offset
    // inside the *structurally guaranteed* catch-up window
    // [kAsyncBuildThreshold, threshold-batch end): the triggering batch never
    // goes through AddBatch*, so this row can only reach the index via
    // AddRange -> CopySparseRows. Distinct dims/values from `probe` so the
    // two planted rows don't collide with each other's top-1 match (zero
    // overlap in sparse ids means zero cross IP contribution).
    constexpr int64_t kThresholdBatchIdx = kAsyncBuildThreshold / per_batch;
    constexpr int64_t threshold_probe_offset = 25000;
    static_assert(
        threshold_probe_offset >= kAsyncBuildThreshold &&
            threshold_probe_offset < (kThresholdBatchIdx + 1) * per_batch,
        "threshold probe offset must land inside the structurally "
        "guaranteed catch-up window");
    static_assert(kThresholdBatchIdx < n_batch - 1,
                  "triggering batch must precede the last batch");
    constexpr int64_t threshold_probe_row =
        threshold_probe_offset - kThresholdBatchIdx * per_batch;
    knowhere::sparse::SparseRow<milvus::SparseValueType> threshold_probe(3);
    threshold_probe.set_at(0, 5, 200.0f);
    threshold_probe.set_at(1, 29, 200.0f);
    threshold_probe.set_at(2, 55, 200.0f);
    auto plant_threshold_probe = [&](GeneratedData& dataset) {
        for (auto& field_data : *dataset.raw_->mutable_fields_data()) {
            if (field_data.field_id() != fixture.vec.get()) {
                continue;
            }
            field_data.mutable_vectors()
                ->mutable_sparse_float_vector()
                ->set_contents(threshold_probe_row,
                               std::string(static_cast<const char*>(
                                               threshold_probe.data()),
                                           threshold_probe.data_byte_size()));
        }
    };

    for (int64_t i = 0; i < n_batch; i++) {
        std::function<void(GeneratedData&)> patch;
        if (i == n_batch - 1) {
            patch = plant_probe;
        } else if (i == kThresholdBatchIdx) {
            patch = plant_threshold_probe;
        }
        InsertAsyncBatch(
            segment.get(), fixture.schema, per_batch, 11 + i, patch);
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries);
        EXPECT_EQ(sr->distances_.size(), num_queries * top_k);
    }

    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), n_batch * per_batch);
    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);

    // Content check: the planted row must come back as the top-1 hit at its
    // own offset. A misaligned catch-up slice would move it elsewhere.
    auto probe_ph = MakeSingleSparsePlaceholder(plan.get(), probe);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->total_nq_, 1);
    ASSERT_GE(probe_sr->seg_offsets_.size(), 1);
    EXPECT_EQ(probe_sr->seg_offsets_[0], probe_offset);

    // Same content check for the structurally-guaranteed threshold-batch
    // probe.
    auto threshold_probe_ph =
        MakeSingleSparsePlaceholder(plan.get(), threshold_probe);
    auto threshold_probe_sr =
        segment->Search(plan.get(), threshold_probe_ph.get(), 1000000);
    ASSERT_EQ(threshold_probe_sr->total_nq_, 1);
    ASSERT_GE(threshold_probe_sr->seg_offsets_.size(), 1);
    EXPECT_EQ(threshold_probe_sr->seg_offsets_[0], threshold_probe_offset);

    // Post-sync batch on the kSynced Add path.
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 77);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              (n_batch + 1) * per_batch);
    sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);
}

TEST(GrowingIndexCatchupCostTest, AccountsForLogicalAndPhysicalWork) {
    milvus::index::GrowingIndexCatchupCost cost;
    cost.Observe(1000, 0, 1);
    EXPECT_GT(cost.EstimateMs(1, 1), 20);
    cost.Observe(1000, 2, 10);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(10, 10), 50);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(1000, 0), 5.5);
    EXPECT_DOUBLE_EQ(cost.EstimateMs(0, 0), 0);
}

TEST(GrowingIndexAsyncBuildTest, NullOnlySampleCannotBudgetVectorAdd) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async(config, true);
    ApplyAsyncBuildConfig(config);
    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    std::atomic<bool> at_finalize{false}, release{false};
    std::atomic<int> unlocked_rounds{0};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kAfterCatchupRound) {
            ++unlocked_rounds;
        }
        if (phase == Phase::kBeforeFinalize && !at_finalize.exchange(true)) {
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    });
    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              true);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    ScopedFlagOnExit unblock(release);
    auto set_valid_prefix = [&](GeneratedData& batch, int64_t count) {
        for (auto& field : *batch.raw_->mutable_fields_data()) {
            if (field.field_id() == fixture.vec.get()) {
                auto* valid = MutableFieldDataRowValidData(&field);
                std::fill_n(valid->begin(), count, true);
                std::fill(valid->begin() + count, valid->end(), false);
                field.mutable_vectors()
                    ->mutable_float_vector()
                    ->mutable_data()
                    ->Resize(count * kAsyncDim, 0.0f);
                return;
            }
        }
    };
    // The first slice after the build prefix contains only the trailing null.
    InsertAsyncBatch(segment.get(),
                     fixture.schema,
                     kAsyncBuildThreshold + 1,
                     17,
                     [&](GeneratedData& batch) {
                         set_valid_prefix(batch, kAsyncBuildThreshold);
                     });
    ASSERT_TRUE(WaitFlag(at_finalize, 60000));
    InsertAsyncBatch(
        segment.get(), fixture.schema, 1, 19, [&](GeneratedData& batch) {
            set_valid_prefix(batch, 1);
        });
    release.store(true);
    ASSERT_TRUE(WaitSynced(impl, fixture.vec, 60000));
    EXPECT_EQ(unlocked_rounds.load(), 2);
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), kAsyncBuildThreshold + 1);
}

TEST(GrowingIndexAsyncBuildTest, NullOnlyTailUsesUnlockedLogicalSlices) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async(config, true);
    ApplyAsyncBuildConfig(config);
    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    std::atomic<bool> at_finalize{false}, release{false};
    std::atomic<int> tail_rounds{0};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kBeforeFinalize && !at_finalize.exchange(true)) {
            while (!release.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        } else if (phase == Phase::kAfterCatchupRound && release.load()) {
            ++tail_rounds;
        }
    });
    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              true);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit unblock(release);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    constexpr int64_t initial = 50000;
    InsertAsyncBatch(segment.get(), fixture.schema, initial, 17);
    ASSERT_TRUE(WaitFlag(at_finalize, 60000));

    // More logical rows than two 8 MiB dense slices, zero physical rows, so
    // catch-up must drain two unlocked logical slices before finalizing the
    // 1-row remainder within budget.
    constexpr int64_t tail = 2 * ((8 << 20) / (kAsyncDim * sizeof(float))) + 1;
    InsertAsyncBatch(
        segment.get(), fixture.schema, tail, 19, [&](GeneratedData& batch) {
            MakeDenseBatchAllNull(batch, fixture.vec);
        });
    release.store(true);
    ASSERT_TRUE(WaitSynced(impl, fixture.vec, 60000));
    EXPECT_GE(tail_rounds.load(), 2);
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), initial / 2);
    auto pin = impl->get_indexing_record()
                   .get_vec_field_indexing(fixture.vec)
                   .get_segment_indexing();
    auto* index = dynamic_cast<milvus::index::VectorIndex*>(pin.get());
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->GetLogicalCount(), initial + tail);
}

TEST(GrowingIndexAsyncBuildTest, NullOnlyFinalizeDeferralHonorsDeadline) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    constexpr int64_t deadline_ms = 1000;
    ScopedAsyncGrowingCatchupPolicy policy(
        config, /*finalize_budget_ms=*/20, deadline_ms);
    ApplyAsyncBuildConfig(config);

    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    using State = VectorFieldIndexing::GrowingIndexState;
    std::atomic<int> finalize_attempts{0};
    std::atomic<bool> release_finalize{false};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kBeforeFinalize &&
            finalize_attempts.fetch_add(1) == 0) {
            while (!release_finalize.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_finalize);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);

    // Leave a payload gap so catch-up establishes a rate before finalize, then
    // append an over-slice null-only tail so fits_budget forces deferral.
    InsertAsyncBatch(segment.get(), fixture.schema, 50000, 17);
    ASSERT_TRUE(WaitAtLeast(finalize_attempts, 1, 10000));
    constexpr int64_t over_slice_tail =
        (8 << 20) / (kAsyncDim * sizeof(float)) + 1;
    InsertAsyncBatch(segment.get(),
                     fixture.schema,
                     over_slice_tail,
                     19,
                     [&](GeneratedData& batch) {
                         MakeDenseBatchAllNull(batch, fixture.vec);
                     });
    // The catch-up clock started before the first finalize attempt. The
    // deferral must honor it once the deadline has elapsed.
    std::this_thread::sleep_for(std::chrono::milliseconds(deadline_ms));
    release_finalize.store(true);

    EXPECT_TRUE(WaitState(impl, fixture.vec, State::kDisabled, 2000));
    EXPECT_EQ(finalize_attempts.load(), 1);
    EXPECT_FALSE(impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_GT(impl->get_insert_record().get_data_base(fixture.vec)->num_chunk(),
              0);
}

TEST(GrowingIndexAsyncBuildTest,
     SampledInBudgetNullTailFinalizesWithoutDeferral) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy policy(
        config, /*finalize_budget_ms=*/10000, /*catchup_deadline_ms=*/30000);
    ApplyAsyncBuildConfig(config);

    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    std::atomic<int> finalize_attempts{0};
    std::atomic<bool> release_finalize{false};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kBeforeFinalize &&
            finalize_attempts.fetch_add(1) == 0) {
            while (!release_finalize.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_finalize);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);

    InsertAsyncBatch(segment.get(), fixture.schema, 50000, 17);
    ASSERT_TRUE(WaitAtLeast(finalize_attempts, 1, 10000));
    InsertAsyncBatch(
        segment.get(), fixture.schema, 1, 19, [&](GeneratedData& batch) {
            MakeDenseBatchAllNull(batch, fixture.vec);
        });
    release_finalize.store(true);

    ASSERT_TRUE(WaitSynced(impl, fixture.vec, 10000));
    EXPECT_EQ(finalize_attempts.load(), 1);
    auto pin = impl->get_indexing_record()
                   .get_vec_field_indexing(fixture.vec)
                   .get_segment_indexing();
    auto* index = dynamic_cast<milvus::index::VectorIndex*>(pin.get());
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->GetLogicalCount(), 50001);
}

TEST(GrowingIndexAsyncBuildTest, NullableLoadWaitsForBuildablePrefix) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    using State = VectorFieldIndexing::GrowingIndexState;
    const auto& indexing =
        impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    bool second_batch_reached_index = false;
    constexpr int64_t first_rows = 16000;
    constexpr int64_t second_rows = 10000;
    constexpr int64_t total_rows = first_rows + second_rows;
    static_assert(first_rows < kAsyncBuildThreshold &&
                  total_rows > kAsyncBuildThreshold);
    auto first = std::make_shared<NullableFloatLoadBatch>(first_rows, 0);
    auto second =
        std::make_shared<NullableFloatLoadBatch>(second_rows, first_rows, [&] {
            second_batch_reached_index = true;
            auto state = indexing.get_growing_index_state();
            EXPECT_EQ(state, State::kNotBuilt);
            if (state == State::kBuilding) {
                // Hold the second batch back so a prematurely scheduled
                // worker reaches finalize against the first batch's watermark.
                WaitState(impl, fixture.vec, State::kDisabled, 2000);
            }
        });

    impl->load_field_data_common(fixture.vec,
                                 segment->PreInsert(total_rows),
                                 {first, second},
                                 fixture.pk,
                                 total_rows);

    EXPECT_TRUE(second_batch_reached_index);
    ASSERT_TRUE(WaitSynced(impl, fixture.vec, 5000));
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), total_rows);
    auto pin = indexing.get_segment_indexing();
    auto* index = dynamic_cast<const milvus::index::VectorIndex*>(pin.get());
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->GetLogicalCount(), total_rows);
}

TEST(GrowingIndexAsyncBuildTest, NullableVectorBuildsAsynchronously) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    // The raw-side counters asserted below only keep advancing while the raw
    // ConcurrentVector still owns the vector data. The moment the background
    // build publishes (sync_with_index_ true and the interim index reporting
    // HasRawData), SegmentGrowingImpl::Insert stops calling set_data_raw for
    // this field, so offset_mapping_ -- and with it get_valid_count() --
    // freezes at whatever had been inserted by then. Under a free-running
    // build that hand-off lands at an arbitrary point inside the insert loop
    // below, which used to drop exactly one or two batches' worth of valid
    // rows from get_valid_count() at random (the only assertion that ever
    // failed; every index-side counter stayed correct). Parking the build
    // before Phase 1 until the loop is done pins the hand-off after the last
    // batch, and additionally guarantees batches 4 and 5 go through the
    // catch-up path rather than racing it.
    std::atomic<bool> build_parked{false};
    std::atomic<bool> release_build{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase != VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            return;
        }
        build_parked.store(true);
        while (!release_build.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    // DataGen marks 50% of rows null, so a 100k max row count (build_threshold
    // 10000 valid rows) puts the trigger on the third 8k batch and leaves two
    // more batches for the catch-up phase.
    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true,
                              /*max_index_row_count=*/100000);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    // Declared after `segment` so it runs BEFORE the segment destructor on
    // every exit path, including an ASSERT_* early return: that destructor
    // joins the build task, which is parked in the hook above.
    ScopedFlagOnExit release_on_exit(release_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    constexpr int64_t per_batch = 8000;
    constexpr int64_t n_batch = 5;
    for (int64_t i = 0; i < n_batch; i++) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 31 + i);
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries);
    }
    // The state machine has no back edge out of kBuilding except through the
    // parked task, so no batch of the loop above could have been inserted
    // after the publish.
    EXPECT_EQ(segment_impl->get_indexing_record()
                  .get_vec_field_indexing(fixture.vec)
                  .get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kBuilding);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    ASSERT_TRUE(WaitFlag(build_parked, /*timeout_ms=*/60000));
    release_build.store(true);

    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    auto* raw = segment_impl->get_insert_record().get_data_base(fixture.vec);
    ASSERT_TRUE(raw->is_mapping_storage());
    std::array<bool, 7> validity_window{};
    raw->bulk_is_valid_range(/*start=*/7997,
                             /*count=*/validity_window.size(),
                             validity_window.data());
    EXPECT_EQ(
        validity_window,
        (std::array<bool, 7>{true, true, true, false, false, false, false}));
    // DataGen marks exactly every other row null ((i % 100) >= 50).
    constexpr int64_t valid_per_batch = per_batch / 2;
    // Physical rows: only the valid ones reach the index, and every valid row
    // inserted so far was absorbed by the first build plus the catch-up.
    EXPECT_EQ(raw->get_valid_count(), n_batch * valid_per_batch);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              n_batch * valid_per_batch);
    // Logical rows: the per-slice IdMapData plus the null-tail registration
    // covered every inserted logical row, nulls included.
    const auto& indexing =
        segment_impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    auto pinned = indexing.get_segment_indexing();
    auto* vec_index = dynamic_cast<index::VectorIndex*>(pinned.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_EQ(vec_index->GetLogicalCount(), n_batch * per_batch);

    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);

    // Post-sync batch takes the kSynced Add branch. The index now owns the raw
    // data, so ConcurrentVector stops tracking new rows (see
    // GrowingIndexRawOwnershipTest) -- only the index's counters advance, and
    // they must line up exactly with what the finalize published.
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 88);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              (n_batch + 1) * valid_per_batch);
    EXPECT_EQ(vec_index->GetLogicalCount(), (n_batch + 1) * per_batch);
    // The ownership hand-off, pinned explicitly: this batch never reached the
    // raw vector (Insert skipped set_data_raw because the index reports
    // HasRawData), so the raw counters stay where the publish left them. This
    // is exactly the mechanism that made the assertion above flaky while the
    // hand-off point was unpinned.
    EXPECT_EQ(raw->get_valid_count(), n_batch * valid_per_batch);
}

// Regression for the kSynced AddBatchDense nullable arm: it derives add_count
// from index_->GetLogicalCount() vs. the incoming batch's
// [reserved_offset, reserved_offset + size) range. A misaligned watermark
// there makes that arithmetic negative (wrapping add_count to a huge value)
// or skips rows silently. NullableVectorBuildsAsynchronously above already
// checks the resulting counters; this test additionally plants a known
// vector at a specific logical row of a batch inserted *after* WaitSynced
// and confirms it comes back as an exact top-1 hit, and that no null row --
// pre- or post-sync -- ever appears in a search result.
TEST(GrowingIndexAsyncBuildTest, NullableCatchupKeepsValidDataConsistent) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    // Same threshold/batch geometry as NullableVectorBuildsAsynchronously:
    // DataGen's default 50% null rate makes build_threshold 10000 valid rows,
    // which the third 8k batch crosses, leaving two more batches to exercise
    // catch-up.
    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true,
                              /*max_index_row_count=*/100000);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    // Tracks [start, start + size) of every batch inserted so far, so a
    // seg_offset returned by any search can be traced back to the local row
    // index whose nullability DataGen decided ((local % 100) >= 50 is
    // valid, DataGen's default null_percent).
    struct BatchSpan {
        int64_t start;
        int64_t size;
    };
    std::vector<BatchSpan> batches;
    auto record_batch = [&](int64_t size) {
        int64_t start =
            batches.empty() ? 0 : batches.back().start + batches.back().size;
        batches.push_back({start, size});
        return start;
    };
    auto is_valid_offset = [&](int64_t global_offset) {
        for (const auto& b : batches) {
            if (global_offset >= b.start && global_offset < b.start + b.size) {
                return ((global_offset - b.start) % 100) >= 50;
            }
        }
        ADD_FAILURE() << "seg_offset " << global_offset
                      << " is outside every known batch";
        return false;
    };
    // Null rows must never surface in search results: every returned offset
    // must land on a row DataGen marked valid.
    auto assert_no_null_hits = [&](const auto& sr) {
        for (auto off : sr->seg_offsets_) {
            if (off < 0) {
                continue;
            }
            EXPECT_TRUE(is_valid_offset(off))
                << "search returned a seg_offset landing on a null row: "
                << off;
        }
    };

    constexpr int64_t per_batch = 8000;
    constexpr int64_t n_batch = 5;
    for (int64_t i = 0; i < n_batch; i++) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 31 + i);
        record_batch(per_batch);
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries);
        assert_no_null_hits(sr);
    }

    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));

    // Search correctness right after sync: null rows still never surface.
    auto synced_sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(synced_sr->seg_offsets_.size(), num_queries * top_k);
    assert_no_null_hits(synced_sr);

    int64_t pre_post_sync_indexed = IndexedRowCount(segment_impl, fixture.vec);

    // Post-sync batch on the kSynced AddBatchDense nullable arm. Local row 50
    // is the first valid row of its 100-block (local rows 0-49 are null
    // under DataGen's default pattern), so it lands at compact physical
    // offset 0 within this batch -- easy to plant a known vector at without
    // disturbing any other row, and immediately preceded by 50 null rows, so
    // finding it exercises "a null row doesn't break the valid rows around
    // it" directly.
    constexpr int64_t post_sync_batch_size = 100;
    constexpr int64_t probe_local_row = 50;
    constexpr int64_t probe_physical_offset = 0;  // no valid rows before it
    std::vector<float> probe_vector(kAsyncDim);
    for (int64_t d = 0; d < kAsyncDim; d++) {
        probe_vector[d] = 100.0f + static_cast<float>(d);
    }
    auto plant_probe = [&](GeneratedData& dataset) {
        for (auto& field_data : *dataset.raw_->mutable_fields_data()) {
            if (field_data.field_id() != fixture.vec.get()) {
                continue;
            }
            auto* floats = field_data.mutable_vectors()
                               ->mutable_float_vector()
                               ->mutable_data();
            for (int64_t d = 0; d < kAsyncDim; d++) {
                floats->Set(probe_physical_offset * kAsyncDim + d,
                            probe_vector[d]);
            }
        }
    };
    int64_t post_sync_start = record_batch(post_sync_batch_size);
    InsertAsyncBatch(
        segment.get(), fixture.schema, post_sync_batch_size, 999, plant_probe);

    // Accounting: the kSynced arm must add exactly this batch's 50 valid
    // rows to the index -- not fewer (skipped rows) and not a negative delta
    // (would wrap add_count to a huge value and either crash inside
    // AddWithDataset or silently corrupt the index).
    constexpr int64_t valid_in_post_sync_batch = post_sync_batch_size / 2;
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              pre_post_sync_indexed + valid_in_post_sync_batch);

    const auto& indexing =
        segment_impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    auto pinned = indexing.get_segment_indexing();
    auto* vec_index = dynamic_cast<index::VectorIndex*>(pinned.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_EQ(vec_index->GetLogicalCount(),
              post_sync_start + post_sync_batch_size);

    // The key content probe: the planted row is found at its exact logical
    // offset with distance 0. A misaligned catch-up/accounting watermark
    // would either miss it, put it at the wrong offset, or (if add_count
    // went negative) crash before reaching this point.
    int64_t probe_offset = post_sync_start + probe_local_row;
    auto probe_ph = MakeSingleDensePlaceholder(plan.get(), probe_vector.data());
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->total_nq_, 1);
    ASSERT_EQ(probe_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(probe_sr->seg_offsets_[0], probe_offset);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);

    // Broad search once more: the post-sync batch's own null rows (its local
    // rows 0-49, immediately preceding the probe row planted above) must not
    // leak into results either.
    auto final_sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(final_sr->seg_offsets_.size(), num_queries * top_k);
    assert_no_null_hits(final_sr);
}

// Regression for spec §4.2: a batch that lands between the last watermark read
// and the finalize lock must still be absorbed before sync_with_index_ flips.
// Otherwise the next kSynced batch computes a negative source offset.
TEST(GrowingIndexAsyncBuildTest, InsertRacingFinalizeIsAbsorbed) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> finalize_reached{false};
    std::atomic<bool> release_finalize{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase != VectorFieldIndexing::GrowingBuildPhase::kBeforeFinalize) {
            return;
        }
        if (finalize_reached.exchange(true)) {
            return;
        }
        // Park just before the finalize lock is taken, so the racing insert
        // below can complete and advance pending_upto_.
        while (!release_finalize.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    // Declared after `segment` so it runs BEFORE the segment destructor on
    // every exit path: that destructor joins the build task, which parks in
    // the hook above until release_finalize is set. Without this, any early
    // return (a failing ASSERT_*) would deadlock the test binary.
    ScopedFlagOnExit release_on_exit(release_finalize);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    constexpr int64_t per_batch = 25000;
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 5);
    for (int waited = 0; waited < 60000 && !finalize_reached.load();
         waited += 10) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(finalize_reached.load());
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));

    // This insert only bumps the watermark (state is still kBuilding).
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 6);
    release_finalize.store(true);

    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), 2 * per_batch);
    // Would read out of bounds if the racing batch had been skipped.
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 7);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), 3 * per_batch);
}

TEST(GrowingIndexAsyncBuildTest, RetrieveAcrossBackgroundRawReclamation) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    using Phase = VectorFieldIndexing::GrowingBuildPhase;
    std::atomic<bool> finalize_reached{false};
    std::atomic<bool> release_finalize{false};
    ScopedBuildHook hook([&](Phase phase) {
        if (phase == Phase::kBeforeFinalize) {
            finalize_reached.store(true);
            while (!release_finalize.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
    });
    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_finalize);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    auto batch = InsertAsyncBatch(segment.get(), fixture.schema, 25000, 101);
    ASSERT_TRUE(WaitFlag(finalize_reached, 10000));

    auto* column = impl->get_insert_record().get_data_base(fixture.vec);
    ASSERT_GT(column->num_chunk(), 0);
    bool reclaimed = false;
    SegmentGrowingImpl::SetBeforeRawChunkCheckHookForTest([&] {
        release_finalize.store(true);
        for (int elapsed = 0; elapsed < 5000 && column->num_chunk() != 0;
             elapsed += 5) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        reclaimed = column->num_chunk() == 0;
    });
    auto clear_hook = folly::makeGuard(
        [] { SegmentGrowingImpl::SetBeforeRawChunkCheckHookForTest({}); });

    const int64_t offset = 0;
    std::unique_ptr<DataArray> result;
    ASSERT_NO_THROW(result =
                        impl->bulk_subscript(nullptr, fixture.vec, &offset, 1));
    ASSERT_TRUE(reclaimed);
    ASSERT_TRUE(impl->CanReadRawVectorFromIndex(fixture.vec));
    const auto& actual = result->vectors().float_vector().data();
    const auto expected = batch.get_col<float>(fixture.vec);
    ASSERT_EQ(actual.size(), kAsyncDim);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(), expected.begin()));
}

// Spec §4.6: destroying the segment while a build is in flight must not leak,
// use freed memory, or hang.
TEST(GrowingIndexAsyncBuildTest, DestroySegmentDuringBuildIsSafe) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> build_started{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            build_started.store(true);
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    {
        auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
        InsertAsyncBatch(segment.get(), fixture.schema, 25000, 13);
        for (int waited = 0; waited < 30000 && !build_started.load();
             waited += 5) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        EXPECT_TRUE(build_started.load());
        // Destructor joins the running task; the raw ConcurrentVector outlives
        // it because IndexingRecord is destroyed before InsertRecord.
    }
    SUCCEED();
}

// Spec §7 G2 step 1. While the first build is in flight the read path must
// stay on brute force, which is only correct as long as the raw chunks are
// still there. Both windows of the kBuilding state are pinned with the phase
// hook -- before Phase 1 starts, and after Phase 1 finished but before the
// catch-up published -- and in both the chunks must be intact (review item
// Min#8) and an exact-vector probe must find its row, which is only possible
// by scanning those chunks.
TEST(GrowingIndexAsyncBuildTest, SearchDuringBuildUsesBruteForce) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> at_before_build{false};
    std::atomic<bool> release_before_build{false};
    std::atomic<bool> at_after_build{false};
    std::atomic<bool> release_after_build{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            at_before_build.store(true);
            while (!release_before_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        } else if (phase ==
                   VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            at_after_build.store(true);
            while (!release_after_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    // Declared after `segment` so both flags are set before the segment
    // destructor joins the parked build task (see
    // InsertRacingFinalizeIsAbsorbed).
    ScopedFlagOnExit release_before_on_exit(release_before_build);
    ScopedFlagOnExit release_after_on_exit(release_after_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    // One batch crosses the build threshold on its own, so the whole segment
    // is exactly this batch and every seg_offset is a local row index.
    constexpr int64_t per_batch = 25000;
    // probe_row must be in [kAsyncBuildThreshold, 25000) to lie in the
    // catch-up window: at kAfterBuild, rows < kAsyncBuildThreshold are already
    // indexed by Phase 1, so a probe there would not discriminate brute-force
    // from index serving. At 23500, the row is absent from the index until
    // catch-up completes, so a hit at the kAfterBuild window proves chunk
    // scanning via brute-force.
    constexpr int64_t probe_row = 23500;
    auto batch = InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 5);
    auto probe_vectors = batch.get_col<float>(fixture.vec);
    ASSERT_EQ(probe_vectors.size(), per_batch * kAsyncDim);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);

    auto* field_data =
        segment_impl->get_insert_record().get_data<milvus::FloatVector>(
            fixture.vec);
    const auto& indexing =
        segment_impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    auto expect_searchable = [&](const char* when) {
        auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
        EXPECT_EQ(sr->total_nq_, num_queries) << when;
        EXPECT_EQ(sr->distances_.size(), num_queries * top_k) << when;
        EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k) << when;
        auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
        ASSERT_EQ(probe_sr->seg_offsets_.size(), top_k) << when;
        EXPECT_EQ(probe_sr->seg_offsets_[0], probe_row) << when;
        EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5) << when;
    };

    // Window 1: the background task is parked before Phase 1. Nothing has been
    // built, so brute force is the only way this probe can be answered.
    ASSERT_TRUE(WaitFlag(at_before_build, /*timeout_ms=*/60000));
    EXPECT_EQ(indexing.get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kBuilding);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_GT(field_data->num_chunk(), 0);
    expect_searchable("parked before the first build");

    // Window 2: Phase 1 is done but nothing is published. The read path still
    // reads sync_with_index_ == false, so the chunks must NOT have been
    // reclaimed by the half-built index.
    release_before_build.store(true);
    ASSERT_TRUE(WaitFlag(at_after_build, /*timeout_ms=*/60000));
    EXPECT_EQ(indexing.get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kBuilding);
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_GT(field_data->num_chunk(), 0);
    expect_searchable("parked after the first build, before the publish");

    // After the publish the same probes must still hold, now served by the
    // index.
    release_after_build.store(true);
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), per_batch);
    // The final insert returned while the worker was parked. It must
    // reclaim the raw generation without another insert or load.
    for (int waited = 0; field_data->num_chunk() && waited < 5000;
         waited += 5) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_EQ(field_data->num_chunk(), 0);
    expect_searchable("after the publish");
}

// Spec §7 G2 step 2. Complements InsertRacingFinalizeIsAbsorbed, which parks
// at kBeforeFinalize (the last, locked window): here the task is parked at
// kAfterBuild, i.e. Phase 1 is complete and the catch-up has not started, so
// every batch inserted while parked is *structurally* guaranteed to reach the
// index through AddRange -> CopyDenseRows rather than AddBatchDense. Each of
// those batches is then probed by content, not just counted -- a misaligned
// catch-up slice would put another row's data at the probed offset.
TEST(GrowingIndexAsyncBuildTest, InsertDuringCatchupLosesNoRows) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> at_after_build{false};
    std::atomic<bool> release_after_build{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase != VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            return;
        }
        at_after_build.store(true);
        while (!release_after_build.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_after_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int top_k = 5;

    constexpr int64_t trigger_batch = 25000;
    InsertAsyncBatch(segment.get(), fixture.schema, trigger_batch, 5);
    ASSERT_TRUE(WaitFlag(at_after_build, /*timeout_ms=*/60000));
    EXPECT_FALSE(
        segment_impl->get_indexing_record().SyncDataWithIndex(fixture.vec));

    // DataGen seeds row n of a batch with (seed + n), so seeds spaced further
    // apart than the batch size keep every inserted vector unique -- which is
    // what makes the exact-match probes below unambiguous.
    constexpr int64_t catchup_batch = 5000;
    constexpr int64_t n_catchup = 3;
    constexpr int64_t probe_row = 1234;
    auto* field_data =
        segment_impl->get_insert_record().get_data<milvus::FloatVector>(
            fixture.vec);
    std::vector<std::unique_ptr<GeneratedData>> during_build;
    for (int64_t i = 0; i < n_catchup; i++) {
        during_build.push_back(std::make_unique<GeneratedData>(
            InsertAsyncBatch(segment.get(),
                             fixture.schema,
                             catchup_batch,
                             100000 + i * 2 * catchup_batch)));
        // Still parked: these inserts only advanced pending_upto_.
        EXPECT_EQ(segment_impl->get_indexing_record()
                      .get_vec_field_indexing(fixture.vec)
                      .get_growing_index_state(),
                  VectorFieldIndexing::GrowingIndexState::kBuilding)
            << "catch-up batch " << i;
        // Each insert calls try_remove_chunks while state==kBuilding, so this
        // directly asserts chunks survive during kBuilding.
        EXPECT_GT(field_data->num_chunk(), 0) << "catch-up batch " << i;
    }

    release_after_build.store(true);
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/60000));
    // Not one row of the three batches was dropped by the catch-up.
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              trigger_batch + n_catchup * catchup_batch);

    for (int64_t i = 0; i < n_catchup; i++) {
        auto vectors = during_build[i]->get_col<float>(fixture.vec);
        ASSERT_EQ(vectors.size(), catchup_batch * kAsyncDim);
        int64_t expected_offset = trigger_batch + i * catchup_batch + probe_row;
        auto ph = MakeSingleDensePlaceholder(
            plan.get(), vectors.data() + probe_row * kAsyncDim);
        auto sr = segment->Search(plan.get(), ph.get(), 1000000);
        ASSERT_EQ(sr->seg_offsets_.size(), top_k) << "catch-up batch " << i;
        EXPECT_EQ(sr->seg_offsets_[0], expected_offset)
            << "catch-up batch " << i;
        EXPECT_NEAR(sr->distances_[0], 0.0f, 1e-5) << "catch-up batch " << i;
    }

    // A post-sync batch takes the kSynced arm, whose source offset is derived
    // from index_cur_: if the catch-up had lost or double-counted a row, this
    // batch would be read out of bounds or land at the wrong offset.
    auto post_sync =
        InsertAsyncBatch(segment.get(), fixture.schema, catchup_batch, 900000);
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec),
              trigger_batch + (n_catchup + 1) * catchup_batch);
    auto post_vectors = post_sync.get_col<float>(fixture.vec);
    ASSERT_EQ(post_vectors.size(), catchup_batch * kAsyncDim);
    int64_t post_offset = trigger_batch + n_catchup * catchup_batch + probe_row;
    auto post_ph = MakeSingleDensePlaceholder(
        plan.get(), post_vectors.data() + probe_row * kAsyncDim);
    auto post_sr = segment->Search(plan.get(), post_ph.get(), 1000000);
    ASSERT_EQ(post_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(post_sr->seg_offsets_[0], post_offset);
    EXPECT_NEAR(post_sr->distances_[0], 0.0f, 1e-5);
}

// Spec §7 G2 step 3 / §4.6, the kRunning half of the destructor handshake.
// DestroySegmentDuringBuildIsSafe only shows the destructor survives a running
// task; this one pins the two properties that make it correct: the destructor
// really blocks until the task lets go (it does not return while the task is
// parked), and the cancel flag it set is honored at the next phase boundary
// (Phase 1 is skipped entirely, so kAfterBuild never fires).
TEST(GrowingIndexAsyncBuildTest, DestroyDuringBuildJoinsCleanly) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> at_before_build{false};
    std::atomic<bool> release_build{false};
    std::atomic<bool> after_build_seen{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            at_before_build.store(true);
            while (!release_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        } else if (phase ==
                   VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            after_build_seen.store(true);
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_build);

    InsertAsyncBatch(segment.get(), fixture.schema, 25000, 13);
    ASSERT_TRUE(WaitFlag(at_before_build, /*timeout_ms=*/60000));

    std::atomic<bool> destroyed{false};
    // No ASSERT_* (i.e. no early return) between this thread's creation and
    // its join: an unjoined std::thread destructor calls std::terminate.
    std::thread destroyer([&] {
        segment.reset();
        destroyed.store(true);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    // The task won the TryAbandon race (it is kRunning), so the destructor
    // must be sitting in build_ctrl_->finished.wait() instead of returning
    // and freeing the object under the still-parked task.
    EXPECT_FALSE(destroyed.load());
    release_build.store(true);
    destroyer.join();
    EXPECT_TRUE(destroyed.load());
    // BuildAsync re-checks IsCancelled() right after the kBeforeBuild hook, so
    // no first build was ever run for a segment that was already going away.
    EXPECT_FALSE(after_build_seen.load());
}

TEST(GrowingIndexAsyncBuildTest,
     DestroyDuringMmapBuildKeepsRawBlocksUntilJoin) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedVectorFieldMmap vector_field_mmap(true);
    InterimIndexConfigForTest interim_config;
    interim_config.chunk_rows = 1024;
    interim_config.dense_vector_interim_index_type =
        knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR;
    ApplyInterimIndexConfigForTest(interim_config, config);

    constexpr int64_t total_rows = 25000;
    const ConcurrentVector<milvus::FloatVector>* mmap_vec_col = nullptr;
    float expected_first = 0.0f;
    float expected_last = 0.0f;
    std::atomic<bool> at_after_build{false};
    std::atomic<bool> release_build{false};
    std::atomic<bool> mmap_read_matched{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase != VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            return;
        }
        at_after_build.store(true);
        while (!release_build.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        // ~SegmentGrowingImpl()'s destructor body has already run and teardown
        // is blocked joining this worker; reading the mmap-backed vector chunks
        // here faults under ASan if mmap_descriptor_ was unregistered early.
        if (mmap_vec_col != nullptr) {
            auto chunks = mmap_vec_col->acquire_chunks();
            const auto* first_row = static_cast<const float*>(
                mmap_vec_col->get_physical_element(chunks, 0));
            const auto* last_row = static_cast<const float*>(
                mmap_vec_col->get_physical_element(chunks, total_rows - 1));
            if (first_row != nullptr && last_row != nullptr &&
                first_row[0] == expected_first &&
                last_row[kAsyncDim - 1] == expected_last) {
                mmap_read_matched.store(true);
            }
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_build);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);

    mmap_vec_col = dynamic_cast<const ConcurrentVector<milvus::FloatVector>*>(
        segment_impl->get_insert_record().get_data_base(fixture.vec));
    ASSERT_NE(mmap_vec_col, nullptr);
    ASSERT_TRUE(mmap_vec_col->is_mmap());

    std::weak_ptr<storage::MmapChunkDescriptor> weak_desc =
        segment_impl->get_mmap_descriptor();
    auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
    ASSERT_NE(mcm, nullptr);
    {
        auto pinned = weak_desc.lock();
        ASSERT_NE(pinned, nullptr);
        ASSERT_TRUE(mcm->HasRegister(pinned));
    }

    auto inserted =
        InsertAsyncBatch(segment.get(), fixture.schema, total_rows, 13);
    auto inserted_vecs = inserted.get_col<float>(fixture.vec);
    ASSERT_EQ(inserted_vecs.size(),
              static_cast<size_t>(total_rows * kAsyncDim));
    expected_first = inserted_vecs.front();
    expected_last = inserted_vecs.back();
    ASSERT_TRUE(WaitFlag(at_after_build, /*timeout_ms=*/60000));

    std::atomic<bool> destroy_started{false};
    std::atomic<bool> destroyed{false};
    std::thread destroyer([&] {
        destroy_started.store(true);
        segment.reset();
        destroyed.store(true);
    });
    EXPECT_TRUE(WaitFlag(destroy_started, /*timeout_ms=*/30000));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(destroyed.load());

    // Verify mmap_descriptor_ remains registered in MmapChunkManager while
    // teardown is blocked joining the in-flight worker. Drop the temporary
    // shared_ptr before releasing the worker so teardown owns the last ref.
    {
        auto during_join = weak_desc.lock();
        EXPECT_NE(during_join, nullptr);
        if (during_join != nullptr) {
            EXPECT_TRUE(mcm->HasRegister(during_join));
        }
    }

    release_build.store(true);
    destroyer.join();
    EXPECT_TRUE(destroyed.load());
    EXPECT_TRUE(mmap_read_matched.load());
    EXPECT_TRUE(weak_desc.expired());
}

// Spec §7 G2 step 3b / §4.6, the kQueued half of the destructor handshake
// (review item Min#6). A build task that is still waiting in the pool queue
// must be abandoned, not waited for: the destructor CASes kQueued->kAbandoned
// and returns, and when the pool later schedules that task it loses TryStart
// and returns after touching nothing but the shared control block.
TEST(GrowingIndexAsyncBuildTest, DestroyWhileQueuedReturnsImmediately) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    // Every started build parks here, so `parked` is the number of tasks the
    // pool has actually picked up. The hook cannot tell segments apart, but it
    // does not need to: tasks start in FIFO order, so after k segments with
    // only p < k parked, the queued ones are exactly the last k - p.
    std::atomic<int> parked{0};
    std::atomic<bool> release_builds{false};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase != VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
            return;
        }
        parked.fetch_add(1);
        while (!release_builds.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    std::vector<SegmentGrowingPtr> segments;
    // Declared after `segments` so the parked builds are released before any
    // segment destructor tries to join them.
    ScopedFlagOnExit release_on_exit(release_builds);

    // The pool holds max(1, round(CPU_NUM * growing_index_build_pool_ratio))
    // threads -- one in this binary, where CPU_NUM defaults to 1 -- but rather
    // than hard-coding that, add segments until one of them fails to start
    // within the settle window. That segment's task is the queued one, and by
    // construction it is the only queued one.
    const int kMaxSegments = std::max(8, milvus::CPU_NUM + 2);
    constexpr int64_t per_batch = 25000;
    int queued_index = -1;
    for (int i = 0; i < kMaxSegments; i++) {
        segments.push_back(CreateGrowingSegment(
            fixture.schema, fixture.meta, /*segment_id=*/i));
        InsertAsyncBatch(
            segments.back().get(), fixture.schema, per_batch, 21 + i);
        if (!WaitAtLeast(parked, i + 1, /*timeout_ms=*/3000)) {
            if (i == 0) {
                // The pool was idle when this task was submitted, so it must
                // have started. Anything else means the environment, not the
                // code under test, is broken -- and reset()ing a *running*
                // task's segment here would join a build parked forever.
                release_builds.store(true);
                FAIL() << "the first build task never started; the growing "
                          "build pool is not running";
            }
            queued_index = i;
            break;
        }
    }
    ASSERT_GE(queued_index, 0)
        << "the growing build pool never saturated with " << kMaxSegments
        << " parked builds; cannot produce a queued task";
    // Once the settle window expires, `parked` can no longer move on its own:
    // every pool thread is occupied by a build parked in the hook, so nothing
    // can pick the queued task up until release_builds is set. Bail out loudly
    // rather than reset() a segment whose task turned out to be running -- that
    // destructor would join a task parked forever.
    const int running = parked.load();
    if (running != queued_index) {
        release_builds.store(true);
        FAIL() << "raced the pool while sizing it: " << running
               << " parked builds for " << queued_index + 1 << " segments";
    }

    // Safety net for the sizing decision above: if the "queued" task were in
    // fact already running, the reset() below would join a build that parks
    // until release_builds is set -- which the main thread is about to do, but
    // would no longer reach. This releases them anyway, so a mis-sized run
    // fails on the timing expectation instead of hanging the binary. In the
    // normal path the main thread releases first and this thread just exits.
    // No ASSERT_* (early return) between here and the join below: an unjoined
    // std::thread destructor calls std::terminate.
    std::thread release_watchdog([&] {
        for (int waited = 0; waited < 10000 && !release_builds.load();
             waited += 10) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        release_builds.store(true);
    });

    // The abandon path must not wait for the queue to drain: every other task
    // is parked indefinitely, so anything that waited would hang here.
    auto start = std::chrono::steady_clock::now();
    segments[queued_index].reset();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
    EXPECT_LT(elapsed, 500);

    // Let the pool drain: the parked builds finish, and only then can the
    // abandoned task be scheduled. It must lose TryStart and return without
    // running its body -- if it ran, `parked` would tick past `running`.
    release_builds.store(true);
    for (int i = 0; i < static_cast<int>(segments.size()); i++) {
        if (segments[i] == nullptr) {
            continue;
        }
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(segments[i].get());
        if (impl == nullptr) {
            ADD_FAILURE() << "segment " << i << " is not a growing segment";
            continue;
        }
        EXPECT_TRUE(WaitSynced(impl, fixture.vec, /*timeout_ms=*/60000))
            << "segment " << i;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(parked.load(), running);

    release_watchdog.join();
    segments.clear();
}

// A writer that keeps outpacing catch-up must not turn a large backlog into a
// locked finalize. The hook re-opens the gap after every catch-up round. The
// production loop must keep consuming lock-free until the hook stops, rather
// than using a fixed round count to block inserts and absorb the whole gap.
TEST(GrowingIndexAsyncBuildTest, LargeGapDoesNotForceLockedFinalize) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy catchup_policy(
        config, /*finalize_budget_ms=*/0, /*catchup_deadline_ms=*/30000);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);

    constexpr int64_t trigger_batch = 25000;
    // Smaller than the gap left by the triggering batch (25000 - 22698 =
    // 2302), so each round leaves another substantial backlog for the next
    // rate/ETA decision.
    constexpr int64_t stall_batch = 2000;
    constexpr int kHookRoundCap = 20;

    std::atomic<SegmentGrowing*> segment_ptr{nullptr};
    std::atomic<int> rounds{0};
    std::atomic<bool> hook_disabled{false};
    std::atomic<int> hook_inflight{0};
    std::mutex probe_mutex;
    std::unique_ptr<GeneratedData> first_stall_batch;

    // The only hook in this file that writes to the segment. Legal at this
    // phase boundary: the background task holds no segcore lock between
    // catch-up rounds, so Insert can take append_mutex_, bump pending_upto_
    // and return.
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase !=
            VectorFieldIndexing::GrowingBuildPhase::kAfterCatchupRound) {
            return;
        }
        int round = rounds.load();
        if (round >= kHookRoundCap) {
            return;
        }
        HookSegmentGate gate(hook_disabled, hook_inflight);
        if (!gate) {
            return;
        }
        auto* seg = segment_ptr.load();
        if (seg == nullptr) {
            return;
        }
        auto dataset = InsertAsyncBatch(seg,
                                        fixture.schema,
                                        stall_batch,
                                        1000000 + round * 2 * stall_batch);
        if (round == 0) {
            std::lock_guard<std::mutex> lock(probe_mutex);
            first_stall_batch =
                std::make_unique<GeneratedData>(std::move(dataset));
        }
        // Counted only after the rows are in, so `rounds` read after the
        // publish is an exact row-count multiplier.
        rounds.fetch_add(1);
    });

    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    // Declared after `segment`: stops the hook from writing and waits for any
    // in-flight hook insert to leave the segment before its destructor runs.
    ScopedHookQuiesce quiesce(hook_disabled, hook_inflight);
    auto* segment_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(segment_impl, nullptr);
    segment_ptr.store(segment.get());

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    constexpr int num_queries = 5;
    constexpr int top_k = 5;
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), num_queries);

    InsertAsyncBatch(segment.get(), fixture.schema, trigger_batch, 5);
    ASSERT_TRUE(WaitSynced(segment_impl, fixture.vec, /*timeout_ms=*/120000));

    const int64_t observed_rounds = rounds.load();
    ASSERT_EQ(observed_rounds, kHookRoundCap)
        << "catch-up finalized a large gap before the writer hook stopped";
    // Once the hook stops, the lock-free loop can converge and the bounded
    // final publish still covers every inserted row.
    const int64_t total_rows = trigger_batch + observed_rounds * stall_batch;
    EXPECT_EQ(IndexedRowCount(segment_impl, fixture.vec), total_rows);
    EXPECT_EQ(segment->get_row_count(), total_rows);

    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->total_nq_, num_queries);
    EXPECT_EQ(sr->seg_offsets_.size(), num_queries * top_k);

    // Content probe on a row the hook inserted during the first catch-up
    // round, i.e. deep inside the stalling window.
    std::unique_ptr<GeneratedData> stall_probe;
    {
        std::lock_guard<std::mutex> lock(probe_mutex);
        stall_probe = std::move(first_stall_batch);
    }
    ASSERT_NE(stall_probe, nullptr);
    constexpr int64_t probe_row = 137;
    auto probe_vectors = stall_probe->get_col<float>(fixture.vec);
    ASSERT_EQ(probe_vectors.size(), stall_batch * kAsyncDim);
    auto probe_ph = MakeSingleDensePlaceholder(
        plan.get(), probe_vectors.data() + probe_row * kAsyncDim);
    auto probe_sr = segment->Search(plan.get(), probe_ph.get(), 1000000);
    ASSERT_EQ(probe_sr->seg_offsets_.size(), top_k);
    EXPECT_EQ(probe_sr->seg_offsets_[0], trigger_batch + probe_row);
    EXPECT_NEAR(probe_sr->distances_[0], 0.0f, 1e-5);
}

TEST(GrowingIndexAsyncBuildTest,
     TerminalStatesStopMaintainingCatchupWatermarks) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    // 1. Dense kSynced: post-publication appends skip RecordAsyncRawRangeLocked.
    {
        auto fixture =
            MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                                  knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                                  knowhere::metric::L2,
                                  /*nullable=*/false);
        auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);

        InsertAsyncBatch(segment.get(), fixture.schema, 25000, 11);
        ASSERT_TRUE(WaitSynced(impl, fixture.vec, /*timeout_ms=*/60000));
        const auto& vec_idx =
            impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
        const int64_t watermark_at_publish =
            vec_idx.get_async_pending_upto_for_test();
        EXPECT_EQ(watermark_at_publish, 25000);

        InsertAsyncBatch(segment.get(), fixture.schema, 2000, 22);
        EXPECT_EQ(vec_idx.get_async_pending_upto_for_test(),
                  watermark_at_publish);
        EXPECT_EQ(IndexedRowCount(impl, fixture.vec), 27000);
    }

    // 2. Sparse proto + FieldData load in kSynced: both sparse entry points
    // stop advancing catch-up watermarks after publication.
    {
        auto fixture = MakeAsyncBuildFixture(
            DataType::VECTOR_SPARSE_U32_F32,
            knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
            knowhere::metric::IP,
            /*nullable=*/false);
        auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);

        InsertAsyncBatch(segment.get(), fixture.schema, 25000, 33);
        ASSERT_TRUE(WaitSynced(impl, fixture.vec, /*timeout_ms=*/60000));
        const auto& vec_idx =
            impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
        const int64_t watermark_at_publish =
            vec_idx.get_async_pending_upto_for_test();
        EXPECT_EQ(watermark_at_publish, 25000);

        // AppendSegmentIndexSparseProto path (Insert)
        InsertAsyncBatch(segment.get(), fixture.schema, 1500, 44);
        EXPECT_EQ(vec_idx.get_async_pending_upto_for_test(),
                  watermark_at_publish);
        EXPECT_EQ(IndexedRowCount(impl, fixture.vec), 26500);

        // AppendSegmentIndexSparse path (FieldData load)
        constexpr int64_t load_rows = 500;
        auto load_batch = DataGen(fixture.schema, load_rows, 45);
        auto sparse_proto = load_batch.get_col(fixture.vec);
        auto sparse_field_data = CreateFieldDataFromDataArray(
            load_rows, sparse_proto.get(), (*fixture.schema)[fixture.vec]);
        auto load_offset = segment->PreInsert(load_rows);
        impl->load_field_data_common(fixture.vec,
                                     load_offset,
                                     {sparse_field_data},
                                     fixture.pk,
                                     load_rows);
        EXPECT_EQ(vec_idx.get_async_pending_upto_for_test(),
                  watermark_at_publish);
        EXPECT_EQ(IndexedRowCount(impl, fixture.vec), 27000);
    }

    // 3. kDisabled: post-failure appends also skip catch-up watermark updates.
    {
        ScopedBuildHook fail_hook(
            [](VectorFieldIndexing::GrowingBuildPhase phase) {
                if (phase ==
                    VectorFieldIndexing::GrowingBuildPhase::kBeforeBuild) {
                    throw std::runtime_error("injected build failure");
                }
            });
        auto fixture =
            MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                                  knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                                  knowhere::metric::L2,
                                  /*nullable=*/false);
        auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);

        InsertAsyncBatch(segment.get(), fixture.schema, 25000, 55);
        const auto& vec_idx =
            impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
        for (int waited = 0;
             waited < 30000 &&
             vec_idx.get_growing_index_state() !=
                 VectorFieldIndexing::GrowingIndexState::kDisabled;
             waited += 5) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        ASSERT_EQ(vec_idx.get_growing_index_state(),
                  VectorFieldIndexing::GrowingIndexState::kDisabled);
        const int64_t watermark_at_disable =
            vec_idx.get_async_pending_upto_for_test();

        InsertAsyncBatch(segment.get(), fixture.schema, 2000, 66);
        EXPECT_EQ(vec_idx.get_async_pending_upto_for_test(),
                  watermark_at_disable);
        EXPECT_EQ(IndexedRowCount(impl, fixture.vec), -1);
        EXPECT_EQ(segment->get_row_count(), 27000);
    }
}

// Regression for growing recovery after AddCollectionField adds a nullable
// vector field: Load() backfills [0, N) null rows via FillAbsentFields ->
// fill_empty_field before WAL replay resumes Insert at offset N. The backfill
// must advance raw_ready_ across [0, N) so subsequent inserts do not stay
// permanently stuck behind a [0, N) watermark hole in kNotBuilt.
TEST(GrowingIndexAsyncBuildTest,
     BackfilledNullableVectorBuildsAsynchronouslyAfterLoad) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ApplyAsyncBuildConfig(config);

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/true,
                              /*max_index_row_count=*/100000);

    constexpr int64_t backfilled_rows = 256;
    auto historical = DataGen(fixture.schema, backfilled_rows, 7);
    auto segment = CreateGrowingWithFieldDataLoaded(fixture.schema,
                                                    fixture.meta,
                                                    config,
                                                    historical,
                                                    /*with_mmap=*/false,
                                                    {fixture.vec.get()});
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);

    impl->FillAbsentFields();

    const auto& vec_idx =
        impl->get_indexing_record().get_vec_field_indexing(fixture.vec);
    EXPECT_EQ(vec_idx.get_growing_index_state(),
              VectorFieldIndexing::GrowingIndexState::kNotBuilt);
    EXPECT_EQ(vec_idx.get_async_pending_upto_for_test(), backfilled_rows);

    // DataGen marks 50% of rows valid; 3 * 8000 = 24000 logical rows produce
    // 12000 valid vectors, crossing build_threshold (10000) starting at offset
    // `backfilled_rows`.
    constexpr int64_t per_batch = 8000;
    constexpr int64_t n_batch = 3;
    for (int64_t i = 0; i < n_batch; ++i) {
        InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 91 + i);
    }

    ASSERT_TRUE(WaitSynced(impl, fixture.vec, /*timeout_ms=*/60000));
    EXPECT_TRUE(impl->get_indexing_record().SyncDataWithIndex(fixture.vec));
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), n_batch * (per_batch / 2));

    auto pinned = vec_idx.get_segment_indexing();
    auto* vec_index = dynamic_cast<index::VectorIndex*>(pinned.get());
    ASSERT_NE(vec_index, nullptr);
    EXPECT_EQ(vec_index->GetLogicalCount(),
              backfilled_rows + n_batch * per_batch);

    // Post-sync batch and read verification across both the backfilled prefix
    // and the indexed tail.
    InsertAsyncBatch(segment.get(), fixture.schema, per_batch, 99);
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec),
              (n_batch + 1) * (per_batch / 2));
    EXPECT_EQ(vec_index->GetLogicalCount(),
              backfilled_rows + (n_batch + 1) * per_batch);

    const int64_t null_offsets[] = {0, backfilled_rows - 1};
    auto backfilled =
        impl->bulk_subscript(nullptr, fixture.vec, null_offsets, 2);
    const auto& backfilled_valid = GetFieldDataRowValidData(*backfilled);
    ASSERT_EQ(backfilled_valid.size(), 2);
    EXPECT_FALSE(backfilled_valid[0]);
    EXPECT_FALSE(backfilled_valid[1]);

    auto plan = milvus::query::CreateSearchPlanByExpr(
        fixture.schema, fixture.plan_str.data(), fixture.plan_str.size());
    auto ph_group =
        MakeAsyncPlaceholders(DataType::VECTOR_FLOAT, plan.get(), 3);
    auto sr = segment->Search(plan.get(), ph_group.get(), 1000000);
    EXPECT_EQ(sr->total_nq_, 3);
    EXPECT_EQ(sr->seg_offsets_.size(), 3 * 5);
}

// An unclosed PreInsert reservation hole below a higher completed batch must
// back off between repeated finalize deferrals instead of tight-spinning on
// append_mutex_ until the catch-up deadline expires.
TEST(GrowingIndexAsyncBuildTest, UnclosedReservationHoleBacksOffUntilDeadline) {
    auto& config = SegcoreConfig::default_config();
    ScopedSegcoreConfigRestore config_restore(config);
    ScopedAsyncGrowingBuild async_build(config, true);
    ScopedAsyncGrowingCatchupPolicy catchup_policy(
        config, /*finalize_budget_ms=*/20, /*catchup_deadline_ms=*/80);
    ApplyAsyncBuildConfig(config);

    std::atomic<bool> build_done{false};
    std::atomic<bool> release_after_build{false};
    std::atomic<int> finalize_attempts{0};
    ScopedBuildHook hook([&](VectorFieldIndexing::GrowingBuildPhase phase) {
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kAfterBuild) {
            build_done.store(true);
            while (!release_after_build.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            return;
        }
        if (phase == VectorFieldIndexing::GrowingBuildPhase::kBeforeFinalize) {
            finalize_attempts.fetch_add(1);
        }
    });

    auto fixture =
        MakeAsyncBuildFixture(DataType::VECTOR_FLOAT,
                              knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                              knowhere::metric::L2,
                              /*nullable=*/false);
    auto segment = CreateGrowingSegment(fixture.schema, fixture.meta);
    ScopedFlagOnExit release_on_exit(release_after_build);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);

    InsertAsyncBatch(
        segment.get(), fixture.schema, kAsyncBuildThreshold, /*seed=*/42);
    ASSERT_TRUE(WaitFlag(build_done, /*timeout_ms=*/60000));

    // Leave low_offset permanently uncommitted (simulating an Insert throwing
    // after PreInsert) while a higher offset completes.
    constexpr int64_t batch_rows = 1000;
    auto low_offset = segment->PreInsert(batch_rows);
    auto high_offset = segment->PreInsert(batch_rows);
    ASSERT_EQ(low_offset + batch_rows, high_offset);
    auto high_data = DataGen(fixture.schema, batch_rows, /*seed=*/100000);
    segment->Insert(high_offset,
                    batch_rows,
                    high_data.row_ids_.data(),
                    high_data.timestamps_.data(),
                    high_data.raw_);

    release_after_build.store(true);
    ASSERT_TRUE(WaitState(impl,
                          fixture.vec,
                          VectorFieldIndexing::GrowingIndexState::kDisabled,
                          /*timeout_ms=*/30000));
    EXPECT_EQ(IndexedRowCount(impl, fixture.vec), -1);
    // With a 1ms sleep on repeated_hole_spin across an 80ms deadline, finalize
    // checks stay O(tens) instead of tens of thousands of tight yield spins.
    EXPECT_GE(finalize_attempts.load(), 2);
    EXPECT_LT(finalize_attempts.load(), 1000);
}
