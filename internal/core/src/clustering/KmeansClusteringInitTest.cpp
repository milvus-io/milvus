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

#include <cmath>
#include <filesystem>
#include <limits>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>

#include "clustering/KmeansClustering.h"
#include "clustering/analyze_c.h"
#include "common/Schema.h"
#include "milvus-storage/common/constants.h"
#include "storage/InsertData.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::clustering {
namespace {

class KmeansClusteringInitTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        root_ = (std::filesystem::temp_directory_path() /
                 ("milvus_cluster_init_test_" +
                  std::to_string(reinterpret_cast<uintptr_t>(this))))
                    .string();
        std::filesystem::create_directories(root_);
    }

    void
    TearDown() override {
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

    std::string
    WriteFloatBinlog(int64_t seg_id,
                     int64_t field_id,
                     int64_t dim,
                     const std::vector<float>& values,
                     const std::vector<bool>& valid = {}) {
        const int64_t rows = valid.empty()
                                 ? static_cast<int64_t>(values.size() / dim)
                                 : static_cast<int64_t>(valid.size());
        const bool nullable = !valid.empty();
        auto field_data = storage::CreateFieldData(
            DataType::VECTOR_FLOAT, DataType::NONE, nullable, dim, rows);
        if (!nullable) {
            field_data->FillFieldData(values.data(), rows);
        } else {
            // Build packed valid bytes + validity bitmap (1 bit per row, LSB-first).
            std::vector<uint8_t> valid_bitmap((rows + 7) / 8, 0);
            std::vector<float> compact;
            for (int64_t r = 0; r < rows; ++r) {
                if (valid[r]) {
                    valid_bitmap[r >> 3] |= static_cast<uint8_t>(1U << (r & 7));
                    compact.insert(compact.end(),
                                   values.begin() + r * dim,
                                   values.begin() + (r + 1) * dim);
                }
            }
            field_data->FillFieldData(
                compact.data(), valid_bitmap.data(), rows, 0);
        }

        auto storage_config = gen_local_storage_config(root_);
        auto cm = storage::CreateChunkManager(storage_config);

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        storage::FieldDataMeta field_meta{1, 2, seg_id, field_id};
        insert_data.SetFieldDataMeta(field_meta);
        insert_data.SetTimestamps(1, 100);
        auto serialized = insert_data.Serialize(storage::Remote);

        std::string rel_path = "insert_log/1/2/" + std::to_string(seg_id) +
                               "/" + std::to_string(field_id) + "/1";
        std::string full_path = root_ + "/" + rel_path;
        cm->Write(full_path, serialized.data(), serialized.size());
        return full_path;
    }

    proto::clustering::AnalyzeInfo
    MakeBaseInfo(int64_t dim,
                 bool nullable,
                 const std::string& metric,
                 int64_t num_clusters,
                 int32_t max_normal_groups,
                 int64_t compaction_max_rows) {
        proto::clustering::AnalyzeInfo info;
        info.set_collectionid(1);
        info.set_partitionid(2);
        info.set_buildid(10);
        info.set_version(1);
        info.set_dim(dim);
        info.set_num_clusters(num_clusters);
        info.set_metric_type(metric);
        info.set_cluster_type("KMEANS");
        info.set_train_sample_ratio(1.0);
        info.set_max_normal_groups(max_normal_groups);
        info.set_compaction_max_rows(compaction_max_rows);

        auto* fs = info.mutable_field_schema();
        fs->set_fieldid(101);
        fs->set_name("vec");
        fs->set_data_type(proto::schema::DataType::FloatVector);
        fs->set_nullable(nullable);

        auto* sc = info.mutable_storage_config();
        sc->set_storage_type("local");
        sc->set_root_path(root_);
        return info;
    }

    std::string root_;
};

TEST_F(KmeansClusteringInitTest, SingleCGOTrainAndGroupCapConvergence) {
    constexpr int64_t dim = 6;
    constexpr int64_t rows = 48;
    std::vector<float> vecs(rows * dim, 0.0f);
    for (int64_t r = 0; r < rows; ++r) {
        vecs[r * dim + (r % dim)] = static_cast<float>((r % 6) + 1);
    }
    auto path = WriteFloatBinlog(1001, 101, dim, vecs);

    // Request 6 clusters capped to max_normal_groups = 2 in a single C API Analyze call!
    auto info = MakeBaseInfo(dim,
                             false,
                             "L2",
                             6,
                             /*max_normal_groups=*/2,
                             /*compaction_max_rows=*/5);
    (*info.mutable_num_rows())[1001] = rows;
    (*info.mutable_insert_files())[1001].add_insert_files(path);

    std::string wire;
    ASSERT_TRUE(info.SerializeToString(&wire));

    CAnalyze handle = nullptr;
    auto st = Analyze(&handle,
                      reinterpret_cast<const uint8_t*>(wire.data()),
                      wire.size(),
                      nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");
    ASSERT_NE(handle, nullptr);

    int64_t got_k = 0;
    int64_t got_dim = 0;
    const float* centroids = nullptr;
    const int32_t* groups = nullptr;
    st = GetAnalyzeClusterInitResult(
        handle, &got_k, &got_dim, &centroids, &groups);
    ASSERT_EQ(st.error_code, Success);
    EXPECT_EQ(got_k, 6);
    EXPECT_EQ(got_dim, dim);
    ASSERT_NE(centroids, nullptr);
    ASSERT_NE(groups, nullptr);

    std::set<int32_t> distinct_groups;
    for (int64_t k = 0; k < got_k; ++k) {
        EXPECT_GE(groups[k], 0);
        EXPECT_LT(groups[k], 2);
        distinct_groups.insert(groups[k]);
    }
    EXPECT_LE(distinct_groups.size(), 2U);
    EXPECT_EQ(DeleteAnalyze(handle).error_code, Success);
}

TEST_F(KmeansClusteringInitTest, CosineSkipsZeroNormAndNullAndRejectsNaNOnL2) {
    constexpr int64_t dim = 4;
    // 4 rows: row 0 = NULL, row 1 = COSINE zero-norm, row 2 & 3 = valid non-zero
    std::vector<float> vecs = {
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        1,
        0,
        0,
        0,
        0,
        1,
        0,
        0,
    };
    std::vector<bool> valid = {false, true, true, true};
    auto path = WriteFloatBinlog(1002, 101, dim, vecs, valid);

    auto info = MakeBaseInfo(
        dim, true, "COSINE", /*num_clusters=*/8, /*max_normal_groups=*/4, 10);
    (*info.mutable_num_rows())[1002] = 4;
    (*info.mutable_insert_files())[1002].add_insert_files(path);

    std::string wire;
    ASSERT_TRUE(info.SerializeToString(&wire));
    CAnalyze handle = nullptr;
    auto st = Analyze(&handle,
                      reinterpret_cast<const uint8_t*>(wire.data()),
                      wire.size(),
                      nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");

    int64_t got_k = 0, got_dim = 0;
    const float* centroids = nullptr;
    const int32_t* groups = nullptr;
    ASSERT_EQ(GetAnalyzeClusterInitResult(
                  handle, &got_k, &got_dim, &centroids, &groups)
                  .error_code,
              Success);
    // Only 2 valid non-null non-zero vectors -> K_eff automatically clamped to 2!
    EXPECT_EQ(got_k, 2);
    EXPECT_EQ(DeleteAnalyze(handle).error_code, Success);

    // Non-finite coordinate on L2 must be rejected with DataFormatBroken!
    std::vector<float> bad_vecs = {
        1.0f,
        std::numeric_limits<float>::quiet_NaN(),
        0.0f,
        0.0f,
        0.0f,
        1.0f,
        0.0f,
        0.0f,
    };
    auto bad_path = WriteFloatBinlog(1003, 101, dim, bad_vecs);
    auto l2_info = MakeBaseInfo(dim, false, "L2", 2, 2, 10);
    (*l2_info.mutable_num_rows())[1003] = 2;
    (*l2_info.mutable_insert_files())[1003].add_insert_files(bad_path);
    ASSERT_TRUE(l2_info.SerializeToString(&wire));
    CAnalyze bad_handle = nullptr;
    auto bad_st = Analyze(&bad_handle,
                          reinterpret_cast<const uint8_t*>(wire.data()),
                          wire.size(),
                          nullptr);
    EXPECT_NE(bad_st.error_code, Success);
    if (bad_st.error_msg) {
        free(const_cast<char*>(bad_st.error_msg));
    }
}

TEST_F(KmeansClusteringInitTest, IPMetricTrainAndCompactionPlanSucceeds) {
    constexpr int64_t dim = 4;
    constexpr int64_t rows = 32;
    std::vector<float> vecs(rows * dim, 0.0f);
    // Include negative coordinates so inner products span negative and positive values.
    for (int64_t r = 0; r < rows; ++r) {
        const float sign = (r % 2 == 0) ? 1.0f : -1.0f;
        vecs[r * dim + (r % dim)] = sign * static_cast<float>((r % 4) + 1);
    }
    auto path = WriteFloatBinlog(1010, 101, dim, vecs);

    auto info = MakeBaseInfo(dim,
                             false,
                             "IP",
                             /*num_clusters=*/4,
                             /*max_normal_groups=*/2,
                             /*compaction_max_rows=*/10);
    (*info.mutable_num_rows())[1010] = rows;
    (*info.mutable_insert_files())[1010].add_insert_files(path);

    std::string wire;
    ASSERT_TRUE(info.SerializeToString(&wire));

    CAnalyze handle = nullptr;
    auto st = Analyze(&handle,
                      reinterpret_cast<const uint8_t*>(wire.data()),
                      wire.size(),
                      nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");
    ASSERT_NE(handle, nullptr);

    int64_t got_k = 0;
    int64_t got_dim = 0;
    const float* centroids = nullptr;
    const int32_t* groups = nullptr;
    ASSERT_EQ(GetAnalyzeClusterInitResult(
                  handle, &got_k, &got_dim, &centroids, &groups)
                  .error_code,
              Success);
    EXPECT_GE(got_k, 1);
    EXPECT_LE(got_k, 4);
    EXPECT_EQ(got_dim, dim);
    for (int64_t k = 0; k < got_k; ++k) {
        EXPECT_GE(groups[k], 0);
        EXPECT_LT(groups[k], 2);
    }
    EXPECT_EQ(DeleteAnalyze(handle).error_code, Success);
}

TEST_F(KmeansClusteringInitTest,
       NullableDenseVectorsV2AndV3AndMemoryCapSucceed) {
    constexpr int64_t dim = 4;
    constexpr int64_t rows = 20;
    const size_t row_bytes = static_cast<size_t>(dim) * sizeof(float);

    auto storage_config = gen_local_storage_config(root_);
    auto fs = storage::InitArrowFileSystem(storage_config);

    // 1. StorageV2 packed_insert_files with Arrow BinaryArray nullable vectors.
    const std::string v2_path = root_ + "/insert_log/1/2/1020/0/1";
    std::filesystem::create_directories(
        std::filesystem::path(v2_path).parent_path());
    {
        arrow::BinaryBuilder builder;
        for (int64_t r = 0; r < rows; ++r) {
            if (r % 4 == 0) {
                ASSERT_TRUE(builder.AppendNull().ok());
            } else {
                std::vector<float> v = {
                    static_cast<float>(r),
                    static_cast<float>(r % 3),
                    1.0f,
                    0.5f,
                };
                ASSERT_TRUE(
                    builder
                        .Append(reinterpret_cast<const uint8_t*>(v.data()),
                                static_cast<int32_t>(row_bytes))
                        .ok());
            }
        }
        auto arr = builder.Finish().ValueOrDie();
        auto meta = arrow::key_value_metadata(
            {milvus_storage::ARROW_FIELD_ID_KEY}, {"101"});
        auto arrow_schema =
            arrow::schema({arrow::field("vec", arrow::binary(), true, meta)});
        auto table = arrow::Table::Make(arrow_schema, {arr});
        auto sink = fs->OpenOutputStream(v2_path).ValueOrDie();
        ASSERT_TRUE(
            parquet::arrow::WriteTable(*table,
                                       arrow::default_memory_pool(),
                                       sink,
                                       8,
                                       parquet::default_writer_properties(),
                                       parquet::ArrowWriterProperties::Builder()
                                           .store_schema()
                                           ->build())
                .ok());
        ASSERT_TRUE(sink->Close().ok());
    }

    auto v2_info = MakeBaseInfo(
        dim, true, "L2", /*num_clusters=*/3, /*max_normal_groups=*/2, 10);
    // Also exercise tight dual-buffer + centroid-workspace train_size memory cap (caps sampled rows < 20 while >= 3 valid).
    v2_info.set_train_size(800);
    (*v2_info.mutable_num_rows())[1020] = rows;
    (*v2_info.mutable_packed_insert_files())[1020].add_insert_files(v2_path);

    std::string wire;
    ASSERT_TRUE(v2_info.SerializeToString(&wire));
    CAnalyze v2_handle = nullptr;
    auto st = Analyze(&v2_handle,
                      reinterpret_cast<const uint8_t*>(wire.data()),
                      wire.size(),
                      nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");
    int64_t got_k = 0, got_dim = 0;
    const float* centroids = nullptr;
    const int32_t* groups = nullptr;
    ASSERT_EQ(GetAnalyzeClusterInitResult(
                  v2_handle, &got_k, &got_dim, &centroids, &groups)
                  .error_code,
              Success);
    EXPECT_EQ(got_k, 3);
    EXPECT_EQ(DeleteAnalyze(v2_handle).error_code, Success);

    // 2. StorageV3 manifest_paths with Arrow BinaryArray nullable vectors.
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto vec_fid = schema->AddDebugField("vec",
                                         DataType::VECTOR_FLOAT,
                                         dim,
                                         knowhere::metric::IP,
                                         /*nullable=*/true);
    schema->set_primary_field_id(pk_fid);
    auto loon_schema = schema->ConvertToLoonArrowSchema();

    arrow::Int64Builder pk_builder;
    arrow::BinaryBuilder vec_builder;
    for (int64_t r = 0; r < rows; ++r) {
        ASSERT_TRUE(pk_builder.Append(r).ok());
        if (r % 5 == 0) {
            ASSERT_TRUE(vec_builder.AppendNull().ok());
        } else {
            std::vector<float> v = {
                static_cast<float>((r % 2 == 0) ? r : -r),
                1.0f,
                static_cast<float>(r % 4),
                -0.5f,
            };
            ASSERT_TRUE(vec_builder
                            .Append(reinterpret_cast<const uint8_t*>(v.data()),
                                    static_cast<int32_t>(row_bytes))
                            .ok());
        }
    }
    auto batch = arrow::RecordBatch::Make(
        loon_schema,
        rows,
        {pk_builder.Finish().ValueOrDie(), vec_builder.Finish().ValueOrDie()});
    const std::string v3_base = root_ + "/v3_nullable_init_seg";
    const int64_t ver = milvus::test::WriteRecordBatchesToV3(
        schema,
        v3_base,
        {batch},
        milvus::test::GenerateColumnGroupPattern(schema));
    const std::string manifest_json = "{\"base_path\":\"" + v3_base +
                                      "\",\"ver\":" + std::to_string(ver) + "}";

    auto v3_info = MakeBaseInfo(
        dim, true, "IP", /*num_clusters=*/3, /*max_normal_groups=*/2, 10);
    v3_info.mutable_field_schema()->set_fieldid(vec_fid.get());
    (*v3_info.mutable_num_rows())[1021] = rows;
    (*v3_info.mutable_manifest_paths())[1021] = manifest_json;

    ASSERT_TRUE(v3_info.SerializeToString(&wire));
    CAnalyze v3_handle = nullptr;
    st = Analyze(&v3_handle,
                 reinterpret_cast<const uint8_t*>(wire.data()),
                 wire.size(),
                 nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");
    ASSERT_EQ(GetAnalyzeClusterInitResult(
                  v3_handle, &got_k, &got_dim, &centroids, &groups)
                  .error_code,
              Success);
    EXPECT_GE(got_k, 1);
    EXPECT_LE(got_k, 3);
    EXPECT_EQ(DeleteAnalyze(v3_handle).error_code, Success);
}

TEST_F(KmeansClusteringInitTest,
       MemoryBudgetHandlesTwoTokenMeminfoCgroupsOverflowAndCentroidWorkspace) {
    // 1. Two-token /proc/meminfo lines (e.g., HugePages_Total: 0) must not desynchronize parsing.
    std::istringstream fake_meminfo(
        "MemTotal:        8388608 kB\n"
        "HugePages_Total:       0\n"
        "HugePages_Free:        0\n"
        "MemAvailable:    1048576 kB\n");
    EXPECT_EQ(ParseProcMeminfoAvailableBytes(fake_meminfo),
              1048576ULL * 1024ULL);

    // 2. Cgroup v1 / v2 finite limits intersect with host MemAvailable; >= 2^62 unlimited sentinels are ignored.
    const uint64_t host_bytes = 8ULL * 1024ULL * 1024ULL * 1024ULL;
    EXPECT_EQ(IntersectHostAndCgroupAvailableBytes(
                  host_bytes,
                  /*v2_max=*/1024ULL * 1024ULL * 1024ULL,
                  /*v2_cur=*/256ULL * 1024ULL * 1024ULL,
                  /*v1_lim=*/(1ULL << 62),
                  /*v1_use=*/100ULL),
              768ULL * 1024ULL * 1024ULL);
    EXPECT_EQ(IntersectHostAndCgroupAvailableBytes(
                  host_bytes,
                  /*v2_max=*/std::nullopt,
                  /*v2_cur=*/std::nullopt,
                  /*v1_lim=*/512ULL * 1024ULL * 1024ULL,
                  /*v1_use=*/128ULL * 1024ULL * 1024ULL),
              384ULL * 1024ULL * 1024ULL);

    // 3. Large uint64_t train_size must not overflow 85% calculation.
    const uint64_t huge_budget = std::numeric_limits<uint64_t>::max() / 2ULL;
    const auto huge_plan =
        ComputeAnalyzeMemoryBudget(huge_budget,
                                   /*dim=*/128,
                                   sizeof(float),
                                   /*requested_clusters=*/1024,
                                   /*desired_samples=*/100000);
    EXPECT_GT(huge_plan.usable_budget_bytes, huge_budget / 2ULL);
    EXPECT_EQ(huge_plan.max_clusters, 1024);
    EXPECT_EQ(huge_plan.max_samples, 100000);

    // 4. Tight budget reserves 3 * k * dim * sizeof(float) and clamps k when needed so live bytes <= usable_budget_bytes.
    constexpr int64_t dim = 128;
    const uint64_t tight_budget = 512ULL * 1024ULL;
    const auto tight_plan =
        ComputeAnalyzeMemoryBudget(tight_budget,
                                   dim,
                                   sizeof(float),
                                   /*requested_clusters=*/500,
                                   /*desired_samples=*/50000);
    const uint64_t live_row_bytes =
        static_cast<uint64_t>(dim) * (sizeof(float) + sizeof(float)) +
        2ULL * sizeof(uint32_t);
    const uint64_t centroid_bytes =
        3ULL * static_cast<uint64_t>(tight_plan.max_clusters) *
        static_cast<uint64_t>(dim) * sizeof(float);
    const uint64_t total_live =
        static_cast<uint64_t>(tight_plan.max_samples) * live_row_bytes +
        centroid_bytes;
    EXPECT_LT(tight_plan.max_clusters, 500);
    EXPECT_LE(total_live, tight_plan.usable_budget_bytes);
}

TEST_F(KmeansClusteringInitTest,
       DropsEmptyClustersOnDuplicatesAndPreservesTinyNonzeroCosineVectors) {
    constexpr int64_t dim = 4;
    // 12 rows under COSINE:
    // - 2 exact zero rows (must be skipped)
    // - 5 identical tiny nonzero {1e-25f, 0, 0, 0} rows (must NOT be dropped as zero-norm)
    // - 5 identical tiny nonzero {0, 1e-25f, 0, 0} rows (must NOT be dropped as zero-norm)
    // Requesting num_clusters = 6 (> 2 distinct directions) must drop all 4 empty clusters -> surviving_k == 2.
    std::vector<float> vecs;
    vecs.reserve(12 * dim);
    for (int i = 0; i < 2; ++i) {
        vecs.insert(vecs.end(), {0.0f, 0.0f, 0.0f, 0.0f});
    }
    for (int i = 0; i < 5; ++i) {
        vecs.insert(vecs.end(), {1e-25f, 0.0f, 0.0f, 0.0f});
    }
    for (int i = 0; i < 5; ++i) {
        vecs.insert(vecs.end(), {0.0f, 1e-25f, 0.0f, 0.0f});
    }
    auto path = WriteFloatBinlog(1030, 101, dim, vecs);

    auto info = MakeBaseInfo(dim,
                             false,
                             "COSINE",
                             /*num_clusters=*/6,
                             /*max_normal_groups=*/4,
                             /*compaction_max_rows=*/3);
    (*info.mutable_num_rows())[1030] = 12;
    (*info.mutable_insert_files())[1030].add_insert_files(path);

    std::string wire;
    ASSERT_TRUE(info.SerializeToString(&wire));
    CAnalyze handle = nullptr;
    auto st = Analyze(&handle,
                      reinterpret_cast<const uint8_t*>(wire.data()),
                      wire.size(),
                      nullptr);
    ASSERT_EQ(st.error_code, Success) << (st.error_msg ? st.error_msg : "");

    int64_t got_k = 0, got_dim = 0;
    const float* centroids = nullptr;
    const int32_t* groups = nullptr;
    ASSERT_EQ(GetAnalyzeClusterInitResult(
                  handle, &got_k, &got_dim, &centroids, &groups)
                  .error_code,
              Success);
    EXPECT_EQ(got_k, 2);
    EXPECT_EQ(got_dim, dim);
    for (int64_t k = 0; k < got_k; ++k) {
        EXPECT_GE(groups[k], 0);
        double norm_sq = 0.0;
        for (int64_t d = 0; d < dim; ++d) {
            const double c = centroids[k * dim + d];
            norm_sq += c * c;
        }
        EXPECT_GT(norm_sq, 0.5)
            << "surviving COSINE centroid " << k << " must be non-zero";
    }
    EXPECT_EQ(DeleteAnalyze(handle).error_code, Success);
}

}  // namespace
}  // namespace milvus::clustering
