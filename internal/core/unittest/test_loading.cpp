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

#include <gtest/gtest.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "roaring/roaring.hh"

#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "common/resource_c.h"
#include "gtest/gtest.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "knowhere/version.h"
#include "segcore/Types.h"
#include "segcore/load_index_c.h"
#include "storage/EntryStreamUtils.h"
#include "storage/FileWriter.h"

// EstimateLoadIndexResource now reports failure through a CStatus instead of
// returning a zero estimate; unwrap it for the happy-path tests below.
static LoadResourceRequest
EstimateLoadIndexResourceChecked(CLoadIndexInfo c_load_index_info) {
    LoadResourceRequest request{};
    auto status = EstimateLoadIndexResource(c_load_index_info, &request);
    EXPECT_EQ(status.error_code, milvus::ErrorCode::Success)
        << (status.error_msg ? status.error_msg : "");
    // FailureCStatus strdups error_msg (success carries a literal ""); free
    // it so a failing estimation does not double as an LSan kill of the
    // whole test binary.
    if (status.error_code != milvus::ErrorCode::Success &&
        status.error_msg != nullptr) {
        free(const_cast<char*>(status.error_msg));
    }
    return request;
}

using Param =
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>;

using milvus::index::kScalarIndexFixedResidentBytes;

class IndexLoadTest : public ::testing::TestWithParam<Param> {
 protected:
    void
    SetUp() override {
        auto param = GetParam();
        index_params = param.first;
        ASSERT_TRUE(index_params.find("index_type") != index_params.end());
        index_type = index_params["index_type"];
        enable_mmap = index_params.find("mmap") != index_params.end() &&
                      index_params["mmap"] == "true";
        std::string field_type = index_params["field_type"];
        ASSERT_TRUE(field_type.size() > 0);
        if (field_type == "vector_float") {
            data_type = milvus::DataType::VECTOR_FLOAT;
        } else if (field_type == "vector_bf16") {
            data_type = milvus::DataType::VECTOR_BFLOAT16;
        } else if (field_type == "vector_fp16") {
            data_type = milvus::DataType::VECTOR_FLOAT16;
        } else if (field_type == "vector_binary") {
            data_type = milvus::DataType::VECTOR_BINARY;
        } else if (field_type == "VECTOR_SPARSE_U32_F32") {
            data_type = milvus::DataType::VECTOR_SPARSE_U32_F32;
        } else if (field_type == "vector_int8") {
            data_type = milvus::DataType::VECTOR_INT8;
        } else if (field_type == "vector_array") {
            data_type = milvus::DataType::VECTOR_ARRAY;
        } else if (field_type == "array") {
            data_type = milvus::DataType::ARRAY;
        } else {
            data_type = milvus::DataType::STRING;
        }

        element_data_type = milvus::DataType::NONE;
        if (index_params.find("element_type") != index_params.end()) {
            std::string et = index_params["element_type"];
            if (et == "vector_float") {
                element_data_type = milvus::DataType::VECTOR_FLOAT;
            } else if (et == "vector_fp16") {
                element_data_type = milvus::DataType::VECTOR_FLOAT16;
            } else if (et == "vector_bf16") {
                element_data_type = milvus::DataType::VECTOR_BFLOAT16;
            }
        }

        expected = param.second;
    }

    void
    TearDown() override {
    }

 protected:
    std::string index_type;
    std::map<std::string, std::string> index_params;
    bool enable_mmap;
    milvus::DataType data_type;
    milvus::DataType element_data_type;
    LoadResourceRequest expected;
};

static const auto kIndexLoadTestValues = ::testing::Values(
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "false"},
         {"field_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "true"},
         {"field_type", "vector_float"}},
        {1UL * 1024 * 1024 * 1024 / 8,
         1UL * 1024 * 1024 * 1024,
         0UL,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "false"},
         {"field_type", "vector_bf16"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "true"},
         {"field_type", "vector_fp16"}},
        {1UL * 1024 * 1024 * 1024 / 8,
         1UL * 1024 * 1024 * 1024,
         0UL,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "false"},
         {"field_type", "vector_int8"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "L2"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "true"},
         {"field_type", "vector_int8"}},
        {1UL * 1024 * 1024 * 1024 / 8,
         1UL * 1024 * 1024 * 1024,
         0UL,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "IVFFLAT"},
         {"metric_type", "L2"},
         {"nlist", "1024"},
         {"mmap", "false"},
         {"field_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "IVFSQ"},
         {"metric_type", "L2"},
         {"nlist", "1024"},
         {"mmap", "false"},
         {"field_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, false}),
#ifdef BUILD_DISK_ANN
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "DISKANN"},
         {"metric_type", "L2"},
         {"nlist", "1024"},
         {"mmap", "false"},
         {"field_type", "vector_float"}},
        {1UL * 1024 * 1024 * 1024 / 4,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 / 4,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "DISKANN"},
         {"metric_type", "IP"},
         {"nlist", "1024"},
         {"mmap", "false"},
         {"field_type", "vector_float"}},
        {1UL * 1024 * 1024 * 1024 / 4,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 / 4,
         1UL * 1024 * 1024 * 1024,
         false}),
#endif
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "STL_SORT"},
         {"mmap", "false"},
         {"field_type", "string"}},
        // Legacy sort loads reserve a staging copy, including string sorts;
        // the reservation is transient and final_disk_cost remains zero.
        {2UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "STL_SORT"},
         {"mmap", "true"},
         {"field_type", "string"}},
        {1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "TRIE"}, {"mmap", "false"}, {"field_type", "string"}},
        {2UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "TRIE"}, {"mmap", "true"}, {"field_type", "string"}},
        {1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         true}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "INVERTED"},
         {"mmap", "false"},
         {"field_type", "string"}},
        {1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "INVERTED"},
         {"mmap", "true"},
         {"field_type", "string"}},
        {1 * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1 * 1024 * 1024 * 1024,
         kScalarIndexFixedResidentBytes,
         1 * 1024 * 1024 * 1024,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "NGRAM"}, {"mmap", "false"}, {"field_type", "string"}},
        {1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "NGRAM"}, {"mmap", "true"}, {"field_type", "string"}},
        {1 * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1 * 1024 * 1024 * 1024,
         kScalarIndexFixedResidentBytes,
         1 * 1024 * 1024 * 1024,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "BITMAP"}, {"mmap", "false"}, {"field_type", "string"}},
        {2UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         0UL,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "BITMAP"}, {"mmap", "true"}, {"field_type", "array"}},
        // Input, decoded Roaring, and two overlapping frozen output buffers.
        // Unknown row count reserves all 2^16 containers (64 bytes each),
        // plus the Roaring object rounded up to the 32-byte frozen alignment.
        {4UL * 1024 * 1024 * 1024 + 2 * milvus::index::kBitmapFrozenBatchBytes +
             3 * ((1UL << 16) * 64 +
                  ((sizeof(roaring::Roaring) + 31) / 32) * 32) +
             kScalarIndexFixedResidentBytes,
         2UL * 1024 * 1024 * 1024,
         kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         false}),
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HYBRID"}, {"mmap", "true"}, {"field_type", "string"}},
        {2UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         1UL * 1024 * 1024 * 1024 + kScalarIndexFixedResidentBytes,
         1UL * 1024 * 1024 * 1024,
         false}),
    // VECTOR_ARRAY + HNSW (FLAT, MAX_SIM): has_raw_data = true
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW"},
         {"metric_type", "MAX_SIM"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"mmap", "false"},
         {"field_type", "vector_array"},
         {"element_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, true}),
    // VECTOR_ARRAY + HNSW_SQ (SQ8, fp32): has_raw_data = false (lossy)
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW_SQ"},
         {"metric_type", "MAX_SIM"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"sq_type", "SQ8"},
         {"mmap", "false"},
         {"field_type", "vector_array"},
         {"element_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, false}),
    // VECTOR_ARRAY + HNSW_PQ (no refine): has_raw_data = false
    std::pair<std::map<std::string, std::string>, LoadResourceRequest>(
        {{"index_type", "HNSW_PQ"},
         {"metric_type", "MAX_SIM"},
         {"efConstrcution", "300"},
         {"M", "30"},
         {"pq_m", "8"},
         {"nbits", "8"},
         {"mmap", "false"},
         {"field_type", "vector_array"},
         {"element_type", "vector_float"}},
        {2UL * 1024 * 1024 * 1024, 0UL, 1UL * 1024 * 1024 * 1024, 0UL, false}));

INSTANTIATE_TEST_SUITE_P(IndexTypeLoadInfo,
                         IndexLoadTest,
                         kIndexLoadTestValues);

TEST_P(IndexLoadTest, ResourceEstimate) {
    milvus::segcore::LoadIndexInfo loadIndexInfo{};

    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = data_type;
    loadIndexInfo.element_type = element_data_type;
    loadIndexInfo.enable_mmap = enable_mmap;
    loadIndexInfo.mmap_dir_path = "/tmp/mmap";
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_params = index_params;
    loadIndexInfo.index_files = {"/tmp/index/1"};
    loadIndexInfo.index = nullptr;
    loadIndexInfo.uri = "";
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = 1024 * 1024 * 1024;  // 1G index size
    loadIndexInfo.num_rows = 0;

    LoadResourceRequest request =
        EstimateLoadIndexResourceChecked(&loadIndexInfo);
    ASSERT_EQ(request.has_raw_data, expected.has_raw_data);
    ASSERT_EQ(request.final_memory_cost, expected.final_memory_cost);
    ASSERT_EQ(request.final_disk_cost, expected.final_disk_cost);
    ASSERT_EQ(request.max_memory_cost, expected.max_memory_cost);
    ASSERT_EQ(request.max_disk_cost, expected.max_disk_cost);
}

TEST(IndexLoadTest, VectorArrayRawDataEligibility) {
    const auto current = knowhere::Version::GetCurrentVersion().VersionNumber();
    auto has_raw = [](const std::string& index_type,
                      const std::string& metric,
                      milvus::DataType elem_type,
                      int32_t version) {
        milvus::segcore::LoadIndexInfo info{};
        info.field_type = milvus::DataType::VECTOR_ARRAY;
        info.element_type = elem_type;
        info.index_engine_version = version;
        info.index_size = 1024 * 1024;
        info.num_rows = 128;
        info.index_params = {{"index_type", index_type},
                             {"metric_type", metric}};
        if (index_type.find("IVF") != std::string::npos) {
            info.index_params["nlist"] = "16";
        } else {
            info.index_params["M"] = "16";
            info.index_params["efConstruction"] = "200";
        }
        return EstimateLoadIndexResourceChecked(&info).has_raw_data;
    };

    using DT = milvus::DataType;
    EXPECT_TRUE(has_raw("HNSW", "MAX_SIM", DT::VECTOR_FLOAT, current));
    EXPECT_FALSE(has_raw("HNSW", "L2", DT::VECTOR_FLOAT, current));
    EXPECT_FALSE(has_raw("HNSW", "MAX_SIM", DT::VECTOR_FLOAT, 5));
    EXPECT_FALSE(
        has_raw("HNSWLIB_DEPRECATED", "MAX_SIM", DT::VECTOR_FLOAT, current));
    EXPECT_TRUE(has_raw("IVF_FLAT", "MAX_SIM", DT::VECTOR_FLOAT, current));
    EXPECT_FALSE(has_raw("IVF_FLAT", "MAX_SIM", DT::VECTOR_FLOAT16, current));
    EXPECT_FALSE(has_raw("IVF_FLAT", "MAX_SIM", DT::VECTOR_BFLOAT16, current));
    EXPECT_FALSE(has_raw("IVF_FLAT", "MAX_SIM", DT::VECTOR_INT8, current));
}

TEST(IndexLoadTest, SparseIndexResourceEstimateHasRawData) {
    milvus::segcore::LoadIndexInfo load_index_info{};
    load_index_info.field_type = milvus::DataType::VECTOR_SPARSE_U32_F32;
    load_index_info.element_type = milvus::DataType::NONE;
    load_index_info.index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX_CC},
        {"metric_type", knowhere::metric::IP},
    };
    load_index_info.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    load_index_info.index_size = 1024 * 1024;
    load_index_info.num_rows = 1024;

    auto request = EstimateLoadIndexResourceChecked(&load_index_info);

    EXPECT_TRUE(request.has_raw_data);
}

TEST(IndexLoadTest, LoadResourceRequestCacheIsOptional) {
    milvus::segcore::LoadIndexInfo loadIndexInfo{};
    ASSERT_FALSE(loadIndexInfo.load_resource_request.has_value());

    LoadResourceRequest request{1, 2, 3, 4, true};
    loadIndexInfo.load_resource_request = request;

    ASSERT_TRUE(loadIndexInfo.load_resource_request.has_value());
    ASSERT_EQ(loadIndexInfo.load_resource_request->max_memory_cost, 1);

    auto copied = loadIndexInfo;
    ASSERT_TRUE(copied.load_resource_request.has_value());
    ASSERT_EQ(copied.load_resource_request->final_disk_cost, 4);

    copied.load_resource_request.reset();
    ASSERT_FALSE(copied.load_resource_request.has_value());
    ASSERT_TRUE(loadIndexInfo.load_resource_request.has_value());
}

#ifdef BUILD_DISK_ANN
TEST(IndexLoadTest, DiskAnnIdMapMmapEstimateChargesDiskCost) {
    constexpr uint64_t kIndexSize = 1024UL * 1024 * 1024;
    constexpr int64_t kNumRows = 1025;
    constexpr uint64_t kIdMapMmapBytes =
        static_cast<uint64_t>(kNumRows) * sizeof(int32_t);

    auto make_load_info = [] {
        milvus::segcore::LoadIndexInfo loadIndexInfo{};
        loadIndexInfo.collection_id = 1;
        loadIndexInfo.partition_id = 2;
        loadIndexInfo.segment_id = 3;
        loadIndexInfo.field_id = 4;
        loadIndexInfo.field_type = milvus::DataType::VECTOR_FLOAT;
        loadIndexInfo.element_type = milvus::DataType::NONE;
        loadIndexInfo.enable_mmap = false;
        loadIndexInfo.index_id = 5;
        loadIndexInfo.index_build_id = 6;
        loadIndexInfo.index_version = 1;
        loadIndexInfo.index_params = {
            {"index_type", "DISKANN"},
            {"metric_type", "L2"},
            {"nlist", "1024"},
        };
        loadIndexInfo.index_files = {"/tmp/index/1"};
        loadIndexInfo.index = nullptr;
        loadIndexInfo.uri = "";
        loadIndexInfo.index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber();
        loadIndexInfo.index_size = kIndexSize;
        loadIndexInfo.num_rows = kNumRows;
        return loadIndexInfo;
    };

    auto baseline_info = make_load_info();
    auto baseline = EstimateLoadIndexResourceChecked(&baseline_info);

    auto i2o_info = make_load_info();
    i2o_info.index_params[milvus::index::ENABLE_MMAP_I2O_MAP] = "true";
    auto i2o = EstimateLoadIndexResourceChecked(&i2o_info);
    ASSERT_EQ(i2o.final_disk_cost, baseline.final_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(i2o.max_disk_cost, baseline.max_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(i2o.final_memory_cost, baseline.final_memory_cost);
    ASSERT_EQ(i2o.max_memory_cost, baseline.max_memory_cost);

    auto o2i_info = make_load_info();
    o2i_info.index_params[milvus::index::ENABLE_MMAP_O2I_MAP] = "true";
    auto o2i = EstimateLoadIndexResourceChecked(&o2i_info);
    ASSERT_EQ(o2i.final_disk_cost, baseline.final_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(o2i.max_disk_cost, baseline.max_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(o2i.final_memory_cost, baseline.final_memory_cost);
    ASSERT_EQ(o2i.max_memory_cost, baseline.max_memory_cost);

    auto both_info = make_load_info();
    both_info.index_params[milvus::index::ENABLE_MMAP_I2O_MAP] = "true";
    both_info.index_params[milvus::index::ENABLE_MMAP_O2I_MAP] = "true";
    auto both = EstimateLoadIndexResourceChecked(&both_info);
    ASSERT_EQ(both.final_disk_cost, baseline.final_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(both.max_disk_cost, baseline.max_disk_cost + kIdMapMmapBytes);
    ASSERT_EQ(both.final_memory_cost, baseline.final_memory_cost);
    ASSERT_EQ(both.max_memory_cost, baseline.max_memory_cost);
}
#endif

TEST(IndexLoadTest, SegmentAdmissionEstimateDoesNotOpenScalarV3File) {
    constexpr uint64_t kIndexSize = 1024UL * 1024;

    milvus::segcore::LoadIndexInfo loadIndexInfo{};
    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = milvus::DataType::INT64;
    loadIndexInfo.element_type = milvus::DataType::NONE;
    loadIndexInfo.enable_mmap = false;
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_params = {
        {"index_type", milvus::index::BITMAP_INDEX_TYPE},
        {milvus::index::SCALAR_INDEX_ENGINE_VERSION, "3"},
    };
    loadIndexInfo.index_files = {"/path/that/must/not/be-opened"};
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = kIndexSize;
    loadIndexInfo.num_rows = 1024;
    loadIndexInfo.schema.set_fieldid(loadIndexInfo.field_id);
    loadIndexInfo.schema.set_data_type(milvus::proto::schema::DataType::Int64);

    auto request = EstimateLoadIndexResourceChecked(&loadIndexInfo);

    EXPECT_EQ(request.final_memory_cost,
              kIndexSize + kScalarIndexFixedResidentBytes);
    EXPECT_EQ(request.final_disk_cost, 0);
    EXPECT_TRUE(request.max_memory_cost >= request.final_memory_cost);
}

TEST(IndexLoadTest, ScalarSortMmapEstimateReservesLegacyAux) {
    constexpr uint64_t kIndexSize = 1024UL * 1024 * 1024;
    constexpr int64_t kNumRows = 1025;
    constexpr uint64_t kValidBitsetBytes = (kNumRows + 7) / 8;
    constexpr uint64_t kLegacyAuxBytes =
        static_cast<uint64_t>(kNumRows) * sizeof(int32_t) + kValidBitsetBytes;

    milvus::segcore::LoadIndexInfo loadIndexInfo{};
    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = milvus::DataType::STRING;
    loadIndexInfo.element_type = milvus::DataType::NONE;
    loadIndexInfo.enable_mmap = true;
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_params = {
        {"index_type", "STL_SORT"},
        {milvus::index::SCALAR_INDEX_ENGINE_VERSION, "3"},
    };
    loadIndexInfo.index_files = {"/tmp/index/1"};
    loadIndexInfo.index = nullptr;
    loadIndexInfo.uri = "";
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = kIndexSize;
    loadIndexInfo.num_rows = kNumRows;

    auto request = EstimateLoadIndexResourceChecked(&loadIndexInfo);
    auto stream_memory_overhead = milvus::storage::EntryStreamMaxTransientBytes(
        kIndexSize,
        milvus::storage::EntryStreamTransientBytes(
            milvus::storage::MaxEntryStreamTaskBytes(), false));

    ASSERT_EQ(request.final_memory_cost,
              kLegacyAuxBytes + kScalarIndexFixedResidentBytes);
    ASSERT_EQ(request.final_disk_cost, kIndexSize);
    ASSERT_EQ(request.max_memory_cost,
              kLegacyAuxBytes + kScalarIndexFixedResidentBytes +
                  stream_memory_overhead);
    ASSERT_EQ(request.max_disk_cost, kIndexSize);
    ASSERT_TRUE(request.has_raw_data);
}

TEST(IndexLoadTest, ScalarSortMemoryEstimateReservesLegacyAux) {
    constexpr uint64_t kIndexSize = 1024UL * 1024 * 1024;
    constexpr int64_t kNumRows = 1025;
    constexpr uint64_t kValidBitsetBytes = (kNumRows + 7) / 8;
    constexpr uint64_t kLegacyAuxBytes =
        static_cast<uint64_t>(kNumRows) * sizeof(int32_t) + kValidBitsetBytes;

    milvus::segcore::LoadIndexInfo loadIndexInfo{};
    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = milvus::DataType::INT64;
    loadIndexInfo.element_type = milvus::DataType::NONE;
    loadIndexInfo.enable_mmap = false;
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_params = {
        {"index_type", "STL_SORT"},
        {milvus::index::SCALAR_INDEX_ENGINE_VERSION, "3"},
    };
    loadIndexInfo.index_files = {"/tmp/index/1"};
    loadIndexInfo.index = nullptr;
    loadIndexInfo.uri = "";
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = kIndexSize;
    loadIndexInfo.num_rows = kNumRows;

    auto request = EstimateLoadIndexResourceChecked(&loadIndexInfo);
    auto stream_memory_overhead = milvus::storage::EntryStreamMaxTransientBytes(
        kIndexSize,
        milvus::storage::EntryStreamTransientBytes(
            milvus::storage::MaxEntryStreamTaskBytes(), false));

    ASSERT_EQ(request.final_memory_cost,
              kIndexSize + kLegacyAuxBytes + kScalarIndexFixedResidentBytes);
    ASSERT_EQ(request.final_disk_cost, 0);
    ASSERT_EQ(request.max_memory_cost,
              kIndexSize + kLegacyAuxBytes + kScalarIndexFixedResidentBytes +
                  stream_memory_overhead);
    ASSERT_EQ(request.max_disk_cost, 0);
    ASSERT_TRUE(request.has_raw_data);
}

TEST(IndexLoadTest, MarisaMmapEstimateReservesLegacyCsrFallback) {
    constexpr uint64_t kIndexSize = 1024UL * 1024 * 1024;
    constexpr int64_t kNumRows = 1025;
    constexpr uint64_t kLegacyCsrResidentBytes =
        (2 * static_cast<uint64_t>(kNumRows) + 1) * sizeof(uint32_t);
    constexpr uint64_t kLegacyCsrPeakBytes =
        (3 * static_cast<uint64_t>(kNumRows) + 1) * sizeof(uint32_t);

    milvus::segcore::LoadIndexInfo loadIndexInfo{};
    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = milvus::DataType::STRING;
    loadIndexInfo.element_type = milvus::DataType::NONE;
    loadIndexInfo.enable_mmap = true;
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_params = {
        {"index_type", "TRIE"},
        {milvus::index::SCALAR_INDEX_ENGINE_VERSION, "3"},
    };
    loadIndexInfo.index_files = {"/tmp/index/1"};
    loadIndexInfo.index = nullptr;
    loadIndexInfo.uri = "";
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = kIndexSize;
    loadIndexInfo.num_rows = kNumRows;

    auto request = EstimateLoadIndexResourceChecked(&loadIndexInfo);
    auto stream_memory_overhead = milvus::storage::EntryStreamMaxTransientBytes(
        kIndexSize,
        milvus::storage::EntryStreamTransientBytes(
            milvus::storage::MaxEntryStreamTaskBytes(), false));

    ASSERT_EQ(request.final_memory_cost,
              kLegacyCsrResidentBytes + kScalarIndexFixedResidentBytes);
    ASSERT_EQ(request.final_disk_cost, kIndexSize);
    ASSERT_EQ(request.max_memory_cost,
              kLegacyCsrPeakBytes + kScalarIndexFixedResidentBytes +
                  stream_memory_overhead);
    ASSERT_EQ(request.max_disk_cost, kIndexSize);
    ASSERT_TRUE(request.has_raw_data);
}

// Test that warmup policy is kept in index_params and passed to Knowhere
TEST(IndexLoadWarmupTest, WarmupPolicyKeptInIndexParams) {
    milvus::segcore::LoadIndexInfo loadIndexInfo{};

    loadIndexInfo.collection_id = 1;
    loadIndexInfo.partition_id = 2;
    loadIndexInfo.segment_id = 3;
    loadIndexInfo.field_id = 4;
    loadIndexInfo.field_type = milvus::DataType::VECTOR_FLOAT;
    loadIndexInfo.enable_mmap = false;
    loadIndexInfo.mmap_dir_path = "/tmp/mmap";
    loadIndexInfo.index_id = 5;
    loadIndexInfo.index_build_id = 6;
    loadIndexInfo.index_version = 1;
    loadIndexInfo.index_files = {"/tmp/index/1"};
    loadIndexInfo.index = nullptr;
    loadIndexInfo.uri = "";
    loadIndexInfo.index_engine_version =
        knowhere::Version::GetCurrentVersion().VersionNumber();
    loadIndexInfo.index_size = 1024 * 1024;

    // Set warmup in index_params
    loadIndexInfo.index_params["index_type"] = "HNSW";
    loadIndexInfo.index_params["metric_type"] = "L2";
    loadIndexInfo.index_params["warmup"] = "sync";

    // Verify warmup is in index_params before any processing
    ASSERT_TRUE(loadIndexInfo.index_params.find("warmup") !=
                loadIndexInfo.index_params.end());
    ASSERT_EQ(loadIndexInfo.index_params["warmup"], "sync");

    // Also verify warmup_policy field can be set
    loadIndexInfo.warmup_policy = "sync";
    ASSERT_EQ(loadIndexInfo.warmup_policy, "sync");

    // Test with disable value
    loadIndexInfo.index_params["warmup"] = "disable";
    loadIndexInfo.warmup_policy = "disable";
    ASSERT_EQ(loadIndexInfo.index_params["warmup"], "disable");
    ASSERT_EQ(loadIndexInfo.warmup_policy, "disable");
}
