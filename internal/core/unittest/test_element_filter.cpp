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

#include <arrow/api.h>
#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>
#include <stddef.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "common/StructElementOffsets.h"
#include "common/IndexMeta.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "common/VectorArray.h"
#include "common/TracerBase.h"
#include "common/Types.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "exec/Task.h"
#include "common/ElementFilterIterator.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/operator/IterativeElementFilterNode.h"
#include "exec/operator/ElementFilterBitsNode.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/UnaryExpr.h"
#include "gtest/gtest.h"
#include "index/Families.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/Meta.h"
#include "indexbuilder/VectorBuildMaterializer.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/operands.h"
#include "knowhere/version.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "query/Plan.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "segcore/Collection.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "segcore/arrow_field_utils.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/FileManager.h"
#include "test_utils/DataGen.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/skip_metrics_test_utils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"
#include "test_utils/ManifestTestUtil.h"
#include "common/Common.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

// Test parameter: <use_hints, load_index, element_type, metric_type, dim>
using ElementFilterSealedParam =
    std::tuple<bool, bool, DataType, std::string, int>;

class ElementFilterSealed
    : public ::testing::TestWithParam<ElementFilterSealedParam> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);
    }
    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    bool
    use_hints() const {
        return std::get<0>(GetParam());
    }
    bool
    load_index() const {
        return std::get<1>(GetParam());
    }
    DataType
    element_type() const {
        return std::get<2>(GetParam());
    }
    std::string
    metric_type() const {
        return std::get<3>(GetParam());
    }
    int
    vec_dim() const {
        return std::get<4>(GetParam());
    }

    // Create placeholder group with element_level = true for element-level search
    // Uses regular vector types (not EmbList), as query is single embedding per query
    proto::common::PlaceholderGroup
    CreatePlaceholderGroupForType(int num_queries, int dim, int seed) {
        if (element_type() == DataType::VECTOR_BINARY) {
            return CreatePlaceholderGroup<milvus::BinaryVector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_FLOAT16) {
            return CreatePlaceholderGroup<milvus::Float16Vector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_BFLOAT16) {
            return CreatePlaceholderGroup<milvus::BFloat16Vector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_INT8) {
            return CreatePlaceholderGroup<milvus::Int8Vector>(
                num_queries, dim, seed, true);
        } else {
            // VECTOR_FLOAT
            return CreatePlaceholderGroup<milvus::FloatVector>(
                num_queries, dim, seed, true);
        }
    }

 private:
    int64_t saved_batch_size_;
};

TEST_P(ElementFilterSealed, RangeExpr) {
    bool with_hints = use_hints();
    bool with_load_index = load_index();
    DataType elem_type = element_type();
    std::string metric = metric_type();
    int dim = vec_dim();

    // Step 1: Prepare schema with array field
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", elem_type, dim, metric);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    // Step 2: Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Step 3: Create sealed segment with field data
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Step 4: Load vector index for element-level search
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);

    // Flatten vector data and build index based on element type
    std::optional<BuiltTestIndex> built_index;
    std::string actual_metric;

    if (elem_type == DataType::VECTOR_FLOAT) {
        std::vector<float> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& float_vec = array_vec_values[i].float_vector().data();
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = float_vec[j];
            }
        }
        built_index = GenVecIndexing(N * array_len,
                                     dim,
                                     vector_data.data(),
                                     knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_FLOAT16) {
        std::vector<knowhere::fp16> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& fp16_data = array_vec_values[i].float16_vector();
            const knowhere::fp16* src =
                reinterpret_cast<const knowhere::fp16*>(fp16_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingFloat16(N * array_len,
                                            dim,
                                            vector_data.data(),
                                            knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_BFLOAT16) {
        std::vector<knowhere::bf16> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& bf16_data = array_vec_values[i].bfloat16_vector();
            const knowhere::bf16* src =
                reinterpret_cast<const knowhere::bf16*>(bf16_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingBFloat16(N * array_len,
                                             dim,
                                             vector_data.data(),
                                             knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_INT8) {
        std::vector<int8_t> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& int8_data = array_vec_values[i].int8_vector();
            const int8_t* src =
                reinterpret_cast<const int8_t*>(int8_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingInt8(N * array_len,
                                         dim,
                                         vector_data.data(),
                                         knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_BINARY) {
        int byte_dim = (dim + 7) / 8;
        std::vector<uint8_t> vector_data(byte_dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& bin_data = array_vec_values[i].binary_vector();
            const uint8_t* src =
                reinterpret_cast<const uint8_t*>(bin_data.data());
            for (int j = 0; j < array_len * byte_dim; j++) {
                vector_data[i * array_len * byte_dim + j] = src[j];
            }
        }
        built_index =
            GenVecIndexingBinary(N * array_len,
                                 dim,
                                 vector_data.data(),
                                 knowhere::IndexEnum::INDEX_FAISS_BIN_IDMAP);
        actual_metric = knowhere::metric::HAMMING;
    }

    auto& indexing = built_index.value();
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = actual_metric;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = elem_type;
    if (with_load_index) {
        segment->LoadIndex(load_index_info);
    }

    int topK = 5;

    // Step 5: Test with element-level filter
    // Query: Search array elements, filter by element_value in (100, 400)
    for (bool with_predicate : {false, true}) {
        ScopedSchemaHandle handle(*schema);

        // Build search params with optional hints
        std::string search_params =
            with_hints ? R"({"ef": 50, "hints": "iterative_filter"})"
                       : R"({"ef": 50})";

        std::string base_filter =
            "element_filter(structA, 400 > $[price_array] > 100)";
        std::string expr =
            with_predicate ? "id % 2 == 0 && " + base_filter : base_filter;

        auto plan_bytes = handle.ParseSearch(
            expr, "structA[array_vec]", topK, metric, search_params, 3);

        auto plan = CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_NE(plan, nullptr);

        auto num_queries = 1;
        auto seed = 1024;
        auto ph_group_raw =
            CreatePlaceholderGroupForType(num_queries, dim, seed);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        auto search_result =
            segment->Search(plan.get(), ph_group.get(), 1L << 63);

        // Verify results
        ASSERT_NE(search_result, nullptr);

        // In element-level mode, results should be element indices, not doc
        // offsets
        ASSERT_TRUE(search_result->element_level_);
        ASSERT_FALSE(search_result->element_indices_.empty());
        // Also check seg_offsets_ which stores the doc IDs
        ASSERT_FALSE(search_result->seg_offsets_.empty());
        ASSERT_EQ(search_result->element_indices_.size(),
                  search_result->seg_offsets_.size());

        // Should have topK results per query
        ASSERT_LE(search_result->element_indices_.size(),
                  static_cast<size_t>(topK * num_queries));

        for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
            int64_t doc_id = search_result->seg_offsets_[i];
            int32_t elem_idx = search_result->element_indices_[i];

            // Verify the doc_id satisfies the predicate (id % 2 == 0) only
            // when predicate is enabled
            if (with_predicate) {
                ASSERT_EQ(doc_id % 2, 0) << "Result doc_id " << doc_id
                                         << " should satisfy (id % 2 == 0)";
            }

            // Verify element value is in range (100, 400)
            // Element value = doc_id * array_len + elem_idx + 1
            int element_value = doc_id * array_len + elem_idx + 1;
            ASSERT_GT(element_value, 100)
                << "Element value " << element_value << " should be > 100";
            ASSERT_LT(element_value, 400)
                << "Element value " << element_value << " should be < 400";
        }

        // Verify distances are sorted (ascending for L2)
        for (size_t i = 1; i < search_result->distances_.size(); ++i) {
            ASSERT_LE(search_result->distances_[i - 1],
                      search_result->distances_[i])
                << "Distances should be sorted in ascending order";
        }
    }
}

TEST_P(ElementFilterSealed, UnaryExpr) {
    bool with_hints = use_hints();
    bool with_load_index = load_index();
    DataType elem_type = element_type();
    std::string metric = metric_type();
    int dim = vec_dim();

    // Step 1: Prepare schema with array field
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", elem_type, dim, metric);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    // Step 2: Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Step 3: Create sealed segment with field data
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Step 4: Load vector index for element-level search
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);

    // Flatten vector data and build index based on element type
    std::optional<BuiltTestIndex> built_index;
    std::string actual_metric;

    if (elem_type == DataType::VECTOR_FLOAT) {
        std::vector<float> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& float_vec = array_vec_values[i].float_vector().data();
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = float_vec[j];
            }
        }
        built_index = GenVecIndexing(N * array_len,
                                     dim,
                                     vector_data.data(),
                                     knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_FLOAT16) {
        std::vector<knowhere::fp16> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& fp16_data = array_vec_values[i].float16_vector();
            const knowhere::fp16* src =
                reinterpret_cast<const knowhere::fp16*>(fp16_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingFloat16(N * array_len,
                                            dim,
                                            vector_data.data(),
                                            knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_BFLOAT16) {
        std::vector<knowhere::bf16> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& bf16_data = array_vec_values[i].bfloat16_vector();
            const knowhere::bf16* src =
                reinterpret_cast<const knowhere::bf16*>(bf16_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingBFloat16(N * array_len,
                                             dim,
                                             vector_data.data(),
                                             knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_INT8) {
        std::vector<int8_t> vector_data(dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& int8_data = array_vec_values[i].int8_vector();
            const int8_t* src =
                reinterpret_cast<const int8_t*>(int8_data.data());
            for (int j = 0; j < array_len * dim; j++) {
                vector_data[i * array_len * dim + j] = src[j];
            }
        }
        built_index = GenVecIndexingInt8(N * array_len,
                                         dim,
                                         vector_data.data(),
                                         knowhere::IndexEnum::INDEX_HNSW);
        actual_metric = knowhere::metric::L2;
    } else if (elem_type == DataType::VECTOR_BINARY) {
        int byte_dim = (dim + 7) / 8;
        std::vector<uint8_t> vector_data(byte_dim * N * array_len);
        for (size_t i = 0; i < N; i++) {
            const auto& bin_data = array_vec_values[i].binary_vector();
            const uint8_t* src =
                reinterpret_cast<const uint8_t*>(bin_data.data());
            for (int j = 0; j < array_len * byte_dim; j++) {
                vector_data[i * array_len * byte_dim + j] = src[j];
            }
        }
        built_index =
            GenVecIndexingBinary(N * array_len,
                                 dim,
                                 vector_data.data(),
                                 knowhere::IndexEnum::INDEX_FAISS_BIN_IDMAP);
        actual_metric = knowhere::metric::HAMMING;
    }

    auto& indexing = built_index.value();
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = actual_metric;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = elem_type;
    if (with_load_index) {
        segment->LoadIndex(load_index_info);
    }

    int topK = 5;

    // Step 5: Test with element-level filter
    // Query: Search array elements, filter by element_value > 10
    for (bool with_predicate : {false, true}) {
        ScopedSchemaHandle handle(*schema);

        // Build search params with optional hints
        std::string search_params =
            with_hints ? R"({"ef": 50, "hints": "iterative_filter"})"
                       : R"({"ef": 50})";

        std::string base_filter =
            "element_filter(structA, $[price_array] > 10)";
        std::string expr =
            with_predicate ? "id % 2 == 0 && " + base_filter : base_filter;

        auto plan_bytes = handle.ParseSearch(
            expr, "structA[array_vec]", topK, metric, search_params, 3);

        auto plan = CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_NE(plan, nullptr);

        auto num_queries = 1;
        auto seed = 1024;
        auto ph_group_raw =
            CreatePlaceholderGroupForType(num_queries, dim, seed);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        auto search_result =
            segment->Search(plan.get(), ph_group.get(), 1L << 63);

        // Verify results
        ASSERT_NE(search_result, nullptr);

        // In element-level mode, results should be element indices, not doc
        // offsets
        ASSERT_TRUE(search_result->element_level_);
        ASSERT_FALSE(search_result->element_indices_.empty());
        ASSERT_FALSE(search_result->seg_offsets_.empty());
        ASSERT_EQ(search_result->element_indices_.size(),
                  search_result->seg_offsets_.size());

        ASSERT_LE(search_result->element_indices_.size(),
                  static_cast<size_t>(topK * num_queries));

        // Verify distances are sorted
        for (size_t i = 1; i < search_result->distances_.size(); ++i) {
            ASSERT_LE(search_result->distances_[i - 1],
                      search_result->distances_[i])
                << "Distances should be sorted in ascending order";
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    ElementFilter,
    ElementFilterSealed,
    ::testing::Values(
        // FloatVector with L2
        std::make_tuple(false, false, DataType::VECTOR_FLOAT, "L2", 4),
        std::make_tuple(false, true, DataType::VECTOR_FLOAT, "L2", 4),
        std::make_tuple(true, false, DataType::VECTOR_FLOAT, "L2", 4),
        std::make_tuple(true, true, DataType::VECTOR_FLOAT, "L2", 4),
        // Float16Vector with L2
        std::make_tuple(false, true, DataType::VECTOR_FLOAT16, "L2", 4),
        std::make_tuple(true, true, DataType::VECTOR_FLOAT16, "L2", 4),
        // BFloat16Vector with L2
        std::make_tuple(false, true, DataType::VECTOR_BFLOAT16, "L2", 4),
        std::make_tuple(true, true, DataType::VECTOR_BFLOAT16, "L2", 4),
        // Int8Vector with L2
        std::make_tuple(false, true, DataType::VECTOR_INT8, "L2", 4),
        std::make_tuple(true, true, DataType::VECTOR_INT8, "L2", 4),
        // BinaryVector with HAMMING (no hints - BIN_FLAT doesn't support iterative filter)
        std::make_tuple(false, true, DataType::VECTOR_BINARY, "HAMMING", 32)),
    [](const ::testing::TestParamInfo<ElementFilterSealedParam>& info) {
        bool with_hints = std::get<0>(info.param);
        bool with_load_index = std::get<1>(info.param);
        DataType elem_type = std::get<2>(info.param);
        std::string metric = std::get<3>(info.param);

        std::string type_name;
        switch (elem_type) {
            case DataType::VECTOR_FLOAT:
                type_name = "Float";
                break;
            case DataType::VECTOR_FLOAT16:
                type_name = "Float16";
                break;
            case DataType::VECTOR_BFLOAT16:
                type_name = "BFloat16";
                break;
            case DataType::VECTOR_INT8:
                type_name = "Int8";
                break;
            case DataType::VECTOR_BINARY:
                type_name = "Binary";
                break;
            default:
                type_name = "Unknown";
        }

        std::string name = type_name + "_" + metric;
        name += with_hints ? "_WithHints" : "_NoHints";
        name += with_load_index ? "_WithIndex" : "_NoIndex";
        return name;
    });

TEST(ElementFilter, GrowingSegmentStructElementOffsets) {
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 10000;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.SharedRaw());

    auto growing_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_impl, nullptr);

    // Both fields should share the same StructElementOffsets
    auto offsets_vec = growing_impl->GetStructElementOffsets(vec_fid);
    auto offsets_int = growing_impl->GetStructElementOffsets(int_array_fid);
    ASSERT_NE(offsets_vec, nullptr);
    ASSERT_NE(offsets_int, nullptr);

    // Should point to the same object (shared)
    ASSERT_EQ(offsets_vec, offsets_int)
        << "Fields in same struct should share StructElementOffsets";

    // Verify counts
    ASSERT_EQ(offsets_vec->GetRowCount(), N)
        << "Should have " << N << " documents";
    ASSERT_EQ(offsets_vec->GetTotalElementCount(), N * array_len)
        << "Should have " << N * array_len << " total elements";

    for (int64_t doc_id = 0; doc_id < N; ++doc_id) {
        for (int32_t elem_idx = 0; elem_idx < array_len; ++elem_idx) {
            int64_t elem_id = doc_id * array_len + elem_idx;
            auto [mapped_doc, mapped_idx] =
                offsets_vec->ElementIDToRowID(elem_id);

            ASSERT_EQ(mapped_doc, doc_id)
                << "Element " << elem_id << " should map to doc " << doc_id;
            ASSERT_EQ(mapped_idx, elem_idx)
                << "Element " << elem_id << " should have index " << elem_idx;
        }
    }
}

TEST(ElementFilter, GrowingSegmentOutOfOrderInsert) {
    // Test out-of-order Insert handling in StructElementOffsetsGrowing
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    int array_len = 3;

    // Create growing segment
    auto segment = CreateGrowingSegment(schema, empty_index_meta);

    // Simulate out-of-order inserts
    // Insert docs [10-19], [0-9], [20-29]
    auto gen_batch = [&](int64_t start, int64_t count) {
        auto batch = DataGen(schema, count, 42 + start, start, 1, array_len);

        // Customize int_array data
        for (int i = 0; i < batch.raw_->fields_data_size(); i++) {
            auto* field_data = batch.raw_->mutable_fields_data(i);
            if (field_data->field_id() == int_array_fid.get()) {
                field_data->mutable_scalars()
                    ->mutable_array_data()
                    ->mutable_data()
                    ->Clear();

                for (int row = 0; row < count; row++) {
                    int64_t global_row = start + row;
                    auto* array_data = field_data->mutable_scalars()
                                           ->mutable_array_data()
                                           ->mutable_data()
                                           ->Add();

                    for (int elem = 0; elem < array_len; elem++) {
                        int value = global_row * array_len + elem + 1;
                        array_data->mutable_int_data()->mutable_data()->Add(
                            value);
                    }
                }
                break;
            }
        }

        return batch;
    };

    // Insert batch 2 first (docs 10-19) - should be cached
    auto batch2 = gen_batch(10, 10);
    segment->PreInsert(10);
    segment->Insert(10,
                    10,
                    batch2.row_ids_.data(),
                    batch2.timestamps_.data(),
                    batch2.SharedRaw());

    // Insert batch 1 (docs 0-9) - should trigger drain of batch 2
    auto batch1 = gen_batch(0, 10);
    segment->PreInsert(10);
    segment->Insert(0,
                    10,
                    batch1.row_ids_.data(),
                    batch1.timestamps_.data(),
                    batch1.SharedRaw());

    // Insert batch 3 (docs 25-34) - should be cached (gap at 20-24)
    auto batch3 = gen_batch(25, 10);
    segment->PreInsert(10);
    segment->Insert(25,
                    10,
                    batch3.row_ids_.data(),
                    batch3.timestamps_.data(),
                    batch3.SharedRaw());

    // Verify StructElementOffsets
    auto growing_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_impl, nullptr);

    auto offsets = growing_impl->GetStructElementOffsets(vec_fid);
    ASSERT_NE(offsets, nullptr);

    // After inserting docs [0-19] (batch3 cached due to gap), committed count
    // should be 20
    ASSERT_EQ(offsets->GetRowCount(), 20)
        << "Should have committed docs 0-19, batch3 cached";
    ASSERT_EQ(offsets->GetTotalElementCount(), 20 * array_len)
        << "Should have 20 docs worth of elements";

    // Verify mapping for committed docs
    for (int64_t doc_id = 0; doc_id < 20; ++doc_id) {
        for (int32_t elem_idx = 0; elem_idx < array_len; ++elem_idx) {
            int64_t elem_id = doc_id * array_len + elem_idx;
            auto [mapped_doc, mapped_idx] = offsets->ElementIDToRowID(elem_id);

            ASSERT_EQ(mapped_doc, doc_id)
                << "Element " << elem_id << " should map to doc " << doc_id;
            ASSERT_EQ(mapped_idx, elem_idx);
        }
    }
}

TEST(ElementFilter, MultiQueryCollectResults) {
    // Test CollectResults with nq > 1 to cover per-query loop
    auto saved_batch_size = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Build and load vector index
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (size_t i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }
    auto indexing = GenVecIndexing(N * array_len,
                                   dim,
                                   vector_data.data(),
                                   knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    int topK = 5;
    int num_queries = 3;

    // Test with_predicate=false to exercise CollectResults with nq > 1
    ScopedSchemaHandle handle(*schema);
    std::string search_params = R"({"ef": 50, "hints": "iterative_filter"})";
    std::string expr = "element_filter(structA, 400 > $[price_array] > 100)";

    auto plan_bytes = handle.ParseSearch(
        expr, "structA[array_vec]", topK, "L2", search_params, 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->element_level_);

    // Result arrays should have nq * topK slots
    ASSERT_EQ(search_result->seg_offsets_.size(), num_queries * topK);
    ASSERT_EQ(search_result->distances_.size(), num_queries * topK);
    ASSERT_EQ(search_result->element_indices_.size(), num_queries * topK);

    // Verify each query's results independently
    for (int q = 0; q < num_queries; q++) {
        int base_idx = q * topK;

        // Count valid results for this query
        int valid_count = 0;
        for (int i = 0; i < topK; i++) {
            if (search_result->seg_offsets_[base_idx + i] !=
                INVALID_SEG_OFFSET) {
                valid_count++;
            }
        }
        ASSERT_GT(valid_count, 0)
            << "Query " << q << " should have at least one result";

        // Verify distances are sorted within this query's range
        for (int i = 1; i < valid_count; i++) {
            ASSERT_LE(search_result->distances_[base_idx + i - 1],
                      search_result->distances_[base_idx + i])
                << "Query " << q << ": distances should be sorted";
        }

        // Verify filter correctness for this query
        for (int i = 0; i < valid_count; i++) {
            int64_t doc_id = search_result->seg_offsets_[base_idx + i];
            int32_t elem_idx = search_result->element_indices_[base_idx + i];
            int element_value = doc_id * array_len + elem_idx + 1;
            ASSERT_GT(element_value, 100)
                << "Query " << q << ": element value should be > 100";
            ASSERT_LT(element_value, 400)
                << "Query " << q << ": element value should be < 400";
        }
    }

    EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
}

TEST(ElementFilter, CollectResultsWithCosineMetric) {
    // Test CollectResults with large_is_better=true (COSINE metric)
    milvus::test::ExprBatchSizeGuard batch_size_guard(100);

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::COSINE);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();
            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Build and load vector index with COSINE metric
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (size_t i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }
    auto indexing = BuildTestVectorIndex<float>(N * array_len,
                                                dim,
                                                vector_data.data(),
                                                knowhere::IndexEnum::INDEX_HNSW,
                                                knowhere::metric::COSINE);
    const auto* vector_reader =
        dynamic_cast<const index::IVectorReader*>(indexing.get());
    ASSERT_NE(vector_reader, nullptr);
    ASSERT_EQ(vector_reader->Metric(), knowhere::metric::COSINE);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    int topK = 5;

    // with_predicate=false to exercise CollectResults path
    ScopedSchemaHandle handle(*schema);
    std::string search_params = R"({"ef": 50, "hints": "iterative_filter"})";
    std::string expr = "element_filter(structA, 400 > $[price_array] > 100)";

    auto plan_bytes = handle.ParseSearch(
        expr, "structA[array_vec]", topK, "COSINE", search_params, 1);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto ph_group_raw = CreatePlaceholderGroup(1, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->element_level_);

    // Count valid results
    int valid_count = 0;
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        if (search_result->seg_offsets_[i] != INVALID_SEG_OFFSET) {
            valid_count++;
        }
    }
    ASSERT_GT(valid_count, 0);

    // For COSINE (large_is_better), distances should be sorted descending
    for (int i = 1; i < valid_count; i++) {
        ASSERT_GE(search_result->distances_[i - 1],
                  search_result->distances_[i])
            << "COSINE distances should be sorted descending";
    }

    // Verify filter correctness
    for (int i = 0; i < valid_count; i++) {
        int64_t doc_id = search_result->seg_offsets_[i];
        int32_t elem_idx = search_result->element_indices_[i];
        int element_value = doc_id * array_len + elem_idx + 1;
        ASSERT_GT(element_value, 100);
        ASSERT_LT(element_value, 400);
    }
}

// Test parameter for Growing: <use_hints, element_type, metric_type, dim>
using ElementFilterGrowingParam = std::tuple<bool, DataType, std::string, int>;

class ElementFilterGrowing
    : public ::testing::TestWithParam<ElementFilterGrowingParam> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);
    }
    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    bool
    use_hints() const {
        return std::get<0>(GetParam());
    }
    DataType
    element_type() const {
        return std::get<1>(GetParam());
    }
    std::string
    metric_type() const {
        return std::get<2>(GetParam());
    }
    int
    vec_dim() const {
        return std::get<3>(GetParam());
    }

    // Create placeholder group with element_level = true for element-level search
    // Uses regular vector types (not EmbList), as query is single embedding per query
    proto::common::PlaceholderGroup
    CreatePlaceholderGroupForType(int num_queries, int dim, int seed) {
        if (element_type() == DataType::VECTOR_BINARY) {
            return CreatePlaceholderGroup<milvus::BinaryVector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_FLOAT16) {
            return CreatePlaceholderGroup<milvus::Float16Vector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_BFLOAT16) {
            return CreatePlaceholderGroup<milvus::BFloat16Vector>(
                num_queries, dim, seed, true);
        } else if (element_type() == DataType::VECTOR_INT8) {
            return CreatePlaceholderGroup<milvus::Int8Vector>(
                num_queries, dim, seed, true);
        } else {
            // VECTOR_FLOAT
            return CreatePlaceholderGroup<milvus::FloatVector>(
                num_queries, dim, seed, true);
        }
    }

 private:
    int64_t saved_batch_size_;
};

TEST_P(ElementFilterGrowing, RangeExpr) {
    bool with_hints = use_hints();
    DataType elem_type = element_type();
    std::string metric = metric_type();
    int dim = vec_dim();

    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", elem_type, dim, metric);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    // Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Create growing segment and insert data
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.SharedRaw());

    // Verify StructElementOffsets was built
    auto growing_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_impl, nullptr);
    auto offsets = growing_impl->GetStructElementOffsets(vec_fid);
    ASSERT_NE(offsets, nullptr);
    ASSERT_EQ(offsets->GetRowCount(), N);
    ASSERT_EQ(offsets->GetTotalElementCount(), N * array_len);

    int topK = 5;

    // Execute element-level search with iterative filter
    // Query: Search array elements where price_array element in range
    // (100, 400)
    for (bool with_predicate : {false, true}) {
        ScopedSchemaHandle handle(*schema);

        // Build search params with optional hints
        std::string search_params =
            with_hints ? R"({"ef": 50, "hints": "iterative_filter"})"
                       : R"({"ef": 50})";

        std::string base_filter =
            "element_filter(structA, 400 > $[price_array] > 100)";
        std::string expr =
            with_predicate ? "id % 2 == 0 && " + base_filter : base_filter;

        auto plan_bytes = handle.ParseSearch(
            expr, "structA[array_vec]", topK, metric, search_params, 3);

        auto plan = CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        ASSERT_NE(plan, nullptr);

        auto num_queries = 1;
        auto seed = 1024;
        auto ph_group_raw =
            CreatePlaceholderGroupForType(num_queries, dim, seed);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

        auto search_result =
            segment->Search(plan.get(), ph_group.get(), 1L << 63);

        // Verify results
        ASSERT_NE(search_result, nullptr);

        ASSERT_TRUE(search_result->element_level_)
            << "Search should be in element-level mode";
        ASSERT_FALSE(search_result->element_indices_.empty())
            << "Should have element indices";
        ASSERT_FALSE(search_result->seg_offsets_.empty())
            << "Should have doc offsets";
        ASSERT_EQ(search_result->element_indices_.size(),
                  search_result->seg_offsets_.size())
            << "Element indices and doc offsets should match in size";

        ASSERT_LE(search_result->element_indices_.size(),
                  static_cast<size_t>(topK * num_queries))
            << "Should not exceed topK results";

        for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
            int64_t doc_id = search_result->seg_offsets_[i];
            int32_t elem_idx = search_result->element_indices_[i];

            // Verify the doc_id satisfies the predicate (id % 2 == 0) only
            // when predicate is enabled
            if (with_predicate) {
                ASSERT_EQ(doc_id % 2, 0) << "Result doc_id " << doc_id
                                         << " should satisfy (id % 2 == 0)";
            }

            ASSERT_GE(elem_idx, 0) << "Element index should be >= 0";
            ASSERT_LT(elem_idx, array_len)
                << "Element index should be < array_len";

            // Verify element value is in range (100, 400)
            int element_value = doc_id * array_len + elem_idx + 1;
            ASSERT_GT(element_value, 100)
                << "Element value " << element_value << " should be > 100";
            ASSERT_LT(element_value, 400)
                << "Element value " << element_value << " should be < 400";
        }

        // Verify distances are sorted
        for (size_t i = 1; i < search_result->distances_.size(); ++i) {
            ASSERT_LE(search_result->distances_[i - 1],
                      search_result->distances_[i])
                << "Distances should be sorted in ascending order";
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    ElementFilter,
    ElementFilterGrowing,
    ::testing::Values(
        // FloatVector with L2
        std::make_tuple(false, DataType::VECTOR_FLOAT, "L2", 4),
        std::make_tuple(true, DataType::VECTOR_FLOAT, "L2", 4),
        // Float16Vector with L2
        std::make_tuple(false, DataType::VECTOR_FLOAT16, "L2", 4),
        std::make_tuple(true, DataType::VECTOR_FLOAT16, "L2", 4),
        // BFloat16Vector with L2
        std::make_tuple(false, DataType::VECTOR_BFLOAT16, "L2", 4),
        std::make_tuple(true, DataType::VECTOR_BFLOAT16, "L2", 4),
        // Int8Vector with L2
        std::make_tuple(false, DataType::VECTOR_INT8, "L2", 4),
        std::make_tuple(true, DataType::VECTOR_INT8, "L2", 4),
        // BinaryVector with HAMMING (no hints - brute force doesn't support iterative filter for binary)
        std::make_tuple(false, DataType::VECTOR_BINARY, "HAMMING", 32)),
    [](const ::testing::TestParamInfo<ElementFilterGrowingParam>& info) {
        bool with_hints = std::get<0>(info.param);
        DataType elem_type = std::get<1>(info.param);
        std::string metric = std::get<2>(info.param);

        std::string type_name;
        switch (elem_type) {
            case DataType::VECTOR_FLOAT:
                type_name = "Float";
                break;
            case DataType::VECTOR_FLOAT16:
                type_name = "Float16";
                break;
            case DataType::VECTOR_BFLOAT16:
                type_name = "BFloat16";
                break;
            case DataType::VECTOR_INT8:
                type_name = "Int8";
                break;
            case DataType::VECTOR_BINARY:
                type_name = "Binary";
                break;
            default:
                type_name = "Unknown";
        }

        std::string name = type_name + "_" + metric;
        name += with_hints ? "_WithHints" : "_NoHints";
        return name;
    });

class ElementFilterRetrieve
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);
    }
    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    bool
    is_sealed() const {
        return std::get<0>(GetParam());
    }
    bool
    use_predicate() const {
        return std::get<1>(GetParam());
    }

 private:
    int64_t saved_batch_size_;
};

TEST_P(ElementFilterRetrieve, RangeExpr) {
    bool with_sealed = is_sealed();
    bool with_predicate = use_predicate();

    // Step 1: Prepare schema with array field
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 10000;
    int array_len = 3;

    // Step 2: Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Step 3: Create segment (sealed or growing)
    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    // Step 4: Build retrieve plan with element-level filter
    // Query: Retrieve docs where price_array element % 3 == 2
    // Data: element_value = doc_id * 3 + elem_idx + 1
    // When elem_idx=1: value = doc_id*3 + 2, so value % 3 == 2
    // This ensures only elem_idx=1 matches for each doc
    {
        proto::plan::PlanNode plan_node;

        // Set up query (not predicates at top level!)
        auto* query = plan_node.mutable_query();
        query->set_is_count(false);
        query->set_limit(100);

        // Build element filter expression under query.predicates
        auto* expr = query->mutable_predicates();
        auto* element_filter = expr->mutable_element_filter_expr();
        element_filter->set_struct_name("structA");

        // Element expression: price_array element % 3 == 2
        auto* element_expr = element_filter->mutable_element_expr();
        auto* arith_expr =
            element_expr->mutable_binary_arith_op_eval_range_expr();

        auto* column_info = arith_expr->mutable_column_info();
        column_info->set_field_id(int_array_fid.get());
        column_info->set_data_type(proto::schema::DataType::Int32);
        column_info->set_element_type(proto::schema::DataType::Int32);
        column_info->set_is_element_level(true);

        arith_expr->set_arith_op(proto::plan::ArithOpType::Mod);
        arith_expr->mutable_right_operand()->set_int64_val(3);
        arith_expr->set_op(proto::plan::OpType::Equal);
        arith_expr->mutable_value()->set_int64_val(2);

        // Add predicate if needed (doc-level filter: id % 2 == 0)
        if (with_predicate) {
            auto* predicate = element_filter->mutable_predicate();
            auto* arith_expr =
                predicate->mutable_binary_arith_op_eval_range_expr();

            auto* pred_column = arith_expr->mutable_column_info();
            pred_column->set_field_id(int64_fid.get());
            pred_column->set_data_type(proto::schema::DataType::Int64);

            arith_expr->set_arith_op(proto::plan::ArithOpType::Mod);
            arith_expr->mutable_right_operand()->set_int64_val(2);
            arith_expr->set_op(proto::plan::OpType::Equal);
            arith_expr->mutable_value()->set_int64_val(0);
        }

        // Add output fields
        plan_node.add_output_field_ids(int64_fid.get());
        plan_node.add_output_field_ids(int_array_fid.get());

        auto parser = ProtoParser(schema);
        auto plan = parser.CreateRetrievePlan(plan_node);

        // Step 5: Execute Retrieve
        int64_t limit = 100;  // Retrieve top 100 element matches
        auto retrieve_results = segment->Retrieve(nullptr,
                                                  plan.get(),
                                                  1L << 63,
                                                  INT64_MAX,
                                                  false,
                                                  folly::CancellationToken(),
                                                  0,
                                                  0);

        // Step 6: Verify results
        ASSERT_NE(retrieve_results, nullptr);

        // Verify element-level flag is set
        ASSERT_TRUE(retrieve_results->element_level())
            << "Retrieve should be in element-level mode";

        // Verify element_indices are populated
        ASSERT_GT(retrieve_results->element_indices_size(), 0)
            << "Should have element indices in element-level retrieve";

        // Verify element_indices match offset size (each doc has its own
        // indices list)
        ASSERT_EQ(retrieve_results->element_indices_size(),
                  retrieve_results->offset_size())
            << "Element indices and offsets should have same size";

        std::cout << "Element-level Retrieve returned "
                  << retrieve_results->offset_size() << " unique docs"
                  << std::endl;

        // Verify each result
        int total_elements = 0;
        for (int i = 0; i < retrieve_results->offset_size(); i++) {
            int64_t doc_id = retrieve_results->offset(i);
            const auto& elem_indices = retrieve_results->element_indices(i);

            // Verify the doc_id satisfies the predicate (id % 2 == 0) only when
            // predicate is enabled
            if (with_predicate) {
                ASSERT_EQ(doc_id % 2, 0) << "Result doc_id " << doc_id
                                         << " should satisfy (id % 2 == 0)";
            }

            // Verify each element_idx in this doc
            // With filter "value % 3 == 2", only elem_idx=1 should match
            // because value = doc_id*3 + elem_idx + 1
            // elem_idx=0: value % 3 = (doc_id*3 + 1) % 3 = 1
            // elem_idx=1: value % 3 = (doc_id*3 + 2) % 3 = 2  <-- matches
            // elem_idx=2: value % 3 = (doc_id*3 + 3) % 3 = 0
            ASSERT_EQ(elem_indices.indices_size(), 1)
                << "Each doc should have exactly one matching element "
                   "(elem_idx=1)";

            int32_t elem_idx = elem_indices.indices(0);

            // Verify element_idx is valid
            ASSERT_EQ(elem_idx, 1)
                << "Only elem_idx=1 should match the filter (value % 3 == 2)";

            // Verify element value satisfies filter: value % 3 == 2
            int element_value = doc_id * array_len + elem_idx + 1;
            ASSERT_EQ(element_value % 3, 2) << "Element value " << element_value
                                            << " should satisfy value % 3 == 2";

            total_elements += elem_indices.indices_size();
        }
        std::cout << "Total matching elements: " << total_elements << std::endl;

        // Verify that total_elements equals number of docs (1 element per doc)
        ASSERT_EQ(total_elements, retrieve_results->offset_size())
            << "Each doc should have exactly 1 matching element";

        // Verify element-level limit enforcement:
        // find_first_n_element counts elements toward limit, not documents.
        // With limit=100 and 1 element per doc, total_elements <= 100.
        ASSERT_LE(total_elements, 100)
            << "Total matching elements should not exceed limit";

        // Verify fields_data contains the output fields
        ASSERT_EQ(retrieve_results->fields_data_size(), 2)
            << "Should have 2 output fields (id, price_array)";
    }
}

TEST_P(ElementFilterRetrieve, UnaryExpr) {
    bool with_sealed = is_sealed();
    bool with_predicate = use_predicate();

    // Step 1: Prepare schema with array field
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 10000;
    int array_len = 3;

    // Step 2: Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Step 3: Create segment (sealed or growing)
    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    // Step 4: Build retrieve plan with element-level filter
    // Query: Retrieve docs where price_array elements > 100
    {
        proto::plan::PlanNode plan_node;

        // Set up query (not predicates at top level!)
        auto* query = plan_node.mutable_query();
        query->set_is_count(false);
        query->set_limit(100);

        // Build element filter expression under query.predicates
        auto* expr = query->mutable_predicates();
        auto* element_filter = expr->mutable_element_filter_expr();
        element_filter->set_struct_name("structA");

        // Element expression: price_array element > 100
        auto* element_expr = element_filter->mutable_element_expr();
        auto* unary_range = element_expr->mutable_unary_range_expr();

        auto* column_info = unary_range->mutable_column_info();
        column_info->set_field_id(int_array_fid.get());
        column_info->set_data_type(proto::schema::DataType::Int32);
        column_info->set_element_type(proto::schema::DataType::Int32);
        column_info->set_is_element_level(true);

        unary_range->set_op(proto::plan::OpType::GreaterThan);
        unary_range->mutable_value()->set_int64_val(100);

        // Add predicate if needed (doc-level filter: id % 2 == 0)
        if (with_predicate) {
            auto* predicate = element_filter->mutable_predicate();
            auto* arith_expr =
                predicate->mutable_binary_arith_op_eval_range_expr();

            auto* pred_column = arith_expr->mutable_column_info();
            pred_column->set_field_id(int64_fid.get());
            pred_column->set_data_type(proto::schema::DataType::Int64);

            arith_expr->set_arith_op(proto::plan::ArithOpType::Mod);
            arith_expr->mutable_right_operand()->set_int64_val(2);
            arith_expr->set_op(proto::plan::OpType::Equal);
            arith_expr->mutable_value()->set_int64_val(0);
        }

        // Add output fields
        plan_node.add_output_field_ids(int64_fid.get());
        plan_node.add_output_field_ids(int_array_fid.get());

        auto parser = ProtoParser(schema);
        auto plan = parser.CreateRetrievePlan(plan_node);

        // Step 5: Execute Retrieve
        int64_t limit = 100;  // Retrieve top 100 element matches
        auto retrieve_results = segment->Retrieve(nullptr,
                                                  plan.get(),
                                                  1L << 63,
                                                  INT64_MAX,
                                                  false,
                                                  folly::CancellationToken(),
                                                  0,
                                                  0);

        // Step 6: Verify results
        ASSERT_NE(retrieve_results, nullptr);

        // Verify element-level flag is set
        ASSERT_TRUE(retrieve_results->element_level())
            << "Retrieve should be in element-level mode";

        // Verify element_indices are populated
        ASSERT_GT(retrieve_results->element_indices_size(), 0)
            << "Should have element indices in element-level retrieve";

        // Verify element_indices match offset size (each doc has its own
        // indices list)
        ASSERT_EQ(retrieve_results->element_indices_size(),
                  retrieve_results->offset_size())
            << "Element indices and offsets should have same size";

        std::cout << "Element-level Retrieve (UnaryExpr) returned "
                  << retrieve_results->offset_size() << " unique docs"
                  << std::endl;

        // Verify each result
        int total_elements = 0;
        for (int i = 0; i < retrieve_results->offset_size(); i++) {
            int64_t doc_id = retrieve_results->offset(i);
            const auto& elem_indices = retrieve_results->element_indices(i);

            // Verify the doc_id satisfies the predicate (id % 2 == 0) only when
            // predicate is enabled
            if (with_predicate) {
                ASSERT_EQ(doc_id % 2, 0) << "Result doc_id " << doc_id
                                         << " should satisfy (id % 2 == 0)";
            }

            // Verify each element_idx in this doc
            ASSERT_GT(elem_indices.indices_size(), 0)
                << "Each doc should have at least one matching element";
            total_elements += elem_indices.indices_size();
            for (int j = 0; j < elem_indices.indices_size(); j++) {
                int32_t elem_idx = elem_indices.indices(j);

                // Verify element_idx is valid
                ASSERT_GE(elem_idx, 0) << "Element index should be >= 0";
                ASSERT_LT(elem_idx, array_len)
                    << "Element index should be < array_len";

                // Verify element value > 100
                // Element value = doc_id * array_len + elem_idx + 1
                int element_value = doc_id * array_len + elem_idx + 1;
                ASSERT_GT(element_value, 100)
                    << "Element value " << element_value << " should be > 100";
            }
        }

        // Verify element-level limit enforcement:
        // find_first_n_element counts elements toward limit, not documents.
        // With limit=100, total matching elements should not exceed 100.
        ASSERT_LE(total_elements, 100)
            << "Total matching elements should not exceed limit";
    }
}

INSTANTIATE_TEST_SUITE_P(
    ElementFilter,
    ElementFilterRetrieve,
    ::testing::Combine(::testing::Bool(),  // with_sealed: true/false
                       ::testing::Bool()   // with_predicate: true/false
                       ),
    [](const ::testing::TestParamInfo<ElementFilterRetrieve::ParamType>& info) {
        bool with_sealed = std::get<0>(info.param);
        bool with_predicate = std::get<1>(info.param);
        std::string name = "";
        name += with_sealed ? "Sealed" : "Growing";
        name += "_";
        name += with_predicate ? "WithPredicate" : "WithoutPredicate";
        return name;
    });

// Discriminator test for the INT8/INT16 stride bug in ArrayView::get_data.
//
// INT8/INT16 array elements are PHYSICALLY stored as int32_t (4-byte stride).
// The element-level query path reads them via ArrayView::get_data<int8_t>/
// <int16_t>(index) inside UnaryElementFuncForArray (see UnaryExpr.h ~L493).
// With the buggy 1-byte (int8) / 2-byte (int16) stride, get_data(index>0)
// reads bytes that belong to element 0 (its high bytes, which are 0 for the
// small positive values below) instead of the real element. The values here
// are chosen so element index 1 ALWAYS satisfies the predicate under the
// correct 4-byte stride, but would read 0 (never satisfying it) under the old
// wrong stride -- making this a true old-vs-new discriminator with VALUE
// comparison, not just a count.
//
// This is the element QUERY path (ArrayView::get_data), distinct from the
// index BUILD path (Array::get_data) exercised by BitmapIndexArrayTest.
template <typename ElemT>
static void
RunElementStrideDiscriminatorCase(DataType elem_type,
                                  proto::schema::DataType proto_elem_type,
                                  int64_t threshold,
                                  bool with_sealed) {
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                     DataType::VECTOR_FLOAT,
                                     dim,
                                     knowhere::metric::L2);
    auto int_array_fid =
        schema->AddDebugArrayField("structA[elem_array]", elem_type, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    const size_t N = 300;
    const int array_len = 4;

    // Per (row, elem_idx) the int32 value physically stored in the proto.
    // All values fit ElemT's range so the get_data narrowing is a no-op and
    // the brute-force below mirrors it exactly.
    auto stored_value = [&](int row, int elem) -> int {
        if (elem_type == DataType::INT8) {
            switch (elem) {
                case 0:
                    return (row % 50) + 10;  // 10..59
                case 1:
                    return (row % 28) + 100;  // 100..127 (>threshold always)
                case 2:
                    return -((row % 40) + 1);  // -40..-1
                default:
                    return (row % 18) + 40;  // 40..57
            }
        } else {
            // INT16: include values outside int8 range to exercise the wider
            // (4-byte) stride distinctly from int8.
            switch (elem) {
                case 0:
                    return (row % 100) * 7 + 200;  // 200..893
                case 1:
                    return (row % 50) * 11 + 3000;  // 3000..3539 (>threshold)
                case 2:
                    return -((row % 60) * 9 + 200);  // negative, large
                default:
                    return (row % 30) * 13 + 500;  // 500..877
            }
        }
    };

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();
            for (int row = 0; row < static_cast<int>(N); row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    array_data->mutable_int_data()->mutable_data()->Add(
                        stored_value(row, elem));
                }
            }
            break;
        }
    }

    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    // Brute-force expected matches: element value (narrowed to ElemT, exactly
    // as ArrayView::get_data<ElemT> does) strictly greater than threshold.
    std::set<std::pair<int64_t, int32_t>> expected;
    int expected_index1_hits = 0;
    for (int row = 0; row < static_cast<int>(N); row++) {
        for (int elem = 0; elem < array_len; elem++) {
            auto v = static_cast<ElemT>(stored_value(row, elem));
            if (static_cast<int64_t>(v) > threshold) {
                expected.emplace(row, elem);
                if (elem == 1) {
                    expected_index1_hits++;
                }
            }
        }
    }
    // Sanity: element index 1 must match for EVERY row. Under the old broken
    // stride, get_data(1) would read 0 and never produce these hits -- so a
    // failure here (or a set mismatch below) pinpoints the stride regression.
    ASSERT_EQ(expected_index1_hits, static_cast<int>(N))
        << "test setup: element index 1 should always satisfy the predicate";

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(N * array_len + 100);  // high enough to return all matches

    auto* expr = query->mutable_predicates();
    auto* element_filter = expr->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    auto* element_expr = element_filter->mutable_element_expr();
    auto* unary_range = element_expr->mutable_unary_range_expr();
    auto* column_info = unary_range->mutable_column_info();
    column_info->set_field_id(int_array_fid.get());
    column_info->set_data_type(proto_elem_type);
    column_info->set_element_type(proto_elem_type);
    column_info->set_is_element_level(true);
    unary_range->set_op(proto::plan::OpType::GreaterThan);
    unary_range->mutable_value()->set_int64_val(threshold);

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    auto retrieve_results = segment->Retrieve(nullptr,
                                              plan.get(),
                                              1L << 63,
                                              INT64_MAX,
                                              false,
                                              folly::CancellationToken(),
                                              0,
                                              0);
    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_TRUE(retrieve_results->element_level());
    ASSERT_EQ(retrieve_results->element_indices_size(),
              retrieve_results->offset_size());

    std::set<std::pair<int64_t, int32_t>> actual;
    for (int i = 0; i < retrieve_results->offset_size(); i++) {
        int64_t doc_id = retrieve_results->offset(i);
        const auto& elem_indices = retrieve_results->element_indices(i);
        for (int j = 0; j < elem_indices.indices_size(); j++) {
            actual.emplace(doc_id, elem_indices.indices(j));
        }
    }

    // Exact value-level match between the engine (ArrayView::get_data path) and
    // the hand-computed brute force. The old 1-byte/2-byte stride would mis-read
    // every element index > 0 and fail this comparison.
    ASSERT_EQ(actual, expected)
        << "element-level matches mismatch for "
        << (elem_type == DataType::INT8 ? "INT8" : "INT16")
        << (with_sealed ? " sealed" : " growing");
}

TEST(ElementFilter, Int8ElementStrideDiscriminator) {
    RunElementStrideDiscriminatorCase<int8_t>(
        DataType::INT8, proto::schema::DataType::Int8, /*threshold=*/50, true);
    RunElementStrideDiscriminatorCase<int8_t>(
        DataType::INT8, proto::schema::DataType::Int8, /*threshold=*/50, false);
}

TEST(ElementFilter, Int16ElementStrideDiscriminator) {
    RunElementStrideDiscriminatorCase<int16_t>(DataType::INT16,
                                               proto::schema::DataType::Int16,
                                               /*threshold=*/1000,
                                               true);
    RunElementStrideDiscriminatorCase<int16_t>(DataType::INT16,
                                               proto::schema::DataType::Int16,
                                               /*threshold=*/1000,
                                               false);
}

TEST(ElementFilter, RetrieveSortedByPk) {
    // Test find_first_n_element on the is_sorted_by_pk_=true path
    auto saved_batch_size = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 1000;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Create sealed segment with is_sorted_by_pk=true
    auto segment = CreateSealedSegment(schema,
                                       empty_index_meta,
                                       /*segment_id=*/0,
                                       SegcoreConfig::default_config(),
                                       /*is_sorted_by_pk=*/true);
    LoadGeneratedDataIntoSegment(raw_data, segment.get());

    // Build retrieve plan: element_filter(structA, $[price_array] % 3 == 2)
    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(50);

    auto* expr = query->mutable_predicates();
    auto* element_filter = expr->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    auto* element_expr = element_filter->mutable_element_expr();
    auto* arith_expr = element_expr->mutable_binary_arith_op_eval_range_expr();
    auto* column_info = arith_expr->mutable_column_info();
    column_info->set_field_id(int_array_fid.get());
    column_info->set_data_type(proto::schema::DataType::Int32);
    column_info->set_element_type(proto::schema::DataType::Int32);
    column_info->set_is_element_level(true);
    arith_expr->set_arith_op(proto::plan::ArithOpType::Mod);
    arith_expr->mutable_right_operand()->set_int64_val(3);
    arith_expr->set_op(proto::plan::OpType::Equal);
    arith_expr->mutable_value()->set_int64_val(2);

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    auto retrieve_results = segment->Retrieve(nullptr,
                                              plan.get(),
                                              1L << 63,
                                              INT64_MAX,
                                              false,
                                              folly::CancellationToken(),
                                              0,
                                              0);

    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_TRUE(retrieve_results->element_level());
    ASSERT_GT(retrieve_results->element_indices_size(), 0);
    ASSERT_EQ(retrieve_results->element_indices_size(),
              retrieve_results->offset_size());

    // Verify results are in PK order (sorted-by-pk path should return ordered)
    for (int i = 1; i < retrieve_results->offset_size(); i++) {
        ASSERT_LT(retrieve_results->offset(i - 1), retrieve_results->offset(i))
            << "Results should be in ascending PK order for sorted segment";
    }

    // Verify each element satisfies filter (value % 3 == 2 => only elem_idx=1)
    int total_elements = 0;
    for (int i = 0; i < retrieve_results->offset_size(); i++) {
        int64_t doc_id = retrieve_results->offset(i);
        const auto& elem_indices = retrieve_results->element_indices(i);
        ASSERT_EQ(elem_indices.indices_size(), 1);
        ASSERT_EQ(elem_indices.indices(0), 1);
        int element_value = doc_id * array_len + 1 + 1;
        ASSERT_EQ(element_value % 3, 2);
        total_elements += elem_indices.indices_size();
    }

    // Limit=50 counts elements, 1 element per doc => 50 docs
    ASSERT_LE(total_elements, 50);

    EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
}

TEST(ElementFilter, RetrieveIteratorCursorSkipsReturnedElements) {
    auto saved_batch_size = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 20;
    int array_len = 5;
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    array_data->mutable_int_data()->mutable_data()->Add(elem);
                }
            }
            break;
        }
    }

    auto segment = CreateSealedSegment(schema,
                                       empty_index_meta,
                                       /*segment_id=*/0,
                                       SegcoreConfig::default_config(),
                                       /*is_sorted_by_pk=*/true);
    LoadGeneratedDataIntoSegment(raw_data, segment.get());

    auto build_plan = [&](int64_t limit,
                          std::optional<int64_t> min_pk,
                          std::optional<std::pair<int64_t, int64_t>> cursor) {
        proto::plan::PlanNode plan_node;
        auto* query = plan_node.mutable_query();
        query->set_is_count(false);
        query->set_limit(limit);

        auto* expr = query->mutable_predicates();
        auto* element_filter = expr->mutable_element_filter_expr();
        element_filter->set_struct_name("structA");

        auto* element_expr = element_filter->mutable_element_expr();
        auto* element_range = element_expr->mutable_unary_range_expr();
        auto* element_column = element_range->mutable_column_info();
        element_column->set_field_id(int_array_fid.get());
        element_column->set_data_type(proto::schema::DataType::Int32);
        element_column->set_element_type(proto::schema::DataType::Int32);
        element_column->set_is_element_level(true);
        element_range->set_op(proto::plan::OpType::GreaterEqual);
        element_range->mutable_value()->set_int64_val(0);

        if (min_pk.has_value()) {
            auto* predicate = element_filter->mutable_predicate();
            auto* pk_range = predicate->mutable_unary_range_expr();
            auto* pk_column = pk_range->mutable_column_info();
            pk_column->set_field_id(int64_fid.get());
            pk_column->set_data_type(proto::schema::DataType::Int64);
            pk_range->set_op(proto::plan::OpType::GreaterEqual);
            pk_range->mutable_value()->set_int64_val(min_pk.value());
        }

        if (cursor.has_value()) {
            auto* query_cursor = query->mutable_query_iterator_cursor();
            query_cursor->set_last_int_pk(cursor->first);
            query_cursor->set_last_element_offset(cursor->second);
        }

        plan_node.add_output_field_ids(int64_fid.get());
        plan_node.add_output_field_ids(int_array_fid.get());

        auto parser = ProtoParser(schema);
        return parser.CreateRetrievePlan(plan_node);
    };

    auto retrieve = [&](const RetrievePlan* plan) {
        return segment->Retrieve(nullptr,
                                 plan,
                                 1L << 63,
                                 INT64_MAX,
                                 false,
                                 folly::CancellationToken(),
                                 0,
                                 0);
    };

    auto first_plan = build_plan(
        /*limit=*/8, /*min_pk=*/std::nullopt, /*cursor=*/std::nullopt);
    auto first_results = retrieve(first_plan.get());
    ASSERT_NE(first_results, nullptr);
    ASSERT_TRUE(first_results->element_level());
    ASSERT_TRUE(first_results->has_more_result());
    ASSERT_EQ(first_results->offset_size(), 2);
    ASSERT_EQ(first_results->offset(0), 0);
    ASSERT_EQ(first_results->element_indices(0).indices_size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(first_results->element_indices(0).indices(i), i);
    }
    ASSERT_EQ(first_results->offset(1), 1);
    ASSERT_EQ(first_results->element_indices(1).indices_size(), 3);
    for (int i = 0; i < 3; i++) {
        ASSERT_EQ(first_results->element_indices(1).indices(i), i);
    }

    auto second_plan =
        build_plan(/*limit=*/8,
                   /*min_pk=*/std::optional<int64_t>(1),
                   /*cursor=*/std::make_pair<int64_t, int64_t>(1, 2));
    auto second_results = retrieve(second_plan.get());
    ASSERT_NE(second_results, nullptr);
    ASSERT_TRUE(second_results->element_level());
    ASSERT_TRUE(second_results->has_more_result());
    ASSERT_EQ(second_results->offset_size(), 3);

    ASSERT_EQ(second_results->offset(0), 1);
    ASSERT_EQ(second_results->element_indices(0).indices_size(), 2);
    ASSERT_EQ(second_results->element_indices(0).indices(0), 3);
    ASSERT_EQ(second_results->element_indices(0).indices(1), 4);

    ASSERT_EQ(second_results->offset(1), 2);
    ASSERT_EQ(second_results->element_indices(1).indices_size(), 5);
    for (int i = 0; i < 5; i++) {
        ASSERT_EQ(second_results->element_indices(1).indices(i), i);
    }

    ASSERT_EQ(second_results->offset(2), 3);
    ASSERT_EQ(second_results->element_indices(2).indices_size(), 1);
    ASSERT_EQ(second_results->element_indices(2).indices(0), 0);

    auto last_page_plan =
        build_plan(/*limit=*/2,
                   /*min_pk=*/std::optional<int64_t>(19),
                   /*cursor=*/std::make_pair<int64_t, int64_t>(19, 2));
    auto last_page_results = retrieve(last_page_plan.get());
    ASSERT_NE(last_page_results, nullptr);
    ASSERT_TRUE(last_page_results->element_level());
    ASSERT_FALSE(last_page_results->has_more_result());
    ASSERT_EQ(last_page_results->offset_size(), 1);
    ASSERT_EQ(last_page_results->offset(0), 19);
    ASSERT_EQ(last_page_results->element_indices(0).indices_size(), 2);
    ASSERT_EQ(last_page_results->element_indices(0).indices(0), 3);
    ASSERT_EQ(last_page_results->element_indices(0).indices(1), 4);

    EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
}

TEST(ElementFilter, QueryIteratorCursorRequiresElementFilter) {
    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(10);

    auto* predicate = query->mutable_predicates();
    auto* range = predicate->mutable_unary_range_expr();
    auto* column_info = range->mutable_column_info();
    column_info->set_field_id(int64_fid.get());
    column_info->set_data_type(proto::schema::DataType::Int64);
    range->set_op(proto::plan::OpType::GreaterEqual);
    range->mutable_value()->set_int64_val(0);

    auto* cursor = query->mutable_query_iterator_cursor();
    cursor->set_last_int_pk(1);
    cursor->set_last_element_offset(2);

    plan_node.add_output_field_ids(int64_fid.get());

    auto parser = ProtoParser(schema);
    ASSERT_ANY_THROW(parser.CreateRetrievePlan(plan_node));
}

TEST(ElementFilter, RecursiveArrayJsonContainsPlanValidation) {
    auto make_schema = [](proto::schema::TypeSchema logical_child) {
        auto schema = std::make_shared<Schema>();
        auto field_id = FieldId(100);
        proto::schema::TypeSchema physical_type;
        *physical_type.mutable_array_element() = std::move(logical_child);
        schema->AddField(
            FieldMeta(FieldName("structA[nested]"),
                      field_id,
                      DataType::ARRAY,
                      DataType::ARRAY,
                      false,
                      false,
                      std::nullopt,
                      std::string{},
                      LOCAL_FORMAT_RAW,
                      std::make_optional(std::move(physical_type))));
        return std::pair{std::move(schema), field_id};
    };

    auto make_contains_expr = [](FieldId field_id, DataType element_type) {
        proto::plan::Expr expr;
        auto* contains = expr.mutable_json_contains_expr();
        auto* column = contains->mutable_column_info();
        column->set_field_id(field_id.get());
        column->set_data_type(proto::schema::DataType::Array);
        column->set_element_type(ToProtoDataType(element_type));
        column->set_is_element_level(true);
        contains->set_op(proto::plan::JSONContainsExpr_JSONOp_ContainsAny);
        contains->set_elements_same_type(true);
        contains->add_elements()->set_string_val("abc");
        return expr;
    };

    proto::schema::TypeSchema array_of_varchar;
    array_of_varchar.mutable_array_element()->set_leaf_type(
        proto::schema::DataType::VarChar);
    auto [schema, field_id] = make_schema(std::move(array_of_varchar));

    auto contains = make_contains_expr(field_id, DataType::VARCHAR);
    ASSERT_NO_THROW(ProtoParser(schema).ParseExprs(contains));

    auto wrong_leaf = make_contains_expr(field_id, DataType::INT64);
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(wrong_leaf));

    auto wrong_logical_type = make_contains_expr(field_id, DataType::VARCHAR);
    wrong_logical_type.mutable_json_contains_expr()
        ->mutable_column_info()
        ->set_data_type(proto::schema::DataType::VarChar);
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(wrong_logical_type));

    auto row_level = make_contains_expr(field_id, DataType::VARCHAR);
    row_level.mutable_json_contains_expr()
        ->mutable_column_info()
        ->set_is_element_level(false);
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(row_level));

    auto flat_schema = std::make_shared<Schema>();
    auto flat_field_id = flat_schema->AddDebugArrayField(
        "structA[scalar]", DataType::VARCHAR, false);
    auto flat_contains = make_contains_expr(flat_field_id, DataType::VARCHAR);
    ASSERT_ANY_THROW(ProtoParser(flat_schema).ParseExprs(flat_contains));

    proto::schema::TypeSchema array_of_array_of_varchar;
    array_of_array_of_varchar.mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::VarChar);
    ASSERT_ANY_THROW(make_schema(std::move(array_of_array_of_varchar)));

    proto::plan::Expr range_expr;
    auto* range = range_expr.mutable_unary_range_expr();
    auto* range_column = range->mutable_column_info();
    range_column->set_field_id(field_id.get());
    range_column->set_data_type(proto::schema::DataType::Array);
    range_column->set_element_type(proto::schema::DataType::VarChar);
    range_column->set_is_element_level(true);
    range->set_op(proto::plan::OpType::Equal);
    range->mutable_value()->set_string_val("abc");
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(range_expr));
}

TEST(ElementFilter, RecursiveArrayLengthPlanValidation) {
    auto schema = std::make_shared<Schema>();
    const auto field_id = FieldId(100);
    proto::schema::TypeSchema physical_type;
    physical_type.mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Int32);
    schema->AddField(FieldMeta(FieldName("structA[nested]"),
                               field_id,
                               DataType::ARRAY,
                               DataType::ARRAY,
                               false,
                               false,
                               std::nullopt,
                               std::string{},
                               LOCAL_FORMAT_RAW,
                               std::make_optional(std::move(physical_type))));

    auto make_length_expr = [field_id]() {
        proto::plan::Expr expr;
        auto* length = expr.mutable_binary_arith_op_eval_range_expr();
        auto* column = length->mutable_column_info();
        column->set_field_id(field_id.get());
        column->set_data_type(proto::schema::DataType::Array);
        column->set_element_type(proto::schema::DataType::Array);
        column->set_is_element_level(true);
        length->set_arith_op(proto::plan::ArithOpType::ArrayLength);
        length->set_op(proto::plan::OpType::Equal);
        length->mutable_value()->set_int64_val(1);
        return expr;
    };

    auto length = make_length_expr();
    ASSERT_NO_THROW(ProtoParser(schema).ParseExprs(length));

    auto wrong_element_type = make_length_expr();
    wrong_element_type.mutable_binary_arith_op_eval_range_expr()
        ->mutable_column_info()
        ->set_element_type(proto::schema::DataType::Int32);
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(wrong_element_type));

    auto nested_path = make_length_expr();
    nested_path.mutable_binary_arith_op_eval_range_expr()
        ->mutable_column_info()
        ->add_nested_path("0");
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(nested_path));

    auto wrong_arith = make_length_expr();
    wrong_arith.mutable_binary_arith_op_eval_range_expr()->set_arith_op(
        proto::plan::ArithOpType::Add);
    ASSERT_ANY_THROW(ProtoParser(schema).ParseExprs(wrong_arith));
}

// Regression test for https://github.com/milvus-io/milvus/issues/49260
// ElementFilterBitsNode: when element_filter is AND-composed with a predicate
// that matches 0 docs on a segment, doc_hit_ratio = 0 triggers offset_mode
// with empty element_offsets. The downstream expression's Eval returns
// nullptr on empty input, violating the "exactly one result" assertion in
// PhyElementFilterBitsNode::EvaluateElementExpression. The fix short-circuits
// the empty-offsets case and returns an all-filtered bitset.
//
// Parameterize over sealed/growing to cover both segment types — the bug is
// triggered purely by a 0-hit upstream predicate, not by segment type.
class ElementFilterEmptyDocHit : public ::testing::TestWithParam<bool> {};

TEST_P(ElementFilterEmptyDocHit, ZeroHitPredicateWithAnd) {
    bool with_sealed = GetParam();

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 1000;
    int array_len = 3;
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // doc i -> price_array [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();
            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Build segment. The default DataGen assigns PK id in [0, N), so any
    // predicate "id >= N" matches zero rows -> doc_hit_ratio = 0 -> offset_mode
    // -> empty element_offsets on the segment (the exact trigger for #49260).
    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    // Build retrieve plan: element_filter(structA, $[price_array] >= 0)
    //                      AND id >= N
    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(100);

    auto* expr = query->mutable_predicates();
    auto* element_filter = expr->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    // Element-level predicate: value >= 0 (always true for our data).
    auto* element_expr = element_filter->mutable_element_expr();
    auto* elem_range = element_expr->mutable_unary_range_expr();
    auto* elem_col = elem_range->mutable_column_info();
    elem_col->set_field_id(int_array_fid.get());
    elem_col->set_data_type(proto::schema::DataType::Int32);
    elem_col->set_element_type(proto::schema::DataType::Int32);
    elem_col->set_is_element_level(true);
    elem_range->set_op(proto::plan::OpType::GreaterEqual);
    elem_range->mutable_value()->set_int64_val(0);

    // Doc-level predicate that matches zero rows: id >= N.
    auto* predicate = element_filter->mutable_predicate();
    auto* pred_range = predicate->mutable_unary_range_expr();
    auto* pred_col = pred_range->mutable_column_info();
    pred_col->set_field_id(int64_fid.get());
    pred_col->set_data_type(proto::schema::DataType::Int64);
    pred_range->set_op(proto::plan::OpType::GreaterEqual);
    pred_range->mutable_value()->set_int64_val(static_cast<int64_t>(N));

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    // Without the fix this call aborts with:
    //   Assert "results.size() == 1 && results[0] != nullptr"
    // at ElementFilterBitsNode.cpp:191.
    std::unique_ptr<proto::segcore::RetrieveResults> retrieve_results;
    ASSERT_NO_THROW({
        retrieve_results = segment->Retrieve(nullptr,
                                             plan.get(),
                                             1L << 63,
                                             INT64_MAX,
                                             false,
                                             folly::CancellationToken(),
                                             0,
                                             0);
    });

    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_EQ(retrieve_results->offset_size(), 0)
        << "No doc satisfies id >= N, expected empty result";
}

TEST_P(ElementFilterEmptyDocHit, EmptyElementTermListReturnsZeroElements) {
    bool with_sealed = GetParam();

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                     DataType::VECTOR_FLOAT,
                                     dim,
                                     knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 64;
    int array_len = 3;
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(100);

    auto* expr = query->mutable_predicates();
    auto* element_filter = expr->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    // Empty element-level IN [] predicate (no hint) must constant-fold cleanly.
    auto* term = element_filter->mutable_element_expr()->mutable_term_expr();
    auto* elem_col = term->mutable_column_info();
    elem_col->set_field_id(int_array_fid.get());
    elem_col->set_data_type(proto::schema::DataType::Int32);
    elem_col->set_element_type(proto::schema::DataType::Int32);
    elem_col->set_is_element_level(true);

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    std::unique_ptr<proto::segcore::RetrieveResults> retrieve_results;
    ASSERT_NO_THROW({
        retrieve_results = segment->Retrieve(nullptr,
                                             plan.get(),
                                             1L << 63,
                                             INT64_MAX,
                                             false,
                                             folly::CancellationToken(),
                                             0,
                                             0);
    });
    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_EQ(retrieve_results->offset_size(), 0)
        << "Empty element-level IN [] must match zero elements";
}

INSTANTIATE_TEST_SUITE_P(ElementFilter,
                         ElementFilterEmptyDocHit,
                         ::testing::Values(true, false),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "Sealed" : "Growing";
                         });

class ElementFilterZeroElementBatch : public ::testing::TestWithParam<bool> {};

// Element-level filters can legitimately produce a zero-length element bitmap
// even when the segment has active rows: every active document may have an
// empty/null struct array. ExecPlanNodeVisitor must still treat that bitmap as
// element-level instead of comparing it with the row count.
TEST_P(ElementFilterZeroElementBatch, ActiveDocsWithZeroElements) {
    bool with_sealed = GetParam();

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 16;
    auto raw_data = DataGen(schema, N, 42, 0, 1, 0);

    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(100);

    auto* expr = query->mutable_predicates();
    auto* element_filter = expr->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    auto* element_expr = element_filter->mutable_element_expr();
    auto* elem_range = element_expr->mutable_unary_range_expr();
    auto* elem_col = elem_range->mutable_column_info();
    elem_col->set_field_id(int_array_fid.get());
    elem_col->set_data_type(proto::schema::DataType::Int32);
    elem_col->set_element_type(proto::schema::DataType::Int32);
    elem_col->set_is_element_level(true);
    elem_range->set_op(proto::plan::OpType::GreaterEqual);
    elem_range->mutable_value()->set_int64_val(0);

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    std::unique_ptr<proto::segcore::RetrieveResults> retrieve_results;
    ASSERT_NO_THROW({
        retrieve_results = segment->Retrieve(nullptr,
                                             plan.get(),
                                             1L << 63,
                                             INT64_MAX,
                                             false,
                                             folly::CancellationToken(),
                                             0,
                                             0);
    });

    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_EQ(retrieve_results->offset_size(), 0);
}

TEST_P(ElementFilterZeroElementBatch, FullModeAdvancesPastZeroElementBatches) {
    milvus::test::ExprBatchSizeGuard batch_size_guard(4);

    bool with_sealed = GetParam();
    auto schema = std::make_shared<Schema>();
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, true);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    constexpr size_t kRowCount = 9;
    constexpr size_t kTargetRow = 8;
    auto raw_data = DataGen(schema, kRowCount, 42, 0, 1, 1);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != int_array_fid.get()) {
            continue;
        }

        auto* array_data = field_data->mutable_scalars()->mutable_array_data();
        // Batch 1 contains NULL arrays with retained physical payloads.
        for (size_t row = 0; row < 4; ++row) {
            auto* values = array_data->mutable_data(row)
                               ->mutable_int_data()
                               ->mutable_data();
            values->Clear();
            values->Add(100 + row);
        }
        // Batch 2 contains valid but empty arrays.
        for (size_t row = 4; row < kTargetRow; ++row) {
            array_data->mutable_data(row)
                ->mutable_int_data()
                ->mutable_data()
                ->Clear();
        }
        auto* target_values = array_data->mutable_data(kTargetRow)
                                  ->mutable_int_data()
                                  ->mutable_data();
        target_values->Clear();
        target_values->Add(7);
        target_values->Add(9);

        auto* valid_data = MutableFieldDataRowValidData(field_data);
        valid_data->Clear();
        for (size_t row = 0; row < kTargetRow; ++row) {
            valid_data->Add(row >= 4);
        }
        valid_data->Add(true);
        break;
    }

    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        SegcoreConfig config;
        config.set_chunk_rows(4);
        auto growing =
            CreateGrowingSegment(schema, empty_index_meta, 1, config);
        growing->PreInsert(kRowCount);
        growing->Insert(0,
                        kRowCount,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }
    auto* internal_segment =
        dynamic_cast<SegmentInternalInterface*>(segment.get());
    ASSERT_NE(internal_segment, nullptr);

    auto struct_element_offsets =
        segment->GetStructElementOffsets(int_array_fid);
    ASSERT_NE(struct_element_offsets, nullptr);
    ASSERT_EQ(struct_element_offsets->GetTotalElementCount(), 2);
    for (size_t row = 0; row < kTargetRow; ++row) {
        EXPECT_EQ(struct_element_offsets->ElementIDRangeOfRow(row),
                  std::make_pair(0, 0));
    }
    EXPECT_EQ(struct_element_offsets->ElementIDRangeOfRow(kTargetRow),
              std::make_pair(0, 2));

    enum class PredicateMode {
        UnaryRange,
        UnaryOverflow,
        BinaryRange,
        BinaryRangeOverflow,
        Term,
        BinaryArithmetic,
    };
    auto run_retrieve = [&](PredicateMode mode) {
        proto::plan::PlanNode plan_node;
        auto* query = plan_node.mutable_query();
        query->set_is_count(false);
        query->set_limit(100);

        auto* element_filter =
            query->mutable_predicates()->mutable_element_filter_expr();
        element_filter->set_struct_name("structA");

        auto* binary =
            element_filter->mutable_element_expr()->mutable_binary_expr();
        binary->set_op(mode == PredicateMode::BinaryRangeOverflow
                           ? proto::plan::BinaryExpr::LogicalOr
                           : proto::plan::BinaryExpr::LogicalAnd);
        auto set_element_column = [&](proto::plan::ColumnInfo* column) {
            column->set_field_id(int_array_fid.get());
            column->set_data_type(proto::schema::DataType::Int32);
            column->set_element_type(proto::schema::DataType::Int32);
            column->set_is_element_level(true);
        };
        auto set_element_range = [&](proto::plan::Expr* expr,
                                     proto::plan::OpType op,
                                     int64_t value) {
            auto* range = expr->mutable_unary_range_expr();
            set_element_column(range->mutable_column_info());
            range->set_op(op);
            range->mutable_value()->set_int64_val(value);
        };
        switch (mode) {
            case PredicateMode::BinaryRange:
            case PredicateMode::BinaryRangeOverflow: {
                auto* range =
                    binary->mutable_left()->mutable_binary_range_expr();
                set_element_column(range->mutable_column_info());
                range->set_lower_inclusive(true);
                range->set_upper_inclusive(true);
                range->mutable_lower_value()->set_int64_val(
                    mode == PredicateMode::BinaryRangeOverflow ? 2147483648LL
                                                               : 0LL);
                range->mutable_upper_value()->set_int64_val(
                    mode == PredicateMode::BinaryRangeOverflow ? 2147483649LL
                                                               : 10LL);
                break;
            }
            case PredicateMode::Term: {
                auto* term = binary->mutable_left()->mutable_term_expr();
                set_element_column(term->mutable_column_info());
                term->add_values()->set_int64_val(7);
                term->add_values()->set_int64_val(9);
                break;
            }
            case PredicateMode::BinaryArithmetic: {
                auto* arith = binary->mutable_left()
                                  ->mutable_binary_arith_op_eval_range_expr();
                set_element_column(arith->mutable_column_info());
                arith->set_arith_op(proto::plan::ArithOpType::Add);
                arith->mutable_right_operand()->set_int64_val(0);
                arith->set_op(proto::plan::OpType::GreaterEqual);
                arith->mutable_value()->set_int64_val(0);
                break;
            }
            case PredicateMode::UnaryRange:
            case PredicateMode::UnaryOverflow: {
                auto lower_bound =
                    mode == PredicateMode::UnaryOverflow ? -2147483649LL : 0LL;
                set_element_range(binary->mutable_left(),
                                  proto::plan::OpType::GreaterEqual,
                                  lower_bound);
                break;
            }
        }
        set_element_range(
            binary->mutable_right(), proto::plan::OpType::Equal, 9);

        plan_node.add_output_field_ids(int64_fid.get());
        plan_node.add_output_field_ids(int_array_fid.get());

        auto parser = ProtoParser(schema);
        auto plan = parser.CreateRetrievePlan(plan_node);
        return segment->Retrieve(nullptr,
                                 plan.get(),
                                 1L << 63,
                                 INT64_MAX,
                                 false,
                                 folly::CancellationToken(),
                                 0,
                                 0);
    };

    auto assert_target_element = [&](const auto& retrieve_results) {
        ASSERT_NE(retrieve_results, nullptr);
        ASSERT_TRUE(retrieve_results->element_level());
        ASSERT_EQ(retrieve_results->offset_size(), 1);
        EXPECT_EQ(retrieve_results->offset(0), kTargetRow);
        ASSERT_EQ(retrieve_results->element_indices(0).indices_size(), 1);
        EXPECT_EQ(retrieve_results->element_indices(0).indices(0), 1);
    };

    std::unique_ptr<proto::segcore::RetrieveResults> retrieve_results;
    auto run_all_modes = [&] {
        for (auto mode : {PredicateMode::UnaryRange,
                          PredicateMode::UnaryOverflow,
                          PredicateMode::BinaryRange,
                          PredicateMode::BinaryRangeOverflow,
                          PredicateMode::Term,
                          PredicateMode::BinaryArithmetic}) {
            // Every visitor family and both overflow fast paths must keep the
            // child expressions aligned across zero-element batches.
            ASSERT_NO_THROW(retrieve_results = run_retrieve(mode));
            assert_target_element(retrieve_results);
        }
    };
    run_all_modes();

    class CountingPrefetchUnaryExpr final
        : public exec::PhyUnaryRangeFilterExpr {
     public:
        using exec::PhyUnaryRangeFilterExpr::PhyUnaryRangeFilterExpr;

        int
        prefetch_count() const {
            return prefetch_count_;
        }

        int64_t
        prefetch_start_row() const {
            return prefetch_start_row_;
        }

     private:
        void
        PrefetchRawData() override {
            prefetch_start_row_ = raw_data_prefetch_start_;
            ++prefetch_count_;
        }

        int prefetch_count_{0};
        int64_t prefetch_start_row_{0};
    };

    auto assert_leaf_batches_to_eof = [&](bool expect_nested_index) {
        auto column =
            expr::ColumnInfo(int_array_fid, DataType::ARRAY, DataType::INT32);
        column.element_level_ = true;
        proto::plan::GenericValue lower_bound;
        lower_bound.set_int64_val(0);
        auto logical = std::make_shared<expr::UnaryRangeFilterExpr>(
            column, proto::plan::OpType::GreaterEqual, lower_bound);
        auto make_physical = [&](const std::string& name,
                                 int64_t active_count) {
            return std::make_shared<CountingPrefetchUnaryExpr>(
                std::vector<exec::ExprPtr>{},
                logical,
                name,
                nullptr,
                internal_segment,
                active_count,
                4,
                0);
        };
        auto physical = make_physical("CountingPrefetchUnaryExpr", kRowCount);

        auto prefetch_pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
        physical->PrefetchAsync(prefetch_pool);
        physical->WaitPrefetch();
        EXPECT_EQ(physical->prefetch_count(), 0);
        EXPECT_EQ(physical->CanUseNestedIndex(), expect_nested_index);

        auto query_context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, internal_segment, kRowCount, MAX_TIMESTAMP);
        exec::ExecContext exec_context(query_context.get());
        exec::OffsetVector empty_offsets;
        exec::EvalCtx empty_offset_context(&exec_context, &empty_offsets);
        VectorPtr result;
        physical->Eval(empty_offset_context, result);
        EXPECT_EQ(result, nullptr);
        EXPECT_EQ(physical->prefetch_count(), 0);

        // An empty offset input is exhaustion for that invocation only; it
        // must neither touch payload nor advance the full-mode row cursor.
        exec::EvalCtx eval_context(&exec_context);
        for (auto expected_size : {0, 0, 2}) {
            physical->Eval(eval_context, result);
            auto column_result =
                std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(column_result, nullptr);
            EXPECT_EQ(column_result->size(), expected_size);
        }
        EXPECT_EQ(physical->prefetch_count(), expect_nested_index ? 0 : 1);
        if (!expect_nested_index) {
            EXPECT_EQ(physical->prefetch_start_row(), kTargetRow);
        }

        physical->Eval(eval_context, result);
        EXPECT_EQ(result, nullptr);

        if (!expect_nested_index) {
            exec::OffsetVector element_offsets;
            element_offsets.emplace_back(0);
            element_offsets.emplace_back(1);

            auto deferred_offset_physical = make_physical(
                "DeferredOffsetCountingPrefetchUnaryExpr", kRowCount);
            deferred_offset_physical->PrefetchAsync(prefetch_pool);
            deferred_offset_physical->WaitPrefetch();
            EXPECT_EQ(deferred_offset_physical->prefetch_count(), 0);
            exec::EvalCtx deferred_offset_context(&exec_context,
                                                  &element_offsets);
            deferred_offset_physical->Eval(deferred_offset_context, result);
            auto offset_column =
                std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(offset_column, nullptr);
            EXPECT_EQ(offset_column->size(), element_offsets.size());
            EXPECT_EQ(deferred_offset_physical->prefetch_count(), 1);

            auto iterative_offset_physical = make_physical(
                "IterativeOffsetCountingPrefetchUnaryExpr", kRowCount);
            exec::EvalCtx iterative_offset_context(&exec_context,
                                                   &element_offsets);
            iterative_offset_physical->Eval(iterative_offset_context, result);
            offset_column = std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(offset_column, nullptr);
            EXPECT_EQ(offset_column->size(), element_offsets.size());
            EXPECT_EQ(iterative_offset_physical->prefetch_count(), 0);
        }

        constexpr int64_t kZeroTailRowCount = 7;
        auto zero_tail_physical = make_physical(
            "ZeroTailCountingPrefetchUnaryExpr", kZeroTailRowCount);
        zero_tail_physical->PrefetchAsync(prefetch_pool);
        zero_tail_physical->WaitPrefetch();
        auto zero_tail_query_context =
            std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                 internal_segment,
                                                 kZeroTailRowCount,
                                                 MAX_TIMESTAMP);
        exec::ExecContext zero_tail_exec_context(zero_tail_query_context.get());
        exec::EvalCtx zero_tail_eval_context(&zero_tail_exec_context);
        for (auto expected_size : {0, 0}) {
            zero_tail_physical->Eval(zero_tail_eval_context, result);
            auto column_result =
                std::dynamic_pointer_cast<ColumnVector>(result);
            ASSERT_NE(column_result, nullptr);
            EXPECT_EQ(column_result->size(), expected_size);
        }
        EXPECT_EQ(zero_tail_physical->prefetch_count(), 0);
        zero_tail_physical->Eval(zero_tail_eval_context, result);
        EXPECT_EQ(result, nullptr);

        auto skipped_batch_physical =
            make_physical("SkippedBatchCountingPrefetchUnaryExpr", kRowCount);
        skipped_batch_physical->PrefetchAsync(prefetch_pool);
        skipped_batch_physical->WaitPrefetch();
        auto skipped_query_context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, internal_segment, kRowCount, MAX_TIMESTAMP);
        exec::ExecContext skipped_exec_context(skipped_query_context.get());
        exec::EvalCtx skipped_eval_context(&skipped_exec_context);

        skipped_batch_physical->Eval(skipped_eval_context, result);
        auto skipped_column = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(skipped_column, nullptr);
        EXPECT_EQ(skipped_column->size(), 0);
        skipped_batch_physical->MoveCursor();
        skipped_batch_physical->Eval(skipped_eval_context, result);
        skipped_column = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(skipped_column, nullptr);
        EXPECT_EQ(skipped_column->size(), 2);
        EXPECT_EQ(skipped_batch_physical->prefetch_count(),
                  expect_nested_index ? 0 : 1);
        skipped_batch_physical->Eval(skipped_eval_context, result);
        EXPECT_EQ(result, nullptr);
    };
    assert_leaf_batches_to_eof(false);

    if (with_sealed) {
        std::vector<int32_t> indexed_elements = {7, 9};
        auto nested_index =
            BuildTestScalarIndex<int32_t>(milvus::index::families::kSort,
                                          indexed_elements.size(),
                                          indexed_elements.data(),
                                          nullptr,
                                          {{"nested", true},
                                           {"field_type", DataType::ARRAY},
                                           {"element_type", DataType::INT32}});

        LoadIndexInfo load_info{};
        load_info.field_id = int_array_fid.get();
        load_info.field_type = DataType::ARRAY;
        load_info.element_type = DataType::INT32;
        load_info.index_params["index_type"] = milvus::index::ASCENDING_SORT;
        SetTestIndexMetadata(
            load_info, *nested_index, milvus::index::families::kSort);
        load_info.index =
            CreateTestIndex("zero_element_nested", std::move(nested_index));
        auto* sealed_segment = dynamic_cast<SegmentSealed*>(segment.get());
        ASSERT_NE(sealed_segment, nullptr);
        sealed_segment->LoadIndex(load_info);

        // Re-run the compound cases after the nested index is present. Binary
        // arithmetic remains a raw fallback, so this also covers mixed
        // raw/index children sharing the same zero-element cursor contract.
        run_all_modes();
        assert_leaf_batches_to_eof(true);
    }
}

INSTANTIATE_TEST_SUITE_P(ElementFilter,
                         ElementFilterZeroElementBatch,
                         ::testing::Values(true, false),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "Sealed" : "Growing";
                         });

TEST(ElementFilter, GrowingNullableArrayTailChunkUsesActiveRows) {
    auto schema = std::make_shared<Schema>();
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, true);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    SegcoreConfig config;
    config.set_chunk_rows(1024);
    auto segment = CreateGrowingSegment(schema, empty_index_meta, 1, config);

    auto insert_record_proto = std::make_shared<InsertRecordProto>();
    insert_record_proto->set_num_rows(3);

    auto pk_data = insert_record_proto->add_fields_data();
    pk_data->set_field_id(int64_fid.get());
    pk_data->set_type(proto::schema::DataType::Int64);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(0);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(1);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(2);

    auto array_data = insert_record_proto->add_fields_data();
    array_data->set_field_id(int_array_fid.get());
    array_data->set_type(proto::schema::DataType::Array);
    auto* array_scalars = array_data->mutable_scalars();
    array_scalars->add_valid_data(true);
    array_scalars->add_valid_data(false);
    array_scalars->add_valid_data(true);
    auto arrays = array_scalars->mutable_array_data();
    arrays->set_element_type(proto::schema::DataType::Int32);
    auto row0 = arrays->mutable_data()->Add();
    row0->mutable_int_data()->mutable_data()->Add(10);
    row0->mutable_int_data()->mutable_data()->Add(11);
    auto row1 = arrays->mutable_data()->Add();
    row1->mutable_int_data();
    auto row2 = arrays->mutable_data()->Add();
    row2->mutable_int_data()->mutable_data()->Add(20);

    std::vector<int64_t> row_ids = {0, 1, 2};
    std::vector<Timestamp> timestamps = {100, 101, 102};
    auto offset = segment->PreInsert(3);
    segment->Insert(
        offset, 3, row_ids.data(), timestamps.data(), insert_record_proto);

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(10);

    auto* element_filter =
        query->mutable_predicates()->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    auto* element_expr = element_filter->mutable_element_expr();
    auto* elem_range = element_expr->mutable_unary_range_expr();
    auto* elem_col = elem_range->mutable_column_info();
    elem_col->set_field_id(int_array_fid.get());
    elem_col->set_data_type(proto::schema::DataType::Int32);
    elem_col->set_element_type(proto::schema::DataType::Int32);
    elem_col->set_is_element_level(true);
    elem_range->set_op(proto::plan::OpType::GreaterEqual);
    elem_range->mutable_value()->set_int64_val(0);

    plan_node.add_output_field_ids(int64_fid.get());
    plan_node.add_output_field_ids(int_array_fid.get());

    auto parser = ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);

    std::unique_ptr<proto::segcore::RetrieveResults> retrieve_results;
    ASSERT_NO_THROW({
        retrieve_results = segment->Retrieve(nullptr,
                                             plan.get(),
                                             1L << 63,
                                             INT64_MAX,
                                             false,
                                             folly::CancellationToken(),
                                             0,
                                             0);
    });

    ASSERT_NE(retrieve_results, nullptr);
    ASSERT_TRUE(retrieve_results->element_level());
    ASSERT_EQ(retrieve_results->offset_size(), 2);
    EXPECT_EQ(retrieve_results->offset(0), 0);
    ASSERT_EQ(retrieve_results->element_indices(0).indices_size(), 2);
    EXPECT_EQ(retrieve_results->element_indices(0).indices(0), 0);
    EXPECT_EQ(retrieve_results->element_indices(0).indices(1), 1);
    EXPECT_EQ(retrieve_results->offset(1), 2);
    ASSERT_EQ(retrieve_results->element_indices(1).indices_size(), 1);
    EXPECT_EQ(retrieve_results->element_indices(1).indices(0), 0);
}

TEST_P(ElementFilterEmptyDocHit, OrdinaryQueryPreservesEmptyElementMode) {
    auto schema = std::make_shared<Schema>();
    auto array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_is_count(false);
    query->set_limit(2);
    auto* filter = query->mutable_predicates()->mutable_element_filter_expr();
    filter->set_struct_name("structA");
    auto* range = filter->mutable_element_expr()->mutable_unary_range_expr();
    auto* column = range->mutable_column_info();
    column->set_field_id(array_fid.get());
    column->set_data_type(proto::schema::DataType::Int32);
    column->set_element_type(proto::schema::DataType::Int32);
    column->set_is_element_level(true);
    range->set_op(proto::plan::OpType::GreaterEqual);
    range->mutable_value()->set_int64_val(0);
    plan_node.add_output_field_ids(pk_fid.get());
    plan_node.add_output_field_ids(array_fid.get());
    auto plan = ProtoParser(schema).CreateRetrievePlan(plan_node);

    // No candidate mode: exercise ordinary Query, including the zero-element
    // bitmap path and a genuinely empty growing segment's null result path.
    for (size_t rows : {size_t{0}, size_t{4}}) {
        if (GetParam() && rows == 0) {
            continue;  // Sealed field loading requires nonempty data.
        }
        SCOPED_TRACE(rows);
        auto data = DataGen(schema, rows, 42, 0, 1, 0);
        std::shared_ptr<SegmentInterface> segment;
        if (GetParam()) {
            segment = CreateSealedWithFieldDataLoaded(schema, data);
        } else {
            auto growing = CreateGrowingSegment(schema, empty_index_meta);
            if (rows > 0) {
                growing->PreInsert(rows);
                growing->Insert(0,
                                rows,
                                data.row_ids_.data(),
                                data.timestamps_.data(),
                                data.SharedRaw());
            }
            segment = std::move(growing);
        }
        auto result = segment->Retrieve(nullptr,
                                        plan.get(),
                                        1L << 63,
                                        INT64_MAX,
                                        false,
                                        folly::CancellationToken(),
                                        0,
                                        0);
        ASSERT_NE(result, nullptr);
        EXPECT_TRUE(result->element_level());
        EXPECT_EQ(result->offset_size(), 0);
        EXPECT_EQ(result->element_indices_size(), 0);
        EXPECT_EQ(result->ids().int_id().data_size(), 0);
    }
}

TEST_P(ElementFilterEmptyDocHit, ElementLevelSearchWithZeroElements) {
    bool with_sealed = GetParam();

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 16;
    auto raw_data = DataGen(schema, N, 42, 0, 1, 0);

    std::shared_ptr<SegmentInterface> segment;
    if (with_sealed) {
        segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    } else {
        auto growing = CreateGrowingSegment(schema, empty_index_meta);
        growing->PreInsert(N);
        growing->Insert(0,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        raw_data.SharedRaw());
        segment = std::move(growing);
    }

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("element_filter(structA, $[price_array] >= 0)",
                           "structA[array_float_vec]",
                           1,
                           knowhere::metric::L2,
                           R"({"ef": 50})",
                           3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto ph_group_raw = CreatePlaceholderGroup(1, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    std::unique_ptr<SearchResult> search_result;
    ASSERT_NO_THROW(search_result =
                        segment->Search(plan.get(), ph_group.get(), 1L << 63));
    ASSERT_NE(search_result, nullptr);
    EXPECT_TRUE(search_result->seg_offsets_.empty());
}

enum class NestedIndexType { NONE, STL_SORT, INVERTED };

std::string
NestedIndexTypeToString(NestedIndexType type) {
    switch (type) {
        case NestedIndexType::NONE:
            return "None";
        case NestedIndexType::STL_SORT:
            return "StlSort";
        case NestedIndexType::INVERTED:
            return "Inverted";
        default:
            return "Unknown";
    }
}

// Test fixture for nested index and execution mode testing
// Parameters: (NestedIndexType, bool force_offset_mode)
class ElementFilterNestedIndex
    : public ::testing::TestWithParam<std::tuple<NestedIndexType, bool>> {
 protected:
    void
    SetUp() override {
        saved_batch_size_ = EXEC_EVAL_EXPR_BATCH_SIZE.load();
        EXEC_EVAL_EXPR_BATCH_SIZE.store(100);
    }
    void
    TearDown() override {
        EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size_);
    }

    NestedIndexType
    nested_index_type() const {
        return std::get<0>(GetParam());
    }

    bool
    force_offset_mode() const {
        return std::get<1>(GetParam());
    }

 private:
    int64_t saved_batch_size_;
};

TEST_P(ElementFilterNestedIndex, ExecutionMode) {
    auto index_type = nested_index_type();
    bool offset_mode = force_offset_mode();

    // Step 1: Prepare schema with array field
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);

    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    // Use larger N for better selectivity control
    size_t N = 1000;
    int array_len = 3;

    // Step 2: Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Step 3: Create sealed segment with field data
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Step 4: Load vector index
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (int i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }

    auto indexing = GenVecIndexing(N * array_len,
                                   dim,
                                   vector_data.data(),
                                   knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    // Step 5: Build and load nested scalar index if needed
    if (index_type != NestedIndexType::NONE) {
        // Build nested index for int_array field
        std::vector<int32_t> all_elements;
        all_elements.reserve(N * array_len);
        for (int row = 0; row < N; row++) {
            for (int elem = 0; elem < array_len; elem++) {
                all_elements.push_back(row * array_len + elem + 1);
            }
        }

        const auto family = index_type == NestedIndexType::STL_SORT
                                ? milvus::index::families::kSort
                                : milvus::index::families::kInverted;
        auto nested_index =
            BuildTestScalarIndex<int32_t>(family,
                                          all_elements.size(),
                                          all_elements.data(),
                                          nullptr,
                                          {{"nested", true},
                                           {"field_type", DataType::ARRAY},
                                           {"element_type", DataType::INT32}});

        // Load nested index to segment
        LoadIndexInfo nested_load_info{};
        nested_load_info.field_id = int_array_fid.get();
        nested_load_info.field_type = DataType::ARRAY;
        nested_load_info.element_type = DataType::INT32;
        nested_load_info.index_params["index_type"] =
            index_type == NestedIndexType::STL_SORT
                ? milvus::index::ASCENDING_SORT
                : milvus::index::INVERTED_INDEX_TYPE;
        SetTestIndexMetadata(nested_load_info, *nested_index, family);
        nested_load_info.index =
            CreateTestIndex("nested_test", std::move(nested_index));
        segment->LoadIndex(nested_load_info);
    }

    int topK = 5;

    // Step 6: Build query plan with appropriate selectivity
    // For offset_mode: use very low selectivity (id == 500 -> 0.1% for N=1000)
    // For full_mode: use high selectivity (id % 2 == 0 -> 50%)
    // Expression: element_filter(structA, 2000 > $[price_array] > 100) && predicate
    // binary_range with lower_inclusive=false, upper_inclusive=false means: 100 < x < 2000
    ScopedSchemaHandle handle(*schema);
    std::string search_params = R"({"ef": 50})";
    std::string expr;
    if (offset_mode) {
        // Very low selectivity: only 1 doc matches (0.1% for N=1000)
        // doc 500's elements are [1501, 1502, 1503] which are in range (100, 2000)
        expr =
            "id == 500 && element_filter(structA, 2000 > $[price_array] > 100)";
    } else {
        // High selectivity: ~50% docs match
        expr =
            "id % 2 == 0 && element_filter(structA, 2000 > $[price_array] > "
            "100)";
    }

    auto plan_bytes = handle.ParseSearch(expr,
                                         "structA[array_float_vec]",
                                         topK,
                                         knowhere::metric::L2,
                                         search_params,
                                         3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto seed = 1024;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, seed, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    // Step 7: Execute search
    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    // Step 8: Verify results
    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->element_level_);

    // Count valid results (doc_id >= 0, -1 means invalid/padding)
    size_t valid_count = 0;
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        if (search_result->seg_offsets_[i] >= 0) {
            valid_count++;
        }
    }

    if (offset_mode) {
        // In offset mode with id == 500, only doc 500 matches
        // doc 500 has 3 elements, all in range (100, 2000): [1501, 1502, 1503]
        ASSERT_GT(valid_count, 0) << "Should have at least one valid result";
        ASSERT_LE(valid_count, 3)
            << "At most 3 elements from doc 500 can match";

        for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
            int64_t doc_id = search_result->seg_offsets_[i];
            if (doc_id >= 0) {
                ASSERT_EQ(doc_id, 500)
                    << "In offset mode, only doc 500 should match";
            }
        }
    } else {
        // In full mode with id % 2 == 0, even docs match
        ASSERT_GT(valid_count, 0) << "Should have valid results";
        for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
            int64_t doc_id = search_result->seg_offsets_[i];
            if (doc_id >= 0) {
                ASSERT_EQ(doc_id % 2, 0)
                    << "Result doc_id " << doc_id << " should be even";
            }
        }
    }

    // Verify element values are in range (100, 2000) for valid results
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];
        if (doc_id >= 0) {
            int32_t elem_idx = search_result->element_indices_[i];
            int element_value = doc_id * array_len + elem_idx + 1;
            ASSERT_GT(element_value, 100);
            ASSERT_LT(element_value, 2000);
        }
    }

    // Verify distances are sorted (only check valid results)
    float last_distance = -1;
    for (size_t i = 0; i < search_result->distances_.size(); ++i) {
        if (search_result->seg_offsets_[i] >= 0) {
            if (last_distance >= 0) {
                ASSERT_LE(last_distance, search_result->distances_[i]);
            }
            last_distance = search_result->distances_[i];
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    ElementFilter,
    ElementFilterNestedIndex,
    ::testing::Combine(::testing::Values(NestedIndexType::NONE,
                                         NestedIndexType::STL_SORT,
                                         NestedIndexType::INVERTED),
                       ::testing::Values(false, true)  // force_offset_mode
                       ),
    [](const ::testing::TestParamInfo<ElementFilterNestedIndex::ParamType>&
           info) {
        auto index_type = std::get<0>(info.param);
        bool offset_mode = std::get<1>(info.param);
        std::string name = NestedIndexTypeToString(index_type);
        name += offset_mode ? "_OffsetMode" : "_FullMode";
        return name;
    });

// Test element-level filter combined with group by on sealed segment with index
TEST(ElementFilterGroupBy, SealedWithIndex) {
    int dim = 4;
    size_t N = 500;
    int array_len = 3;

    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    // Generate test data
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Create sealed segment and load field data
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Build and load vector index
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (int i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }

    auto indexing = GenVecIndexing(N * array_len,
                                   dim,
                                   vector_data.data(),
                                   knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    int topK = 5;
    int group_size = 4;

    // Execute element-level search with group by primary key
    ScopedSchemaHandle handle(*schema);
    std::string expr =
        "id % 2 == 0 && element_filter(structA, 400 > $[price_array] > 100)";
    std::string search_params = R"({"ef": 50})";

    auto plan_bytes = handle.ParseGroupBySearch(expr,
                                                "structA[array_vec]",
                                                topK,
                                                knowhere::metric::L2,
                                                search_params,
                                                int64_fid.get(),
                                                group_size);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->composite_group_by_values_.has_value())
        << "Group by values should be present";

    // Group by preserves element-level metadata for element-level search.
    ASSERT_TRUE(search_result->element_level_)
        << "Group by should preserve element-level results";
    ASSERT_EQ(search_result->element_indices_.size(),
              search_result->seg_offsets_.size())
        << "Element indices should align with grouped row offsets";

    auto& group_by_values = search_result->composite_group_by_values_.value();

    ASSERT_LE(search_result->seg_offsets_.size(),
              static_cast<size_t>(topK * group_size))
        << "Should not exceed topK * group_size results";

    std::unordered_map<int64_t, int> group_counts;
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];

        if (i < group_by_values.size() && group_by_values[i][0].has_value()) {
            if (std::holds_alternative<int64_t>(
                    group_by_values[i][0].value())) {
                int64_t group_val =
                    std::get<int64_t>(group_by_values[i][0].value());

                ASSERT_EQ(group_val, doc_id)
                    << "Group by primary key: group value should equal doc_id";

                group_counts[group_val]++;
                ASSERT_LE(group_counts[group_val], group_size)
                    << "Each group should have at most group_size results";
            }
        }

        ASSERT_EQ(doc_id % 2, 0)
            << "Result doc_id " << doc_id << " should satisfy (id % 2 == 0)";
    }

    ASSERT_LE(group_counts.size(), static_cast<size_t>(topK))
        << "Should have at most topK distinct groups";

    for (size_t i = 1; i < search_result->distances_.size(); ++i) {
        ASSERT_LE(search_result->distances_[i - 1],
                  search_result->distances_[i])
            << "Distances should be sorted in ascending order";
    }
}

// Test: element level + group by + growing segment
TEST(ElementFilterGroupBy, GrowingSegment) {
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, dim, "L2");
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();

                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    // Create growing segment and insert data
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.SharedRaw());

    int topK = 5;
    int group_size = 4;

    // Execute element-level search with group by primary key
    ScopedSchemaHandle handle(*schema);
    std::string expr =
        "id % 2 == 0 && element_filter(structA, 400 > $[price_array] > 100)";
    std::string search_params = R"({"nprobe": 10})";

    auto plan_bytes = handle.ParseGroupBySearch(expr,
                                                "structA[array_vec]",
                                                topK,
                                                knowhere::metric::L2,
                                                search_params,
                                                int64_fid.get(),
                                                group_size);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->composite_group_by_values_.has_value())
        << "Group by values should be present";

    // Verify element_level_ is preserved.
    ASSERT_TRUE(search_result->element_level_)
        << "Group by should preserve element-level results";
    ASSERT_EQ(search_result->element_indices_.size(),
              search_result->seg_offsets_.size())
        << "Element indices should align with grouped row offsets";

    auto& group_by_values = search_result->composite_group_by_values_.value();

    ASSERT_FALSE(search_result->seg_offsets_.empty())
        << "Should have search results";
    ASSERT_LE(search_result->seg_offsets_.size(),
              static_cast<size_t>(topK * group_size))
        << "Should not exceed topK * group_size results";

    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];

        // Verify row-level filter
        ASSERT_EQ(doc_id % 2, 0)
            << "Result doc_id " << doc_id << " should satisfy (id % 2 == 0)";

        // Verify element-level filter: 100 < element_value < 400
        // element_value = doc_id * array_len + elem + 1, elem in [0, array_len)
        // For doc to have any matching element: doc_id * 3 + 1 < 400 and doc_id * 3 + 3 > 100
        // So doc_id should be roughly in range [33, 132]
        ASSERT_GE(doc_id, 33)
            << "doc_id " << doc_id << " should be >= 33 (element filter)";
        ASSERT_LE(doc_id, 133)
            << "doc_id " << doc_id << " should be <= 133 (element filter)";

        if (i < group_by_values.size() && group_by_values[i][0].has_value()) {
            if (std::holds_alternative<int64_t>(
                    group_by_values[i][0].value())) {
                int64_t group_val =
                    std::get<int64_t>(group_by_values[i][0].value());
                ASSERT_EQ(group_val, doc_id)
                    << "Group by primary key: group value should equal doc_id";
            }
        }
    }
}

// Test: normal group by (without element level)
TEST(ElementFilterGroupBy, NormalGroupBy) {
    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid =
        schema->AddDebugField("vec", DataType::VECTOR_FLOAT, dim, "L2");
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    auto category_fid = schema->AddDebugField("category", DataType::INT32);
    schema->set_primary_field_id(int64_fid);

    size_t N = 500;
    auto raw_data = DataGen(schema, N, 42);

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Build vector index
    auto vec_values = raw_data.get_col<float>(vec_fid);
    auto indexing = GenVecIndexing(
        N, dim, vec_values.data(), knowhere::IndexEnum::INDEX_HNSW);

    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    int topK = 5;
    int group_size = 2;

    // Normal search with group by (no element level)
    ScopedSchemaHandle handle(*schema);
    std::string expr = "id % 2 == 0";
    std::string search_params = R"({"ef": 50})";

    auto plan_bytes = handle.ParseGroupBySearch(expr,
                                                "vec",
                                                topK,
                                                knowhere::metric::L2,
                                                search_params,
                                                category_fid.get(),
                                                group_size);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->composite_group_by_values_.has_value())
        << "Group by values should be present";

    // Verify element_level_ is false
    ASSERT_FALSE(search_result->element_level_)
        << "Normal search should not be element-level";

    auto& group_by_values = search_result->composite_group_by_values_.value();

    ASSERT_FALSE(search_result->seg_offsets_.empty())
        << "Should have search results";
    ASSERT_LE(search_result->seg_offsets_.size(),
              static_cast<size_t>(topK * group_size))
        << "Should not exceed topK * group_size results";

    std::unordered_map<int32_t, int> group_counts;
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];

        ASSERT_EQ(doc_id % 2, 0)
            << "Result doc_id " << doc_id << " should satisfy (id % 2 == 0)";

        if (i < group_by_values.size() && group_by_values[i][0].has_value()) {
            if (std::holds_alternative<int32_t>(
                    group_by_values[i][0].value())) {
                int32_t group_val =
                    std::get<int32_t>(group_by_values[i][0].value());
                group_counts[group_val]++;
                ASSERT_LE(group_counts[group_val], group_size)
                    << "Each group should have at most group_size results";
            }
        }
    }

    ASSERT_LE(group_counts.size(), static_cast<size_t>(topK))
        << "Should have at most topK distinct groups";
}

// Test: element-level + group by non-unique field to verify row deduplication.
// When multiple elements from the same document are close to the query vector,
// each document should only appear once in the results (not consume multiple
// group slots).
TEST(ElementFilterGroupBy, DeduplicateRowsInGroup) {
    int dim = 4;
    size_t N = 500;
    int array_len = 3;

    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    // category field: non-unique, used for group by
    // Assign category = id % 10, so ~50 docs per category
    auto category_fid = schema->AddDebugField("category", DataType::INT32);
    schema->set_primary_field_id(int64_fid);

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();

            for (int row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
        }
        // Set category = id % 10
        if (field_data->field_id() == category_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_int_data()
                ->mutable_data()
                ->Clear();
            for (int row = 0; row < N; row++) {
                field_data->mutable_scalars()
                    ->mutable_int_data()
                    ->mutable_data()
                    ->Add(row % 10);
            }
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Build and load vector index
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (int i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }

    auto indexing = GenVecIndexing(N * array_len,
                                   dim,
                                   vector_data.data(),
                                   knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    int topK = 5;
    int group_size = 3;

    ScopedSchemaHandle handle(*schema);
    std::string expr = "element_filter(structA, 2000 > $[price_array] > 100)";
    std::string search_params = R"({"ef": 50})";

    auto plan_bytes = handle.ParseGroupBySearch(expr,
                                                "structA[array_vec]",
                                                topK,
                                                knowhere::metric::L2,
                                                search_params,
                                                category_fid.get(),
                                                group_size);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);

    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->composite_group_by_values_.has_value())
        << "Group by values should be present";
    ASSERT_TRUE(search_result->element_level_)
        << "Group by should preserve element-level results";
    ASSERT_EQ(search_result->element_indices_.size(),
              search_result->seg_offsets_.size())
        << "Element indices should align with grouped row offsets";

    auto& group_by_values = search_result->composite_group_by_values_.value();

    ASSERT_FALSE(search_result->seg_offsets_.empty())
        << "Should have search results";
    ASSERT_LE(search_result->seg_offsets_.size(),
              static_cast<size_t>(topK * group_size))
        << "Should not exceed topK * group_size results";

    // Verify: no duplicate row_offsets in results.
    // Without deduplication, the same document could appear multiple times
    // because different elements from one document may all be close to the
    // query vector.
    std::unordered_set<int64_t> seen_docs;
    std::unordered_map<int32_t, int> group_counts;
    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];

        ASSERT_TRUE(seen_docs.insert(doc_id).second)
            << "Duplicate doc_id " << doc_id
            << " in results: same document should not appear more than once";

        if (i < group_by_values.size() && group_by_values[i][0].has_value()) {
            if (std::holds_alternative<int32_t>(
                    group_by_values[i][0].value())) {
                int32_t group_val =
                    std::get<int32_t>(group_by_values[i][0].value());

                ASSERT_EQ(group_val, doc_id % 10)
                    << "Group value should equal category (doc_id % 10)";

                group_counts[group_val]++;
                ASSERT_LE(group_counts[group_val], group_size)
                    << "Each group should have at most group_size results";
            }
        }
    }

    ASSERT_LE(group_counts.size(), static_cast<size_t>(topK))
        << "Should have at most topK distinct groups";
}

TEST(ElementFilter, SearchWithNestedScalarIndex) {
    auto saved_batch_size = EXEC_EVAL_EXPR_BATCH_SIZE.load();
    EXEC_EVAL_EXPR_BATCH_SIZE.store(100);

    int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    size_t N = 200;
    int array_len = 3;

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array data: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();
            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    int value = row * array_len + elem + 1;
                    array_data->mutable_int_data()->mutable_data()->Add(value);
                }
            }
            break;
        }
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    // Load vector index
    auto array_vec_values = raw_data.get_col<VectorFieldProto>(vec_fid);
    std::vector<float> vector_data(dim * N * array_len);
    for (size_t i = 0; i < N; i++) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < array_len * dim; j++) {
            vector_data[i * array_len * dim + j] = float_vec[j];
        }
    }
    auto indexing = GenVecIndexing(N * array_len,
                                   dim,
                                   vector_data.data(),
                                   knowhere::IndexEnum::INDEX_HNSW);
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);

    // Build an element-domain scalar reader for the flattened array values.
    std::vector<int32_t> all_elements;
    all_elements.reserve(N * array_len);
    for (size_t row = 0; row < N; row++) {
        for (int elem = 0; elem < array_len; elem++) {
            all_elements.push_back(row * array_len + elem + 1);
        }
    }

    auto stl_index =
        BuildTestScalarIndex<int32_t>(milvus::index::families::kSort,
                                      all_elements.size(),
                                      all_elements.data(),
                                      nullptr,
                                      {{"nested", true},
                                       {"field_type", DataType::ARRAY},
                                       {"element_type", DataType::INT32}});

    LoadIndexInfo nested_load_info{};
    nested_load_info.field_id = int_array_fid.get();
    nested_load_info.field_type = DataType::ARRAY;
    nested_load_info.element_type = DataType::INT32;
    nested_load_info.index_params["index_type"] = milvus::index::ASCENDING_SORT;
    SetTestIndexMetadata(
        nested_load_info, *stl_index, milvus::index::families::kSort);
    nested_load_info.index =
        CreateTestIndex("nested_test", std::move(stl_index));
    segment->LoadIndex(nested_load_info);

    // Build query plan: element_filter with nested index in full mode
    int topK = 5;
    ScopedSchemaHandle handle(*schema);
    std::string search_params = R"({"ef": 50})";
    // High selectivity (~50%) forces full mode evaluation
    std::string expr =
        "id % 2 == 0 && element_filter(structA, 2000 > $[price_array] > 100)";
    auto plan_bytes = handle.ParseSearch(expr,
                                         "structA[array_float_vec]",
                                         topK,
                                         knowhere::metric::L2,
                                         search_params,
                                         3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto num_queries = 1;
    auto seed = 1024;
    auto ph_group_raw = CreatePlaceholderGroup(num_queries, dim, seed, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    // With is_nested=true, the index correctly returns element-level results
    // matching the element_filter expression's expectations.
    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->element_level_);

    EXEC_EVAL_EXPR_BATCH_SIZE.store(saved_batch_size);
}

// Regression test for element-level search with multiple chunks in growing
// segments. The bug was that begin_id was set to row_begin (row offset)
// instead of the cumulative element offset, causing wrong row IDs to be
// returned for chunks after the first one.
// See: https://github.com/milvus-io/milvus/issues/48617
TEST(ElementFilter, GrowingMultiChunkElementSearch) {
    int dim = 4;
    int array_len = 3;
    size_t N = 200;

    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, dim, "L2");
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);

    // Customize int_array: doc i has elements [i*3+1, i*3+2, i*3+3]
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == int_array_fid.get()) {
            field_data->mutable_scalars()
                ->mutable_array_data()
                ->mutable_data()
                ->Clear();
            for (size_t row = 0; row < N; row++) {
                auto* array_data = field_data->mutable_scalars()
                                       ->mutable_array_data()
                                       ->mutable_data()
                                       ->Add();
                for (int elem = 0; elem < array_len; elem++) {
                    array_data->mutable_int_data()->mutable_data()->Add(
                        row * array_len + elem + 1);
                }
            }
            break;
        }
    }

    // Use small chunk_rows=32 to force multiple chunks (200 rows / 32 = 7
    // chunks). The bug only manifests with multiple chunks.
    SegcoreConfig config;
    config.set_chunk_rows(32);

    auto segment = CreateGrowingSegment(schema, empty_index_meta, 1, config);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.SharedRaw());

    // Verify StructElementOffsets
    auto growing_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_impl, nullptr);
    auto offsets = growing_impl->GetStructElementOffsets(vec_fid);
    ASSERT_NE(offsets, nullptr);
    ASSERT_EQ(offsets->GetRowCount(), N);
    ASSERT_EQ(offsets->GetTotalElementCount(), N * array_len);

    // Element-level search with element_filter that selects elements from
    // rows in later chunks (value > 300 means row >= 100, which is beyond
    // chunk 0-2).
    int topK = 5;
    ScopedSchemaHandle handle(*schema);
    std::string expr =
        "element_filter(structA, $[price_array] > 300 && $[price_array] < 400)";
    auto plan_bytes = handle.ParseSearch(
        expr, "structA[array_vec]", topK, "L2", R"({"ef": 50})", 3);
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    ASSERT_NE(plan, nullptr);

    auto ph_group_raw = CreatePlaceholderGroup(1, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search_result = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(search_result, nullptr);
    ASSERT_TRUE(search_result->element_level_);

    for (size_t i = 0; i < search_result->seg_offsets_.size(); i++) {
        int64_t doc_id = search_result->seg_offsets_[i];
        int32_t elem_idx = search_result->element_indices_[i];
        if (doc_id == INVALID_SEG_OFFSET) {
            continue;
        }

        ASSERT_GE(doc_id, 0);
        ASSERT_LT(doc_id, static_cast<int64_t>(N))
            << "doc_id should be a valid row index";
        ASSERT_GE(elem_idx, 0);
        ASSERT_LT(elem_idx, array_len);

        // Verify the element satisfies the filter: value in (300, 400)
        int element_value = doc_id * array_len + elem_idx + 1;
        ASSERT_GT(element_value, 300)
            << "doc_id=" << doc_id << " elem_idx=" << elem_idx
            << " element_value=" << element_value << " should be > 300";
        ASSERT_LT(element_value, 400)
            << "doc_id=" << doc_id << " elem_idx=" << elem_idx
            << " element_value=" << element_value << " should be < 400";
    }
}

// Driver prefetch (off by default) through the real search path: Search ->
// ExecPlanNodeVisitor -> Task/Driver. With prefetch on,
// PhyElementFilterBitsNode forwards prefetch to the element-level expression,
// which prefetches the ARRAY column of the struct on the prefetch pool. The
// element-level hits must be the same with and without driver prefetch.
TEST(ElementFilter, DriverPrefetchElementSearchMatchesNoPrefetch) {
    constexpr int dim = 4;
    constexpr int array_len = 3;
    constexpr int64_t N = 500;
    constexpr int topK = 20;

    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, dim, "L2");
    auto int_array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    // Row i holds the elements [i*3+1, i*3+2, i*3+3].
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != int_array_fid.get()) {
            continue;
        }
        auto* rows =
            field_data->mutable_scalars()->mutable_array_data()->mutable_data();
        rows->Clear();
        for (int64_t row = 0; row < N; row++) {
            auto* array_data = rows->Add();
            for (int elem = 0; elem < array_len; elem++) {
                array_data->mutable_int_data()->mutable_data()->Add(
                    row * array_len + elem + 1);
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ASSERT_EQ(runtime->fields.count(int_array_fid), 1);
    auto prices = std::make_shared<PrefetchWorkerRecordingColumn>(
        runtime->GetChunkColumn(int_array_fid));
    runtime->fields[int_array_fid] = prices;
    sealed->TestPublishRuntimeResourceState(std::move(runtime));

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes = handle.ParseSearch(
        "element_filter(structA, 400 > $[price_array] > 100)",
        "structA[array_vec]",
        topK,
        "L2");
    auto plan =
        CreateSearchPlanByExpr(schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = CreatePlaceholderGroup(1, dim, 1024, true);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    auto search = [&](bool driver_prefetch) {
        milvus::test::DriverPrefetchGuard prefetch_guard(driver_prefetch);
        return segment->Search(plan.get(), ph_group.get(), 1L << 63);
    };
    auto check_hits = [&](const SearchResult& result) {
        ASSERT_TRUE(result.element_level_);
        ASSERT_EQ(result.seg_offsets_.size(), topK);
        ASSERT_EQ(result.element_indices_.size(), topK);
        for (size_t i = 0; i < result.seg_offsets_.size(); i++) {
            auto value = result.seg_offsets_[i] * array_len +
                         result.element_indices_[i] + 1;
            EXPECT_GT(value, 100);
            EXPECT_LT(value, 400);
        }
    };

    auto without_prefetch = search(false);
    ASSERT_NE(without_prefetch, nullptr);
    check_hits(*without_prefetch);
    EXPECT_EQ(prices->WorkerRequests(), 0);

    auto with_prefetch = search(true);
    ASSERT_NE(with_prefetch, nullptr);
    check_hits(*with_prefetch);
    EXPECT_EQ(with_prefetch->seg_offsets_, without_prefetch->seg_offsets_);
    EXPECT_EQ(with_prefetch->element_indices_,
              without_prefetch->element_indices_);
    EXPECT_EQ(with_prefetch->distances_, without_prefetch->distances_);
    // The element-level expression prefetched the ARRAY column on the
    // prefetch pool.
    EXPECT_GE(prices->WorkerRequests(), 1);
}

namespace {

constexpr int kElemDim = 4;
constexpr int kElemArrayLen = 3;
constexpr size_t kElemN = 200;
constexpr uint64_t kFixtureVecSeed = 0x5EEDBEEFULL;
constexpr int kElemTopK = 10;
// Ground-truth target: the query vector equals row kElemTargetDoc's element
// kElemTargetElem, so an exact (BF) search must return it first with
// distance ~0. A mid-range row + non-zero elem index makes "always returns
// the first element" bugs visible.
constexpr int64_t kElemTargetDoc = 5;
constexpr int32_t kElemTargetElem = 1;

constexpr int kNullableElemDim = 4;
constexpr int kNullableElemArrayLen = 2;
constexpr int kNullableElemN = 2;
constexpr int64_t kNullableElemTargetDoc = 1;
constexpr int32_t kNullableElemTargetElem = 0;
constexpr int64_t kNullableElemTargetGlobal =
    kNullableElemTargetDoc * kNullableElemArrayLen + kNullableElemTargetElem;

struct ElementSearchFixture {
    SchemaPtr schema;
    FieldId vec_fid;
    FieldId int64_fid;
    GeneratedData raw_data;
    std::vector<float> flat_data;   // kN * kArrayLen * kDim
    std::vector<float> query_data;  // kDim
};

inline ElementSearchFixture
MakeElementSearchFixture() {
    ElementSearchFixture f;
    f.schema = std::make_shared<Schema>();
    f.vec_fid = f.schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, kElemDim, "L2");
    f.int64_fid = f.schema->AddDebugField("id", DataType::INT64);
    f.schema->set_primary_field_id(f.int64_fid);

    f.raw_data = DataGen(f.schema, kElemN, 42, 0, 1, kElemArrayLen);

    // DataGen's VECTOR_ARRAY branch uses the same seed for every row, so all
    // rows share identical element vectors. Overwrite the whole vector-array
    // field with per-(row, elem) unique values so that brute-force search has
    // no ties and iterator_v2 batch boundaries see strictly increasing
    // distances.
    {
        std::mt19937_64 rng(kFixtureVecSeed);
        std::normal_distribution<float> distr(0.0f, 1.0f);
        for (int i = 0; i < f.raw_data.raw_->fields_data_size(); ++i) {
            auto* fd = f.raw_data.raw_->mutable_fields_data(i);
            if (fd->field_id() != f.vec_fid.get()) {
                continue;
            }
            auto* vec_array = fd->mutable_vectors()->mutable_vector_array();
            for (int row = 0; row < vec_array->data_size(); ++row) {
                auto* row_data = vec_array->mutable_data(row)
                                     ->mutable_float_vector()
                                     ->mutable_data();
                for (int k = 0; k < kElemArrayLen * kElemDim; ++k) {
                    row_data->Set(k, distr(rng));
                }
            }
            // Pin the target element to a unique sentinel so exact search
            // deterministically returns (kElemTargetDoc, kElemTargetElem).
            auto* target_row = vec_array->mutable_data(kElemTargetDoc)
                                   ->mutable_float_vector()
                                   ->mutable_data();
            for (int k = 0; k < kElemDim; ++k) {
                target_row->Set(kElemTargetElem * kElemDim + k, 7.0f);
            }
            break;
        }
    }

    auto array_vec_values = f.raw_data.get_col<VectorFieldProto>(f.vec_fid);
    f.flat_data.resize(array_vec_values.size() * kElemArrayLen * kElemDim);
    for (size_t i = 0; i < array_vec_values.size(); ++i) {
        const auto& float_vec = array_vec_values[i].float_vector().data();
        for (int j = 0; j < kElemArrayLen * kElemDim; ++j) {
            f.flat_data[i * kElemArrayLen * kElemDim + j] = float_vec[j];
        }
    }
    const size_t target_off =
        (kElemTargetDoc * kElemArrayLen + kElemTargetElem) * kElemDim;
    f.query_data.assign(f.flat_data.begin() + target_off,
                        f.flat_data.begin() + target_off + kElemDim);
    return f;
}

struct NullableElementSearchFixture {
    SchemaPtr schema;
    FieldId vec_fid;
    FieldId int64_fid;
    GeneratedData raw_data;
    std::vector<float> flat_data;
    std::vector<float> query_data;
};

inline NullableElementSearchFixture
MakeNullableElementSearchFixture() {
    NullableElementSearchFixture f;
    f.schema = std::make_shared<Schema>();
    f.vec_fid = f.schema->AddDebugVectorArrayField("structA[array_vec]",
                                                   DataType::VECTOR_FLOAT,
                                                   kNullableElemDim,
                                                   knowhere::metric::L2,
                                                   /*nullable=*/true);
    f.int64_fid = f.schema->AddDebugField("id", DataType::INT64);
    f.schema->set_primary_field_id(f.int64_fid);

    f.raw_data =
        DataGen(f.schema, kNullableElemN, 42, 0, 1, kNullableElemArrayLen);

    f.flat_data.resize(kNullableElemN * kNullableElemArrayLen *
                       kNullableElemDim);
    for (int i = 0; i < f.raw_data.raw_->fields_data_size(); ++i) {
        auto* fd = f.raw_data.raw_->mutable_fields_data(i);
        if (fd->field_id() != f.vec_fid.get()) {
            continue;
        }

        auto* vec_array = fd->mutable_vectors()->mutable_vector_array();
        for (int row = 0; row < kNullableElemN; ++row) {
            auto* row_data = vec_array->mutable_data(row)
                                 ->mutable_float_vector()
                                 ->mutable_data();
            row_data->Clear();
            for (int elem = 0; elem < kNullableElemArrayLen; ++elem) {
                const int axis = row * kNullableElemArrayLen + elem;
                for (int dim = 0; dim < kNullableElemDim; ++dim) {
                    const float value = axis == dim ? 1.0f : 0.0f;
                    row_data->Add(value);
                    f.flat_data[(row * kNullableElemArrayLen + elem) *
                                    kNullableElemDim +
                                dim] = value;
                }
            }
        }

        auto* valid_data = fd->mutable_vectors()->mutable_valid_data();
        valid_data->Clear();
        for (int row = 0; row < kNullableElemN; ++row) {
            valid_data->Add(true);
        }
        break;
    }

    const size_t target_off = kNullableElemTargetGlobal * kNullableElemDim;
    f.query_data.assign(f.flat_data.begin() + target_off,
                        f.flat_data.begin() + target_off + kNullableElemDim);
    return f;
}

inline bool
IsBitmapRowValid(const std::vector<uint8_t>& valid_bitmap, int64_t row) {
    return (valid_bitmap[row >> 3] >> (row & 0x07)) & 1;
}

inline std::vector<uint8_t>
BuildFieldValidBitmap(const GeneratedData& data, FieldId field_id) {
    const auto row_count = data.raw_->num_rows();
    std::vector<uint8_t> valid_bitmap((row_count + 7) / 8, 0);
    for (int i = 0; i < data.raw_->fields_data_size(); ++i) {
        const auto& fd = data.raw_->fields_data(i);
        if (fd.field_id() != field_id.get()) {
            continue;
        }
        const auto& row_valid_data = GetFieldDataRowValidData(fd);
        for (int row = 0; row < row_count; ++row) {
            const bool valid =
                row_valid_data.empty() ? true : row_valid_data[row];
            if (valid) {
                valid_bitmap[row >> 3] |= (1 << (row & 0x07));
            }
        }
        return valid_bitmap;
    }
    return valid_bitmap;
}

inline NullableElementSearchFixture
MakeNullableElementSearchWithNullAndEmptyRowsFixture() {
    constexpr int kRows = 3;
    constexpr int kTargetRow = 2;
    constexpr int kTargetElem = 0;

    NullableElementSearchFixture f;
    f.schema = std::make_shared<Schema>();
    f.vec_fid = f.schema->AddDebugVectorArrayField("structA[array_vec]",
                                                   DataType::VECTOR_FLOAT,
                                                   kNullableElemDim,
                                                   knowhere::metric::L2,
                                                   /*nullable=*/true);
    f.int64_fid = f.schema->AddDebugField("id", DataType::INT64);
    f.schema->set_primary_field_id(f.int64_fid);

    f.raw_data = DataGen(f.schema, kRows, 42, 0, 1, kNullableElemArrayLen);

    for (int i = 0; i < f.raw_data.raw_->fields_data_size(); ++i) {
        auto* fd = f.raw_data.raw_->mutable_fields_data(i);
        if (fd->field_id() != f.vec_fid.get()) {
            continue;
        }

        auto* vec_array = fd->mutable_vectors()->mutable_vector_array();
        for (int row = 0; row < kRows; ++row) {
            vec_array->mutable_data(row)
                ->mutable_float_vector()
                ->mutable_data()
                ->Clear();
        }

        auto* target_row = vec_array->mutable_data(kTargetRow)
                               ->mutable_float_vector()
                               ->mutable_data();
        const std::array<float, kNullableElemArrayLen * kNullableElemDim>
            target_values{7.0F, 7.0F, 7.0F, 7.0F, 1.0F, 0.0F, 0.0F, 0.0F};
        target_row->Add(target_values.begin(), target_values.end());

        auto* valid_data = fd->mutable_vectors()->mutable_valid_data();
        valid_data->Clear();
        valid_data->Add(false);  // row 0: null
        valid_data->Add(true);   // row 1: empty
        valid_data->Add(true);   // row 2: two vectors
        break;
    }

    f.flat_data = {7.0F, 7.0F, 7.0F, 7.0F, 1.0F, 0.0F, 0.0F, 0.0F};
    f.query_data.assign(f.flat_data.begin(),
                        f.flat_data.begin() + kNullableElemDim);
    return f;
}

inline NullableElementSearchFixture
MakeNullableElementSearchWithOnlyNullRowsFixture() {
    NullableElementSearchFixture f;
    f.schema = std::make_shared<Schema>();
    f.vec_fid = f.schema->AddDebugVectorArrayField("structA[array_vec]",
                                                   DataType::VECTOR_FLOAT,
                                                   kNullableElemDim,
                                                   knowhere::metric::L2,
                                                   /*nullable=*/true);
    f.int64_fid = f.schema->AddDebugField("id", DataType::INT64);
    f.schema->set_primary_field_id(f.int64_fid);

    f.raw_data =
        DataGen(f.schema, kNullableElemN, 42, 0, 1, kNullableElemArrayLen);

    for (int i = 0; i < f.raw_data.raw_->fields_data_size(); ++i) {
        auto* fd = f.raw_data.raw_->mutable_fields_data(i);
        if (fd->field_id() != f.vec_fid.get()) {
            continue;
        }

        auto* vec_array = fd->mutable_vectors()->mutable_vector_array();
        for (int row = 0; row < kNullableElemN; ++row) {
            vec_array->mutable_data(row)
                ->mutable_float_vector()
                ->mutable_data()
                ->Clear();
        }

        auto* valid_data = fd->mutable_vectors()->mutable_valid_data();
        valid_data->Clear();
        for (int row = 0; row < kNullableElemN; ++row) {
            valid_data->Add(false);
        }
        break;
    }

    f.query_data.assign(kNullableElemDim, 0.0F);
    return f;
}

inline proto::common::PlaceholderGroup
MakeElementLevelPlaceholder(const std::vector<float>& query_data) {
    auto raw = CreatePlaceholderGroupFromBlob<milvus::FloatVector>(
        /*num_queries=*/1, query_data.size(), query_data.data());
    raw.mutable_placeholders(0)->set_element_level(true);
    return raw;
}

inline void
LoadElementHnswIndex(SegmentSealed* segment,
                     FieldId vec_fid,
                     const std::vector<float>& flat_data) {
    // Build with one thread. The target is a far outlier, and a concurrent
    // HNSW build can prune every edge that points to it. The target is then
    // unreachable from the entry point and no search returns it (#56383).
    auto build_conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                                     {knowhere::meta::DEVICE_ID, 0},
                                     {knowhere::meta::NUM_BUILD_THREAD, "1"}};
    auto indexing = BuildTestVectorIndex<float>(kElemN * kElemArrayLen,
                                                kElemDim,
                                                flat_data.data(),
                                                knowhere::IndexEnum::INDEX_HNSW,
                                                knowhere::metric::L2,
                                                std::move(build_conf));
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);
}

inline std::unique_ptr<SegmentSealed>
CreateNullableSealedSegment(const NullableElementSearchFixture& f) {
    auto segment = CreateSealedSegment(f.schema);
    LoadGeneratedDataIntoSegment(
        f.raw_data, segment.get(), false, GetExcludedFieldIds(f.schema, {}));

    auto vec_array_values = f.raw_data.get_col<VectorFieldProto>(f.vec_fid);
    auto valid_bitmap = BuildFieldValidBitmap(f.raw_data, f.vec_fid);
    std::vector<milvus::VectorArray> vector_arrays;
    vector_arrays.reserve(vec_array_values.size());
    for (int64_t row = 0; row < f.raw_data.raw_->num_rows(); ++row) {
        if (IsBitmapRowValid(valid_bitmap, row)) {
            vector_arrays.emplace_back(vec_array_values[row], false);
        }
    }

    auto field_data = storage::CreateFieldData(DataType::VECTOR_ARRAY,
                                               DataType::VECTOR_FLOAT,
                                               /*nullable=*/true,
                                               kNullableElemDim);
    field_data->FillFieldData(vector_arrays.data(),
                              valid_bitmap.data(),
                              f.raw_data.raw_->num_rows(),
                              0);

    auto storage_config = gen_local_storage_config(TestLocalPath);
    auto cm = storage::CreateChunkManager(storage_config);
    auto field_data_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                          kPartitionID,
                                                          kSegmentID,
                                                          f.vec_fid.get(),
                                                          {field_data},
                                                          cm);
    segment->LoadFieldData(field_data_info);
    return segment;
}

inline void
LoadNullableElementFlatIndex(SegmentSealed* segment,
                             FieldId vec_fid,
                             const std::vector<float>& flat_data) {
    auto indexing = GenVecIndexing(kNullableElemN * kNullableElemArrayLen,
                                   kNullableElemDim,
                                   flat_data.data(),
                                   knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);
}

inline void
LoadNullableElementFlatIndexWithValidRows(SegmentSealed* segment,
                                          FieldId vec_fid,
                                          const std::vector<float>& flat_data,
                                          const std::vector<bool>& valid_rows) {
    auto indexing = GenVecIndexing(flat_data.size() / kNullableElemDim,
                                   kNullableElemDim,
                                   flat_data.data(),
                                   knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    LoadIndexInfo load_index_info{};
    load_index_info.field_id = vec_fid.get();
    SetTestIndexMetadata(
        load_index_info, *indexing, milvus::index::families::kVectorMem);
    load_index_info.index_params = GenIndexParams(indexing.get());
    load_index_info.index = CreateTestIndex("test", std::move(indexing));
    load_index_info.index_params["metric_type"] = knowhere::metric::L2;
    load_index_info.field_type = DataType::VECTOR_ARRAY;
    load_index_info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(load_index_info);
}

inline void
ExpectElementLevelShape(const milvus::SearchResult& sr) {
    ASSERT_TRUE(sr.element_level_);
    ASSERT_FALSE(sr.seg_offsets_.empty());
    ASSERT_EQ(sr.element_indices_.size(), sr.seg_offsets_.size());
    for (size_t i = 0; i < sr.seg_offsets_.size(); ++i) {
        if (sr.seg_offsets_[i] < 0) {
            continue;
        }
        ASSERT_GE(sr.element_indices_[i], 0);
        ASSERT_LT(sr.element_indices_[i], kElemArrayLen);
    }
}

inline void
ExpectSortedAscending(const milvus::SearchResult& sr) {
    int valid = 0;
    for (size_t i = 0; i < sr.distances_.size(); ++i) {
        if (sr.seg_offsets_[i] < 0) {
            continue;
        }
        ++valid;
        if (i > 0 && sr.seg_offsets_[i - 1] >= 0) {
            ASSERT_LE(sr.distances_[i - 1], sr.distances_[i]);
        }
    }
    ASSERT_GT(valid, 0);
}

inline void
ExpectWithinRadius(const milvus::SearchResult& sr, float radius) {
    for (size_t i = 0; i < sr.seg_offsets_.size(); ++i) {
        if (sr.seg_offsets_[i] < 0) {
            continue;
        }
        ASSERT_LT(sr.distances_[i], radius);
        ASSERT_GE(sr.distances_[i], 0.0f);
    }
}

// Exact path (BF): the target element must sit at index 0 with distance ~0.
inline void
ExpectTopOneIsTarget(const milvus::SearchResult& sr) {
    ASSERT_FALSE(sr.seg_offsets_.empty());
    ASSERT_EQ(sr.seg_offsets_[0], kElemTargetDoc);
    ASSERT_EQ(sr.element_indices_[0], kElemTargetElem);
    ASSERT_NEAR(sr.distances_[0], 0.0f, 1e-5f);
}

// Approximate path (HNSW): the target must appear in the top-K, but may not
// be strictly first.
inline void
ExpectTargetInTopK(const milvus::SearchResult& sr) {
    bool found = false;
    for (size_t i = 0; i < sr.seg_offsets_.size(); ++i) {
        if (sr.seg_offsets_[i] == kElemTargetDoc &&
            sr.element_indices_[i] == kElemTargetElem) {
            found = true;
            EXPECT_NEAR(sr.distances_[i], 0.0f, 1e-3f);
            break;
        }
    }
    ASSERT_TRUE(found) << "Target (doc=" << kElemTargetDoc
                       << ", elem=" << kElemTargetElem
                       << ") not found in approximate search result";
}

inline std::unique_ptr<SearchResult>
RunNullableElementSearch(SegmentInterface* segment,
                         const NullableElementSearchFixture& f) {
    ScopedSchemaHandle handle(*f.schema);
    auto plan_bytes =
        handle.ParseSearch("",
                           "structA[array_vec]",
                           /*topK=*/kNullableElemN * kNullableElemArrayLen,
                           knowhere::metric::L2,
                           R"({"ef": 50})",
                           3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    return segment->Search(plan.get(), ph_group.get(), 1L << 63);
}

inline void
ExpectNullableTargetTopOne(const milvus::SearchResult& sr) {
    ASSERT_TRUE(sr.element_level_);
    ASSERT_FALSE(sr.seg_offsets_.empty());
    ASSERT_EQ(sr.seg_offsets_[0], kNullableElemTargetDoc);
    ASSERT_EQ(sr.element_indices_[0], kNullableElemTargetElem);
    ASSERT_NEAR(sr.distances_[0], 0.0f, 1e-5f);
}

inline void
ExpectTopOne(const milvus::SearchResult& sr,
             int64_t expected_doc,
             int32_t expected_elem) {
    ASSERT_TRUE(sr.element_level_);
    ASSERT_FALSE(sr.seg_offsets_.empty());
    ASSERT_EQ(sr.seg_offsets_[0], expected_doc);
    ASSERT_EQ(sr.element_indices_[0], expected_elem);
    ASSERT_NEAR(sr.distances_[0], 0.0f, 1e-5f);
}

}  // namespace

TEST(ElementVectorSearch, NullableSealedBruteForce_ElementBitset) {
    auto f = MakeNullableElementSearchFixture();
    auto segment = CreateNullableSealedSegment(f);

    auto sr = RunNullableElementSearch(segment.get(), f);
    ASSERT_NE(sr, nullptr);
    ExpectNullableTargetTopOne(*sr);
}

TEST(ElementVectorSearch, DirectSearchWithOnlyNullRowsReturnsEmpty) {
    auto f = MakeNullableElementSearchWithOnlyNullRowsFixture();
    auto segment = CreateNullableSealedSegment(f);

    std::unique_ptr<SearchResult> sr;
    ASSERT_NO_THROW(sr = RunNullableElementSearch(segment.get(), f));
    ASSERT_NE(sr, nullptr);
    EXPECT_TRUE(sr->element_level_);
    EXPECT_TRUE(sr->seg_offsets_.empty());
    EXPECT_EQ(sr->total_data_cnt_, 0);
}

TEST(ElementVectorSearch, DirectSearchMarksConvertedBitsetElementLevel) {
    auto f = MakeNullableElementSearchFixture();
    auto segment = CreateNullableSealedSegment(f);

    std::unique_ptr<SearchResult> sr;
    ASSERT_NO_THROW(sr = RunNullableElementSearch(segment.get(), f));
    ASSERT_NE(sr, nullptr);
    EXPECT_EQ(sr->total_data_cnt_, kNullableElemN * kNullableElemArrayLen);
    ExpectNullableTargetTopOne(*sr);
}

TEST(ElementVectorSearch, NullableSealedIndex_ElementBitset) {
    auto f = MakeNullableElementSearchFixture();
    auto segment = CreateNullableSealedSegment(f);
    LoadNullableElementFlatIndex(segment.get(), f.vec_fid, f.flat_data);

    auto sr = RunNullableElementSearch(segment.get(), f);
    ASSERT_NE(sr, nullptr);
    ExpectNullableTargetTopOne(*sr);
}

TEST(ElementVectorSearch, NullableSealedBruteForce_NullAndEmptyRows) {
    auto f = MakeNullableElementSearchWithNullAndEmptyRowsFixture();
    auto segment = CreateNullableSealedSegment(f);

    auto sr = RunNullableElementSearch(segment.get(), f);
    ASSERT_NE(sr, nullptr);
    ExpectTopOne(*sr, /*expected_doc=*/2, /*expected_elem=*/0);
}

TEST(ElementVectorSearch, NullableSealedIndex_NullAndEmptyRows) {
    auto f = MakeNullableElementSearchWithNullAndEmptyRowsFixture();
    auto segment = CreateNullableSealedSegment(f);
    LoadNullableElementFlatIndexWithValidRows(
        segment.get(), f.vec_fid, f.flat_data, {false, true, true});

    auto sr = RunNullableElementSearch(segment.get(), f);
    ASSERT_NE(sr, nullptr);
    ExpectTopOne(*sr, /*expected_doc=*/2, /*expected_elem=*/0);
}

TEST(ElementVectorSearch, NullableGrowingBruteForce_ElementBitset) {
    auto f = MakeNullableElementSearchFixture();
    auto segment = CreateGrowingSegment(f.schema, empty_index_meta);
    segment->PreInsert(kNullableElemN);
    segment->Insert(0,
                    kNullableElemN,
                    f.raw_data.row_ids_.data(),
                    f.raw_data.timestamps_.data(),
                    f.raw_data.SharedRaw());

    auto sr = RunNullableElementSearch(segment.get(), f);
    ASSERT_NE(sr, nullptr);
    ExpectNullableTargetTopOne(*sr);
}

TEST(ElementVectorSearch, GrowingBruteForce_RangeSearch) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateGrowingSegment(f.schema, empty_index_meta);
    segment->PreInsert(kElemN);
    segment->Insert(0,
                    kElemN,
                    f.raw_data.row_ids_.data(),
                    f.raw_data.timestamps_.data(),
                    f.raw_data.SharedRaw());

    ScopedSchemaHandle handle(*f.schema);
    const float radius = 1e6f;
    const std::string search_params =
        R"({"radius": )" + std::to_string(radius) + R"(, "range_filter": 0.0})";
    auto plan_bytes = handle.ParseSearch(
        "", "structA[array_vec]", kElemTopK, "L2", search_params, 3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectWithinRadius(*sr, radius);
    ExpectTopOneIsTarget(*sr);
}

TEST(ElementVectorSearch, GrowingBruteForce_IteratorV2) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateGrowingSegment(f.schema, empty_index_meta);
    segment->PreInsert(kElemN);
    segment->Insert(0,
                    kElemN,
                    f.raw_data.row_ids_.data(),
                    f.raw_data.timestamps_.data(),
                    f.raw_data.SharedRaw());

    ScopedSchemaHandle handle(*f.schema);
    auto plan_bytes =
        handle.ParseSearchIterator("",
                                   "structA[array_vec]",
                                   kElemTopK,
                                   "L2",
                                   R"({"ef": 50})",
                                   static_cast<uint32_t>(kElemTopK),
                                   "",
                                   std::nullopt,
                                   3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectSortedAscending(*sr);
    ExpectTopOneIsTarget(*sr);
}

TEST(ElementVectorSearch, SealedBruteForce_RangeSearch) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateSealedWithFieldDataLoaded(f.schema, f.raw_data);

    ScopedSchemaHandle handle(*f.schema);
    const float radius = 1e6f;
    const std::string search_params =
        R"({"radius": )" + std::to_string(radius) + R"(, "range_filter": 0.0})";
    auto plan_bytes = handle.ParseSearch(
        "", "structA[array_vec]", kElemTopK, "L2", search_params, 3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectWithinRadius(*sr, radius);
    ExpectTopOneIsTarget(*sr);
}

TEST(ElementVectorSearch, SealedBruteForce_IteratorV2) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateSealedWithFieldDataLoaded(f.schema, f.raw_data);

    ScopedSchemaHandle handle(*f.schema);
    auto plan_bytes =
        handle.ParseSearchIterator("",
                                   "structA[array_vec]",
                                   kElemTopK,
                                   "L2",
                                   R"({"ef": 50})",
                                   static_cast<uint32_t>(kElemTopK),
                                   "",
                                   std::nullopt,
                                   3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectSortedAscending(*sr);
    ExpectTopOneIsTarget(*sr);
}

TEST(ElementVectorSearch, SealedIndex_RangeSearch) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateSealedWithFieldDataLoaded(f.schema, f.raw_data);
    LoadElementHnswIndex(segment.get(), f.vec_fid, f.flat_data);

    ScopedSchemaHandle handle(*f.schema);
    const float radius = 1e6f;
    const std::string search_params = R"({"ef": 50, "radius": )" +
                                      std::to_string(radius) +
                                      R"(, "range_filter": 0.0})";
    auto plan_bytes = handle.ParseSearch(
        "", "structA[array_vec]", kElemTopK, "L2", search_params, 3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectWithinRadius(*sr, radius);
    ExpectTargetInTopK(*sr);
}

TEST(ElementVectorSearch, SealedIndex_IteratorV2) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateSealedWithFieldDataLoaded(f.schema, f.raw_data);
    LoadElementHnswIndex(segment.get(), f.vec_fid, f.flat_data);

    ScopedSchemaHandle handle(*f.schema);
    auto plan_bytes =
        handle.ParseSearchIterator("",
                                   "structA[array_vec]",
                                   kElemTopK,
                                   "L2",
                                   R"({"ef": 50})",
                                   static_cast<uint32_t>(kElemTopK),
                                   "",
                                   std::nullopt,
                                   3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectSortedAscending(*sr);
    ExpectTargetInTopK(*sr);
}

// ---- Multi-chunk growing -------------------------------------------------
// Default chunk_rows is 1024, so the 6 tests above fit in one chunk. Here
// we shrink chunk_rows so N=200 spans ~4 chunks, exercising the per-chunk
// flatten loop in SearchOnGrowing.cpp and the chunk merge in
// ChunkMergeIterator.

namespace {

constexpr int64_t kElemChunkRows = 64;

inline SegmentGrowingPtr
CreateMultiChunkGrowingSegment(const ElementSearchFixture& f) {
    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(kElemChunkRows);
    auto segment = CreateGrowingSegment(f.schema, empty_index_meta, 1, config);
    segment->PreInsert(kElemN);
    segment->Insert(0,
                    kElemN,
                    f.raw_data.row_ids_.data(),
                    f.raw_data.timestamps_.data(),
                    f.raw_data.SharedRaw());
    static_assert(kElemN > kElemChunkRows,
                  "N must exceed chunk_rows to exercise multi-chunk paths");
    return segment;
}

}  // namespace

TEST(ElementVectorSearch, GrowingMultiChunk_RangeSearch) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateMultiChunkGrowingSegment(f);

    ScopedSchemaHandle handle(*f.schema);
    const float radius = 1e6f;
    const std::string search_params =
        R"({"radius": )" + std::to_string(radius) + R"(, "range_filter": 0.0})";
    auto plan_bytes = handle.ParseSearch(
        "", "structA[array_vec]", kElemTopK, "L2", search_params, 3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectWithinRadius(*sr, radius);
    ExpectTopOneIsTarget(*sr);
}

TEST(ElementVectorSearch, GrowingMultiChunk_IteratorV2) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateMultiChunkGrowingSegment(f);

    ScopedSchemaHandle handle(*f.schema);
    auto plan_bytes =
        handle.ParseSearchIterator("",
                                   "structA[array_vec]",
                                   kElemTopK,
                                   "L2",
                                   R"({"ef": 50})",
                                   static_cast<uint32_t>(kElemTopK),
                                   "",
                                   std::nullopt,
                                   3);
    auto plan =
        CreateSearchPlanByExpr(f.schema, plan_bytes.data(), plan_bytes.size());

    auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
    ASSERT_NE(sr, nullptr);
    ExpectElementLevelShape(*sr);
    ExpectSortedAscending(*sr);
    ExpectTopOneIsTarget(*sr);
}

// ---- Iterator_v2: consecutive NextBatch rounds ---------------------------
// Each search call runs exactly one NextBatch. Chain rounds by feeding the
// previous batch's last distance as last_bound: post-round distances must
// stay strictly greater than that bound (L2, lower-is-better).

TEST(ElementVectorSearch, SealedBruteForce_IteratorV2_MultiBatch) {
    auto f = MakeElementSearchFixture();
    auto segment = CreateSealedWithFieldDataLoaded(f.schema, f.raw_data);

    ScopedSchemaHandle handle(*f.schema);
    std::optional<float> last_bound;
    std::set<std::pair<int64_t, int32_t>> seen;
    const int kRounds = 3;
    for (int round = 0; round < kRounds; ++round) {
        auto plan_bytes =
            handle.ParseSearchIterator("",
                                       "structA[array_vec]",
                                       kElemTopK,
                                       "L2",
                                       R"({"ef": 50})",
                                       static_cast<uint32_t>(kElemTopK),
                                       "",
                                       last_bound,
                                       3);
        auto plan = CreateSearchPlanByExpr(
            f.schema, plan_bytes.data(), plan_bytes.size());
        auto ph_group_raw = MakeElementLevelPlaceholder(f.query_data);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
        auto sr = segment->Search(plan.get(), ph_group.get(), 1L << 63);
        ASSERT_NE(sr, nullptr);
        ExpectElementLevelShape(*sr);
        ExpectSortedAscending(*sr);

        float round_last = last_bound.value_or(-1.0f);
        for (size_t i = 0; i < sr->seg_offsets_.size(); ++i) {
            if (sr->seg_offsets_[i] < 0) {
                continue;
            }
            if (last_bound.has_value()) {
                ASSERT_GT(sr->distances_[i], *last_bound)
                    << "round " << round
                    << " returned a distance not strictly past last_bound";
            }
            auto key =
                std::make_pair(sr->seg_offsets_[i], sr->element_indices_[i]);
            ASSERT_TRUE(seen.insert(key).second)
                << "iterator returned duplicate (doc=" << key.first
                << ", elem=" << key.second << ") across rounds";
            round_last = sr->distances_[i];
        }
        last_bound = round_last;
    }
    ASSERT_GE(seen.size(), static_cast<size_t>(kElemTopK))
        << "multi-batch iterator should accumulate strictly more results "
        << "than a single batch";
}

// A filter that cannot consume offset input (text match, GIS) makes
// PhyIterativeFilterNode fall back to evaluating the whole segment.
// SearchResult::element_level_ is a property of the placeholder -- an
// emb-list / struct-array vector field -- not of the filter expression, so
// "element-level placeholder + non-native filter" is a legal plan that lands
// in that fallback. It must return element-level results instead of tripping
// an assertion.
TEST(ElementFilterSealed, NonNativeFilterOnElementLevelSearch) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    const int dim = 16;
    const size_t N = 200;
    const int array_len = 3;

    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField("structA[array_vec]",
                                                    DataType::VECTOR_FLOAT,
                                                    dim,
                                                    knowhere::metric::L2);
    auto int64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    // A doc-level VARCHAR with text match enabled: text_match() does not
    // support offset input, which is what forces the non-native fallback.
    std::map<std::string, std::string> match_params;
    const FieldId text_fid(102);
    {
        FieldMeta f(FieldName("doc_text"),
                    text_fid,
                    DataType::VARCHAR,
                    65536,
                    false,
                    true,
                    true,
                    match_params,
                    std::nullopt);
        schema->AddField(std::move(f));
    }

    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != text_fid.get()) {
            continue;
        }
        auto* str_col = field_data->mutable_scalars()
                            ->mutable_string_data()
                            ->mutable_data();
        for (size_t row = 0; row < N; row++) {
            str_col->at(row) = (row % 2 == 0) ? "football match" : "swimming";
        }
        break;
    }

    auto segment = CreateSealedWithFieldDataLoaded(schema, raw_data);
    segment->CreateTextIndex(text_fid);

    const int topK = 5;
    ScopedSchemaHandle handle(*schema);

    auto run = [&](const std::string& search_params) {
        auto plan_bytes = handle.ParseSearch("text_match(doc_text, 'football')",
                                             "structA[array_vec]",
                                             topK,
                                             knowhere::metric::L2,
                                             search_params,
                                             3);
        auto plan = CreateSearchPlanByExpr(
            schema, plan_bytes.data(), plan_bytes.size());
        // CreatePlaceholderGroupForType is a member of the parameterized
        // fixtures above; this is a plain TEST, and the vector field is
        // VECTOR_FLOAT, so build the element-level group directly.
        auto ph_group_raw = CreatePlaceholderGroup<milvus::FloatVector>(
            1, dim, 1024, /*element_level=*/true);
        auto ph_group =
            ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
        return segment->Search(plan.get(), ph_group.get(), 1L << 63);
    };

    // Before the fix this threw SegcoreError from Assert(!element_level) in
    // PhyIterativeFilterNode's non-native branch.
    auto iterative = run(R"({"ef": 50, "hints": "iterative_filter"})");
    ASSERT_NE(iterative, nullptr);
    ASSERT_TRUE(iterative->element_level_);
    ASSERT_FALSE(iterative->seg_offsets_.empty());
    ASSERT_EQ(iterative->element_indices_.size(),
              iterative->seg_offsets_.size());

    // Every returned doc must actually satisfy the filter, and the element
    // index must stay inside the array.
    auto ids = raw_data.get_col<int64_t>(int64_fid);
    for (size_t i = 0; i < iterative->seg_offsets_.size(); i++) {
        auto doc = iterative->seg_offsets_[i];
        if (doc == INVALID_SEG_OFFSET) {
            continue;
        }
        EXPECT_EQ(doc % 2, 0) << "doc " << doc << " does not match 'football'";
        EXPECT_GE(iterative->element_indices_[i], 0);
        EXPECT_LT(iterative->element_indices_[i], array_len);
    }

    // The iterative-filter plan must agree with the ordinary plan.
    auto ordinary = run(R"({"ef": 50})");
    ASSERT_NE(ordinary, nullptr);
    ASSERT_TRUE(ordinary->element_level_);
    EXPECT_EQ(iterative->seg_offsets_, ordinary->seg_offsets_);
    EXPECT_EQ(iterative->element_indices_, ordinary->element_indices_);
}

// Nullable embedding-list regression. Null rows exist logically (as empty
// placeholders) but are NOT stored physically -- the column uses
// mapping/compact storage -- so the flattened element count (1) runs below
// the row count (3) and the physical row count (2) runs below the logical
// one. chunk_rows=1 puts every stored row in its own physical chunk. The
// only element in the segment lives at logical doc 2, element 0; both the
// brute-force and the iterator-v2 paths must find it, and bulk_subscript
// must hand back null / valid-empty / valid rows unchanged.
TEST(ElementFilterGrowingNullable, SearchAndSubscriptAcrossPhysicalChunks) {
    constexpr int64_t N = 3;
    constexpr int dim = 4;
    auto schema = std::make_shared<Schema>();
    auto vec_fid = schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, dim, "L2", true);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    auto raw_data = DataGen(schema, N, 42, 0, 1, 1);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != vec_fid.get()) {
            continue;
        }
        auto* rows = field_data->mutable_vectors()
                         ->mutable_vector_array()
                         ->mutable_data();
        rows->Clear();
        // doc 0: null placeholder; doc 1: valid but empty.
        for (int r = 0; r < 2; ++r) {
            auto* row = rows->Add();
            row->set_dim(dim);
            row->mutable_float_vector();
        }
        // doc 2: the single element in the whole segment.
        auto* target = rows->Add();
        target->set_dim(dim);
        for (int d = 0; d < dim; ++d) {
            target->mutable_float_vector()->add_data(1.0f + d);
        }
        auto* valid_data = field_data->mutable_vectors()->mutable_valid_data();
        valid_data->Clear();
        valid_data->Add(false);
        valid_data->Add(true);
        valid_data->Add(true);
        break;
    }

    SegcoreConfig config;
    config.set_chunk_rows(1);
    auto segment = CreateGrowingSegment(schema, empty_index_meta, 1, config);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.SharedRaw());

    auto growing_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing_impl, nullptr);
    auto offsets = growing_impl->GetStructElementOffsets(vec_fid);
    ASSERT_NE(offsets, nullptr);
    ASSERT_EQ(offsets->GetRowCount(), N);
    ASSERT_EQ(offsets->GetTotalElementCount(), 1);

    ScopedSchemaHandle handle(*schema);
    const int topK = 3;

    auto run_and_check =
        [&](std::vector<char> plan_bytes) {
            auto plan = CreateSearchPlanByExpr(
                schema, plan_bytes.data(), plan_bytes.size());
            ASSERT_NE(plan, nullptr);
            auto ph_group_raw =
                CreatePlaceholderGroup<milvus::FloatVector>(1, dim, 1024);
            auto ph_group = ParsePlaceholderGroup(
                plan.get(), ph_group_raw.SerializeAsString());
            auto search_result =
                segment->Search(plan.get(), ph_group.get(), 1L << 63);
            ASSERT_NE(search_result, nullptr);
            ASSERT_TRUE(search_result->element_level_);
            bool found = false;
            for (size_t i = 0; i < search_result->seg_offsets_.size(); ++i) {
                const auto doc = search_result->seg_offsets_[i];
                if (doc == INVALID_SEG_OFFSET) {
                    continue;
                }
                EXPECT_EQ(doc, 2);
                EXPECT_EQ(search_result->element_indices_[i], 0);
                found = true;
            }
            EXPECT_TRUE(found)
                << "the single element (doc 2, elem 0) was not returned";
        };

    // Brute-force path.
    run_and_check(handle.ParseSearch(
        "id >= 0", "structA[array_vec]", topK, "L2", R"({"ef": 50})"));
    // Iterator-v2 path.
    run_and_check(handle.ParseSearchIterator(
        "id >= 0", "structA[array_vec]", topK, "L2", R"({"ef": 50})", 3));

    // bulk_subscript across the null / valid-empty / target rows (the
    // retrieve and flush read path).
    const int64_t seg_offsets[] = {0, 1, 2};
    auto data_array =
        segment->bulk_subscript(/*op_ctx=*/nullptr, vec_fid, seg_offsets, N);
    ASSERT_NE(data_array, nullptr);
    const auto& valid_data = GetFieldDataRowValidData(*data_array);
    ASSERT_EQ(valid_data.size(), N);
    EXPECT_FALSE(valid_data[0]);
    EXPECT_TRUE(valid_data[1]);
    EXPECT_TRUE(valid_data[2]);
    const auto& out_rows = data_array->vectors().vector_array().data();
    ASSERT_EQ(out_rows.size(), N);
    EXPECT_EQ(out_rows[1].float_vector().data_size(), 0);
    ASSERT_EQ(out_rows[2].float_vector().data_size(), dim);
    EXPECT_FLOAT_EQ(out_rows[2].float_vector().data(0), 1.0f);
}

// Element-level brute-force search on an element-nullable VECTOR_ARRAY. The
// column stores only valid vectors; search must filter and report logical
// element ids (null elements keep their slot) and never return a null
// element. Results are checked against an exact oracle and against the same
// data in a non-element-nullable field whose null positions are filtered out.
namespace {

constexpr int kEnDim = 4;
constexpr int64_t kEnRows = 48;
constexpr int64_t kEnTopK = 12;
constexpr int32_t kEnPriceFloor = 50;

struct ElementNullableLayout {
    // vectors[row][elem] holds kEnDim floats for every logical element.
    std::vector<std::vector<std::vector<float>>> vectors;
    std::vector<std::vector<bool>> element_valid;
    std::vector<bool> row_valid;
};

inline int32_t
EnPrice(int64_t row, int64_t elem) {
    return static_cast<int32_t>(row * 10 + elem + 1);
}

// Row r has r % 4 logical elements; every 7th row has three null elements;
// other rows null every element with (r + j) % 3 == 1. With row nulls
// enabled, every 11th row is null and contributes no elements.
inline ElementNullableLayout
MakeElementNullableLayout(bool with_null_rows) {
    std::mt19937 rng(20261019);
    std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
    ElementNullableLayout layout;
    layout.vectors.resize(kEnRows);
    layout.element_valid.resize(kEnRows);
    layout.row_valid.resize(kEnRows);
    for (int64_t r = 0; r < kEnRows; ++r) {
        const bool row_valid = !(with_null_rows && r % 11 == 6);
        const bool all_null = r % 7 == 3;
        const int64_t len = !row_valid ? 0 : (all_null ? 3 : r % 4);
        layout.row_valid[r] = row_valid;
        for (int64_t j = 0; j < len; ++j) {
            std::vector<float> v(kEnDim);
            for (auto& x : v) {
                x = dist(rng);
            }
            layout.vectors[r].push_back(std::move(v));
            layout.element_valid[r].push_back(!all_null && (r + j) % 3 != 1);
        }
    }
    return layout;
}

struct ElementNullableSchema {
    SchemaPtr schema;
    FieldId vec;
    FieldId price;
    FieldId pk;
};

inline ElementNullableSchema
MakeElementNullableSchema(bool element_nullable, bool row_nullable) {
    ElementNullableSchema s;
    s.schema = std::make_shared<Schema>();
    s.vec = s.schema->AddDebugVectorArrayField("structA[vec]",
                                               DataType::VECTOR_FLOAT,
                                               kEnDim,
                                               knowhere::metric::L2,
                                               row_nullable,
                                               element_nullable);
    s.price =
        s.schema->AddDebugArrayField("structA[price]", DataType::INT32, false);
    s.pk = s.schema->AddDebugField("id", DataType::INT64);
    s.schema->set_primary_field_id(s.pk);
    return s;
}

// element_nullable=true stores null elements as nulls. Otherwise every
// logical vector is stored and null positions get price -1, so an
// element_filter on price > kEnPriceFloor drops exactly those positions.
inline GeneratedData
BuildElementNullableData(const ElementNullableSchema& s,
                         const ElementNullableLayout& layout,
                         int64_t row_begin,
                         int64_t row_end,
                         bool element_nullable,
                         bool row_nullable) {
    auto insert = std::make_unique<InsertRecordProto>();
    const auto n = row_end - row_begin;
    insert->set_num_rows(n);

    auto* pk_data = insert->add_fields_data();
    pk_data->set_field_id(s.pk.get());
    pk_data->set_type(proto::schema::DataType::Int64);

    auto* price_data = insert->add_fields_data();
    price_data->set_field_id(s.price.get());
    price_data->set_type(proto::schema::DataType::Array);
    auto* price_rows = price_data->mutable_scalars()->mutable_array_data();
    price_rows->set_element_type(proto::schema::DataType::Int32);

    auto* vec_data = insert->add_fields_data();
    vec_data->set_field_id(s.vec.get());
    vec_data->set_type(proto::schema::DataType::ArrayOfVector);
    vec_data->mutable_vectors()->set_dim(kEnDim);
    auto* vec_rows = vec_data->mutable_vectors()->mutable_vector_array();
    vec_rows->set_dim(kEnDim);
    vec_rows->set_element_type(proto::schema::DataType::FloatVector);

    for (int64_t r = row_begin; r < row_end; ++r) {
        pk_data->mutable_scalars()->mutable_long_data()->add_data(r);
        auto* price_row = price_rows->add_data();
        price_row->mutable_int_data();
        auto* vec_row = vec_rows->add_data();
        vec_row->set_dim(kEnDim);
        vec_row->mutable_float_vector();
        if (row_nullable) {
            vec_data->mutable_vectors()->add_valid_data(layout.row_valid[r]);
        }
        for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
            const bool valid = layout.element_valid[r][j];
            price_row->mutable_int_data()->add_data(
                element_nullable || valid ? EnPrice(r, j) : -1);
            if (element_nullable) {
                vec_row->add_valid_data(valid);
                if (!valid) {
                    continue;
                }
            }
            vec_row->mutable_float_vector()->mutable_data()->Add(
                layout.vectors[r][j].begin(), layout.vectors[r][j].end());
        }
    }

    GeneratedData data(std::move(insert));
    for (int64_t r = row_begin; r < row_end; ++r) {
        data.row_ids_.push_back(r);
        data.timestamps_.push_back(static_cast<Timestamp>(r + 1));
    }
    data.schema_ = s.schema;
    return data;
}

// Storage V1 binlogs cannot carry element-nullable VECTOR_ARRAY, so the sealed
// segment is written through storage V3. Rows are written in two batches so
// more than one chunk is produced and per-chunk logical element starts are
// exercised.
inline std::unique_ptr<SegmentSealed>
CreateElementNullableSealed(const ElementNullableSchema& s,
                            const ElementNullableLayout& layout,
                            bool element_nullable) {
    // Storage V3 segments carry the system columns.
    s.schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    s.schema->AddField(FieldName("Timestamp"),
                       TimestampFieldID,
                       DataType::INT64,
                       false,
                       std::nullopt);
    auto loon_schema = s.schema->ConvertToLoonArrowSchema();
    const auto& field_ids = s.schema->get_field_ids();
    auto build_batch = [&](int64_t row_begin, int64_t row_end) {
        auto data = BuildElementNullableData(
            s, layout, row_begin, row_end, element_nullable, false);
        const auto n = row_end - row_begin;
        arrow::ArrayVector columns;
        for (size_t i = 0; i < field_ids.size(); ++i) {
            const auto fid = field_ids[i];
            std::shared_ptr<arrow::Array> array;
            if (fid == s.vec && element_nullable) {
                // list<binary>: null entries are null elements.
                arrow::ListBuilder list(
                    arrow::default_memory_pool(),
                    std::make_shared<arrow::BinaryBuilder>());
                auto* values =
                    static_cast<arrow::BinaryBuilder*>(list.value_builder());
                for (int64_t r = row_begin; r < row_end; ++r) {
                    AssertInfo(list.Append().ok(), "append row failed");
                    for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
                        auto st = layout.element_valid[r][j]
                                      ? values->Append(
                                            reinterpret_cast<const uint8_t*>(
                                                layout.vectors[r][j].data()),
                                            kEnDim * sizeof(float))
                                      : values->AppendNull();
                        AssertInfo(st.ok(), "append element failed");
                    }
                }
                AssertInfo(list.Finish(&array).ok(), "finish failed");
            } else if (fid == RowFieldID || fid == TimestampFieldID) {
                arrow::Int64Builder builder;
                for (int64_t r = row_begin; r < row_end; ++r) {
                    AssertInfo(
                        builder.Append(fid == TimestampFieldID ? r + 1 : r)
                            .ok(),
                        "append failed");
                }
                AssertInfo(builder.Finish(&array).ok(), "finish failed");
            } else {
                const DataArray* field_array = nullptr;
                for (const auto& fd : data.raw_->fields_data()) {
                    if (fd.field_id() == fid.get()) {
                        field_array = &fd;
                    }
                }
                AssertInfo(field_array != nullptr, "missing field data");
                auto field_data = CreateFieldDataFromDataArray(
                    n, field_array, (*s.schema)[fid]);
                auto wrapper =
                    storage::ConvertFieldDataToArrowDataWrapper(field_data);
                std::shared_ptr<arrow::RecordBatch> batch;
                AssertInfo(wrapper->reader->ReadNext(&batch).ok() && batch,
                           "read field data failed");
                array = batch->column(0);
            }
            columns.push_back(std::move(array));
        }
        return arrow::RecordBatch::Make(loon_schema, n, columns);
    };

    const int64_t split = kEnRows / 2 + 1;
    const auto segment_path =
        (std::filesystem::temp_directory_path() /
         ("milvus_element_nullable_vector_v3_" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    // One commit per batch, so each batch lands in its own file and chunk.
    int64_t version = 0;
    for (auto [begin, end] : {std::pair<int64_t, int64_t>{0, split},
                              std::pair<int64_t, int64_t>{split, kEnRows}}) {
        version = test::WriteRecordBatchesToV3(
            s.schema,
            segment_path,
            {build_batch(begin, end)},
            test::GenerateColumnGroupPattern(s.schema));
    }

    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(kCollectionID);
    load_info.set_partitionid(kPartitionID);
    load_info.set_segmentid(kSegmentID);
    load_info.set_storageversion(STORAGE_V3);
    load_info.set_num_of_rows(kEnRows);
    load_info.set_manifest_path("{\"base_path\":\"" + segment_path +
                                "\",\"ver\":" + std::to_string(version) + "}");
    load_info.set_insert_channel("element-nullable-vector-test");
    auto segment = CreateSealedSegment(s.schema, empty_index_meta, kSegmentID);
    segment->SetLoadInfo(load_info);
    // Keep one file per cell; the default target merges them into one chunk.
    const auto cell_target =
        segcore::storagev2translator::GetCellTargetSizeBytes();
    auto restore_cell_target = folly::makeGuard([cell_target] {
        segcore::storagev2translator::SetCellTargetSizeBytes(cell_target);
    });
    segcore::storagev2translator::SetCellTargetSizeBytes(1);
    milvus::tracer::TraceContext trace_ctx;
    segment->Load(trace_ctx, nullptr);
    // Lazy columns must pick their cell size before restoring the test setting.
    segment->num_chunk(s.vec);
    return segment;
}

inline SegmentGrowingPtr
CreateElementNullableGrowing(const ElementNullableSchema& s,
                             const ElementNullableLayout& layout,
                             bool element_nullable) {
    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(5);
    config.set_enable_interim_segment_index(false);
    auto segment = CreateGrowingSegment(s.schema, empty_index_meta, 1, config);
    auto data =
        BuildElementNullableData(s, layout, 0, kEnRows, element_nullable, true);
    segment->PreInsert(kEnRows);
    segment->Insert(0,
                    kEnRows,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    data.SharedRaw());
    return segment;
}

inline const std::vector<float>&
EnQuery() {
    static const std::vector<float> query{0.1f, -0.2f, 0.3f, 0.05f};
    return query;
}

struct EnHit {
    int64_t row;
    int32_t elem;
    float distance;
};

// Exact top hits over valid elements accepted by `accept`, ascending L2.
inline std::vector<EnHit>
EnOracle(const ElementNullableLayout& layout,
         const std::function<bool(int64_t, int64_t)>& accept) {
    std::vector<EnHit> hits;
    for (int64_t r = 0; r < kEnRows; ++r) {
        for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
            if (!layout.element_valid[r][j] || !accept(r, j)) {
                continue;
            }
            float d = 0;
            for (int k = 0; k < kEnDim; ++k) {
                const auto diff = layout.vectors[r][j][k] - EnQuery()[k];
                d += diff * diff;
            }
            hits.push_back({r, static_cast<int32_t>(j), d});
        }
    }
    std::sort(hits.begin(), hits.end(), [](const auto& a, const auto& b) {
        return a.distance < b.distance;
    });
    return hits;
}

inline std::vector<EnHit>
EnCollect(const SearchResult& sr) {
    EXPECT_TRUE(sr.element_level_);
    EXPECT_EQ(sr.element_indices_.size(), sr.seg_offsets_.size());
    std::vector<EnHit> hits;
    for (size_t i = 0; i < sr.seg_offsets_.size(); ++i) {
        if (sr.seg_offsets_[i] == INVALID_SEG_OFFSET) {
            continue;
        }
        hits.push_back(
            {sr.seg_offsets_[i], sr.element_indices_[i], sr.distances_[i]});
    }
    return hits;
}

inline void
ExpectEnHits(const std::vector<EnHit>& actual,
             const std::vector<EnHit>& expected,
             const ElementNullableLayout& layout,
             const std::string& context) {
    for (const auto& hit : actual) {
        ASSERT_GE(hit.row, 0) << context;
        ASSERT_LT(hit.row, kEnRows) << context;
        ASSERT_GE(hit.elem, 0) << context;
        ASSERT_LT(hit.elem,
                  static_cast<int32_t>(layout.vectors[hit.row].size()))
            << context;
        EXPECT_TRUE(layout.element_valid[hit.row][hit.elem])
            << context << ": returned null element (row=" << hit.row
            << ", elem=" << hit.elem << ")";
    }
    ASSERT_EQ(actual.size(), expected.size()) << context;
    for (size_t i = 0; i < actual.size(); ++i) {
        EXPECT_EQ(actual[i].row, expected[i].row) << context << " at " << i;
        EXPECT_EQ(actual[i].elem, expected[i].elem) << context << " at " << i;
        EXPECT_NEAR(actual[i].distance, expected[i].distance, 1e-4f)
            << context << " at " << i;
    }
}

inline std::unique_ptr<SearchResult>
EnSearch(SegmentInterface* segment,
         const ElementNullableSchema& s,
         const std::string& expr,
         const std::string& search_params) {
    ScopedSchemaHandle handle(*s.schema);
    auto plan_bytes = handle.ParseSearch(
        expr, "structA[vec]", kEnTopK, knowhere::metric::L2, search_params);
    auto plan =
        CreateSearchPlanByExpr(s.schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = MakeElementLevelPlaceholder(EnQuery());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    return segment->Search(plan.get(), ph_group.get(), 1L << 63);
}

inline std::unique_ptr<SearchResult>
EnSearchIterator(SegmentInterface* segment,
                 const ElementNullableSchema& s,
                 const std::string& expr) {
    ScopedSchemaHandle handle(*s.schema);
    auto plan_bytes = handle.ParseSearchIterator(
        expr, "structA[vec]", kEnTopK, knowhere::metric::L2, "{}", kEnTopK);
    auto plan =
        CreateSearchPlanByExpr(s.schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = MakeElementLevelPlaceholder(EnQuery());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    return segment->Search(plan.get(), ph_group.get(), 1L << 63);
}

inline std::vector<EnHit>
EnTop(std::vector<EnHit> hits, size_t k) {
    if (hits.size() > k) {
        hits.resize(k);
    }
    return hits;
}

// Runs every search shape on `nullable_segment` and checks it against the
// oracle and against `reference_segment` (non-element-nullable, same data).
inline void
CheckElementNullableSearches(SegmentInterface* nullable_segment,
                             const ElementNullableSchema& nullable_schema,
                             SegmentInterface* reference_segment,
                             const ElementNullableSchema& reference_schema,
                             const ElementNullableLayout& layout,
                             const std::string& tag) {
    auto price_ok = [](int64_t r, int64_t j) {
        return EnPrice(r, j) > kEnPriceFloor;
    };

    // No filter: every valid element is a candidate.
    {
        auto sr = EnSearch(nullable_segment, nullable_schema, "", "{}");
        ASSERT_NE(sr, nullptr);
        auto expected = EnTop(
            EnOracle(layout, [](int64_t, int64_t) { return true; }), kEnTopK);
        ExpectEnHits(EnCollect(*sr), expected, layout, tag + " no filter");
    }

    // element_filter produces an element-level bitset.
    const std::string element_expr =
        "id % 2 == 0 && element_filter(structA, $[price] > " +
        std::to_string(kEnPriceFloor) + ")";
    auto element_accept = [&](int64_t r, int64_t j) {
        return r % 2 == 0 && price_ok(r, j);
    };
    {
        auto sr =
            EnSearch(nullable_segment, nullable_schema, element_expr, "{}");
        ASSERT_NE(sr, nullptr);
        auto actual = EnCollect(*sr);
        ExpectEnHits(actual,
                     EnTop(EnOracle(layout, element_accept), kEnTopK),
                     layout,
                     tag + " element_filter");

        auto ref =
            EnSearch(reference_segment, reference_schema, element_expr, "{}");
        ASSERT_NE(ref, nullptr);
        ExpectEnHits(actual,
                     EnCollect(*ref),
                     layout,
                     tag + " element_filter vs non-nullable");
    }

    // MATCH_ANY produces a row-level bitset that search expands to elements.
    {
        const std::string expr = "match_any(structA, $[price] > 150)";
        auto sr = EnSearch(nullable_segment, nullable_schema, expr, "{}");
        ASSERT_NE(sr, nullptr);
        auto accept = [&](int64_t r, int64_t) {
            for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
                if (EnPrice(r, j) > 150) {
                    return true;
                }
            }
            return false;
        };
        ExpectEnHits(EnCollect(*sr),
                     EnTop(EnOracle(layout, accept), kEnTopK),
                     layout,
                     tag + " match_any");
    }

    // Range search with an element-level bitset.
    {
        auto all = EnOracle(layout, element_accept);
        ASSERT_GT(all.size(), static_cast<size_t>(4));
        const size_t cut = all.size() / 2;
        const float radius = (all[cut - 1].distance + all[cut].distance) / 2.0f;
        const std::string params = R"({"radius": )" + std::to_string(radius) +
                                   R"(, "range_filter": 0.0})";
        auto sr =
            EnSearch(nullable_segment, nullable_schema, element_expr, params);
        ASSERT_NE(sr, nullptr);
        all.resize(cut);
        ExpectEnHits(EnCollect(*sr),
                     EnTop(std::move(all), kEnTopK),
                     layout,
                     tag + " range search");

        auto ref =
            EnSearch(reference_segment, reference_schema, element_expr, params);
        ASSERT_NE(ref, nullptr);
        ExpectEnHits(EnCollect(*sr),
                     EnCollect(*ref),
                     layout,
                     tag + " range search vs non-nullable");
    }

    // Search iterator v2 over the brute-force chunk iterators.
    {
        auto sr =
            EnSearchIterator(nullable_segment, nullable_schema, element_expr);
        ASSERT_NE(sr, nullptr);
        ExpectEnHits(EnCollect(*sr),
                     EnTop(EnOracle(layout, element_accept), kEnTopK),
                     layout,
                     tag + " iterator v2");
    }
}

}  // namespace

TEST(ElementNullableVectorSearch, SealedBruteForceUsesLogicalElementIds) {
    auto layout = MakeElementNullableLayout(/*with_null_rows=*/false);
    auto nullable_schema = MakeElementNullableSchema(true, false);
    auto reference_schema = MakeElementNullableSchema(false, false);
    auto nullable_segment =
        CreateElementNullableSealed(nullable_schema, layout, true);
    auto reference_segment =
        CreateElementNullableSealed(reference_schema, layout, false);
    ASSERT_GT(nullable_segment->num_chunk(nullable_schema.vec), 1);

    auto offsets =
        nullable_segment->GetStructElementOffsets(nullable_schema.vec);
    ASSERT_NE(offsets, nullptr);
    int64_t logical_total = 0;
    for (const auto& row : layout.vectors) {
        logical_total += row.size();
    }
    ASSERT_EQ(offsets->GetTotalElementCount(), logical_total);

    CheckElementNullableSearches(nullable_segment.get(),
                                 nullable_schema,
                                 reference_segment.get(),
                                 reference_schema,
                                 layout,
                                 "sealed");
}

TEST(ElementNullableVectorSearch, GrowingBruteForceUsesLogicalElementIds) {
    auto layout = MakeElementNullableLayout(/*with_null_rows=*/true);
    auto nullable_schema = MakeElementNullableSchema(true, true);
    auto reference_schema = MakeElementNullableSchema(false, true);
    auto nullable_segment =
        CreateElementNullableGrowing(nullable_schema, layout, true);
    auto reference_segment =
        CreateElementNullableGrowing(reference_schema, layout, false);

    auto* growing = dynamic_cast<SegmentGrowingImpl*>(nullable_segment.get());
    ASSERT_NE(growing, nullptr);
    auto offsets = growing->GetStructElementOffsets(nullable_schema.vec);
    ASSERT_NE(offsets, nullptr);
    int64_t logical_total = 0;
    for (const auto& row : layout.vectors) {
        logical_total += row.size();
    }
    ASSERT_EQ(offsets->GetTotalElementCount(), logical_total);

    CheckElementNullableSearches(nullable_segment.get(),
                                 nullable_schema,
                                 reference_segment.get(),
                                 reference_schema,
                                 layout,
                                 "growing");
}

// Element-level ANN on an element-nullable vector sub-field whose
// element_filter references element-nullable sub-fields: a scalar compare,
// `$[tag] IS NULL`, and `$[vec] IS NULL`. A null `tag` makes a compare
// UNKNOWN, so the element is not selected; a null vector is never a hit.
namespace {

// tag of element (r, j): null when (r + 2j) % 4 == 0, else (10r + j) % 7.
inline std::optional<int64_t>
EnTag(int64_t row, int64_t elem) {
    if ((row + 2 * elem) % 4 == 0) {
        return std::nullopt;
    }
    return (row * 10 + elem) % 7;
}

struct ElementNullableFilterSchema {
    SchemaPtr schema;
    FieldId vec;
    FieldId price;
    FieldId tag;
    FieldId pk;
};

inline ElementNullableFilterSchema
MakeElementNullableFilterSchema(bool row_nullable) {
    ElementNullableFilterSchema s;
    s.schema = std::make_shared<Schema>();
    s.vec = s.schema->AddDebugVectorArrayField("structA[vec]",
                                               DataType::VECTOR_FLOAT,
                                               kEnDim,
                                               knowhere::metric::L2,
                                               row_nullable,
                                               true);
    s.price = s.schema->AddDebugArrayField(
        "structA[price]", DataType::INT32, row_nullable);
    s.tag = s.schema->AddDebugArrayField(
        "structA[tag]", DataType::INT64, row_nullable, true);
    s.pk = s.schema->AddDebugField("id", DataType::INT64);
    s.schema->set_primary_field_id(s.pk);
    return s;
}

inline std::unique_ptr<InsertRecordProto>
BuildElementNullableFilterData(const ElementNullableFilterSchema& s,
                               const ElementNullableLayout& layout,
                               int64_t row_begin,
                               int64_t row_end,
                               bool row_nullable) {
    auto insert = std::make_unique<InsertRecordProto>();
    insert->set_num_rows(row_end - row_begin);
    auto* pk_data = insert->add_fields_data();
    pk_data->set_field_id(s.pk.get());
    pk_data->set_type(proto::schema::DataType::Int64);

    auto add_array_field = [&](FieldId id, proto::schema::DataType element) {
        auto* field = insert->add_fields_data();
        field->set_field_id(id.get());
        field->set_type(proto::schema::DataType::Array);
        if (row_nullable) {
            for (int64_t r = row_begin; r < row_end; ++r) {
                field->mutable_scalars()->add_valid_data(layout.row_valid[r]);
            }
        }
        auto* rows = field->mutable_scalars()->mutable_array_data();
        rows->set_element_type(element);
        return rows;
    };
    auto* price_rows = add_array_field(s.price, proto::schema::DataType::Int32);
    auto* tag_rows = add_array_field(s.tag, proto::schema::DataType::Int64);

    auto* vec_data = insert->add_fields_data();
    vec_data->set_field_id(s.vec.get());
    vec_data->set_type(proto::schema::DataType::ArrayOfVector);
    vec_data->mutable_vectors()->set_dim(kEnDim);
    auto* vec_rows = vec_data->mutable_vectors()->mutable_vector_array();
    vec_rows->set_dim(kEnDim);
    vec_rows->set_element_type(proto::schema::DataType::FloatVector);

    for (int64_t r = row_begin; r < row_end; ++r) {
        pk_data->mutable_scalars()->mutable_long_data()->add_data(r);
        auto* price_row = price_rows->add_data();
        price_row->mutable_int_data();
        auto* tag_row = tag_rows->add_data();
        tag_row->mutable_long_data();
        auto* vec_row = vec_rows->add_data();
        vec_row->set_dim(kEnDim);
        vec_row->mutable_float_vector();
        if (row_nullable) {
            vec_data->mutable_vectors()->add_valid_data(layout.row_valid[r]);
        }
        for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
            price_row->mutable_int_data()->add_data(EnPrice(r, j));
            const auto tag = EnTag(r, j);
            tag_row->mutable_long_data()->add_data(tag.value_or(0));
            tag_row->add_valid_data(tag.has_value());
            const bool valid = layout.element_valid[r][j];
            vec_row->add_valid_data(valid);
            if (valid) {
                vec_row->mutable_float_vector()->mutable_data()->Add(
                    layout.vectors[r][j].begin(), layout.vectors[r][j].end());
            }
        }
    }
    return insert;
}

// Storage V3, two batches committed separately so the segment has two
// chunks. Only the sub-fields of `s.schema` are written, so a schema without
// `s.vec` writes a segment from before the vector sub-field was added.
inline std::unique_ptr<SegmentSealed>
CreateElementNullableFilterSealed(const ElementNullableFilterSchema& s,
                                  const ElementNullableLayout& layout,
                                  const std::string& segment_path,
                                  bool row_nullable = false) {
    s.schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    s.schema->AddField(FieldName("Timestamp"),
                       TimestampFieldID,
                       DataType::INT64,
                       false,
                       std::nullopt);
    auto loon_schema = s.schema->ConvertToLoonArrowSchema();
    auto build_batch = [&](int64_t row_begin, int64_t row_end) {
        auto insert = BuildElementNullableFilterData(
            s, layout, row_begin, row_end, row_nullable);
        const auto n = row_end - row_begin;
        std::unordered_map<FieldId, std::shared_ptr<arrow::Array>> columns;
        for (auto id : {RowFieldID, TimestampFieldID}) {
            arrow::Int64Builder builder;
            for (int64_t r = row_begin; r < row_end; ++r) {
                AssertInfo(
                    builder.Append(id == TimestampFieldID ? r + 1 : r).ok(),
                    "append failed");
            }
            std::shared_ptr<arrow::Array> array;
            AssertInfo(builder.Finish(&array).ok(), "finish failed");
            columns[id] = array;
        }
        for (const auto& field_data : insert->fields_data()) {
            const FieldId id(field_data.field_id());
            if (!s.schema->has_field(id)) {
                continue;
            }
            auto converted = FieldDataToArrow(std::to_string(id.get()),
                                              field_data,
                                              n,
                                              false,
                                              nullptr,
                                              &(*s.schema)[id]);
            AssertInfo(converted.ok(),
                       "convert field {}: {}",
                       id.get(),
                       converted.status().ToString());
            columns[id] = converted->second;
        }
        arrow::ArrayVector ordered;
        for (const auto& id : s.schema->get_field_ids()) {
            ordered.push_back(columns.at(id));
        }
        return arrow::RecordBatch::Make(loon_schema, n, ordered);
    };

    const int64_t split = kEnRows / 2 + 1;
    int64_t version = 0;
    for (auto [begin, end] : {std::pair<int64_t, int64_t>{0, split},
                              std::pair<int64_t, int64_t>{split, kEnRows}}) {
        version = test::WriteRecordBatchesToV3(
            s.schema,
            segment_path,
            {build_batch(begin, end)},
            test::GenerateColumnGroupPattern(s.schema));
    }

    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(kCollectionID);
    load_info.set_partitionid(kPartitionID);
    load_info.set_segmentid(kSegmentID);
    load_info.set_storageversion(STORAGE_V3);
    load_info.set_num_of_rows(kEnRows);
    load_info.set_manifest_path("{\"base_path\":\"" + segment_path +
                                "\",\"ver\":" + std::to_string(version) + "}");
    load_info.set_insert_channel("element-nullable-filter-test");
    auto segment = CreateSealedSegment(s.schema, empty_index_meta, kSegmentID);
    segment->SetLoadInfo(load_info);
    const auto cell_target =
        segcore::storagev2translator::GetCellTargetSizeBytes();
    auto restore_cell_target = folly::makeGuard([cell_target] {
        segcore::storagev2translator::SetCellTargetSizeBytes(cell_target);
    });
    segcore::storagev2translator::SetCellTargetSizeBytes(1);
    milvus::tracer::TraceContext trace_ctx;
    segment->Load(trace_ctx, nullptr);
    // Lazy columns must pick their cell size before restoring the test setting.
    segment->num_chunk(s.vec);
    return segment;
}

inline SegmentGrowingPtr
CreateElementNullableFilterGrowing(const ElementNullableFilterSchema& s,
                                   const ElementNullableLayout& layout) {
    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(5);
    config.set_enable_interim_segment_index(false);
    auto segment = CreateGrowingSegment(s.schema, empty_index_meta, 1, config);
    std::vector<int64_t> row_ids(kEnRows);
    std::vector<Timestamp> timestamps(kEnRows);
    for (int64_t r = 0; r < kEnRows; ++r) {
        row_ids[r] = r;
        timestamps[r] = static_cast<Timestamp>(r + 1);
    }
    segment->PreInsert(kEnRows);
    segment->Insert(
        0,
        kEnRows,
        row_ids.data(),
        timestamps.data(),
        std::shared_ptr<InsertRecordProto>(
            BuildElementNullableFilterData(s, layout, 0, kEnRows, true)));
    return segment;
}

inline std::unique_ptr<SearchResult>
EnFilterSearch(SegmentInterface* segment,
               const ElementNullableFilterSchema& s,
               const std::string& expr,
               const std::string& hints = "",
               const std::string& search_params = "{}") {
    ScopedSchemaHandle handle(*s.schema);
    auto plan_bytes = handle.ParseSearch(expr,
                                         "structA[vec]",
                                         kEnTopK,
                                         knowhere::metric::L2,
                                         search_params,
                                         -1,
                                         hints);
    auto plan =
        CreateSearchPlanByExpr(s.schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = MakeElementLevelPlaceholder(EnQuery());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    return segment->Search(plan.get(), ph_group.get(), 1L << 63);
}

// Three-valued element predicates over the layout: 1 TRUE, 0 FALSE,
// -1 UNKNOWN. Only TRUE elements are selected.
inline int
EnTagTv(int64_t row, int64_t elem, const std::function<bool(int64_t)>& pred) {
    const auto tag = EnTag(row, elem);
    return tag.has_value() ? int(pred(*tag)) : -1;
}

// For an approximate index: every hit is an element in `accepted` (all
// accepted valid elements, ascending) with the distance of the vector at its
// logical position, hits are unique and sorted, and at most the top-k are
// returned.
inline void
ExpectEnHitsAccepted(const std::vector<EnHit>& actual,
                     const std::vector<EnHit>& accepted,
                     const ElementNullableLayout& layout,
                     const std::string& context) {
    std::map<std::pair<int64_t, int32_t>, float> distance_of;
    for (const auto& hit : accepted) {
        distance_of[{hit.row, hit.elem}] = hit.distance;
    }
    std::set<std::pair<int64_t, int32_t>> seen;
    for (size_t i = 0; i < actual.size(); ++i) {
        const auto& hit = actual[i];
        ASSERT_GE(hit.row, 0) << context;
        ASSERT_LT(hit.row, kEnRows) << context;
        ASSERT_GE(hit.elem, 0) << context;
        ASSERT_LT(hit.elem,
                  static_cast<int32_t>(layout.vectors[hit.row].size()))
            << context;
        EXPECT_TRUE(layout.element_valid[hit.row][hit.elem])
            << context << ": returned null element (row=" << hit.row
            << ", elem=" << hit.elem << ")";
        auto it = distance_of.find({hit.row, hit.elem});
        ASSERT_NE(it, distance_of.end())
            << context << ": element not accepted (row=" << hit.row
            << ", elem=" << hit.elem << ")";
        EXPECT_NEAR(hit.distance, it->second, 1e-4f) << context << " at " << i;
        EXPECT_TRUE(seen.insert({hit.row, hit.elem}).second)
            << context << ": duplicate hit at " << i;
        if (i > 0) {
            EXPECT_LE(actual[i - 1].distance, hit.distance) << context;
        }
    }
    EXPECT_LE(actual.size(),
              std::min(accepted.size(), static_cast<size_t>(kEnTopK)))
        << context;
    EXPECT_EQ(actual.empty(), accepted.empty()) << context;
}

// `exact` compares with the exact top-k; otherwise (HNSW) the hits are
// checked with ExpectEnHitsAccepted.
inline void
CheckElementNullableFilteredSearches(SegmentInterface* segment,
                                     const ElementNullableFilterSchema& s,
                                     const ElementNullableLayout& layout,
                                     const std::string& tag,
                                     const std::string& search_params = "{}",
                                     bool exact = true) {
    struct Case {
        std::string expr;
        // Whether element (r, j) is selected by the filter.
        std::function<bool(int64_t, int64_t)> accept;
    };
    auto tv_or = [](int x, int y) {
        if (x == 1 || y == 1) {
            return 1;
        }
        return x == -1 || y == -1 ? -1 : 0;
    };
    const std::vector<Case> cases = {
        {"element_filter(structA, $[tag] > 3)",
         [](int64_t r, int64_t j) {
             return EnTagTv(r, j, [](int64_t t) { return t > 3; }) == 1;
         }},
        // NOT keeps UNKNOWN: a null tag is selected by neither.
        {"element_filter(structA, !($[tag] > 3))",
         [](int64_t r, int64_t j) {
             return EnTagTv(r, j, [](int64_t t) { return t > 3; }) == 0;
         }},
        {"element_filter(structA, $[tag] in [1, 2])",
         [](int64_t r, int64_t j) {
             return EnTagTv(r, j, [](int64_t t) { return t == 1 || t == 2; }) ==
                    1;
         }},
        {"element_filter(structA, $[tag] IS NULL)",
         [](int64_t r, int64_t j) { return !EnTag(r, j).has_value(); }},
        {"element_filter(structA, $[tag] IS NOT NULL && $[price] > 50)",
         [](int64_t r, int64_t j) {
             return EnTag(r, j).has_value() && EnPrice(r, j) > kEnPriceFloor;
         }},
        {"element_filter(structA, $[tag] != 1 || $[tag] IS NULL)",
         [tv_or](int64_t r, int64_t j) {
             return tv_or(EnTagTv(r, j, [](int64_t t) { return t != 1; }),
                          EnTag(r, j).has_value() ? 0 : 1) == 1;
         }},
        {"id % 2 == 0 && element_filter(structA, $[tag] == 0 || $[price] < 30)",
         [tv_or](int64_t r, int64_t j) {
             return r % 2 == 0 &&
                    tv_or(EnTagTv(r, j, [](int64_t t) { return t == 0; }),
                          EnPrice(r, j) < 30 ? 1 : 0) == 1;
         }},
        // A null vector is never a hit, whatever the filter says.
        {"element_filter(structA, $[vec] IS NULL)",
         [](int64_t, int64_t) { return true; }},
        {"element_filter(structA, $[vec] IS NOT NULL)",
         [](int64_t, int64_t) { return true; }},
        {"element_filter(structA, $[vec] IS NOT NULL && $[tag] IS NULL)",
         [](int64_t r, int64_t j) { return !EnTag(r, j).has_value(); }},
        // MATCH_ANY selects whole rows: every valid element of a row with a
        // null tag.
        {"match_any(structA, $[tag] IS NULL)",
         [&layout](int64_t r, int64_t) {
             for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
                 if (!EnTag(r, j).has_value()) {
                     return true;
                 }
             }
             return false;
         }},
    };
    for (const auto& c : cases) {
        for (const auto& hints :
             {std::string{}, std::string{ITERATIVE_FILTER}}) {
            const auto label = tag + " " + c.expr +
                               (hints.empty() ? "" : " [iterative filter]");
            std::vector<EnHit> accepted;
            if (c.expr.find("$[vec] IS NULL") == std::string::npos) {
                accepted = EnOracle(layout, c.accept);
            }
            auto sr = EnFilterSearch(segment, s, c.expr, hints, search_params);
            ASSERT_NE(sr, nullptr) << label;
            if (exact) {
                ExpectEnHits(EnCollect(*sr),
                             EnTop(std::move(accepted), kEnTopK),
                             layout,
                             label);
            } else {
                ExpectEnHitsAccepted(EnCollect(*sr), accepted, layout, label);
            }
        }
    }
}

}  // namespace

// Exercise segment-row Take independently of ANN: null rows, empty/all-null
// arrays, repeated offsets and compact element payloads must stay distinct.
static void
CheckVectorArrayTake(const ColumnInterface& column,
                     const ElementNullableLayout& layout) {
    // Row 35 has a payload in both layouts; 6 may be NULL, 3 is all-NULL, 4 empty.
    const int64_t offsets[]{35, 6, 3, 4, 35};
    for (auto policy : {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto result =
            column.Take(nullptr,
                        {OffsetView::From(offsets, std::size(offsets)),
                         TargetType::VectorArrayView,
                         nullptr,
                         policy});
        ASSERT_TRUE(result);
        size_t seen = 0;
        TakeBatch batch;
        while (result->NextBatch(&batch)) {
            ASSERT_GT(batch.size, 0);
            ASSERT_LE(seen + batch.size, std::size(offsets));
            const auto* views = batch.values.data_as<VectorArrayView>();
            for (int64_t j = 0; j < batch.size; ++j, ++seen) {
                const auto row = offsets[seen];
                ASSERT_EQ(!batch.validity || batch.validity[j],
                          layout.row_valid[row]);
                if (layout.row_valid[row]) {
                    EXPECT_EQ(views[j].length(),
                              layout.element_valid[row].size());
                }
            }
        }
        ASSERT_EQ(seen, std::size(offsets));
        const auto first = result->Get<VectorArrayView>(0);
        ASSERT_TRUE(first.value);
        ASSERT_GT(first.value->byte_size(), 0);
        const auto* source = first.value->data();
        auto owned = result->GetOwn();
        result.reset();
        const auto* rows = owned.values.data_as<VectorArrayView>();
        EXPECT_NE(rows[0].data(), source);
        for (size_t i = 0; i < std::size(offsets); ++i) {
            const auto row = offsets[i];
            ASSERT_EQ(!owned.validity || owned.validity[i],
                      layout.row_valid[row]);
            if (!layout.row_valid[row])
                continue;
            ASSERT_EQ(rows[i].length(), layout.element_valid[row].size());
            const auto payload = reinterpret_cast<const float*>(rows[i].data());
            int physical = 0;
            for (int j = 0; j < rows[i].length(); ++j) {
                ASSERT_EQ(rows[i].element_validity_view()[j],
                          layout.element_valid[row][j]);
                if (layout.element_valid[row][j]) {
                    EXPECT_FLOAT_EQ(payload[physical * kEnDim],
                                    layout.vectors[row][j][0]);
                    ++physical;
                }
            }
        }
    }
}

TEST(ElementNullableVectorSearch, SealedElementFilterOnElementNullableFields) {
    auto layout = MakeElementNullableLayout(/*with_null_rows=*/false);
    auto s = MakeElementNullableFilterSchema(false);
    const auto segment_path =
        (std::filesystem::temp_directory_path() /
         ("milvus_element_nullable_filter_v3_" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    auto directory_guard = folly::makeGuard(
        [&segment_path] { std::filesystem::remove_all(segment_path); });
    auto segment = CreateElementNullableFilterSealed(s, layout, segment_path);
    ASSERT_GT(segment->num_chunk(s.vec), 1);
    CheckVectorArrayTake(*segment->GetColumn(s.vec), layout);
    CheckElementNullableFilteredSearches(segment.get(), s, layout, "sealed");
}

TEST(ElementNullableVectorSearch, GrowingElementFilterOnElementNullableFields) {
    auto layout = MakeElementNullableLayout(/*with_null_rows=*/true);
    auto s = MakeElementNullableFilterSchema(true);
    auto segment = CreateElementNullableFilterGrowing(s, layout);
    CheckVectorArrayTake(*segment->GetColumn(s.vec), layout);
    CheckElementNullableFilteredSearches(segment.get(), s, layout, "growing");
}

// Element-level ANN on an element-nullable vector sub-field with a sealed
// index, group-by primary key, and a vector sub-field added to an existing
// struct. Indexes are built by the production materializer, so the knowhere
// IdMap returns logical element ids.
namespace {

constexpr int64_t kEnGroups = 5;

// Row r has r % 6 logical elements; every 7th row (r % 7 == 3) has four null
// elements; otherwise element j is null when (r + 2j) % 5 == 1, so nulls also
// precede valid elements. With null rows enabled, every 11th row is null and
// contributes no elements. Rows with r % 6 == 0 have an empty struct array.
inline ElementNullableLayout
MakeElementNullableGroupLayout(bool with_null_rows) {
    std::mt19937 rng(20261020);
    std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
    ElementNullableLayout layout;
    layout.vectors.resize(kEnRows);
    layout.element_valid.resize(kEnRows);
    layout.row_valid.resize(kEnRows);
    for (int64_t r = 0; r < kEnRows; ++r) {
        const bool row_valid = !(with_null_rows && r % 11 == 6);
        const bool all_null = r % 7 == 3;
        const int64_t len = !row_valid ? 0 : (all_null ? 4 : r % 6);
        layout.row_valid[r] = row_valid;
        for (int64_t j = 0; j < len; ++j) {
            std::vector<float> v(kEnDim);
            for (auto& x : v) {
                x = dist(rng);
            }
            layout.vectors[r].push_back(std::move(v));
            layout.element_valid[r].push_back(!all_null &&
                                              (r + 2 * j) % 5 != 1);
        }
    }
    return layout;
}

// `layout` with every vector of rows [0, row_end) null, as an added vector
// sub-field reads on rows written before it existed.
inline ElementNullableLayout
WithAllVectorsNull(ElementNullableLayout layout, int64_t row_end) {
    for (int64_t r = 0; r < row_end; ++r) {
        std::fill(layout.element_valid[r].begin(),
                  layout.element_valid[r].end(),
                  false);
    }
    return layout;
}

inline std::string
EnSegmentPath(const std::string& name) {
    return (std::filesystem::temp_directory_path() /
            ("milvus_element_nullable_" + name + "_" +
             std::to_string(
                 std::chrono::steady_clock::now().time_since_epoch().count())))
        .string();
}

// Builds the element-level index of `layout` through the production
// materializer: it flattens the stored vectors and passes the element-domain
// validity, so the IdMap maps internal ids to logical element ids.
inline BuiltTestIndex
BuildElementNullableIndex(const ElementNullableLayout& layout,
                          const std::string& index_type,
                          Config params) {
    params[index::METRIC_TYPE] = knowhere::metric::L2;
    params[DIM_KEY] = kEnDim;
    auto adapted = index::AdaptIndexType(
        {.index_type = index_type,
         .field_type = DataType::VECTOR_ARRAY,
         .element_type = DataType::VECTOR_FLOAT,
         .index_engine_version =
             knowhere::Version::GetCurrentVersion().VersionNumber(),
         .params = std::move(params)});
    adapted.params[INDEX_NUM_ROWS_KEY] = kEnRows;
    adapted.params["nullable"] = true;
    adapted.params["num_rows"] = kEnRows;
    adapted.params["local_dir"] = TestRemotePath;

    std::vector<milvus::VectorArray> arrays;
    std::vector<uint8_t> row_validity((kEnRows + 7) / 8, 0);
    for (int64_t r = 0; r < kEnRows; ++r) {
        if (!layout.row_valid[r]) {
            continue;
        }
        row_validity[r / 8] |= static_cast<uint8_t>(1u << (r % 8));
        const auto len = static_cast<int>(layout.vectors[r].size());
        TargetBitmap bits(len, false);
        std::vector<float> values;
        for (int j = 0; j < len; ++j) {
            if (layout.element_valid[r][j]) {
                bits.set(j);
                values.insert(values.end(),
                              layout.vectors[r][j].begin(),
                              layout.vectors[r][j].end());
            }
        }
        arrays.emplace_back(values.data(),
                            len,
                            kEnDim,
                            DataType::VECTOR_FLOAT,
                            TargetBitmapView(bits.data(), len),
                            true);
    }
    auto data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, kEnDim);
    data->FillFieldData(arrays.data(), row_validity.data(), kEnRows, 0);

    indexbuilder::VectorBuildMaterializer materializer(DataType::VECTOR_ARRAY,
                                                       DataType::VECTOR_FLOAT,
                                                       kEnDim,
                                                       true,
                                                       kEnRows,
                                                       adapted.family,
                                                       adapted.params);
    materializer.Add(data);
    return test_index_detail::PersistAndLoad(
        std::move(materializer).Build(), adapted.family, adapted.params);
}

inline void
LoadElementNullableIndex(SegmentSealed* segment,
                         FieldId vec,
                         BuiltTestIndex built) {
    LoadIndexInfo info{};
    info.field_id = vec.get();
    SetTestIndexMetadata(info, *built, milvus::index::families::kVectorMem);
    info.index_params = GenIndexParams(built.get());
    info.index_params["metric_type"] = knowhere::metric::L2;
    info.index = CreateTestIndex("test", std::move(built));
    info.field_type = DataType::VECTOR_ARRAY;
    info.element_type = DataType::VECTOR_FLOAT;
    segment->LoadIndex(info);
}

// An index path, its search params, and whether its iterator and search are
// exact. IVF_FLAT with one list scans every vector in distance order.
struct EnIndexCase {
    std::string label;
    std::string index_type;
    Config build;
    std::string search_params;
    bool exact;
};

inline std::vector<EnIndexCase>
EnIndexCases() {
    return {
        {"IVF_FLAT",
         knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
         Config{{knowhere::indexparam::NLIST, 1}},
         R"({"nprobe": 1})",
         true},
        {"HNSW",
         knowhere::IndexEnum::INDEX_HNSW,
         Config{{knowhere::indexparam::HNSW_M, 16},
                {knowhere::indexparam::EFCONSTRUCTION, 200}},
         R"({"ef": 128})",
         false},
    };
}

inline std::unique_ptr<SegmentSealed>
CreateIndexedElementNullableSealed(const ElementNullableFilterSchema& s,
                                   const ElementNullableLayout& layout,
                                   const std::string& segment_path,
                                   const EnIndexCase* index) {
    auto segment =
        CreateElementNullableFilterSealed(s, layout, segment_path, true);
    if (index != nullptr) {
        LoadElementNullableIndex(
            segment.get(),
            s.vec,
            BuildElementNullableIndex(layout, index->index_type, index->build));
    }
    return segment;
}

inline std::unique_ptr<SearchResult>
EnGroupBySearch(SegmentInterface* segment,
                const ElementNullableFilterSchema& s,
                const std::string& expr,
                const std::string& search_params,
                int64_t group_size,
                bool strict) {
    ScopedSchemaHandle handle(*s.schema);
    auto plan_bytes =
        handle.ParseGroupBySearch(expr,
                                  "structA[vec]",
                                  kEnGroups,
                                  knowhere::metric::L2,
                                  search_params,
                                  s.pk.get(),
                                  group_size,
                                  "",
                                  milvus::proto::schema::DataType::None,
                                  strict);
    auto plan =
        CreateSearchPlanByExpr(s.schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = MakeElementLevelPlaceholder(EnQuery());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    return segment->Search(plan.get(), ph_group.get(), 1L << 63);
}

// Group-by over an exact iterator, which yields the accepted valid elements
// in ascending distance: each new row opens a group until kEnGroups exist,
// and a group keeps its first group_size elements. Without strict group
// size, iteration stops as soon as kEnGroups groups exist; with it, until
// every group is full or the elements run out.
inline std::vector<EnHit>
EnGroupByOracle(const std::vector<EnHit>& accepted,
                int64_t group_size,
                bool strict) {
    std::map<int64_t, int64_t> counts;
    int64_t full = 0;
    std::vector<EnHit> result;
    for (const auto& hit : accepted) {
        const bool groups_full =
            static_cast<int64_t>(counts.size()) == kEnGroups;
        if (groups_full && (!strict || full == kEnGroups)) {
            break;
        }
        auto it = counts.find(hit.row);
        if (it == counts.end()) {
            if (groups_full) {
                continue;
            }
            it = counts.emplace(hit.row, 0).first;
        }
        if (it->second == group_size) {
            continue;
        }
        if (++it->second == group_size) {
            ++full;
        }
        result.push_back(hit);
    }
    return result;
}

inline int64_t
NullsBefore(const ElementNullableLayout& layout, int64_t row, int32_t elem) {
    return std::count(layout.element_valid[row].begin(),
                      layout.element_valid[row].begin() + elem,
                      false);
}

// Checks an element-level group-by-pk result against `accepted` (every valid
// element the filter accepts, ascending): no null element is returned, the
// element index is the logical position (the distance is that of the vector
// there), every element of a group comes from the row whose pk is the group
// key, groups hold at most group_size distinct elements, and with strict
// group size every group holds min(group_size, accepted elements of its
// row). An exact path must also match EnGroupByOracle. Returns the number of
// hits whose logical position is preceded by a null element.
inline int64_t
ExpectEnGroupBy(const SearchResult& sr,
                const ElementNullableLayout& layout,
                const std::vector<EnHit>& accepted,
                int64_t group_size,
                bool strict,
                bool exact,
                const std::string& context) {
    EXPECT_TRUE(sr.element_level_) << context;
    if (!sr.composite_group_by_values_.has_value()) {
        // An empty candidate set may skip group-by entirely.
        EXPECT_TRUE(accepted.empty()) << context << ": no group-by values";
        EXPECT_TRUE(EnCollect(sr).empty()) << context;
        return 0;
    }
    const auto& groups = sr.composite_group_by_values_.value();
    EXPECT_EQ(groups.size(), sr.seg_offsets_.size()) << context;
    EXPECT_EQ(sr.element_indices_.size(), sr.seg_offsets_.size()) << context;
    if (groups.size() != sr.seg_offsets_.size() ||
        sr.element_indices_.size() != sr.seg_offsets_.size()) {
        return 0;
    }

    std::map<std::pair<int64_t, int32_t>, float> distance_of;
    std::map<int64_t, int64_t> accepted_per_row;
    for (const auto& hit : accepted) {
        distance_of[{hit.row, hit.elem}] = hit.distance;
        ++accepted_per_row[hit.row];
    }
    std::map<int64_t, int64_t> group_count;
    std::set<std::pair<int64_t, int32_t>> seen;
    std::vector<EnHit> actual;
    int64_t shifted = 0;
    for (size_t i = 0; i < sr.seg_offsets_.size(); ++i) {
        const auto row = sr.seg_offsets_[i];
        const auto elem = sr.element_indices_[i];
        const auto label = context + " at " + std::to_string(i);
        EXPECT_GE(row, 0) << label;
        EXPECT_LT(row, kEnRows) << label;
        if (row < 0 || row >= kEnRows) {
            return shifted;
        }
        EXPECT_GE(elem, 0) << label;
        EXPECT_LT(elem, static_cast<int32_t>(layout.vectors[row].size()))
            << label;
        if (elem < 0 ||
            elem >= static_cast<int32_t>(layout.vectors[row].size())) {
            return shifted;
        }
        EXPECT_TRUE(layout.element_valid[row][elem])
            << label << ": returned null element (row=" << row
            << ", elem=" << elem << ")";
        auto it = distance_of.find({row, elem});
        EXPECT_NE(it, distance_of.end())
            << label << ": element not accepted (row=" << row
            << ", elem=" << elem << ")";
        if (it != distance_of.end()) {
            EXPECT_NEAR(sr.distances_[i], it->second, 1e-4f) << label;
        }
        // Group key is the pk, and pk == row, so the group's elements all
        // come from that row.
        EXPECT_EQ(groups[i].Size(), 1u) << label;
        if (groups[i].Size() == 1) {
            EXPECT_TRUE(groups[i][0].has_value()) << label;
            if (groups[i][0].has_value()) {
                EXPECT_EQ(std::get<int64_t>(groups[i][0].value()), row)
                    << label << ": element of row " << row
                    << " in another group";
            }
        }
        EXPECT_TRUE(seen.insert({row, elem}).second)
            << label << ": duplicate element";
        ++group_count[row];
        if (i > 0) {
            EXPECT_LE(sr.distances_[i - 1], sr.distances_[i]) << label;
        }
        if (NullsBefore(layout, row, elem) > 0) {
            ++shifted;
        }
        actual.push_back({row, elem, sr.distances_[i]});
    }

    EXPECT_EQ(group_count.size(),
              std::min<size_t>(kEnGroups, accepted_per_row.size()))
        << context;
    for (const auto& [row, count] : group_count) {
        EXPECT_LE(count, group_size) << context << " row " << row;
        if (strict) {
            EXPECT_EQ(count, std::min(group_size, accepted_per_row[row]))
                << context << " row " << row;
        }
    }
    if (exact) {
        const auto expected = EnGroupByOracle(accepted, group_size, strict);
        EXPECT_EQ(actual.size(), expected.size()) << context;
        for (size_t i = 0; i < std::min(actual.size(), expected.size()); ++i) {
            EXPECT_EQ(actual[i].row, expected[i].row) << context << " at " << i;
            EXPECT_EQ(actual[i].elem, expected[i].elem)
                << context << " at " << i;
            EXPECT_NEAR(actual[i].distance, expected[i].distance, 1e-4f)
                << context << " at " << i;
        }
    }
    return shifted;
}

// Runs element-level group-by pk with group_size 2 and 3, strict or not,
// under filters on element-nullable sub-fields. Returns the number of hits
// whose logical position is preceded by a null element.
inline int64_t
CheckElementNullableGroupBy(SegmentInterface* segment,
                            const ElementNullableFilterSchema& s,
                            const ElementNullableLayout& layout,
                            const std::string& tag,
                            const std::string& search_params,
                            bool exact) {
    struct Case {
        std::string expr;
        std::function<bool(int64_t, int64_t)> accept;
    };
    const std::vector<Case> cases = {
        {"", [](int64_t, int64_t) { return true; }},
        {"element_filter(structA, $[tag] > 3)",
         [](int64_t r, int64_t j) {
             return EnTagTv(r, j, [](int64_t t) { return t > 3; }) == 1;
         }},
        {"element_filter(structA, $[tag] IS NULL)",
         [](int64_t r, int64_t j) { return !EnTag(r, j).has_value(); }},
        {"id % 2 == 0 && element_filter(structA, $[tag] IS NOT NULL && "
         "$[price] > 50)",
         [](int64_t r, int64_t j) {
             return r % 2 == 0 && EnTag(r, j).has_value() &&
                    EnPrice(r, j) > kEnPriceFloor;
         }},
        {"element_filter(structA, $[vec] IS NOT NULL)",
         [](int64_t, int64_t) { return true; }},
        {"element_filter(structA, $[vec] IS NULL)",
         [](int64_t, int64_t) { return false; }},
        {"match_any(structA, $[tag] IS NULL)",
         [&layout](int64_t r, int64_t) {
             for (size_t j = 0; j < layout.vectors[r].size(); ++j) {
                 if (!EnTag(r, j).has_value()) {
                     return true;
                 }
             }
             return false;
         }},
    };
    int64_t shifted = 0;
    for (const auto& c : cases) {
        const auto accepted = EnOracle(layout, c.accept);
        for (const int64_t group_size : {2, 3}) {
            for (const bool strict : {false, true}) {
                const auto label =
                    tag + " group_by(" + c.expr +
                    ") group_size=" + std::to_string(group_size) +
                    (strict ? " strict" : "");
                auto sr = EnGroupBySearch(
                    segment, s, c.expr, search_params, group_size, strict);
                EXPECT_NE(sr, nullptr) << label;
                if (sr != nullptr) {
                    shifted += ExpectEnGroupBy(*sr,
                                               layout,
                                               accepted,
                                               group_size,
                                               strict,
                                               exact,
                                               label);
                }
            }
        }
    }
    return shifted;
}

// Schema of `s` without its vector sub-field: the struct before the vector
// sub-field was added.
inline SchemaPtr
WithoutVectorSubField(const ElementNullableFilterSchema& s) {
    auto proto = s.schema->ToProto();
    auto* fields = proto.mutable_fields();
    for (int i = 0; i < fields->size(); ++i) {
        if (fields->Get(i).fieldid() == s.vec.get()) {
            fields->DeleteSubrange(i, 1);
            break;
        }
    }
    auto schema = Schema::ParseFrom(proto);
    schema->set_schema_version(1);
    return schema;
}

// `base` plus the vector sub-field of `s`, one schema version later.
inline SchemaPtr
WithVectorSubField(const Schema& base, const ElementNullableFilterSchema& s) {
    auto next = Schema::ParseFrom(base.ToProto());
    next->AddField(FieldMeta((*s.schema)[s.vec]));
    next->set_schema_version(base.get_schema_version() + 1);
    return next;
}

}  // namespace

// element_filter on element-nullable sub-fields and $[vec] IS [NOT] NULL,
// with and without the iterative filter, through a sealed index: the
// selected elements are intersected with the vector nulls the index skips.
TEST(ElementNullableVectorSearch,
     SealedIndexElementFilterOnElementNullableFields) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    for (const auto& index : EnIndexCases()) {
        SCOPED_TRACE(index.label);
        auto s = MakeElementNullableFilterSchema(true);
        const auto segment_path = EnSegmentPath("filter_" + index.label);
        auto directory_guard = folly::makeGuard(
            [&segment_path] { std::filesystem::remove_all(segment_path); });
        auto segment =
            CreateIndexedElementNullableSealed(s, layout, segment_path, &index);
        ASSERT_GT(segment->num_chunk(s.vec), 1);
        ASSERT_TRUE(segment->HasIndex(s.vec));
        CheckElementNullableFilteredSearches(segment.get(),
                                             s,
                                             layout,
                                             "sealed " + index.label,
                                             index.search_params,
                                             index.exact);
    }
}

// Element-level ANN grouped by pk on a sealed segment with an index.
TEST(ElementNullableVectorSearch, SealedIndexGroupByPrimaryKey) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    for (const auto& index : EnIndexCases()) {
        SCOPED_TRACE(index.label);
        auto s = MakeElementNullableFilterSchema(true);
        const auto segment_path = EnSegmentPath("group_" + index.label);
        auto directory_guard = folly::makeGuard(
            [&segment_path] { std::filesystem::remove_all(segment_path); });
        auto segment =
            CreateIndexedElementNullableSealed(s, layout, segment_path, &index);
        ASSERT_TRUE(segment->HasIndex(s.vec));
        EXPECT_GT(CheckElementNullableGroupBy(segment.get(),
                                              s,
                                              layout,
                                              "sealed " + index.label,
                                              index.search_params,
                                              index.exact),
                  0);
    }
}

TEST(ElementNullableVectorSearch, SealedBruteForceGroupByPrimaryKey) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    auto s = MakeElementNullableFilterSchema(true);
    const auto segment_path = EnSegmentPath("group_bf");
    auto directory_guard = folly::makeGuard(
        [&segment_path] { std::filesystem::remove_all(segment_path); });
    auto segment =
        CreateIndexedElementNullableSealed(s, layout, segment_path, nullptr);
    ASSERT_GT(segment->num_chunk(s.vec), 1);
    ASSERT_FALSE(segment->HasIndex(s.vec));
    EXPECT_GT(CheckElementNullableGroupBy(
                  segment.get(), s, layout, "sealed brute force", "{}", true),
              0);
}

TEST(ElementNullableVectorSearch, GrowingGroupByPrimaryKey) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    auto s = MakeElementNullableFilterSchema(true);
    auto segment = CreateElementNullableFilterGrowing(s, layout);
    EXPECT_GT(CheckElementNullableGroupBy(
                  segment.get(), s, layout, "growing", "{}", true),
              0);
    // The filter cases of GrowingElementFilterOnElementNullableFields on
    // rows with up to five elements.
    CheckElementNullableFilteredSearches(
        segment.get(), s, layout, "growing group layout");
}

// A vector sub-field added to a struct: rows of a sealed segment written
// before the add read all-null vectors, through the default-value column or
// an id-map-only index, and never hit; a segment written after the add is
// searched normally.
TEST(ElementNullableVectorSearch, SealedAddedVectorSubField) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    const auto history_layout = WithAllVectorsNull(layout, kEnRows);
    auto s = MakeElementNullableFilterSchema(true);

    ElementNullableFilterSchema old_s = s;
    old_s.schema = WithoutVectorSubField(s);
    const auto history_path = EnSegmentPath("added_history");
    auto history_guard = folly::makeGuard(
        [&history_path] { std::filesystem::remove_all(history_path); });
    auto history =
        CreateElementNullableFilterSealed(old_s, layout, history_path, true);
    ElementNullableFilterSchema new_s = s;
    new_s.schema = WithVectorSubField(*history->get_schema_snapshot(), s);
    history->Reopen(new_s.schema);
    auto offsets = history->GetStructElementOffsets(s.vec);
    ASSERT_NE(offsets, nullptr);
    int64_t logical_total = 0;
    for (const auto& row : layout.vectors) {
        logical_total += row.size();
    }
    ASSERT_EQ(offsets->GetTotalElementCount(), logical_total);

    {
        SCOPED_TRACE("history brute force");
        CheckElementNullableFilteredSearches(
            history.get(), new_s, history_layout, "history brute force");
        CheckElementNullableGroupBy(history.get(),
                                    new_s,
                                    history_layout,
                                    "history brute force",
                                    "{}",
                                    true);
    }
    {
        SCOPED_TRACE("history id-map-only index");
        const auto hnsw = EnIndexCases()[1];
        LoadElementNullableIndex(
            history.get(),
            s.vec,
            BuildElementNullableIndex(
                history_layout, hnsw.index_type, hnsw.build));
        ASSERT_TRUE(history->HasIndex(s.vec));
        CheckElementNullableFilteredSearches(history.get(),
                                             new_s,
                                             history_layout,
                                             "history index",
                                             hnsw.search_params,
                                             true);
        CheckElementNullableGroupBy(history.get(),
                                    new_s,
                                    history_layout,
                                    "history index",
                                    hnsw.search_params,
                                    true);
    }
    {
        SCOPED_TRACE("written after the add");
        const auto ivf = EnIndexCases()[0];
        auto fresh_s = MakeElementNullableFilterSchema(true);
        const auto fresh_path = EnSegmentPath("added_fresh");
        auto fresh_guard = folly::makeGuard(
            [&fresh_path] { std::filesystem::remove_all(fresh_path); });
        auto fresh = CreateIndexedElementNullableSealed(
            fresh_s, layout, fresh_path, &ivf);
        CheckElementNullableFilteredSearches(
            fresh.get(), fresh_s, layout, "fresh", ivf.search_params, true);
        EXPECT_GT(
            CheckElementNullableGroupBy(
                fresh.get(), fresh_s, layout, "fresh", ivf.search_params, true),
            0);
    }
}

// Growing counterpart: rows inserted before the add are filled with null
// vectors on Reopen, rows inserted after it carry vectors; only the latter
// hit, at their logical element positions.
TEST(ElementNullableVectorSearch, GrowingAddedVectorSubField) {
    const auto layout = MakeElementNullableGroupLayout(/*with_null_rows=*/true);
    const int64_t split = kEnRows / 2;
    const auto mixed_layout = WithAllVectorsNull(layout, split);
    auto s = MakeElementNullableFilterSchema(true);
    auto old_schema = WithoutVectorSubField(s);
    s.schema->set_schema_version(old_schema->get_schema_version() + 1);

    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(5);
    config.set_enable_interim_segment_index(false);
    auto segment =
        CreateGrowingSegment(old_schema, empty_index_meta, 1, config);
    auto insert = [&](int64_t row_begin, int64_t row_end, bool with_vec) {
        std::shared_ptr<InsertRecordProto> data(BuildElementNullableFilterData(
            s, layout, row_begin, row_end, true));
        if (!with_vec) {
            auto* fields = data->mutable_fields_data();
            for (int i = 0; i < fields->size(); ++i) {
                if (fields->Get(i).field_id() == s.vec.get()) {
                    fields->DeleteSubrange(i, 1);
                    break;
                }
            }
        }
        std::vector<int64_t> row_ids;
        std::vector<Timestamp> timestamps;
        for (int64_t r = row_begin; r < row_end; ++r) {
            row_ids.push_back(r);
            timestamps.push_back(static_cast<Timestamp>(r + 1));
        }
        const auto n = row_end - row_begin;
        const auto offset = segment->PreInsert(n);
        ASSERT_EQ(offset, row_begin);
        segment->Insert(
            offset, n, row_ids.data(), timestamps.data(), std::move(data));
    };
    insert(0, split, false);
    segment->Reopen(s.schema);
    insert(split, kEnRows, true);

    auto* growing = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing, nullptr);
    auto offsets = growing->GetStructElementOffsets(s.vec);
    ASSERT_NE(offsets, nullptr);
    int64_t logical_total = 0;
    for (const auto& row : layout.vectors) {
        logical_total += row.size();
    }
    ASSERT_EQ(offsets->GetTotalElementCount(), logical_total);

    CheckElementNullableFilteredSearches(
        segment.get(), s, mixed_layout, "growing added");
    EXPECT_GT(CheckElementNullableGroupBy(
                  segment.get(), s, mixed_layout, "growing added", "{}", true),
              0);
}

namespace milvus::exec {
namespace {

class CandidateRecordingExprSet : public ExprSet {
 public:
    CandidateRecordingExprSet(ExecContext* context,
                              const std::vector<int32_t>& starts)
        : ExprSet({}, context), starts_(starts) {
    }

    void
    Eval(int32_t, int32_t, bool, EvalCtx& ctx, std::vector<VectorPtr>& results)
        override {
        EXPECT_EQ(ctx.get_offset_input(), nullptr);
        const auto end_row = std::min<size_t>(row_ + 2, starts_.size() - 1);
        const auto count = starts_[end_row] - starts_[row_];
        // The size must come from this parent-row batch, never from a fixed
        // element count or the preceding batch's result length.
        EXPECT_TRUE(ctx.get_bitmap_input().empty() ||
                    ctx.get_bitmap_input().size() == count);
        if (!ctx.get_bitmap_input().empty() && expected_backing) {
            EXPECT_EQ(ctx.get_bitmap_input().data(), expected_backing());
        }
        masks.push_back(TargetBitmap(ctx.get_bitmap_input()));
        TargetBitmap data(count, false);
        TargetBitmap valid(count, true);
        for (int64_t i = 0; i < count; ++i) {
            // Stand in for a candidate-aware leaf and keep its observed work
            // separate from the operator's final parent intersection.
            if (ctx.get_bitmap_input().empty() || ctx.get_bitmap_input()[i]) {
                evaluated.push_back(starts_[row_] + i);
                data[i] = (starts_[row_] + i) % 3 == 0;
                valid[i] = (starts_[row_] + i) % 5 != 1;
            }
        }
        results = {
            std::make_shared<ColumnVector>(std::move(data), std::move(valid))};
        row_ = end_row;
    }

    std::function<const void*()> expected_backing;
    std::vector<TargetBitmap> masks;
    std::vector<int64_t> evaluated;

 private:
    const std::vector<int32_t>& starts_;
    size_t row_ = 0;
};

}  // namespace

namespace {

class ConstantElementBitmapExpr : public Expr {
 public:
    ConstantElementBitmapExpr(bool data, bool valid)
        : Expr(DataType::BOOL, {}, "constant_element_bitmap", nullptr),
          data_(data),
          valid_(valid) {
    }
    void
    Eval(EvalCtx&, VectorPtr& result) override {
        ++evals;
        result = std::make_shared<ColumnVector>(TargetBitmap(2, data_),
                                                TargetBitmap(2, valid_));
    }
    void
    MoveCursor() override {
        ++moves;
    }
    int evals = 0;
    int moves = 0;

 private:
    bool data_;
    bool valid_;
};

class UnknownOffsetExprSet : public ExprSet {
 public:
    UnknownOffsetExprSet(ExecContext* context, std::vector<int32_t> valid_ids)
        : ExprSet({}, context), valid_ids_(std::move(valid_ids)) {
    }
    void
    Eval(int32_t, int32_t, bool, EvalCtx& ctx, std::vector<VectorPtr>& results)
        override {
        auto* input = ctx.get_offset_input();
        ASSERT_NE(input, nullptr);
        inputs.push_back(*input);
        TargetBitmap data(input->size(), true);
        TargetBitmap valid(input->size(), false);
        for (size_t i = 0; i < input->size(); ++i) {
            valid[i] =
                std::find(valid_ids_.begin(), valid_ids_.end(), (*input)[i]) !=
                valid_ids_.end();
        }
        results = {
            std::make_shared<ColumnVector>(std::move(data), std::move(valid))};
    }
    std::vector<OffsetVector> inputs;

 private:
    std::vector<int32_t> valid_ids_;
};

class OrderedElementIterator : public VectorIterator {
 public:
    explicit OrderedElementIterator(int64_t count) : count_(count) {
    }
    bool
    HasNext() override {
        return position_ < count_;
    }
    std::optional<std::pair<int64_t, float>>
    Next() override {
        if (!HasNext())
            return std::nullopt;
        const auto id = position_++;
        return std::make_pair(id, static_cast<float>(id) / 4);
    }

 private:
    int64_t count_;
    int64_t position_ = 0;
};

TEST(ElementFilterUnknown, IterativeConsumerRejectsSetDataOnUnknownElements) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    QueryContext query("iterative_unknown", segment.get(), 0, MAX_TIMESTAMP);
    ExecContext exec(&query);
    UnknownOffsetExprSet expressions(&exec, {1024, 1026});
    auto base = std::make_shared<OrderedElementIterator>(1027);
    ElementFilterIterator iterator(base, &exec, &expressions);
    EXPECT_TRUE(iterator.HasNext());
    EXPECT_TRUE(iterator.HasNext());
    auto first = iterator.Next();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->first, 1024);
    EXPECT_FLOAT_EQ(first->second, 256.0f);
    auto second = iterator.Next();
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->first, 1026);
    EXPECT_FLOAT_EQ(second->second, 256.5f);
    EXPECT_FALSE(iterator.HasNext());
    EXPECT_FALSE(iterator.Next().has_value());
    ASSERT_EQ(expressions.inputs.size(), 2);
    EXPECT_EQ(expressions.inputs[0].size(), 1024);
    EXPECT_EQ(expressions.inputs[1], (OffsetVector{1024, 1025, 1026}));
}

}  // namespace

class SelectionExpansionRecorder : public StructElementOffsetsSealed {
 public:
    using StructElementOffsetsSealed::StructElementOffsetsSealed;
    TargetBitmap
    RowBitsetToElementBitset(const TargetBitmapView& rows,
                             int64_t start) const override {
        ++selections;
        auto result =
            StructElementOffsetsSealed::RowBitsetToElementBitset(rows, start);
        selection_data = result.data();
        return result;
    }
    std::pair<TargetBitmap, TargetBitmap>
    RowBitsetToElementBitset(const TargetBitmapView& rows,
                             const TargetBitmapView& valid,
                             int64_t start) const override {
        ++paired;
        return StructElementOffsetsSealed::RowBitsetToElementBitset(
            rows, valid, start);
    }
    mutable int selections = 0;
    mutable int paired = 0;
    mutable const void* selection_data = nullptr;
};

class NestedIndexRouteExprSet : public ExprSet {
 public:
    using ExprSet::ExprSet;
    void
    Eval(int32_t begin,
         int32_t end,
         bool initialize,
         EvalCtx& ctx,
         std::vector<VectorPtr>& results) override {
        EXPECT_EQ(ctx.get_offset_input() != nullptr, expect_offsets);
        if (const auto* offsets = ctx.get_offset_input()) {
            EXPECT_EQ(offsets->size(), expected_candidates);
        }
        ++evals;
        ExprSet::Eval(begin, end, initialize, ctx, results);
    }
    int evals = 0;
    bool expect_offsets = false;
    size_t expected_candidates = 0;
};

class ElementFilterBitsNodeCandidateTest : public ::testing::Test {
 protected:
    void
    CheckCompositeNestedIndexRoute(bool is_and,
                                   bool negate,
                                   int selected_rows) {
        milvus::test::ExprBatchSizeGuard batch_guard(100);
        constexpr int rows = 1000;
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk);
        const auto field = schema->AddDebugArrayField(
            "structA[price]", DataType::INT32, false);
        auto generated = DataGen(schema, rows, 42, 0, 1, 1);
        std::vector<int32_t> values;
        for (auto& data : *generated.raw_->mutable_fields_data()) {
            if (data.field_id() != field.get())
                continue;
            auto arrays = data.mutable_scalars()->mutable_array_data();
            arrays->clear_data();
            for (int row = 0; row < rows; ++row) {
                values.push_back(row % 7);
                arrays->add_data()->mutable_int_data()->add_data(values.back());
            }
        }
        auto segment = CreateSealedWithFieldDataLoaded(schema, generated);
        auto built_index =
            BuildTestScalarIndex<int32_t>(index::families::kInverted,
                                          values.size(),
                                          values.data(),
                                          nullptr,
                                          {{"nested", true},
                                           {"field_type", DataType::ARRAY},
                                           {"element_type", DataType::INT32}});
        LoadIndexInfo info{};
        info.field_id = field.get();
        info.field_type = DataType::ARRAY;
        info.element_type = DataType::INT32;
        info.index_params["index_type"] = index::INVERTED_INDEX_TYPE;
        SetTestIndexMetadata(info, *built_index, index::families::kInverted);
        info.index =
            CreateTestIndex("composite_nested", std::move(built_index));
        segment->LoadIndex(info);
        expr::ColumnInfo column(field, DataType::ARRAY);
        column.element_type_ = DataType::INT32;
        column.element_level_ = true;
        proto::plan::GenericValue low, high;
        low.set_int64_val(1);
        high.set_int64_val(5);
        expr::TypedExprPtr root = std::make_shared<expr::LogicalBinaryExpr>(
            is_and ? expr::LogicalBinaryExpr::OpType::And
                   : expr::LogicalBinaryExpr::OpType::Or,
            std::make_shared<expr::UnaryRangeFilterExpr>(
                column, proto::plan::GreaterThan, low),
            std::make_shared<expr::UnaryRangeFilterExpr>(
                column, proto::plan::LessThan, high));
        if (negate)
            root = std::make_shared<expr::LogicalUnaryExpr>(
                expr::LogicalUnaryExpr::OpType::LogicalNot, root);
        auto query = std::make_shared<QueryContext>(
            "composite_nested", segment.get(), rows, MAX_TIMESTAMP);
        query->set_active_element_count(rows);
        auto logical = std::make_shared<plan::ElementFilterBitsNode>(
            "composite_nested", root, "structA");
        auto task = Task::Create(
            "composite_nested", plan::PlanFragment(logical), 0, query);
        DriverContext driver(task, 0, 0, 0, 0);
        PhyElementFilterBitsNode node(0, &driver, logical);
        ExecContext exec(query.get());
        auto expressions = std::make_unique<NestedIndexRouteExprSet>(
            std::vector<expr::TypedExprPtr>{root}, &exec, true);
        auto* observed = expressions.get();
        auto conjunction =
            negate ? observed->expr(0)->GetInputsRef()[0] : observed->expr(0);
        for (const auto& leaf : conjunction->GetInputsRef()) {
            ASSERT_TRUE(leaf->CanUseNestedIndex());
        }
        // Preserve master's routing for composite predicates even when every
        // leaf has a nested index. The 0.2%-1% band still uses offsets.
        ASSERT_FALSE(observed->expr(0)->CanUseNestedIndex());
        observed->expect_offsets = selected_rows < rows / 100;
        observed->expected_candidates = selected_rows;
        node.element_exprs_ = std::move(expressions);
        TargetBitmap parents(rows, false), unused_validity(rows, false);
        for (int i = 0; i < selected_rows; ++i) {
            parents[(i * 137 + 1) % rows] = true;
        }
        auto offsets = segment->GetStructElementOffsets(field);
        auto [filtered, valid] = node.EvaluateElementExpression(
            parents.view(), unused_validity.view(), offsets.get());
        EXPECT_EQ(observed->evals, observed->expect_offsets ? 1 : 10);
        for (int row = 0; row < rows; ++row) {
            const auto value = row % 7;
            bool hit = is_and ? value > 1 && value < 5 : value > 1 || value < 5;
            if (negate)
                hit = !hit;
            EXPECT_EQ(bool(filtered[row]), !(parents[row] && hit));
            EXPECT_TRUE(valid[row]);
        }
    }

    void
    CheckOffsetValidity() {
        constexpr int64_t rows = 1000;
        std::vector<int32_t> starts = {0};
        for (int64_t row = 0; row < rows; ++row) {
            starts.push_back(starts.back() + (row == 1 ? 3 : 1));
        }
        StructElementOffsetsSealed offsets(starts);
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk);
        auto segment = CreateGrowingSegment(schema, empty_index_meta);
        auto query = std::make_shared<QueryContext>(
            "offset_unknown", segment.get(), rows, MAX_TIMESTAMP);
        query->set_active_element_count(starts.back());
        auto logical = std::make_shared<plan::ElementFilterBitsNode>(
            "elements",
            std::make_shared<expr::AlwaysTrueExpr>(),
            "struct_array");
        auto task = Task::Create(
            "offset_unknown", plan::PlanFragment(logical), 0, query);
        DriverContext driver(task, 0, 0, 0, 0);
        PhyElementFilterBitsNode node(0, &driver, logical);
        ExecContext exec(query.get());
        auto expressions = std::make_unique<UnknownOffsetExprSet>(
            &exec, std::vector<int32_t>{2});
        auto* observed = expressions.get();
        node.element_exprs_ = std::move(expressions);
        TargetBitmap parents(rows, false);
        parents[1] = true;  // 0.1% hit ratio forces the offset path.
        // MVCC source selections leave their validity channel unused.
        TargetBitmap parent_valid(rows, false);
        auto [filtered, valid] =
            node.EvaluateElementExpression(TargetBitmapView(parents),
                                           TargetBitmapView(parent_valid),
                                           &offsets);
        ASSERT_EQ(observed->inputs.size(), 1);
        EXPECT_EQ(observed->inputs[0], (OffsetVector{1, 2, 3}));
        for (int64_t element = 0; element < starts.back(); ++element) {
            EXPECT_EQ(filtered[element], element != 2);
            EXPECT_TRUE(valid[element]);
        }
    }

    void
    CheckConsumerNullRejection() {
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk);
        auto segment = CreateGrowingSegment(schema, empty_index_meta);
        auto query = std::make_shared<QueryContext>(
            "element_null_context", segment.get(), 0, MAX_TIMESTAMP);
        proto::plan::GenericValue low, high;
        low.set_int64_val(0);
        high.set_int64_val(10);
        expr::ColumnInfo column(pk, DataType::INT64);
        auto conjunction = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And,
            std::make_shared<expr::UnaryRangeFilterExpr>(
                column, proto::plan::GreaterThan, low),
            std::make_shared<expr::UnaryRangeFilterExpr>(
                column, proto::plan::LessThan, high));
        for (bool inner_not : {false, true}) {
            expr::TypedExprPtr root = conjunction;
            if (inner_not)
                root = std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, root);
            auto check = [&](ExprSet& expressions) {
                auto compiled = expressions.expr(0);
                if (inner_not)
                    compiled = compiled->GetInputsRef()[0];
                auto physical_and =
                    std::dynamic_pointer_cast<PhyConjunctFilterExpr>(compiled);
                ASSERT_NE(physical_and, nullptr);
                EXPECT_EQ(physical_and->IsNullRejecting(), !inner_not);
                auto unknown =
                    std::make_shared<ConstantElementBitmapExpr>(true, false);
                auto later =
                    std::make_shared<ConstantElementBitmapExpr>(false, true);
                physical_and->RebuildInputs({unknown, later});
                ExecContext exec(query.get());
                EvalCtx context(&exec);
                std::vector<VectorPtr> results;
                expressions.Eval(context, results);
                EXPECT_EQ(later->evals, inner_not ? 1 : 0);
                EXPECT_EQ(later->moves, inner_not ? 0 : 1);
                ASSERT_EQ(results.size(), 1);
                auto output =
                    std::dynamic_pointer_cast<ColumnVector>(results[0]);
                ASSERT_NE(output, nullptr);
                ASSERT_EQ(output->size(), 2);
                TargetBitmapView data(output->GetRawData(), 2);
                TargetBitmapView valid(output->GetValidRawData(), 2);
                for (int i = 0; i < 2; ++i) {
                    EXPECT_EQ(bool(data[i] && valid[i]), inner_not);
                }
            };
            auto full_logical = std::make_shared<plan::ElementFilterBitsNode>(
                "full", root, "struct_array");
            auto full_task = Task::Create(
                "full", plan::PlanFragment(full_logical), 0, query);
            DriverContext full_driver(full_task, 0, 0, 0, 0);
            PhyElementFilterBitsNode full_node(0, &full_driver, full_logical);
            check(*full_node.element_exprs_);

            auto iterative_logical =
                std::make_shared<plan::IterativeElementFilterNode>(
                    "iterative",
                    root,
                    "struct_array",
                    std::vector<plan::PlanNodePtr>{});
            auto iterative_task = Task::Create(
                "iterative", plan::PlanFragment(iterative_logical), 0, query);
            DriverContext iterative_driver(iterative_task, 0, 0, 0, 0);
            PhyIterativeElementFilterNode iterative_node(
                0, &iterative_driver, iterative_logical);
            check(*iterative_node.element_exprs_);
        }
    }

    void
    CheckFullMode(bool select_long_row, bool all_rows = false) {
        milvus::test::ExprBatchSizeGuard guard(2);
        const std::vector<int32_t> starts = {
            0, 0, 0, 1, 66, 66, 66, 68, 69, 70, 70, 72, 72, 75};
        const auto rows = starts.size() - 1;
        SelectionExpansionRecorder offsets(starts);
        auto schema = std::make_shared<Schema>();
        const auto pk = schema->AddDebugField("id", DataType::INT64);
        schema->set_primary_field_id(pk);
        auto segment = CreateGrowingSegment(schema, empty_index_meta);
        auto query = std::make_shared<QueryContext>(
            "element-candidates", segment.get(), rows, MAX_TIMESTAMP);
        query->set_active_element_count(starts.back());
        auto logical = std::make_shared<plan::ElementFilterBitsNode>(
            "elements",
            std::make_shared<expr::AlwaysTrueExpr>(),
            "struct_array");
        auto task = Task::Create(
            "element-candidates", plan::PlanFragment(logical), 0, query);
        DriverContext driver(task, 0, 0, 0, 0);
        PhyElementFilterBitsNode node(0, &driver, logical);
        EXEC_EVAL_EXPR_BATCH_SIZE.store(3);
        ExecContext exec_context(query.get());
        auto recorder =
            std::make_unique<CandidateRecordingExprSet>(&exec_context, starts);
        auto* observed = recorder.get();
        observed->expected_backing = [&] { return offsets.selection_data; };
        node.element_exprs_ = std::move(recorder);
        TargetBitmap parents(rows, false);
        // A row selection from MVCC may have an all-zero validity channel.
        TargetBitmap parent_valid(rows, false);
        for (auto row : {6, 7, 9, 12}) {
            parents[row] = true;
        }
        parents[2] = !select_long_row;
        parents[3] = select_long_row;
        parents[12] = !select_long_row;
        if (all_rows) {
            parents.set();
        }
        auto [filtered, valid] =
            node.EvaluateElementExpression(TargetBitmapView(parents),
                                           TargetBitmapView(parent_valid),
                                           &offsets);
        EXPECT_EQ(offsets.selections, all_rows ? 0 : 1);
        EXPECT_EQ(offsets.paired, 0);
        std::vector<int64_t> expected_work;
        for (size_t row = 0; row < rows; ++row) {
            for (int64_t element = starts[row]; element < starts[row + 1];
                 ++element) {
                const bool candidate = parents[row];
                if (candidate) {
                    expected_work.push_back(element);
                }
                EXPECT_EQ(filtered[element],
                          !(candidate && element % 3 == 0 && element % 5 != 1));
                EXPECT_TRUE(valid[element]);
            }
        }
        EXPECT_EQ(observed->evaluated, expected_work);
        ASSERT_EQ(observed->masks.size(), 7);
        EXPECT_TRUE(observed->masks[0].empty());
        EXPECT_EQ(observed->masks[1].size(), all_rows ? 0 : 66);
        EXPECT_TRUE(observed->masks[2].empty());
        EXPECT_EQ(observed->masks.back().size(),
                  select_long_row && !all_rows ? 3 : 0);
        if (all_rows) {
            for (const auto& mask : observed->masks) {
                EXPECT_TRUE(mask.empty());
            }
        }
    }
};

TEST_F(ElementFilterBitsNodeCandidateTest,
       CompositeNestedIndexesPreserveExistingRouting) {
    for (bool is_and : {false, true}) {
        for (bool negate : {false, true}) {
            for (int selected_rows : {1, 2, 5, 10}) {
                SCOPED_TRACE(::testing::Message()
                             << "and=" << is_and << ", not=" << negate
                             << ", selected_rows=" << selected_rows);
                CheckCompositeNestedIndexRoute(is_and, negate, selected_rows);
            }
        }
    }
}

TEST_F(ElementFilterBitsNodeCandidateTest,
       FullModePassesAlignedElementCandidates) {
    CheckFullMode(false);
    CheckFullMode(true);
    CheckFullMode(false, true);
}

TEST_F(ElementFilterBitsNodeCandidateTest,
       OffsetConsumerRejectsUnknownDataBits) {
    CheckOffsetValidity();
}
TEST_F(ElementFilterBitsNodeCandidateTest, ConsumersMarkAndButStopAtNot) {
    CheckConsumerNullRejection();
}

}  // namespace milvus::exec
