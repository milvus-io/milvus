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

#pragma once

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "Constants.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VectorTrait.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/operands.h"
#include "milvus_plan_parser.h"
#include "nlohmann/json.hpp"
#include "pb/plan.pb.h"
#include "pb/segcore.pb.h"
#include "segcore/Utils.h"
#include "segcore/collection_c.h"
#include "storage/Types.h"

namespace arrow {
class RecordBatch;
class Schema;
}  // namespace arrow

namespace knowhere {
class DataSet;
}  // namespace knowhere

namespace milvus {
struct BuiltTestIndex;
struct SearchResult;
namespace query {
struct Plan;
}  // namespace query
}  // namespace milvus

constexpr int64_t kCollectionID = 1;
constexpr int64_t kPartitionID = 1;
constexpr int64_t kSegmentID = 1;

namespace milvus::segcore {

struct GeneratedData {
    std::vector<idx_t> row_ids_;
    std::vector<Timestamp> timestamps_;
    InsertRecordProto* raw_ = nullptr;
    std::vector<FieldId> field_ids;
    SchemaPtr schema_;

    explicit GeneratedData(std::unique_ptr<InsertRecordProto> raw);

    std::shared_ptr<InsertRecordProto>
    SharedRaw() const {
        return raw_owner_;
    }

    void
    DeepCopy(const GeneratedData& data);

    GeneratedData(const GeneratedData& data);

    GeneratedData&
    operator=(const GeneratedData& data);

    GeneratedData(GeneratedData&& data);

    ~GeneratedData();

    template <typename T>
    FixedVector<T>
    get_col(FieldId field_id) const {
        FixedVector<T> ret(raw_->num_rows());
        for (auto i = 0; i < raw_->fields_data_size(); i++) {
            auto target_field_data = raw_->fields_data(i);
            if (field_id.get() != target_field_data.field_id()) {
                continue;
            }

            auto& field_meta = schema_->operator[](field_id);

            if constexpr (std::is_same_v<T, VectorFieldProto>) {
                auto ret_data = reinterpret_cast<VectorFieldProto*>(ret.data());
                auto src_data =
                    target_field_data.vectors().vector_array().data();
                std::copy(src_data.begin(), src_data.end(), ret_data);
                return ret;
            } else {
                if (field_meta.is_vector() &&
                    field_meta.get_data_type() !=
                        DataType::VECTOR_SPARSE_U32_F32) {
                    // NOTE: for nullable vector fields the underlying proto
                    // buffer only holds valid_count * dim elements (compact
                    // storage -- see the nullable overload of
                    // CreateVectorDataArrayFrom in segcore/Utils.cpp), not
                    // num_rows * dim. Deriving `len` from the actual buffer
                    // size (rather than assuming num_rows * dim) keeps this
                    // correct for both nullable and non-nullable fields and
                    // avoids reading past the end of the proto buffer.
                    if (field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
                        int len = target_field_data.vectors()
                                      .float_vector()
                                      .data_size();
                        ret.resize(len);
                        auto src_data = reinterpret_cast<const T*>(
                            target_field_data.vectors()
                                .float_vector()
                                .data()
                                .data());
                        std::copy_n(src_data, len, ret.data());
                    } else if (field_meta.get_data_type() ==
                               DataType::VECTOR_BINARY) {
                        int len =
                            target_field_data.vectors().binary_vector().size();
                        ret.resize(len);
                        auto src_data = reinterpret_cast<const T*>(
                            target_field_data.vectors().binary_vector().data());
                        std::copy_n(src_data, len, ret.data());
                    } else if (field_meta.get_data_type() ==
                               DataType::VECTOR_FLOAT16) {
                        int len = target_field_data.vectors()
                                      .float16_vector()
                                      .size() /
                                  sizeof(T);
                        ret.resize(len);
                        auto src_data = reinterpret_cast<const T*>(
                            target_field_data.vectors()
                                .float16_vector()
                                .data());
                        std::copy_n(src_data, len, ret.data());
                    } else if (field_meta.get_data_type() ==
                               DataType::VECTOR_BFLOAT16) {
                        int len = target_field_data.vectors()
                                      .bfloat16_vector()
                                      .size() /
                                  sizeof(T);
                        ret.resize(len);
                        auto src_data = reinterpret_cast<const T*>(
                            target_field_data.vectors()
                                .bfloat16_vector()
                                .data());
                        std::copy_n(src_data, len, ret.data());
                    } else if (field_meta.get_data_type() ==
                               DataType::VECTOR_INT8) {
                        int len =
                            target_field_data.vectors().int8_vector().size() /
                            sizeof(T);
                        ret.resize(len);
                        auto src_data = reinterpret_cast<const T*>(
                            target_field_data.vectors().int8_vector().data());
                        std::copy_n(src_data, len, ret.data());
                    } else {
                        ThrowInfo(Unsupported, "unsupported");
                    }

                    return ret;
                }
                if constexpr (std::is_same_v<T,
                                             knowhere::sparse::SparseRow<
                                                 milvus::SparseValueType>>) {
                    auto sparse_float_array =
                        target_field_data.vectors().sparse_float_vector();
                    auto rows =
                        SparseBytesToRows(sparse_float_array.contents());
                    std::copy_n(rows.get(), raw_->num_rows(), ret.data());
                } else if constexpr (std::is_same_v<T, ScalarFieldProto>) {
                    auto ret_data =
                        reinterpret_cast<ScalarFieldProto*>(ret.data());
                    auto src_data =
                        target_field_data.scalars().array_data().data();
                    std::copy(src_data.begin(), src_data.end(), ret_data);
                } else {
                    switch (field_meta.get_data_type()) {
                        case DataType::BOOL: {
                            auto src_data = reinterpret_cast<const T*>(
                                target_field_data.scalars()
                                    .bool_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::INT8:
                        case DataType::INT16:
                        case DataType::INT32: {
                            auto src_data = reinterpret_cast<const int32_t*>(
                                target_field_data.scalars()
                                    .int_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::INT64: {
                            auto src_data = reinterpret_cast<const T*>(
                                target_field_data.scalars()
                                    .long_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::FLOAT: {
                            auto src_data = reinterpret_cast<const T*>(
                                target_field_data.scalars()
                                    .float_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::DOUBLE: {
                            auto src_data = reinterpret_cast<const T*>(
                                target_field_data.scalars()
                                    .double_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::TIMESTAMPTZ: {
                            auto src_data = reinterpret_cast<const T*>(
                                target_field_data.scalars()
                                    .timestamptz_data()
                                    .data()
                                    .data());
                            std::copy_n(src_data, raw_->num_rows(), ret.data());
                            break;
                        }
                        case DataType::STRING:
                        case DataType::VARCHAR: {
                            auto ret_data =
                                reinterpret_cast<std::string*>(ret.data());
                            auto src_data = target_field_data.scalars()
                                                .string_data()
                                                .data();
                            std::copy(
                                src_data.begin(), src_data.end(), ret_data);
                            break;
                        }
                        case DataType::JSON: {
                            auto ret_data =
                                reinterpret_cast<std::string*>(ret.data());
                            auto src_data =
                                target_field_data.scalars().json_data().data();
                            std::copy(
                                src_data.begin(), src_data.end(), ret_data);
                            break;
                        }
                        case DataType::GEOMETRY: {
                            auto ret_data =
                                reinterpret_cast<std::string*>(ret.data());
                            auto src_data = target_field_data.scalars()
                                                .geometry_data()
                                                .data();
                            std::copy(
                                src_data.begin(), src_data.end(), ret_data);
                            break;
                        }
                        default: {
                            ThrowInfo(Unsupported, "unsupported");
                        }
                    }
                }
            }
        }
        return ret;
    }

    FixedVector<bool>
    get_col_valid(FieldId field_id) const;

    std::unique_ptr<DataArray>
    get_col(FieldId field_id) const;

    GeneratedData() = default;

 private:
    // Insert may retain the record after this fixture leaves scope. Copies of
    // GeneratedData still clone the record; moves transfer this owner and view.
    std::shared_ptr<InsertRecordProto> raw_owner_;

    friend GeneratedData
    DataGen(SchemaPtr schema,
            int64_t N,
            uint64_t seed,
            uint64_t ts_offset,
            int repeat_count,
            int array_len,
            int group_count,
            bool random_pk,
            bool random_val,
            bool random_valid,
            int null_percent);
    friend GeneratedData
    DataGenForJsonArray(SchemaPtr schema,
                        int64_t N,
                        uint64_t seed,
                        uint64_t ts_offset,
                        int repeat_count,
                        int array_len);
};

std::unique_ptr<knowhere::sparse::SparseRow<milvus::SparseValueType>[]>
GenerateRandomSparseFloatVector(size_t rows,
                                size_t cols = kTestSparseDim,
                                float density = kTestSparseVectorDensity,
                                int seed = 42);

SchemaPtr
CreateTestSchema();

template <typename T>
void
InsertCol(InsertRecordProto* insert_data,
          const std::vector<T>& data,
          const FieldMeta& field_meta,
          bool random_valid = false) {
    FixedVector<bool> valid_data(data.size());
    if (field_meta.is_nullable()) {
        for (int i = 0; i < data.size(); ++i) {
            int x = i;
            if (random_valid)
                x = rand();
            valid_data[i] = x % 2 == 0 ? true : false;
        }
    }
    auto array = milvus::segcore::CreateDataArrayFrom(
        data.data(), valid_data.data(), data.size(), field_meta);
    insert_data->mutable_fields_data()->AddAllocated(array.release());
}

std::string
generateRandomPoint();

std::string
generateRandomValidLineString(int numPoints);

std::string
generateRandomValidPolygon(int numPoints);

std::string
GenRandomGeometry();

GeneratedData
DataGen(SchemaPtr schema,
        int64_t N,
        uint64_t seed = 42,
        uint64_t ts_offset = 0,
        int repeat_count = 1,
        int array_len = 10,
        int group_count = 1,
        bool random_pk = false,
        bool random_val = true,
        bool random_valid = false,
        int null_percent = 50);

GeneratedData
DataGenForJsonArray(SchemaPtr schema,
                    int64_t N,
                    uint64_t seed = 42,
                    uint64_t ts_offset = 0,
                    int repeat_count = 1,
                    int array_len = 1);

milvus::proto::common::PlaceholderGroup
CreatePlaceholderGroup(int64_t num_queries,
                       int dim,
                       const std::vector<float>& vecs);

template <class TraitType = milvus::FloatVector>
auto
CreatePlaceholderGroup(int64_t num_queries,
                       int dim,
                       int64_t seed = 42,
                       bool element_level = false) {
    if (std::is_same_v<TraitType, milvus::BinaryVector>) {
        assert(dim % 8 == 0);
    }
    namespace ser = milvus::proto::common;
    GET_ELEM_TYPE_FOR_VECTOR_TRAIT

    ser::PlaceholderGroup raw_group;
    auto value = raw_group.add_placeholders();
    value->set_tag("$0");
    value->set_type(TraitType::placeholder_type);
    value->set_element_level(element_level);
    // TODO caiyd: need update for Int8Vector
    std::normal_distribution<double> dis(0, 1);
    std::default_random_engine e(seed);
    for (int i = 0; i < num_queries; ++i) {
        std::vector<elem_type> vec;
        for (int d = 0; d < dim / TraitType::dim_factor; ++d) {
            if (std::is_same_v<TraitType, milvus::BinaryVector>) {
                vec.push_back(e());
            } else {
                vec.push_back(elem_type(dis(e)));
            }
        }
        value->add_values(vec.data(), vec.size() * sizeof(elem_type));
    }
    return raw_group;
}

template <class TraitType = milvus::FloatVector>
inline auto
CreatePlaceholderGroupFromBlob(int64_t num_queries,
                               int dim,
                               const void* src,
                               std::vector<size_t> offsets = {}) {
    if (std::is_same_v<TraitType, milvus::BinaryVector>) {
        assert(dim % 8 == 0);
    }
    namespace ser = milvus::proto::common;
    GET_ELEM_TYPE_FOR_VECTOR_TRAIT

    ser::PlaceholderGroup raw_group;
    auto value = raw_group.add_placeholders();
    value->set_tag("$0");
    value->set_type(TraitType::placeholder_type);
    int64_t src_index = 0;

    if (offsets.empty()) {
        for (int i = 0; i < num_queries; ++i) {
            std::vector<elem_type> vec;
            for (int d = 0; d < dim / TraitType::dim_factor; ++d) {
                vec.push_back(((elem_type*)src)[src_index++]);
            }
            value->add_values(vec.data(), vec.size() * sizeof(elem_type));
        }
    } else {
        assert(offsets.back() == num_queries);
        for (int i = 0; i < offsets.size() - 1; i++) {
            auto start = offsets[i];
            auto end = offsets[i + 1];
            std::vector<elem_type> vec;
            for (int j = start; j < end; j++) {
                for (int d = 0; d < dim / TraitType::dim_factor; ++d) {
                    vec.push_back(((elem_type*)src)[src_index++]);
                }
            }
            value->add_values(vec.data(), vec.size() * sizeof(elem_type));
        }
    }
    return raw_group;
}

milvus::proto::common::PlaceholderGroup
CreateSparseFloatPlaceholderGroup(int64_t num_queries, int64_t seed = 42);

milvus::proto::common::PlaceholderGroup
CreateInt8PlaceholderGroup(int64_t num_queries, int64_t dim, int64_t seed = 42);

milvus::proto::common::PlaceholderGroup
CreateInt8PlaceholderGroupFromBlob(int64_t num_queries,
                                   int64_t dim,
                                   const int8* ptr);

std::vector<std::pair<int, float>>
SearchResultToVector(const SearchResult& sr);

nlohmann::json
SearchResultToJson(const SearchResult& sr, int64_t round_decimal = -1);

FieldDataPtr
CreateFieldDataFromDataArray(ssize_t raw_count,
                             const DataArray* data,
                             const FieldMeta& field_meta);

BuiltTestIndex
GenVecIndexing(int64_t N,
               int64_t dim,
               const float* vec,
               const char* index_type,
               bool use_knowhere_build_pool = true);

BuiltTestIndex
GenVecIndexingFloat16(int64_t N,
                      int64_t dim,
                      const knowhere::fp16* vec,
                      const char* index_type,
                      bool use_knowhere_build_pool = true);

BuiltTestIndex
GenVecIndexingBFloat16(int64_t N,
                       int64_t dim,
                       const knowhere::bf16* vec,
                       const char* index_type,
                       bool use_knowhere_build_pool = true);

BuiltTestIndex
GenVecIndexingInt8(int64_t N,
                   int64_t dim,
                   const int8_t* vec,
                   const char* index_type,
                   bool use_knowhere_build_pool = true);

BuiltTestIndex
GenVecIndexingBinary(int64_t N,
                     int64_t dim,
                     const uint8_t* vec,
                     const char* index_type,
                     bool use_knowhere_build_pool = true);

template <typename T>
BuiltTestIndex
GenScalarIndexing(int64_t N, const T* data);

std::vector<char>
translate_text_plan_to_binary_plan(const char* text_plan);

// we have lots of tests with literal string plan with hard coded metric type,
// so creating a helper function to replace metric type for different metrics.
std::vector<char>
replace_metric_and_translate_text_plan_to_binary_plan(
    std::string plan, knowhere::MetricType metric_type);

// Parse a string expression using the plan parser shared library.
// This function takes a schema and expression string and returns the binary plan.
// The schema is serialized to protobuf and registered with the plan parser,
// then the expression is parsed and the schema is unregistered.
std::vector<char>
parse_expr_to_binary_plan(const Schema& schema, const std::string& expr);

// RAII wrapper for PlanParser schema registration to ensure proper cleanup.
// This is useful when you need to parse multiple expressions with the same schema.
class ScopedSchemaHandle {
 public:
    explicit ScopedSchemaHandle(const Schema& schema);

    ~ScopedSchemaHandle();

    ScopedSchemaHandle(const ScopedSchemaHandle&) = delete;
    ScopedSchemaHandle&
    operator=(const ScopedSchemaHandle&) = delete;

    ScopedSchemaHandle(ScopedSchemaHandle&& other) noexcept;

    ScopedSchemaHandle&
    operator=(ScopedSchemaHandle&& other) noexcept;

    milvus::planparserv2::SchemaHandle
    get() const {
        return handle_;
    }

    std::vector<char>
    Parse(const std::string& expr) const;

    // Parse a search expression with vector search parameters.
    // This creates a VectorANNS plan node for search operations.
    std::vector<char>
    ParseSearch(const std::string& expr,
                const std::string& vector_field_name,
                int64_t topk,
                const std::string& metric_type,
                const std::string& search_params = "{}",
                int64_t round_decimal = -1,
                const std::string& hints = "",
                bool materialized_view_involved = false,
                float search_topk_ratio = 0,
                float refine_topk_ratio = 0) const;

    // Parse a group-by search expression with vector search parameters.
    // This creates a VectorANNS plan node with group-by settings for search operations.
    // group_by_field_id: the field to group by
    // group_size: number of results per group
    // json_path: path within JSON field (e.g., "/int8")
    // json_type: data type of the JSON value (e.g., milvus::proto::schema::DataType::Int8)
    // strict_group_size: if true, return exactly group_size results per group
    // strict_cast: if true, throw error for type mismatch
    std::vector<char>
    ParseGroupBySearch(const std::string& expr,
                       const std::string& vector_field_name,
                       int64_t topk,
                       const std::string& metric_type,
                       const std::string& search_params,
                       int64_t group_by_field_id,
                       int64_t group_size,
                       const std::string& json_path = "",
                       milvus::proto::schema::DataType json_type =
                           milvus::proto::schema::DataType::None,
                       bool strict_group_size = false,
                       bool strict_cast = false,
                       int64_t round_decimal = -1) const;

    // Multi-field group_by overload: uses repeated group_by_field_ids proto field
    std::vector<char>
    ParseCompositeGroupBySearch(const std::string& expr,
                                const std::string& vector_field_name,
                                int64_t topk,
                                const std::string& metric_type,
                                const std::string& search_params,
                                const std::vector<int64_t>& group_by_field_ids,
                                int64_t group_size,
                                bool strict_group_size = false,
                                const std::string& json_path = "",
                                milvus::proto::schema::DataType json_type =
                                    milvus::proto::schema::DataType::None,
                                int64_t round_decimal = -1) const;

    std::vector<char>
    ParseSearchIterator(const std::string& expr,
                        const std::string& vector_field_name,
                        int64_t topk,
                        const std::string& metric_type,
                        const std::string& search_params,
                        uint32_t batch_size,
                        const std::string& token = "",
                        std::optional<float> last_bound = std::nullopt,
                        int64_t round_decimal = -1) const;

    // Helper struct for scorer configuration
    struct ScorerParams {
        milvus::proto::plan::FunctionType type =
            milvus::proto::plan::FunctionTypeWeight;
        float weight = 1.0f;
        std::map<std::string, std::string> params;
    };

    // Parse a search expression with scorers for rescoring functionality.
    // Returns the plan directly (not serialized bytes) since scorers need to be
    // attached at the PlanNode level.
    std::unique_ptr<milvus::query::Plan>
    ParseSearchWithScorers(const milvus::SchemaPtr& schema,
                           const std::string& expr,
                           const std::string& vector_field_name,
                           int64_t topk,
                           const std::string& metric_type,
                           const std::string& search_params,
                           const std::vector<ScorerParams>& scorers) const;

 private:
    milvus::planparserv2::SchemaHandle handle_;
};

std::vector<Timestamp>
GenTss(int64_t num, int64_t begin_ts);

std::shared_ptr<IdArray>
GenPKs(int64_t num, int64_t begin_pk);

template <typename Iter>
inline auto
GenPKs(const Iter begin, const Iter end) {
    auto arr = std::make_unique<milvus::proto::schema::LongArray>();
    for (auto it = begin; it != end; it++) {
        arr->add_data(*it);
    }
    auto ids = std::make_shared<IdArray>();
    ids->set_allocated_int_id(arr.release());
    return ids;
}

std::shared_ptr<IdArray>
GenPKs(const std::vector<int64_t>& pks);

std::shared_ptr<knowhere::DataSet>
GenRandomIds(int rows, int64_t seed = 42);

CCollection
NewCollection(const char* schema_proto_blob,
              const MetricType metric_type = knowhere::metric::L2);

CCollection
NewCollection(const milvus::proto::schema::CollectionSchema* schema,
              MetricType metric_type = knowhere::metric::L2);

std::shared_ptr<arrow::RecordBatch>
ConvertToArrowRecordBatch(const GeneratedData& dataset,
                          int64_t dim,
                          const std::shared_ptr<arrow::Schema>& arrow_schema);

storage::FieldDataMeta
gen_field_meta(int64_t collection_id = 1,
               int64_t partition_id = 2,
               int64_t segment_id = 3,
               int64_t field_id = 101,
               DataType data_type = DataType::NONE,
               DataType element_type = DataType::NONE,
               bool nullable = false,
               int64_t max_length = 64);

std::shared_ptr<Schema>
gen_all_data_types_schema();

SchemaPtr
GenChunkedSegmentTestSchema(bool pk_is_string);

std::vector<float>
generate_float_vector(int64_t N, int64_t dim);

}  // namespace milvus::segcore
