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

#include <assert.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "common/Chunk.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/IndexMeta.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Utils.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "knowhere/bitsetview.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_static.h"
#include "knowhere/operands.h"
#include "knowhere/sparse_utils.h"
#include "knowhere/version.h"
#include "mmap/ChunkedColumn.h"
#include "pb/common.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/TimestampIndex.h"
#include "segcore/Types.h"
#include "segcore/indexing/InterimSealedIndexTranslator.h"
#include "segcore/segcore_init_c.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::test::consumer;

std::unique_ptr<float[]>
GenRandomFloatVecData(int rows, int dim, int seed = 42) {
    auto vecs = std::make_unique<float[]>(rows * dim);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<> distrib(0.0, 100.0);
    for (int i = 0; i < rows * dim; ++i) vecs[i] = (float)distrib(rng);
    return vecs;
}

std::unique_ptr<milvus::float16[]>
GenRandomFloat16VecData(int rows, int dim, int seed = 42) {
    auto vecs = std::make_unique<milvus::float16[]>(rows * dim);
    std::mt19937 rng(seed);
    std::normal_distribution<> distrib(0.0, 1.0);
    for (int i = 0; i < rows * dim; ++i)
        vecs[i] = milvus::float16(distrib(rng));
    return vecs;
}

std::unique_ptr<milvus::bfloat16[]>
GenRandomBFloat16VecData(int rows, int dim, int seed = 42) {
    auto vecs = std::make_unique<milvus::bfloat16[]>(rows * dim);
    std::mt19937 rng(seed);
    std::normal_distribution<> distrib(0.0, 1.0);
    for (int i = 0; i < rows * dim; ++i)
        vecs[i] = milvus::bfloat16(distrib(rng));
    return vecs;
}

std::unique_ptr<uint8_t[]>
GenRandomBinaryVecData(int rows, int dim, int seed = 42) {
    assert(dim % 8 == 0);
    auto byte_dim = dim / 8;
    auto vecs = std::make_unique<uint8_t[]>(rows * byte_dim);
    std::mt19937 rng(seed);
    for (int i = 0; i < rows * byte_dim; ++i)
        vecs[i] = static_cast<uint8_t>(rng());
    return vecs;
}

std::unique_ptr<int8_t[]>
GenRandomInt8VecData(int rows, int dim, int seed = 42) {
    auto vecs = std::make_unique<int8_t[]>(rows * dim);
    std::mt19937 rng(seed);
    for (int i = 0; i < rows * dim; ++i)
        vecs[i] = static_cast<int8_t>(rng() % 256 - 128);
    return vecs;
}

milvus::proto::plan::VectorType
DataTypeToVectorType(DataType data_type) {
    switch (data_type) {
        case DataType::VECTOR_FLOAT:
            return milvus::proto::plan::VectorType::FloatVector;
        case DataType::VECTOR_FLOAT16:
            return milvus::proto::plan::VectorType::Float16Vector;
        case DataType::VECTOR_BFLOAT16:
            return milvus::proto::plan::VectorType::BFloat16Vector;
        case DataType::VECTOR_BINARY:
            return milvus::proto::plan::VectorType::BinaryVector;
        case DataType::VECTOR_INT8:
            return milvus::proto::plan::VectorType::Int8Vector;
        case DataType::VECTOR_SPARSE_U32_F32:
            return milvus::proto::plan::VectorType::SparseFloatVector;
        default:
            throw std::runtime_error("unsupported vector type");
    }
}

milvus::proto::common::PlaceholderGroup
CreatePlaceholderGroupForVectorType(DataType data_type,
                                    int64_t num_queries,
                                    int64_t dim,
                                    const void* data) {
    namespace ser = milvus::proto::common;
    ser::PlaceholderGroup raw_group;
    auto value = raw_group.add_placeholders();
    value->set_tag("$0");

    switch (data_type) {
        case DataType::VECTOR_FLOAT: {
            value->set_type(ser::PlaceholderType::FloatVector);
            auto ptr = static_cast<const float*>(data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr + i * dim, dim * sizeof(float));
            }
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            value->set_type(ser::PlaceholderType::Float16Vector);
            auto ptr = static_cast<const milvus::float16*>(data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr + i * dim, dim * sizeof(milvus::float16));
            }
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            value->set_type(ser::PlaceholderType::BFloat16Vector);
            auto ptr = static_cast<const milvus::bfloat16*>(data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr + i * dim,
                                  dim * sizeof(milvus::bfloat16));
            }
            break;
        }
        case DataType::VECTOR_BINARY: {
            value->set_type(ser::PlaceholderType::BinaryVector);
            auto byte_dim = dim / 8;
            auto ptr = static_cast<const uint8_t*>(data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr + i * byte_dim, byte_dim);
            }
            break;
        }
        case DataType::VECTOR_INT8: {
            value->set_type(ser::PlaceholderType::Int8Vector);
            auto ptr = static_cast<const int8_t*>(data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr + i * dim, dim * sizeof(int8_t));
            }
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            value->set_type(ser::PlaceholderType::SparseFloatVector);
            auto ptr = static_cast<
                const knowhere::sparse::SparseRow<milvus::SparseValueType>*>(
                data);
            for (int i = 0; i < num_queries; ++i) {
                value->add_values(ptr[i].data(), ptr[i].data_byte_size());
            }
            break;
        }
        default:
            throw std::runtime_error("unsupported vector type for placeholder");
    }
    return raw_group;
}

inline float
GetKnnSearchRecall(
    size_t nq, int64_t* gt_ids, size_t gt_k, int64_t* res_ids, size_t res_k) {
    uint32_t matched_num = 0;
    for (auto i = 0; i < nq; ++i) {
        std::vector<int64_t> ids_0(gt_ids + i * gt_k,
                                   gt_ids + i * gt_k + res_k);
        std::vector<int64_t> ids_1(res_ids + i * res_k,
                                   res_ids + i * res_k + res_k);

        std::sort(ids_0.begin(), ids_0.end());
        std::sort(ids_1.begin(), ids_1.end());

        std::vector<int64_t> v(std::max(ids_0.size(), ids_1.size()));
        std::vector<int64_t>::iterator it;
        it = std::set_intersection(
            ids_0.begin(), ids_0.end(), ids_1.begin(), ids_1.end(), v.begin());
        v.resize(it - v.begin());
        matched_num += v.size();
    }
    return ((float)matched_num) / ((float)nq * res_k);
}

using Param =
    std::tuple<DataType,
               knowhere::MetricType,
               /* IndexType */ std::string,
               /* DenseVectorInterminIndexType*/ std::optional<std::string>,
               /* Nullable */ bool,
               /* NullPercent */ int>;
class BinlogIndexTest : public ::testing::TestWithParam<Param> {
    void
    SetUp() override {
        std::tie(data_type,
                 metric_type,
                 index_type,
                 dense_vec_intermin_index_type,
                 nullable,
                 null_percent) = GetParam();

        schema = std::make_shared<Schema>();

        valid_count = 0;
        vec_field_id = schema->AddDebugField(
            "fakevec", data_type, data_d, metric_type, nullable);
        auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
        schema->set_primary_field_id(i64_fid);
        vec_field_data = storage::CreateFieldData(
            data_type, DataType::NONE, nullable, data_d);

        if (nullable) {
            valid_data.resize((data_n + 7) / 8, 0);
            for (int i = 0; i < data_n; ++i) {
                bool is_valid = (i % 100) >= null_percent;
                if (is_valid) {
                    valid_data[i >> 3] |= (1 << (i & 0x07));
                    valid_count++;
                    row_ids.push_back(i);
                }
            }
        } else {
            valid_count = data_n;
        }

        if (data_type == DataType::VECTOR_FLOAT) {
            auto vec_data = GenRandomFloatVecData(valid_count, data_d);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::FloatVector>>(vec_field_data);
                vec_field_data_impl->FillFieldData(
                    vec_data.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(vec_data.get(), data_n);
            }

            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d, vec_data.get());
            raw_dataset->SetIsOwner(false);
            raw_float_data = std::move(vec_data);
            if (dense_vec_intermin_index_type.has_value() &&
                dense_vec_intermin_index_type.value() ==
                    knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR) {
                intermin_index_has_raw_data = false;
            } else {
                intermin_index_has_raw_data = true;
            }
        } else if (data_type == DataType::VECTOR_FLOAT16) {
            auto vec_data = GenRandomFloat16VecData(valid_count, data_d);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::Float16Vector>>(vec_field_data);
                vec_field_data_impl->FillFieldData(
                    vec_data.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(vec_data.get(), data_n);
            }

            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d, vec_data.get());
            raw_dataset->SetIsOwner(false);
            raw_float16_data = std::move(vec_data);
            intermin_index_has_raw_data = true;
        } else if (data_type == DataType::VECTOR_BFLOAT16) {
            auto vec_data = GenRandomBFloat16VecData(valid_count, data_d);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::BFloat16Vector>>(vec_field_data);
                vec_field_data_impl->FillFieldData(
                    vec_data.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(vec_data.get(), data_n);
            }

            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d, vec_data.get());
            raw_dataset->SetIsOwner(false);
            raw_bfloat16_data = std::move(vec_data);
            intermin_index_has_raw_data = true;
        } else if (data_type == DataType::VECTOR_BINARY) {
            auto vec_data = GenRandomBinaryVecData(valid_count, data_d);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::BinaryVector>>(vec_field_data);
                vec_field_data_impl->FillFieldData(
                    vec_data.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(vec_data.get(), data_n);
            }

            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d / 8, vec_data.get());
            raw_dataset->SetIsOwner(false);
            raw_binary_data = std::move(vec_data);
            intermin_index_has_raw_data = true;
        } else if (data_type == DataType::VECTOR_INT8) {
            auto vec_data = GenRandomInt8VecData(valid_count, data_d);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::Int8Vector>>(vec_field_data);
                vec_field_data_impl->FillFieldData(
                    vec_data.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(vec_data.get(), data_n);
            }

            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d, vec_data.get());
            raw_dataset->SetIsOwner(false);
            raw_int8_data = std::move(vec_data);
            intermin_index_has_raw_data = true;
        } else if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
            auto sparse_vecs = GenerateRandomSparseFloatVector(valid_count);
            if (nullable) {
                auto vec_field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::SparseFloatVector>>(
                    vec_field_data);
                vec_field_data_impl->FillFieldData(
                    sparse_vecs.get(), valid_data.data(), data_n, 0);
            } else {
                vec_field_data->FillFieldData(sparse_vecs.get(), data_n);
            }
            data_d = std::dynamic_pointer_cast<
                         milvus::FieldData<milvus::SparseFloatVector>>(
                         vec_field_data)
                         ->Dim();
            raw_dataset =
                knowhere::GenDataSet(valid_count, data_d, sparse_vecs.get());
            raw_dataset->SetIsOwner(false);
            raw_dataset->SetIsSparse(true);
            raw_sparse_data = std::move(sparse_vecs);
            intermin_index_has_raw_data = false;
        } else {
            throw std::runtime_error("not implemented");
        }
        if (nullable) {
            raw_dataset->SetIdMapData(knowhere::IdMapData::FromValidBitmap(
                valid_data.data(), data_n));
        }
    }

 public:
    IndexMetaPtr
    GetCollectionIndexMeta(std::string index_type) {
        std::map<std::string, std::string> index_params = {
            {"index_type", index_type},
            {"metric_type", metric_type},
            {"nlist", "64"}};
        std::map<std::string, std::string> type_params = {{"dim", "4"}};
        FieldIndexMeta fieldIndexMeta(
            vec_field_id, std::move(index_params), std::move(type_params));
        std::map<FieldId, FieldIndexMeta> filedMap = {
            {vec_field_id, fieldIndexMeta}};
        IndexMetaPtr metaPtr =
            std::make_shared<CollectionIndexMeta>(226985, std::move(filedMap));
        return metaPtr;
    }

    void
    ApplyBinlogInterimIndexConfigForTest(int32_t target_index_version = -1) {
        InterimIndexConfigForTest options;
        options.target_index_version = target_index_version;
        options.chunk_rows = 1024;
        options.nlist = 16;
        options.nprobe = 16;
        options.dense_vector_interim_index_type = dense_vec_intermin_index_type;
        ApplyInterimIndexConfigForTest(options);
    }

    OpenedIndex
    BuildFinalVectorIndex() {
        const auto config = Config{{knowhere::meta::METRIC_TYPE, metric_type},
                                   {knowhere::meta::DIM, data_d},
                                   {knowhere::indexparam::NLIST, 64}};
        auto build = [&]<typename T>() {
            // Keep the original logical row map: the engine tensor omits null
            // rows, while search filters/results still use segment offsets.
            return BuildVectorReader<T>(
                data_type,
                index_type,
                metric_type,
                data_d,
                data_n,
                static_cast<
                    const typename index::VectorBuildInput<T>::value_type*>(
                    raw_dataset->GetTensor()),
                config,
                true,
                nullable ? ValidityView::FromPacked(valid_data.data())
                         : ValidityView{},
                valid_count);
        };
        switch (data_type) {
            case DataType::VECTOR_FLOAT:
                return build.template operator()<float>();
            case DataType::VECTOR_FLOAT16:
                return build.template operator()<knowhere::fp16>();
            case DataType::VECTOR_BFLOAT16:
                return build.template operator()<knowhere::bf16>();
            case DataType::VECTOR_BINARY:
                return build.template operator()<bin1>();
            case DataType::VECTOR_INT8:
                return build.template operator()<int8_t>();
            case DataType::VECTOR_SPARSE_U32_F32:
                return build.template operator()<sparse_u32_f32>();
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported vector type in binlog consumer fixture");
        }
    }

    void
    LoadOtherFields() {
        auto dataset = DataGen(schema, data_n);
        auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        auto load_info = PrepareInsertBinlog(kCollectionID,
                                             kPartitionID,
                                             kSegmentID,
                                             dataset,
                                             cm,
                                             "",
                                             {vec_field_id.get()});
        segment->LoadFieldData(load_info);
    }

    void
    LoadVectorField(std::string mmap_dir_path = "") {
        auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        auto load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                        kPartitionID,
                                                        kSegmentID,
                                                        vec_field_id.get(),
                                                        {vec_field_data},
                                                        cm,
                                                        mmap_dir_path);
        segment->LoadFieldData(load_info);
    }

    const void*
    GetQueryData(int num_queries) {
        // Generate random query vectors for search
        switch (data_type) {
            case DataType::VECTOR_FLOAT:
                query_float_data =
                    GenRandomFloatVecData(num_queries, data_d, 999);
                return query_float_data.get();
            case DataType::VECTOR_FLOAT16:
                query_float16_data =
                    GenRandomFloat16VecData(num_queries, data_d, 999);
                return query_float16_data.get();
            case DataType::VECTOR_BFLOAT16:
                query_bfloat16_data =
                    GenRandomBFloat16VecData(num_queries, data_d, 999);
                return query_bfloat16_data.get();
            case DataType::VECTOR_BINARY:
                query_binary_data =
                    GenRandomBinaryVecData(num_queries, data_d, 999);
                return query_binary_data.get();
            case DataType::VECTOR_INT8:
                query_int8_data =
                    GenRandomInt8VecData(num_queries, data_d, 999);
                return query_int8_data.get();
            case DataType::VECTOR_SPARSE_U32_F32:
                query_sparse_data = GenerateRandomSparseFloatVector(
                    num_queries, kTestSparseDim, kTestSparseVectorDensity, 999);
                return query_sparse_data.get();
            default:
                throw std::runtime_error("unsupported vector type");
        }
    }

    void
    VerifyQueryResults(const std::vector<int64_t>& seg_offsets) {
        if (seg_offsets.empty()) {
            return;
        }

        std::vector<int64_t> valid_offsets;
        for (auto offset : seg_offsets) {
            if (offset >= 0 && offset < static_cast<int64_t>(data_n)) {
                valid_offsets.push_back(offset);
            }
        }
        if (valid_offsets.empty()) {
            return;
        }

        std::sort(valid_offsets.begin(), valid_offsets.end());
        valid_offsets.erase(
            std::unique(valid_offsets.begin(), valid_offsets.end()),
            valid_offsets.end());

        auto i64_fid = schema->get_primary_field_id().value();

        std::vector<proto::plan::GenericValue> values;
        for (auto offset : valid_offsets) {
            proto::plan::GenericValue val;
            val.set_int64_val(offset);
            values.push_back(val);
        }

        auto term_expr = std::make_shared<milvus::expr::TermFilterExpr>(
            milvus::expr::ColumnInfo(
                i64_fid, DataType::INT64, std::vector<std::string>()),
            values);

        auto plan = std::make_unique<query::RetrievePlan>(schema);
        plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        plan->plan_node_->plannodes_ =
            milvus::test::CreateRetrievePlanByExpr(term_expr);
        std::vector<FieldId> target_fields{vec_field_id};
        plan->field_ids_ = target_fields;

        auto retrieve_results = segment->Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

        ASSERT_TRUE(retrieve_results != nullptr);
        EXPECT_EQ(retrieve_results->fields_data_size(), 1);

        auto& field_data = retrieve_results->fields_data(0);
        EXPECT_TRUE(field_data.has_vectors());

        // Verify the number of returned vectors matches the number of valid offsets we queried
        size_t returned_count = 0;
        switch (data_type) {
            case DataType::VECTOR_FLOAT:
                returned_count =
                    field_data.vectors().float_vector().data_size() / data_d;
                break;
            case DataType::VECTOR_FLOAT16:
                returned_count = field_data.vectors().float16_vector().size() /
                                 (data_d * sizeof(milvus::float16));
                break;
            case DataType::VECTOR_BFLOAT16:
                returned_count = field_data.vectors().bfloat16_vector().size() /
                                 (data_d * sizeof(milvus::bfloat16));
                break;
            case DataType::VECTOR_BINARY:
                returned_count =
                    field_data.vectors().binary_vector().size() / (data_d / 8);
                break;
            case DataType::VECTOR_INT8:
                returned_count =
                    field_data.vectors().int8_vector().size() / data_d;
                break;
            case DataType::VECTOR_SPARSE_U32_F32:
                returned_count =
                    field_data.vectors().sparse_float_vector().contents_size();
                break;
            default:
                break;
        }

        if (!nullable) {
            EXPECT_EQ(returned_count, valid_offsets.size())
                << "Query returned " << returned_count << " vectors, expected "
                << valid_offsets.size();
        }

        EXPECT_GT(returned_count, 0)
            << "Query should return at least some vectors";
    }

 protected:
    milvus::SchemaPtr schema;
    knowhere::MetricType metric_type;
    DataType data_type;
    std::optional<std::string> dense_vec_intermin_index_type = std::nullopt;
    std::string index_type;
    bool nullable = false;
    int null_percent = 0;
    size_t data_n = 1000;
    size_t data_d = 8;
    size_t topk = 10;
    size_t valid_count = 0;
    milvus::FieldDataPtr vec_field_data = nullptr;
    milvus::segcore::SegmentSealedUPtr segment = nullptr;
    milvus::FieldId vec_field_id;
    knowhere::DataSetPtr raw_dataset;
    bool intermin_index_has_raw_data;
    std::vector<uint8_t> valid_data;
    std::vector<int64_t> row_ids;

    std::unique_ptr<float[]> raw_float_data;
    std::unique_ptr<milvus::float16[]> raw_float16_data;
    std::unique_ptr<milvus::bfloat16[]> raw_bfloat16_data;
    std::unique_ptr<uint8_t[]> raw_binary_data;
    std::unique_ptr<int8_t[]> raw_int8_data;
    std::unique_ptr<knowhere::sparse::SparseRow<milvus::SparseValueType>[]>
        raw_sparse_data;

    // Query data (generated randomly for each search)
    mutable std::unique_ptr<float[]> query_float_data;
    mutable std::unique_ptr<milvus::float16[]> query_float16_data;
    mutable std::unique_ptr<milvus::bfloat16[]> query_bfloat16_data;
    mutable std::unique_ptr<uint8_t[]> query_binary_data;
    mutable std::unique_ptr<int8_t[]> query_int8_data;
    mutable std::unique_ptr<
        knowhere::sparse::SparseRow<milvus::SparseValueType>[]>
        query_sparse_data;
};

static std::vector<Param>
GenerateTestParams() {
    std::vector<Param> params;

    std::vector<std::tuple<DataType,
                           knowhere::MetricType,
                           std::string,
                           std::optional<std::string>>>
        base_configs = {
            {DataType::VECTOR_FLOAT,
             knowhere::metric::L2,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
             knowhere::IndexEnum::
                 INDEX_FAISS_IVFFLAT_CC},  // intermin index has data
            {DataType::VECTOR_FLOAT,
             knowhere::metric::L2,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
             knowhere::IndexEnum::
                 INDEX_FAISS_SCANN_DVR},  // intermin index not has data
            {DataType::VECTOR_FLOAT16,
             knowhere::metric::L2,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC},
            {DataType::VECTOR_BFLOAT16,
             knowhere::metric::L2,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC},
            {DataType::VECTOR_BINARY,
             knowhere::metric::HAMMING,
             knowhere::IndexEnum::INDEX_FAISS_BIN_IVFFLAT,
             std::nullopt},
            {DataType::VECTOR_INT8,
             knowhere::metric::L2,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
             knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC},
            {DataType::VECTOR_SPARSE_U32_F32,
             knowhere::metric::IP,
             knowhere::IndexEnum::
                 INDEX_SPARSE_INVERTED_INDEX,  //intermin index not has data
             std::nullopt},
            {DataType::VECTOR_SPARSE_U32_F32,
             knowhere::metric::IP,
             knowhere::IndexEnum::
                 INDEX_SPARSE_WAND,  // intermin index not has data
             std::nullopt},
        };

    std::vector<std::tuple<bool, int>> null_configs = {
        {false, 0},  // non-nullable with 0% null
        {true, 0},   // nullable with 0% null
        {true, 20},  // nullable with 20% null
        {true, 100}  // nullable with 100% null
    };

    for (const auto& [data_type, metric, index_type, interim_index] :
         base_configs) {
        for (const auto& [nullable, null_percent] : null_configs) {
            params.emplace_back(data_type,
                                metric,
                                index_type,
                                interim_index,
                                nullable,
                                null_percent);
        }
    }
    return params;
}

INSTANTIATE_TEST_SUITE_P(MetricTypeParameters,
                         BinlogIndexTest,
                         ::testing::ValuesIn(GenerateTestParams()));

TEST(SealedInterimIndexTest, EstimateBuildMemory) {
    constexpr int64_t dim = 768;
    constexpr int64_t row_bytes = dim * sizeof(float);
    auto estimate = [&](const auto& type,
                        DataType dtype,
                        int64_t threshold,
                        const std::string& metric = "L2",
                        std::vector<int64_t> counts =
                            std::vector<int64_t>(5, 1280)) {
        auto schema = std::make_shared<Schema>();
        auto field = schema->AddDebugField("vec", dtype, dim, metric);
        // No payloads: admission must use chunk metadata only.
        auto source = std::make_unique<TestChunkTranslator>(
            std::move(counts),
            "interim-estimate",
            std::vector<std::unique_ptr<Chunk>>{});
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(source));
        auto column =
            std::make_shared<ChunkedColumn>(std::move(slot), (*schema)[field]);
        InterimSealedIndexTranslator translator(
            column,
            1,
            field.get(),
            type,
            metric,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            {{knowhere::indexparam::SUB_DIM, 4},
             {knowhere::indexparam::REFINE_TYPE,
              knowhere::RefineType::DATA_VIEW}},
            dim,
            false,
            dtype,
            threshold);
        return translator.estimated_loading_usage({0});
    };

    // The fourth whole chunk crosses the threshold. The fifth is appended.
    const auto& ivf = knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
    auto single = estimate(ivf, DataType::VECTOR_FLOAT, 1280);
    auto merged = estimate(ivf, DataType::VECTOR_FLOAT, 4992);
    EXPECT_EQ(merged.resident.memory_bytes, single.resident.memory_bytes);
    EXPECT_EQ(single.private_overhead.memory_bytes, 6400 * row_bytes / 2);
    EXPECT_EQ(merged.private_overhead.memory_bytes, 5120 * row_bytes);
    constexpr auto fp32 = DataType::VECTOR_FLOAT;
    EXPECT_EQ(estimate(ivf, fp32, 4992, "COSINE").private_overhead.memory_bytes,
              5120 * 2 * row_bytes);
    for (auto type : {DataType::VECTOR_FLOAT16, DataType::VECTOR_BFLOAT16}) {
        EXPECT_EQ(estimate(ivf, type, 4992).private_overhead.memory_bytes,
                  5120 * (row_bytes / 2 + row_bytes));
        EXPECT_EQ(
            estimate(ivf, type, 4992, "COSINE").private_overhead.memory_bytes,
            5120 * (row_bytes / 2 + 2 * row_bytes));
    }

    const auto& dvr = knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR;
    // Budget the merged prefix and two fp32 training buffers.
    EXPECT_GE(estimate(dvr, fp32, 4992).private_overhead.memory_bytes,
              5120 * 3 * row_bytes);
    auto scann = estimate(dvr, fp32, 4992, "COSINE");
    // Two 4-bit codes per byte, plus the row id and norm.
    EXPECT_EQ(scann.resident.memory_bytes,
              6400 * (dim / 8 + sizeof(int64_t) + sizeof(float)));
    EXPECT_GE(scann.private_overhead.memory_bytes, 5120 * 3 * row_bytes);

    // With sixteen equal chunks the segment allowance covers both the merged
    // two-chunk build and each subsequent append.
    auto balanced =
        estimate(dvr, fp32, 2048, "COSINE", std::vector<int64_t>(16, 1024));
    EXPECT_EQ(balanced.private_overhead.memory_bytes, 16384 * row_bytes / 2);

    // Use the largest trailing chunk for Add, after the merge is released.
    const std::vector<int64_t> counts{8192, 57344};
    auto dvr_tail = estimate(dvr, fp32, 8192, "COSINE", counts);
    EXPECT_EQ(dvr_tail.private_overhead.memory_bytes, 57344 * 2 * row_bytes);
    auto ivf_tail = estimate(ivf, fp32, 8192, "COSINE", counts);
    EXPECT_EQ(ivf_tail.private_overhead.memory_bytes, 57344 * row_bytes);
    auto after_merge = estimate(dvr, fp32, 2048, "L2", {1024, 1024, 8192});
    EXPECT_EQ(after_merge.private_overhead.memory_bytes, 8192 * 2 * row_bytes);
}

TEST(SealedInterimIndexTest, EstimateNullableBuildMemory) {
    constexpr int64_t dim = 2;
    constexpr int64_t row_bytes = dim * sizeof(float);
    // Eight logical rows meet the threshold. With one null, Build must
    // also take the next three vectors. Only the validity bits are read.
    char first = 0x7f;
    char tail = 0x07;
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(std::make_unique<FixedWidthChunk>(
        8, dim, &first, sizeof(first), sizeof(float), true, nullptr));
    chunks.push_back(std::make_unique<FixedWidthChunk>(
        3, dim, &tail, sizeof(tail), sizeof(float), true, nullptr));
    auto source = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{8, 3}, "interim-nullable", std::move(chunks));
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(source));
    auto schema = std::make_shared<Schema>();
    constexpr auto dtype = DataType::VECTOR_FLOAT;
    auto field = schema->AddDebugField("vec", dtype, dim, "L2", true);
    auto column =
        std::make_shared<ChunkedColumn>(std::move(slot), (*schema)[field]);
    InterimSealedIndexTranslator translator(
        column,
        1,
        field.get(),
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
        "L2",
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        knowhere::Json::object(),
        dim,
        false,
        dtype,
        8);
    EXPECT_ANY_THROW(translator.estimated_loading_usage({0}));
    column->BuildValidRowIds(nullptr);
    const auto usage = translator.estimated_loading_usage({0});
    constexpr int64_t bitmap = 2;
    constexpr int64_t maps = (11 + 10) * sizeof(int32_t);
    EXPECT_EQ(usage.resident.memory_bytes, 10 * row_bytes + bitmap + maps);
    EXPECT_EQ(usage.private_overhead.memory_bytes, bitmap + 10 * row_bytes);
}

TEST(SealedInterimIndexTest, ScannDataViewAcrossMergedPrefix) {
    constexpr int64_t dim = 16;
    constexpr int64_t first = 8;
    constexpr int64_t prefix = 640;
    constexpr int64_t rows = prefix + 32;
    const auto type = knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR;
    const auto version = knowhere::Version::GetCurrentVersion().VersionNumber();
    const knowhere::Json build{
        {knowhere::meta::DIM, dim},
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::NUM_BUILD_THREAD, 1},
        {knowhere::indexparam::NLIST, 1},
        {knowhere::indexparam::SUB_DIM, 2},
        {knowhere::indexparam::REFINE_TYPE, knowhere::RefineType::DATA_VIEW}};
    std::string error;
    const auto status = knowhere::IndexStaticFaced<float>::ConfigCheck(
        type, version, build, error);
    if (status == knowhere::Status::invalid_instruction_set) {
        GTEST_SKIP() << "SCANN_DVR requires PQ fast scan";
    }
    ASSERT_EQ(status, knowhere::Status::success) << error;

    // ScaNN needs at least 16 training rows. The first chunk alone cannot
    // train, and the third chunk must be appended after Build.
    auto values = GenRandomFloatVecData(rows, dim);
    std::vector<std::vector<float>> buffers;
    auto cells = [&] {
        const std::vector<int64_t> counts{first, prefix - first, rows - prefix};
        std::vector<std::unique_ptr<Chunk>> chunks;
        auto* data = values.get();
        for (auto count : counts) {
            auto& buffer = buffers.emplace_back(data, data + count * dim);
            chunks.push_back(std::make_unique<FixedWidthChunk>(
                count,
                dim,
                reinterpret_cast<char*>(buffer.data()),
                buffer.size() * sizeof(float),
                sizeof(float),
                false,
                nullptr));
            data += count * dim;
        }
        auto source = std::make_unique<TestChunkTranslator>(
            counts, "interim-scann-view", std::move(chunks));
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(source));
        auto schema = std::make_shared<Schema>();
        auto field = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
        auto column =
            std::make_shared<ChunkedColumn>(std::move(slot), (*schema)[field]);
        InterimSealedIndexTranslator translator(column,
                                                1,
                                                field.get(),
                                                type,
                                                knowhere::metric::L2,
                                                version,
                                                build,
                                                dim,
                                                false,
                                                DataType::VECTOR_FLOAT,
                                                prefix);
        return translator.get_cells(nullptr, {0});
    }();
    ASSERT_EQ(cells.size(), 1);
    ASSERT_NE(cells.front().second, nullptr);
    auto& index = cells.front().second->native_index;
    ASSERT_EQ(index.Count(), rows);

    // The translator and merged buffer are gone. Refine every candidate
    // through ViewDataOp on both sides of the two original chunk boundaries.
    const knowhere::Json search{
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::TOPK, 1},
        {knowhere::indexparam::NPROBE, 1},
        {knowhere::indexparam::REFINE_RATIO, static_cast<float>(rows)},
        {knowhere::indexparam::REFINE_WITH_QUANT, false}};
    for (auto boundary : {first, prefix}) {
        auto queries =
            knowhere::GenDataSet(2, dim, values.get() + (boundary - 1) * dim);
        auto hits = index.Search(queries, search, knowhere::BitsetView{});
        ASSERT_TRUE(hits.has_value()) << hits.what();
        ASSERT_EQ(hits.value()->GetRows(), 2);
        ASSERT_EQ(hits.value()->GetDim(), 1);
        ASSERT_NE(hits.value()->GetIds(), nullptr);
        ASSERT_NE(hits.value()->GetDistance(), nullptr);
        for (int64_t i = 0; i < 2; ++i) {
            EXPECT_EQ(hits.value()->GetIds()[i], boundary - 1 + i);
            EXPECT_FLOAT_EQ(hits.value()->GetDistance()[i], 0.0F);
        }
    }
}

class SealedInterimIndexVersionTest : public BinlogIndexTest {};

TEST_P(SealedInterimIndexVersionTest,
       SupportsSindiWithConfiguredMaximumVersion) {
    ScopedSegcoreConfigRestore config_restore;
    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX},
        {"metric_type", knowhere::metric::IP},
        {knowhere::indexparam::INVERTED_INDEX_ALGO, "SINDI"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(data_d)}};
    FieldIndexMeta field_index_meta(
        vec_field_id, std::move(index_params), std::move(type_params));
    auto collection_index_meta = std::make_shared<CollectionIndexMeta>(
        226985,
        std::map<FieldId, FieldIndexMeta>{{vec_field_id, field_index_meta}});

    segment = CreateSealedSegment(schema, collection_index_meta);
    LoadOtherFields();
    ApplyBinlogInterimIndexConfigForTest(
        knowhere::Version::GetMaximumVersion().VersionNumber());
    LoadVectorField();
    ASSERT_TRUE(segment->HasIndex(vec_field_id));
    SegcoreConfig::default_config().set_interim_index_target_version(-1);

    constexpr int64_t num_queries = 1;
    milvus::proto::plan::PlanNode plan_node;
    auto* vector_anns = plan_node.mutable_vector_anns();
    vector_anns->set_vector_type(DataTypeToVectorType(data_type));
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(vec_field_id.get());
    auto* query_info = vector_anns->mutable_query_info();
    query_info->set_topk(topk);
    query_info->set_metric_type(metric_type);
    query_info->set_search_params(R"({"drop_ratio_search": 0})");

    auto plan_str = plan_node.SerializeAsString();
    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_str.data(), plan_str.size());
    auto ph_group_raw = CreatePlaceholderGroupForVectorType(
        data_type, num_queries, data_d, GetQueryData(num_queries));
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());
    auto result = segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
    EXPECT_EQ(result->total_nq_, num_queries);
    EXPECT_EQ(result->unity_topK_, topk);
    EXPECT_EQ(result->distances_.size(), num_queries * topk);
    EXPECT_EQ(result->seg_offsets_.size(), num_queries * topk);
}

INSTANTIATE_TEST_SUITE_P(KnowhereMaximumVersion,
                         SealedInterimIndexVersionTest,
                         ::testing::Values(std::make_tuple(
                             DataType::VECTOR_SPARSE_U32_F32,
                             knowhere::metric::IP,
                             knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX,
                             std::nullopt,
                             false,
                             0)));

TEST(test_chunk_segment,
     NullableVectorProjectionFallsBackWhenLoadedIndexHasNoValidData) {
    auto schema = std::make_shared<Schema>();
    const int64_t dim = 8;
    const int64_t data_n = 200;
    auto vec_field_id = schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2, true);
    auto i64_fid = schema->AddDebugField("counter", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    std::map<std::string, std::string> index_params = {
        {"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
        {"metric_type", knowhere::metric::L2},
        {"nlist", "16"}};
    std::map<std::string, std::string> type_params = {
        {"dim", std::to_string(dim)}};
    FieldIndexMeta field_index_meta(
        vec_field_id, std::move(index_params), std::move(type_params));
    IndexMetaPtr collection_index_meta = std::make_shared<CollectionIndexMeta>(
        226985,
        std::map<FieldId, FieldIndexMeta>{{vec_field_id, field_index_meta}});

    auto segment = CreateSealedSegment(schema, collection_index_meta);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    std::vector<uint8_t> valid_data((data_n + 7) / 8, 0);
    int64_t valid_count = 0;
    for (int64_t i = 0; i < data_n; ++i) {
        if ((i % 100) >= 50) {
            valid_data[i >> 3] |= (1 << (i & 0x07));
            ++valid_count;
        }
    }
    ASSERT_EQ(valid_count, data_n / 2);

    std::vector<float> vec_values(valid_count * dim);
    for (int64_t i = 0; i < valid_count; ++i) {
        for (int64_t d = 0; d < dim; ++d) {
            vec_values[i * dim + d] = static_cast<float>(i * dim + d);
        }
    }

    auto vec_field_data = milvus::storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, true, dim);
    auto vec_field_data_impl =
        std::dynamic_pointer_cast<milvus::FieldData<milvus::FloatVector>>(
            vec_field_data);
    ASSERT_NE(vec_field_data_impl, nullptr);
    vec_field_data_impl->FillFieldData(
        vec_values.data(), valid_data.data(), data_n, 0);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_field_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                          kPartitionID,
                                                          kSegmentID,
                                                          vec_field_id.get(),
                                                          {vec_field_data},
                                                          cm);
    ASSERT_NO_THROW(segment->LoadFieldData(load_field_info));
    ASSERT_TRUE(segment->HasFieldData(vec_field_id));
    ASSERT_EQ(segment->get_row_count(), data_n);

    auto indexing =
        BuildVectorReader<float>(DataType::VECTOR_FLOAT,
                                 knowhere::IndexEnum::INDEX_FAISS_IVFFLAT,
                                 knowhere::metric::L2,
                                 dim,
                                 valid_count,
                                 vec_values.data(),
                                 {{knowhere::indexparam::NLIST, 16}});
    auto load_info = MakeLoadIndexInfo(
        std::move(indexing), DataType::VECTOR_FLOAT, vec_field_id.get());
    ASSERT_NO_THROW(segment->LoadIndex(load_info));
    ASSERT_TRUE(segment->HasIndex(vec_field_id));

    auto& segcore_config = milvus::segcore::SegcoreConfig::default_config();
    auto previous_prefer_field_data =
        segcore_config.get_prefer_field_data_when_index_has_raw_data();
    struct PreferFieldDataGuard {
        milvus::segcore::SegcoreConfig& config;
        bool previous_value;

        ~PreferFieldDataGuard() {
            config.set_prefer_field_data_when_index_has_raw_data(
                previous_value);
        }
    } prefer_field_data_guard{segcore_config, previous_prefer_field_data};
    segcore_config.set_prefer_field_data_when_index_has_raw_data(true);

    std::vector<int64_t> null_offsets = {0, 1, 100, 101};
    auto null_result = sealed->bulk_subscript(
        nullptr, vec_field_id, null_offsets.data(), null_offsets.size());

    const auto& null_valid_data = GetFieldDataRowValidData(*null_result);
    ASSERT_EQ(null_valid_data.size(), null_offsets.size());
    for (int i = 0; i < null_valid_data.size(); ++i) {
        EXPECT_FALSE(null_valid_data[i]);
    }
    EXPECT_TRUE(null_result->vectors().float_vector().data().empty());

    std::vector<int64_t> offsets = {0, 50, 100, 150};
    auto result = sealed->bulk_subscript(
        nullptr, vec_field_id, offsets.data(), offsets.size());

    const auto& result_valid_data = GetFieldDataRowValidData(*result);
    ASSERT_EQ(result_valid_data.size(), offsets.size());
    EXPECT_FALSE(result_valid_data[0]);
    EXPECT_TRUE(result_valid_data[1]);
    EXPECT_FALSE(result_valid_data[2]);
    EXPECT_TRUE(result_valid_data[3]);

    const auto& returned = result->vectors().float_vector().data();
    ASSERT_EQ(returned.size(), 2 * dim);
    std::vector<int64_t> expected_physical_offsets = {0, 50};
    for (int64_t i = 0;
         i < static_cast<int64_t>(expected_physical_offsets.size());
         ++i) {
        auto physical_offset = expected_physical_offsets[i];
        for (int64_t d = 0; d < dim; ++d) {
            EXPECT_FLOAT_EQ(returned[i * dim + d],
                            vec_values[physical_offset * dim + d]);
        }
    }
}

TEST_P(BinlogIndexTest, AccuracyWithLoadFieldData) {
    ScopedSegcoreConfigRestore config_restore;
    IndexMetaPtr collection_index_meta = GetCollectionIndexMeta(index_type);

    segment = CreateSealedSegment(schema, collection_index_meta);
    LoadOtherFields();

    ApplyBinlogInterimIndexConfigForTest();
    auto& segcore_config = milvus::segcore::SegcoreConfig::default_config();
    // 1. load field data, and build binlog index for binlog data
    LoadVectorField();

    //assert segment has been built binlog index
    bool supports_interim_index =
        (data_type == DataType::VECTOR_FLOAT ||
         data_type == DataType::VECTOR_FLOAT16 ||
         data_type == DataType::VECTOR_BFLOAT16 ||
         data_type == DataType::VECTOR_SPARSE_U32_F32);
    int64_t valid_row_count = nullable ? valid_count : data_n;
    int64_t threshold = segcore_config.get_nlist() * 39;
    bool should_have_index =
        supports_interim_index && (valid_row_count >= threshold);
    if (should_have_index) {
        EXPECT_TRUE(segment->HasIndex(vec_field_id));
    } else {
        EXPECT_FALSE(segment->HasIndex(vec_field_id));
    }
    EXPECT_EQ(segment->get_row_count(), data_n);
    EXPECT_TRUE(segment->HasFieldData(vec_field_id));

    // 2. search binlog index
    auto num_queries = 10;
    milvus::proto::plan::PlanNode plan_node;
    auto vector_anns = plan_node.mutable_vector_anns();
    vector_anns->set_vector_type(DataTypeToVectorType(data_type));
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(vec_field_id.get());
    auto query_info = vector_anns->mutable_query_info();
    query_info->set_topk(topk);
    query_info->set_round_decimal(3);
    query_info->set_metric_type(metric_type);
    query_info->set_search_params(R"({"nprobe": 16})");
    auto plan_str = plan_node.SerializeAsString();

    auto ph_group_raw = CreatePlaceholderGroupForVectorType(
        data_type, num_queries, data_d, GetQueryData(num_queries));

    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_str.data(), plan_str.size());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    std::vector<const milvus::query::PlaceholderGroup*> ph_group_arr = {
        ph_group.get()};
    auto binlog_index_sr =
        segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
    ASSERT_EQ(binlog_index_sr->total_nq_, num_queries);
    EXPECT_EQ(binlog_index_sr->unity_topK_, topk);
    EXPECT_EQ(binlog_index_sr->distances_.size(), num_queries * topk);
    EXPECT_EQ(binlog_index_sr->seg_offsets_.size(), num_queries * topk);

    for (int q = 0; q < num_queries; ++q) {
        for (size_t k = 0; k < topk; ++k) {
            int64_t seg_offset = binlog_index_sr->seg_offsets_[q * topk + k];
            if (seg_offset == -1) {
                continue;  // No result for this position
            }
            ASSERT_GE(seg_offset, 0);
            ASSERT_LT(seg_offset, static_cast<int64_t>(data_n));

            if (nullable) {
                bool is_valid =
                    (valid_data[seg_offset >> 3] >> (seg_offset & 0x07)) & 1;
                EXPECT_TRUE(is_valid)
                    << "Search returned invalid (null) row at seg_offset="
                    << seg_offset;
            }
        }
    }

    VerifyQueryResults(binlog_index_sr->seg_offsets_);

    {
        milvus::proto::plan::PlanNode filtered_plan_node;
        auto filtered_vector_anns = filtered_plan_node.mutable_vector_anns();
        filtered_vector_anns->set_vector_type(DataTypeToVectorType(data_type));
        filtered_vector_anns->set_placeholder_tag("$0");
        filtered_vector_anns->set_field_id(vec_field_id.get());
        auto filtered_query_info = filtered_vector_anns->mutable_query_info();
        filtered_query_info->set_topk(topk);
        filtered_query_info->set_round_decimal(3);
        filtered_query_info->set_metric_type(metric_type);
        filtered_query_info->set_search_params(R"({"nprobe": 16})");

        auto i64_fid = schema->get_primary_field_id().value();
        auto* predicate = filtered_vector_anns->mutable_predicates();
        auto* unary_range = predicate->mutable_unary_range_expr();
        auto* col_info = unary_range->mutable_column_info();
        col_info->set_field_id(i64_fid.get());
        col_info->set_data_type(milvus::proto::schema::DataType::Int64);
        unary_range->set_op(milvus::proto::plan::OpType::GreaterEqual);
        unary_range->mutable_value()->set_int64_val(data_n / 2);

        auto filtered_plan_str = filtered_plan_node.SerializeAsString();
        auto filtered_plan = milvus::query::CreateSearchPlanByExpr(
            schema, filtered_plan_str.data(), filtered_plan_str.size());
        auto filtered_ph_group = ParsePlaceholderGroup(
            filtered_plan.get(), ph_group_raw.SerializeAsString());

        auto filtered_sr = segment->Search(
            filtered_plan.get(), filtered_ph_group.get(), MAX_TIMESTAMP);

        ASSERT_EQ(filtered_sr->total_nq_, num_queries);
        EXPECT_EQ(filtered_sr->unity_topK_, topk);

        for (size_t i = 0; i < filtered_sr->seg_offsets_.size(); ++i) {
            int64_t seg_offset = filtered_sr->seg_offsets_[i];
            if (seg_offset != -1) {
                EXPECT_GE(seg_offset, data_n / 2)
                    << "Filtered search returned row " << seg_offset
                    << " which should have been filtered (pk < " << data_n / 2
                    << ")";

                if (nullable) {
                    bool is_valid =
                        (valid_data[seg_offset >> 3] >> (seg_offset & 0x07)) &
                        1;
                    EXPECT_TRUE(is_valid) << "Filtered search returned invalid "
                                             "(null) row at seg_offset="
                                          << seg_offset;
                }
            }
        }
    }

    if (null_percent != 100 && supports_interim_index) {
        {
            auto indexing = BuildFinalVectorIndex();
            auto load_info = MakeLoadIndexInfo(
                std::move(indexing), data_type, vec_field_id.get());
            ASSERT_NO_THROW(segment->LoadIndex(load_info));

            EXPECT_TRUE(segment->HasIndex(vec_field_id));
            EXPECT_EQ(segment->get_row_count(), data_n);

            std::unique_ptr<SearchResult> ivf_sr;
            try {
                ivf_sr =
                    segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
            } catch (const std::exception& e) {
                throw;
            }

            ASSERT_EQ(ivf_sr->total_nq_, num_queries);
            EXPECT_EQ(ivf_sr->unity_topK_, topk);
            EXPECT_EQ(ivf_sr->distances_.size(), num_queries * topk);
            EXPECT_EQ(ivf_sr->seg_offsets_.size(), num_queries * topk);

            auto similary =
                GetKnnSearchRecall(num_queries,
                                   binlog_index_sr->seg_offsets_.data(),
                                   topk,
                                   ivf_sr->seg_offsets_.data(),
                                   topk);
            ASSERT_GT(similary, 0.45);

            VerifyQueryResults(ivf_sr->seg_offsets_);

            {
                milvus::proto::plan::PlanNode ivf_filtered_plan_node;
                auto ivf_filtered_anns =
                    ivf_filtered_plan_node.mutable_vector_anns();
                ivf_filtered_anns->set_vector_type(
                    DataTypeToVectorType(data_type));
                ivf_filtered_anns->set_placeholder_tag("$0");
                ivf_filtered_anns->set_field_id(vec_field_id.get());
                auto ivf_filtered_info =
                    ivf_filtered_anns->mutable_query_info();
                ivf_filtered_info->set_topk(topk);
                ivf_filtered_info->set_round_decimal(3);
                ivf_filtered_info->set_metric_type(metric_type);
                ivf_filtered_info->set_search_params(R"({"nprobe": 16})");

                // Add filter: pk >= data_n/2
                auto i64_fid = schema->get_primary_field_id().value();
                auto* predicate = ivf_filtered_anns->mutable_predicates();
                auto* unary_range = predicate->mutable_unary_range_expr();
                auto* col_info = unary_range->mutable_column_info();
                col_info->set_field_id(i64_fid.get());
                col_info->set_data_type(milvus::proto::schema::DataType::Int64);
                unary_range->set_op(milvus::proto::plan::OpType::GreaterEqual);
                unary_range->mutable_value()->set_int64_val(data_n / 2);

                auto ivf_filtered_str =
                    ivf_filtered_plan_node.SerializeAsString();
                auto ivf_filtered_plan = milvus::query::CreateSearchPlanByExpr(
                    schema, ivf_filtered_str.data(), ivf_filtered_str.size());
                auto ivf_filtered_ph = ParsePlaceholderGroup(
                    ivf_filtered_plan.get(), ph_group_raw.SerializeAsString());

                auto ivf_filtered_sr = segment->Search(ivf_filtered_plan.get(),
                                                       ivf_filtered_ph.get(),
                                                       MAX_TIMESTAMP);

                ASSERT_EQ(ivf_filtered_sr->total_nq_, num_queries);
                EXPECT_EQ(ivf_filtered_sr->unity_topK_, topk);

                // Verify all returned offsets are >= data_n/2
                for (size_t i = 0; i < ivf_filtered_sr->seg_offsets_.size();
                     ++i) {
                    int64_t seg_offset = ivf_filtered_sr->seg_offsets_[i];
                    if (seg_offset != -1) {
                        EXPECT_GE(seg_offset, data_n / 2)
                            << "IVF filtered search returned row " << seg_offset
                            << " which should have been filtered";

                        if (nullable) {
                            bool is_valid = (valid_data[seg_offset >> 3] >>
                                             (seg_offset & 0x07)) &
                                            1;
                            EXPECT_TRUE(is_valid)
                                << "IVF filtered search returned invalid row "
                                   "at seg_offset="
                                << seg_offset;
                        }
                    }
                }
            }
        }
    }
}

TEST_P(BinlogIndexTest, AccuracyWithMapFieldData) {
    ScopedSegcoreConfigRestore config_restore;
    IndexMetaPtr collection_index_meta = GetCollectionIndexMeta(index_type);

    segment = CreateSealedSegment(schema, collection_index_meta);
    LoadOtherFields();

    ApplyBinlogInterimIndexConfigForTest();
    auto& segcore_config = milvus::segcore::SegcoreConfig::default_config();
    // 1. load field data, and build binlog index for binlog data
    LoadVectorField("./data/mmap-test");

    //assert segment has been built binlog index
    bool supports_interim_index =
        (data_type == DataType::VECTOR_FLOAT ||
         data_type == DataType::VECTOR_FLOAT16 ||
         data_type == DataType::VECTOR_BFLOAT16 ||
         data_type == DataType::VECTOR_SPARSE_U32_F32);
    int64_t valid_row_count = nullable ? valid_count : data_n;
    int64_t threshold = segcore_config.get_nlist() * 39;
    bool should_have_index =
        supports_interim_index && (valid_row_count >= threshold);
    if (should_have_index) {
        EXPECT_TRUE(segment->HasIndex(vec_field_id));
    } else {
        EXPECT_FALSE(segment->HasIndex(vec_field_id));
    }
    EXPECT_EQ(segment->get_row_count(), data_n);
    EXPECT_TRUE(segment->HasFieldData(vec_field_id));

    // 2. search binlog index
    auto num_queries = std::min(10, (int)valid_count);
    if (num_queries == 0) {
        return;
    }

    milvus::proto::plan::PlanNode plan_node;
    auto vector_anns = plan_node.mutable_vector_anns();
    vector_anns->set_vector_type(DataTypeToVectorType(data_type));
    vector_anns->set_placeholder_tag("$0");
    vector_anns->set_field_id(vec_field_id.get());

    auto query_info = vector_anns->mutable_query_info();
    query_info->set_topk(topk);
    query_info->set_round_decimal(3);
    query_info->set_metric_type(metric_type);
    query_info->set_search_params(R"({"nprobe": 16})");
    auto plan_str = plan_node.SerializeAsString();

    // Use the first num_queries vectors from raw data as queries
    auto ph_group_raw = CreatePlaceholderGroupForVectorType(
        data_type, num_queries, data_d, GetQueryData(num_queries));

    auto plan = milvus::query::CreateSearchPlanByExpr(
        schema, plan_str.data(), plan_str.size());
    auto ph_group =
        ParsePlaceholderGroup(plan.get(), ph_group_raw.SerializeAsString());

    std::vector<const milvus::query::PlaceholderGroup*> ph_group_arr = {
        ph_group.get()};
    auto binlog_index_sr =
        segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
    ASSERT_EQ(binlog_index_sr->total_nq_, num_queries);
    EXPECT_EQ(binlog_index_sr->unity_topK_, topk);
    EXPECT_EQ(binlog_index_sr->distances_.size(), num_queries * topk);
    EXPECT_EQ(binlog_index_sr->seg_offsets_.size(), num_queries * topk);

    for (int q = 0; q < num_queries; ++q) {
        for (size_t k = 0; k < topk; ++k) {
            int64_t seg_offset = binlog_index_sr->seg_offsets_[q * topk + k];
            if (seg_offset == -1) {
                continue;
            }
            ASSERT_GE(seg_offset, 0);
            ASSERT_LT(seg_offset, static_cast<int64_t>(data_n));

            if (nullable) {
                bool is_valid =
                    (valid_data[seg_offset >> 3] >> (seg_offset & 0x07)) & 1;
                EXPECT_TRUE(is_valid)
                    << "Search returned invalid (null) row at seg_offset="
                    << seg_offset;
            }
        }
    }

    VerifyQueryResults(binlog_index_sr->seg_offsets_);

    {
        milvus::proto::plan::PlanNode filtered_plan_node;
        auto filtered_vector_anns = filtered_plan_node.mutable_vector_anns();
        filtered_vector_anns->set_vector_type(DataTypeToVectorType(data_type));
        filtered_vector_anns->set_placeholder_tag("$0");
        filtered_vector_anns->set_field_id(vec_field_id.get());
        auto filtered_query_info = filtered_vector_anns->mutable_query_info();
        filtered_query_info->set_topk(topk);
        filtered_query_info->set_round_decimal(3);
        filtered_query_info->set_metric_type(metric_type);
        filtered_query_info->set_search_params(R"({"nprobe": 16})");

        auto i64_fid = schema->get_primary_field_id().value();
        auto* predicate = filtered_vector_anns->mutable_predicates();
        auto* unary_range = predicate->mutable_unary_range_expr();
        auto* col_info = unary_range->mutable_column_info();
        col_info->set_field_id(i64_fid.get());
        col_info->set_data_type(milvus::proto::schema::DataType::Int64);
        unary_range->set_op(milvus::proto::plan::OpType::GreaterEqual);
        unary_range->mutable_value()->set_int64_val(data_n / 2);

        auto filtered_plan_str = filtered_plan_node.SerializeAsString();
        auto filtered_plan = milvus::query::CreateSearchPlanByExpr(
            schema, filtered_plan_str.data(), filtered_plan_str.size());
        auto filtered_ph_group = ParsePlaceholderGroup(
            filtered_plan.get(), ph_group_raw.SerializeAsString());

        auto filtered_sr = segment->Search(
            filtered_plan.get(), filtered_ph_group.get(), MAX_TIMESTAMP);

        ASSERT_EQ(filtered_sr->total_nq_, num_queries);
        EXPECT_EQ(filtered_sr->unity_topK_, topk);

        for (size_t i = 0; i < filtered_sr->seg_offsets_.size(); ++i) {
            int64_t seg_offset = filtered_sr->seg_offsets_[i];
            if (seg_offset != -1) {
                EXPECT_GE(seg_offset, data_n / 2)
                    << "Filtered search returned row " << seg_offset
                    << " which should have been filtered (pk < " << data_n / 2
                    << ")";

                if (nullable) {
                    bool is_valid =
                        (valid_data[seg_offset >> 3] >> (seg_offset & 0x07)) &
                        1;
                    EXPECT_TRUE(is_valid) << "Filtered search returned invalid "
                                             "(null) row at seg_offset="
                                          << seg_offset;
                }
            }
        }
    }

    if (null_percent != 100 && supports_interim_index) {
        // 3. update vector index
        {
            auto indexing = BuildFinalVectorIndex();
            auto load_info = MakeLoadIndexInfo(
                std::move(indexing), data_type, vec_field_id.get());
            ASSERT_NO_THROW(segment->LoadIndex(load_info));
            EXPECT_TRUE(segment->HasIndex(vec_field_id));
            EXPECT_EQ(segment->get_row_count(), data_n);
            auto ivf_sr =
                segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
            ASSERT_EQ(ivf_sr->total_nq_, num_queries);
            EXPECT_EQ(ivf_sr->unity_topK_, topk);
            EXPECT_EQ(ivf_sr->distances_.size(), num_queries * topk);
            EXPECT_EQ(ivf_sr->seg_offsets_.size(), num_queries * topk);

            auto similary =
                GetKnnSearchRecall(num_queries,
                                   binlog_index_sr->seg_offsets_.data(),
                                   topk,
                                   ivf_sr->seg_offsets_.data(),
                                   topk);
            ASSERT_GT(similary, 0.45);

            VerifyQueryResults(ivf_sr->seg_offsets_);

            {
                milvus::proto::plan::PlanNode ivf_filtered_plan_node;
                auto ivf_filtered_anns =
                    ivf_filtered_plan_node.mutable_vector_anns();
                ivf_filtered_anns->set_vector_type(
                    DataTypeToVectorType(data_type));
                ivf_filtered_anns->set_placeholder_tag("$0");
                ivf_filtered_anns->set_field_id(vec_field_id.get());
                auto ivf_filtered_info =
                    ivf_filtered_anns->mutable_query_info();
                ivf_filtered_info->set_topk(topk);
                ivf_filtered_info->set_round_decimal(3);
                ivf_filtered_info->set_metric_type(metric_type);
                ivf_filtered_info->set_search_params(R"({"nprobe": 16})");

                auto i64_fid = schema->get_primary_field_id().value();
                auto* predicate = ivf_filtered_anns->mutable_predicates();
                auto* unary_range = predicate->mutable_unary_range_expr();
                auto* col_info = unary_range->mutable_column_info();
                col_info->set_field_id(i64_fid.get());
                col_info->set_data_type(milvus::proto::schema::DataType::Int64);
                unary_range->set_op(milvus::proto::plan::OpType::GreaterEqual);
                unary_range->mutable_value()->set_int64_val(data_n / 2);

                auto ivf_filtered_str =
                    ivf_filtered_plan_node.SerializeAsString();
                auto ivf_filtered_plan = milvus::query::CreateSearchPlanByExpr(
                    schema, ivf_filtered_str.data(), ivf_filtered_str.size());
                auto ivf_filtered_ph = ParsePlaceholderGroup(
                    ivf_filtered_plan.get(), ph_group_raw.SerializeAsString());

                auto ivf_filtered_sr = segment->Search(ivf_filtered_plan.get(),
                                                       ivf_filtered_ph.get(),
                                                       MAX_TIMESTAMP);

                ASSERT_EQ(ivf_filtered_sr->total_nq_, num_queries);
                EXPECT_EQ(ivf_filtered_sr->unity_topK_, topk);

                for (size_t i = 0; i < ivf_filtered_sr->seg_offsets_.size();
                     ++i) {
                    int64_t seg_offset = ivf_filtered_sr->seg_offsets_[i];
                    if (seg_offset != -1) {
                        EXPECT_GE(seg_offset, data_n / 2)
                            << "IVF filtered search returned row " << seg_offset
                            << " which should have been filtered";

                        if (nullable) {
                            bool is_valid = (valid_data[seg_offset >> 3] >>
                                             (seg_offset & 0x07)) &
                                            1;
                            EXPECT_TRUE(is_valid)
                                << "IVF filtered search returned invalid row "
                                   "at seg_offset="
                                << seg_offset;
                        }
                    }
                }
            }
        }
    }
}

TEST_P(BinlogIndexTest, DisableInterimIndex) {
    IndexMetaPtr collection_index_meta = GetCollectionIndexMeta(index_type);

    segment = CreateSealedSegment(schema, collection_index_meta);
    LoadOtherFields();
    SegcoreSetEnableInterminSegmentIndex(false);

    LoadVectorField();

    EXPECT_FALSE(segment->HasIndex(vec_field_id));
    EXPECT_EQ(segment->get_row_count(), data_n);
    EXPECT_TRUE(segment->HasFieldData(vec_field_id));

    bool supports_final_index = (data_type == DataType::VECTOR_FLOAT ||
                                 data_type == DataType::VECTOR_FLOAT16 ||
                                 data_type == DataType::VECTOR_BFLOAT16 ||
                                 data_type == DataType::VECTOR_SPARSE_U32_F32);

    if (null_percent != 100 && supports_final_index) {
        // load vector index
        auto indexing = BuildFinalVectorIndex();
        auto load_info = MakeLoadIndexInfo(
            std::move(indexing), data_type, vec_field_id.get());
        ASSERT_NO_THROW(segment->LoadIndex(load_info));
        EXPECT_TRUE(segment->HasIndex(vec_field_id));
        EXPECT_EQ(segment->get_row_count(), data_n);

        auto num_queries = std::min(10, (int)valid_count);
        if (num_queries > 0) {
            milvus::proto::plan::PlanNode plan_node;
            auto vector_anns = plan_node.mutable_vector_anns();
            vector_anns->set_vector_type(DataTypeToVectorType(data_type));
            vector_anns->set_placeholder_tag("$0");
            vector_anns->set_field_id(vec_field_id.get());
            auto query_info = vector_anns->mutable_query_info();
            query_info->set_topk(topk);
            query_info->set_round_decimal(3);
            query_info->set_metric_type(metric_type);
            query_info->set_search_params(R"({"nprobe": 16})");
            auto plan_str = plan_node.SerializeAsString();

            auto ph_group_raw = CreatePlaceholderGroupForVectorType(
                data_type, num_queries, data_d, GetQueryData(num_queries));

            auto plan = milvus::query::CreateSearchPlanByExpr(
                schema, plan_str.data(), plan_str.size());
            auto ph_group = ParsePlaceholderGroup(
                plan.get(), ph_group_raw.SerializeAsString());

            auto sr =
                segment->Search(plan.get(), ph_group.get(), MAX_TIMESTAMP);
            ASSERT_EQ(sr->total_nq_, num_queries);
            EXPECT_EQ(sr->unity_topK_, topk);

            for (size_t i = 0; i < sr->seg_offsets_.size(); ++i) {
                int64_t seg_offset = sr->seg_offsets_[i];
                if (seg_offset != -1) {
                    ASSERT_GE(seg_offset, 0);
                    ASSERT_LT(seg_offset, static_cast<int64_t>(data_n));
                    if (nullable) {
                        bool is_valid = (valid_data[seg_offset >> 3] >>
                                         (seg_offset & 0x07)) &
                                        1;
                        EXPECT_TRUE(is_valid)
                            << "Search returned invalid row at seg_offset="
                            << seg_offset;
                    }
                }
            }

            VerifyQueryResults(sr->seg_offsets_);
        }
    }
}

TEST_P(BinlogIndexTest, LoadBingLogWihIDMAP) {
    IndexMetaPtr collection_index_meta =
        GetCollectionIndexMeta(knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    segment = CreateSealedSegment(schema, collection_index_meta);
    LoadOtherFields();
    LoadVectorField();

    EXPECT_FALSE(segment->HasIndex(vec_field_id));
    EXPECT_EQ(segment->get_row_count(), data_n);
    EXPECT_TRUE(segment->HasFieldData(vec_field_id));
}

TEST_P(BinlogIndexTest, LoadBinlogWithoutIndexMeta) {
    IndexMetaPtr collection_index_meta =
        GetCollectionIndexMeta(knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    segment = CreateSealedSegment(schema, collection_index_meta);
    SegcoreSetEnableInterminSegmentIndex(true);

    LoadVectorField();

    EXPECT_FALSE(segment->HasIndex(vec_field_id));
    EXPECT_EQ(segment->get_row_count(), data_n);
    EXPECT_TRUE(segment->HasFieldData(vec_field_id));
}

TEST(test_chunk_segment,
     SealedInterimMRLRetrievesFullVectorsBeforePersistentIndex) {
    constexpr int64_t dim = 8;
    constexpr int64_t mrl_dim = 4;
    constexpr int64_t data_n = 700;

    for (bool with_refine : {false, true}) {
        SCOPED_TRACE(with_refine ? "with_mrl_refine=true"
                                 : "with_mrl_refine=false");
        ScopedSegcoreConfigRestore config_restore;
        InterimIndexConfigForTest options;
        options.chunk_rows = 1024;
        options.nlist = 16;
        options.nprobe = 16;
        options.dense_vector_interim_index_type =
            knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;
        ApplyInterimIndexConfigForTest(options);
        SegcoreConfig::default_config()
            .set_prefer_field_data_when_index_has_raw_data(false);

        auto schema = std::make_shared<Schema>();
        auto vec_field_id = schema->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
        auto pk_field_id = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk_field_id);

        std::map<std::string, std::string> index_params = {
            {knowhere::meta::INDEX_TYPE, knowhere::IndexEnum::INDEX_HNSW},
            {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
            {MRL_DIM_KEY, std::to_string(mrl_dim)},
            {WITH_MRL_REFINE_KEY, with_refine ? "true" : "false"},
        };
        std::map<std::string, std::string> type_params = {
            {knowhere::meta::DIM, std::to_string(dim)},
        };
        FieldIndexMeta field_index_meta(
            vec_field_id, std::move(index_params), std::move(type_params));
        auto collection_index_meta = std::make_shared<CollectionIndexMeta>(
            226985,
            std::map<FieldId, FieldIndexMeta>{
                {vec_field_id, field_index_meta}});

        auto segment = CreateSealedSegment(schema, collection_index_meta);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);

        auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        auto dataset = DataGen(schema, data_n);
        auto other_fields_info = PrepareInsertBinlog(kCollectionID,
                                                     kPartitionID,
                                                     kSegmentID,
                                                     dataset,
                                                     cm,
                                                     "",
                                                     {vec_field_id.get()});
        ASSERT_NO_THROW(segment->LoadFieldData(other_fields_info));

        std::vector<float> vec_values(data_n * dim);
        for (int64_t i = 0; i < data_n; ++i) {
            for (int64_t d = 0; d < dim; ++d) {
                vec_values[i * dim + d] = static_cast<float>(i * dim + d);
            }
        }
        auto vec_field_data = milvus::storage::CreateFieldData(
            DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
        vec_field_data->FillFieldData(vec_values.data(), data_n);
        auto vec_load_info = PrepareSingleFieldInsertBinlog(kCollectionID,
                                                            kPartitionID,
                                                            kSegmentID,
                                                            vec_field_id.get(),
                                                            {vec_field_data},
                                                            cm);
        ASSERT_NO_THROW(segment->LoadFieldData(vec_load_info));

        ASSERT_TRUE(segment->HasIndex(vec_field_id));
        ASSERT_TRUE(segment->HasFieldData(vec_field_id));
        EXPECT_FALSE(sealed->IndexHasRawData(vec_field_id));
        EXPECT_TRUE(segment->HasRawData(vec_field_id.get()));

        std::vector<int64_t> offsets = {0, 17, 321, data_n - 1};
        std::unique_ptr<DataArray> retrieved;
        ASSERT_NO_THROW(retrieved = sealed->bulk_subscript(
                            nullptr,
                            vec_field_id,
                            offsets.data(),
                            static_cast<int64_t>(offsets.size())));
        ASSERT_NE(retrieved, nullptr);
        const auto& returned = retrieved->vectors().float_vector().data();
        ASSERT_EQ(returned.size(), offsets.size() * dim);
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto row = offsets[i];
            for (int64_t d = 0; d < dim; ++d) {
                EXPECT_FLOAT_EQ(returned[i * dim + d],
                                vec_values[row * dim + d]);
            }
        }
    }
}

namespace {

class ReloadableNullableVectorChunkTranslator
    : public cachinglayer::Translator<milvus::Chunk> {
 public:
    struct ChunkPayload {
        int64_t row_count{0};
        std::vector<char> bytes;
    };

    ReloadableNullableVectorChunkTranslator(std::vector<ChunkPayload> payloads,
                                            int64_t dim,
                                            std::string key)
        : payloads_(std::move(payloads)),
          dim_(dim),
          key_(std::move(key)),
          meta_(segcore::storagev1translator::CTMeta(
              cachinglayer::StorageType::MEMORY,
              cachinglayer::CellIdMappingMode::IDENTICAL,
              cachinglayer::CellDataType::VECTOR_FIELD,
              CacheWarmupPolicy::CacheWarmupPolicy_Disable,
              true)) {
        meta_.num_rows_until_chunk_.reserve(payloads_.size() + 1);
        meta_.num_rows_until_chunk_.push_back(0);
        int64_t total_rows = 0;
        for (const auto& payload : payloads_) {
            total_rows += payload.row_count;
            meta_.num_rows_until_chunk_.push_back(total_rows);
        }
        segcore::storagev1translator::virtual_chunk_config(
            total_rows,
            payloads_.size(),
            meta_.num_rows_until_chunk_,
            meta_.virt_chunk_order_,
            meta_.vcid_to_cid_arr_);
    }

    size_t
    num_cells() const override {
        return payloads_.size();
    }

    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t uid) const override {
        return uid;
    }

    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>&) const override {
        return {};
    }

    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>&) const override {
        return 0;
    }

    const std::string&
    key() const override {
        return key_;
    }

    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

    std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
    get_cells(milvus::OpContext*,
              const std::vector<cachinglayer::cid_t>& cids) override {
        std::vector<
            std::pair<cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
            res;
        res.reserve(cids.size());
        for (auto cid : cids) {
            ++load_calls_;
            const auto& payload = payloads_.at(cid);
            res.emplace_back(cid,
                             std::make_unique<FixedWidthChunk>(
                                 payload.row_count,
                                 dim_,
                                 const_cast<char*>(payload.bytes.data()),
                                 payload.bytes.size(),
                                 sizeof(float),
                                 true,
                                 nullptr));
        }
        return res;
    }

    int64_t
    load_calls() const {
        return load_calls_;
    }

 private:
    std::vector<ChunkPayload> payloads_;
    int64_t dim_{0};
    std::string key_;
    segcore::storagev1translator::CTMeta meta_;
    int64_t load_calls_{0};
};

}  // namespace

TEST(SealedInterimIndexTest, NullableMRLRefinementAndChunkPinLifetime) {
    constexpr int64_t kDim = 8;
    constexpr int64_t kMrlDim = 4;
    const std::vector<int64_t> chunk_rows{350, 350, 350};
    constexpr int64_t kTotalRows = 1050;

    // 10 leading nulls in chunk 0 + interleaved nulls every 3rd row across all
    // three chunks. Place three prefix-identical targets across chunk 0 and
    // chunk 2 (with last_valid_logical > valid_count).
    std::vector<std::optional<std::array<float, kDim>>> rows(kTotalRows);
    int64_t valid_count = 0;
    int64_t last_valid_logical = -1;
    for (int64_t i = 10; i < kTotalRows; ++i) {
        if (i == 11 || (i > 12 && i < kTotalRows - 1 && (i % 3 == 0))) {
            continue;
        }
        std::array<float, kDim> v{};
        v.fill(100.0F);
        rows[i] = v;
        ++valid_count;
        last_valid_logical = i;
    }
    ASSERT_GT(valid_count, 624);
    ASSERT_GT(last_valid_logical, valid_count);
    rows[10] = std::array<float, kDim>{0, 0, 0, 0, 10, 0, 0, 0};
    rows[12] = std::array<float, kDim>{0, 0, 0, 0, 1, 0, 0, 0};
    rows[last_valid_logical] = std::array<float, kDim>{0, 0, 0, 0, 2, 0, 0, 0};

    auto make_payloads = [&]() {
        std::vector<ReloadableNullableVectorChunkTranslator::ChunkPayload>
            payloads;
        int64_t cursor = 0;
        for (int64_t count : chunk_rows) {
            const size_t bitmap_bytes = static_cast<size_t>((count + 7) / 8);
            std::vector<float> compact_vecs;
            std::vector<uint8_t> bitmap(bitmap_bytes, 0);
            for (int64_t i = 0; i < count; ++i) {
                if (rows[cursor + i].has_value()) {
                    bitmap[static_cast<size_t>(i) >> 3] |=
                        static_cast<uint8_t>(1U << (i & 7));
                    compact_vecs.insert(compact_vecs.end(),
                                        rows[cursor + i]->begin(),
                                        rows[cursor + i]->end());
                }
            }
            std::vector<char> bytes(bitmap_bytes +
                                    compact_vecs.size() * sizeof(float));
            std::memcpy(bytes.data(), bitmap.data(), bitmap_bytes);
            if (!compact_vecs.empty()) {
                std::memcpy(bytes.data() + bitmap_bytes,
                            compact_vecs.data(),
                            compact_vecs.size() * sizeof(float));
            }
            payloads.push_back({count, std::move(bytes)});
            cursor += count;
        }
        return payloads;
    };

    const auto version = knowhere::Version::GetCurrentVersion().VersionNumber();
    const std::array<int64_t, 3> chunk_probe_offsets{0, 350, 700};

    auto run_case = [&](const std::string& interim_type,
                        bool with_refine,
                        const std::string& key_suffix) {
        SCOPED_TRACE(interim_type + "/" +
                     (with_refine ? "refine_on" : "refine_off"));
        knowhere::Json build{
            {knowhere::meta::DIM, kDim},
            {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
            {knowhere::meta::NUM_BUILD_THREAD, 1},
            {knowhere::indexparam::NLIST, 16},
            {knowhere::indexparam::SUB_DIM, 2},
            {knowhere::indexparam::REFINE_TYPE,
             knowhere::RefineType::DATA_VIEW},
            {MRL_DIM_KEY, kMrlDim},
            {WITH_MRL_REFINE_KEY, with_refine},
        };
        if (interim_type == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR) {
            std::string error;
            knowhere::Json check_cfg = build;
            check_cfg[knowhere::meta::DIM] = kMrlDim;
            const auto status = knowhere::IndexStaticFaced<float>::ConfigCheck(
                interim_type, version, check_cfg, error);
            if (status == knowhere::Status::invalid_instruction_set) {
                GTEST_SKIP() << "SCANN_DVR requires PQ fast scan";
            }
        }

        auto translator_ptr =
            std::make_unique<ReloadableNullableVectorChunkTranslator>(
                make_payloads(), kDim, "interim-mrl-nullable-" + key_suffix);
        auto* raw_translator = translator_ptr.get();
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::move(translator_ptr));
        auto schema = std::make_shared<Schema>();
        auto field = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2, true);
        auto column =
            std::make_shared<ChunkedColumn>(std::move(slot), (*schema)[field]);
        column->BuildValidRowIds(nullptr);

        auto cells = [&] {
            InterimSealedIndexTranslator translator(column,
                                                    1,
                                                    field.get(),
                                                    interim_type,
                                                    knowhere::metric::L2,
                                                    version,
                                                    build,
                                                    kDim,
                                                    false,
                                                    DataType::VECTOR_FLOAT,
                                                    624);
            return translator.get_cells(nullptr, {0});
        }();
        ASSERT_EQ(cells.size(), 1u);
        ASSERT_NE(cells.front().second, nullptr);
        auto& index = cells.front().second->native_index;
        ASSERT_EQ(index.Count(), valid_count);

        if (interim_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC) {
            // Build-time GetAllChunks() pins must already be released for
            // IVF_FLAT_CC regardless of with_mrl_refine.
            column->ManualEvictCache();
            for (int64_t probe : chunk_probe_offsets) {
                EXPECT_FALSE(column->CellsLoaded(&probe, 1))
                    << "chunk containing row " << probe
                    << " remained pinned after build";
            }
        }

        const auto loads_before_search = raw_translator->load_calls();
        std::array<float, kDim> origin{};
        auto query = knowhere::GenDataSet(1, kDim, origin.data());
        const knowhere::Json search{
            {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
            {knowhere::meta::TOPK, 3},
            {knowhere::indexparam::NPROBE, 16},
            {knowhere::indexparam::MRL_REFINE_RATIO, 2.0F},
            {knowhere::indexparam::REFINE_RATIO, 2.0F},
            {knowhere::indexparam::REFINE_WITH_QUANT, false},
        };
        auto hits = index.Search(query, search, knowhere::BitsetView{});
        ASSERT_TRUE(hits.has_value()) << hits.what();
        ASSERT_EQ(hits.value()->GetRows(), 1);
        ASSERT_EQ(hits.value()->GetDim(), 3);
        const auto* ids = hits.value()->GetIds();
        const auto* dists = hits.value()->GetDistance();

        if (!with_refine) {
            if (interim_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC) {
                EXPECT_EQ(raw_translator->load_calls(), loads_before_search);
            }
            for (int i = 0; i < 3; ++i) {
                EXPECT_NEAR(dists[i], 0.0F, 1e-4F);
                EXPECT_TRUE(ids[i] == 10 || ids[i] == 12 ||
                            ids[i] == last_valid_logical);
            }
        } else {
            EXPECT_EQ(ids[0], 12);
            EXPECT_NEAR(dists[0], 1.0F, 1e-4F);
            EXPECT_EQ(ids[1], last_valid_logical);
            EXPECT_NEAR(dists[1], 4.0F, 1e-4F);
            EXPECT_EQ(ids[2], 10);
            EXPECT_NEAR(dists[2], 100.0F, 1e-4F);

            if (interim_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC) {
                // Only touched candidate chunks were loaded during search, and
                // their pins must be released once Search returns.
                EXPECT_GT(raw_translator->load_calls(), loads_before_search);
                column->ManualEvictCache();
                for (int64_t probe : chunk_probe_offsets) {
                    EXPECT_FALSE(column->CellsLoaded(&probe, 1))
                        << "chunk containing row " << probe
                        << " remained pinned after search";
                }
            }
        }
    };

    run_case(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC, false, "ivf-off");
    run_case(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC, true, "ivf-on");
    run_case(knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR, true, "scann-on");
}
