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

#include <arrow/array/concatenate.h>
#include <arrow/memory_pool.h>
#include <nlohmann/json.hpp>
#include "milvus-storage/filesystem/fs.h"
#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/compute/api.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <folly/ScopeGuard.h>
#include <folly/system/ThreadName.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "cachinglayer/TieredStorageConfig.h"
#include "common/ChunkWriter.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VirtualPK.h"
#include "futures/Executor.h"
#include "gtest/gtest.h"
#include "knowhere/comp/index_param.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "milvus-storage/filesystem/gcp/gcp_broker_credential_provider.h"
#include "milvus-storage/filesystem/gcp/gcp_credential_provider.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "monitor/Monitor.h"
#include "query/PlanImpl.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/search_result_export_c.h"
#include "storage/ThreadPools.h"
#include "storage/Util.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/DataGen.h"
#include "test_utils/output_field_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using milvus::test::AssertCompletesInChild;

namespace {

constexpr int64_t kTestRows = 5;
constexpr int64_t kVecDim = 4;
constexpr int64_t kBinaryVecDim = 16;

auto
TrackTakeStorageUsage() {
    auto& config = cachinglayer::TieredStorageConfig::GetInstance();
    auto previous = config.storage_usage_tracking_enabled();
    config.SetStorageUsageTrackingEnabled(true);
    return folly::makeGuard([&config, previous] {
        config.SetStorageUsageTrackingEnabled(previous);
    });
}

class ScopedRejectRemoteVectorOutput {
 public:
    explicit ScopedRejectRemoteVectorOutput(bool enabled)
        : old_value_(SegcoreConfig::default_config()
                         .get_reject_remote_vector_output()) {
        SegcoreConfig::default_config().set_reject_remote_vector_output(
            enabled);
    }

    ~ScopedRejectRemoteVectorOutput() {
        SegcoreConfig::default_config().set_reject_remote_vector_output(
            old_value_);
    }

 private:
    bool old_value_;
};

class ScopedExternalIopsConfig {
 public:
    ScopedExternalIopsConfig(uint32_t initial_rate, uint32_t max_rate)
        : old_config_(milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                          .GetExternalIopsConfig()) {
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetExternalIopsConfig(initial_rate, max_rate);
    }

    ~ScopedExternalIopsConfig() {
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetExternalIopsConfig(old_config_.initial_rate,
                                   old_config_.max_rate);
    }

 private:
    milvus::storage::ExternalIopsConfig old_config_;
};

std::string
BuildDenseVectorBytes(int row, int byte_width, int seed) {
    std::string bytes(byte_width, '\0');
    for (int i = 0; i < byte_width; ++i) {
        bytes[i] = static_cast<char>((seed + row * byte_width + i) & 0xff);
    }
    return bytes;
}

std::string
BuildDenseVectorBytesForRows(const std::vector<int>& rows,
                             int byte_width,
                             int seed) {
    std::string bytes;
    bytes.reserve(rows.size() * byte_width);
    for (auto row : rows) {
        bytes += BuildDenseVectorBytes(row, byte_width, seed);
    }
    return bytes;
}

knowhere::sparse::SparseRow<SparseValueType>
BuildSparseRow(int row) {
    knowhere::sparse::SparseRow<SparseValueType> sparse_row(2);
    sparse_row.set_at(0, row, 1.0f + row);
    sparse_row.set_at(1, row + 10, 2.0f + row);
    return sparse_row;
}

std::string
BuildSparseRowBytes(int row) {
    auto sparse_row = BuildSparseRow(row);
    return std::string(reinterpret_cast<const char*>(sparse_row.data()),
                       sparse_row.data_byte_size());
}

void
AppendFixedSizeBinaryRow(arrow::FixedSizeBinaryBuilder& builder,
                         int row,
                         int byte_width,
                         int seed) {
    auto bytes = BuildDenseVectorBytes(row, byte_width, seed);
    EXPECT_TRUE(
        builder.Append(reinterpret_cast<const uint8_t*>(bytes.data())).ok());
}

void
AppendSparseRow(arrow::BinaryBuilder& builder, int row) {
    auto bytes = BuildSparseRowBytes(row);
    EXPECT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(bytes.data()),
                            static_cast<int32_t>(bytes.size()))
                    .ok());
}

ChunkedSegmentSealedImpl*
CreateExternalSegment(SegmentSealedUPtr& holder,
                      const SchemaPtr& schema,
                      int64_t segment_id);

// Mock Reader that returns a pre-built Arrow Table from take().
class MockTakeReader : public milvus_storage::api::Reader {
 public:
    std::shared_ptr<arrow::Table> table_;
    std::function<void()> before_take;

    explicit MockTakeReader(std::shared_ptr<arrow::Table> table)
        : table_(std::move(table)) {
    }

    std::shared_ptr<milvus_storage::api::ColumnGroups>
    get_column_groups() const override {
        return nullptr;
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>
    get_record_batch_reader(const std::string&,
                            folly::Executor::KeepAlive<>,
                            size_t) const override {
        return arrow::Status::NotImplemented("mock");
    }

    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
    get_chunk_reader(int64_t, const std::shared_ptr<std::vector<std::string>>&)
        const override {
        return arrow::Status::NotImplemented("mock");
    }

    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>& row_indices,
         size_t,
         const std::shared_ptr<std::vector<std::string>>& needed_columns)
        override {
        take_calls_.fetch_add(1, std::memory_order_relaxed);
        if (before_take) {
            before_take();
        }
        if (!table_) {
            return arrow::Status::Invalid("no table");
        }
        // Select columns matching needed_columns
        if (needed_columns && !needed_columns->empty()) {
            std::vector<std::shared_ptr<arrow::Field>> fields;
            std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
            for (const auto& name : *needed_columns) {
                auto col = table_->GetColumnByName(name);
                if (col) {
                    fields.push_back(table_->schema()->GetFieldByName(name));
                    columns.push_back(col);
                }
            }
            auto schema = arrow::schema(fields);
            auto filtered = arrow::Table::Make(schema, columns);
            // Select rows by indices
            return SelectRows(filtered, row_indices);
        }
        return SelectRows(table_, row_indices);
    }

    int64_t
    take_calls() const {
        return take_calls_.load(std::memory_order_relaxed);
    }

    void
    set_keyretriever(
        const std::function<std::string(const std::string&)>&) override {
    }

 private:
    std::atomic<int64_t> take_calls_{0};

    // Select rows from table at given indices using arrow::compute::Take.
    static arrow::Result<std::shared_ptr<arrow::Table>>
    SelectRows(const std::shared_ptr<arrow::Table>& table,
               const std::vector<int64_t>& indices) {
        if (indices.empty()) {
            return table->Slice(0, 0);
        }
        arrow::Int64Builder idx_builder;
        ARROW_RETURN_NOT_OK(idx_builder.AppendValues(indices));
        std::shared_ptr<arrow::Array> idx_arr;
        ARROW_RETURN_NOT_OK(idx_builder.Finish(&idx_arr));
        ARROW_ASSIGN_OR_RAISE(auto result,
                              arrow::compute::Take(table, idx_arr));
        return result.table();
    }
};

struct FunctionOutputExternalInfo {
    SchemaPtr schema;
    FieldId output_id;
    std::shared_ptr<arrow::Table> table;
};

FunctionOutputExternalInfo
BuildFunctionOutputExternalInfo() {
    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    auto pk_id = FieldId(100);
    auto output_id = FieldId(201);
    schema->AddField(FieldMeta(FieldName("pk"),
                               pk_id,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "pk_col"));
    schema->AddField(FieldMeta(
        FieldName("score"), output_id, DataType::INT64, false, std::nullopt));
    schema->set_primary_field_id(pk_id);
    schema->add_function_output_field_id(output_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    arrow::Int64Builder score_builder;
    EXPECT_TRUE(score_builder.AppendValues({10, 20, 30, 40, 50}).ok());
    auto score_array = score_builder.Finish().ValueOrDie();
    auto table = arrow::Table::Make(
        arrow::schema({arrow::field("201", arrow::int64())}), {score_array});

    return {schema, output_id, table};
}

// Build a test Arrow Table with kTestRows rows and all supported types.
std::shared_ptr<arrow::Table>
BuildTestArrowTable() {
    // BOOL
    arrow::BooleanBuilder bool_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(bool_b.Append(i % 2 == 0).ok());
    auto bool_arr = bool_b.Finish().ValueOrDie();

    // INT8
    arrow::Int8Builder int8_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int8_b.Append(static_cast<int8_t>(i * 10)).ok());
    auto int8_arr = int8_b.Finish().ValueOrDie();

    // INT16
    arrow::Int16Builder int16_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int16_b.Append(static_cast<int16_t>(i * 100)).ok());
    auto int16_arr = int16_b.Finish().ValueOrDie();

    // INT32
    arrow::Int32Builder int32_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int32_b.Append(i * 1000).ok());
    auto int32_arr = int32_b.Finish().ValueOrDie();

    // INT64
    arrow::Int64Builder int64_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int64_b.Append(i * 10000).ok());
    auto int64_arr = int64_b.Finish().ValueOrDie();

    // FLOAT
    arrow::FloatBuilder float_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(float_b.Append(i * 1.1f).ok());
    auto float_arr = float_b.Finish().ValueOrDie();

    // DOUBLE
    arrow::DoubleBuilder double_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(double_b.Append(i * 2.2).ok());
    auto double_arr = double_b.Finish().ValueOrDie();

    // VARCHAR
    arrow::StringBuilder str_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(str_b.Append("row_" + std::to_string(i)).ok());
    auto str_arr = str_b.Finish().ValueOrDie();

    // VECTOR_FLOAT (dim=4, 16 bytes per vector)
    auto fsb_type = arrow::fixed_size_binary(kVecDim * sizeof(float));
    arrow::FixedSizeBinaryBuilder vec_b(fsb_type);
    for (int i = 0; i < kTestRows; i++) {
        float v[kVecDim];
        for (int d = 0; d < kVecDim; d++)
            v[d] = static_cast<float>(i * kVecDim + d);
        EXPECT_TRUE(vec_b.Append(reinterpret_cast<const uint8_t*>(v)).ok());
    }
    auto vec_arr = vec_b.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("bool_col", arrow::boolean()),
        arrow::field("int8_col", arrow::int8()),
        arrow::field("int16_col", arrow::int16()),
        arrow::field("int32_col", arrow::int32()),
        arrow::field("int64_col", arrow::int64()),
        arrow::field("float_col", arrow::float32()),
        arrow::field("double_col", arrow::float64()),
        arrow::field("varchar_col", arrow::utf8()),
        arrow::field("vec_col", fsb_type),
    });

    return arrow::Table::Make(schema,
                              {bool_arr,
                               int8_arr,
                               int16_arr,
                               int32_arr,
                               int64_arr,
                               float_arr,
                               double_arr,
                               str_arr,
                               vec_arr});
}

std::shared_ptr<arrow::Table>
BuildNullableVectorArrowTable() {
    auto fsb_type = arrow::fixed_size_binary(kVecDim * sizeof(float));
    arrow::FixedSizeBinaryBuilder vec_b(fsb_type);
    for (int i = 0; i < 3; i++) {
        if (i == 1) {
            EXPECT_TRUE(vec_b.AppendNull().ok());
            continue;
        }
        float v[kVecDim];
        for (int d = 0; d < kVecDim; d++) {
            v[d] = static_cast<float>(i * kVecDim + d);
        }
        EXPECT_TRUE(vec_b.Append(reinterpret_cast<const uint8_t*>(v)).ok());
    }
    auto vec_arr = vec_b.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("vec_col", fsb_type),
    });
    return arrow::Table::Make(schema, {vec_arr});
}

struct ExternalNullableVectorSchema {
    SchemaPtr schema;
    FieldId pk_id;
    FieldId vec_id;
    DataType data_type;
    int64_t dim;
};

ExternalNullableVectorSchema
BuildExternalNullableVectorSchema(DataType data_type, int64_t dim) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    ExternalNullableVectorSchema info;
    info.pk_id = FieldId(100);
    info.vec_id = FieldId(101);
    info.data_type = data_type;
    info.dim = dim;

    schema->AddField(FieldMeta(FieldName("pk"),
                               info.pk_id,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "pk"));
    schema->AddField(FieldMeta(FieldName("vec_col"),
                               info.vec_id,
                               data_type,
                               dim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "vec_col"));
    schema->set_primary_field_id(info.pk_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");
    info.schema = schema;
    return info;
}

int64_t
DenseVectorByteWidth(DataType data_type, int64_t dim) {
    switch (data_type) {
        case DataType::VECTOR_BINARY:
            return (dim + 7) / 8;
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
            return dim * 2;
        case DataType::VECTOR_INT8:
            return dim;
        default:
            return dim * sizeof(float);
    }
}

std::string
MakeBytes(int64_t byte_width, uint8_t start) {
    std::string bytes;
    bytes.resize(byte_width);
    for (int64_t i = 0; i < byte_width; ++i) {
        bytes[i] = static_cast<char>(start + i);
    }
    return bytes;
}

std::shared_ptr<arrow::Table>
BuildNullableDenseVectorArrowTable(DataType data_type, int64_t dim) {
    auto byte_width = DenseVectorByteWidth(data_type, dim);
    auto fsb_type = arrow::fixed_size_binary(byte_width);
    arrow::FixedSizeBinaryBuilder builder(fsb_type);
    auto row0 = MakeBytes(byte_width, 1);
    auto row2 = MakeBytes(byte_width, 101);
    EXPECT_TRUE(
        builder.Append(reinterpret_cast<const uint8_t*>(row0.data())).ok());
    EXPECT_TRUE(builder.AppendNull().ok());
    EXPECT_TRUE(
        builder.Append(reinterpret_cast<const uint8_t*>(row2.data())).ok());
    auto vec_arr = builder.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("vec_col", fsb_type),
    });
    return arrow::Table::Make(schema, {vec_arr});
}

std::string
MakeSparseContent(uint32_t id, SparseValueType value) {
    knowhere::sparse::SparseRow<SparseValueType> row(1);
    row.set_at(0, id, value);
    return std::string(reinterpret_cast<const char*>(row.data()),
                       row.data_byte_size());
}

std::shared_ptr<arrow::Table>
BuildNullableSparseVectorArrowTable(std::string* row0, std::string* row2) {
    *row0 = MakeSparseContent(3, 1.5F);
    *row2 = MakeSparseContent(7, 2.5F);

    arrow::BinaryBuilder builder;
    EXPECT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(row0->data()),
                            row0->size())
                    .ok());
    EXPECT_TRUE(builder.AppendNull().ok());
    EXPECT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(row2->data()),
                            row2->size())
                    .ok());
    auto vec_arr = builder.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("vec_col", arrow::binary()),
    });
    return arrow::Table::Make(schema, {vec_arr});
}

void
AssertNullableDenseVectorTake(DataType data_type, int64_t dim) {
    auto info = BuildExternalNullableVectorSchema(data_type, dim);
    auto table = BuildNullableDenseVectorArrowTable(data_type, dim);
    auto byte_width = DenseVectorByteWidth(data_type, dim);
    auto row0 = MakeBytes(byte_width, 1);
    auto row2 = MakeBytes(byte_width, 101);
    auto expected = row0 + row2;

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema, 1);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.vec_id};
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);

    const auto& retrieved = results->fields_data(0);
    const auto& retrieved_valid_data = GetFieldDataRowValidData(retrieved);
    ASSERT_EQ(retrieved_valid_data.size(), 3);
    EXPECT_TRUE(retrieved_valid_data[0]);
    EXPECT_FALSE(retrieved_valid_data[1]);
    EXPECT_TRUE(retrieved_valid_data[2]);
    ASSERT_EQ(retrieved.vectors().dim(), dim);

    std::string actual;
    switch (data_type) {
        case DataType::VECTOR_BINARY:
            actual = retrieved.vectors().binary_vector();
            break;
        case DataType::VECTOR_FLOAT16:
            actual = retrieved.vectors().float16_vector();
            break;
        case DataType::VECTOR_BFLOAT16:
            actual = retrieved.vectors().bfloat16_vector();
            break;
        case DataType::VECTOR_INT8:
            actual = retrieved.vectors().int8_vector();
            break;
        default:
            FAIL() << "unsupported dense vector type";
    }
    ASSERT_EQ(actual.size(), expected.size());
    EXPECT_EQ(actual, expected);

    auto search_plan = std::make_unique<query::Plan>(info.schema);
    search_plan->target_entries_ = {info.vec_id};
    SearchResult search_results;
    ok = segment->TestTryTakeForSearch(
        search_plan.get(), offsets.data(), offsets.size(), search_results);
    ASSERT_TRUE(ok);
    auto& searched = search_results.output_fields_data_.at(info.vec_id);
    const auto& searched_valid_data = GetFieldDataRowValidData(*searched);
    ASSERT_EQ(searched_valid_data.size(), 3);
    EXPECT_TRUE(searched_valid_data[0]);
    EXPECT_FALSE(searched_valid_data[1]);
    EXPECT_TRUE(searched_valid_data[2]);
    ASSERT_EQ(searched->vectors().dim(), dim);
}

void
AssertNullableSparseVectorTake() {
    auto info =
        BuildExternalNullableVectorSchema(DataType::VECTOR_SPARSE_U32_F32, 0);
    std::string row0;
    std::string row2;
    auto table = BuildNullableSparseVectorArrowTable(&row0, &row2);

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema, 1);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.vec_id};
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);

    const auto& retrieved = results->fields_data(0);
    const auto& retrieved_valid_data = GetFieldDataRowValidData(retrieved);
    ASSERT_EQ(retrieved_valid_data.size(), 3);
    EXPECT_TRUE(retrieved_valid_data[0]);
    EXPECT_FALSE(retrieved_valid_data[1]);
    EXPECT_TRUE(retrieved_valid_data[2]);
    const auto& sparse = retrieved.vectors().sparse_float_vector();
    ASSERT_EQ(sparse.contents_size(), 2);
    EXPECT_EQ(sparse.contents(0), row0);
    EXPECT_EQ(sparse.contents(1), row2);
    EXPECT_EQ(sparse.dim(), 8);

    auto search_plan = std::make_unique<query::Plan>(info.schema);
    search_plan->target_entries_ = {info.vec_id};
    SearchResult search_results;
    ok = segment->TestTryTakeForSearch(
        search_plan.get(), offsets.data(), offsets.size(), search_results);
    ASSERT_TRUE(ok);
    auto& searched = search_results.output_fields_data_.at(info.vec_id);
    const auto& searched_valid_data = GetFieldDataRowValidData(*searched);
    ASSERT_EQ(searched_valid_data.size(), 3);
    EXPECT_TRUE(searched_valid_data[0]);
    EXPECT_FALSE(searched_valid_data[1]);
    EXPECT_TRUE(searched_valid_data[2]);
    const auto& search_sparse = searched->vectors().sparse_float_vector();
    ASSERT_EQ(search_sparse.contents_size(), 2);
    EXPECT_EQ(search_sparse.contents(0), row0);
    EXPECT_EQ(search_sparse.contents(1), row2);
    EXPECT_EQ(search_sparse.dim(), 8);
}

struct AdditionalVectorSchemaInfo {
    SchemaPtr schema;
    FieldId binary_vec_id;
    FieldId float16_vec_id;
    FieldId bfloat16_vec_id;
    FieldId int8_vec_id;
    FieldId sparse_vec_id;
};

AdditionalVectorSchemaInfo
BuildAdditionalVectorSchema() {
    auto schema = std::make_shared<Schema>();

    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    AdditionalVectorSchemaInfo info;
    auto pk_id = FieldId(200);
    info.binary_vec_id = FieldId(201);
    info.float16_vec_id = FieldId(202);
    info.bfloat16_vec_id = FieldId(203);
    info.int8_vec_id = FieldId(204);
    info.sparse_vec_id = FieldId(205);

    schema->AddField(FieldMeta(
        FieldName("pk"), pk_id, DataType::INT64, false, std::nullopt, "pk"));
    schema->AddField(FieldMeta(FieldName("binary_vec_col"),
                               info.binary_vec_id,
                               DataType::VECTOR_BINARY,
                               kBinaryVecDim,
                               knowhere::metric::JACCARD,
                               true,
                               std::nullopt,
                               "binary_vec_col"));
    schema->AddField(FieldMeta(FieldName("float16_vec_col"),
                               info.float16_vec_id,
                               DataType::VECTOR_FLOAT16,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "float16_vec_col"));
    schema->AddField(FieldMeta(FieldName("bfloat16_vec_col"),
                               info.bfloat16_vec_id,
                               DataType::VECTOR_BFLOAT16,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "bfloat16_vec_col"));
    schema->AddField(FieldMeta(FieldName("int8_vec_col"),
                               info.int8_vec_id,
                               DataType::VECTOR_INT8,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "int8_vec_col"));
    schema->AddField(FieldMeta(FieldName("sparse_vec_col"),
                               info.sparse_vec_id,
                               DataType::VECTOR_SPARSE_U32_F32,
                               0,
                               knowhere::metric::IP,
                               true,
                               std::nullopt,
                               "sparse_vec_col"));

    schema->set_primary_field_id(pk_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    info.schema = schema;
    return info;
}

std::shared_ptr<arrow::Table>
BuildAdditionalVectorArrowTable() {
    arrow::Int64Builder pk_builder;
    for (int i = 0; i < kTestRows; i++) {
        EXPECT_TRUE(pk_builder.Append(i).ok());
    }
    auto pk_arr = pk_builder.Finish().ValueOrDie();

    auto binary_type = arrow::fixed_size_binary(kBinaryVecDim / 8);
    arrow::FixedSizeBinaryBuilder binary_builder(binary_type);
    auto float16_type = arrow::fixed_size_binary(kVecDim * 2);
    arrow::FixedSizeBinaryBuilder float16_builder(float16_type);
    auto bfloat16_type = arrow::fixed_size_binary(kVecDim * 2);
    arrow::FixedSizeBinaryBuilder bfloat16_builder(bfloat16_type);
    auto int8_type = arrow::fixed_size_binary(kVecDim);
    arrow::FixedSizeBinaryBuilder int8_builder(int8_type);
    arrow::BinaryBuilder sparse_builder;

    for (int i = 0; i < kTestRows; i++) {
        AppendFixedSizeBinaryRow(binary_builder, i, kBinaryVecDim / 8, 11);
        AppendFixedSizeBinaryRow(float16_builder, i, kVecDim * 2, 31);
        AppendFixedSizeBinaryRow(bfloat16_builder, i, kVecDim * 2, 51);
        AppendFixedSizeBinaryRow(int8_builder, i, kVecDim, 71);
        AppendSparseRow(sparse_builder, i);
    }

    auto binary_arr = binary_builder.Finish().ValueOrDie();
    auto float16_arr = float16_builder.Finish().ValueOrDie();
    auto bfloat16_arr = bfloat16_builder.Finish().ValueOrDie();
    auto int8_arr = int8_builder.Finish().ValueOrDie();
    auto sparse_arr = sparse_builder.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("pk", arrow::int64()),
        arrow::field("binary_vec_col", binary_type),
        arrow::field("float16_vec_col", float16_type),
        arrow::field("bfloat16_vec_col", bfloat16_type),
        arrow::field("int8_vec_col", int8_type),
        arrow::field("sparse_vec_col", arrow::binary()),
    });

    return arrow::Table::Make(
        schema,
        {pk_arr, binary_arr, float16_arr, bfloat16_arr, int8_arr, sparse_arr});
}

std::shared_ptr<arrow::Table>
BuildNullableBinaryVectorArrowTable() {
    auto binary_type = arrow::fixed_size_binary(kBinaryVecDim / 8);
    arrow::FixedSizeBinaryBuilder binary_builder(binary_type);
    AppendFixedSizeBinaryRow(binary_builder, 0, kBinaryVecDim / 8, 11);
    EXPECT_TRUE(binary_builder.AppendNull().ok());
    AppendFixedSizeBinaryRow(binary_builder, 2, kBinaryVecDim / 8, 11);
    auto binary_arr = binary_builder.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("binary_vec_col", binary_type),
    });
    return arrow::Table::Make(schema, {binary_arr});
}

// Build an external schema with all supported types.
// Returns {schema, field_ids} where field_ids are in order:
// bool, int8, int16, int32, int64, float, double, varchar, vec
struct ExternalSchemaInfo {
    SchemaPtr schema;
    FieldId bool_id, int8_id, int16_id, int32_id, int64_id;
    FieldId float_id, double_id, varchar_id, vec_id;
};

ExternalSchemaInfo
BuildExternalSchema() {
    auto schema = std::make_shared<Schema>();

    // System fields (required by segment)
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    // User fields with external_field_mapping
    ExternalSchemaInfo info;
    info.bool_id = FieldId(100);
    info.int8_id = FieldId(101);
    info.int16_id = FieldId(102);
    info.int32_id = FieldId(103);
    info.int64_id = FieldId(104);
    info.float_id = FieldId(105);
    info.double_id = FieldId(106);
    info.varchar_id = FieldId(107);
    info.vec_id = FieldId(108);

    // Scalar fields: FieldMeta(name, id, type, nullable, default_value, external_field)
    // External scalar fields are nullable=true (forced by ValidateExternalCollectionSchema)
    schema->AddField(FieldMeta(FieldName("bool_col"),
                               info.bool_id,
                               DataType::BOOL,
                               true,
                               std::nullopt,
                               "bool_col"));
    schema->AddField(FieldMeta(FieldName("int8_col"),
                               info.int8_id,
                               DataType::INT8,
                               true,
                               std::nullopt,
                               "int8_col"));
    schema->AddField(FieldMeta(FieldName("int16_col"),
                               info.int16_id,
                               DataType::INT16,
                               true,
                               std::nullopt,
                               "int16_col"));
    schema->AddField(FieldMeta(FieldName("int32_col"),
                               info.int32_id,
                               DataType::INT32,
                               true,
                               std::nullopt,
                               "int32_col"));
    // int64_col is PK in this test schema — PK must not be nullable
    schema->AddField(FieldMeta(FieldName("int64_col"),
                               info.int64_id,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "int64_col"));
    schema->AddField(FieldMeta(FieldName("float_col"),
                               info.float_id,
                               DataType::FLOAT,
                               true,
                               std::nullopt,
                               "float_col"));
    schema->AddField(FieldMeta(FieldName("double_col"),
                               info.double_id,
                               DataType::DOUBLE,
                               true,
                               std::nullopt,
                               "double_col"));
    // String field: FieldMeta(name, id, type, max_length, nullable, default_value, external_field)
    schema->AddField(FieldMeta(FieldName("varchar_col"),
                               info.varchar_id,
                               DataType::VARCHAR,
                               65535,
                               true,
                               std::nullopt,
                               "varchar_col"));
    // Vector field: FieldMeta(name, id, type, dim, metric_type, nullable, default_value, external_field)
    schema->AddField(FieldMeta(FieldName("vec_col"),
                               info.vec_id,
                               DataType::VECTOR_FLOAT,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "vec_col"));

    schema->set_primary_field_id(info.int64_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");

    info.schema = schema;
    return info;
}

ExternalSchemaInfo
BuildInternalSchemaForTake() {
    auto info = BuildExternalSchema();
    auto schema = std::make_shared<Schema>();

    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    schema->AddField(FieldMeta(FieldName("bool_col"),
                               info.bool_id,
                               DataType::BOOL,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("int8_col"),
                               info.int8_id,
                               DataType::INT8,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("int16_col"),
                               info.int16_id,
                               DataType::INT16,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("int32_col"),
                               info.int32_id,
                               DataType::INT32,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("int64_col"),
                               info.int64_id,
                               DataType::INT64,
                               false,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("float_col"),
                               info.float_id,
                               DataType::FLOAT,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("double_col"),
                               info.double_id,
                               DataType::DOUBLE,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("varchar_col"),
                               info.varchar_id,
                               DataType::VARCHAR,
                               65535,
                               true,
                               std::nullopt));
    schema->AddField(FieldMeta(FieldName("vec_col"),
                               info.vec_id,
                               DataType::VECTOR_FLOAT,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt));

    schema->set_primary_field_id(info.int64_id);
    info.schema = schema;
    return info;
}

std::shared_ptr<arrow::Table>
BuildInternalTakeArrowTable(const ExternalSchemaInfo& info) {
    auto external_table = BuildTestArrowTable();
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
    fields.reserve(external_table->num_columns());
    columns.reserve(external_table->num_columns());

    auto add_column = [&](FieldId field_id, const std::string& external_name) {
        auto col = external_table->GetColumnByName(external_name);
        ASSERT_NE(col, nullptr);
        auto field = external_table->schema()->GetFieldByName(external_name);
        ASSERT_NE(field, nullptr);
        fields.push_back(field->WithName(std::to_string(field_id.get())));
        columns.push_back(col);
    };

    add_column(info.bool_id, "bool_col");
    add_column(info.int8_id, "int8_col");
    add_column(info.int16_id, "int16_col");
    add_column(info.int32_id, "int32_col");
    add_column(info.int64_id, "int64_col");
    add_column(info.float_id, "float_col");
    add_column(info.double_id, "double_col");
    add_column(info.varchar_id, "varchar_col");
    add_column(info.vec_id, "vec_col");

    return arrow::Table::Make(arrow::schema(fields), columns);
}

struct InternalSchemaWithTextAndDynamicFields {
    ExternalSchemaInfo base;
    FieldId text_id;
    FieldId dynamic_id;
};

InternalSchemaWithTextAndDynamicFields
BuildInternalSchemaWithTextAndDynamicFields() {
    InternalSchemaWithTextAndDynamicFields info;
    info.base = BuildInternalSchemaForTake();
    info.text_id = FieldId(109);
    info.dynamic_id = FieldId(110);

    info.base.schema->AddField(FieldMeta(FieldName("text_col"),
                                         info.text_id,
                                         DataType::TEXT,
                                         65535,
                                         true,
                                         std::nullopt));
    info.base.schema->AddField(FieldMeta(FieldName("$meta"),
                                         info.dynamic_id,
                                         DataType::JSON,
                                         true,
                                         std::nullopt));
    info.base.schema->set_dynamic_field_id(info.dynamic_id);
    return info;
}

std::shared_ptr<arrow::Table>
BuildInternalTakeArrowTableWithTextAndDynamicFields(
    const InternalSchemaWithTextAndDynamicFields& info,
    bool null_dynamic_row = false) {
    arrow::Int64Builder int64_b;
    arrow::BinaryBuilder text_b;
    arrow::BinaryBuilder dynamic_b;
    for (int i = 0; i < kTestRows; i++) {
        EXPECT_TRUE(int64_b.Append(i * 10000).ok());
        auto text = "text_" + std::to_string(i);
        auto encoded_text = milvus_storage::lob_column::EncodeInlineText(text);
        EXPECT_TRUE(text_b
                        .Append(encoded_text.data(),
                                static_cast<int32_t>(encoded_text.size()))
                        .ok());
        if (null_dynamic_row && i == 1) {
            EXPECT_TRUE(dynamic_b.AppendNull().ok());
            continue;
        }
        auto dynamic = R"({"foo":)" + std::to_string(i) + R"(,"bar":true})";
        EXPECT_TRUE(
            dynamic_b
                .Append(reinterpret_cast<const uint8_t*>(dynamic.data()),
                        static_cast<int32_t>(dynamic.size()))
                .ok());
    }

    auto int64_arr = int64_b.Finish().ValueOrDie();
    auto text_arr = text_b.Finish().ValueOrDie();
    auto dynamic_arr = dynamic_b.Finish().ValueOrDie();
    auto schema = arrow::schema({
        arrow::field(std::to_string(info.base.int64_id.get()), arrow::int64()),
        arrow::field(std::to_string(info.text_id.get()), arrow::binary()),
        arrow::field(std::to_string(info.dynamic_id.get()), arrow::binary()),
    });
    return arrow::Table::Make(schema, {int64_arr, text_arr, dynamic_arr});
}

// Helper: create a ChunkedSegmentSealedImpl with external schema
// Note: reader_ must be injected via SetReaderForTesting (MILVUS_UNIT_TEST)
ChunkedSegmentSealedImpl*
CreateExternalSegment(SegmentSealedUPtr& holder,
                      const SchemaPtr& schema,
                      int64_t segment_id = 1) {
    holder = CreateSealedSegment(schema, nullptr, segment_id);
    return dynamic_cast<ChunkedSegmentSealedImpl*>(holder.get());
}

std::shared_ptr<ChunkedColumnInterface>
BuildExternalTextColumn(const FieldMeta& field_meta) {
    arrow::BinaryBuilder builder;
    EXPECT_TRUE(builder.Append("external text 0").ok());
    EXPECT_TRUE(builder.AppendNull().ok());
    EXPECT_TRUE(builder.Append("external text 2").ok());
    auto array = builder.Finish().ValueOrDie();

    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(
        create_chunk(field_meta, arrow::ArrayVector{std::move(array)}));

    auto translator = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{3}, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    return MakeChunkedColumnBase(DataType::TEXT, std::move(slot), field_meta);
}

void
SetInternalTake(ChunkedSegmentSealedImpl* segment, bool scalars, bool vectors) {
    proto::segcore::SegmentLoadInfo info;
    info.set_use_take_for_output(scalars);
    info.set_use_take_for_output_vector(vectors);
    segment->SetLoadInfo(std::move(info));
}

void
LoadColumnForTesting(ChunkedSegmentSealedImpl* segment,
                     const SchemaPtr& schema,
                     FieldId field_id,
                     const std::shared_ptr<arrow::Array>& array) {
    const auto& field_meta = (*schema)[field_id];
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(create_chunk(field_meta, arrow::ArrayVector{array}));

    auto translator = std::make_unique<TestChunkTranslator>(
        std::vector<int64_t>{array->length()}, "", std::move(chunks));
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<milvus::Chunk>(
            std::move(translator), nullptr);
    auto column = MakeChunkedColumnBase(
        field_meta.get_data_type(), std::move(slot), field_meta);

    auto current = segment->TestGetPublishedStateSnapshot();
    auto runtime = segment->TestCloneMutableRuntimeResourceState();

    ChunkedSegmentSealedImpl::StateDelta initial_delta;
    initial_delta.schema = current->schema;
    initial_delta.load_info = current->load_info;
    initial_delta.runtime = segment->TestFreezeRuntimeResourceState(runtime);
    initial_delta.commit_ts = current->commit_ts;
    auto staged = segment->TestBuildNextPublishedState(current, initial_delta);

    ChunkedSegmentSealedImpl::StateDelta final_delta;
    final_delta.schema = current->schema;
    final_delta.load_info = current->load_info;
    final_delta.commit_ts = current->commit_ts;

    segment->TestStageLoadFieldDataThenPublish(field_id,
                                               column,
                                               array->length(),
                                               field_meta.get_data_type(),
                                               schema,
                                               runtime,
                                               staged.get(),
                                               current,
                                               final_delta,
                                               [] {});
}

// Mock Reader that always returns an error from take().
class ErrorMockTakeReader : public milvus_storage::api::Reader {
 public:
    std::shared_ptr<milvus_storage::api::ColumnGroups>
    get_column_groups() const override {
        return nullptr;
    }
    arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>
    get_record_batch_reader(const std::string&,
                            folly::Executor::KeepAlive<>,
                            size_t) const override {
        return arrow::Status::NotImplemented("mock");
    }
    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
    get_chunk_reader(int64_t, const std::shared_ptr<std::vector<std::string>>&)
        const override {
        return arrow::Status::NotImplemented("mock");
    }
    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>&,
         size_t,
         const std::shared_ptr<std::vector<std::string>>&) override {
        return arrow::Status::Invalid("simulated take failure");
    }
    void
    set_keyretriever(
        const std::function<std::string(const std::string&)>&) override {
    }
};

// Schema with virtual PK (non-external) + external fields.
struct ExternalSchemaWithVirtualPK {
    SchemaPtr schema;
    FieldId pk_id;       // virtual PK, non-external
    FieldId int32_id;    // external
    FieldId varchar_id;  // external
    FieldId vec_id;      // external
};

ExternalSchemaWithVirtualPK
BuildExternalSchemaWithVirtualPK() {
    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    ExternalSchemaWithVirtualPK info;
    info.pk_id = FieldId(100);
    info.int32_id = FieldId(101);
    info.varchar_id = FieldId(102);
    info.vec_id = FieldId(103);

    // Virtual PK: INT64 with NO external_field_mapping
    schema->AddField(FieldMeta(FieldName("virtual_pk"),
                               info.pk_id,
                               DataType::INT64,
                               false,
                               std::nullopt));
    // External scalar fields (nullable=true, forced by ValidateExternalCollectionSchema)
    schema->AddField(FieldMeta(FieldName("int32_col"),
                               info.int32_id,
                               DataType::INT32,
                               true,
                               std::nullopt,
                               "int32_col"));
    schema->AddField(FieldMeta(FieldName("varchar_col"),
                               info.varchar_id,
                               DataType::VARCHAR,
                               65535,
                               true,
                               std::nullopt,
                               "varchar_col"));
    schema->AddField(FieldMeta(FieldName("vec_col"),
                               info.vec_id,
                               DataType::VECTOR_FLOAT,
                               kVecDim,
                               knowhere::metric::L2,
                               true,
                               std::nullopt,
                               "vec_col"));

    schema->set_primary_field_id(info.pk_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");
    info.schema = schema;
    return info;
}

// Build table for virtual PK schema (only external field columns).
std::shared_ptr<arrow::Table>
BuildVirtualPKTestTable() {
    arrow::Int32Builder int32_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int32_b.Append(i * 1000).ok());
    auto int32_arr = int32_b.Finish().ValueOrDie();

    arrow::StringBuilder str_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(str_b.Append("row_" + std::to_string(i)).ok());
    auto str_arr = str_b.Finish().ValueOrDie();

    auto fsb_type = arrow::fixed_size_binary(kVecDim * sizeof(float));
    arrow::FixedSizeBinaryBuilder vec_b(fsb_type);
    for (int i = 0; i < kTestRows; i++) {
        float v[kVecDim];
        for (int d = 0; d < kVecDim; d++)
            v[d] = static_cast<float>(i * kVecDim + d);
        EXPECT_TRUE(vec_b.Append(reinterpret_cast<const uint8_t*>(v)).ok());
    }
    auto vec_arr = vec_b.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("int32_col", arrow::int32()),
        arrow::field("varchar_col", arrow::utf8()),
        arrow::field("vec_col", fsb_type),
    });
    return arrow::Table::Make(schema, {int32_arr, str_arr, vec_arr});
}

// Schema with an ARRAY field (unsupported type for take fast path).
struct ExternalSchemaWithArray {
    SchemaPtr schema;
    FieldId int64_id;
    FieldId array_id;
};

ExternalSchemaWithArray
BuildExternalSchemaWithArray() {
    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);

    ExternalSchemaWithArray info;
    info.int64_id = FieldId(100);
    info.array_id = FieldId(101);

    // int64_col is PK in this test schema — PK must not be nullable
    schema->AddField(FieldMeta(FieldName("int64_col"),
                               info.int64_id,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "int64_col"));
    schema->AddField(FieldMeta(FieldName("array_col"),
                               info.array_id,
                               DataType::ARRAY,
                               DataType::INT32,
                               true,
                               false,
                               std::optional<DefaultValueType>{std::nullopt},
                               "array_col"));

    schema->set_primary_field_id(info.int64_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");
    info.schema = schema;
    return info;
}

// Table with int64_col + array_col (placeholder int32 for unsupported type test).
std::shared_ptr<arrow::Table>
BuildTableWithArrayColumn() {
    arrow::Int64Builder int64_b;
    for (int i = 0; i < kTestRows; i++)
        EXPECT_TRUE(int64_b.Append(i * 10000).ok());
    auto int64_arr = int64_b.Finish().ValueOrDie();

    arrow::Int32Builder int32_b;
    for (int i = 0; i < kTestRows; i++) EXPECT_TRUE(int32_b.Append(i).ok());
    auto array_arr = int32_b.Finish().ValueOrDie();

    auto schema = arrow::schema({
        arrow::field("int64_col", arrow::int64()),
        arrow::field("array_col", arrow::int32()),
    });
    return arrow::Table::Make(schema, {int64_arr, array_arr});
}

}  // namespace

// Test TryTakeForRetrieve with all supported data types
TEST(ExternalTakeTest, TryTakeForRetrieve_MultiTypes) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    // Build RetrievePlan with all external fields
    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {bool_id,
                        int8_id,
                        int16_id,
                        int32_id,
                        int64_id,
                        float_id,
                        double_id,
                        varchar_id,
                        vec_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();

    // Use offsets [0, 2, 4] to test non-contiguous access + dedup
    std::vector<int64_t> offsets = {0, 2, 4};
    int64_t size = offsets.size();

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), size, false, false);
    ASSERT_TRUE(ok);

    // Verify all fields are present
    ASSERT_EQ(results->fields_data_size(), 9);

    // Verify BOOL field
    auto& bool_data = results->fields_data(0);
    ASSERT_EQ(bool_data.field_id(), bool_id.get());
    ASSERT_EQ(bool_data.scalars().bool_data().data_size(), size);
    EXPECT_EQ(bool_data.scalars().bool_data().data(0), true);  // row 0
    EXPECT_EQ(bool_data.scalars().bool_data().data(1), true);  // row 2
    EXPECT_EQ(bool_data.scalars().bool_data().data(2), true);  // row 4

    // Verify INT8 field (promoted to int32 in protobuf)
    auto& int8_data = results->fields_data(1);
    ASSERT_EQ(int8_data.field_id(), int8_id.get());
    ASSERT_EQ(int8_data.scalars().int_data().data_size(), size);
    EXPECT_EQ(int8_data.scalars().int_data().data(0), 0);   // 0*10
    EXPECT_EQ(int8_data.scalars().int_data().data(1), 20);  // 2*10
    EXPECT_EQ(int8_data.scalars().int_data().data(2), 40);  // 4*10

    // Verify INT16 field (promoted to int32)
    auto& int16_data = results->fields_data(2);
    ASSERT_EQ(int16_data.field_id(), int16_id.get());
    ASSERT_EQ(int16_data.scalars().int_data().data_size(), size);
    EXPECT_EQ(int16_data.scalars().int_data().data(0), 0);
    EXPECT_EQ(int16_data.scalars().int_data().data(1), 200);
    EXPECT_EQ(int16_data.scalars().int_data().data(2), 400);

    // Verify INT32 field
    auto& int32_data = results->fields_data(3);
    ASSERT_EQ(int32_data.field_id(), int32_id.get());
    ASSERT_EQ(int32_data.scalars().int_data().data_size(), size);
    EXPECT_EQ(int32_data.scalars().int_data().data(0), 0);
    EXPECT_EQ(int32_data.scalars().int_data().data(1), 2000);
    EXPECT_EQ(int32_data.scalars().int_data().data(2), 4000);

    // Verify INT64 field
    auto& int64_data = results->fields_data(4);
    ASSERT_EQ(int64_data.field_id(), int64_id.get());
    ASSERT_EQ(int64_data.scalars().long_data().data_size(), size);
    EXPECT_EQ(int64_data.scalars().long_data().data(0), 0);
    EXPECT_EQ(int64_data.scalars().long_data().data(1), 20000);
    EXPECT_EQ(int64_data.scalars().long_data().data(2), 40000);

    // Verify FLOAT field
    auto& float_data = results->fields_data(5);
    ASSERT_EQ(float_data.field_id(), float_id.get());
    ASSERT_EQ(float_data.scalars().float_data().data_size(), size);
    EXPECT_FLOAT_EQ(float_data.scalars().float_data().data(0), 0.0f);
    EXPECT_FLOAT_EQ(float_data.scalars().float_data().data(1), 2.2f);
    EXPECT_FLOAT_EQ(float_data.scalars().float_data().data(2), 4.4f);

    // Verify DOUBLE field
    auto& double_data = results->fields_data(6);
    ASSERT_EQ(double_data.field_id(), double_id.get());
    ASSERT_EQ(double_data.scalars().double_data().data_size(), size);
    EXPECT_DOUBLE_EQ(double_data.scalars().double_data().data(0), 0.0);
    EXPECT_DOUBLE_EQ(double_data.scalars().double_data().data(1), 4.4);
    EXPECT_DOUBLE_EQ(double_data.scalars().double_data().data(2), 8.8);

    // Verify VARCHAR field
    auto& str_data = results->fields_data(7);
    ASSERT_EQ(str_data.field_id(), varchar_id.get());
    ASSERT_EQ(str_data.scalars().string_data().data_size(), size);
    EXPECT_EQ(str_data.scalars().string_data().data(0), "row_0");
    EXPECT_EQ(str_data.scalars().string_data().data(1), "row_2");
    EXPECT_EQ(str_data.scalars().string_data().data(2), "row_4");

    // Verify VECTOR_FLOAT field
    auto& vec_data = results->fields_data(8);
    ASSERT_EQ(vec_data.field_id(), vec_id.get());
    ASSERT_EQ(vec_data.vectors().dim(), kVecDim);
    auto& fv = vec_data.vectors().float_vector();
    ASSERT_EQ(fv.data_size(), size * kVecDim);
    // Row 0: [0,1,2,3], Row 2: [8,9,10,11], Row 4: [16,17,18,19]
    EXPECT_FLOAT_EQ(fv.data(0), 0.0f);
    EXPECT_FLOAT_EQ(fv.data(4), 8.0f);
    EXPECT_FLOAT_EQ(fv.data(8), 16.0f);
}

TEST(ExternalTakeTest, TryTakeForRetrieve_NullableVectorUsesCompactData) {
    auto info = BuildExternalSchema();
    auto table = BuildNullableVectorArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.vec_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);

    auto& vec_data = results->fields_data(0);
    ASSERT_EQ(vec_data.field_id(), info.vec_id.get());
    const auto& valid_data = GetFieldDataRowValidData(vec_data);
    ASSERT_EQ(valid_data.size(), 3);
    EXPECT_TRUE(valid_data[0]);
    EXPECT_FALSE(valid_data[1]);
    EXPECT_TRUE(valid_data[2]);

    auto& fv = vec_data.vectors().float_vector();
    ASSERT_EQ(fv.data_size(), 2 * kVecDim);
    EXPECT_FLOAT_EQ(fv.data(0), 0.0f);
    EXPECT_FLOAT_EQ(fv.data(1), 1.0f);
    EXPECT_FLOAT_EQ(fv.data(2), 2.0f);
    EXPECT_FLOAT_EQ(fv.data(3), 3.0f);
    EXPECT_FLOAT_EQ(fv.data(4), 8.0f);
    EXPECT_FLOAT_EQ(fv.data(5), 9.0f);
    EXPECT_FLOAT_EQ(fv.data(6), 10.0f);
    EXPECT_FLOAT_EQ(fv.data(7), 11.0f);
}

TEST(ExternalTakeTest, TryTakeForRetrieve_AdditionalVectorTypes) {
    auto info = BuildAdditionalVectorSchema();
    auto table = BuildAdditionalVectorArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.binary_vec_id,
                        info.float16_vec_id,
                        info.bfloat16_vec_id,
                        info.int8_vec_id,
                        info.sparse_vec_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 2, 4};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 5);

    const std::vector<int> rows = {0, 2, 4};
    auto& binary_vec = results->fields_data(0);
    ASSERT_EQ(binary_vec.field_id(), info.binary_vec_id.get());
    ASSERT_EQ(binary_vec.vectors().dim(), kBinaryVecDim);
    EXPECT_EQ(binary_vec.vectors().binary_vector(),
              BuildDenseVectorBytesForRows(rows, kBinaryVecDim / 8, 11));

    auto& float16_vec = results->fields_data(1);
    ASSERT_EQ(float16_vec.field_id(), info.float16_vec_id.get());
    ASSERT_EQ(float16_vec.vectors().dim(), kVecDim);
    EXPECT_EQ(float16_vec.vectors().float16_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim * 2, 31));

    auto& bfloat16_vec = results->fields_data(2);
    ASSERT_EQ(bfloat16_vec.field_id(), info.bfloat16_vec_id.get());
    ASSERT_EQ(bfloat16_vec.vectors().dim(), kVecDim);
    EXPECT_EQ(bfloat16_vec.vectors().bfloat16_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim * 2, 51));

    auto& int8_vec = results->fields_data(3);
    ASSERT_EQ(int8_vec.field_id(), info.int8_vec_id.get());
    ASSERT_EQ(int8_vec.vectors().dim(), kVecDim);
    EXPECT_EQ(int8_vec.vectors().int8_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim, 71));

    auto& sparse_vec = results->fields_data(4);
    ASSERT_EQ(sparse_vec.field_id(), info.sparse_vec_id.get());
    ASSERT_EQ(sparse_vec.vectors().dim(), 15);
    auto& sparse_float = sparse_vec.vectors().sparse_float_vector();
    ASSERT_EQ(sparse_float.contents_size(), rows.size());
    EXPECT_EQ(sparse_float.contents(0), BuildSparseRowBytes(0));
    EXPECT_EQ(sparse_float.contents(1), BuildSparseRowBytes(2));
    EXPECT_EQ(sparse_float.contents(2), BuildSparseRowBytes(4));
    EXPECT_EQ(sparse_float.dim(), 15);
}

TEST(ExternalTakeTest, TryTakeForRetrieve_NullableBinaryVectorUsesCompactData) {
    auto info = BuildAdditionalVectorSchema();
    auto table = BuildNullableBinaryVectorArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.binary_vec_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);

    auto& binary_vec = results->fields_data(0);
    ASSERT_EQ(binary_vec.field_id(), info.binary_vec_id.get());
    const auto& valid_data = GetFieldDataRowValidData(binary_vec);
    ASSERT_EQ(valid_data.size(), 3);
    EXPECT_TRUE(valid_data[0]);
    EXPECT_FALSE(valid_data[1]);
    EXPECT_TRUE(valid_data[2]);
    EXPECT_EQ(binary_vec.vectors().binary_vector(),
              BuildDenseVectorBytesForRows({0, 2}, kBinaryVecDim / 8, 11));
}

// Test TryTakeForSearch with all supported data types
TEST(ExternalTakeTest, TryTakeForSearch_MultiTypes) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    // Build Search Plan with target entries
    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {bool_id,
                             int8_id,
                             int16_id,
                             int32_id,
                             int64_id,
                             float_id,
                             double_id,
                             varchar_id,
                             vec_id};

    std::vector<int64_t> seg_offsets = {1, 3};
    int64_t size = seg_offsets.size();

    SearchResult results;
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), seg_offsets.data(), size, results);
    ASSERT_TRUE(ok);

    // Verify all fields are populated
    ASSERT_EQ(results.output_fields_data_.size(), 9u);

    // Verify BOOL
    auto& bool_arr = results.output_fields_data_.at(bool_id);
    ASSERT_EQ(bool_arr->scalars().bool_data().data_size(), size);
    EXPECT_EQ(bool_arr->scalars().bool_data().data(0), false);  // row 1
    EXPECT_EQ(bool_arr->scalars().bool_data().data(1), false);  // row 3

    // Verify INT8
    auto& int8_arr = results.output_fields_data_.at(int8_id);
    ASSERT_EQ(int8_arr->scalars().int_data().data_size(), size);
    EXPECT_EQ(int8_arr->scalars().int_data().data(0), 10);
    EXPECT_EQ(int8_arr->scalars().int_data().data(1), 30);

    // Verify INT16
    auto& int16_arr = results.output_fields_data_.at(int16_id);
    ASSERT_EQ(int16_arr->scalars().int_data().data_size(), size);
    EXPECT_EQ(int16_arr->scalars().int_data().data(0), 100);
    EXPECT_EQ(int16_arr->scalars().int_data().data(1), 300);

    // Verify INT32
    auto& int32_arr = results.output_fields_data_.at(int32_id);
    ASSERT_EQ(int32_arr->scalars().int_data().data_size(), size);
    EXPECT_EQ(int32_arr->scalars().int_data().data(0), 1000);
    EXPECT_EQ(int32_arr->scalars().int_data().data(1), 3000);

    // Verify INT64
    auto& int64_arr = results.output_fields_data_.at(int64_id);
    ASSERT_EQ(int64_arr->scalars().long_data().data_size(), size);
    EXPECT_EQ(int64_arr->scalars().long_data().data(0), 10000);
    EXPECT_EQ(int64_arr->scalars().long_data().data(1), 30000);

    // Verify VARCHAR
    auto& str_arr = results.output_fields_data_.at(varchar_id);
    ASSERT_EQ(str_arr->scalars().string_data().data_size(), size);
    EXPECT_EQ(str_arr->scalars().string_data().data(0), "row_1");
    EXPECT_EQ(str_arr->scalars().string_data().data(1), "row_3");

    // Verify VECTOR_FLOAT
    auto& vec_arr = results.output_fields_data_.at(vec_id);
    ASSERT_EQ(vec_arr->vectors().dim(), kVecDim);
    ASSERT_EQ(vec_arr->vectors().float_vector().data_size(), size * kVecDim);
    // Row 1: [4,5,6,7], Row 3: [12,13,14,15]
    EXPECT_FLOAT_EQ(vec_arr->vectors().float_vector().data(0), 4.0f);
    EXPECT_FLOAT_EQ(vec_arr->vectors().float_vector().data(4), 12.0f);
}

TEST(ExternalTakeTest,
     OrderedSearchOutputKeepsBatchTakeForOneOrMultipleFields) {
    auto tracking = TrackTakeStorageUsage();
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    auto reader = std::make_unique<MockTakeReader>(BuildTestArrowTable());
    auto* reader_ptr = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    segment->SetUseTakeForOutputForTesting(true);

    ThreadPools::GetThreadPool(ThreadPoolPriority::MIDDLE);
    milvus::futures::getSearchFanoutCPUExecutor();
    const auto middle_submitted =
        milvus::monitor::internal_storage_pool_task_submitted_total_middle
            .Value();
    const auto search_fanout_submitted =
        milvus::monitor::
            internal_storage_pool_task_submitted_total_search_fanout.Value();

    query::Plan plan(schema);
    plan.target_entries_ = {int64_id, varchar_id};
    SearchResult result;
    result.segment_ = segment;
    result.read_lease_ = segment->AcquireReadLease(folly::CancellationToken());
    result.read_snapshot_ = segment->CaptureReadSnapshot();
    CSearchResult c_results[] = {reinterpret_cast<CSearchResult>(&result)};
    int32_t segment_indices[] = {0, 0};
    int64_t segment_offsets[] = {1, 3};
    CProto c_proto{};
    auto status = FillOutputFieldsOrdered(c_results,
                                          1,
                                          reinterpret_cast<CSearchPlan>(&plan),
                                          segment_indices,
                                          segment_offsets,
                                          2,
                                          &c_proto,
                                          nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    milvus::proto::schema::SearchResultData output;
    ASSERT_TRUE(output.ParseFromArray(c_proto.proto_blob, c_proto.proto_size));
    ASSERT_EQ(output.fields_data_size(), 2);
    EXPECT_EQ(output.fields_data(0).scalars().long_data().data(0), 10000);
    EXPECT_EQ(output.fields_data(0).scalars().long_data().data(1), 30000);
    EXPECT_EQ(output.fields_data(1).scalars().string_data().data(0), "row_1");
    EXPECT_EQ(output.fields_data(1).scalars().string_data().data(1), "row_3");
    EXPECT_EQ(reader_ptr->take_calls(), 1);
    const auto initial_bytes = result.search_storage_cost_.scanned_total_bytes;
    EXPECT_GT(initial_bytes, 2 * sizeof(int64_t));
    EXPECT_EQ(result.search_storage_cost_.scanned_remote_bytes, initial_bytes);
    EXPECT_EQ(milvus::monitor::internal_storage_pool_task_submitted_total_middle
                  .Value(),
              middle_submitted);
    EXPECT_EQ(
        milvus::monitor::
            internal_storage_pool_task_submitted_total_search_fanout.Value(),
        search_fanout_submitted);
    free(const_cast<void*>(c_proto.proto_blob));

    plan.target_entries_ = {int64_id};
    CProto single_field_proto{};
    status = FillOutputFieldsOrdered(c_results,
                                     1,
                                     reinterpret_cast<CSearchPlan>(&plan),
                                     segment_indices,
                                     segment_offsets,
                                     2,
                                     &single_field_proto,
                                     nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    milvus::proto::schema::SearchResultData single_field_output;
    ASSERT_TRUE(single_field_output.ParseFromArray(
        single_field_proto.proto_blob, single_field_proto.proto_size));
    ASSERT_EQ(single_field_output.fields_data_size(), 1);
    EXPECT_EQ(single_field_output.fields_data(0).scalars().long_data().data(0),
              10000);
    EXPECT_EQ(single_field_output.fields_data(0).scalars().long_data().data(1),
              30000);
    EXPECT_EQ(reader_ptr->take_calls(), 2);
    bool grouped;
    int64_t group_size, remote, total;
    GetSearchResultMetadata(
        c_results[0], &grouped, &group_size, &remote, &total);
    EXPECT_EQ(total, initial_bytes + 2 * sizeof(int64_t));
    EXPECT_EQ(remote, total);
    EXPECT_EQ(milvus::monitor::internal_storage_pool_task_submitted_total_middle
                  .Value(),
              middle_submitted);
    EXPECT_EQ(
        milvus::monitor::
            internal_storage_pool_task_submitted_total_search_fanout.Value(),
        search_fanout_submitted);
    free(const_cast<void*>(single_field_proto.proto_blob));
}

TEST(ExternalTakeTest, OrderedSearchOutputOtherSegmentReadsDuringTake) {
    AssertCompletesInChild([&] {
        class SignallingGrowingSegment : public SegmentGrowingImpl {
         public:
            using SegmentGrowingImpl::bulk_subscript;
            using SegmentGrowingImpl::SegmentGrowingImpl;

            std::unique_ptr<DataArray>
            bulk_subscript(milvus::OpContext* ctx,
                           FieldId field_id,
                           const int64_t* offsets,
                           int64_t count) const override {
                EXPECT_TRUE(
                    folly::getCurrentThreadName().value_or("").starts_with(
                        "MILVUS_SEARCH_"));
                on_read();
                return SegmentGrowingImpl::bulk_subscript(
                    ctx, field_id, offsets, count);
            }

            std::function<void()> on_read;
        };

        auto info = BuildExternalSchema();
        auto* search = milvus::futures::getSearchCPUExecutor();
        auto* fanout = milvus::futures::getSearchFanoutCPUExecutor();
        const auto original_search_size = search->numThreads();
        const auto original_fanout_size = fanout->numThreads();
        search->setNumThreads(2);
        fanout->setNumThreads(1);
        auto restore_pools = folly::makeGuard([&] {
            search->setNumThreads(original_search_size);
            fanout->setNumThreads(original_fanout_size);
        });

        std::promise<void> field_started;
        auto field_ready = field_started.get_future();
        SegmentSealedUPtr holder;
        auto* sealed = CreateExternalSegment(holder, info.schema);
        auto reader = std::make_unique<MockTakeReader>(BuildTestArrowTable());
        reader->before_take = [&] {
            EXPECT_TRUE(folly::getCurrentThreadName().value_or("").starts_with(
                "MILVUS_SEARCH_"));
            // One segment's take must not hold up another segment's field reads.
            EXPECT_EQ(field_ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        };
        sealed->SetReaderForTesting(std::move(reader));
        sealed->SetUseTakeForOutputForTesting(true);

        SignallingGrowingSegment growing(
            info.schema, nullptr, SegcoreConfig::default_config(), 102);
        auto data = DataGen(info.schema, kTestRows);
        auto reserved = growing.PreInsert(kTestRows);
        auto insert_record = *data.raw_;
        growing.Insert(reserved,
                       kTestRows,
                       data.row_ids_.data(),
                       data.timestamps_.data(),
                       &insert_record);
        growing.on_read = [&] { field_started.set_value(); };

        query::Plan plan(info.schema);
        plan.target_entries_ = {info.int64_id};
        SearchResult sealed_result, growing_result;
        sealed_result.segment_ = sealed;
        sealed_result.read_lease_ =
            sealed->AcquireReadLease(folly::CancellationToken());
        sealed_result.read_snapshot_ = sealed->CaptureReadSnapshot();
        growing_result.segment_ = &growing;
        CSearchResult results[] = {&sealed_result, &growing_result};
        int32_t indices[] = {0, 1};
        int64_t offsets[] = {1, 3};
        CProto output{};
        auto release_output = folly::makeGuard(
            [&] { free(const_cast<void*>(output.proto_blob)); });
        auto pending = std::async(std::launch::async, [&] {
            return FillOutputFieldsOrdered(
                results, 2, &plan, indices, offsets, 2, &output, nullptr);
        });
        ASSERT_EQ(pending.wait_for(std::chrono::seconds(10)),
                  std::future_status::ready);
        auto status = pending.get();
        ASSERT_EQ(status.error_code, 0) << status.error_msg;
        proto::schema::SearchResultData decoded;
        ASSERT_TRUE(
            decoded.ParseFromArray(output.proto_blob, output.proto_size));
        ASSERT_EQ(decoded.fields_data_size(), 1);
        EXPECT_EQ(decoded.fields_data(0).scalars().long_data().data(0), 10000);
        EXPECT_EQ(decoded.fields_data(0).scalars().long_data().data(1),
                  data.get_col<int64_t>(info.int64_id)[3]);
    });
}

TEST(ExternalTakeTest, TryTakeForSearch_FunctionOutputStoredColumn) {
    auto tracking = TrackTakeStorageUsage();
    auto info = BuildFunctionOutputExternalInfo();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(info.table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(info.schema);
    plan->target_entries_ = {info.output_id};

    std::vector<int64_t> offsets = {1, 3};
    SearchResult results;
    auto ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), offsets.size(), results);

    ASSERT_TRUE(ok);
    EXPECT_EQ(results.search_storage_cost_.scanned_remote_bytes, 0);
    EXPECT_EQ(results.search_storage_cost_.scanned_total_bytes,
              2 * sizeof(int64_t));
    ASSERT_EQ(results.output_fields_data_.size(), 1);
    auto& data = results.output_fields_data_.at(info.output_id);
    EXPECT_EQ(data->field_id(), info.output_id.get());
    ASSERT_EQ(data->scalars().long_data().data_size(), 2);
    EXPECT_EQ(data->scalars().long_data().data(0), 20);
    EXPECT_EQ(data->scalars().long_data().data(1), 40);
}

TEST(ExternalTakeTest, TryTakeForSearch_NullableVectorUsesCompactData) {
    auto info = BuildExternalSchema();
    auto table = BuildNullableVectorArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(info.schema);
    plan->target_entries_ = {info.vec_id};

    std::vector<int64_t> seg_offsets = {0, 1, 2};
    SearchResult results;
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), seg_offsets.data(), seg_offsets.size(), results);
    ASSERT_TRUE(ok);

    auto& vec_data = results.output_fields_data_.at(info.vec_id);
    const auto& valid_data = GetFieldDataRowValidData(*vec_data);
    ASSERT_EQ(valid_data.size(), 3);
    EXPECT_TRUE(valid_data[0]);
    EXPECT_FALSE(valid_data[1]);
    EXPECT_TRUE(valid_data[2]);

    auto& fv = vec_data->vectors().float_vector();
    ASSERT_EQ(fv.data_size(), 2 * kVecDim);
    EXPECT_FLOAT_EQ(fv.data(0), 0.0f);
    EXPECT_FLOAT_EQ(fv.data(1), 1.0f);
    EXPECT_FLOAT_EQ(fv.data(2), 2.0f);
    EXPECT_FLOAT_EQ(fv.data(3), 3.0f);
    EXPECT_FLOAT_EQ(fv.data(4), 8.0f);
    EXPECT_FLOAT_EQ(fv.data(5), 9.0f);
    EXPECT_FLOAT_EQ(fv.data(6), 10.0f);
    EXPECT_FLOAT_EQ(fv.data(7), 11.0f);
}

TEST(ExternalTakeTest, NullableBinaryVectorTakeUsesCompactData) {
    AssertNullableDenseVectorTake(DataType::VECTOR_BINARY, 16);
}

TEST(ExternalTakeTest, NullableFloat16VectorTakeUsesCompactData) {
    AssertNullableDenseVectorTake(DataType::VECTOR_FLOAT16, 4);
}

TEST(ExternalTakeTest, NullableBFloat16VectorTakeUsesCompactData) {
    AssertNullableDenseVectorTake(DataType::VECTOR_BFLOAT16, 4);
}

TEST(ExternalTakeTest, NullableInt8VectorTakeUsesCompactData) {
    AssertNullableDenseVectorTake(DataType::VECTOR_INT8, 4);
}

TEST(ExternalTakeTest, NullableSparseVectorTakeUsesCompactData) {
    AssertNullableSparseVectorTake();
}

TEST(ExternalTakeTest, TryTakeForSearch_AdditionalVectorTypes) {
    auto info = BuildAdditionalVectorSchema();
    auto table = BuildAdditionalVectorArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(info.schema);
    plan->target_entries_ = {info.binary_vec_id,
                             info.float16_vec_id,
                             info.bfloat16_vec_id,
                             info.int8_vec_id,
                             info.sparse_vec_id};

    std::vector<int64_t> seg_offsets = {1, 3};
    SearchResult results;
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), seg_offsets.data(), seg_offsets.size(), results);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results.output_fields_data_.size(), 5u);

    const std::vector<int> rows = {1, 3};
    auto& binary_vec = results.output_fields_data_.at(info.binary_vec_id);
    ASSERT_EQ(binary_vec->vectors().dim(), kBinaryVecDim);
    EXPECT_EQ(binary_vec->vectors().binary_vector(),
              BuildDenseVectorBytesForRows(rows, kBinaryVecDim / 8, 11));

    auto& float16_vec = results.output_fields_data_.at(info.float16_vec_id);
    ASSERT_EQ(float16_vec->vectors().dim(), kVecDim);
    EXPECT_EQ(float16_vec->vectors().float16_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim * 2, 31));

    auto& bfloat16_vec = results.output_fields_data_.at(info.bfloat16_vec_id);
    ASSERT_EQ(bfloat16_vec->vectors().dim(), kVecDim);
    EXPECT_EQ(bfloat16_vec->vectors().bfloat16_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim * 2, 51));

    auto& int8_vec = results.output_fields_data_.at(info.int8_vec_id);
    ASSERT_EQ(int8_vec->vectors().dim(), kVecDim);
    EXPECT_EQ(int8_vec->vectors().int8_vector(),
              BuildDenseVectorBytesForRows(rows, kVecDim, 71));

    auto& sparse_vec = results.output_fields_data_.at(info.sparse_vec_id);
    ASSERT_EQ(sparse_vec->vectors().dim(), 14);
    auto& sparse_float = sparse_vec->vectors().sparse_float_vector();
    ASSERT_EQ(sparse_float.contents_size(), rows.size());
    EXPECT_EQ(sparse_float.contents(0), BuildSparseRowBytes(1));
    EXPECT_EQ(sparse_float.contents(1), BuildSparseRowBytes(3));
    EXPECT_EQ(sparse_float.dim(), 14);
}

// Test fallback: returns false for non-external collection
TEST(ExternalTakeTest, TryTakeForRetrieve_FallbackNonExternal) {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);
    // No external_source set => not external

    auto holder = CreateSealedSegment(schema);
    auto* segment = dynamic_cast<ChunkedSegmentSealedImpl*>(holder.get());
    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {pk_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
}

// Segment-local result size does not make a second policy decision. The
// request gate is the only result-count policy input.
TEST(ExternalTakeTest, TryTakeForRetrieve_LargeSegmentUsesRequestGate) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};
    plan->take_for_output_allowed_ = true;

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets(10001, 0);
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), 10001, false, false);
    EXPECT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);
    EXPECT_EQ(results->fields_data(0).scalars().long_data().data_size(),
              offsets.size());
}

// Test fallback: returns false when reader is null
TEST(ExternalTakeTest, TryTakeForRetrieve_FallbackNullReader) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto holder = CreateSealedSegment(schema);
    auto* segment = dynamic_cast<ChunkedSegmentSealedImpl*>(holder.get());
    // reader_ is null by default

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
}

// Test FillTargetEntry override delegates to TryTakeForSearch
TEST(ExternalTakeTest, FillTargetEntry_DelegatesToTake) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id, varchar_id};

    SearchResult results;
    results.distances_ = {0.1f, 0.2f};
    results.seg_offsets_ = {0, 3};

    segment->TestFillTargetEntry(plan.get(), results);

    // Should have filled via TryTakeForSearch
    ASSERT_EQ(results.output_fields_data_.size(), 2u);

    auto& int64_arr = results.output_fields_data_.at(int64_id);
    ASSERT_EQ(int64_arr->scalars().long_data().data_size(), 2);
    EXPECT_EQ(int64_arr->scalars().long_data().data(0), 0);
    EXPECT_EQ(int64_arr->scalars().long_data().data(1), 30000);

    auto& str_arr = results.output_fields_data_.at(varchar_id);
    ASSERT_EQ(str_arr->scalars().string_data().data_size(), 2);
    EXPECT_EQ(str_arr->scalars().string_data().data(0), "row_0");
    EXPECT_EQ(str_arr->scalars().string_data().data(1), "row_3");
}

TEST(InternalTakeTest, VectorOnlyRequiresOptInAndRequestPermission) {
    auto info = BuildInternalSchemaForTake();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    auto reader =
        std::make_unique<MockTakeReader>(BuildInternalTakeArrowTable(info));
    auto* mock = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    segment->SetUseTakeForOutputForTesting(true);

    const int64_t offset = 1;
    query::RetrievePlan retrieve(info.schema);
    retrieve.field_ids_ = {info.vec_id};
    auto result = std::make_unique<proto::segcore::RetrieveResults>();
    query::Plan search(info.schema);
    search.target_entries_ = {info.vec_id};
    SearchResult searched;
    auto check = [&](bool expected) {
        EXPECT_EQ(segment->TryTakeForRetrieve(
                      &retrieve, result, &offset, 1, false, false),
                  expected);
        EXPECT_EQ(segment->TestTryTakeForSearch(&search, &offset, 1, searched),
                  expected);
        EXPECT_EQ(mock->take_calls(), expected ? 2 : 0);
    };
    check(false);
    SetInternalTake(segment, false, true);
    retrieve.take_for_output_allowed_ = search.take_for_output_allowed_ = false;
    check(false);
    retrieve.take_for_output_allowed_ = search.take_for_output_allowed_ = true;
    {
        ScopedRejectRemoteVectorOutput reject(true);
        check(false);
    }
    check(true);
}

TEST(InternalTakeTest, TakeStageUsesOneReaderForAnyProjection) {
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    auto load_reader = std::make_unique<MockTakeReader>(table);
    auto take_reader = std::make_unique<MockTakeReader>(table);
    auto* load = load_reader.get();
    auto* take = take_reader.get();
    segment->SetReaderForTesting(std::move(load_reader),
                                 std::move(take_reader));
    SetInternalTake(segment, true, true);

    const std::vector<int64_t> offsets{3, 1, 3};
    int64_t calls = 0;
    for (const auto& fields :
         {std::vector<FieldId>{info.int64_id},
          std::vector<FieldId>{info.vec_id},
          std::vector<FieldId>{info.int64_id, info.vec_id, info.int32_id}}) {
        query::RetrievePlan retrieve(info.schema);
        retrieve.field_ids_ = fields;
        auto result = std::make_unique<proto::segcore::RetrieveResults>();
        ASSERT_TRUE(segment->TryTakeForRetrieve(
            &retrieve, result, offsets.data(), offsets.size(), false, false));
        ASSERT_EQ(result->fields_data_size(), fields.size());
        EXPECT_EQ(take->take_calls(), ++calls);
        query::Plan search(info.schema);
        search.target_entries_ = fields;
        SearchResult searched;
        ASSERT_TRUE(segment->TestTryTakeForSearch(
            &search, offsets.data(), offsets.size(), searched));
        ASSERT_EQ(searched.output_fields_data_.size(), fields.size());
        EXPECT_EQ(take->take_calls(), ++calls);
        EXPECT_EQ(load->take_calls(), 0);
    }
}

void
CheckMixedTake(ChunkedSegmentSealedImpl* segment,
               const query::RetrievePlan& retrieve,
               const std::vector<int64_t>& offsets,
               const std::unique_ptr<proto::segcore::RetrieveResults>& result) {
    ASSERT_TRUE(segment->TryTakeForRetrieve(
        &retrieve, result, offsets.data(), offsets.size(), false, true));
    ASSERT_EQ(result->fields_data_size(), retrieve.field_ids_.size());
    ASSERT_EQ(result->ids().int_id().data_size(), offsets.size());

    query::Plan search(retrieve.schema_);
    search.target_entries_ = retrieve.field_ids_;
    SearchResult searched;
    searched.seg_offsets_ = offsets;
    searched.distances_.resize(offsets.size());
    segment->TestFillTargetEntry(&search, searched);
    ASSERT_EQ(searched.output_fields_data_.size(), retrieve.field_ids_.size());
    for (size_t i = 0; i < retrieve.field_ids_.size(); ++i) {
        const auto id = retrieve.field_ids_[i];
        const auto& field = result->fields_data(i);
        EXPECT_EQ(field.field_id(), id.get());
        EXPECT_EQ(searched.output_fields_data_.at(id)->SerializeAsString(),
                  field.SerializeAsString());
    }
}

TEST(InternalTakeTest, MixedTakeCountsUniqueRowsAndColumnsOnce) {
    auto tracking = TrackTakeStorageUsage();
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    auto pk = table->GetColumnByName(std::to_string(info.int64_id.get()));
    LoadColumnForTesting(segment, info.schema, info.int64_id, pk->chunk(0));
    SetInternalTake(segment, false, true);

    // The local PK test translator reports zero bytes. Take reads two
    // distinct vectors, even with duplicate offsets and output positions.
    const std::vector<int64_t> offsets{3, 1, 3};
    const int64_t bytes = 2 * kVecDim * sizeof(float);
    auto check = [&](bool enabled, bool remote) {
        cachinglayer::TieredStorageConfig::GetInstance()
            .SetStorageUsageTrackingEnabled(enabled);
        auto reader = std::make_unique<MockTakeReader>(table);
        auto* mock = reader.get();
        segment->SetReaderForTesting(nullptr, std::move(reader), remote);
        const int64_t expected_remote = 7 + (enabled && remote ? bytes : 0);
        const int64_t expected_total = 11 + (enabled ? bytes : 0);
        query::RetrievePlan retrieve(info.schema);
        retrieve.field_ids_ = {info.vec_id, info.int64_id, info.vec_id};
        auto result = std::make_unique<proto::segcore::RetrieveResults>();
        result->set_scanned_remote_bytes(7);
        result->set_scanned_total_bytes(11);
        ASSERT_TRUE(segment->TryTakeForRetrieve(
            &retrieve, result, offsets.data(), offsets.size(), false, true));
        EXPECT_EQ(result->scanned_remote_bytes(), expected_remote);
        EXPECT_EQ(result->scanned_total_bytes(), expected_total);
        EXPECT_EQ(result->fields_data_size(), 3);

        query::Plan search(info.schema);
        search.target_entries_ = retrieve.field_ids_;
        SearchResult searched;
        searched.seg_offsets_ = offsets;
        searched.distances_.resize(offsets.size());
        searched.search_storage_cost_.scanned_remote_bytes = 7;
        searched.search_storage_cost_.scanned_total_bytes = 11;
        segment->TestFillTargetEntry(&search, searched);
        EXPECT_EQ(searched.search_storage_cost_.scanned_remote_bytes,
                  expected_remote);
        EXPECT_EQ(searched.search_storage_cost_.scanned_total_bytes,
                  expected_total);
        EXPECT_EQ(mock->take_calls(), 2);
    };
    check(true, true);
    check(true, false);
    check(false, true);
}

TEST(InternalTakeTest, MixedOutputTakesVectorAndReadsLocalScalars) {
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    // The reader has no scalars, including the primary key. A scalar
    // projection in take() would force fallback and fail this test.
    for (auto id : {info.int64_id, info.int32_id}) {
        auto col = table->GetColumnByName(std::to_string(id.get()));
        LoadColumnForTesting(segment, info.schema, id, col->chunk(0));
    }
    const auto vec_index =
        table->schema()->GetFieldIndex(std::to_string(info.vec_id.get()));
    auto reader = std::make_unique<MockTakeReader>(
        table->SelectColumns({vec_index}).ValueOrDie());
    auto* mock = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    SetInternalTake(segment, false, true);

    std::vector<int64_t> offsets{3, 1, 0, 3};
    query::RetrievePlan retrieve(info.schema);
    retrieve.field_ids_ = {info.int64_id, info.int32_id};
    auto result = std::make_unique<proto::segcore::RetrieveResults>();
    EXPECT_FALSE(segment->TryTakeForRetrieve(
        &retrieve, result, offsets.data(), offsets.size(), false, true));
    query::Plan search(info.schema);
    search.target_entries_ = retrieve.field_ids_;
    SearchResult searched;
    EXPECT_FALSE(segment->TestTryTakeForSearch(
        &search, offsets.data(), offsets.size(), searched));
    retrieve.field_ids_ = {info.int64_id, info.vec_id, info.int32_id};
    EXPECT_FALSE(segment->TryTakeForRetrieve(
        &retrieve, result, offsets.data(), offsets.size(), true, true));
    EXPECT_EQ(mock->take_calls(), 0);

    ASSERT_NO_FATAL_FAILURE(CheckMixedTake(segment, retrieve, offsets, result));
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_EQ(result->ids().int_id().data(i), offsets[i] * 10000);
        EXPECT_EQ(result->fields_data(0).scalars().long_data().data(i),
                  offsets[i] * 10000);
        EXPECT_FLOAT_EQ(
            result->fields_data(1).vectors().float_vector().data(i * kVecDim),
            offsets[i] * kVecDim);
        EXPECT_EQ(result->fields_data(2).scalars().int_data().data(i),
                  offsets[i] * 1000);
    }
    EXPECT_EQ(mock->take_calls(), 2);
}

void
LoadLocalVector(ChunkedSegmentSealedImpl* segment,
                const ExternalSchemaInfo& info) {
    arrow::BinaryBuilder vectors;
    for (int i = 0; i < kTestRows; ++i) {
        if (i == 1) {
            ASSERT_TRUE(vectors.AppendNull().ok());
        } else {
            const float v[kVecDim] = {static_cast<float>(i)};
            ASSERT_TRUE(
                vectors.Append(reinterpret_cast<const uint8_t*>(v), sizeof(v))
                    .ok());
        }
    }
    LoadColumnForTesting(
        segment, info.schema, info.vec_id, vectors.Finish().ValueOrDie());
}

TEST(InternalTakeTest, MixedOutputTakesScalarsAndReadsLocalVector) {
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    // Only the local column has vectors. Only the reader has scalars.
    ASSERT_NO_FATAL_FAILURE(LoadLocalVector(segment, info));
    const auto vec_index =
        table->schema()->GetFieldIndex(std::to_string(info.vec_id.get()));
    auto reader = std::make_unique<MockTakeReader>(
        table->RemoveColumn(vec_index).ValueOrDie());
    auto* mock = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    SetInternalTake(segment, true, false);

    std::vector<int64_t> offsets{3, 1, 0, 3};
    query::RetrievePlan retrieve(info.schema);
    retrieve.field_ids_ = {info.int64_id, info.vec_id, info.varchar_id};
    auto result = std::make_unique<proto::segcore::RetrieveResults>();
    ASSERT_NO_FATAL_FAILURE(CheckMixedTake(segment, retrieve, offsets, result));
    EXPECT_EQ(result->ids().int_id().data(3), 30000);
    EXPECT_EQ(result->fields_data(2).scalars().string_data().data(1), "row_1");
    const auto& vector = result->fields_data(1).vectors().float_vector();
    const auto& valid = GetFieldDataRowValidData(result->fields_data(1));
    ASSERT_EQ(valid.size(), offsets.size());
    EXPECT_FALSE(valid[1]);
    ASSERT_EQ(vector.data_size(), 3 * kVecDim);
    EXPECT_FLOAT_EQ(vector.data(0), 3.0f);
    EXPECT_FLOAT_EQ(vector.data(kVecDim), 0.0f);
    EXPECT_FLOAT_EQ(vector.data(2 * kVecDim), 3.0f);

    EXPECT_EQ(mock->take_calls(), 2);
}

TEST(InternalTakeTest, MixedOutputFallsBackAfterPartialTake) {
    auto tracking = TrackTakeStorageUsage();
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    ASSERT_NO_FATAL_FAILURE(LoadLocalVector(segment, info));
    for (auto id : {info.int64_id, info.int32_id}) {
        auto col = table->GetColumnByName(std::to_string(id.get()));
        LoadColumnForTesting(segment, info.schema, id, col->chunk(0));
    }

    // The reader returns the PK but omits the second requested scalar.
    const auto pk_index =
        table->schema()->GetFieldIndex(std::to_string(info.int64_id.get()));
    auto reader = std::make_unique<MockTakeReader>(
        table->SelectColumns({pk_index}).ValueOrDie());
    auto* mock = reader.get();
    segment->SetReaderForTesting(std::move(reader), nullptr, true);
    SetInternalTake(segment, true, false);

    query::RetrievePlan plan(info.schema);
    plan.field_ids_ = {info.int64_id, info.vec_id, info.int32_id};
    std::vector<int64_t> offsets{3, 0, 3};
    auto result = std::make_unique<proto::segcore::RetrieveResults>();
    static_cast<SegmentInternalInterface*>(segment)->FillTargetEntry(
        nullptr, &plan, result, offsets.data(), offsets.size(), false, true);
    ASSERT_EQ(mock->take_calls(), 1);
    EXPECT_EQ(result->scanned_remote_bytes(), 0);
    EXPECT_EQ(result->scanned_total_bytes(), 0);
    ASSERT_EQ(result->fields_data_size(), plan.field_ids_.size());
    ASSERT_EQ(result->ids().int_id().data_size(), offsets.size());
    query::Plan search(info.schema);
    search.target_entries_ = plan.field_ids_;
    SearchResult searched;
    searched.seg_offsets_ = offsets;
    searched.distances_.resize(offsets.size());
    segment->TestFillTargetEntry(&search, searched);
    ASSERT_EQ(mock->take_calls(), 2);
    EXPECT_EQ(searched.search_storage_cost_.scanned_remote_bytes, 0);
    EXPECT_EQ(searched.search_storage_cost_.scanned_total_bytes, 0);
    for (size_t i = 0; i < plan.field_ids_.size(); ++i) {
        EXPECT_EQ(searched.output_fields_data_.at(plan.field_ids_[i])
                      ->SerializeAsString(),
                  result->fields_data(i).SerializeAsString());
    }
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_EQ(result->ids().int_id().data(i), offsets[i] * 10000);
        EXPECT_FLOAT_EQ(
            result->fields_data(1).vectors().float_vector().data(i * kVecDim),
            offsets[i]);
        EXPECT_EQ(result->fields_data(2).scalars().int_data().data(i),
                  offsets[i] * 1000);
    }
}

TEST(InternalTakeTest, TryTakeForRetrieve_UsesFieldIdColumns) {
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    SetInternalTake(segment, true, true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.int64_id, info.varchar_id, info.vec_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {3, 1};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, true);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 3);
    ASSERT_EQ(results->ids().int_id().data_size(), 2);
    EXPECT_EQ(results->ids().int_id().data(0), 30000);
    EXPECT_EQ(results->ids().int_id().data(1), 10000);

    auto& int64_data = results->fields_data(0);
    ASSERT_EQ(int64_data.field_id(), info.int64_id.get());
    ASSERT_EQ(int64_data.scalars().long_data().data_size(), 2);
    EXPECT_EQ(int64_data.scalars().long_data().data(0), 30000);
    EXPECT_EQ(int64_data.scalars().long_data().data(1), 10000);

    auto& varchar_data = results->fields_data(1);
    ASSERT_EQ(varchar_data.field_id(), info.varchar_id.get());
    ASSERT_EQ(varchar_data.scalars().string_data().data_size(), 2);
    EXPECT_EQ(varchar_data.scalars().string_data().data(0), "row_3");
    EXPECT_EQ(varchar_data.scalars().string_data().data(1), "row_1");

    auto& vec_data = results->fields_data(2);
    ASSERT_EQ(vec_data.field_id(), info.vec_id.get());
    ASSERT_EQ(vec_data.vectors().dim(), kVecDim);
    ASSERT_EQ(vec_data.vectors().float_vector().data_size(), 2 * kVecDim);
    EXPECT_FLOAT_EQ(vec_data.vectors().float_vector().data(0), 12.0f);
    EXPECT_FLOAT_EQ(vec_data.vectors().float_vector().data(4), 4.0f);
}

TEST(InternalTakeTest, TryTakeForSearch_UsesFieldIdColumns) {
    auto info = BuildInternalSchemaForTake();
    auto table = BuildInternalTakeArrowTable(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    SetInternalTake(segment, true, true);

    auto plan = std::make_unique<query::Plan>(info.schema);
    plan->target_entries_ = {info.int64_id, info.varchar_id, info.vec_id};

    SearchResult results;
    std::vector<int64_t> offsets = {4, 0};
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), offsets.size(), results);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results.output_fields_data_.size(), 3u);
    const auto& vec = results.output_fields_data_.at(info.vec_id)->vectors();
    EXPECT_FLOAT_EQ(vec.float_vector().data(0), 16.0f);

    auto& int64_data = results.output_fields_data_.at(info.int64_id);
    ASSERT_EQ(int64_data->scalars().long_data().data_size(), 2);
    EXPECT_EQ(int64_data->scalars().long_data().data(0), 40000);
    EXPECT_EQ(int64_data->scalars().long_data().data(1), 0);

    auto& varchar_data = results.output_fields_data_.at(info.varchar_id);
    ASSERT_EQ(varchar_data->scalars().string_data().data_size(), 2);
    EXPECT_EQ(varchar_data->scalars().string_data().data(0), "row_4");
    EXPECT_EQ(varchar_data->scalars().string_data().data(1), "row_0");
}

TEST(InternalTakeTest, TryTakeForRetrieve_ResolvesTextOutputField) {
    auto info = BuildInternalSchemaWithTextAndDynamicFields();
    auto table = BuildInternalTakeArrowTableWithTextAndDynamicFields(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.base.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);
    segment->SetTextLobPathForTesting(info.text_id, "/tmp/test_lob");

    auto plan = std::make_unique<query::RetrievePlan>(info.base.schema);
    plan->field_ids_ = {info.base.int64_id, info.text_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {3, 1};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, true);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 2);

    auto& text_data = results->fields_data(1);
    ASSERT_EQ(text_data.field_id(), info.text_id.get());
    ASSERT_EQ(text_data.scalars().string_data().data_size(), 2);
    EXPECT_EQ(text_data.scalars().string_data().data(0), "text_3");
    EXPECT_EQ(text_data.scalars().string_data().data(1), "text_1");
}

TEST(InternalTakeTest, TryTakeForRetrieve_ProjectsDynamicField) {
    auto info = BuildInternalSchemaWithTextAndDynamicFields();
    auto table = BuildInternalTakeArrowTableWithTextAndDynamicFields(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.base.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.base.schema);
    plan->field_ids_ = {info.base.int64_id, info.dynamic_id};
    plan->target_dynamic_fields_ = {"foo"};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {3, 1};

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, true);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 2);

    auto& dynamic_data = results->fields_data(1);
    ASSERT_EQ(dynamic_data.field_id(), info.dynamic_id.get());
    ASSERT_EQ(dynamic_data.scalars().json_data().data_size(), 2);
    EXPECT_EQ(dynamic_data.scalars().json_data().data(0), R"({"foo":3})");
    EXPECT_EQ(dynamic_data.scalars().json_data().data(1), R"({"foo":1})");
}

// A VECTOR_ARRAY column taken from a manifest-backed sealed segment must carry
// the collection-level element type and dim, which the Go reduce and the SDK
// read to decode the rows.
TEST(InternalTakeTest, TryTakeForRetrieve_VectorArraySetsElementTypeAndDim) {
    constexpr int64_t kRows = 3;
    constexpr int kWidth = kVecDim * sizeof(float);
    const FieldId pk_id(100);
    const FieldId vecs_id(101);

    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->AddField(FieldMeta(
        FieldName("pk"), pk_id, DataType::INT64, false, std::nullopt));
    schema->AddField(FieldMeta(FieldName("vecs"),
                               vecs_id,
                               DataType::VECTOR_ARRAY,
                               DataType::VECTOR_FLOAT,
                               kVecDim,
                               knowhere::metric::L2,
                               false,
                               false));
    schema->set_primary_field_id(pk_id);

    auto vector_of = [](int64_t row, int64_t element) {
        std::vector<float> v(kVecDim);
        for (int64_t k = 0; k < kVecDim; ++k) {
            v[k] = static_cast<float>(row * 100 + element * 10 + k);
        }
        return v;
    };

    // Row r of vecs holds r + 1 vectors.
    arrow::Int64Builder pk_builder;
    auto vecs_builder = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        std::make_shared<arrow::FixedSizeBinaryBuilder>(
            arrow::fixed_size_binary(kWidth)));
    auto* vecs_values = static_cast<arrow::FixedSizeBinaryBuilder*>(
        vecs_builder->value_builder());
    for (int64_t row = 0; row < kRows; ++row) {
        ASSERT_TRUE(pk_builder.Append(row).ok());
        ASSERT_TRUE(vecs_builder->Append().ok());
        for (int64_t j = 0; j <= row; ++j) {
            auto v = vector_of(row, j);
            ASSERT_TRUE(
                vecs_values->Append(reinterpret_cast<const uint8_t*>(v.data()))
                    .ok());
        }
    }
    auto table = arrow::Table::Make(
        arrow::schema({
            arrow::field(std::to_string(pk_id.get()), arrow::int64()),
            arrow::field(std::to_string(vecs_id.get()),
                         arrow::list(arrow::fixed_size_binary(kWidth))),
        }),
        {pk_builder.Finish().ValueOrDie(),
         vecs_builder->Finish().ValueOrDie()});

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    SetInternalTake(segment, true, true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {pk_id, vecs_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {2, 0, 2};
    ASSERT_TRUE(segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, true));
    ASSERT_EQ(results->fields_data_size(), 2);

    const auto& vecs = results->fields_data(1);
    ASSERT_EQ(vecs.field_id(), vecs_id.get());
    ASSERT_EQ(vecs.type(), proto::schema::DataType::ArrayOfVector);
    EXPECT_EQ(vecs.vectors().dim(), kVecDim);
    const auto& vector_array = vecs.vectors().vector_array();
    EXPECT_EQ(vector_array.element_type(),
              proto::schema::DataType::FloatVector);
    EXPECT_EQ(vector_array.dim(), kVecDim);
    ASSERT_EQ(vector_array.data_size(), offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        SCOPED_TRACE(i);
        const auto& row = vector_array.data(i);
        EXPECT_EQ(row.dim(), kVecDim);
        ASSERT_EQ(row.float_vector().data_size(), (offsets[i] + 1) * kVecDim);
        for (int64_t j = 0; j <= offsets[i]; ++j) {
            auto expected = vector_of(offsets[i], j);
            for (int64_t k = 0; k < kVecDim; ++k) {
                EXPECT_FLOAT_EQ(row.float_vector().data(j * kVecDim + k),
                                expected[k]);
            }
        }
        EXPECT_EQ(row.valid_data_size(), 0);
    }
}

TEST(InternalTakeTest, TryTakeForSearch_ResolvesTextOutputField) {
    auto info = BuildInternalSchemaWithTextAndDynamicFields();
    auto table = BuildInternalTakeArrowTableWithTextAndDynamicFields(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.base.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);
    segment->SetTextLobPathForTesting(info.text_id, "/tmp/test_lob");

    auto plan = std::make_unique<query::Plan>(info.base.schema);
    plan->target_entries_ = {info.base.int64_id, info.text_id};

    SearchResult results;
    std::vector<int64_t> offsets = {4, 0};
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), offsets.size(), results);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results.output_fields_data_.size(), 2u);

    auto& int64_data = results.output_fields_data_.at(info.base.int64_id);
    ASSERT_EQ(int64_data->scalars().long_data().data_size(), 2);
    EXPECT_EQ(int64_data->scalars().long_data().data(0), 40000);
    EXPECT_EQ(int64_data->scalars().long_data().data(1), 0);

    auto& text_data = results.output_fields_data_.at(info.text_id);
    ASSERT_EQ(text_data->scalars().string_data().data_size(), 2);
    EXPECT_EQ(text_data->scalars().string_data().data(0), "text_4");
    EXPECT_EQ(text_data->scalars().string_data().data(1), "text_0");
}

TEST(InternalTakeTest, TryTakeForSearch_ProjectsDynamicField) {
    auto info = BuildInternalSchemaWithTextAndDynamicFields();
    auto table = BuildInternalTakeArrowTableWithTextAndDynamicFields(info);
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.base.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(info.base.schema);
    plan->target_entries_ = {info.base.int64_id, info.dynamic_id};
    plan->target_dynamic_fields_ = {"foo"};

    SearchResult results;
    std::vector<int64_t> offsets = {4, 0};
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), offsets.size(), results);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results.output_fields_data_.size(), 2u);

    auto& int64_data = results.output_fields_data_.at(info.base.int64_id);
    ASSERT_EQ(int64_data->scalars().long_data().data_size(), 2);
    EXPECT_EQ(int64_data->scalars().long_data().data(0), 40000);
    EXPECT_EQ(int64_data->scalars().long_data().data(1), 0);

    auto& dynamic_data = results.output_fields_data_.at(info.dynamic_id);
    ASSERT_EQ(dynamic_data->scalars().json_data().data_size(), 2);
    EXPECT_EQ(dynamic_data->scalars().json_data().data(0), R"({"foo":4})");
    EXPECT_EQ(dynamic_data->scalars().json_data().data(1), R"({"foo":0})");
}

TEST(InternalTakeTest, NullableDynamicProjectionPreservesRows) {
    for (bool external : {false, true}) {
        auto info = BuildInternalSchemaWithTextAndDynamicFields();
        if (external) {
            info.base.schema->set_external_source("s3://bucket/snapshot");
            info.base.schema->set_external_spec(R"({"format":"milvus-table"})");
        }
        auto table =
            BuildInternalTakeArrowTableWithTextAndDynamicFields(info, true);
        SegmentSealedUPtr holder;
        auto* segment = CreateExternalSegment(holder, info.base.schema);
        segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
        segment->SetUseTakeForOutputForTesting(true);
        // Include repeated and reordered null rows to exercise result_mapping.
        std::vector<int64_t> offsets = {1, 3, 1, 0};
        for (bool project : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "external=" << external << " project=" << project);
            auto check = [&](const DataArray& data) {
                ASSERT_EQ(data.scalars().json_data().data_size(), 4);
                const auto& validity = GetFieldDataRowValidData(data);
                ASSERT_EQ(validity.size(), 4);
                EXPECT_FALSE(validity[0]);
                EXPECT_TRUE(validity[1]);
                EXPECT_FALSE(validity[2]);
                EXPECT_TRUE(validity[3]);
                EXPECT_TRUE(data.scalars().json_data().data(0).empty());
                EXPECT_TRUE(data.scalars().json_data().data(2).empty());
                EXPECT_EQ(data.scalars().json_data().data(1),
                          project ? R"({"foo":3})" : R"({"foo":3,"bar":true})");
                EXPECT_EQ(data.scalars().json_data().data(3),
                          project ? R"({"foo":0})" : R"({"foo":0,"bar":true})");
            };
            auto retrieve =
                std::make_unique<query::RetrievePlan>(info.base.schema);
            retrieve->field_ids_ = {info.dynamic_id};
            if (project) {
                retrieve->target_dynamic_fields_ = {"foo"};
            }
            auto result = std::make_unique<proto::segcore::RetrieveResults>();
            ASSERT_TRUE(segment->TryTakeForRetrieve(retrieve.get(),
                                                    result,
                                                    offsets.data(),
                                                    offsets.size(),
                                                    false,
                                                    false));
            ASSERT_EQ(result->fields_data_size(), 1);
            check(result->fields_data(0));
            auto search = std::make_unique<query::Plan>(info.base.schema);
            search->target_entries_ = {info.dynamic_id};
            if (project) {
                search->target_dynamic_fields_ = {"foo"};
            }
            SearchResult search_result;
            ASSERT_TRUE(segment->TestTryTakeForSearch(
                search.get(), offsets.data(), offsets.size(), search_result));
            check(*search_result.output_fields_data_.at(info.dynamic_id));
        }
    }
}

// ---------- TryTakeForRetrieve: error & edge-case paths ----------

// take() returns error → fallback
TEST(ExternalTakeTest, TryTakeForRetrieve_TakeFailure) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<ErrorMockTakeReader>());
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
}

// Returned table missing expected column → fallback
TEST(ExternalTakeTest, TryTakeForRetrieve_ColumnNotFound) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();

    // Table with only int64_col; varchar_col is missing
    arrow::Int64Builder b;
    for (int i = 0; i < kTestRows; i++) EXPECT_TRUE(b.Append(i * 10000).ok());
    auto arr = b.Finish().ValueOrDie();
    auto partial_table = arrow::Table::Make(
        arrow::schema({arrow::field("int64_col", arrow::int64())}), {arr});

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(
        std::make_unique<MockTakeReader>(partial_table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id, varchar_id};  // varchar_col not in table

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
    EXPECT_EQ(results->fields_data_size(), 0);
}

// size == 0 → early return false
TEST(ExternalTakeTest, TryTakeForRetrieve_EmptySize) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, nullptr, 0, false, false);
    EXPECT_FALSE(ok);
}

// Virtual PK generation + fill_ids
TEST(ExternalTakeTest, TryTakeForRetrieve_VirtualPK_FillIds) {
    auto [schema, pk_id, int32_id, varchar_id, vec_id] =
        BuildExternalSchemaWithVirtualPK();
    auto table = BuildVirtualPKTestTable();
    constexpr int64_t kSegId = 42;
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema, kSegId);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {pk_id, int32_id, varchar_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 3};
    int64_t size = offsets.size();

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), size, false, true);
    ASSERT_TRUE(ok);

    // Virtual PK should be in fields_data (ignore_non_pk=false)
    bool found_pk = false;
    for (int i = 0; i < results->fields_data_size(); i++) {
        if (results->fields_data(i).field_id() == pk_id.get()) {
            found_pk = true;
            auto& pk_data = results->fields_data(i);
            ASSERT_EQ(pk_data.scalars().long_data().data_size(), size);
            EXPECT_EQ(pk_data.scalars().long_data().data(0),
                      GetVirtualPK(kSegId, 0));
            EXPECT_EQ(pk_data.scalars().long_data().data(1),
                      GetVirtualPK(kSegId, 3));
        }
    }
    EXPECT_TRUE(found_pk);

    // fill_ids=true: ids should be populated
    ASSERT_EQ(results->ids().int_id().data_size(), size);
    EXPECT_EQ(results->ids().int_id().data(0), GetVirtualPK(kSegId, 0));
    EXPECT_EQ(results->ids().int_id().data(1), GetVirtualPK(kSegId, 3));

    // External fields should also be present
    bool found_int32 = false;
    for (int i = 0; i < results->fields_data_size(); i++) {
        if (results->fields_data(i).field_id() == int32_id.get()) {
            found_int32 = true;
            EXPECT_EQ(results->fields_data(i).scalars().int_data().data(0), 0);
            EXPECT_EQ(results->fields_data(i).scalars().int_data().data(1),
                      3000);
        }
    }
    EXPECT_TRUE(found_int32);
}

TEST(ExternalTakeTest, TryTakeForRetrieve_FunctionOutputStoredColumn) {
    auto info = BuildFunctionOutputExternalInfo();

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(info.table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(info.schema);
    plan->field_ids_ = {info.output_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {1, 3};
    auto ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);

    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);
    const auto& data = results->fields_data(0);
    EXPECT_EQ(data.field_id(), info.output_id.get());
    ASSERT_EQ(data.scalars().long_data().data_size(), 2);
    EXPECT_EQ(data.scalars().long_data().data(0), 20);
    EXPECT_EQ(data.scalars().long_data().data(1), 40);
}

// ignore_non_pk=true with external PK: PK taken but not added to fields_data
// (by design: !ignore_non_pk guard prevents AddAllocated for external PK).
// With virtual PK + ignore_non_pk, the PK is generated and fill_ids populates ids.
TEST(ExternalTakeTest, TryTakeForRetrieve_IgnoreNonPK_VirtualPK) {
    auto [schema, pk_id, int32_id, varchar_id, vec_id] =
        BuildExternalSchemaWithVirtualPK();
    auto table = BuildVirtualPKTestTable();
    constexpr int64_t kSegId = 7;
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema, kSegId);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {pk_id, int32_id, varchar_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {1, 4};
    int64_t size = offsets.size();

    // ignore_non_pk=true, fill_ids=true
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), size, true, true);
    // Virtual PK (non-external) + ignore_non_pk → take_field_ids empty → false
    // Because all external fields are skipped (ignore_non_pk && !is_pk_field)
    // and PK itself is non-external → also skipped in take collection
    EXPECT_FALSE(ok);
}

// Duplicate offsets: dedup + result_mapping
TEST(ExternalTakeTest, TryTakeForRetrieve_DuplicateOffsets) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    // Offsets with duplicates: [2, 0, 2]
    std::vector<int64_t> offsets = {2, 0, 2};
    int64_t size = offsets.size();

    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), size, false, false);
    ASSERT_TRUE(ok);

    ASSERT_EQ(results->fields_data_size(), 1);
    auto& data = results->fields_data(0);
    ASSERT_EQ(data.scalars().long_data().data_size(), 3);
    // Expected: values at offsets 2, 0, 2 → 20000, 0, 20000
    EXPECT_EQ(data.scalars().long_data().data(0), 20000);
    EXPECT_EQ(data.scalars().long_data().data(1), 0);
    EXPECT_EQ(data.scalars().long_data().data(2), 20000);
}

// Unsupported data type (ARRAY) → clears results, returns false
TEST(ExternalTakeTest, TryTakeForRetrieve_UnsupportedType) {
    auto [schema, int64_id, array_id] = BuildExternalSchemaWithArray();
    auto table = BuildTableWithArrayColumn();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id, array_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
    // Results should be cleared
    EXPECT_EQ(results->fields_data_size(), 0);
}

// ---------- TryTakeForSearch: error & edge-case paths ----------

// Null reader → returns false
TEST(ExternalTakeTest, TryTakeForSearch_NullReader) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    // reader_ is null by default

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
}

// take() failure → returns false
TEST(ExternalTakeTest, TryTakeForSearch_TakeFailure) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<ErrorMockTakeReader>());
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
}

// Column not found in search take result → returns false
TEST(ExternalTakeTest, TryTakeForSearch_ColumnNotFound) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();

    // Table with only int64_col
    arrow::Int64Builder b;
    for (int i = 0; i < kTestRows; i++) EXPECT_TRUE(b.Append(i).ok());
    auto arr = b.Finish().ValueOrDie();
    auto partial_table = arrow::Table::Make(
        arrow::schema({arrow::field("int64_col", arrow::int64())}), {arr});

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    auto reader = std::make_unique<MockTakeReader>(partial_table);
    auto* mock = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id, varchar_id};  // varchar_col missing

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
    EXPECT_EQ(mock->take_calls(), 1);
    EXPECT_TRUE(results.output_fields_data_.empty());

    results.output_fields_data_[bool_id] = std::make_unique<DataArray>();
    auto* existing = results.output_fields_data_.at(bool_id).get();
    EXPECT_FALSE(
        segment->TestTryTakeForSearch(plan.get(), &offset, 1, results));
    ASSERT_EQ(results.output_fields_data_.size(), 1);
    EXPECT_EQ(results.output_fields_data_.at(bool_id).get(), existing);
}

// No external fields in target_entries → returns false
TEST(ExternalTakeTest, TryTakeForSearch_EmptyTargetEntries) {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);
    schema->set_external_source("s3://test-bucket/data");
    schema->set_external_spec(R"({"format":"parquet"})");
    // pk has no external_field_mapping → is_external_field() false

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {pk_id};  // not external

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
}

// Non-external collection → returns false
TEST(ExternalTakeTest, TryTakeForSearch_FallbackNonExternal) {
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {pk_id};

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
}

// Segment-local result size does not make a second policy decision. The
// request gate is the only result-count policy input.
TEST(ExternalTakeTest, TryTakeForSearch_LargeSegmentUsesRequestGate) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};
    plan->take_for_output_allowed_ = true;

    SearchResult results;
    std::vector<int64_t> offsets(10001, 0);
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), 10001, results);
    EXPECT_TRUE(ok);
    auto& field_data = results.output_fields_data_.at(int64_id);
    EXPECT_EQ(field_data->scalars().long_data().data_size(), offsets.size());
}

// Unsupported data type (ARRAY) in search → clears results, returns false
TEST(ExternalTakeTest, TryTakeForSearch_UnsupportedType) {
    auto [schema, int64_id, array_id] = BuildExternalSchemaWithArray();
    auto table = BuildTableWithArrayColumn();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id, array_id};

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
    EXPECT_TRUE(results.output_fields_data_.empty());
}

// ---------- Access mode and request gate tests ----------

// use_take_for_output=false: TryTakeForRetrieve returns false
TEST(ExternalTakeAccessMode, RetrieveDisabledReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(false);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
}

// use_take_for_output=true: TryTakeForRetrieve proceeds with take
TEST(ExternalTakeAccessMode, RetrieveEnabledUsesTake) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2, 3, 4};
    int64_t size = offsets.size();
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), size, false, false);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results->fields_data_size(), 1);
    EXPECT_EQ(results->fields_data(0).scalars().long_data().data_size(), size);
}

TEST(ExternalTakeAccessMode, RetrieveRequestGateDisabledReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {int64_id};
    plan->take_for_output_allowed_ = false;

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    int64_t offset = 0;
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, &offset, 1, false, false);
    EXPECT_FALSE(ok);
    EXPECT_EQ(results->fields_data_size(), 0);
}

TEST(ExternalTakeAccessMode, RequestGateDisabledFallsBackForExternalText) {
    auto info = BuildExternalSchema();
    auto text_id = FieldId(109);
    info.schema->AddField(FieldMeta(FieldName("text_col"),
                                    text_id,
                                    DataType::TEXT,
                                    65535,
                                    true,
                                    std::nullopt,
                                    "text_col"));

    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, info.schema);
    segment->SetUseTakeForOutputForTesting(true);
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append("external text 0").ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append("external text 2").ok());
    LoadColumnForTesting(
        segment, info.schema, text_id, builder.Finish().ValueOrDie());

    auto retrieve_plan = std::make_unique<query::RetrievePlan>(info.schema);
    retrieve_plan->field_ids_ = {text_id};
    retrieve_plan->take_for_output_allowed_ = false;

    auto retrieve_results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};
    static_cast<SegmentInternalInterface*>(segment)->FillTargetEntry(
        nullptr,
        retrieve_plan.get(),
        retrieve_results,
        offsets.data(),
        offsets.size(),
        false,
        false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    const auto& retrieved = retrieve_results->fields_data(0);
    EXPECT_EQ(retrieved.field_id(), text_id.get());
    const auto& retrieve_valid = GetFieldDataRowValidData(retrieved);
    ASSERT_EQ(retrieve_valid.size(), offsets.size());
    EXPECT_TRUE(retrieve_valid[0]);
    EXPECT_FALSE(retrieve_valid[1]);
    EXPECT_TRUE(retrieve_valid[2]);
    const auto& retrieve_text = retrieved.scalars().string_data().data();
    ASSERT_EQ(retrieve_text.size(), offsets.size());
    EXPECT_EQ(retrieve_text[0], "external text 0");
    EXPECT_TRUE(retrieve_text[1].empty());
    EXPECT_EQ(retrieve_text[2], "external text 2");

    auto search_plan = std::make_unique<query::Plan>(info.schema);
    search_plan->target_entries_ = {text_id};
    search_plan->take_for_output_allowed_ = false;
    SearchResult search_results;
    search_results.seg_offsets_ = offsets;
    search_results.distances_.resize(offsets.size());
    segment->TestFillTargetEntry(search_plan.get(), search_results);

    const auto& searched = *search_results.output_fields_data_.at(text_id);
    const auto& search_valid = GetFieldDataRowValidData(searched);
    ASSERT_EQ(search_valid.size(), offsets.size());
    EXPECT_TRUE(search_valid[0]);
    EXPECT_FALSE(search_valid[1]);
    EXPECT_TRUE(search_valid[2]);
    const auto& search_text = searched.scalars().string_data().data();
    ASSERT_EQ(search_text.size(), offsets.size());
    EXPECT_EQ(search_text[0], "external text 0");
    EXPECT_TRUE(search_text[1].empty());
    EXPECT_EQ(search_text[2], "external text 2");
}

TEST(ExternalTakeAccessMode, RetrieveRejectRemoteVectorOutputReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->field_ids_ = {vec_id};

    ScopedRejectRemoteVectorOutput scoped_config(true);

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::vector<int64_t> offsets = {0, 1, 2};
    bool ok = segment->TryTakeForRetrieve(
        plan.get(), results, offsets.data(), offsets.size(), false, false);
    EXPECT_FALSE(ok);
    EXPECT_EQ(results->fields_data_size(), 0);
}

// use_take_for_output=false: TryTakeForSearch returns false
TEST(ExternalTakeAccessMode, SearchDisabledReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(false);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
}

// use_take_for_output=true: TryTakeForSearch proceeds with take
TEST(ExternalTakeAccessMode, SearchEnabledUsesTake) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};

    SearchResult results;
    std::vector<int64_t> offsets = {0, 2, 4};
    int64_t size = offsets.size();
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), size, results);
    ASSERT_TRUE(ok);
    ASSERT_EQ(results.output_fields_data_.size(), 1u);
    auto& int64_arr = results.output_fields_data_.at(int64_id);
    ASSERT_EQ(int64_arr->scalars().long_data().data_size(), size);
    EXPECT_EQ(int64_arr->scalars().long_data().data(0), 0);
    EXPECT_EQ(int64_arr->scalars().long_data().data(1), 20000);
    EXPECT_EQ(int64_arr->scalars().long_data().data(2), 40000);
}

TEST(ExternalTakeAccessMode, SearchRequestGateDisabledReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {int64_id};
    plan->take_for_output_allowed_ = false;

    SearchResult results;
    int64_t offset = 0;
    bool ok = segment->TestTryTakeForSearch(plan.get(), &offset, 1, results);
    EXPECT_FALSE(ok);
    EXPECT_TRUE(results.output_fields_data_.empty());
}

TEST(ExternalTakeAccessMode, SearchRejectRemoteVectorOutputReturnsFalse) {
    auto [schema,
          bool_id,
          int8_id,
          int16_id,
          int32_id,
          int64_id,
          float_id,
          double_id,
          varchar_id,
          vec_id] = BuildExternalSchema();
    auto table = BuildTestArrowTable();
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    segment->SetReaderForTesting(std::make_unique<MockTakeReader>(table));
    segment->SetUseTakeForOutputForTesting(true);

    auto plan = std::make_unique<query::Plan>(schema);
    plan->target_entries_ = {vec_id};

    ScopedRejectRemoteVectorOutput scoped_config(true);

    SearchResult results;
    std::vector<int64_t> offsets = {0, 2, 4};
    bool ok = segment->TestTryTakeForSearch(
        plan.get(), offsets.data(), offsets.size(), results);
    EXPECT_FALSE(ok);
    EXPECT_TRUE(results.output_fields_data_.empty());
}

// NormalizeVectorArraysToFixedSizeBinary tests are skipped in this file
// because storage/Util.cpp requires additional runtime initialization that
// the standalone test binary does not provide.
// The LIST/FixedSizeList/passthrough/error paths are covered by the
// integration test that exercises GetFieldDatasFromManifest end-to-end.

// ============================================================
// Tests for GetExternalColumnNames
// ============================================================

TEST(SchemaExternalColumns, ExternalCollectionReturnsExternalFieldNames) {
    auto schema = std::make_shared<Schema>();
    // System fields without external_field mapping
    schema->AddField(FieldMeta(FieldName("__virtual_pk__"),
                               FieldId(1),
                               DataType::INT64,
                               false,
                               std::nullopt));
    schema->AddField(FieldMeta(
        FieldName("RowID"), FieldId(0), DataType::INT64, false, std::nullopt));
    // User fields with external_field mapping
    schema->AddField(FieldMeta(FieldName("pk"),
                               FieldId(100),
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "pk"));
    schema->AddField(FieldMeta(FieldName("label"),
                               FieldId(101),
                               DataType::VARCHAR,
                               256,
                               false,
                               std::nullopt,
                               "label"));
    schema->AddField(FieldMeta(FieldName("vector"),
                               FieldId(102),
                               DataType::VECTOR_FLOAT,
                               4,
                               knowhere::metric::L2,
                               false,
                               std::nullopt,
                               "float32_vector"));
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_NE(columns, nullptr);
    ASSERT_EQ(columns->size(), 3);
    EXPECT_EQ((*columns)[0], "pk");
    EXPECT_EQ((*columns)[1], "label");
    EXPECT_EQ((*columns)[2], "float32_vector");
}

TEST(SchemaExternalColumns, ExternalCollectionPreservesFieldOrder) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(FieldName("c"),
                               FieldId(102),
                               DataType::FLOAT,
                               false,
                               std::nullopt,
                               "col_c"));
    schema->AddField(FieldMeta(FieldName("a"),
                               FieldId(100),
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "col_a"));
    schema->AddField(FieldMeta(FieldName("b"),
                               FieldId(101),
                               DataType::DOUBLE,
                               false,
                               std::nullopt,
                               "col_b"));
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_EQ(columns->size(), 3);
    // Should follow field_ids_ insertion order
    EXPECT_EQ((*columns)[0], "col_c");
    EXPECT_EQ((*columns)[1], "col_a");
    EXPECT_EQ((*columns)[2], "col_b");
}

TEST(SchemaExternalColumns, NonExternalCollectionReturnsEmpty) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt));
    schema->AddField(FieldMeta(
        FieldName("data"), FieldId(101), DataType::FLOAT, false, std::nullopt));
    // No external_source set → not external collection

    auto columns = schema->GetExternalColumnNames();
    ASSERT_NE(columns, nullptr);
    EXPECT_TRUE(columns->empty());
}

TEST(SchemaExternalColumns, MixedFieldsSkipsSystemFields) {
    auto schema = std::make_shared<Schema>();
    // System fields (no external_field)
    schema->AddField(FieldMeta(
        FieldName("RowID"), FieldId(0), DataType::INT64, false, std::nullopt));
    schema->AddField(FieldMeta(FieldName("Timestamp"),
                               FieldId(1),
                               DataType::INT64,
                               false,
                               std::nullopt));
    // External fields
    schema->AddField(FieldMeta(FieldName("id"),
                               FieldId(100),
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "ext_id"));
    schema->AddField(FieldMeta(FieldName("vec"),
                               FieldId(101),
                               DataType::VECTOR_FLOAT,
                               8,
                               knowhere::metric::L2,
                               false,
                               std::nullopt,
                               "ext_vec"));
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_EQ(columns->size(), 2);
    EXPECT_EQ((*columns)[0], "ext_id");
    EXPECT_EQ((*columns)[1], "ext_vec");
}

TEST(SchemaExternalColumns, SingleFieldCollection) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(FieldName("data"),
                               FieldId(100),
                               DataType::VARCHAR,
                               1024,
                               false,
                               std::nullopt,
                               "raw_data"));
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_EQ(columns->size(), 1);
    EXPECT_EQ((*columns)[0], "raw_data");
}

TEST(SchemaExternalColumns, EmptySchemaReturnsEmpty) {
    auto schema = std::make_shared<Schema>();
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_NE(columns, nullptr);
    EXPECT_TRUE(columns->empty());
}

TEST(SchemaExternalColumns, ResolveColumnFieldIdConsistency) {
    // Verify GetExternalColumnNames returns names that ResolveColumnFieldId can resolve
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(FieldName("pk"),
                               FieldId(100),
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "parquet_pk"));
    schema->AddField(FieldMeta(FieldName("vec"),
                               FieldId(101),
                               DataType::VECTOR_FLOAT,
                               4,
                               knowhere::metric::L2,
                               false,
                               std::nullopt,
                               "parquet_vec"));
    schema->set_external_source("s3://bucket/data");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_EQ(columns->size(), 2);

    // Each column name should resolve to the correct FieldId
    EXPECT_EQ(schema->ResolveColumnFieldId((*columns)[0]), FieldId(100));
    EXPECT_EQ(schema->ResolveColumnFieldId((*columns)[1]), FieldId(101));
}

TEST(SchemaExternalColumns, MilvusTableUsesFieldIdPhysicalColumns) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(FieldName("target_pk"),
                               FieldId(100),
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "source_pk"));
    schema->AddField(FieldMeta(FieldName("vector"),
                               FieldId(101),
                               DataType::VECTOR_FLOAT,
                               4,
                               knowhere::metric::L2,
                               false,
                               std::nullopt,
                               "source_vector"));
    schema->AddField(FieldMeta(FieldName("__virtual_pk__"),
                               FieldId(102),
                               DataType::INT64,
                               false,
                               std::nullopt));
    schema->set_external_source("s3://bucket/snapshot");
    schema->set_external_spec(R"({"format":"milvus-table"})");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_NE(columns, nullptr);
    ASSERT_EQ(columns->size(), 2);
    EXPECT_EQ((*columns)[0], "100");
    EXPECT_EQ((*columns)[1], "101");
    EXPECT_EQ(schema->ResolveColumnFieldId("100"), FieldId(100));
    EXPECT_EQ(schema->ResolveColumnFieldId("101"), FieldId(101));
    EXPECT_EQ(schema->GetPhysicalColumnName(FieldId(100)), "100");
}

TEST(SchemaExternalColumns, MilvusTableSeparatesSourceAndStoredFields) {
    auto schema = std::make_shared<Schema>();
    auto source_field_id = FieldId(100);
    auto function_output_id = FieldId(201);
    schema->AddField(FieldMeta(FieldName("target_pk"),
                               source_field_id,
                               DataType::INT64,
                               false,
                               std::nullopt,
                               "source_pk"));
    schema->AddField(FieldMeta(FieldName("bm25"),
                               function_output_id,
                               DataType::INT64,
                               false,
                               std::nullopt));
    schema->add_function_output_field_id(function_output_id);
    schema->set_external_source("s3://bucket/snapshot");
    schema->set_external_spec(R"({"format":"milvus-table"})");

    EXPECT_TRUE(schema->IsExternalDataField(source_field_id));
    EXPECT_FALSE(schema->IsExternalDataField(function_output_id));
    EXPECT_TRUE(schema->IsExternalManifestStoredField(source_field_id));
    EXPECT_TRUE(schema->IsExternalManifestStoredField(function_output_id));
    EXPECT_EQ(schema->GetPhysicalColumnName(source_field_id), "100");
    EXPECT_EQ(schema->GetPhysicalColumnName(function_output_id), "201");

    auto columns = schema->GetExternalColumnNames();
    ASSERT_NE(columns, nullptr);
    ASSERT_EQ(columns->size(), 2);
    EXPECT_EQ((*columns)[0], "100");
    EXPECT_EQ((*columns)[1], "201");
}

// ---------------------------------------------------------------------------
// InjectExternalSpecProperties allowlist tests (Layer 3 defense-in-depth).
// The Go side (pkg/util/externalspec) is the primary filter; these tests
// verify that even if a caller bypasses Go validation, the C++ side drops
// any non-allowlisted extfs key from external_spec instead of forwarding
// it to milvus-storage.
// ---------------------------------------------------------------------------

static void
ExpectServerIdentityDenied(const std::string& source, const std::string& spec) {
    milvus_storage::api::Properties props;
    try {
        InjectExternalSpecProperties(props, 42, source, spec);
        ADD_FAILURE() << "expected the server identity to be denied";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_NE(std::string(e.what()).find("require a credential broker"),
                  std::string::npos)
            << e.what();
    }
}

// Declared before every test that changes the setting, so with the default
// test order it sees the initial value: until startup publishes the policy,
// use_iam without a Broker is denied.
TEST(InjectExtfsAllowlist, ServerIdentityDeniedBeforePolicyIsPublished) {
    ExpectServerIdentityDenied("s3://bucket/path",
                               nlohmann::json{{"format", "parquet"},
                                              {"extfs",
                                               {{"cloud_provider", "aws"},
                                                {"region", "us-west-2"},
                                                {"use_iam", "true"}}}}
                                   .dump());
}

// use_iam, role_arn and a GCP target without a Broker read with the process's
// own cloud identity, which is denied by default. Tests of those modes enable
// it for their scope.
class ServerIdentityAllowedScope {
 public:
    ServerIdentityAllowedScope() {
        SetExternalServerIdentityAllowed(true);
    }
    ~ServerIdentityAllowedScope() {
        SetExternalServerIdentityAllowed(false);
    }
    ServerIdentityAllowedScope(const ServerIdentityAllowedScope&) = delete;
    ServerIdentityAllowedScope&
    operator=(const ServerIdentityAllowedScope&) = delete;
};

TEST(InjectExtfsAllowlist, AllowlistedKeyIsApplied) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec = R"({
        "format": "parquet",
        "extfs": {
            "region": "us-west-2",
            "use_ssl": "true"
        }
    })";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/bucket/key", spec);

    // Layer 0 zero-initializes every field; Layer 2 overwrites the two
    // spec-provided keys. Verify the values land, not just presence
    // (presence alone would be trivially satisfied by Layer 0).
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-west-2");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_ssl")), "true");
}

TEST(InjectExtfsAllowlist, EndpointURLSelectsExplicitEndpointMode) {
    struct Case {
        std::string endpoint_url;
        std::string expected_address;
        std::string expected_use_ssl;
    };
    std::vector<Case> cases = {
        {"http://rook-ceph-rgw.storage.svc:80",
         "http://rook-ceph-rgw.storage.svc:80",
         "false"},
        {"HTTPS://s3.example.com/", "https://s3.example.com", "true"},
    };

    for (const auto& c : cases) {
        milvus_storage::api::Properties props;
        const int64_t coll_id = 42;
        std::string spec =
            R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","cloud_provider":"aws","region":"us-west-2","endpoint_url":")" +
            c.endpoint_url + R"("}})";

        ::InjectExternalSpecProperties(
            props, coll_id, "s3://my-bucket/object", spec);

        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
                  c.expected_address);
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
                  "my-bucket");
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_ssl")),
                  c.expected_use_ssl);
        // endpoint_url is a public alias for address, not a milvus-storage
        // property. It must never be forwarded under the extfs namespace.
        EXPECT_EQ(props.count("extfs.42.endpoint_url"), 0u);
    }
}

TEST(InjectExtfsAllowlist, ExplicitBucketMustMatchResolvedSource) {
    for (const auto* source :
         {"s3://events/key",
          "s3://events?query/part",
          "s3://events#fragment",
          "s3://s3.amazonaws.com/events/key",
          "s3://s3.amazonaws.com/%65vents/key",
          "s3://s3.amazonaws.com/events%2Fkey",
          "gs://storage.googleapis.com/events%2D2026/key"}) {
        SCOPED_TRACE(source);
        const std::string expected_bucket =
            std::string(source).find("2026") != std::string::npos
                ? "events-2026"
                : "events";
        nlohmann::json spec = {
            {"extfs",
             {{"cloud_provider",
               std::string(source).rfind("gs://", 0) == 0 ? "gcp" : "aws"},
              {"region", "us-west-2"}}}};
        for (bool explicit_bucket : {false, true}) {
            auto candidate = spec;
            if (explicit_bucket) {
                candidate["extfs"]["bucket_name"] = expected_bucket;
            }
            milvus_storage::api::Properties props;
            InjectExternalSpecProperties(props, 42, source, candidate.dump());
            EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
                      expected_bucket);
            if (std::string(source).find("amazonaws.com") !=
                    std::string::npos ||
                std::string(source).find("googleapis.com") !=
                    std::string::npos) {
                auto config = milvus_storage::FilesystemCache::resolve_config(
                    props, source);
                ASSERT_TRUE(config.ok()) << config.status();
                EXPECT_EQ(config->bucket_name, expected_bucket);
            }
        }
        spec["extfs"]["bucket_name"] = "archive";
        milvus_storage::api::Properties props;
        try {
            InjectExternalSpecProperties(props, 42, source, spec.dump());
            FAIL() << "expected bucket mismatch";
        } catch (const milvus::SegcoreError& error) {
            const std::string message = error.what();
            EXPECT_NE(message.find("extfs.bucket_name must match the bucket in "
                                   "external_source"),
                      std::string::npos);
            EXPECT_EQ(message.find(source), std::string::npos);
        }
    }
}

TEST(InjectExtfsAllowlist, EndpointURLRejectsExplicitBucket) {
    for (const auto& bucket :
         nlohmann::json::array({"events", "archive", "", nullptr})) {
        nlohmann::json spec = {
            {"extfs",
             {{"endpoint_url", "http://ceph:80"}, {"bucket_name", bucket}}}};
        milvus_storage::api::Properties props;
        EXPECT_THROW(InjectExternalSpecProperties(
                         props, 42, "s3://events/key", spec.dump()),
                     milvus::SegcoreError);
    }
}

TEST(InjectExtfsAllowlist, EndpointURLRejectsFragments) {
    const std::vector<std::string> endpoint_urls = {
        "http://host#", "http://host/#", "http://host#fragment"};

    for (const auto& endpoint_url : endpoint_urls) {
        SCOPED_TRACE(endpoint_url);
        milvus_storage::api::Properties props;
        std::string spec = R"({"format":"parquet","extfs":{"endpoint_url":")" +
                           endpoint_url + R"("}})";

        EXPECT_THROW(::InjectExternalSpecProperties(
                         props, 42, "s3://my-bucket/object", spec),
                     milvus::SegcoreError);
    }
}

TEST(InjectExtfsAllowlist, EndpointURLErrorsRedactRawValue) {
    const std::string marker = "endpoint-credential-marker";
    const std::vector<std::string> endpoint_urls = {
        marker, "ftp://" + marker, "http://user:" + marker + "@host"};

    for (const auto& endpoint_url : endpoint_urls) {
        SCOPED_TRACE(endpoint_url);
        milvus_storage::api::Properties props;
        std::string spec = R"({"format":"parquet","extfs":{"endpoint_url":")" +
                           endpoint_url + R"("}})";

        try {
            ::InjectExternalSpecProperties(
                props, 42, "s3://my-bucket/object", spec);
            FAIL() << "expected invalid endpoint URL to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(std::string(error.what()).find(marker),
                      std::string::npos);
        }
    }
}

TEST(InjectExtfsAllowlist, EndpointURLRejectsEndpointFormSource) {
    milvus_storage::api::Properties props;
    std::string spec =
        R"({"format":"parquet","extfs":{"endpoint_url":"http://rook-ceph-rgw:80"}})";

    EXPECT_THROW(::InjectExternalSpecProperties(
                     props, 42, "s3://localhost:9000/my-bucket/object", spec),
                 milvus::SegcoreError);
}

TEST(InjectExtfsAllowlist, UnknownKeyIsDropped) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    // "http_proxy" and "ld_preload" are NOT in the allowlist. A Go-side
    // bypass that manages to land either one here MUST be dropped.
    std::string spec = R"({
        "format": "parquet",
        "extfs": {
            "region": "us-west-2",
            "http_proxy": "http://evil.example.com:3128",
            "ld_preload": "/tmp/malicious.so"
        }
    })";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/bucket/key", spec);

    // Allowed key landed with the spec-provided value.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-west-2");
    // Dropped keys must not exist under the extfs namespace at all — Layer 0
    // only zero-initializes the 14 known fields, so these attacker-supplied
    // keys should not show up even as empty strings.
    EXPECT_EQ(props.count("extfs.42.http_proxy"), 0u);
    EXPECT_EQ(props.count("extfs.42.ld_preload"), 0u);
}

TEST(InjectExtfsAllowlist, CaseSensitiveAllowlist) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    // The allowlist is case-sensitive — an attacker cannot smuggle a secret
    // key by changing case. A case variant of an allowlisted key fails the
    // request, as Go's extfs allowlist check (ParseExternalSpec) does.
    std::string spec = R"({
        "format": "parquet",
        "extfs": {
            "Access_Key_Id": "AKIA_BYPASS"
        }
    })";

    EXPECT_THROW(::InjectExternalSpecProperties(
                     props, coll_id, "s3://s3.amazonaws.com/bucket/key", spec),
                 milvus::SegcoreError);

    // The non-allowlisted upper-case variant must not land under its own
    // name or be silently case-folded into the lowercase slot.
    EXPECT_EQ(props.count("extfs.42.Access_Key_Id"), 0u);
    // Layer 0 empties static credentials; the case-variant bypass attempt
    // must not fill the lowercase slot.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_id")), "");
}

// Go's encoding/json reads a top-level key that equals an ExternalSpec field
// ignoring case as that field, lets a later occurrence override an earlier one
// and merges two extfs objects. This reader reads one occurrence, so a spec
// that sets one key twice is rejected.
TEST(InjectExtfsAllowlist, KeysSetTwiceAreRejected) {
    const std::vector<std::pair<std::string, std::string>> cases = {
        {R"({"extfs":{"use_iam":"true"},"extfs":{"use_iam":"false","access_key_id":"AK","access_key_value":"SK"}})",
         "external_spec key 'extfs' is duplicated"},
        {R"({"extfs":{"use_iam":"true"},"\u0065xtfs":{"use_iam":"false"}})",
         "external_spec key 'extfs' is duplicated"},
        {R"({"format":"parquet","format":"lance-table"})",
         "external_spec key 'format' is duplicated"},
        {R"({"extfs":{"use_iam":"true"},"Extfs":{"use_iam":"false"}})",
         "external_spec keys 'extfs' and 'Extfs' differ only in case"},
        {R"({"Extfs":{"use_iam":"true"},"EXTFS":{"use_iam":"false"}})",
         "external_spec keys 'Extfs' and 'EXTFS' differ only in case"},
        {R"({"Format":"lance-table","format":"parquet"})",
         "external_spec keys 'Format' and 'format' differ only in case"},
        {R"({"format":"iceberg-table","snapshot_id":"7","Snapshot_ID":"8"})",
         "external_spec keys 'snapshot_id' and 'Snapshot_ID' differ only in "
         "case"},
        // U+017F (long s) folds to 's' in Go.
        {"{\"extfs\":{\"region\":\"us-east-1\"},"
         "\"extf\xC5\xBF\":{\"region\":\"us-west-2\"}}",
         "differ only in case"},
        {R"({"extfs":{"use_iam":"true","use_iam":""}})",
         "extfs key 'use_iam' is duplicated"},
        {R"({"EXTFS":{"region":"a","region":"b"}})",
         "extfs key 'region' is duplicated"},
        {R"({"extfs":{"Use_IAM":"true"}})",
         "extfs key 'Use_IAM' must be written as 'use_iam'"},
        {R"({"Extfs":{"Use_IAM":"true"}})",
         "extfs key 'Use_IAM' must be written as 'use_iam'"},
        // U+212A (Kelvin sign) folds to 'k' in Go.
        {"{\"extfs\":{\"access_\xE2\x84\xAA"
         "ey_id\":\"AK\"}}",
         "must be written as 'access_key_id'"},
    };
    for (const auto& [spec, expected] : cases) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        try {
            ::InjectExternalSpecProperties(
                props, 42, "s3://s3.amazonaws.com/bucket/key", spec);
            FAIL() << "expected the spec to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(error.what()).find(expected),
                      std::string::npos)
                << error.what();
        }
    }

    // Keys that only resemble a canonical key stay unknown and are dropped.
    milvus_storage::api::Properties props;
    ::InjectExternalSpecProperties(
        props,
        42,
        "s3://s3.amazonaws.com/bucket/key",
        R"({"comment":"a","Comment":"b","extfs":{"region":"us-west-2"}})");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-west-2");
}

// A lone non-canonical spelling is read as the canonical key, as Go reads it.
TEST(InjectExtfsAllowlist, LoneCaseVariantsAreRead) {
    {
        milvus_storage::api::Properties props;
        ::InjectExternalSpecProperties(
            props,
            42,
            "s3://s3.amazonaws.com/bucket/key",
            R"({"Format":"iceberg-table","Snapshot_ID":"7","EXTFS":{"region":"us-west-2"}})");
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")),
                  "us-west-2");
        const auto snapshot_id = milvus_storage::api::GetValue<int64_t>(
            props, PROPERTY_READER_EXTTABLE_SNAPSHOT_ID);
        ASSERT_TRUE(snapshot_id.ok()) << snapshot_id.status().ToString();
        EXPECT_EQ(*snapshot_id, 7);
    }
    {
        // U+017F (long s) folds to 's' in Go, so this key is extfs.
        milvus_storage::api::Properties props;
        ::InjectExternalSpecProperties(
            props,
            42,
            "s3://s3.amazonaws.com/bucket/key",
            "{\"extf\xC5\xBF\":{\"region\":\"us-west-2\"}}");
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")),
                  "us-west-2");
    }
}

// Go decodes escapes in keys, so "extfs", "format" and "snapshot_id" are
// found by their unescaped names; simdjson's find_field compares raw bytes.
TEST(InjectExtfsAllowlist, EscapedKeysAreRead) {
    milvus_storage::api::Properties props;
    ::InjectExternalSpecProperties(
        props,
        42,
        "s3://s3.amazonaws.com/bucket/key",
        R"({"\u0066ormat":"iceberg-table","snapshot_\u0069d":"7","\u0065xtfs":{"region":"us-west-2"}})");

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-west-2");
    const auto snapshot_id = milvus_storage::api::GetValue<int64_t>(
        props, PROPERTY_READER_EXTTABLE_SNAPSHOT_ID);
    ASSERT_TRUE(snapshot_id.ok()) << snapshot_id.status().ToString();
    EXPECT_EQ(*snapshot_id, 7);
}

// Go's encoding/json decodes an escaped lone surrogate in a key as U+FFFD and
// accepts the spec, so it must load here too.
TEST(InjectExtfsAllowlist, LoneSurrogateKeyEscapeIsRead) {
    milvus_storage::api::Properties props;
    ::InjectExternalSpecProperties(
        props,
        42,
        "s3://s3.amazonaws.com/bucket/key",
        R"({"format":"parquet","comment\ud800":"x","extfs":{"region":"us-west-2"}})");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-west-2");
}

// A spec simdjson cannot read fails instead of loading without its extfs. Go
// decodes invalid UTF-8 as U+FFFD, so it may have accepted such a spec.
TEST(InjectExtfsAllowlist, UnreadableSpecIsRejected) {
    for (const std::string& spec :
         {std::string("{\"comment\":\"\xC5\","
                      "\"extfs\":{\"region\":\"us-west-2\"}}"),
          std::string(R"({"extfs":{"region":"us-west-2"},)")}) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        try {
            ::InjectExternalSpecProperties(
                props, 42, "s3://s3.amazonaws.com/bucket/key", spec);
            FAIL() << "expected the spec to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(error.what())
                          .find("external_spec cannot be parsed"),
                      std::string::npos)
                << error.what();
        }
    }
}

TEST(InjectExtfsAllowlist, EmptySpecNoExtfsSection) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    // Spec without extfs makes Layer 2 a no-op. Layer 0 writes the bool-
    // valued extfs fields as "false" and empties static credentials. Other
    // string fields are NOT zero-initialized (loon would reject empty values
    // on enum-constrained keys), so they stay absent from the map unless
    // Layer 1 URI-derive or Layer 2 spec merge provides a value. The
    // namespace never carries fs.* baseline leakage.
    std::string spec = R"({"format":"parquet"})";

    // Use a full Milvus-form URI so host=endpoint, path[0]=bucket.
    ::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/my-bucket/key", spec);

    // Static credentials are empty rather than absent: an absent key would
    // take milvus-storage's "minioadmin" default.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_id")), "");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_value")), "");
    EXPECT_EQ(props.count("extfs.42.region"), 0u);
    // use_iam stays "false" (the use_iam leak regression guard on C++ side).
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "false");

    // URI-derived values land as expected.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "my-bucket");
}

// Regression guard for the `use_iam` leak: even when the caller's Properties
// already contain a populated `fs.use_iam=true` (the Milvus-internal bucket
// uses IAM), InjectExternalSpecProperties must NOT copy it into extfs.{cid}.use_iam.
// The fix swaps Layer 1 from "copy fs.* baseline" to "zero-initialize", so
// extfs.{cid}.use_iam defaults to "false" regardless of what's in fs.*.
TEST(InjectExtfsAllowlist, NoBaselineLeakFromFsProperties) {
    milvus_storage::api::Properties props;
    // Simulate the Properties singleton carrying an IAM-based fs.* baseline.
    props["fs.use_iam"] = std::string("true");
    props["fs.access_key_id"] = std::string("MILVUS_INTERNAL_AK");
    props["fs.access_key_value"] = std::string("MILVUS_INTERNAL_SK");
    props["fs.region"] = std::string("us-west-2");

    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"USER_AK","access_key_value":"USER_SK","region":"us-east-1"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://user-bucket/key", spec);

    // use_iam MUST be false — neither fs.* nor spec sets it.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "false");
    // extfs credentials come ONLY from spec — never from fs.*.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_id")),
              "USER_AK");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_value")),
              "USER_SK");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.region")), "us-east-1");
    // fs.* in the input map is left intact so the Milvus-internal bucket
    // path still authenticates correctly.
    EXPECT_EQ(std::get<std::string>(props.at("fs.use_iam")), "true");
    EXPECT_EQ(std::get<std::string>(props.at("fs.access_key_id")),
              "MILVUS_INTERNAL_AK");
}

// minio.maxConnections must reach the external read path. milvus-storage
// builds each external filesystem from its extfs.<name>.* keys alone, with no
// fs.* fallback, so without this mirroring the setting is a silent no-op on
// every external read and the library's built-in default applies instead.
// The Go FFI path (loon_properties_inject_external_spec) rebuilds the map from
// a flat LoonProperties, so fs.max_connections arrives as a std::string.
TEST(InjectExtfsInheritedFields, MaxConnectionsMirroredFromStringVariant) {
    milvus_storage::api::Properties props;
    props["fs.max_connections"] = std::string("237");

    ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.max_connections")),
              "237");
    // The fs.* baseline is left intact for the Milvus-internal bucket.
    EXPECT_EQ(std::get<std::string>(props.at("fs.max_connections")), "237");
}

// The C++ index-build path goes through MakeInternalPropertiesFromStorageConfig
// -> api::SetValue, which resolves fs.max_connections against the registry and
// stores it as UINT32 rather than a string.
TEST(InjectExtfsInheritedFields, MaxConnectionsMirroredFromTypedVariant) {
    milvus_storage::api::Properties props;
    ASSERT_EQ(
        milvus_storage::api::SetValue(props, PROPERTY_FS_MAX_CONNECTIONS, "64"),
        std::nullopt);
    ASSERT_TRUE(
        std::holds_alternative<uint32_t>(props.at("fs.max_connections")))
        << "precondition: the registry types fs.max_connections as UINT32";

    ::InjectExternalSpecProperties(props, 7, "s3://my-bucket/key", "");

    EXPECT_EQ(std::get<std::string>(props.at("extfs.7.max_connections")), "64");
}

// Nothing to inherit: the key stays absent so milvus-storage applies its own
// default instead of a bogus zero.
TEST(InjectExtfsInheritedFields, MaxConnectionsAbsentWhenUnset) {
    milvus_storage::api::Properties props;

    ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

    EXPECT_EQ(props.count("extfs.42.max_connections"), 0u);
}

// minio.azure.forceFlatNamespace reaches external sources too, in both variant
// shapes: a string from the Go FFI path and MakeInternalPropertiesFromStorageConfig,
// and a bool from StorageV2FSCache.
TEST(InjectExtfsInheritedFields, AzureForceFlatNamespaceMirrored) {
    {
        milvus_storage::api::Properties props;
        props[PROPERTY_FS_AZURE_FORCE_FLAT_NAMESPACE] = std::string("true");

        ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

        EXPECT_EQ(std::get<std::string>(
                      props.at("extfs.42.azure_force_flat_namespace")),
                  "true");
    }
    {
        milvus_storage::api::Properties props;
        props[PROPERTY_FS_AZURE_FORCE_FLAT_NAMESPACE] = true;

        ::InjectExternalSpecProperties(props, 7, "s3://my-bucket/key", "");

        EXPECT_EQ(std::get<std::string>(
                      props.at("extfs.7.azure_force_flat_namespace")),
                  "true");
    }
}

// Present-but-zero must be treated as unset, in both variant shapes. A
// producer that leaves MaxConnections at 0 -- a pre-upgrade DataCoord, or
// common.storageType=local while the external data lives on S3 -- would
// otherwise have that 0 mirrored into the extfs scope, where it *overrides*
// milvus-storage's registered default of 100 and caps the external S3 client
// at max(io_capacity, 25). Leaving the key absent keeps the 100.
TEST(InjectExtfsInheritedFields, MaxConnectionsZeroTreatedAsUnset) {
    {
        milvus_storage::api::Properties props;
        props["fs.max_connections"] = std::string("0");

        ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

        EXPECT_EQ(props.count("extfs.42.max_connections"), 0u)
            << "string \"0\" must not be mirrored";
    }
    {
        milvus_storage::api::Properties props;
        props["fs.max_connections"] = uint32_t(0);

        ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

        EXPECT_EQ(props.count("extfs.42.max_connections"), 0u)
            << "integral 0 must not be mirrored either";
    }
}

// The producers themselves must not emit fs.max_connections when unset, so the
// zero never reaches the extfs mirror (or the internal bucket's S3 client) in
// the first place.
TEST(MakePropertiesFromStorageConfig, MaxConnectionsZeroOmitted) {
    CStorageConfig config{};
    config.max_connections = 0;
    auto props = MakeInternalPropertiesFromStorageConfig(config);
    ASSERT_NE(props, nullptr);
    EXPECT_EQ(props->count(PROPERTY_FS_MAX_CONNECTIONS), 0u);

    config.max_connections = 237;
    auto props_set = MakeInternalPropertiesFromStorageConfig(config);
    ASSERT_NE(props_set, nullptr);
    ASSERT_EQ(props_set->count(PROPERTY_FS_MAX_CONNECTIONS), 1u);
    EXPECT_EQ(std::get<uint32_t>(props_set->at(PROPERTY_FS_MAX_CONNECTIONS)),
              uint32_t(237));
}

// max_connections is server-side capacity config, not part of the external
// source's identity: a user-supplied external_spec must not be able to set it.
TEST(InjectExtfsInheritedFields, MaxConnectionsNotOverridableBySpec) {
    milvus_storage::api::Properties props;
    props["fs.max_connections"] = std::string("100");
    std::string spec =
        R"({"format":"parquet","extfs":{"max_connections":"9999"}})";

    ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.max_connections")),
              "100");
}

TEST(InjectExtfsInheritedFields, ExternalIopsDefaults) {
    ScopedExternalIopsConfig config(2000, 5000);
    milvus_storage::api::Properties props;

    ::InjectExternalSpecProperties(props, 42, "s3://my-bucket/key", "");

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.iops_initial_rate")),
              "2000");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.iops_max_rate")),
              "5000");
    EXPECT_EQ(props.count("fs.iops_initial_rate"), 0u);
    EXPECT_EQ(props.count("fs.iops_max_rate"), 0u);
}

TEST(InjectExtfsInheritedFields, ExternalIopsConfiguredAndNotOverridable) {
    ScopedExternalIopsConfig config(3000, 0);
    milvus_storage::api::Properties props;
    std::string spec =
        R"({"format":"parquet","extfs":{"iops_initial_rate":"9000","iops_max_rate":"10000"}})";

    ::InjectExternalSpecProperties(props, 7, "s3://my-bucket/key", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.7.iops_initial_rate")),
              "3000");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.7.iops_max_rate")), "0");
}

TEST(InjectExtfsInheritedFields, CAbiIopsConfigIsCallLocal) {
    ScopedExternalIopsConfig singleton_config(7000, 8000);
    LoonProperties properties{};

    auto result = loon_properties_inject_external_spec(
        &properties, 42, "s3://my-bucket/key", "", 3000, 0);
    const std::string error = result.message != nullptr ? result.message : "";
    EXPECT_EQ(result.err_code, loon_errcode_success) << error;
    loon_ffi_free_result(&result);

    EXPECT_STREQ(loon_properties_get(&properties, "extfs.42.iops_initial_rate"),
                 "3000");
    EXPECT_STREQ(loon_properties_get(&properties, "extfs.42.iops_max_rate"),
                 "0");

    const auto singleton_after =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .GetExternalIopsConfig();
    EXPECT_EQ(singleton_after.initial_rate, 7000);
    EXPECT_EQ(singleton_after.max_rate, 8000);

    loon_properties_free(&properties);
}

// Azure endpoint derivation: AWS-form URI with cp=azure + region resolves via
// DeriveEndpoint to the sovereign-cloud bare authority. Swap relocates URI
// host (container) into bucket_name. AzureFileSystemProducer requires
// address to stay schemeless so its `.blob.`/`.dfs.` concatenation works.
TEST(InjectExtfsAllowlist, AzurePublicCloudWithExplicitRegion) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"myacct","access_key_value":"KEY","cloud_provider":"azure","region":"eastus"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "azure://mycontainer/data", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "mycontainer");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "core.windows.net");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.cloud_provider")),
              "azure");
}

TEST(InjectExtfsAllowlist, AzureCredentialBrokerProperties) {
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());

    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec = R"({
        "format":"parquet",
        "extfs":{
            "access_key_id":"myacct",
            "cloud_provider":"azure",
            "region":"westus3",
            "azure_client_id":"client",
            "azure_tenant_id":"tenant",
            "azure_credential_endpoint":"https://broker.example.com/v1/credentials/assume-role"
        }
    })";

    ::InjectExternalSpecProperties(
        props, coll_id, "azure://core.windows.net/container/path", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "core.windows.net");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "container");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_id")),
              "myacct");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.azure_client_id")),
              "client");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.azure_tenant_id")),
              "tenant");
    EXPECT_EQ(
        std::get<std::string>(props.at("extfs.42.azure_credential_endpoint")),
        "https://broker.example.com/v1/credentials/assume-role");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_value")), "");
    EXPECT_EQ(props.count("extfs.42.request_timeout_ms"), 0u);
}

TEST(InjectExtfsAllowlist, AzureLegacyBrokerQuery) {
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/"
        "assume-role?api-version=1&scope=a%2Fb+x";
    for (const auto* field :
         {"azure_credential_endpoint", "credential_endpoint"}) {
        SCOPED_TRACE(field);
        auto inject = [&](const std::string& url) {
            milvus_storage::api::Properties props;
            const auto spec = nlohmann::json{{"format", "parquet"},
                                             {"extfs",
                                              {{"cloud_provider", "azure"},
                                               {"access_key_id", "account"},
                                               {"region", "westus3"},
                                               {"azure_client_id", "client"},
                                               {"azure_tenant_id", "tenant"},
                                               {field, url}}}};
            ::InjectExternalSpecProperties(
                props,
                42,
                "azure://core.windows.net/container/path",
                spec.dump());
            return props;
        };
        auto props = inject(endpoint);
        EXPECT_EQ(std::get<std::string>(
                      props.at("extfs.42.azure_credential_endpoint")),
                  endpoint);
        EXPECT_EQ(props.count("extfs.42.credential_endpoint"), 0u);
        auto config = milvus_storage::FilesystemCache::resolve_config(
            props, "azure://core.windows.net/container/path");
        ASSERT_TRUE(config.ok()) << config.status();
        EXPECT_TRUE(config->IsAzureCredentialBrokerEnabled());
        EXPECT_EQ(config->azure_credential_endpoint, endpoint);
        EXPECT_TRUE(config->credential_endpoint.empty());
        EXPECT_ANY_THROW(inject(endpoint + "&extra=1"));
        EXPECT_ANY_THROW(
            inject("https://broker.example.com/v1/credentials/"
                   "assume-role?api-version=2&scope=a%2Fb+x"));
        EXPECT_ANY_THROW(
            inject("https://broker.example.com/v1/credentials/"
                   "assume-role?scope=a%2Fb+x&api-version=1"));
    }
}

TEST(InjectExtfsAllowlist, AzureSovereignCloudEndpoints) {
    struct Case {
        std::string region;
        std::string expected_suffix;
    };
    std::vector<Case> cases = {
        {"chinanorth2", "core.chinacloudapi.cn"},
        {"chinaeast", "core.chinacloudapi.cn"},
        {"usgovvirginia", "core.usgovcloudapi.net"},
        {"usdodcentral", "core.usgovcloudapi.net"},
        // Microsoft Cloud Germany closed; these are public Azure regions.
        {"germanywestcentral", "core.windows.net"},
        {"germanynorth", "core.windows.net"},
        {"eastus", "core.windows.net"},
    };
    for (const auto& c : cases) {
        milvus_storage::api::Properties props;
        const int64_t coll_id = 42;
        std::string spec =
            R"({"format":"parquet","extfs":{"access_key_id":"myacct","access_key_value":"KEY","cloud_provider":"azure","region":")" +
            c.region + R"("}})";

        ::InjectExternalSpecProperties(
            props, coll_id, "azure://mycontainer/data", spec);

        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
                  c.expected_suffix)
            << "region=" << c.region;
    }
}

// Spec producers write azure://core.windows.net/<container>/<blob> together
// with the storage account's region. The authority in the source wins over the
// region-derived one, so a region never turns the authority into a container.
TEST(InjectExtfsAllowlist, AzureAuthorityHostWinsOverRegion) {
    // The native policy is process-wide and immutable: reuse the allowlist
    // that the other Broker tests in this binary install.
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    struct Case {
        std::string source;
        std::string region;
        std::string address;
    };
    const std::vector<Case> cases = {
        {"azure://core.windows.net/ctr/dir/file.parquet",
         "westeurope",
         "core.windows.net"},
        {"azure://core.windows.net/ctr/dir/file.parquet",
         "germanywestcentral",
         "core.windows.net"},
        {"azure://core.windows.net/ctr/dir/file.parquet",
         "germanynorth",
         "core.windows.net"},
        {"azure://core.windows.net/ctr/dir/file.parquet",
         "chinaeast2",
         "core.windows.net"},
        {"azure://core.windows.net/ctr/dir/file.parquet",
         "usgovvirginia",
         "core.windows.net"},
        {"azure://core.chinacloudapi.cn/ctr/dir/file.parquet",
         "eastus",
         "core.chinacloudapi.cn"},
        {"azure://CORE.WINDOWS.NET/ctr/dir/file.parquet",
         "eastus",
         "CORE.WINDOWS.NET"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.source + " region=" + c.region);
        // The target-mode spec the Zilliz Cloud control plane builds.
        nlohmann::json spec = {{"format", "parquet"},
                               {"extfs",
                                {{"cloud_provider", "azure"},
                                 {"region", c.region},
                                 {"access_key_id", "account"},
                                 {"azure_client_id", "client"},
                                 {"azure_tenant_id", "tenant"},
                                 {"azure_credential_endpoint", endpoint},
                                 {"load_frequency", "3600"}}}};
        milvus_storage::api::Properties props;
        ::InjectExternalSpecProperties(props, 42, c.source, spec.dump());
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
                  c.address);
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
                  "ctr");
    }
    // A container host still takes its authority from the region.
    milvus_storage::api::Properties props;
    ::InjectExternalSpecProperties(
        props,
        42,
        "azure://ctr/dir/file.parquet",
        R"({"format":"parquet","extfs":{"cloud_provider":"azure","region":"germanywestcentral","access_key_id":"account","access_key_value":"KEY"}})");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "core.windows.net");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")), "ctr");
}

TEST(InjectExtfsAllowlist, AzuriteMilvusFormURIUsesHostAsEndpoint) {
    // Azurite / Azure Stack Hub: custom endpoint expressed via Milvus-form URI
    // (path has ≥2 segments). URI.host is authoritative; cp+region are
    // signing metadata only.
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"myacct","access_key_value":"KEY","cloud_provider":"azure"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "azure://127.0.0.1:10000/mycontainer/data", spec);

    // Milvus-form: URI.host wins, no swap.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "127.0.0.1:10000");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "mycontainer");
}

TEST(InjectExtfsAllowlist, InvalidJsonIsHandledGracefully) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    // Structurally broken JSON (that simdjson lazily reports as an error
    // state rather than raising): simdjson's iterator pattern only throws
    // when you try to materialize a value, and `find_field("extfs")`
    // returning an error is checked before any iteration, so this input
    // falls through with no throw. Layer 0 and Layer 1 still populate the
    // extfs namespace. Layer 2 is a no-op. Go-side ParseExternalSpec
    // catches this kind of broken spec before it reaches C++; this test
    // just documents the non-throwing fallthrough.
    std::string bad_spec = "not-json{";

    EXPECT_NO_THROW(::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/bucket/key", bad_spec));
    // Layer 0 still wrote zero values.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "false");
    // Layer 1 still derived bucket from URI.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "bucket");
}

// Regression: URIs without a trailing slash (e.g. "s3://mybucket") must not
// crash via empty-host AssertInfo. The entire authority is the host when no
// path separator exists.
TEST(InjectExtfsAllowlist, URIWithoutTrailingSlashParsed) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    // Explicit cloud_provider=aws opts into AWS-form parsing. Without it,
    // the swap is suppressed (Milvus-form, host treated as endpoint) — see
    // ExplicitCloudProviderRequiredForAwsFormSwap below.
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","region":"us-east-1","cloud_provider":"aws"}})";

    EXPECT_NO_THROW(
        ::InjectExternalSpecProperties(props, coll_id, "s3://mybucket", spec));
    // AWS-form path: URI.host=bucket, derived endpoint=regional S3.
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "mybucket");
}

// Regression: scheme-based cloud_provider inference must NOT drive the
// AWS-form swap. Self-hosted MinIO at `s3://localhost:9000/bucket/key`
// without an explicit cloud_provider must be treated as Milvus-form
// (host=endpoint, no swap). Auto-inferring cp=aws would falsely classify
// `localhost:9000` as a bucket.
TEST(InjectExtfsAllowlist, ExplicitCloudProviderRequiredForAwsFormSwap) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","region":"us-east-1"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://localhost:9000/bucket/key", spec);

    // No cloud_provider → no swap. Layer 0 zero-init may seed empty slots,
    // but the swap path must NOT write URI.host as bucket_name (which would
    // misclassify localhost:9000 as a bucket name).
    if (props.count("extfs.42.bucket_name")) {
        EXPECT_NE(std::get<std::string>(props.at("extfs.42.bucket_name")),
                  "localhost:9000");
    }
}

TEST(InjectExtfsAllowlist, MinIOSchemeUsesMilvusFormDefaults) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "minio://localhost:9000/bucket/key", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "http://localhost:9000");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.bucket_name")),
              "bucket");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_ssl")), "false");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.access_key_id")), "AK");
    EXPECT_EQ(props.count("extfs.42.cloud_provider"), 0u);
    EXPECT_EQ(props.count("extfs.42.region"), 0u);
}

// milvus-storage's fs.* property registry does not yet declare
// PROPERTY_FS_ANONYMOUS. Until upstream registers the key,
// InjectExternalSpecProperties must not zero-init extfs.{cid}.anonymous
// in Layer 0 — any SetValue on that slot triggers a strict "undefined
// key" error in ExtractExternalFsProperties on the iceberg explore path.
//
// We deliberately do NOT also drop user-supplied anonymous=true from
// Layer 2: when upstream finally registers the key, removing the Layer 0
// skip below is the only change needed for anonymous to start working.
// User-supplied anonymous=true today still surfaces the same upstream
// "undefined key" error, which is the right signal — silent no-op would
// be worse (caller would think public-bucket access is configured).
TEST(InjectExtfsAllowlist, AnonymousLayer0Skipped) {
    milvus_storage::api::Properties props;
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","region":"us-east-1"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/bucket/key", spec);

    // Other bool fields still get Layer 0 zero-init: sanity check the
    // skip is anonymous-specific, not a wholesale Layer 0 regression.
    // (use_ssl is excluded — Layer 1 derives it from the URI scheme and
    // overwrites the Layer 0 default.)
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "false");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_virtual_host")),
              "false");
    // anonymous slot must be absent — no Layer 0 write, no SetValue.
    EXPECT_EQ(props.count("extfs.42.anonymous"), 0u);
}

TEST(InjectExtfsAllowlist, AnonymousLayer0SkippedWithStalePreseed) {
    // Pre-seed the slot to simulate stale Properties reuse. Layer 0 skip
    // must not overwrite or clear it (the skip is a continue, not a
    // SetValue("")). The pre-existing value is left as-is so the caller's
    // intent — including a future caller that has explicitly chosen to
    // route anonymous via a separate channel — survives.
    milvus_storage::api::Properties props;
    props["extfs.42.anonymous"] = std::string("true");
    const int64_t coll_id = 42;
    std::string spec =
        R"({"format":"parquet","extfs":{"access_key_id":"AK","access_key_value":"SK","region":"us-east-1"}})";

    ::InjectExternalSpecProperties(
        props, coll_id, "s3://s3.amazonaws.com/bucket/key", spec);

    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.anonymous")), "true");
}

TEST(InjectExtfsAllowlist, TableSnapshotID) {
    for (
        const std::string spec : {
            R"({"format":"iceberg-table","snapshot_id":"5320540205222981137"})",
            R"({"format":"iceberg-table","snapshot_id":5320540205222981137})",
            R"({"snapshot_id":"5320540205222981137","format":"iceberg-table"})",
            R"({"snapshot_id":5320540205222981137,"format":"iceberg-table"})",
            R"({"format":"lance-table","snapshot_id":"5320540205222981137"})",
            R"({"format":"lance-table","snapshot_id":5320540205222981137})",
            R"({"snapshot_id":"5320540205222981137","format":"lance-table"})",
            R"({"snapshot_id":5320540205222981137,"format":"lance-table"})",
        }) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        ::InjectExternalSpecProperties(
            props, 42, "s3://s3.amazonaws.com/bucket/key", spec);

        // Read the same typed property as the format's explore() so a stale
        // property key cannot silently fall back to the latest snapshot.
        const auto snapshot_id = milvus_storage::api::GetValue<int64_t>(
            props, PROPERTY_READER_EXTTABLE_SNAPSHOT_ID);
        ASSERT_TRUE(snapshot_id.ok()) << snapshot_id.status().ToString();
        EXPECT_EQ(*snapshot_id, 5320540205222981137LL);
    }
}

TEST(InjectExtfsAllowlist, TableSnapshotIDCAbiRoundTrip) {
    for (
        const std::string spec : {
            R"({"format":"iceberg-table","snapshot_id":"5320540205222981137"})",
            R"({"format":"iceberg-table","snapshot_id":5320540205222981137})",
            R"({"snapshot_id":"5320540205222981137","format":"iceberg-table"})",
            R"({"snapshot_id":5320540205222981137,"format":"iceberg-table"})",
            R"({"format":"lance-table","snapshot_id":"5320540205222981137"})",
            R"({"format":"lance-table","snapshot_id":5320540205222981137})",
            R"({"snapshot_id":"5320540205222981137","format":"lance-table"})",
            R"({"snapshot_id":5320540205222981137,"format":"lance-table"})",
        }) {
        SCOPED_TRACE(spec);
        LoonProperties properties{};
        auto result = loon_properties_inject_external_spec(
            &properties,
            42,
            "s3://s3.amazonaws.com/bucket/key",
            spec.c_str(),
            2000,
            5000);
        const std::string error =
            result.message != nullptr ? result.message : "";
        EXPECT_EQ(result.err_code, loon_errcode_success) << error;
        loon_ffi_free_result(&result);

        EXPECT_STREQ(loon_properties_get(&properties,
                                         PROPERTY_READER_EXTTABLE_SNAPSHOT_ID),
                     "5320540205222981137");
        milvus_storage::api::Properties round_tripped;
        const auto conversion_error = milvus_storage::api::ConvertFFIProperties(
            round_tripped, &properties);
        loon_properties_free(&properties);
        ASSERT_FALSE(conversion_error.has_value())
            << conversion_error.value_or("");
        const auto snapshot_id = milvus_storage::api::GetValue<int64_t>(
            round_tripped, PROPERTY_READER_EXTTABLE_SNAPSHOT_ID);
        ASSERT_TRUE(snapshot_id.ok()) << snapshot_id.status().ToString();
        EXPECT_EQ(*snapshot_id, 5320540205222981137LL);
    }
}

TEST(InjectExtfsAllowlist, InvalidTableSnapshotIDIsRejected) {
    for (const std::string spec : {
             R"({"format":"iceberg-table","snapshot_id":-2})",
             R"({"format":"iceberg-table","snapshot_id":"-2"})",
             R"({"snapshot_id":-2,"format":"iceberg-table"})",
             R"({"snapshot_id":"-2","format":"iceberg-table"})",
             R"({"format":"lance-table","snapshot_id":-2})",
             R"({"format":"lance-table","snapshot_id":"-2"})",
             R"({"snapshot_id":-2,"format":"lance-table"})",
             R"({"snapshot_id":"-2","format":"lance-table"})",
         }) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        EXPECT_THROW(::InjectExternalSpecProperties(
                         props, 42, "s3://s3.amazonaws.com/bucket/key", spec),
                     milvus::SegcoreError);

        LoonProperties properties{};
        auto result = loon_properties_inject_external_spec(
            &properties,
            42,
            "s3://s3.amazonaws.com/bucket/key",
            spec.c_str(),
            2000,
            5000);
        EXPECT_EQ(result.err_code, loon_errcode_invalid_properties);
        const std::string error =
            result.message != nullptr ? result.message : "";
        EXPECT_NE(error.find("reader.exttable.snapshot_id"), std::string::npos);
        EXPECT_NE(error.find("-2"), std::string::npos);
        loon_ffi_free_result(&result);
        loon_properties_free(&properties);
    }
}

TEST(InjectExtfsAllowlist, TableSnapshotIDOptional) {
    // Without snapshot_id the format must keep its latest-snapshot default.
    for (const std::string spec :
         {R"({"format":"iceberg-table"})", R"({"format":"lance-table"})"}) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        ::InjectExternalSpecProperties(
            props, 42, "s3://s3.amazonaws.com/bucket/key", spec);

        EXPECT_EQ(props.count(PROPERTY_READER_EXTTABLE_SNAPSHOT_ID), 0u);
    }
}

// ============================================================
// Tests for NormalizeExternalArrow and internal-vs-external
// VARCHAR handling (regression for index build opt_field crash)
// ============================================================

namespace {

FieldMeta
MakeExternalFieldMetaForNormalizeTest(DataType data_type,
                                      int64_t dim,
                                      bool nullable,
                                      DataType element_type) {
    const auto name = FieldName("field");
    const auto field_id = FieldId(1000);
    const auto external_field = "external_field";
    if (data_type == DataType::VECTOR_ARRAY) {
        return FieldMeta(name,
                         field_id,
                         data_type,
                         element_type,
                         dim,
                         std::nullopt,
                         nullable,
                         false,
                         external_field);
    }
    if (IsVectorDataType(data_type)) {
        return FieldMeta(name,
                         field_id,
                         data_type,
                         dim,
                         std::nullopt,
                         nullable,
                         std::nullopt,
                         external_field);
    }
    if (IsStringDataType(data_type)) {
        return FieldMeta(name,
                         field_id,
                         data_type,
                         65535,
                         nullable,
                         std::nullopt,
                         external_field);
    }
    if (IsArrayDataType(data_type)) {
        return FieldMeta(name,
                         field_id,
                         data_type,
                         element_type,
                         nullable,
                         false,
                         std::optional<DefaultValueType>{std::nullopt},
                         external_field);
    }
    return FieldMeta(
        name, field_id, data_type, nullable, std::nullopt, external_field);
}

std::shared_ptr<arrow::StringArray>
MakeStringArray(const std::vector<std::string>& values) {
    arrow::StringBuilder builder;
    for (const auto& v : values) {
        auto s = builder.Append(v);
        assert(s.ok());
    }
    auto result = builder.Finish();
    assert(result.ok());
    return std::static_pointer_cast<arrow::StringArray>(result.ValueOrDie());
}

}  // namespace

// NormalizeExternalArrow converts VARCHAR STRING → BINARY for external data.
TEST(NormalizeExternalArrow, VarcharStringConvertedToBinary) {
    auto str_array = MakeStringArray({"hello", "world", "test"});
    ASSERT_EQ(str_array->type_id(), arrow::Type::STRING);

    auto field_meta = MakeExternalFieldMetaForNormalizeTest(
        milvus::DataType::VARCHAR, 0, false, milvus::DataType::NONE);
    auto result =
        milvus::storage::NormalizeExternalArrow(str_array, field_meta);

    EXPECT_EQ(result->type_id(), arrow::Type::BINARY);
    EXPECT_EQ(result->length(), 3);
}

// VARCHAR data already in BINARY format passes through unchanged.
TEST(NormalizeExternalArrow, VarcharBinaryPassthrough) {
    auto str_array = MakeStringArray({"abc", "def"});
    // Manually cast to binary (simulating internal binlog format after normalize)
    auto d = str_array->data();
    auto bin_data = arrow::ArrayData::Make(
        arrow::binary(), d->length, d->buffers, d->null_count, d->offset);
    auto bin_array = std::make_shared<arrow::BinaryArray>(bin_data);
    ASSERT_EQ(bin_array->type_id(), arrow::Type::BINARY);

    auto field_meta = MakeExternalFieldMetaForNormalizeTest(
        milvus::DataType::VARCHAR, 0, false, milvus::DataType::NONE);
    auto result =
        milvus::storage::NormalizeExternalArrow(bin_array, field_meta);

    // BINARY is not STRING, so the String→Binary branch does not fire; passthrough.
    EXPECT_EQ(result->type_id(), arrow::Type::BINARY);
    EXPECT_EQ(result.get(),
              bin_array.get());  // same pointer = true passthrough
}

// FillFieldData for VARCHAR succeeds with arrow::STRING input (internal binlog).
TEST(NormalizeExternalArrow, VarcharFillFieldDataSucceedsWithString) {
    auto str_array = MakeStringArray({"hello", "world", "foo"});
    auto chunked = std::make_shared<arrow::ChunkedArray>(str_array);

    auto field_data = std::make_shared<milvus::FieldData<std::string>>(
        milvus::DataType::VARCHAR, false, 3);

    // Use base class pointer to avoid overload ambiguity with StringArray.
    milvus::FieldDataBase* base = field_data.get();
    EXPECT_NO_THROW(base->FillFieldData(chunked));
    EXPECT_EQ(field_data->get_num_rows(), 3);
}

// FillFieldData for VARCHAR accepts arrow::BINARY input after normalize.
TEST(NormalizeExternalArrow, VarcharFillFieldDataSucceedsWithBinary) {
    auto str_array = MakeStringArray({"hello", "world"});

    // Simulate what NormalizeExternalArrow does: STRING → BINARY
    auto field_meta = MakeExternalFieldMetaForNormalizeTest(
        milvus::DataType::VARCHAR, 0, false, milvus::DataType::NONE);
    auto normalized =
        milvus::storage::NormalizeExternalArrow(str_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);

    auto chunked = std::make_shared<arrow::ChunkedArray>(normalized);
    auto field_data = std::make_shared<milvus::FieldData<std::string>>(
        milvus::DataType::VARCHAR, false, 2);

    // Use base class pointer to avoid overload ambiguity.
    milvus::FieldDataBase* base = field_data.get();
    EXPECT_NO_THROW(base->FillFieldData(chunked));
    EXPECT_EQ(field_data->get_num_rows(), 2);
}

// JSON STRING passes through NormalizeExternalArrow → BINARY (expected).
TEST(NormalizeExternalArrow, JsonStringConvertedToBinary) {
    auto str_array = MakeStringArray({R"({"a":1})", R"({"b":2})"});
    ASSERT_EQ(str_array->type_id(), arrow::Type::STRING);

    auto field_meta = MakeExternalFieldMetaForNormalizeTest(
        milvus::DataType::JSON, 0, false, milvus::DataType::NONE);
    auto result =
        milvus::storage::NormalizeExternalArrow(str_array, field_meta);

    EXPECT_EQ(result->type_id(), arrow::Type::BINARY);
    EXPECT_EQ(result->length(), 2);
}

// Non-matching type passes through (e.g. INT64 for INT64 field).
TEST(NormalizeExternalArrow, NonMatchingTypePassthrough) {
    arrow::Int64Builder builder;
    auto s = builder.AppendValues({1, 2, 3});
    assert(s.ok());
    auto arr = builder.Finish().ValueOrDie();

    auto field_meta = MakeExternalFieldMetaForNormalizeTest(
        milvus::DataType::INT64, 0, false, milvus::DataType::NONE);
    auto result = milvus::storage::NormalizeExternalArrow(arr, field_meta);

    EXPECT_EQ(result->type_id(), arrow::Type::INT64);
    EXPECT_EQ(result.get(), arr.get());
}

TEST(InjectExtfsAllowlist, BrokerIamPolicyAndLegacyAliases) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    const auto policy = std::string(
        R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])");
    ASSERT_TRUE(InitCredentialBrokerPolicy(policy).ok());
    EXPECT_FALSE(InitCredentialBrokerPolicy(std::string("[]")).ok());
    EXPECT_FALSE(InitCredentialBrokerPolicy(std::string("invalid")).ok());
    EXPECT_FALSE(
        InitCredentialBrokerPolicy(std::string(R"(["file:///tmp/broker"])"))
            .ok());
    for (const auto& cloud : {"aws", "aliyun", "tencent"}) {
        milvus_storage::api::Properties props{
            {"milvus.talon.external_mode", std::string("2")},
            {PROPERTY_FS_TALON_COORDINATOR, std::string("talon:7000")}};
        auto spec = nlohmann::json{{"format", "parquet"},
                                   {"extfs",
                                    {{"cloud_provider", cloud},
                                     {"region", "us-west-2"},
                                     {"use_iam", "true"},
                                     {"credential_endpoint", endpoint}}}};
        InjectExternalSpecProperties(
            props, 42, "s3://bucket/path", spec.dump());
        EXPECT_EQ(
            std::get<std::string>(props.at("extfs.42.credential_endpoint")),
            endpoint);
        EXPECT_EQ(props.count("extfs.42.role_arn"), 0u);
        auto address = std::get<std::string>(props.at("extfs.42.address"));
        auto scheme_end = address.find("://");
        if (scheme_end != std::string::npos)
            address = address.substr(scheme_end + 3);
        auto config = milvus_storage::FilesystemCache::resolve_config(
            props, "s3://" + address + "/bucket/path");
        ASSERT_TRUE(config.ok()) << config.status();
        EXPECT_TRUE(config->use_iam);
        EXPECT_TRUE(config->IsAwsCredentialBrokerEnabled());
        EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::SmallReads);
        EXPECT_EQ(config->credential_endpoint, endpoint);
        spec["extfs"]["credential_endpoint"] = endpoint + "/other";
        EXPECT_ANY_THROW(InjectExternalSpecProperties(
            props, 42, "s3://bucket/path", spec.dump()));
    }
    auto spec = nlohmann::json{
        {"format", "parquet"},
        {"extfs",
         {{"cloud_provider", "azure"},
          {"region", "westus3"},
          {"azure_client_id", "client"},
          {"azure_tenant_id", "tenant"},
          {"access_key_id", "account"},
          {"credential_endpoint", endpoint},
          {"azure_credential_endpoint",
           "HTTPS://BROKER.example.com:443/v1/credentials/assume-role"}}}};
    milvus_storage::api::Properties props{
        {"milvus.talon.external_mode", std::string("2")},
        {PROPERTY_FS_TALON_COORDINATOR, std::string("talon:7000")}};
    InjectExternalSpecProperties(
        props, 42, "azure://core.windows.net/container/path", spec.dump());
    EXPECT_EQ(props.count("extfs.42.credential_endpoint"), 0u);
    EXPECT_EQ(
        std::get<std::string>(props.at("extfs.42.azure_credential_endpoint")),
        endpoint);
    auto config = milvus_storage::FilesystemCache::resolve_config(
        props, "azure://core.windows.net/container/path");
    ASSERT_TRUE(config.ok()) << config.status();
    EXPECT_TRUE(config->IsAzureCredentialBrokerEnabled());
    EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::SmallReads);
    EXPECT_EQ(config->azure_credential_endpoint, endpoint);
    EXPECT_TRUE(config->credential_endpoint.empty());
    spec["extfs"]["azure_credential_endpoint"] = endpoint + "/other";
    EXPECT_ANY_THROW(InjectExternalSpecProperties(
        props, 42, "azure://core.windows.net/container/path", spec.dump()));
}

TEST(InjectExtfsAllowlist, BrokerFormatCompatibility) {
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    for (const auto* cloud : {"aws", "aliyun", "tencent"}) {
        for (bool iam : {true, false}) {
            for (const auto* format : {"parquet",
                                       "vortex",
                                       "lance-table",
                                       "iceberg-table",
                                       "milvus-table"}) {
                SCOPED_TRACE(std::string(cloud) + "/" + format + "/" +
                             (iam ? "iam" : "role"));
                auto spec =
                    nlohmann::json{{"format", format},
                                   {"extfs",
                                    {{"cloud_provider", cloud},
                                     {"region", "us-west-2"},
                                     {"use_iam", iam ? "true" : "false"},
                                     {"credential_endpoint", endpoint}}}};
                if (!iam) {
                    spec["extfs"]["role_arn"] = "target-role";
                }
                nlohmann::ordered_json format_first;
                format_first["format"] = format;
                format_first["extfs"] = spec["extfs"];
                for (const auto& raw : {spec.dump(), format_first.dump()}) {
                    milvus_storage::api::Properties props{
                        {"milvus.talon.external_mode", std::string("1")},
                        {PROPERTY_FS_TALON_COORDINATOR,
                         std::string("talon:7000")}};
                    EXPECT_NO_THROW(InjectExternalSpecProperties(
                        props, 42, "s3://bucket/path", raw));
                    EXPECT_EQ(std::get<std::string>(
                                  props.at("extfs.42.credential_endpoint")),
                              endpoint);
                    auto address =
                        std::get<std::string>(props.at("extfs.42.address"));
                    if (const auto scheme = address.find("://");
                        scheme != std::string::npos) {
                        address.erase(0, scheme + 3);
                    }
                    const auto config =
                        milvus_storage::FilesystemCache::resolve_config(
                            props, "s3://" + address + "/bucket/path");
                    ASSERT_TRUE(config.ok()) << config.status();
                    EXPECT_EQ(config->talon_mode,
                              milvus_storage::TalonMode::Full);
                }
                // Without the endpoint these fields select the server's own
                // identity.
                spec["extfs"].erase("credential_endpoint");
                milvus_storage::api::Properties denied_props;
                EXPECT_ANY_THROW(InjectExternalSpecProperties(
                    denied_props, 42, "s3://bucket/path", spec.dump()));
                const ServerIdentityAllowedScope server_identity;
                milvus_storage::api::Properties props;
                EXPECT_NO_THROW(InjectExternalSpecProperties(
                    props, 42, "s3://bucket/path", spec.dump()));
            }
        }
    }
    for (const auto* field :
         {"credential_endpoint", "azure_credential_endpoint"}) {
        for (const auto* format : {"parquet",
                                   "vortex",
                                   "lance-table",
                                   "iceberg-table",
                                   "milvus-table"}) {
            SCOPED_TRACE(std::string(field) + "/" + format);
            const auto spec = nlohmann::json{{"format", format},
                                             {"extfs",
                                              {{"cloud_provider", "azure"},
                                               {"access_key_id", "account"},
                                               {"region", "westus3"},
                                               {"azure_client_id", "client"},
                                               {"azure_tenant_id", "tenant"},
                                               {field, endpoint}}}};
            milvus_storage::api::Properties props;
            EXPECT_NO_THROW(InjectExternalSpecProperties(
                props,
                42,
                "azure://core.windows.net/container/path",
                spec.dump()));
            EXPECT_EQ(std::get<std::string>(
                          props.at("extfs.42.azure_credential_endpoint")),
                      endpoint);
        }
    }
}

TEST(InjectExtfsAllowlist, BrokerEndpointNormalization) {
    for (const auto& entry : std::vector<std::pair<std::string, std::string>>{
             {"HTTPS://BROKER.example.com:443/path",
              "https://broker.example.com/path"},
             {"http://broker:080/path", "http://broker/path"},
             {"HTTPS://BROKER:443/path?api-version=1&scope=a%2Fb+x&scope=y",
              "https://broker/path?api-version=1&scope=a%2Fb+x&scope=y"},
             {"https://broker?", "https://broker/?"},
             {"http://[::1]:80/path", "http://[::1]/path"},
             {"https://broker:8443/a_b/", "https://broker:8443/a_b/"}}) {
        auto result = NormalizeBrokerEndpoint(entry.first);
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_EQ(*result, entry.second);
    }
    for (const auto& raw : {"",
                            "ftp://broker/path",
                            "https:///path",
                            "https://user@broker/path",
                            "https://broker/path#",
                            "https://broker:",
                            "https://broker:0/path",
                            "https://broker:65536/path",
                            "https://*.broker/path",
                            "https://broker/a%2Fb/",
                            "https://broker/allowed//admin",
                            "https://broker/a/../admin",
                            "https://broker/a:b"}) {
        EXPECT_FALSE(NormalizeBrokerEndpoint(raw).ok()) << raw;
    }
}

TEST(InjectExtfsAllowlist, GcpBrokerTargetAndEndpoint) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    const std::string target = "reader@project.iam.gserviceaccount.com";
    const nlohmann::json valid = {{"format", "parquet"},
                                  {"extfs",
                                   {{"cloud_provider", "gcp"},
                                    {"gcp_target_service_account", target},
                                    {"credential_endpoint", endpoint}}}};
    milvus_storage::api::Properties props{
        {"milvus.talon.external_mode", std::string("1")},
        {PROPERTY_FS_TALON_COORDINATOR, std::string("talon:7000")}};
    InjectExternalSpecProperties(props, 42, "gs://bucket/path", valid.dump());
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
              "https://storage.googleapis.com");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "false");
    auto config = milvus_storage::FilesystemCache::resolve_config(
        props, "gs://storage.googleapis.com/bucket/path");
    ASSERT_TRUE(config.ok()) << config.status();
    EXPECT_EQ(config->gcp_target_service_account, target);
    EXPECT_EQ(config->credential_endpoint, endpoint);
    EXPECT_EQ(config->access_key_id, "");
    EXPECT_EQ(config->access_key_value, "");
    EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::Full);
    auto provider = milvus_storage::BuildGcpProviderFromConfig(*config);
    ASSERT_TRUE(provider.ok()) << provider.status();
    EXPECT_TRUE((*provider)->GetAWSCredentials().IsEmpty());
    EXPECT_NE(dynamic_cast<milvus_storage::GcpBrokerCredentialProvider*>(
                  provider->get()),
              nullptr);

    auto reject = [&](const nlohmann::json& spec) {
        milvus_storage::api::Properties denied;
        EXPECT_ANY_THROW(InjectExternalSpecProperties(
            denied, 42, "gs://bucket/path", spec.dump()));
    };
    auto spec = valid;
    spec["extfs"].erase("gcp_target_service_account");
    reject(spec);
    spec = valid;
    spec["extfs"]["use_iam"] = "true";
    reject(spec);
    spec = valid;
    spec["extfs"]["access_key_id"] = "key";
    reject(spec);
    spec = valid;
    spec["extfs"]["credential_endpoint"] = endpoint + "/other";
    reject(spec);
    for (const auto* key : {"role_arn",
                            "external_id",
                            "session_name",
                            "access_key_id",
                            "access_key_value",
                            "azure_client_id",
                            "azure_tenant_id"}) {
        spec = valid;
        spec["extfs"][key] = "inactive";
        reject(spec);
    }
    for (const auto* lifetime : {"900", "3600"}) {
        spec = valid;
        spec["extfs"]["load_frequency"] = lifetime;
        milvus_storage::api::Properties accepted;
        EXPECT_NO_THROW(InjectExternalSpecProperties(
            accepted, 42, "gs://bucket/path", spec.dump()));
    }
    for (const auto* lifetime : {"899", "3601"}) {
        spec = valid;
        spec["extfs"]["load_frequency"] = lifetime;
        reject(spec);
    }
    for (const auto& address : {"http://storage.googleapis.com",
                                "https://storage.googleapis.com.evil.example",
                                "https://googleapis.com"}) {
        spec = valid;
        spec["extfs"]["endpoint_url"] = address;
        reject(spec);
    }
    spec = valid;
    spec["extfs"]["use_ssl"] = "false";
    reject(spec);
}

// Direct target-SA impersonation keeps using the node identity; target alone
// selects impersonation, and use_iam=true is accepted as an optional spelling.
TEST(InjectExtfsAllowlist, GcpTargetServiceAccountWithOptionalIam) {
    const ServerIdentityAllowedScope server_identity;
    const std::string target = "reader@project.iam.gserviceaccount.com";
    for (bool use_iam : {false, true}) {
        nlohmann::json spec = {{"format", "parquet"},
                               {"extfs",
                                {{"cloud_provider", "gcp"},
                                 {"gcp_target_service_account", target}}}};
        if (use_iam) {
            spec["extfs"]["use_iam"] = "true";
        }
        milvus_storage::api::Properties props;
        InjectExternalSpecProperties(
            props, 42, "gs://bucket/path", spec.dump());
        EXPECT_EQ(std::get<std::string>(
                      props.at("extfs.42.gcp_target_service_account")),
                  target);
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")),
                  use_iam ? "true" : "false");
        EXPECT_EQ(props.count("extfs.42.credential_endpoint"), 0u);

        // The resolved filesystem must not inherit the library's default
        // HMAC keys, or GCP rejects them next to the target service account
        // while Talon is disabled.
        auto config = milvus_storage::FilesystemCache::resolve_config(
            props, "gs://storage.googleapis.com/bucket/path");
        ASSERT_TRUE(config.ok()) << config.status();
        EXPECT_EQ(config->access_key_id, "");
        EXPECT_EQ(config->access_key_value, "");
        EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::Disabled);
        EXPECT_EQ(config->gcp_target_service_account, target);
        EXPECT_TRUE(config->credential_endpoint.empty());
        auto provider = milvus_storage::BuildGcpProviderFromConfig(*config);
        ASSERT_TRUE(provider.ok()) << provider.status();
        EXPECT_TRUE((*provider)->GetAWSCredentials().IsEmpty());
        EXPECT_EQ(dynamic_cast<milvus_storage::GcpBrokerCredentialProvider*>(
                      provider->get()),
                  nullptr);
    }
}

TEST(InjectExtfsAllowlist, GcsEndpointUrisResolveWithExplicitPort) {
    const std::string broker =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(InitCredentialBrokerPolicy(
                    nlohmann::json::array(
                        {broker, broker + "?api-version=1&scope=a%2Fb+x"})
                        .dump())
                    .ok());
    for (const auto& extfs :
         std::vector<nlohmann::json>{{{"cloud_provider", "gcp"},
                                      {"use_iam", "true"},
                                      {"credential_endpoint", broker}},
                                     {{"cloud_provider", "gcp"},
                                      {"access_key_id", "ak"},
                                      {"access_key_value", "sk"}}}) {
        const auto spec =
            nlohmann::json{{"format", "parquet"}, {"extfs", extfs}}.dump();
        for (const auto* authority : {"storage.googleapis.com",
                                      "storage.googleapis.com:443",
                                      "STORAGE.GOOGLEAPIS.COM:443",
                                      "storage.googleapis.com:8443"}) {
            for (const auto* scheme : {"gs", "gcs"}) {
                for (const auto* key : {"dir/file.parquet", ""}) {
                    const auto source = std::string(scheme) + "://" +
                                        authority + "/events/" + key;
                    SCOPED_TRACE(source);
                    milvus_storage::api::Properties props;
                    InjectExternalSpecProperties(props, 42, source, spec);
                    auto config =
                        milvus_storage::FilesystemCache::resolve_config(props,
                                                                        source);
                    ASSERT_TRUE(config.ok()) << config.status();
                    EXPECT_EQ(config->address,
                              std::string("https://") + authority);
                    EXPECT_EQ(config->bucket_name, "events");
                }
            }
        }
    }
}

TEST(InjectExtfsAllowlist, S3CloudEndpointsResolveWithExplicitPort) {
    const ServerIdentityAllowedScope server_identity;
    struct Endpoint {
        const char* scheme;
        const char* provider;
        const char* region;
        const char* host;
    };
    for (const auto& endpoint :
         {Endpoint{"s3", "aws", "us-west-2", "s3.amazonaws.com"},
          Endpoint{"s3", "aws", "cn-north-1", "s3.cn-north-1.amazonaws.com.cn"},
          Endpoint{"oss",
                   "aliyun",
                   "cn-hangzhou",
                   "oss-cn-hangzhou-internal.aliyuncs.com"},
          Endpoint{
              "cos", "tencent", "ap-beijing", "cos.ap-beijing.myqcloud.com"},
          Endpoint{
              "s3", "tencent", "ap-beijing", "cos.ap-beijing.myqcloud.com"}}) {
        nlohmann::json spec = {{"extfs",
                                {{"cloud_provider", endpoint.provider},
                                 {"region", endpoint.region},
                                 {"use_iam", "true"}}}};
        const auto origin =
            std::string(endpoint.scheme) + "://" + endpoint.host + ":";
        for (const auto* port : {"443", "8443"}) {
            const auto source = origin + port + "/events/dir/file.parquet";
            SCOPED_TRACE(source);
            for (bool explicit_bucket : {false, true}) {
                auto input = spec;
                if (explicit_bucket) {
                    input["extfs"]["bucket_name"] = "events";
                }
                milvus_storage::api::Properties props;
                InjectExternalSpecProperties(props, 42, source, input.dump());
                auto config = milvus_storage::FilesystemCache::resolve_config(
                    props, source);
                ASSERT_TRUE(config.ok()) << config.status();
                EXPECT_EQ(config->bucket_name, "events");
                EXPECT_EQ(config->address,
                          std::string("https://") + endpoint.host + ":" + port);
            }
            auto mismatch = spec;
            mismatch["extfs"]["bucket_name"] = "archive";
            milvus_storage::api::Properties rejected;
            EXPECT_THROW(InjectExternalSpecProperties(
                             rejected, 42, source, mismatch.dump()),
                         milvus::SegcoreError);
        }
        for (const auto* port : {"", "0", "65536"}) {
            const auto source = origin + port + "/events/dir/file.parquet";
            SCOPED_TRACE(source);
            milvus_storage::api::Properties rejected;
            EXPECT_THROW(
                InjectExternalSpecProperties(rejected, 42, source, spec.dump()),
                milvus::SegcoreError);
        }
    }
}

TEST(InjectExtfsAllowlist, GcpPlainIamKeepsTrustedEndpointPolicy) {
    const ServerIdentityAllowedScope server_identity;
    // Injection must preserve plain IAM's existing endpoint policy. Actual
    // Bearer delivery still depends on the operator-trusted registry entry.
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    for (const auto* endpoint :
         {"https://gcs.internal:9443", "http://gcs.internal:9000"}) {
        nlohmann::json spec = {{"format", "parquet"},
                               {"extfs",
                                {{"cloud_provider", "gcp"},
                                 {"use_iam", "true"},
                                 {"endpoint_url", endpoint}}}};
        milvus_storage::api::Properties props;
        InjectExternalSpecProperties(
            props, 42, "s3://bucket/path", spec.dump());
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.address")),
                  endpoint);
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "true");
        EXPECT_EQ(
            std::get<std::string>(props.at("extfs.42.use_ssl")),
            std::string(endpoint).find("https://") == 0 ? "true" : "false");

        // The same endpoint is forbidden for a target, with or without a Broker.
        spec["extfs"]["gcp_target_service_account"] =
            "reader@project.iam.gserviceaccount.com";
        for (bool broker : {false, true}) {
            if (broker) {
                spec["extfs"].erase("use_iam");
                spec["extfs"]["credential_endpoint"] =
                    "https://broker.example.com/v1/credentials/assume-role";
            }
            milvus_storage::api::Properties denied;
            EXPECT_ANY_THROW(InjectExternalSpecProperties(
                denied, 42, "s3://bucket/path", spec.dump()));
        }
    }
}

// With a Broker endpoint, use_iam selects the Broker's own identity. Provider
// selection here requires the storage version that implements Broker IAM.
TEST(InjectExtfsAllowlist, GcpBrokerIamProviderAndValidation) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    const nlohmann::json valid = {{"format", "parquet"},
                                  {"extfs",
                                   {{"cloud_provider", "gcp"},
                                    {"use_iam", "true"},
                                    {"anonymous", "false"},
                                    {"credential_endpoint", endpoint}}}};
    milvus_storage::api::Properties props;
    props["extfs.42.anonymous"] = std::string("true");
    InjectExternalSpecProperties(props, 42, "gs://bucket/path", valid.dump());
    auto config = milvus_storage::FilesystemCache::resolve_config(
        props, "gs://storage.googleapis.com/bucket/path");
    ASSERT_TRUE(config.ok()) << config.status();
    EXPECT_TRUE(config->use_iam);
    EXPECT_TRUE(config->gcp_target_service_account.empty());
    EXPECT_EQ(config->credential_endpoint, endpoint);
    EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::Disabled);
    auto provider = milvus_storage::BuildGcpProviderFromConfig(*config);
    ASSERT_TRUE(provider.ok()) << provider.status();
    EXPECT_TRUE((*provider)->GetAWSCredentials().IsEmpty());
    EXPECT_NE(dynamic_cast<milvus_storage::GcpBrokerCredentialProvider*>(
                  provider->get()),
              nullptr);

    // Without a Broker endpoint the same IAM flag still selects node IAM.
    auto node_config = *config;
    node_config.credential_endpoint.clear();
    auto node_provider =
        milvus_storage::BuildGcpProviderFromConfig(node_config);
    ASSERT_TRUE(node_provider.ok()) << node_provider.status();
    EXPECT_TRUE((*node_provider)->GetAWSCredentials().IsEmpty());
    EXPECT_EQ(dynamic_cast<milvus_storage::GcpBrokerCredentialProvider*>(
                  node_provider->get()),
              nullptr);

    auto reject = [&](const nlohmann::json& spec) {
        milvus_storage::api::Properties denied;
        EXPECT_ANY_THROW(InjectExternalSpecProperties(
            denied, 42, "gs://bucket/path", spec.dump()));
    };
    auto spec = valid;
    spec["extfs"]["use_iam"] = "false";
    reject(spec);
    for (const auto* key : {"gcp_target_service_account",
                            "role_arn",
                            "external_id",
                            "session_name",
                            "access_key_id",
                            "access_key_value",
                            "azure_client_id",
                            "azure_tenant_id"}) {
        spec = valid;
        spec["extfs"][key] = "inactive";
        reject(spec);
    }
    spec = valid;
    spec["extfs"]["credential_endpoint"] = endpoint + "/other";
    reject(spec);
    for (const auto* lifetime : {"900", "3600"}) {
        spec = valid;
        spec["extfs"]["load_frequency"] = lifetime;
        milvus_storage::api::Properties accepted;
        EXPECT_NO_THROW(InjectExternalSpecProperties(
            accepted, 42, "gs://bucket/path", spec.dump()));
    }
    for (const auto* lifetime : {"899", "3601"}) {
        spec = valid;
        spec["extfs"]["load_frequency"] = lifetime;
        reject(spec);
    }
    for (const auto* address :
         {"http://storage.googleapis.com", "https://custom.example"}) {
        spec = valid;
        spec["extfs"]["endpoint_url"] = address;
        reject(spec);
    }
    spec = valid;
    spec["extfs"]["use_ssl"] = "false";
    reject(spec);
}

TEST(InjectExtfsAllowlist, AzureBrokerIamAndTargetModes) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    for (const auto* use_iam : {"true", "false", ""}) {
        SCOPED_TRACE(use_iam);
        const bool iam = std::string(use_iam) == "true";
        nlohmann::json valid = {{"format", "parquet"},
                                {"extfs",
                                 {{"cloud_provider", "azure"},
                                  {"region", "westus3"},
                                  {"bucket_name", "container"},
                                  {"anonymous", "false"},
                                  {"access_key_id", "account"},
                                  {"credential_endpoint", endpoint}}}};
        if (use_iam[0] != '\0') {
            valid["extfs"]["use_iam"] = use_iam;
        }
        if (!iam) {
            valid["extfs"]["azure_client_id"] = "client";
            valid["extfs"]["azure_tenant_id"] = "tenant";
        }
        milvus_storage::api::Properties props;
        InjectExternalSpecProperties(
            props, 42, "azure://core.windows.net/container/path", valid.dump());
        auto config = milvus_storage::FilesystemCache::resolve_config(
            props, "azure://core.windows.net/container/path");
        ASSERT_TRUE(config.ok()) << config.status();
        EXPECT_TRUE(config->IsAzureCredentialBrokerEnabled());
        EXPECT_EQ(config->use_iam, iam);
        EXPECT_EQ(config->GetCredentialEndpoint(), endpoint);
        EXPECT_EQ(config->UsesBrokerIam(), iam);
        EXPECT_EQ(config->access_key_id, "account");
        EXPECT_EQ(config->region, "westus3");
        EXPECT_EQ(config->bucket_name, "container");
        EXPECT_EQ(config->azure_client_id, iam ? "" : "client");
        EXPECT_EQ(config->azure_tenant_id, iam ? "" : "tenant");
        EXPECT_EQ(config->talon_mode, milvus_storage::TalonMode::Disabled);

        auto inject = [&](const nlohmann::json& spec) {
            milvus_storage::api::Properties result;
            InjectExternalSpecProperties(
                result,
                42,
                "azure://core.windows.net/container/path",
                spec.dump());
            return result;
        };
        auto conflicting = valid;
        conflicting["extfs"]["bucket_name"] = "other";
        EXPECT_ANY_THROW(inject(conflicting));
        milvus_storage::api::Properties regional;
        EXPECT_ANY_THROW(InjectExternalSpecProperties(
            regional, 42, "azure://container/path", conflicting.dump()));
        for (const auto* source :
             {"azure://core.windows.net/%63ontainer/path",
              "azure://core.windows.net/container%2Fpath"}) {
            SCOPED_TRACE(source);
            for (bool explicit_bucket : {false, true}) {
                auto candidate = valid;
                if (!explicit_bucket) {
                    candidate["extfs"].erase("bucket_name");
                }
                milvus_storage::api::Properties encoded;
                if (iam) {
                    EXPECT_ANY_THROW(InjectExternalSpecProperties(
                        encoded, 42, source, candidate.dump()));
                } else {
                    InjectExternalSpecProperties(
                        encoded, 42, source, candidate.dump());
                    auto resolved =
                        milvus_storage::FilesystemCache::resolve_config(encoded,
                                                                        source);
                    ASSERT_TRUE(resolved.ok()) << resolved.status();
                    EXPECT_EQ(resolved->bucket_name, "container");
                }
            }
        }
        for (const auto* key : {"access_key_id", "region"}) {
            auto spec = valid;
            spec["extfs"].erase(key);
            if (iam && std::string(key) == "region") {
                EXPECT_NO_THROW(inject(spec));
            } else {
                EXPECT_ANY_THROW(inject(spec));
            }
        }
        for (const auto* key :
             {"access_key_value", "role_arn", "gcp_target_service_account"}) {
            auto spec = valid;
            spec["extfs"][key] = "inactive";
            EXPECT_ANY_THROW(inject(spec));
        }
        // Target mode predates Broker IAM: persisted specs may carry the S3
        // role fields, which Azure never reads.
        for (const auto* key : {"external_id", "session_name"}) {
            auto spec = valid;
            spec["extfs"][key] = "unused";
            if (iam) {
                EXPECT_ANY_THROW(inject(spec));
            } else {
                EXPECT_NO_THROW(inject(spec));
            }
        }
        if (iam) {
            // Without a region the host of a Milvus-form URI is the storage
            // authority, including at a container root. The storage URI
            // parser needs the separator after the container.
            auto root = valid;
            root["extfs"].erase("region");
            milvus_storage::api::Properties root_props;
            InjectExternalSpecProperties(root_props,
                                         42,
                                         "azure://core.windows.net/container/",
                                         root.dump());
            auto root_config = milvus_storage::FilesystemCache::resolve_config(
                root_props, "azure://core.windows.net/container/");
            ASSERT_TRUE(root_config.ok()) << root_config.status();
            EXPECT_EQ(root_config->address, "core.windows.net");
            EXPECT_EQ(root_config->bucket_name, "container");
            EXPECT_TRUE(root_config->region.empty());
        }
        auto spec = valid;
        spec["extfs"]["anonymous"] = "true";
        EXPECT_ANY_THROW(inject(spec));
        for (const auto* key : {"azure_client_id", "azure_tenant_id"}) {
            spec = valid;
            if (iam)
                spec["extfs"][key] = "inactive";
            else
                spec["extfs"].erase(key);
            EXPECT_ANY_THROW(inject(spec));
        }
        spec = valid;
        spec["extfs"]["credential_endpoint"] = endpoint + "/unlisted";
        EXPECT_ANY_THROW(inject(spec));
        spec = valid;
        spec["extfs"]["azure_credential_endpoint"] = endpoint + "/conflict";
        EXPECT_ANY_THROW(inject(spec));
        spec = valid;
        spec["extfs"]["azure_credential_endpoint"] =
            "HTTPS://BROKER.example.com:443/v1/credentials/assume-role";
        auto aliased = inject(spec);
        EXPECT_EQ(aliased.count("extfs.42.azure_credential_endpoint"),
                  iam ? 0u : 1u);
        spec["extfs"].erase("credential_endpoint");
        EXPECT_NO_THROW(inject(spec));
        if (iam) {
            for (const auto* lifetime : {"900", "3600"}) {
                spec = valid;
                spec["extfs"]["load_frequency"] = lifetime;
                EXPECT_NO_THROW(inject(spec));
            }
            for (const auto* lifetime : {"899", "3601"}) {
                spec = valid;
                spec["extfs"]["load_frequency"] = lifetime;
                EXPECT_ANY_THROW(inject(spec));
            }
        }
    }
}

// A target role goes through the Broker on Aliyun and Tencent as it does on
// AWS: the role reaches milvus-storage, which names the cloud in the request.
TEST(InjectExtfsAllowlist, S3BrokerTargetRoleAcrossClouds) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    const std::vector<std::pair<std::string, std::string>> roles = {
        {"aws", "arn:aws:iam::123456789012:role/reader"},
        {"aliyun", "acs:ram::1234567890123456:role/reader"},
        {"tencent", "qcs::cam::uin/100000000001:roleName/reader"}};
    for (const auto& [cloud, role] : roles) {
        SCOPED_TRACE(cloud);
        const nlohmann::json valid = {{"format", "parquet"},
                                      {"extfs",
                                       {{"cloud_provider", cloud},
                                        {"region", "us-west-2"},
                                        {"role_arn", role},
                                        {"external_id", "external-id"},
                                        {"credential_endpoint", endpoint}}}};
        for (const auto* use_iam : {"false", ""}) {
            auto spec = valid;
            if (use_iam[0] != '\0') {
                spec["extfs"]["use_iam"] = use_iam;
            }
            milvus_storage::api::Properties props;
            props["milvus.talon.external_mode"] = uint32_t{2};
            props[PROPERTY_FS_TALON_COORDINATOR] = std::string("talon:7000");
            InjectExternalSpecProperties(
                props, 42, "s3://bucket/path", spec.dump());
            auto address = std::get<std::string>(props.at("extfs.42.address"));
            auto scheme_end = address.find("://");
            if (scheme_end != std::string::npos) {
                address = address.substr(scheme_end + 3);
            }
            auto config = milvus_storage::FilesystemCache::resolve_config(
                props, "s3://" + address + "/bucket/path");
            ASSERT_TRUE(config.ok()) << config.status();
            EXPECT_TRUE(config->IsAwsCredentialBrokerEnabled());
            EXPECT_FALSE(config->use_iam);
            EXPECT_EQ(config->cloud_provider, cloud);
            EXPECT_EQ(config->role_arn, role);
            EXPECT_EQ(config->external_id, "external-id");
            EXPECT_EQ(config->credential_endpoint, endpoint);
            EXPECT_EQ(config->access_key_id, "");
            EXPECT_EQ(config->access_key_value, "");
            EXPECT_EQ(config->talon_mode,
                      milvus_storage::TalonMode::SmallReads);
        }
        // A target role and the Broker's own identity are different modes.
        auto spec = valid;
        spec["extfs"]["use_iam"] = "true";
        milvus_storage::api::Properties denied;
        EXPECT_ANY_THROW(InjectExternalSpecProperties(
            denied, 42, "s3://bucket/path", spec.dump()));
    }
}

// A Broker or Bearer lifetime is plain decimal digits. milvus-storage parses
// it with std::from_chars, which rejects a sign, so accepted values are
// carried through to the storage configuration.
TEST(InjectExtfsAllowlist, CredentialLifetimeIsPlainDecimal) {
    const ServerIdentityAllowedScope server_identity;
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    struct Mode {
        std::string name;
        std::string source;
        std::string resolved;
        nlohmann::json extfs;
    };
    const std::vector<Mode> modes = {
        {"gcp broker target",
         "gs://bucket/path",
         "gs://storage.googleapis.com/bucket/path",
         {{"cloud_provider", "gcp"},
          {"gcp_target_service_account",
           "reader@project.iam.gserviceaccount.com"},
          {"credential_endpoint", endpoint}}},
        {"gcp broker iam",
         "gs://bucket/path",
         "gs://storage.googleapis.com/bucket/path",
         {{"cloud_provider", "gcp"},
          {"use_iam", "true"},
          {"credential_endpoint", endpoint}}},
        {"gcp direct target",
         "gs://bucket/path",
         "gs://storage.googleapis.com/bucket/path",
         {{"cloud_provider", "gcp"},
          {"gcp_target_service_account",
           "reader@project.iam.gserviceaccount.com"}}},
        {"azure broker iam",
         "azure://core.windows.net/container/path",
         "azure://core.windows.net/container/path",
         {{"cloud_provider", "azure"},
          {"use_iam", "true"},
          {"access_key_id", "account"},
          {"credential_endpoint", endpoint}}}};
    for (const auto& mode : modes) {
        SCOPED_TRACE(mode.name);
        const std::vector<std::pair<std::string, int32_t>> accepted = {
            {"900", 900}, {"0900", 900}, {"3600", 3600}};
        for (const auto& [lifetime, seconds] : accepted) {
            SCOPED_TRACE(lifetime);
            nlohmann::json spec = {{"format", "parquet"},
                                   {"extfs", mode.extfs}};
            spec["extfs"]["load_frequency"] = lifetime;
            milvus_storage::api::Properties props;
            InjectExternalSpecProperties(props, 42, mode.source, spec.dump());
            auto config = milvus_storage::FilesystemCache::resolve_config(
                props, mode.resolved);
            ASSERT_TRUE(config.ok()) << config.status();
            EXPECT_EQ(config->load_frequency, seconds);
        }
        for (const auto* lifetime : {"+900",
                                     "-900",
                                     " 900",
                                     "900 ",
                                     "9e2",
                                     "0x384",
                                     "900.0",
                                     "99999999999999999999"}) {
            SCOPED_TRACE(lifetime);
            nlohmann::json spec = {{"format", "parquet"},
                                   {"extfs", mode.extfs}};
            spec["extfs"]["load_frequency"] = lifetime;
            milvus_storage::api::Properties denied;
            EXPECT_ANY_THROW(InjectExternalSpecProperties(
                denied, 42, mode.source, spec.dump()));
        }
    }
}

// Go admission stores extfs values as strings, with null for an unset field.
// Any other value is corrupted or bypassed metadata: skipping it could select
// another credential mode, so injection fails.
TEST(InjectExtfsAllowlist, NonStringExtfsValueIsRejected) {
    const ServerIdentityAllowedScope server_identity;
    const std::vector<std::string> rejected = {
        R"({"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true","credential_endpoint":1}})",
        R"({"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":true}})",
        R"({"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":["sk"]}})",
        R"({"format":"parquet","extfs":{"cloud_provider":"aws","region":{"name":"us-west-2"},"use_iam":"true"}})"};
    for (const auto& spec : rejected) {
        SCOPED_TRACE(spec);
        milvus_storage::api::Properties props;
        EXPECT_ANY_THROW(
            InjectExternalSpecProperties(props, 42, "s3://bucket/path", spec));
    }

    milvus_storage::api::Properties props;
    InjectExternalSpecProperties(
        props,
        42,
        "s3://bucket/path",
        R"({"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true","role_arn":null,"credential_endpoint":null,"unknown_key":1}})");
    EXPECT_EQ(std::get<std::string>(props.at("extfs.42.use_iam")), "true");
    EXPECT_EQ(props.count("extfs.42.role_arn"), 0u);
    EXPECT_EQ(props.count("extfs.42.credential_endpoint"), 0u);
    EXPECT_EQ(props.count("extfs.42.unknown_key"), 0u);
}

TEST(InjectExtfsAllowlist, StorageTypeMustBeRemote) {
    const auto spec = [](const char* storage_type) {
        return nlohmann::json{{"format", "parquet"},
                              {"extfs",
                               {{"storage_type", storage_type},
                                {"cloud_provider", "aws"},
                                {"region", "us-west-2"},
                                {"access_key_id", "ak"},
                                {"access_key_value", "sk"}}}}
            .dump();
    };
    for (const auto* storage_type :
         {"local", "LOCAL", "minio", "opendal", " remote"}) {
        SCOPED_TRACE(storage_type);
        milvus_storage::api::Properties props;
        EXPECT_THROW(InjectExternalSpecProperties(
                         props, 42, "s3://bucket/path", spec(storage_type)),
                     milvus::SegcoreError);
    }
    for (const auto* storage_type : {"remote", ""}) {
        SCOPED_TRACE(storage_type);
        milvus_storage::api::Properties props;
        EXPECT_NO_THROW(InjectExternalSpecProperties(
            props, 42, "s3://bucket/path", spec(storage_type)));
        EXPECT_EQ(std::get<std::string>(props.at("extfs.42.storage_type")),
                  "remote");
    }
}

TEST(InjectExtfsAllowlist, ServerIdentityRequiresPolicy) {
    const std::string endpoint =
        "https://broker.example.com/v1/credentials/assume-role";
    ASSERT_TRUE(
        InitCredentialBrokerPolicy(
            std::string(
                R"(["https://broker.example.com/v1/credentials/assume-role","https://broker.example.com/v1/credentials/assume-role?api-version=1&scope=a%2Fb+x"])"))
            .ok());
    struct Case {
        const char* source;
        nlohmann::json extfs;
    };
    const std::vector<Case> server_identity = {
        {"s3://bucket/path",
         {{"cloud_provider", "aws"},
          {"region", "us-west-2"},
          {"use_iam", "true"}}},
        // milvus-storage reads booleans case-insensitively.
        {"s3://bucket/path",
         {{"cloud_provider", "aws"},
          {"region", "us-west-2"},
          {"use_iam", "TRUE"}}},
        {"s3://bucket/path",
         {{"cloud_provider", "aws"},
          {"region", "us-west-2"},
          {"role_arn", "arn:aws:iam::123456789012:role/reader"}}},
        {"gs://bucket/path", {{"cloud_provider", "gcp"}, {"use_iam", "true"}}},
        {"gs://bucket/path",
         {{"cloud_provider", "gcp"},
          {"gcp_target_service_account",
           "reader@project.iam.gserviceaccount.com"}}},
        {"azure://core.windows.net/container/path",
         {{"cloud_provider", "azure"},
          {"use_iam", "true"},
          {"access_key_id", "account"}}}};
    for (const auto& c : server_identity) {
        SCOPED_TRACE(c.extfs.dump());
        const auto spec =
            nlohmann::json{{"format", "parquet"}, {"extfs", c.extfs}}.dump();
        ExpectServerIdentityDenied(c.source, spec);
        const ServerIdentityAllowedScope server_identity_allowed;
        milvus_storage::api::Properties props;
        EXPECT_NO_THROW(
            InjectExternalSpecProperties(props, 42, c.source, spec));
    }
    // Explicit keys, anonymous access and Brokers do not depend on it.
    for (const auto& extfs :
         std::vector<nlohmann::json>{{{"cloud_provider", "aws"},
                                      {"region", "us-west-2"},
                                      {"access_key_id", "ak"},
                                      {"access_key_value", "sk"}},
                                     {{"cloud_provider", "aws"},
                                      {"region", "us-west-2"},
                                      {"anonymous", "true"}},
                                     {{"cloud_provider", "aws"},
                                      {"region", "us-west-2"},
                                      {"use_iam", "true"},
                                      {"credential_endpoint", endpoint}},
                                     {{"cloud_provider", "aws"},
                                      {"region", "us-west-2"},
                                      {"role_arn", "target-role"},
                                      {"credential_endpoint", endpoint}}}) {
        SCOPED_TRACE(extfs.dump());
        milvus_storage::api::Properties props;
        EXPECT_NO_THROW(InjectExternalSpecProperties(
            props,
            42,
            "s3://bucket/path",
            nlohmann::json{{"format", "parquet"}, {"extfs", extfs}}.dump()));
    }
}

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/http/HttpClient.h>
#include <aws/core/http/HttpClientFactory.h>
#include <aws/core/http/standard/StandardHttpRequest.h>
#include <aws/core/http/standard/StandardHttpResponse.h>

#include <cstdio>
#include <cstdlib>
#include <functional>
#include "milvus-storage/filesystem/s3/s3_filesystem_producer.h"

namespace milvus::storage {
namespace {

class InstanceProfileHttpClient : public Aws::Http::HttpClient {
 public:
    mutable int metadata_requests = 0;

    std::shared_ptr<Aws::Http::HttpResponse>
    MakeRequest(const std::shared_ptr<Aws::Http::HttpRequest>& request,
                Aws::Utils::RateLimits::RateLimiterInterface*,
                Aws::Utils::RateLimits::RateLimiterInterface*) const override {
        auto response =
            Aws::MakeShared<Aws::Http::Standard::StandardHttpResponse>(
                "InstanceProfileHttp", request);
        response->SetResponseCode(Aws::Http::HttpResponseCode::OK);
        if (request->GetUri().GetAuthority() != "169.254.169.254") {
            ADD_FAILURE() << "Unexpected HTTP request: "
                          << request->GetUri().GetURIString();
            response->SetResponseCode(Aws::Http::HttpResponseCode::BAD_REQUEST);
            return response;
        }
        ++metadata_requests;
        const auto& path = request->GetUri().GetPath();
        if (path == "/latest/api/token") {
            response->GetResponseBody() << "test-imds-token";
        } else if (path == "/latest/meta-data/placement/availability-zone") {
            response->GetResponseBody() << "us-east-1a";
        } else if (path == "/latest/meta-data/iam/security-credentials") {
            response->GetResponseBody() << "test-node-role";
        } else if (path ==
                   "/latest/meta-data/iam/security-credentials/"
                   "test-node-role") {
            response->GetResponseBody()
                << R"({"Code":"Success","AccessKeyId":"NODE_AK",)"
                   R"("SecretAccessKey":"NODE_SK","Token":"NODE_TOKEN",)"
                   R"("Expiration":"2099-01-01T00:00:00Z"})";
        } else {
            ADD_FAILURE() << "Unexpected IMDS path: " << path;
        }
        return response;
    }
};

class InstanceProfileHttpFactory : public Aws::Http::HttpClientFactory {
 public:
    std::shared_ptr<InstanceProfileHttpClient> http =
        std::make_shared<InstanceProfileHttpClient>();

    std::shared_ptr<Aws::Http::HttpClient>
    CreateHttpClient(
        const Aws::Client::ClientConfiguration& config) const override {
        return http;
    }

    std::shared_ptr<Aws::Http::HttpRequest>
    CreateHttpRequest(
        const Aws::String& uri,
        Aws::Http::HttpMethod method,
        const Aws::IOStreamFactory& stream_factory) const override {
        return CreateHttpRequest(Aws::Http::URI(uri), method, stream_factory);
    }

    std::shared_ptr<Aws::Http::HttpRequest>
    CreateHttpRequest(
        const Aws::Http::URI& uri,
        Aws::Http::HttpMethod method,
        const Aws::IOStreamFactory& stream_factory) const override {
        auto request =
            std::make_shared<Aws::Http::Standard::StandardHttpRequest>(uri,
                                                                       method);
        request->SetResponseStreamFactory(stream_factory);
        return request;
    }
};

// Each test runs in a fresh process because SDK initialization and default
// region configuration are cached globally (also by other Milvus test suites).
void
RunWithInstanceProfileSdk(
    const std::function<void(InstanceProfileHttpClient&)>& test) {
    setenv("AWS_EC2_METADATA_DISABLED", "true", 1);
    setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", "http://169.254.169.254", 1);
    setenv("AWS_CONFIG_FILE", "/dev/null", 1);
    setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null", 1);
    unsetenv("AWS_REGION");
    unsetenv("AWS_DEFAULT_REGION");
    auto factory = std::make_shared<InstanceProfileHttpFactory>();
    Aws::SDKOptions options;
    options.httpOptions.httpClientFactory_create_fn = [factory] {
        return factory;
    };
    Aws::InitAPI(options);
    test(*factory->http);
    Aws::ShutdownAPI(options);
    const auto* result =
        ::testing::UnitTest::GetInstance()->current_test_info()->result();
    for (int i = 0; i < result->total_part_count(); ++i) {
        const auto& part = result->GetTestPartResult(i);
        if (part.failed()) {
            std::fprintf(stderr,
                         "%s:%d: %s\n",
                         part.file_name(),
                         part.line_number(),
                         part.message());
        }
    }
    std::_Exit(result->Failed() ? 1 : 0);
}

class AwsInstanceProfileDeathTest : public ::testing::Test {
    void
    SetUp() override {
        ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    }
};

TEST_F(AwsInstanceProfileDeathTest,
       NativeAwsIamUsesInstanceProfileCredentialsWhenEnabled) {
    ASSERT_EXIT(
        RunWithInstanceProfileSdk([](InstanceProfileHttpClient& http) {
            for (const auto* key : {"AWS_ACCESS_KEY_ID",
                                    "AWS_SECRET_ACCESS_KEY",
                                    "AWS_SESSION_TOKEN",
                                    "AWS_ROLE_ARN",
                                    "AWS_WEB_IDENTITY_TOKEN_FILE",
                                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                                    "AWS_CONTAINER_CREDENTIALS_FULL_URI"}) {
                unsetenv(key);
            }
            setenv("AWS_EC2_METADATA_ENABLE", "true", 1);
            setenv("AWS_EC2_METADATA_DISABLED", "false", 1);
            milvus_storage::ArrowFileSystemConfig config;
            config.cloud_provider = "aws";
            config.region = "us-west-2";
            config.use_iam = true;
            auto options =
                milvus_storage::S3FileSystemProducer(config).CreateS3Options();
            ASSERT_TRUE(options.ok()) << options.status();
            const auto credentials =
                options->credentials_provider->GetAWSCredentials();
            EXPECT_EQ(credentials.GetAWSAccessKeyId(), "NODE_AK");
            EXPECT_EQ(credentials.GetAWSSecretKey(), "NODE_SK");
            EXPECT_EQ(credentials.GetSessionToken(), "NODE_TOKEN");
            EXPECT_GT(http.metadata_requests, 0);
        }),
        ::testing::ExitedWithCode(0),
        "");
}

}  // namespace
}  // namespace milvus::storage

TEST(SchemaExternalColumns, OrdinaryStructChildrenSharePhysicalParent) {
    milvus::proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/data");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_name("pk");
    pk->set_fieldid(100);
    pk->set_data_type(milvus::proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_external_field("raw_items");
    parent->set_fieldid(200);
    for (int64_t i = 0; i < 2; ++i) {
        auto* child = parent->add_fields();
        child->set_name(i == 0 ? "items[a]" : "items[b]");
        child->set_fieldid(101 + i);
        child->set_data_type(milvus::proto::schema::DataType::Array);
        child->set_element_type(milvus::proto::schema::DataType::Int64);
        child->set_nullable(true);
        child->set_external_field(i == 0 ? "raw_items[a]" : "raw_items[b]");
    }
    auto schema = Schema::ParseFrom(source);
    EXPECT_EQ(*schema->GetExternalColumnNames(),
              std::vector<std::string>{"raw_items"});
    EXPECT_EQ(schema->GetPhysicalColumnName(FieldId(101)), "raw_items");
    EXPECT_EQ(schema->GetPhysicalColumnName(FieldId(102)), "raw_items");
    const auto projections =
        schema->GetOrdinaryStructProjections(schema->get_field_ids());
    ASSERT_EQ(projections.size(), 1);
    EXPECT_EQ(projections.at("raw_items").parent_field_id, FieldId(200));
    EXPECT_EQ(projections.at("raw_items").child_field_ids,
              (std::vector<FieldId>{FieldId(101), FieldId(102)}));
    milvus::proto::schema::FieldSchema field;
    field.set_name("items[a]");
    field.set_fieldid(101);
    field.set_data_type(milvus::proto::schema::DataType::Array);
    field.set_element_type(milvus::proto::schema::DataType::Int64);
    field.set_external_field("raw_items[a]");
    auto mapping = milvus::ResolvePhysicalColumnMapping(false, field);
    EXPECT_EQ(mapping.schema_column_name, "items[a]");
    EXPECT_EQ(mapping.storage_column_name, "raw_items");
    EXPECT_TRUE(mapping.is_external_column);
    EXPECT_EQ(
        milvus::ResolvePhysicalColumnMapping(true, field).storage_column_name,
        "101");
}

namespace {

// Storage take can return separate chunks for rows read from different files.
// Keep those chunks intact instead of letting compute::Take combine them.
class ChunkedTakeResultReader : public MockTakeReader {
 public:
    using MockTakeReader::MockTakeReader;
    size_t calls = 0;

    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>& row_indices,
         size_t,
         const std::shared_ptr<std::vector<std::string>>&) override {
        ++calls;
        EXPECT_EQ(row_indices, (std::vector<int64_t>{0, 1, 2, 3}));
        return table_;
    }
};

class ExternalTakeStructParentTest : public ::testing::TestWithParam<bool> {};

TEST_P(ExternalTakeStructParentTest, CombinesPhysicalParentOncePerRequest) {
    proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/data");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_name("pk");
    pk->set_fieldid(100);
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_fieldid(200);
    for (int64_t i = 0; i < 2; ++i) {
        auto* child = parent->add_fields();
        child->set_name(i == 0 ? "items[a]" : "items[b]");
        child->set_fieldid(101 + i);
        child->set_data_type(proto::schema::DataType::Array);
        child->set_element_type(proto::schema::DataType::Int64);
        child->set_nullable(true);
        child->set_external_field(child->name());
    }
    auto schema = Schema::ParseFrom(source);
    auto* pool = arrow::default_memory_pool();
    auto a = std::make_shared<arrow::Int64Builder>();
    auto b = std::make_shared<arrow::Int64Builder>();
    auto objects = std::make_shared<arrow::StructBuilder>(
        arrow::struct_({arrow::field("a", arrow::int64()),
                        arrow::field("b", arrow::int64())}),
        pool,
        std::vector<std::shared_ptr<arrow::ArrayBuilder>>{a, b});
    arrow::ListBuilder lists(pool, objects);
    ASSERT_TRUE(lists.Append().ok());
    for (int64_t value : {10, 11}) {
        ASSERT_TRUE(objects->Append().ok());
        ASSERT_TRUE(a->Append(value).ok());
        ASSERT_TRUE(b->Append(value + 100).ok());
    }
    ASSERT_TRUE(lists.AppendNull().ok());
    auto first = lists.Finish().ValueOrDie();
    ASSERT_TRUE(lists.Append().ok());  // Valid empty array.
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(objects->Append().ok());
    ASSERT_TRUE(a->Append(30).ok());
    ASSERT_TRUE(b->Append(130).ok());
    auto second = lists.Finish().ValueOrDie();
    arrow::ArrayVector chunks{first, second};
    const auto before_concat = pool->total_bytes_allocated();
    auto combined = arrow::Concatenate(chunks).ValueOrDie();
    const auto concat_bytes = pool->total_bytes_allocated() - before_concat;
    ASSERT_GT(concat_bytes, 0);
    auto arrow_schema = arrow::schema({arrow::field("items", first->type())});
    auto single_table = arrow::Table::Make(
        arrow_schema, {std::make_shared<arrow::ChunkedArray>(combined)});
    auto multi_table = arrow::Table::Make(
        arrow_schema, {std::make_shared<arrow::ChunkedArray>(chunks)});
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    auto reader = std::make_unique<ChunkedTakeResultReader>(single_table);
    auto* reader_ptr = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    segment->SetUseTakeForOutputForTesting(true);
    query::RetrievePlan retrieve(schema);
    query::Plan search(schema);
    // Deliberately reverse child order as well as row order.
    retrieve.field_ids_ = {FieldId(102), FieldId(101)};
    search.target_entries_ = retrieve.field_ids_;
    const std::vector<int64_t> offsets{3, 0, 1, 2, 3};
    auto verify = [&](const DataArray& data, int64_t field_id) {
        EXPECT_EQ(data.field_id(), field_id);
        const auto& valid_data = GetFieldDataRowValidData(data);
        ASSERT_EQ(valid_data.size(), offsets.size());
        const auto& arrays = data.scalars().array_data();
        EXPECT_EQ(arrays.element_type(), proto::schema::DataType::Int64);
        ASSERT_EQ(arrays.data_size(), offsets.size());
        const int64_t delta = field_id == 102 ? 100 : 0;
        const std::vector<std::vector<int64_t>> expected{
            {30 + delta}, {10 + delta, 11 + delta}, {}, {}, {30 + delta}};
        for (size_t row = 0; row < offsets.size(); ++row) {
            EXPECT_EQ(valid_data[row], row != 2);
            const auto& values = arrays.data(row).long_data().data();
            EXPECT_EQ(std::vector<int64_t>(values.begin(), values.end()),
                      expected[row]);
        }
    };
    auto run = [&]() {
        // All fixtures are prepared before measuring the synchronous take call.
        auto result = std::make_unique<proto::segcore::RetrieveResults>();
        SearchResult search_result;
        const auto before = pool->total_bytes_allocated();
        const bool ok =
            GetParam()
                ? segment->TestTryTakeForSearch(
                      &search, offsets.data(), offsets.size(), search_result)
                : segment->TryTakeForRetrieve(&retrieve,
                                              result,
                                              offsets.data(),
                                              offsets.size(),
                                              false,
                                              false);
        const auto bytes = pool->total_bytes_allocated() - before;
        EXPECT_TRUE(ok);
        if (GetParam()) {
            EXPECT_EQ(search_result.output_fields_data_.size(), 2);
            for (auto id : search.target_entries_) {
                auto it = search_result.output_fields_data_.find(id);
                EXPECT_NE(it, search_result.output_fields_data_.end());
                if (it != search_result.output_fields_data_.end()) {
                    verify(*it->second, id.get());
                }
            }
        } else {
            EXPECT_EQ(result->fields_data_size(), 2);
            for (int i = 0; i < result->fields_data_size(); ++i) {
                verify(result->fields_data(i), retrieve.field_ids_[i].get());
            }
        }
        return bytes;
    };
    const auto single_bytes = run();
    reader_ptr->table_ = multi_table;
    EXPECT_EQ(run() - single_bytes, concat_bytes);
    // A second request must combine again, rather than reuse stale parent data.
    EXPECT_EQ(run() - single_bytes, concat_bytes);
}

TEST_P(ExternalTakeStructParentTest, EmptyPhysicalColumnFallsBack) {
    auto info = BuildExternalSchema();
    auto schema = info.schema;
    auto field_id = info.int64_id;
    auto empty = std::make_shared<arrow::ChunkedArray>(arrow::ArrayVector{},
                                                       arrow::int64());
    auto table = arrow::Table::Make(
        arrow::schema({arrow::field("int64_col", arrow::int64())}), {empty});
    SegmentSealedUPtr holder;
    auto* segment = CreateExternalSegment(holder, schema);
    auto reader = std::make_unique<ChunkedTakeResultReader>(table);
    auto* reader_ptr = reader.get();
    segment->SetReaderForTesting(std::move(reader));
    segment->SetUseTakeForOutputForTesting(true);
    query::RetrievePlan retrieve(schema);
    query::Plan search(schema);
    retrieve.field_ids_ = {field_id};
    search.target_entries_ = {field_id};
    const std::vector<int64_t> offsets{0, 1, 2, 3};
    auto result = std::make_unique<proto::segcore::RetrieveResults>();
    SearchResult search_result;
    const bool ok =
        GetParam() ? segment->TestTryTakeForSearch(
                         &search, offsets.data(), offsets.size(), search_result)
                   : segment->TryTakeForRetrieve(&retrieve,
                                                 result,
                                                 offsets.data(),
                                                 offsets.size(),
                                                 false,
                                                 false);
    EXPECT_FALSE(ok);
    EXPECT_EQ(reader_ptr->calls, 1);
    EXPECT_TRUE(search_result.output_fields_data_.empty());
    EXPECT_EQ(result->fields_data_size(), 0);
}

INSTANTIATE_TEST_SUITE_P(RetrieveAndSearch,
                         ExternalTakeStructParentTest,
                         ::testing::Bool());

}  // namespace
