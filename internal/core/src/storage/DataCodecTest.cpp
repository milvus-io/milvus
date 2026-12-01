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

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/io/memory.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <folly/FBVector.h>
#include <gtest/gtest.h>
#include <simdjson.h>
#include <string.h>
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/Array.h"
#include "common/ChunkWriter.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/Geometry.h"
#include "common/Json.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "geos_c.h"
#include "gtest/gtest.h"
#include "knowhere/object.h"
#include "knowhere/operands.h"
#include "knowhere/sparse_utils.h"
#include "pb/schema.pb.h"
#include "simdjson/padded_string.h"
#include "storage/DataCodec.h"
#include "storage/IndexData.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"

using namespace milvus;

namespace {

using ExternalSparseTestRow = std::optional<
    std::vector<std::pair<std::optional<int64_t>, std::optional<double>>>>;

template <typename IndexBuilder = arrow::Int64Builder,
          typename ValueBuilder = arrow::DoubleBuilder>
std::shared_ptr<arrow::Array>
MakeExternalSparseArray(bool as_map,
                        const std::vector<ExternalSparseTestRow>& rows) {
    auto indices = std::make_shared<IndexBuilder>();
    auto values = std::make_shared<ValueBuilder>();
    auto index_lists = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), indices);
    auto value_lists = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), values);
    arrow::MapBuilder map(arrow::default_memory_pool(), indices, values);
    for (const auto& row : rows) {
        if (!row) {
            if (as_map) {
                EXPECT_TRUE(map.AppendNull().ok());
            } else {
                EXPECT_TRUE(index_lists->AppendNull().ok());
                EXPECT_TRUE(value_lists->AppendNull().ok());
            }
            continue;
        }
        if (as_map) {
            EXPECT_TRUE(map.Append().ok());
        } else {
            EXPECT_TRUE(index_lists->Append().ok());
            EXPECT_TRUE(value_lists->Append().ok());
        }
        for (const auto& [index, value] : *row) {
            EXPECT_TRUE(index ? indices->Append(*index).ok()
                              : indices->AppendNull().ok());
            EXPECT_TRUE(value ? values->Append(*value).ok()
                              : values->AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> result;
    if (as_map) {
        EXPECT_TRUE(map.Finish(&result).ok());
    } else {
        std::shared_ptr<arrow::Array> a, b;
        EXPECT_TRUE(index_lists->Finish(&a).ok());
        EXPECT_TRUE(value_lists->Finish(&b).ok());
        // Reverse the fields to verify name-based resolution.
        result = std::make_shared<arrow::StructArray>(
            arrow::struct_({arrow::field("values", b->type()),
                            arrow::field("indices", a->type())}),
            rows.size(),
            arrow::ArrayVector{b, a},
            a->null_bitmap(),
            a->null_count());
    }
    return result;
}

void
ExpectArraysEqualForTest(const Array& left, const Array& right) {
    proto::schema::ScalarField left_output;
    proto::schema::ScalarField right_output;
    left.output_data(left_output);
    right.output_data(right_output);
    EXPECT_EQ(left.get_element_type(), right.get_element_type());
    EXPECT_EQ(left.length(), right.length());
    EXPECT_EQ(left_output.SerializeAsString(),
              right_output.SerializeAsString());
}

FieldMeta
MakeExternalFieldMetaForTest(DataType data_type,
                             DataType element_type = DataType::NONE,
                             bool nullable = false,
                             int64_t dim = 0) {
    proto::schema::FieldSchema field_schema;
    field_schema.set_fieldid(1000);
    field_schema.set_name("field");
    field_schema.set_external_field("field_col");
    field_schema.set_data_type(ToProtoDataType(data_type));
    field_schema.set_nullable(nullable);
    if (element_type != DataType::NONE) {
        field_schema.set_element_type(ToProtoDataType(element_type));
    }
    if (IsStringDataType(data_type)) {
        auto* max_length = field_schema.add_type_params();
        max_length->set_key("max_length");
        max_length->set_value("1024");
    }
    if (IsVectorDataType(data_type) &&
        !IsSparseFloatVectorDataType(data_type)) {
        auto* dim_param = field_schema.add_type_params();
        dim_param->set_key("dim");
        dim_param->set_value(std::to_string(dim));
    }
    return FieldMeta::ParseFrom(field_schema);
}

template <size_t N>
void
AppendFloatVectorBytes(arrow::UInt8Builder& builder,
                       const std::array<float, N>& row) {
    auto bytes = reinterpret_cast<const uint8_t*>(row.data());
    for (size_t i = 0; i < sizeof(float) * row.size(); ++i) {
        ASSERT_TRUE(builder.Append(bytes[i]).ok());
    }
}

template <size_t N>
void
AssertFixedSizeBinaryRows(const std::shared_ptr<arrow::Array>& array,
                          const std::array<float, N>& row0,
                          const std::array<float, N>& row1) {
    auto fsb_array =
        std::static_pointer_cast<arrow::FixedSizeBinaryArray>(array);
    ASSERT_EQ(fsb_array->byte_width(), sizeof(float) * N);
    EXPECT_EQ(memcmp(fsb_array->Value(0), row0.data(), sizeof(row0)), 0);
    EXPECT_EQ(memcmp(fsb_array->Value(1), row1.data(), sizeof(row1)), 0);
}

// Assert a single FixedSizeBinary row equals the raw bytes of a float vector.
// Unlike AssertFixedSizeBinaryRows (two fixed rows), this checks one row by
// index, used to verify individual inner vectors of a normalized VECTOR_ARRAY.
template <size_t N>
void
AssertFixedSizeBinaryRow(const std::shared_ptr<arrow::Array>& array,
                         int64_t row_index,
                         const std::array<float, N>& expected) {
    auto fsb_array =
        std::static_pointer_cast<arrow::FixedSizeBinaryArray>(array);
    ASSERT_EQ(fsb_array->byte_width(), sizeof(float) * N);
    EXPECT_EQ(
        memcmp(fsb_array->Value(row_index), expected.data(), sizeof(expected)),
        0);
}

}  // namespace

TEST(storage, ExternalVarCharStringNormalizesToBinaryAndFillSucceeds) {
    arrow::StringBuilder builder;
    ASSERT_TRUE(builder.Append("hello").ok());
    ASSERT_TRUE(builder.Append("world").ok());
    std::shared_ptr<arrow::Array> string_array;
    ASSERT_TRUE(builder.Finish(&string_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(DataType::VARCHAR);
    auto normalized = storage::NormalizeExternalArrow(string_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);

    auto field_data = storage::CreateFieldData(storage::DataType::VARCHAR,
                                               DataType::NONE,
                                               false,
                                               normalized->length());
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(normalized);
    EXPECT_NO_THROW(field_data->FillFieldData(chunked_array));
}

TEST(storage, ExternalVarCharBinaryFillSucceeds) {
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append("hello").ok());
    ASSERT_TRUE(builder.Append("world").ok());
    std::shared_ptr<arrow::Array> binary_array;
    ASSERT_TRUE(builder.Finish(&binary_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(DataType::VARCHAR);
    auto normalized = storage::NormalizeExternalArrow(binary_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);

    auto field_data = storage::CreateFieldData(storage::DataType::VARCHAR,
                                               DataType::NONE,
                                               false,
                                               normalized->length());
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(normalized);
    EXPECT_NO_THROW(field_data->FillFieldData(chunked_array));
}

TEST(storage, ExternalSparseMapAndStructNormalize) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    const std::vector<ExternalSparseTestRow> rows = {
        {{{100, 2.0}}},
        {{{17, 1.25}, {3, 0.5}, {0, 0.0}}},
        std::nullopt,
        {std::vector<
            std::pair<std::optional<int64_t>, std::optional<double>>>{}},
        {{{4294967294LL, 1.0}}}};
    for (bool as_map : {false, true}) {
        for (auto source :
             {MakeExternalSparseArray<arrow::Int32Builder, arrow::FloatBuilder>(
                  as_map, {rows[0], rows[1], rows[2], rows[3]}),
              MakeExternalSparseArray<arrow::UInt32Builder,
                                      arrow::FloatBuilder>(as_map, rows),
              MakeExternalSparseArray<arrow::Int64Builder,
                                      arrow::DoubleBuilder>(as_map, rows),
              MakeExternalSparseArray<arrow::UInt64Builder,
                                      arrow::DoubleBuilder>(as_map, rows)}) {
            // Nonzero parent offsets and multiple chunks must preserve row IDs.
            auto arrays = storage::NormalizeArrowForChunkWriter(
                {source->Slice(1, 2), source->Slice(3, 1)}, meta);
            ASSERT_EQ(arrays.size(), 2);
            auto binary =
                std::static_pointer_cast<arrow::BinaryArray>(arrays[0]);
            ASSERT_EQ(binary->length(), 2);
            ASSERT_FALSE(binary->IsNull(0));
            ASSERT_TRUE(binary->IsNull(1));
            auto view = binary->GetView(0);
            auto sparse = CopyAndWrapSparseRow(view.data(), view.size());
            ASSERT_EQ(sparse.size(), 3);
            EXPECT_EQ(sparse[0].id, 0);
            EXPECT_EQ(sparse[0].val, 0.0f);
            EXPECT_EQ(sparse[1].id, 3);
            EXPECT_EQ(sparse[1].val, 0.5f);
            EXPECT_EQ(sparse[2].id, 17);
            EXPECT_EQ(sparse[2].val, 1.25f);
            auto empty =
                std::static_pointer_cast<arrow::BinaryArray>(arrays[1]);
            EXPECT_FALSE(empty->IsNull(0));
            EXPECT_EQ(empty->value_length(0), 0);
            // Exercise the actual index-build consumer, including nullable rows.
            auto data = storage::CreateFieldData(
                DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true, 1, 3);
            data->FillFieldData(std::make_shared<arrow::ChunkedArray>(arrays));
            EXPECT_EQ(data->get_num_rows(), 3);
            EXPECT_EQ(data->get_valid_rows(), 2);
            EXPECT_EQ(std::static_pointer_cast<
                          milvus::FieldData<milvus::SparseFloatVector>>(data)
                          ->Dim(),
                      18);
            // Existing encoded sparse columns remain a zero-copy pass-through.
            EXPECT_EQ(storage::NormalizeExternalArrow(binary, meta), binary);
        }
        auto boundary = std::static_pointer_cast<arrow::BinaryArray>(
            storage::NormalizeExternalArrow(
                MakeExternalSparseArray(as_map, {rows.back()}), meta));
        auto view = boundary->GetView(0);
        auto sparse = CopyAndWrapSparseRow(view.data(), view.size());
        EXPECT_EQ(sparse.dim(), 4294967295LL);
        for (bool nullable : {false, true}) {
            milvus::FieldData<milvus::SparseFloatVector> all_valid(
                DataType::VECTOR_SPARSE_U32_F32, nullable);
            all_valid.FillFieldData(boundary);
            EXPECT_EQ(all_valid.get_valid_rows(), 1);
            EXPECT_EQ(all_valid.Dim(), 4294967295LL);
        }
    }
}

TEST(storage, NullableSparseBinaryArrayPreservesEmptyRow) {
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.AppendEmptyValue().ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::BinaryArray> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    milvus::FieldData<milvus::SparseFloatVector> field(
        DataType::VECTOR_SPARSE_U32_F32, true);
    field.FillFieldData(array);

    ASSERT_EQ(field.get_num_rows(), 2);
    EXPECT_EQ(field.get_valid_rows(), 1);
    EXPECT_EQ(field.Dim(), 0);
    using Row = knowhere::sparse::SparseRow<SparseValueType>;
    const auto* empty = static_cast<const Row*>(field.RawValue(0));
    ASSERT_NE(empty, nullptr);
    EXPECT_EQ(empty->size(), 0);
    EXPECT_EQ(field.RawValue(1), nullptr);
}

TEST(storage, SparseVectorDimensionAcrossAppends) {
    using Row = knowhere::sparse::SparseRow<SparseValueType>;
    Row rows[] = {Row(1), Row(1)};
    rows[0].set_at(0, 4096, 1.0f);
    rows[1].set_at(0, 2, 1.0f);

    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        milvus::FieldData<milvus::SparseFloatVector> field(
            DataType::VECTOR_SPARSE_U32_F32, nullable);
        EXPECT_EQ(field.Dim(), 0);
        field.FillFieldData(&rows[1], 1);
        EXPECT_EQ(field.Dim(), 3);

        if (nullable) {
            // Bits [6, 10) describe NULL, rows[0], NULL, rows[1].
            const uint8_t validity[] = {0x80, 0x02};
            field.FillFieldData(rows, validity, 4, 6);
        } else {
            field.FillFieldData(rows, 2);
        }
        EXPECT_EQ(field.Dim(), 4097);

        field.FillFieldData(&rows[1], 1);
        if (nullable) {
            const uint8_t validity = 0;
            field.FillFieldData(nullptr, &validity, 3, 0);
        }
        EXPECT_EQ(field.get_valid_rows(), 4);
        EXPECT_EQ(field.Dim(), 4097);
    }
}

TEST(storage, NullableSparseRowsAcrossDifferentValidityDensities) {
    using Row = knowhere::sparse::SparseRow<SparseValueType>;
    Row rows[] = {Row(1), Row(1), Row(1)};
    rows[0].set_at(0, 4096, 1.0f);
    rows[1].set_at(0, 2, 1.0f);
    rows[2].set_at(0, 7, 1.0f);
    milvus::FieldData<milvus::SparseFloatVector> field(
        DataType::VECTOR_SPARSE_U32_F32, true);

    field.FillFieldData(&rows[0], 1);
    const uint8_t validity[] = {0, 1};  // Only row 8 of the 16 is valid.
    field.FillFieldData(&rows[1], validity, 16, 0);
    field.FillFieldData(&rows[2], 1);

    ASSERT_EQ(field.get_num_rows(), 18);
    EXPECT_EQ(field.get_valid_rows(), 3);
    EXPECT_EQ(field.Dim(), 4097);
    size_t physical = 0;
    for (int64_t logical = 0; logical < 18; ++logical) {
        SCOPED_TRACE(logical);
        const auto* row = static_cast<const Row*>(field.RawValue(logical));
        if (logical == 0 || logical == 9 || logical == 17) {
            ASSERT_NE(row, nullptr);
            EXPECT_EQ(row->dim(), rows[physical].dim());
            ++physical;
        } else {
            EXPECT_EQ(row, nullptr);
        }
    }
}

TEST(storage, ExternalSparseInvalidRows) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    const std::vector<std::pair<ExternalSparseTestRow, std::string>> cases = {
        {{{{2, 1.0}, {2, 2.0}}}, "duplicate index"},
        {{{{-1, 1.0}}}, "index must be"},
        {{{{4294967295LL, 1.0}}}, "index must be"},
        {{{{4294967296LL, 1.0}}}, "index must be"},
        {{{{1, -0.5}}}, "weight must be"},
        {{{{1, std::numeric_limits<double>::infinity()}}}, "weight must be"},
        {{{{1, std::numeric_limits<double>::quiet_NaN()}}}, "weight must be"},
        {{{{1, std::numeric_limits<double>::max()}}}, "weight must be"},
        {{{{1, std::nullopt}}}, "null index or weight"}};
    for (bool as_map : {false, true}) {
        for (const auto& [row, reason] : cases) {
            auto source = MakeExternalSparseArray(as_map, {row});
            try {
                storage::NormalizeExternalArrow(source, meta);
                FAIL() << "expected rejection: " << reason;
            } catch (const SegcoreError& e) {
                EXPECT_EQ(e.get_error_code(), DataFormatBroken);
                auto message = std::string(e.what());
                EXPECT_NE(message.find(reason), std::string::npos);
                EXPECT_NE(message.find("field 'field'"), std::string::npos);
                EXPECT_NE(message.find("batch row 0"), std::string::npos);
            }
        }
        auto non_nullable =
            MakeExternalFieldMetaForTest(DataType::VECTOR_SPARSE_U32_F32);
        EXPECT_THROW(
            storage::NormalizeExternalArrow(
                MakeExternalSparseArray(as_map, {std::nullopt}), non_nullable),
            SegcoreError);
        // Validate the physical child types even for an empty dataset.
        EXPECT_THROW(
            storage::NormalizeExternalArrow(
                MakeExternalSparseArray<arrow::FloatBuilder>(as_map, {}), meta),
            SegcoreError);
        EXPECT_THROW(
            storage::NormalizeExternalArrow(
                (MakeExternalSparseArray<arrow::Int64Builder,
                                         arrow::Int64Builder>(as_map, {})),
                meta),
            SegcoreError);
    }
    EXPECT_THROW(
        storage::NormalizeExternalArrow(
            MakeExternalSparseArray(false, {{{{std::nullopt, 1.0}}}}), meta),
        SegcoreError);
}

TEST(storage, ExternalSparseParquetRoundTrip) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    for (bool as_map : {false, true}) {
        auto source =
            MakeExternalSparseArray(as_map,
                                    {{{{9, 0.5}, {2, 1.5}}},
                                     std::nullopt,
                                     ExternalSparseTestRow{std::in_place}});
        auto table = arrow::Table::Make(
            arrow::schema({arrow::field("sparse", source->type())}), {source});
        auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
        ASSERT_TRUE(parquet::arrow::WriteTable(
                        *table, arrow::default_memory_pool(), output, 2)
                        .ok());
        auto input = std::make_shared<arrow::io::BufferReader>(
            output->Finish().ValueOrDie());
        parquet::arrow::FileReaderBuilder reader_builder;
        ASSERT_TRUE(reader_builder.Open(input).ok());
        std::unique_ptr<parquet::arrow::FileReader> reader;
        ASSERT_TRUE(reader_builder.Build(&reader).ok());
        std::shared_ptr<arrow::Table> restored;
        ASSERT_TRUE(reader->ReadTable(&restored).ok());
        auto arrays = storage::NormalizeArrowForChunkWriter(
            restored->column(0)->chunks(), meta);
        auto chunk = create_chunk(meta, arrays);
        auto* sparse_chunk = static_cast<SparseFloatVectorChunk*>(chunk.get());
        auto rows = sparse_chunk->Vec();
        ASSERT_EQ(rows[0].size(), 2);
        EXPECT_EQ(rows[0][0].id, 2);
        EXPECT_EQ(rows[0][0].val, 1.5f);
        EXPECT_EQ(rows[0][1].id, 9);
        EXPECT_EQ(rows[0][1].val, 0.5f);
    }
}

TEST(storage, ExternalSparseBinaryValidation) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    auto check_invalid = [&](const std::string& bytes) {
        arrow::BinaryBuilder builder;
        ASSERT_TRUE(builder.Append(bytes).ok());
        auto source = builder.Finish().ValueOrDie();
        try {
            storage::NormalizeExternalArrow(source, meta);
            FAIL() << "expected invalid sparse binary to be rejected";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), DataFormatBroken);
            auto message = std::string(e.what());
            EXPECT_NE(message.find("field 'field'"), std::string::npos);
            EXPECT_NE(message.find("batch row 0"), std::string::npos);
        }
    };
    // Reject malformed lengths before the native sparse row copier can run.
    check_invalid(std::string(1, '\0'));
    check_invalid(std::string(9, '\0'));
    for (auto entries :
         {std::vector<std::pair<uint32_t, float>>{{2, 1}, {2, 2}},
          {{3, 1}, {2, 2}, {3, 3}},
          {{3, 1}, {2, -1}},
          {{std::numeric_limits<uint32_t>::max(), 1}},
          {{1, -1}},
          {{1, std::numeric_limits<float>::infinity()}},
          {{1, std::numeric_limits<float>::quiet_NaN()}}}) {
        knowhere::sparse::SparseRow<SparseValueType> row(entries);
        check_invalid(std::string(static_cast<const char*>(row.data()),
                                  row.data_byte_size()));
    }
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.AppendNull().ok());
    auto nulls = builder.Finish().ValueOrDie();
    EXPECT_EQ(storage::NormalizeExternalArrow(nulls, meta), nulls);
    auto non_nullable =
        MakeExternalFieldMetaForTest(DataType::VECTOR_SPARSE_U32_F32);
    EXPECT_THROW(storage::NormalizeExternalArrow(nulls, non_nullable),
                 SegcoreError);
}

TEST(storage, ExternalSparseBinaryNormalize) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    auto encode = [](const std::vector<std::pair<uint32_t, float>>& entries) {
        knowhere::sparse::SparseRow<SparseValueType> row(entries);
        return std::string(static_cast<const char*>(row.data()),
                           row.data_byte_size());
    };
    const auto sorted = encode({{2, 2.5f}});
    const auto unsorted = encode({{9, 0.5f}, {0, 0.0f}, {3, 1.25f}});
    const auto boundary = encode({{std::numeric_limits<uint32_t>::max() - 1,
                                   std::numeric_limits<float>::max()}});
    arrow::BinaryBuilder builder;
    // The sliced rows start at an unaligned byte offset. Invalid bytes outside
    // the slice must neither be validated nor copied into the result.
    ASSERT_TRUE(builder.Append("x", 1).ok());
    ASSERT_TRUE(builder.Append(sorted).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(unsorted).ok());
    ASSERT_TRUE(builder.AppendEmptyValue().ok());
    ASSERT_TRUE(builder.Append(boundary).ok());
    ASSERT_TRUE(builder.Append(encode({{8, 4}, {2, 3}})).ok());
    ASSERT_TRUE(builder.Append("x", 1).ok());
    auto source = std::static_pointer_cast<arrow::BinaryArray>(
        builder.Finish().ValueOrDie()->Slice(1, 6));
    auto normalized = std::static_pointer_cast<arrow::BinaryArray>(
        storage::NormalizeExternalArrow(source, meta));
    EXPECT_NE(normalized, source);
    ASSERT_EQ(normalized->length(), 6);
    EXPECT_EQ(normalized->GetView(0), sorted);
    EXPECT_TRUE(normalized->IsNull(1));
    EXPECT_EQ(normalized->GetView(2), encode({{0, 0}, {3, 1.25f}, {9, 0.5f}}));
    EXPECT_FALSE(normalized->IsNull(3));
    EXPECT_EQ(normalized->value_length(3), 0);
    EXPECT_EQ(normalized->GetView(4), boundary);
    EXPECT_EQ(normalized->GetView(5), encode({{2, 3}, {8, 4}}));
    EXPECT_EQ(source->GetView(2), unsorted);
    EXPECT_EQ(source->GetView(5), encode({{8, 4}, {2, 3}}));
    // Ordered arrays, including slices, retain identity on repeated reads.
    EXPECT_EQ(storage::NormalizeExternalArrow(normalized, meta), normalized);
    auto ordered_slice = source->Slice(0, 2);
    EXPECT_EQ(storage::NormalizeExternalArrow(ordered_slice, meta),
              ordered_slice);
    auto empty = source->Slice(0, 0);
    EXPECT_EQ(storage::NormalizeExternalArrow(empty, meta), empty);

    proto::schema::FieldSchema internal_schema;
    internal_schema.set_fieldid(1000);
    internal_schema.set_name("generated_sparse");
    internal_schema.set_data_type(
        ToProtoDataType(DataType::VECTOR_SPARSE_U32_F32));
    internal_schema.set_nullable(true);
    auto internal_meta = FieldMeta::ParseFrom(internal_schema);
    EXPECT_EQ(storage::NormalizeExternalArrow(source, internal_meta), source);

    ASSERT_TRUE(builder.Append(unsorted).ok());
    ASSERT_TRUE(builder.Append(encode({{2, -1}})).ok());
    auto invalid = builder.Finish().ValueOrDie();
    try {
        storage::NormalizeExternalArrow(invalid, meta);
        FAIL() << "invalid rows after an unordered row must still be rejected";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), DataFormatBroken);
        EXPECT_NE(std::string(e.what()).find("batch row 1"), std::string::npos);
    }
}

TEST(storage, ExternalSparseEncodingAcrossBlocks) {
    auto meta = MakeExternalFieldMetaForTest(DataType::VECTOR_SPARSE_U32_F32);
    std::vector<std::pair<uint32_t, float>> entries;
    std::vector<std::pair<std::optional<int64_t>, std::optional<double>>>
        values;
    for (uint32_t i = 2051; i > 0; --i) {
        entries.emplace_back(i, static_cast<float>(i));
        values.emplace_back(i, static_cast<double>(i));
    }
    knowhere::sparse::SparseRow<SparseValueType> row(entries);
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder
                    .Append(static_cast<const uint8_t*>(row.data()),
                            row.data_byte_size())
                    .ok());
    auto binary = builder.Finish().ValueOrDie();
    auto ordered_values = values;
    std::reverse(ordered_values.begin(), ordered_values.end());
    for (auto source : {binary,
                        MakeExternalSparseArray(true, {values}),
                        MakeExternalSparseArray(false, {values}),
                        MakeExternalSparseArray(true, {ordered_values}),
                        MakeExternalSparseArray(false, {ordered_values})}) {
        auto result = std::static_pointer_cast<arrow::BinaryArray>(
            storage::NormalizeExternalArrow(source, meta));
        auto bytes = result->GetView(0);
        auto decoded = CopyAndWrapSparseRow(bytes.data(), bytes.size(), true);
        ASSERT_EQ(decoded.size(), entries.size());
        for (size_t i = 0; i < decoded.size(); ++i) {
            EXPECT_EQ(decoded[i].id, i + 1);
            EXPECT_EQ(decoded[i].val, static_cast<float>(i + 1));
        }
    }
}

TEST(storage, ExternalSparseBinaryVariantsNormalize) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    auto encode = [](const std::vector<std::pair<uint32_t, float>>& entries) {
        knowhere::sparse::SparseRow<SparseValueType> row(entries);
        return std::string(static_cast<const char*>(row.data()),
                           row.data_byte_size());
    };
    const auto sorted = encode({{1, 1}, {3, 2}});
    auto check_variant = [&](auto& builder) {
        ASSERT_TRUE(builder.Append("x").ok());
        ASSERT_TRUE(builder.Append(sorted).ok());
        ASSERT_TRUE(builder.Append(encode({{3, 2}, {1, 1}})).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.AppendEmptyValue().ok());
        ASSERT_TRUE(builder.Append("x").ok());
        auto source = builder.Finish().ValueOrDie()->Slice(1, 4);
        auto result = std::static_pointer_cast<arrow::BinaryArray>(
            storage::NormalizeExternalArrow(source, meta));
        ASSERT_EQ(result->type_id(), arrow::Type::BINARY);
        ASSERT_EQ(result->length(), 4);
        EXPECT_EQ(result->GetView(0), sorted);
        EXPECT_EQ(result->GetView(1), sorted);
        EXPECT_TRUE(result->IsNull(2));
        EXPECT_FALSE(result->IsNull(3));
        EXPECT_EQ(result->value_length(3), 0);
        for (const auto& invalid : {std::string("x"),
                                    encode({{3, 1}, {1, 1}, {3, 2}}),
                                    encode({{1, -1}})}) {
            ASSERT_TRUE(builder.Append(invalid).ok());
            try {
                storage::NormalizeExternalArrow(builder.Finish().ValueOrDie(),
                                                meta);
                FAIL() << "expected malformed sparse binary variant";
            } catch (const SegcoreError& e) {
                EXPECT_EQ(e.get_error_code(), DataFormatBroken);
            }
        }
    };
    arrow::BinaryViewBuilder view_builder;
    arrow::LargeBinaryBuilder large_builder;
    check_variant(view_builder);
    check_variant(large_builder);
}

TEST(storage, ExternalSparseConversionMemoryBudget) {
    struct RestoreLimit {
        int64_t limit = storage::GetExternalSparseConversionMemoryLimit();
        ~RestoreLimit() {
            storage::SetExternalSparseConversionMemoryLimit(limit);
        }
    } restore;
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    ASSERT_TRUE(storage::SetExternalSparseConversionMemoryLimit(1));
    EXPECT_FALSE(storage::SetExternalSparseConversionMemoryLimit(0));
    EXPECT_FALSE(storage::SetExternalSparseConversionMemoryLimit(-1));
    EXPECT_EQ(storage::GetExternalSparseConversionMemoryLimit(), 1);
    auto required_bytes =
        [&](const std::shared_ptr<arrow::Array>& source) -> int64_t {
        EXPECT_TRUE(storage::SetExternalSparseConversionMemoryLimit(1));
        const auto allocated =
            arrow::default_memory_pool()->total_bytes_allocated();
        try {
            storage::NormalizeExternalArrow(source, meta);
            ADD_FAILURE() << "expected conversion budget rejection";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), Unsupported);
            EXPECT_EQ(arrow::default_memory_pool()->total_bytes_allocated(),
                      allocated);
            const std::string message = e.what();
            EXPECT_NE(message.find("field 'field'"), std::string::npos);
            EXPECT_NE(message.find("budget 1 bytes"), std::string::npos);
            const auto start = message.find(" requires ");
            if (start != std::string::npos) {
                return std::stoll(
                    message.substr(start + std::string(" requires ").size()));
            }
            ADD_FAILURE() << message;
        }
        return 0;
    };
    auto check_boundary = [&](const std::shared_ptr<arrow::Array>& source) {
        const auto required = required_bytes(source);
        ASSERT_GT(required, 1);
        ASSERT_TRUE(
            storage::SetExternalSparseConversionMemoryLimit(required - 1));
        EXPECT_THROW(storage::NormalizeExternalArrow(source, meta),
                     SegcoreError);
        ASSERT_TRUE(storage::SetExternalSparseConversionMemoryLimit(required));
        EXPECT_NO_THROW(storage::NormalizeExternalArrow(source, meta));
    };
    for (bool as_map : {false, true}) {
        auto ordered = MakeExternalSparseArray(as_map, {{{{1, 1}, {3, 2}}}});
        auto unordered = MakeExternalSparseArray(as_map, {{{{3, 2}, {1, 1}}}});
        const auto ordered_bytes = required_bytes(ordered);
        const auto unordered_bytes = required_bytes(unordered);
        ASSERT_GT(unordered_bytes, ordered_bytes);
        // Ordered input must fit without reserving a whole-row sort buffer.
        ASSERT_TRUE(
            storage::SetExternalSparseConversionMemoryLimit(ordered_bytes));
        auto result = storage::NormalizeExternalArrow(ordered, meta);
        EXPECT_THROW(storage::NormalizeExternalArrow(unordered, meta),
                     SegcoreError);
        ASSERT_TRUE(
            storage::SetExternalSparseConversionMemoryLimit(unordered_bytes));
        EXPECT_TRUE(
            storage::NormalizeExternalArrow(unordered, meta)->Equals(result));
        check_boundary(ordered);
        check_boundary(unordered);
        // Metadata is charged even when no payload is produced.
        check_boundary(MakeExternalSparseArray(
            as_map, {std::nullopt, ExternalSparseTestRow{std::in_place}}));
        check_boundary(MakeExternalSparseArray(as_map, {}));
        // Malformed values are rejected by preflight before budget admission.
        ASSERT_TRUE(storage::SetExternalSparseConversionMemoryLimit(1));
        try {
            storage::NormalizeExternalArrow(
                MakeExternalSparseArray(as_map, {{{{1, -1}}}}), meta);
            FAIL() << "expected malformed input";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), DataFormatBroken);
        }
    }
    using SparseRow = knowhere::sparse::SparseRow<SparseValueType>;
    SparseRow row(std::vector<std::pair<uint32_t, float>>{{3, 2}, {1, 1}});
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder
                    .Append(static_cast<const uint8_t*>(row.data()),
                            row.data_byte_size())
                    .ok());
    auto unordered = builder.Finish().ValueOrDie();
    check_boundary(unordered);
    auto ordered = storage::NormalizeExternalArrow(unordered, meta);
    // Variants must be admitted before canonicalization allocates any buffers,
    // including when their values are already ordered, empty, or null.
    auto check_variant_budget = [&](auto& variant_builder) {
        for (const auto& input : {ordered, unordered}) {
            auto binary = std::static_pointer_cast<arrow::BinaryArray>(input);
            ASSERT_TRUE(variant_builder.Append("outside slice").ok());
            ASSERT_TRUE(variant_builder.Append(binary->GetView(0)).ok());
            auto variant = variant_builder.Finish().ValueOrDie()->Slice(1, 1);
            check_boundary(variant);
            EXPECT_TRUE(storage::NormalizeExternalArrow(variant, meta)
                            ->Equals(ordered));
        }
        ASSERT_TRUE(variant_builder.AppendEmptyValue().ok());
        ASSERT_TRUE(variant_builder.AppendNull().ok());
        check_boundary(variant_builder.Finish().ValueOrDie());
    };
    arrow::BinaryViewBuilder view_builder;
    arrow::LargeBinaryBuilder large_builder;
    check_variant_budget(view_builder);
    check_variant_budget(large_builder);
    ASSERT_TRUE(storage::SetExternalSparseConversionMemoryLimit(1));
    // Source bytes are not conversion allocations: zero-copy reads are exempt.
    EXPECT_EQ(storage::NormalizeExternalArrow(ordered, meta), ordered);
}

TEST(storage, ExternalSparseStructOffsetsAndValidation) {
    auto meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, true);
    auto a = std::static_pointer_cast<arrow::StructArray>(
        MakeExternalSparseArray(false, {{{{7, 7.0}}}, {{{5, 5.0}, {2, 2.0}}}}));
    auto b =
        std::static_pointer_cast<arrow::StructArray>(MakeExternalSparseArray(
            false, {{{{9, 9.0}, {8, 8.0}}}, {{{1, 0.5}, {3, 1.5}}}}));
    auto make_struct = [](const arrow::ArrayVector& children,
                          const std::vector<std::string>& names) {
        std::vector<std::shared_ptr<arrow::Field>> fields;
        for (size_t i = 0; i < children.size(); ++i) {
            fields.push_back(arrow::field(names[i], children[i]->type()));
        }
        return std::make_shared<arrow::StructArray>(
            arrow::struct_(fields), children[0]->length(), children);
    };
    auto indices = a->GetFieldByName("indices")->Slice(1, 1);
    auto values = b->GetFieldByName("values")->Slice(1, 1);
    auto input = make_struct({indices, values}, {"indices", "values"});
    auto binary = std::static_pointer_cast<arrow::BinaryArray>(
        storage::NormalizeExternalArrow(input, meta));
    auto view = binary->GetView(0);
    auto sparse = CopyAndWrapSparseRow(view.data(), view.size());
    ASSERT_EQ(sparse.size(), 2);
    EXPECT_EQ(sparse[0].id, 2);
    EXPECT_EQ(sparse[0].val, 1.5f);
    EXPECT_EQ(sparse[1].id, 5);
    EXPECT_EQ(sparse[1].val, 0.5f);

    // LargeList children are dispatched inside the struct, not by the
    // top-level Arrow canonicalizer. Each child retains its own offsets.
    auto large_list = [](const std::shared_ptr<arrow::Array>& array) {
        auto list = std::static_pointer_cast<arrow::ListArray>(array);
        arrow::Int64Builder offsets;
        EXPECT_TRUE(offsets.Append(list->value_offset(0)).ok());
        EXPECT_TRUE(
            offsets.Append(list->value_offset(0) + list->value_length(0)).ok());
        auto data = offsets.Finish().ValueOrDie();
        return arrow::LargeListArray::FromArrays(*data, *list->values())
            .ValueOrDie();
    };
    auto large = make_struct({large_list(indices), large_list(values)},
                             {"indices", "values"});
    EXPECT_TRUE(storage::NormalizeExternalArrow(large, meta)->Equals(binary));
    EXPECT_THROW(
        storage::NormalizeExternalArrow(
            make_struct({a->GetFieldByName("indices")->Slice(0, 1), values},
                        {"indices", "values"}),
            meta),
        SegcoreError);
    EXPECT_THROW(storage::NormalizeExternalArrow(
                     make_struct({indices, values}, {"wrong", "values"}), meta),
                 SegcoreError);
    EXPECT_THROW(storage::NormalizeExternalArrow(
                     make_struct({indices, values, values},
                                 {"indices", "values", "extra"}),
                     meta),
                 SegcoreError);
    auto null_struct = std::static_pointer_cast<arrow::StructArray>(
        MakeExternalSparseArray(false, {std::nullopt}));
    for (bool use_large_list : {false, true}) {
        auto valid_indices = use_large_list ? large_list(indices) : indices;
        auto valid_values = use_large_list ? large_list(values) : values;
        auto null_indices = arrow::MakeArrayOfNull(valid_indices->type(), 2)
                                .ValueOrDie()
                                ->Slice(1, 1);
        auto null_values = arrow::MakeArrayOfNull(valid_values->type(), 2)
                               .ValueOrDie()
                               ->Slice(1, 1);
        auto double_null =
            make_struct({null_indices, null_values}, {"indices", "values"});
        ASSERT_FALSE(double_null->IsNull(0));
        for (bool nullable : {false, true}) {
            auto field = MakeExternalFieldMetaForTest(
                DataType::VECTOR_SPARSE_U32_F32, DataType::NONE, nullable);
            auto normalized = std::static_pointer_cast<arrow::BinaryArray>(
                storage::NormalizeExternalArrow(double_null, field));
            ASSERT_EQ(normalized->length(), 1);
            EXPECT_FALSE(normalized->IsNull(0));
            EXPECT_EQ(normalized->value_length(0), 0);
            // Only a pair of null lists is an empty vector, never a single null.
            EXPECT_THROW(storage::NormalizeExternalArrow(
                             make_struct({null_indices, valid_values},
                                         {"indices", "values"}),
                             field),
                         SegcoreError);
            EXPECT_THROW(storage::NormalizeExternalArrow(
                             make_struct({valid_indices, null_values},
                                         {"indices", "values"}),
                             field),
                         SegcoreError);
        }
    }
    EXPECT_THROW(
        storage::NormalizeExternalArrow(
            make_struct({null_struct->GetFieldByName("indices"), values},
                        {"indices", "values"}),
            meta),
        SegcoreError);
    EXPECT_THROW(
        storage::NormalizeExternalArrow(
            make_struct({large_list(indices)->values()->Slice(0, 1), values},
                        {"indices", "values"}),
            meta),
        SegcoreError);
}

TEST(storage, ExternalVarCharInt64NormalizeFails) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(1).ok());
    ASSERT_TRUE(builder.Append(2).ok());
    std::shared_ptr<arrow::Array> int64_array;
    ASSERT_TRUE(builder.Finish(&int64_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(DataType::VARCHAR);
    EXPECT_ANY_THROW(storage::NormalizeExternalArrow(int64_array, field_meta));
}

TEST(storage, ExternalInt8Int64NormalizeFails) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(1).ok());
    ASSERT_TRUE(builder.Append(2).ok());
    std::shared_ptr<arrow::Array> int64_array;
    ASSERT_TRUE(builder.Finish(&int64_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(DataType::INT8);
    EXPECT_ANY_THROW(storage::NormalizeExternalArrow(int64_array, field_meta));
}

TEST(storage, ExternalSampleSchemaValidationRejectsMismatchedIntType) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(1).ok());
    ASSERT_TRUE(builder.Append(2).ok());
    std::shared_ptr<arrow::Array> int64_array;
    ASSERT_TRUE(builder.Finish(&int64_array).ok());

    proto::schema::FieldSchema field_schema;
    field_schema.set_fieldid(100);
    field_schema.set_name("age");
    field_schema.set_external_field("age_col");
    field_schema.set_data_type(proto::schema::DataType::Int8);
    auto field_meta = FieldMeta::ParseFrom(field_schema);

    try {
        storage::NormalizeExternalArrow(int64_array, field_meta);
        FAIL() << "expected NormalizeExternalArrow to reject mismatched type";
    } catch (const std::exception& e) {
        std::string msg = e.what();
        EXPECT_NE(msg.find("field 'age'"), std::string::npos);
        EXPECT_NE(msg.find("external_field 'age_col'"), std::string::npos);
        EXPECT_NE(msg.find("field type mismatch"), std::string::npos);
        EXPECT_NE(msg.find("expected Arrow int8"), std::string::npos);
        EXPECT_NE(msg.find("actual Arrow int64"), std::string::npos);
    }
}

TEST(storage,
     ExternalSampleSchemaValidationRejectsMismatchedVectorElementType) {
    auto value_builder = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& int_builder =
        dynamic_cast<arrow::Int64Builder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(int_builder.Append(1).ok());
    ASSERT_TRUE(int_builder.Append(2).ok());
    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    proto::schema::FieldSchema field_schema;
    field_schema.set_fieldid(101);
    field_schema.set_name("embedding");
    field_schema.set_external_field("embedding_col");
    field_schema.set_data_type(proto::schema::DataType::FloatVector);
    auto* dim = field_schema.add_type_params();
    dim->set_key("dim");
    dim->set_value("2");
    auto field_meta = FieldMeta::ParseFrom(field_schema);

    try {
        storage::NormalizeExternalArrow(list_array, field_meta);
        FAIL() << "expected NormalizeExternalArrow to reject mismatched vector "
                  "element type";
    } catch (const std::exception& e) {
        std::string msg = e.what();
        EXPECT_NE(msg.find("field 'embedding'"), std::string::npos);
        EXPECT_NE(msg.find("external_field 'embedding_col'"),
                  std::string::npos);
        EXPECT_NE(msg.find("vector element type mismatch"), std::string::npos);
        EXPECT_NE(msg.find("expected float"), std::string::npos);
        EXPECT_NE(msg.find("actual int64"), std::string::npos);
    }
}

TEST(storage, ExternalSampleSchemaValidationRejectsMismatchedArrayElementType) {
    auto value_builder = std::make_shared<arrow::StringBuilder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& string_builder =
        dynamic_cast<arrow::StringBuilder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(string_builder.Append("1").ok());
    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    proto::schema::FieldSchema field_schema;
    field_schema.set_fieldid(102);
    field_schema.set_name("tags");
    field_schema.set_external_field("tags_col");
    field_schema.set_data_type(proto::schema::DataType::Array);
    field_schema.set_element_type(proto::schema::DataType::Int64);
    auto field_meta = FieldMeta::ParseFrom(field_schema);

    try {
        storage::NormalizeExternalArrow(list_array, field_meta);
        FAIL() << "expected NormalizeExternalArrow to reject mismatched array "
                  "element type";
    } catch (const std::exception& e) {
        std::string msg = e.what();
        EXPECT_NE(msg.find("field 'tags'"), std::string::npos);
        EXPECT_NE(msg.find("external_field 'tags_col'"), std::string::npos);
        EXPECT_NE(msg.find("array element type mismatch"), std::string::npos);
        EXPECT_NE(msg.find("expected INT64"), std::string::npos);
        EXPECT_NE(msg.find("actual STRING"), std::string::npos);
    }
}

TEST(storage, ExternalVarCharLargeStringNormalizesAndFillSucceeds) {
    arrow::LargeStringBuilder builder;
    ASSERT_TRUE(builder.Append("hello").ok());
    ASSERT_TRUE(builder.Append("world").ok());
    std::shared_ptr<arrow::Array> large_string_array;
    ASSERT_TRUE(builder.Finish(&large_string_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(DataType::VARCHAR);
    auto normalized =
        storage::NormalizeExternalArrow(large_string_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);

    auto field_data = storage::CreateFieldData(storage::DataType::VARCHAR,
                                               DataType::NONE,
                                               false,
                                               normalized->length());
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(normalized);
    EXPECT_NO_THROW(field_data->FillFieldData(chunked_array));
}

TEST(storage, ExternalArrayListNormalizesToBinary) {
    auto value_builder = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& int_builder =
        dynamic_cast<arrow::Int64Builder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(int_builder.Append(1).ok());
    ASSERT_TRUE(int_builder.Append(2).ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(int_builder.Append(3).ok());

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    auto field_meta =
        MakeExternalFieldMetaForTest(DataType::ARRAY, DataType::INT64);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);
}

TEST(storage, ExternalFloatVectorListNormalizesToFixedSizeBinary) {
    auto value_builder = std::make_shared<arrow::FloatBuilder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& float_builder =
        dynamic_cast<arrow::FloatBuilder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(float_builder.Append(1.0F).ok());
    ASSERT_TRUE(float_builder.Append(2.0F).ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(float_builder.Append(3.0F).ok());
    ASSERT_TRUE(float_builder.Append(4.0F).ok());

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_FLOAT, DataType::NONE, false, 2);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::FIXED_SIZE_BINARY);
}

TEST(storage, ExternalFloatVectorByteListNormalizesToFixedSizeBinary) {
    constexpr int dim = 2;
    std::array<float, dim> row0 = {1.0F, 2.0F};
    std::array<float, dim> row1 = {3.0F, 4.0F};

    auto value_builder = std::make_shared<arrow::UInt8Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& byte_builder =
        dynamic_cast<arrow::UInt8Builder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    AppendFloatVectorBytes(byte_builder, row0);
    ASSERT_TRUE(builder.Append().ok());
    AppendFloatVectorBytes(byte_builder, row1);

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    AssertFixedSizeBinaryRows(normalized, row0, row1);
}

TEST(storage, ExternalFloatVectorFixedSizeByteListNormalizesToFixedSizeBinary) {
    constexpr int dim = 2;
    std::array<float, dim> row0 = {1.0F, 2.0F};
    std::array<float, dim> row1 = {3.0F, 4.0F};

    auto value_builder = std::make_shared<arrow::UInt8Builder>();
    arrow::FixedSizeListBuilder builder(
        arrow::default_memory_pool(), value_builder, sizeof(float) * dim);
    auto& byte_builder =
        dynamic_cast<arrow::UInt8Builder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    AppendFloatVectorBytes(byte_builder, row0);
    ASSERT_TRUE(builder.Append().ok());
    AppendFloatVectorBytes(byte_builder, row1);

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    AssertFixedSizeBinaryRows(normalized, row0, row1);
}

// VECTOR_ARRAY arrives as list<list<uint8>>: the outer list groups multiple
// vectors per row, each inner vector being a raw uint8 byte list. Normalize
// must preserve the outer LIST structure and convert only the inner vectors to
// FixedSizeBinary. Layout under test:
//   row0 -> [vec0]        (1 inner vector)
//   row1 -> [vec1, vec2]  (2 inner vectors)
// so the flattened inner values hold 3 vectors total.
TEST(storage, ExternalVectorArrayByteListNormalizesInnerVectors) {
    constexpr int dim = 2;
    std::array<float, dim> vec0 = {1.0F, 2.0F};
    std::array<float, dim> vec1 = {3.0F, 4.0F};
    std::array<float, dim> vec2 = {5.0F, 6.0F};

    // Build the nested list<list<uint8>>: array_builder is the outer list,
    // inner_vector_builder the per-vector list, inner_byte_builder the raw
    // uint8 bytes. Append() on a list builder starts a new list slot; the
    // inner builders are then filled for that slot.
    auto byte_builder = std::make_shared<arrow::UInt8Builder>();
    auto vector_builder = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), byte_builder);
    arrow::ListBuilder array_builder(arrow::default_memory_pool(),
                                     vector_builder);
    auto& inner_vector_builder =
        dynamic_cast<arrow::ListBuilder&>(*array_builder.value_builder());
    auto& inner_byte_builder = dynamic_cast<arrow::UInt8Builder&>(
        *inner_vector_builder.value_builder());

    // row0: one inner vector.
    ASSERT_TRUE(array_builder.Append().ok());
    ASSERT_TRUE(inner_vector_builder.Append().ok());
    AppendFloatVectorBytes(inner_byte_builder, vec0);

    // row1: two inner vectors.
    ASSERT_TRUE(array_builder.Append().ok());
    ASSERT_TRUE(inner_vector_builder.Append().ok());
    AppendFloatVectorBytes(inner_byte_builder, vec1);
    ASSERT_TRUE(inner_vector_builder.Append().ok());
    AppendFloatVectorBytes(inner_byte_builder, vec2);

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(array_builder.Finish(&list_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, dim);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    // Outer LIST structure is preserved; only inner vectors are rewritten.
    ASSERT_EQ(normalized->type_id(), arrow::Type::LIST);

    auto normalized_list =
        std::static_pointer_cast<arrow::ListArray>(normalized);
    EXPECT_EQ(normalized_list->length(), 2);         // two rows
    EXPECT_EQ(normalized_list->value_length(0), 1);  // row0 has 1 vector
    EXPECT_EQ(normalized_list->value_length(1), 2);  // row1 has 2 vectors
    // Inner vectors normalized from raw uint8 byte lists to FixedSizeBinary.
    ASSERT_EQ(normalized_list->values()->type_id(),
              arrow::Type::FIXED_SIZE_BINARY);

    AssertFixedSizeBinaryRow(normalized_list->values(), 0, vec0);
    AssertFixedSizeBinaryRow(normalized_list->values(), 1, vec1);
    AssertFixedSizeBinaryRow(normalized_list->values(), 2, vec2);
}

TEST(storage, ExternalNullableFloatVectorBinaryIsAccepted) {
    std::array<float, 2> row = {1.0F, 2.0F};
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(row.data()),
                            sizeof(float) * row.size())
                    .ok());
    std::shared_ptr<arrow::Array> binary_array;
    ASSERT_TRUE(builder.Finish(&binary_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_FLOAT, DataType::NONE, true, 2);
    auto normalized = storage::NormalizeExternalArrow(binary_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);
}

TEST(storage, NullableFloatVectorArrowAllValidMaterializesValidData) {
    std::array<float, 2> row0 = {1.0F, 2.0F};
    std::array<float, 2> row1 = {3.0F, 4.0F};
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(row0.data()),
                            sizeof(float) * row0.size())
                    .ok());
    ASSERT_TRUE(builder
                    .Append(reinterpret_cast<const uint8_t*>(row1.data()),
                            sizeof(float) * row1.size())
                    .ok());
    std::shared_ptr<arrow::Array> binary_array;
    ASSERT_TRUE(builder.Finish(&binary_array).ok());
    ASSERT_EQ(binary_array->null_count(), 0);

    auto field_data = storage::CreateFieldData(
        storage::DataType::VECTOR_FLOAT, DataType::NONE, true, 2);
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(binary_array);
    ASSERT_NO_THROW(field_data->FillFieldData(chunked_array));

    ASSERT_EQ(field_data->get_num_rows(), 2);
    ASSERT_EQ(field_data->get_valid_rows(), 2);
    ASSERT_EQ(field_data->get_null_count(), 0);
    ASSERT_TRUE(field_data->is_valid(0));
    ASSERT_TRUE(field_data->is_valid(1));

    auto actual0 = static_cast<const float*>(field_data->RawValue(0));
    auto actual1 = static_cast<const float*>(field_data->RawValue(1));
    ASSERT_NE(actual0, nullptr);
    ASSERT_NE(actual1, nullptr);
    EXPECT_FLOAT_EQ(actual0[0], row0[0]);
    EXPECT_FLOAT_EQ(actual0[1], row0[1]);
    EXPECT_FLOAT_EQ(actual1[0], row1[0]);
    EXPECT_FLOAT_EQ(actual1[1], row1[1]);
}

TEST(storage, NullableFloatVectorArrowChunksAccumulateNullCount) {
    std::array<float, 2> row0 = {1.0F, 2.0F};
    std::array<float, 2> row3 = {7.0F, 8.0F};

    arrow::BinaryBuilder first_builder;
    ASSERT_TRUE(first_builder
                    .Append(reinterpret_cast<const uint8_t*>(row0.data()),
                            sizeof(float) * row0.size())
                    .ok());
    ASSERT_TRUE(first_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> first_array;
    ASSERT_TRUE(first_builder.Finish(&first_array).ok());

    arrow::BinaryBuilder second_builder;
    ASSERT_TRUE(second_builder.AppendNull().ok());
    ASSERT_TRUE(second_builder
                    .Append(reinterpret_cast<const uint8_t*>(row3.data()),
                            sizeof(float) * row3.size())
                    .ok());
    std::shared_ptr<arrow::Array> second_array;
    ASSERT_TRUE(second_builder.Finish(&second_array).ok());

    auto field_data = storage::CreateFieldData(
        storage::DataType::VECTOR_FLOAT, DataType::NONE, true, 2);
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(
        arrow::ArrayVector{first_array, second_array});
    ASSERT_NO_THROW(field_data->FillFieldData(chunked_array));

    ASSERT_EQ(field_data->get_num_rows(), 4);
    ASSERT_EQ(field_data->get_valid_rows(), 2);
    ASSERT_EQ(field_data->get_null_count(), 2);
    EXPECT_TRUE(field_data->is_valid(0));
    EXPECT_FALSE(field_data->is_valid(1));
    EXPECT_FALSE(field_data->is_valid(2));
    EXPECT_TRUE(field_data->is_valid(3));

    auto actual0 = static_cast<const float*>(field_data->RawValue(0));
    auto actual3 = static_cast<const float*>(field_data->RawValue(3));
    ASSERT_NE(actual0, nullptr);
    ASSERT_NE(actual3, nullptr);
    EXPECT_FLOAT_EQ(actual0[0], row0[0]);
    EXPECT_FLOAT_EQ(actual0[1], row0[1]);
    EXPECT_FLOAT_EQ(actual3[0], row3[0]);
    EXPECT_FLOAT_EQ(actual3[1], row3[1]);
}

TEST(storage, ExternalNullableVectorArrayPreservesNullRows) {
    auto value_builder = std::make_shared<arrow::FloatBuilder>();
    auto vector_builder = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), value_builder);
    arrow::ListBuilder array_builder(arrow::default_memory_pool(),
                                     vector_builder);
    auto& inner_list_builder =
        dynamic_cast<arrow::ListBuilder&>(*array_builder.value_builder());
    auto& float_builder =
        dynamic_cast<arrow::FloatBuilder&>(*inner_list_builder.value_builder());

    ASSERT_TRUE(array_builder.Append().ok());
    ASSERT_TRUE(inner_list_builder.Append().ok());
    ASSERT_TRUE(float_builder.Append(1.0F).ok());
    ASSERT_TRUE(float_builder.Append(2.0F).ok());
    ASSERT_TRUE(array_builder.AppendNull().ok());
    ASSERT_TRUE(array_builder.Append().ok());
    ASSERT_TRUE(inner_list_builder.Append().ok());
    ASSERT_TRUE(float_builder.Append(3.0F).ok());
    ASSERT_TRUE(float_builder.Append(4.0F).ok());
    ASSERT_TRUE(inner_list_builder.Append().ok());
    ASSERT_TRUE(float_builder.Append(5.0F).ok());
    ASSERT_TRUE(float_builder.Append(6.0F).ok());

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(array_builder.Finish(&list_array).ok());

    auto nullable_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, 2);
    auto normalized =
        storage::NormalizeExternalArrow(list_array, nullable_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::LIST);

    auto normalized_list =
        std::static_pointer_cast<arrow::ListArray>(normalized);
    EXPECT_EQ(normalized_list->length(), 3);
    EXPECT_EQ(normalized_list->null_count(), 1);
    EXPECT_TRUE(normalized_list->IsNull(1));
    EXPECT_EQ(normalized_list->value_length(0), 1);
    EXPECT_EQ(normalized_list->value_length(2), 2);
    EXPECT_EQ(normalized_list->values()->type_id(),
              arrow::Type::FIXED_SIZE_BINARY);

    auto non_nullable_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, 2);
    EXPECT_ANY_THROW(
        storage::NormalizeExternalArrow(list_array, non_nullable_meta));
}

TEST(storage, InsertDataVectorArrayNullablePreservesNullRows) {
    constexpr int dim = 2;
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, true, dim);

    auto make_vector_array = [dim](std::initializer_list<float> values) {
        return milvus::VectorArray(values.size() > 0 ? values.begin() : nullptr,
                                   values.size() / dim,
                                   dim,
                                   DataType::VECTOR_FLOAT);
    };

    std::vector<milvus::VectorArray> data;
    data.emplace_back(make_vector_array({1.0F, 2.0F}));
    data.emplace_back(make_vector_array({}));
    data.emplace_back(make_vector_array({3.0F, 4.0F, 5.0F, 6.0F}));
    uint8_t valid_data[] = {0x0D};  // rows 0,2,3 valid; row 1 null.

    field_data->FillFieldData(data.data(), valid_data, 4, 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    auto new_payload = new_insert_data->GetFieldData();

    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::VECTOR_ARRAY);
    ASSERT_TRUE(new_payload->IsNullable());
    ASSERT_EQ(new_payload->get_num_rows(), 4);
    ASSERT_EQ(new_payload->get_valid_rows(), 3);
    ASSERT_EQ(new_payload->get_null_count(), 1);
    EXPECT_TRUE(new_payload->is_valid(0));
    EXPECT_FALSE(new_payload->is_valid(1));
    EXPECT_TRUE(new_payload->is_valid(2));
    EXPECT_TRUE(new_payload->is_valid(3));

    auto vector_array_payload =
        std::dynamic_pointer_cast<milvus::FieldData<milvus::VectorArray>>(
            new_payload);
    ASSERT_NE(vector_array_payload, nullptr);
    ASSERT_EQ(vector_array_payload->get_element_type(), DataType::VECTOR_FLOAT);
    EXPECT_EQ(vector_array_payload->value_at(0)->physical_length(), 1);
    EXPECT_EQ(vector_array_payload->value_at(1)->physical_length(), 0);
    EXPECT_EQ(vector_array_payload->value_at(2)->physical_length(), 2);
}

TEST(storage, ExternalBinaryVectorListNormalizesToFixedSizeBinary) {
    auto value_builder = std::make_shared<arrow::UInt8Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    auto& byte_builder =
        dynamic_cast<arrow::UInt8Builder&>(*builder.value_builder());

    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(byte_builder.Append(0).ok());
    ASSERT_TRUE(byte_builder.Append(1).ok());

    std::shared_ptr<arrow::Array> list_array;
    ASSERT_TRUE(builder.Finish(&list_array).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        DataType::VECTOR_BINARY, DataType::NONE, false, 16);
    auto normalized = storage::NormalizeExternalArrow(list_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::FIXED_SIZE_BINARY);

    auto fsb_array =
        std::static_pointer_cast<arrow::FixedSizeBinaryArray>(normalized);
    ASSERT_EQ(fsb_array->byte_width(), 2);
    const uint8_t expected[] = {0, 1};
    EXPECT_EQ(memcmp(fsb_array->Value(0), expected, sizeof(expected)), 0);
}

TEST(storage, ExternalNullableVarCharBinaryPreservesNullCount) {
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append("hello").ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append("world").ok());
    std::shared_ptr<arrow::Array> binary_array;
    ASSERT_TRUE(builder.Finish(&binary_array).ok());

    auto field_meta =
        MakeExternalFieldMetaForTest(DataType::VARCHAR, DataType::NONE, true);
    auto normalized = storage::NormalizeExternalArrow(binary_array, field_meta);
    ASSERT_EQ(normalized->type_id(), arrow::Type::BINARY);

    auto field_data = storage::CreateFieldData(
        storage::DataType::VARCHAR, DataType::NONE, true, normalized->length());
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(normalized);
    ASSERT_NO_THROW(field_data->FillFieldData(chunked_array));
    EXPECT_EQ(field_data->get_null_count(), 1);
    EXPECT_EQ(field_data->get_valid_rows(), 2);
    EXPECT_FALSE(field_data->is_valid(1));
}

TEST(storage, ExternalNullableVarCharBinaryAccumulatesNullCountAcrossChunks) {
    arrow::BinaryBuilder first_builder;
    ASSERT_TRUE(first_builder.Append("hello").ok());
    ASSERT_TRUE(first_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> first_array;
    ASSERT_TRUE(first_builder.Finish(&first_array).ok());

    arrow::BinaryBuilder second_builder;
    ASSERT_TRUE(second_builder.AppendNull().ok());
    ASSERT_TRUE(second_builder.Append("world").ok());
    std::shared_ptr<arrow::Array> second_array;
    ASSERT_TRUE(second_builder.Finish(&second_array).ok());

    auto field_meta =
        MakeExternalFieldMetaForTest(DataType::VARCHAR, DataType::NONE, true);
    auto first_normalized =
        storage::NormalizeExternalArrow(first_array, field_meta);
    auto second_normalized =
        storage::NormalizeExternalArrow(second_array, field_meta);
    ASSERT_EQ(first_normalized->type_id(), arrow::Type::BINARY);
    ASSERT_EQ(second_normalized->type_id(), arrow::Type::BINARY);

    auto field_data = storage::CreateFieldData(
        storage::DataType::VARCHAR, DataType::NONE, true, 4);
    auto chunked_array = std::make_shared<arrow::ChunkedArray>(
        arrow::ArrayVector{first_normalized, second_normalized});
    ASSERT_NO_THROW(field_data->FillFieldData(chunked_array));
    EXPECT_EQ(field_data->get_null_count(), 2);
    EXPECT_EQ(field_data->get_valid_rows(), 2);
    EXPECT_FALSE(field_data->is_valid(1));
    EXPECT_FALSE(field_data->is_valid(2));
}

TEST(storage, InsertDataBool) {
    FixedVector<bool> data = {true, false, true, false, true};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::BOOL, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::BOOL);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<bool> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataBoolNullable) {
    FixedVector<bool> data = {true, false, false, false, true};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::BOOL, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;

    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::BOOL);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 2);
    FixedVector<bool> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    // valid_data is 0001 0011, read from LSB, '1' means the according index is valid
    ASSERT_EQ(data[0], new_data[0]);
    ASSERT_EQ(data[1], new_data[1]);
    ASSERT_EQ(data[4], new_data[4]);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataInt8) {
    FixedVector<int8_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT8, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT8);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<int8_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataInt8Nullable) {
    FixedVector<int8_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT8, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT8);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<int8_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataInt16) {
    FixedVector<int16_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT16, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT16);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<int16_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataInt16Nullable) {
    FixedVector<int16_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT16, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT16);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<int16_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataInt32) {
    FixedVector<int32_t> data = {true, false, true, false, true};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT32, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT32);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<int32_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataInt32Nullable) {
    FixedVector<int32_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT32, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT32);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<int32_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataInt64) {
    FixedVector<int64_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT64, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT64);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<int64_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataInt64Nullable) {
    FixedVector<int64_t> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::INT64, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::INT64);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<int64_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataGeometry) {
    auto ctx = GEOS_init_r();

    // Define geometries using WKT strings directly
    const char* point_wkt = "POINT (10.25 0.55)";
    const char* linestring_wkt =
        "LINESTRING (10.25 0.55, 9.75 -0.23, -8.50 1.44)";
    const char* polygon_wkt =
        "POLYGON ((10.25 0.55, 9.75 -0.23, -8.50 1.44, 10.25 0.55))";

    std::string str1, str2, str3;
    str1 = Geometry(ctx, point_wkt).to_wkb_string();
    str2 = Geometry(ctx, linestring_wkt).to_wkb_string();
    str3 = Geometry(ctx, polygon_wkt).to_wkb_string();

    GEOS_finish_r(ctx);
    FixedVector<std::string> data = {str1, str2, str3};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::GEOMETRY, storage::DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::GEOMETRY);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<std::string> new_data(data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] =
            *static_cast<const std::string*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), data[i].size());
    }
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataGeometryNullable) {
    auto ctx = GEOS_init_r();

    // Prepare five simple point geometries in WKB format using WKT strings directly
    const char* p1_wkt = "POINT (0.0 0.0)";
    const char* p2_wkt = "POINT (1.0 1.0)";
    const char* p3_wkt = "POINT (2.0 2.0)";
    const char* p4_wkt = "POINT (3.0 3.0)";
    const char* p5_wkt = "POINT (4.0 4.0)";

    std::string str1 = Geometry(ctx, p1_wkt).to_wkb_string();
    std::string str2 = Geometry(ctx, p2_wkt).to_wkb_string();
    std::string str3 = Geometry(ctx, p3_wkt).to_wkb_string();
    std::string str4 = Geometry(ctx, p4_wkt).to_wkb_string();
    std::string str5 = Geometry(ctx, p5_wkt).to_wkb_string();

    GEOS_finish_r(ctx);

    FixedVector<std::string> data = {str1, str2, str3, str4, str5};

    // Create nullable geometry FieldData
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::GEOMETRY, storage::DataType::NONE, true);
    // valid_data bitmap: 0xF3 (11110011 b) – rows 0,1,4 valid; rows 2,3 null
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    // Round-trip the payload through InsertData serialization pipeline
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());

    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));

    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::GEOMETRY);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());

    // Null rows must come back as nulls, exactly like every other nullable
    // variable-length type in this file (see InsertDataStringNullable): the
    // serializer has to hand the payload writer a negative length for a null
    // row so Arrow records a 0 bit in the validity bitmap.
    FixedVector<std::string> expected = {str1, str2, "", "", str5};
    FixedVector<std::string> new_data(data.size());
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] =
            *static_cast<const std::string*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), expected[i].size());
    }
    ASSERT_EQ(expected, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    EXPECT_TRUE(new_payload->is_valid(0));
    EXPECT_TRUE(new_payload->is_valid(1));
    EXPECT_FALSE(new_payload->is_valid(2));
    EXPECT_FALSE(new_payload->is_valid(3));
    EXPECT_TRUE(new_payload->is_valid(4));
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

// Same round-trip, but with a row count that neither fills nor aligns to a
// validity-bitmap byte: 13 rows spans two bytes with a partial second one, and
// the nulls straddle the byte boundary (rows 7 and 8). A serializer that gets
// the per-row validity lookup right for the first byte but drops or misindexes
// it afterwards passes the 5-row case above and fails here.
TEST(storage, InsertDataGeometryNullableAcrossValidityByteBoundary) {
    auto ctx = GEOS_init_r();
    constexpr int kRows = 13;
    FixedVector<std::string> data(kRows);
    for (int i = 0; i < kRows; ++i) {
        std::string wkt =
            "POINT (" + std::to_string(i) + ".0 " + std::to_string(i) + ".0)";
        data[i] = Geometry(ctx, wkt.c_str()).to_wkb_string();
    }
    GEOS_finish_r(ctx);

    // Nulls at rows 3, 7, 8, 12 -- bit i of byte i/8, LSB first, unused
    // trailing bits set (the convention the other tests in this file use).
    // byte0 rows 0-7 : 0b01110111 = 0x77   (rows 3, 7 null)
    // byte1 rows 8-12: 0b11101110 = 0xEE   (rows 8, 12 null)
    uint8_t valid_data_storage[2] = {0x77, 0xEE};
    const std::vector<bool> expect_valid = {true,
                                            true,
                                            true,
                                            false,
                                            true,
                                            true,
                                            true,
                                            false,
                                            false,
                                            true,
                                            true,
                                            true,
                                            false};

    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::GEOMETRY, storage::DataType::NONE, true);
    field_data->FillFieldData(data.data(), valid_data_storage, kRows, 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());

    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::GEOMETRY);
    ASSERT_EQ(new_payload->get_num_rows(), kRows);
    ASSERT_EQ(new_payload->get_null_count(), 4);
    for (int i = 0; i < kRows; ++i) {
        EXPECT_EQ(new_payload->is_valid(i), expect_valid[i])
            << "validity mismatch at row " << i;
        const auto& wkb =
            *static_cast<const std::string*>(new_payload->RawValue(i));
        if (expect_valid[i]) {
            EXPECT_EQ(wkb, data[i]) << "payload mismatch at row " << i;
        } else {
            EXPECT_EQ(new_payload->DataSize(i), 0)
                << "null row " << i << " should carry no payload";
        }
    }
}
TEST(storage, InsertDataString) {
    FixedVector<std::string> data = {
        "test1", "test2", "test3", "test4", "test5"};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::VARCHAR, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::VARCHAR);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<std::string> new_data(data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] =
            *static_cast<const std::string*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), data[i].size());
    }
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataStringNullable) {
    FixedVector<std::string> data = {
        "test1", "test2", "test3", "test4", "test5"};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::STRING, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::STRING);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<std::string> new_data(data.size());
    data = {"test1", "test2", "", "", "test5"};
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] =
            *static_cast<const std::string*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), data[i].size());
    }
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataFloat) {
    FixedVector<float> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::FLOAT, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::FLOAT);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<float> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataFloatNullable) {
    FixedVector<float> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::FLOAT, DataType::NONE, true);
    std::array<uint8_t, 1> valid_data = {0xF3};
    field_data->FillFieldData(data.data(), valid_data.data(), data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::FLOAT);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<float> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), valid_data[0]);
}

TEST(storage, InsertDataDouble) {
    FixedVector<double> data = {1.0, 2.0, 3.0, 4.2, 5.3};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::DOUBLE, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::DOUBLE);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<double> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataDoubleNullable) {
    FixedVector<double> data = {1, 2, 3, 4, 5};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::DOUBLE, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::DOUBLE);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<double> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1, 2, 0, 0, 5};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataTimestamptz) {
    FixedVector<int64_t> data = {
        1000000000, 2000000000, 3000000000, 400000, 5000};
    auto field_data = milvus::storage::CreateFieldData(
        DataType::TIMESTAMPTZ, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::TIMESTAMPTZ);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 0);
    FixedVector<int64_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataTimestamptzNullable) {
    FixedVector<int64_t> data = {
        1000000000, 2000000000, 3000000000, 400000, 5000};
    auto field_data = milvus::storage::CreateFieldData(
        DataType::TIMESTAMPTZ, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xF3};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::TIMESTAMPTZ);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<int64_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    data = {1000000000, 2000000000, 0, 0, 5000};
    ASSERT_EQ(data, new_data);
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataFloatVector) {
    std::vector<float> data = {1, 2, 3, 4, 5, 6, 7, 8};
    int DIM = 2;
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::VECTOR_FLOAT, DataType::NONE, false, DIM);
    field_data->FillFieldData(data.data(), data.size() / DIM);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::VECTOR_FLOAT);
    ASSERT_EQ(new_payload->get_num_rows(), data.size() / DIM);
    ASSERT_EQ(new_payload->get_null_count(), 0);
    std::vector<float> new_data(data.size());
    memcpy(new_data.data(),
           new_payload->Data(),
           new_payload->get_num_rows() * sizeof(float) * DIM);
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataFloatVectorNullable) {
    int DIM = 4;
    int num_rows = 100;

    for (int null_percent : {0, 20, 100}) {
        int valid_count = num_rows * (100 - null_percent) / 100;
        bool is_nullable = true;

        std::vector<float> data(valid_count * DIM);
        for (int i = 0; i < valid_count * DIM; ++i) {
            data[i] = static_cast<float>(i) * 0.5f;
        }

        FieldDataPtr field_data;
        std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
        for (int i = 0; i < valid_count; ++i) {
            valid_data[i >> 3] |= (1 << (i & 0x07));
        }

        field_data = milvus::storage::CreateFieldData(
            storage::DataType::VECTOR_FLOAT, DataType::NONE, true, DIM);
        auto field_data_impl =
            std::dynamic_pointer_cast<milvus::FieldData<milvus::FloatVector>>(
                field_data);
        field_data_impl->FillFieldData(
            data.data(), valid_data.data(), num_rows, 0);

        ASSERT_EQ(field_data->get_num_rows(), num_rows);
        ASSERT_EQ(field_data->get_valid_rows(), valid_count);
        ASSERT_EQ(field_data->get_null_count(), num_rows - valid_count);
        ASSERT_EQ(field_data->IsNullable(), is_nullable);

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
        insert_data.SetFieldDataMeta(field_data_meta);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes =
            insert_data.Serialize(storage::StorageType::Remote);
        std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                       [&](uint8_t*) {});
        auto new_insert_data = storage::DeserializeFileData(
            serialized_data_ptr, serialized_bytes.size());
        ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
        ASSERT_EQ(new_insert_data->GetTimeRage(),
                  std::make_pair(Timestamp(0), Timestamp(100)));

        auto new_payload = new_insert_data->GetFieldData();

        ASSERT_EQ(new_payload->get_data_type(),
                  storage::DataType::VECTOR_FLOAT);
        ASSERT_EQ(new_payload->get_num_rows(), num_rows);
        ASSERT_EQ(new_payload->get_valid_rows(), valid_count);
        ASSERT_EQ(new_payload->get_null_count(), num_rows - valid_count);
        ASSERT_EQ(new_payload->IsNullable(), is_nullable);

        int valid_idx = 0;
        for (int i = 0; i < num_rows; ++i) {
            if (new_payload->is_valid(i)) {
                // RawValue takes logical offset, internally converts to physical
                auto vec_ptr =
                    static_cast<const float*>(new_payload->RawValue(i));
                for (int j = 0; j < DIM; ++j) {
                    ASSERT_FLOAT_EQ(vec_ptr[j], data[valid_idx * DIM + j]);
                }
                valid_idx++;
            }
        }
    }
}

TEST(storage, InsertDataSparseFloatVector) {
    auto n_rows = 100;
    auto vecs = milvus::segcore::GenerateRandomSparseFloatVector(
        n_rows, kTestSparseDim, kTestSparseVectorDensity);
    auto field_data =
        milvus::storage::CreateFieldData(DataType::VECTOR_SPARSE_U32_F32,
                                         DataType::NONE,
                                         false,
                                         kTestSparseDim,
                                         n_rows);
    field_data->FillFieldData(vecs.get(), n_rows);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_TRUE(new_payload->get_data_type() ==
                storage::DataType::VECTOR_SPARSE_U32_F32);
    ASSERT_EQ(new_payload->get_num_rows(), n_rows);
    ASSERT_EQ(new_payload->get_null_count(), 0);
    auto new_data = static_cast<
        const knowhere::sparse::SparseRow<milvus::SparseValueType>*>(
        new_payload->Data());

    for (auto i = 0; i < n_rows; ++i) {
        auto& original = vecs[i];
        auto& new_vec = new_data[i];
        ASSERT_EQ(original.size(), new_vec.size());
        for (auto j = 0; j < original.size(); ++j) {
            ASSERT_EQ(original[j].id, new_vec[j].id);
            ASSERT_EQ(original[j].val, new_vec[j].val);
        }
    }
}

TEST(storage, InsertDataSparseFloatVectorNullable) {
    int num_rows = 100;

    for (int null_percent : {0, 20, 100}) {
        SCOPED_TRACE(null_percent);
        int valid_count = num_rows * (100 - null_percent) / 100;
        bool is_nullable = true;
        auto vecs = milvus::segcore::GenerateRandomSparseFloatVector(
            valid_count, kTestSparseDim, kTestSparseVectorDensity);
        if (valid_count > 0) {
            vecs[valid_count - 1] =
                knowhere::sparse::SparseRow<SparseValueType>{};
        }

        FieldDataPtr field_data;
        std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
        for (int i = 0; i < valid_count; ++i) {
            valid_data[i >> 3] |= (1 << (i & 0x07));
        }

        field_data =
            milvus::storage::CreateFieldData(DataType::VECTOR_SPARSE_U32_F32,
                                             DataType::NONE,
                                             true,
                                             kTestSparseDim,
                                             num_rows);

        auto field_data_impl = std::dynamic_pointer_cast<
            milvus::FieldData<milvus::SparseFloatVector>>(field_data);
        field_data_impl->FillFieldData(
            vecs.get(), valid_data.data(), num_rows, 0);

        ASSERT_EQ(field_data->get_num_rows(), num_rows);
        ASSERT_EQ(field_data->get_valid_rows(), valid_count);
        ASSERT_EQ(field_data->IsNullable(), is_nullable);

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
        field_data_meta.field_schema.set_data_type(
            ToProtoDataType(DataType::VECTOR_SPARSE_U32_F32));
        field_data_meta.field_schema.set_nullable(true);
        insert_data.SetFieldDataMeta(field_data_meta);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes =
            insert_data.Serialize(storage::StorageType::Remote);
        std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                       [&](uint8_t*) {});
        auto new_insert_data = storage::DeserializeFileData(
            serialized_data_ptr, serialized_bytes.size());
        ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);

        auto new_payload = new_insert_data->GetFieldData();
        ASSERT_TRUE(new_payload->get_data_type() ==
                    storage::DataType::VECTOR_SPARSE_U32_F32);
        ASSERT_EQ(new_payload->get_num_rows(), num_rows);
        ASSERT_EQ(new_payload->IsNullable(), is_nullable);

        ASSERT_EQ(new_payload->get_valid_rows(), valid_count);
        for (int i = 0; i < num_rows; ++i) {
            ASSERT_EQ(new_payload->is_valid(i), i < valid_count) << i;
            if (i < valid_count) {
                auto& original = vecs[i];
                auto new_vec = static_cast<const knowhere::sparse::SparseRow<
                    milvus::SparseValueType>*>(new_payload->RawValue(i));
                ASSERT_NE(new_vec, nullptr);
                ASSERT_EQ(original.size(), new_vec->size());
                for (size_t j = 0; j < original.size(); ++j) {
                    ASSERT_EQ(original[j].id, (*new_vec)[j].id);
                    ASSERT_EQ(original[j].val, (*new_vec)[j].val);
                }
            }
        }
    }
}

TEST(storage, InsertDataBinaryVector) {
    std::vector<uint8_t> data = {1, 2, 3, 4, 5, 6, 7, 8};
    int DIM = 16;
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::VECTOR_BINARY, DataType::NONE, false, DIM);
    field_data->FillFieldData(data.data(), data.size() * 8 / DIM);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::VECTOR_BINARY);
    ASSERT_EQ(new_payload->get_num_rows(), data.size() * 8 / DIM);
    ASSERT_EQ(new_payload->get_null_count(), 0);
    std::vector<uint8_t> new_data(data.size());
    memcpy(new_data.data(), new_payload->Data(), new_payload->DataSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataBinaryVectorNullable) {
    int DIM = 128;
    int num_rows = 100;

    for (int null_percent : {0, 20, 100}) {
        int valid_count = num_rows * (100 - null_percent) / 100;
        bool is_nullable = true;

        std::vector<uint8_t> data(valid_count * DIM / 8);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<uint8_t>(i % 256);
        }

        FieldDataPtr field_data;
        std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
        for (int i = 0; i < valid_count; ++i) {
            valid_data[i >> 3] |= (1 << (i & 0x07));
        }

        field_data = milvus::storage::CreateFieldData(
            storage::DataType::VECTOR_BINARY, DataType::NONE, true, DIM);
        auto field_data_impl =
            std::dynamic_pointer_cast<milvus::FieldData<milvus::BinaryVector>>(
                field_data);
        field_data_impl->FillFieldData(
            data.data(), valid_data.data(), num_rows, 0);

        ASSERT_EQ(field_data->get_num_rows(), num_rows);
        ASSERT_EQ(field_data->get_valid_rows(), valid_count);
        ASSERT_EQ(field_data->IsNullable(), is_nullable);

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
        insert_data.SetFieldDataMeta(field_data_meta);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes =
            insert_data.Serialize(storage::StorageType::Remote);
        std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                       [&](uint8_t*) {});
        auto new_insert_data = storage::DeserializeFileData(
            serialized_data_ptr, serialized_bytes.size());
        ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);

        auto new_payload = new_insert_data->GetFieldData();
        ASSERT_EQ(new_payload->get_data_type(),
                  storage::DataType::VECTOR_BINARY);
        ASSERT_EQ(new_payload->get_num_rows(), num_rows);
        ASSERT_EQ(new_payload->IsNullable(), is_nullable);

        int valid_idx = 0;
        for (int i = 0; i < num_rows; ++i) {
            if (new_payload->is_valid(i)) {
                auto vec_ptr =
                    static_cast<const uint8_t*>(new_payload->RawValue(i));
                for (int j = 0; j < DIM / 8; ++j) {
                    ASSERT_EQ(vec_ptr[j], data[valid_idx * DIM / 8 + j]);
                }
                valid_idx++;
            }
        }
    }
}

TEST(storage, InsertDataFloat16Vector) {
    std::vector<float16> data = {1, 2, 3, 4, 5, 6, 7, 8};
    int DIM = 2;
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::VECTOR_FLOAT16, DataType::NONE, false, DIM);
    field_data->FillFieldData(data.data(), data.size() / DIM);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::VECTOR_FLOAT16);
    ASSERT_EQ(new_payload->get_num_rows(), data.size() / DIM);
    ASSERT_EQ(new_payload->get_null_count(), 0);
    std::vector<float16> new_data(data.size());
    memcpy(new_data.data(),
           new_payload->Data(),
           new_payload->get_num_rows() * sizeof(float16) * DIM);
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataFloat16VectorNullable) {
    int DIM = 4;
    int num_rows = 100;

    for (int null_percent : {0, 20, 100}) {
        int valid_count = num_rows * (100 - null_percent) / 100;
        bool is_nullable = true;

        std::vector<float16> data(valid_count * DIM);
        for (int i = 0; i < valid_count * DIM; ++i) {
            data[i] = static_cast<float16>(i * 0.5f);
        }

        FieldDataPtr field_data;
        std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
        for (int i = 0; i < valid_count; ++i) {
            valid_data[i >> 3] |= (1 << (i & 0x07));
        }

        field_data = milvus::storage::CreateFieldData(
            storage::DataType::VECTOR_FLOAT16, DataType::NONE, true, DIM);
        auto field_data_impl =
            std::dynamic_pointer_cast<milvus::FieldData<milvus::Float16Vector>>(
                field_data);
        field_data_impl->FillFieldData(
            data.data(), valid_data.data(), num_rows, 0);

        ASSERT_EQ(field_data->get_num_rows(), num_rows);
        ASSERT_EQ(field_data->get_valid_rows(), valid_count);
        ASSERT_EQ(field_data->IsNullable(), is_nullable);

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
        insert_data.SetFieldDataMeta(field_data_meta);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes =
            insert_data.Serialize(storage::StorageType::Remote);
        std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                       [&](uint8_t*) {});
        auto new_insert_data = storage::DeserializeFileData(
            serialized_data_ptr, serialized_bytes.size());
        ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);

        auto new_payload = new_insert_data->GetFieldData();
        ASSERT_EQ(new_payload->get_data_type(),
                  storage::DataType::VECTOR_FLOAT16);
        ASSERT_EQ(new_payload->get_num_rows(), num_rows);
        ASSERT_EQ(new_payload->IsNullable(), is_nullable);

        int valid_idx = 0;
        for (int i = 0; i < num_rows; ++i) {
            if (new_payload->is_valid(i)) {
                auto vec_ptr =
                    static_cast<const float16*>(new_payload->RawValue(i));
                for (int j = 0; j < DIM; ++j) {
                    ASSERT_EQ(vec_ptr[j], data[valid_idx * DIM + j]);
                }
                valid_idx++;
            }
        }
    }
}

TEST(storage, IndexData) {
    std::vector<uint8_t> data = {1, 2, 3, 4, 5, 6, 7, 8};
    storage::IndexData index_data(data.data(), data.size());
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    index_data.SetFieldDataMeta(field_data_meta);
    index_data.SetTimestamps(0, 100);
    storage::IndexMeta index_meta{102, 103, 104, 1};
    index_data.set_index_meta(index_meta);

    auto serialized_bytes = index_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_index_data = storage::DeserializeFileData(serialized_data_ptr,
                                                       serialized_bytes.size());
    ASSERT_EQ(new_index_data->GetCodecType(), storage::IndexDataType);
    ASSERT_EQ(new_index_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    ASSERT_TRUE(new_index_data->HasBinaryPayload());
    std::vector<uint8_t> new_data(data.size());
    memcpy(new_data.data(),
           new_index_data->PayloadData(),
           new_index_data->PayloadSize());
    ASSERT_EQ(data, new_data);
}

TEST(storage, InsertDataStringArray) {
    milvus::proto::schema::ScalarField field_string_data;
    field_string_data.mutable_string_data()->add_data("test_array1");
    field_string_data.mutable_string_data()->add_data("test_array2");
    field_string_data.mutable_string_data()->add_data("test_array3");
    field_string_data.mutable_string_data()->add_data("test_array4");
    field_string_data.mutable_string_data()->add_data("test_array5");
    auto string_array = Array(field_string_data);
    FixedVector<Array> data = {string_array};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::ARRAY, DataType::NONE, false);
    field_data->FillFieldData(data.data(), data.size());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::ARRAY);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    FixedVector<Array> new_data(data.size());
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] = *static_cast<const Array*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), data[i].byte_size());
        ExpectArraysEqualForTest(data[i], new_data[i]);
    }
}

TEST(storage, InsertDataStringArrayNullable) {
    milvus::proto::schema::ScalarField field_string_data;
    field_string_data.mutable_string_data()->add_data("test_array1");
    field_string_data.mutable_string_data()->add_data("test_array2");
    field_string_data.mutable_string_data()->add_data("test_array3");
    field_string_data.mutable_string_data()->add_data("test_array4");
    field_string_data.mutable_string_data()->add_data("test_array5");
    auto string_array = Array(field_string_data);
    milvus::proto::schema::ScalarField field_int_data;
    field_string_data.mutable_int_data()->add_data(1);
    field_string_data.mutable_int_data()->add_data(2);
    field_string_data.mutable_int_data()->add_data(3);
    field_string_data.mutable_int_data()->add_data(4);
    field_string_data.mutable_int_data()->add_data(5);
    auto int_array = Array(field_int_data);
    FixedVector<Array> data = {string_array, int_array};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::ARRAY, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xFD};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::ARRAY);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 1);
    FixedVector<Array> expected_data = {string_array, Array()};
    FixedVector<Array> new_data(data.size());
    for (int i = 0; i < data.size(); ++i) {
        new_data[i] = *static_cast<const Array*>(new_payload->RawValue(i));
        ASSERT_EQ(new_payload->DataSize(i), data[i].byte_size());
        ExpectArraysEqualForTest(expected_data[i], new_data[i]);
    }
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataJsonNullable) {
    FixedVector<Json> data = {Json(),
                              Json(simdjson::padded_string(std::string("A")))};
    auto field_data = milvus::storage::CreateFieldData(
        storage::DataType::JSON, DataType::NONE, true);
    uint8_t valid_data_storage[1] = {0xFC};
    uint8_t* valid_data = valid_data_storage;
    field_data->FillFieldData(data.data(), valid_data, data.size(), 0);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::JSON);
    ASSERT_EQ(new_payload->get_num_rows(), data.size());
    ASSERT_EQ(new_payload->get_null_count(), 2);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}

TEST(storage, InsertDataJsonFillWithNull) {
    int64_t size = 2;
    auto field_data = milvus::storage::CreateFieldDataFromDefaultValue(
        storage::DataType::JSON, true, size, std::nullopt);
    uint8_t valid_data_storage[1] = {0xFC};
    uint8_t* valid_data = valid_data_storage;

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    storage::FieldDataMeta field_data_meta{100, 101, 102, 103};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::StorageType::Remote);
    std::shared_ptr<uint8_t[]> serialized_data_ptr(serialized_bytes.data(),
                                                   [&](uint8_t*) {});
    auto new_insert_data = storage::DeserializeFileData(
        serialized_data_ptr, serialized_bytes.size());
    ASSERT_EQ(new_insert_data->GetCodecType(), storage::InsertDataType);
    ASSERT_EQ(new_insert_data->GetTimeRage(),
              std::make_pair(Timestamp(0), Timestamp(100)));
    auto new_payload = new_insert_data->GetFieldData();
    ASSERT_EQ(new_payload->get_data_type(), storage::DataType::JSON);
    ASSERT_EQ(new_payload->get_num_rows(), size);
    ASSERT_EQ(new_payload->get_null_count(), size);
    ASSERT_EQ(*new_payload->ValidData(), *valid_data);
}
