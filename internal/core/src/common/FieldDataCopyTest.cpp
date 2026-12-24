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

#include <arrow/api.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/FieldData.h"
#include "common/ColumnarArrayChunkBuilder.h"

namespace milvus {
namespace {

TEST(FieldDataOwnershipTest, VectorArrayTakesOwnershipOfDecodedBuffer) {
    for (const auto type : {DataType::VECTOR_FLOAT,
                            DataType::VECTOR_FLOAT16,
                            DataType::VECTOR_BFLOAT16,
                            DataType::VECTOR_INT8,
                            DataType::VECTOR_BINARY}) {
        constexpr int dim = 16;
        const auto size = 2 * vector_bytes_per_element(type, dim);
        auto buffer = std::make_unique<char[]>(size);
        std::memset(buffer.get(), 42, size);
        const auto* address = buffer.get();
        VectorArray array(std::move(buffer), 2, dim, type);
        EXPECT_EQ(array.data(), address);
        EXPECT_EQ(array.physical_length(), 2);
        EXPECT_EQ(array.byte_size(), size);
        EXPECT_EQ(std::string_view(array.data(), size), std::string(size, 42));
        const VectorArray copied(address, 2, dim, type);
        EXPECT_EQ(array.output_data().SerializeAsString(),
                  copied.output_data().SerializeAsString());
    }
}

TEST(FieldDataOwnershipTest, NativeListArrayPreservesElementValidity) {
    proto::schema::TypeSchema type;
    type.set_nullable(true);
    type.mutable_array_element()->set_leaf_type(proto::schema::Int64);
    type.mutable_array_element()->set_nullable(true);
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::Int64Builder>());
    auto* values = static_cast<arrow::Int64Builder*>(builder.value_builder());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(7).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    FieldData<ArrayValue> data(type, true);
    data.FillFieldData(array);
    ASSERT_EQ(data.Length(), 3);
    const auto* rows = static_cast<const ArrayValue*>(data.Data());
    auto first = rows[0].output_data();
    ASSERT_EQ(first.long_data().data_size(), 2);
    ASSERT_EQ(first.valid_data_size(), 2);
    EXPECT_EQ(first.long_data().data(0), 7);
    EXPECT_EQ(first.long_data().data(1), 0);
    EXPECT_FALSE(first.valid_data(1));
    EXPECT_FALSE(data.is_valid(1));
    EXPECT_EQ(rows[2].size(), 0);

    proto::schema::TypeSchema wrong_type = type;
    wrong_type.mutable_array_element()->set_leaf_type(proto::schema::Float);
    FieldData<ArrayValue> wrong(wrong_type, true);
    EXPECT_ANY_THROW(wrong.FillFieldData(array));
}

TEST(FieldDataOwnershipTest, NativeListArrayMatchesProtoProjectionAfterSlice) {
    proto::schema::TypeSchema type;
    type.set_nullable(true);
    type.mutable_array_element()->set_leaf_type(proto::schema::Int64);
    type.mutable_array_element()->set_nullable(true);
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::Int64Builder>());
    auto* values = static_cast<arrow::Int64Builder*>(builder.value_builder());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(99).ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(7).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto sliced =
        std::static_pointer_cast<arrow::ListArray>(array->Slice(1, 3));
    ASSERT_NE(sliced->offset(), 0);
    const auto expected = ArrowListToScalarFieldProto(*sliced, type);

    FieldData<ArrayValue> data(type, true);
    data.FillFieldData(sliced);
    ASSERT_EQ(data.Length(), expected.size());
    const auto* rows = static_cast<const ArrayValue*>(data.Data());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(rows[i].output_data().SerializeAsString(),
                  expected[i].SerializeAsString())
            << i;
        EXPECT_EQ(data.is_valid(i), !sliced->IsNull(i));
    }
    ASSERT_EQ(expected[0].valid_data_size(), 2);
    EXPECT_EQ(expected[0].long_data().data(1), 0);
    EXPECT_FALSE(expected[0].valid_data(1));
    EXPECT_EQ(expected[1].data_case(), ScalarFieldProto::DATA_NOT_SET);
    EXPECT_EQ(expected[2].long_data().data_size(), 0);
}

TEST(FieldDataOwnershipTest, NativeNestedListMatchesProtoProjection) {
    for (bool row_nullable : {false, true}) {
        for (bool inner_nullable : {false, true}) {
            for (bool leaf_nullable : {false, true}) {
                SCOPED_TRACE(::testing::Message() << "row=" << row_nullable
                                                  << " inner=" << inner_nullable
                                                  << " leaf=" << leaf_nullable);
                proto::schema::TypeSchema type;
                type.set_nullable(row_nullable);
                auto* child_type = type.mutable_array_element();
                child_type->set_nullable(inner_nullable);
                auto* leaf_type = child_type->mutable_array_element();
                leaf_type->set_leaf_type(proto::schema::Int64);
                leaf_type->set_nullable(leaf_nullable);

                auto inner_builder = std::make_shared<arrow::ListBuilder>(
                    arrow::default_memory_pool(),
                    std::make_shared<arrow::Int64Builder>());
                arrow::ListBuilder outer_builder(arrow::default_memory_pool(),
                                                 inner_builder);
                auto* inner = static_cast<arrow::ListBuilder*>(
                    outer_builder.value_builder());
                auto* values =
                    static_cast<arrow::Int64Builder*>(inner->value_builder());
                ASSERT_TRUE(outer_builder.Append().ok());
                ASSERT_TRUE(inner->Append().ok());
                ASSERT_TRUE(values->Append(99).ok());
                ASSERT_TRUE(outer_builder.Append().ok());
                ASSERT_TRUE(inner->Append().ok());
                ASSERT_TRUE(values->Append(7).ok());
                ASSERT_TRUE(
                    (leaf_nullable ? values->AppendNull() : values->Append(8))
                        .ok());
                ASSERT_TRUE(
                    (inner_nullable ? inner->AppendNull() : inner->Append())
                        .ok());
                ASSERT_TRUE(inner->Append().ok());
                ASSERT_TRUE((row_nullable ? outer_builder.AppendNull()
                                          : outer_builder.Append())
                                .ok());
                ASSERT_TRUE(outer_builder.Append().ok());
                std::shared_ptr<arrow::Array> array;
                ASSERT_TRUE(outer_builder.Finish(&array).ok());
                auto sliced = std::static_pointer_cast<arrow::ListArray>(
                    array->Slice(1, 3));
                ASSERT_NE(sliced->offset(), 0);
                const auto expected =
                    ArrowListToScalarFieldProto(*sliced, type);

                FieldData<ArrayValue> data(type, row_nullable);
                data.FillFieldData(sliced);
                ASSERT_EQ(data.Length(), expected.size());
                const auto* rows = static_cast<const ArrayValue*>(data.Data());
                for (size_t i = 0; i < expected.size(); ++i) {
                    EXPECT_EQ(rows[i].output_data().SerializeAsString(),
                              expected[i].SerializeAsString())
                        << i;
                    EXPECT_EQ(data.is_valid(i), !sliced->IsNull(i));
                }
                const auto& first = rows[0].output_data();
                ASSERT_EQ(first.array_data().data_size(), 3);
                EXPECT_EQ(first.valid_data_size(), inner_nullable ? 3 : 0);
                const auto& first_inner = first.array_data().data(0);
                ASSERT_EQ(first_inner.long_data().data_size(), 2);
                EXPECT_EQ(first_inner.long_data().data(1),
                          leaf_nullable ? 0 : 8);
                EXPECT_EQ(first_inner.valid_data_size(), leaf_nullable ? 2 : 0);
                if (leaf_nullable) {
                    EXPECT_FALSE(first_inner.valid_data(1));
                }
                if (inner_nullable) {
                    EXPECT_FALSE(first.valid_data(1));
                    EXPECT_EQ(first.array_data().data(1).data_case(),
                              ScalarFieldProto::kLongData);
                    EXPECT_EQ(
                        first.array_data().data(1).long_data().data_size(), 0);
                }
                EXPECT_EQ(rows[1].is_null(), row_nullable);
                EXPECT_EQ(rows[2].size(), 0);
            }
        }
    }
}

TEST(FieldDataOwnershipTest, BinaryVectorListKeepsCompactPayload) {
    arrow::ListBuilder builder(arrow::default_memory_pool(),
                               std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(builder.value_builder());
    const float vector[] = {1.0F, 2.0F};
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(vector), sizeof(vector))
            .ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    FieldData<VectorArray> data(2, DataType::VECTOR_FLOAT);
    data.FillFieldData(array);
    ASSERT_EQ(data.Length(), 1);
    const auto* rows = static_cast<const VectorArray*>(data.Data());
    EXPECT_EQ(rows[0].length(), 2);
    EXPECT_EQ(rows[0].physical_length(), 1);
    auto proto = rows[0].output_data();
    ASSERT_EQ(proto.valid_data_size(), 2);
    EXPECT_FALSE(proto.valid_data(0));
    EXPECT_TRUE(proto.valid_data(1));
    EXPECT_EQ(proto.float_vector().data_size(), 2);
}

// Rows of an element-nullable VECTOR_ARRAY hold only their valid vectors: a
// row of null elements (an old row of a sub-field added to a struct) holds no
// vector payload, and a partly null row holds exactly its valid vectors.
TEST(FieldDataOwnershipTest, NullElementVectorArrayRowsHoldOnlyValidVectors) {
    for (const auto type : {DataType::VECTOR_FLOAT,
                            DataType::VECTOR_FLOAT16,
                            DataType::VECTOR_BFLOAT16,
                            DataType::VECTOR_INT8,
                            DataType::VECTOR_BINARY}) {
        constexpr int dim = 16;
        constexpr int elements = 64;
        const auto width = vector_bytes_per_element(type, dim);
        arrow::ListBuilder builder(arrow::default_memory_pool(),
                                   std::make_shared<arrow::BinaryBuilder>());
        auto* values =
            static_cast<arrow::BinaryBuilder*>(builder.value_builder());
        const std::string vector(width, 'v');
        ASSERT_TRUE(builder.Append().ok());
        ASSERT_TRUE(values->AppendNulls(elements).ok());
        ASSERT_TRUE(builder.Append().ok());
        for (int i = 0; i < elements; ++i) {
            ASSERT_TRUE((i == 3 || i == 40 ? values->Append(vector)
                                           : values->AppendNull())
                            .ok());
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());

        FieldData<VectorArray> data(dim, type);
        data.FillFieldData(array);
        ASSERT_EQ(data.Length(), 2);
        const auto* rows = static_cast<const VectorArray*>(data.Data());
        EXPECT_EQ(rows[0].length(), elements);
        EXPECT_EQ(rows[0].physical_length(), 0);
        EXPECT_EQ(rows[0].byte_size(), 0);
        EXPECT_EQ(rows[1].length(), elements);
        EXPECT_EQ(rows[1].physical_length(), 2);
        EXPECT_EQ(rows[1].byte_size(), 2 * width);
    }
}

TEST(FieldDataOwnershipTest, ScalarArraysSurviveSlicedArrowBatches) {
    for (bool nullable : {false, true}) {
        for (int capacity : {0, 32}) {
            FieldData<Array> field(DataType::ARRAY, nullable, capacity);
            std::vector<std::optional<std::string>> expected;
            for (int batch = 0; batch < 3; ++batch) {
                arrow::BinaryBuilder builder;
                ASSERT_TRUE(builder.Append("discarded prefix").ok());
                for (int row = 0; row < 5; ++row) {
                    if (nullable && row == 1) {
                        ASSERT_TRUE(builder.AppendNull().ok());
                        expected.emplace_back(std::nullopt);
                    } else {
                        ScalarFieldProto value;
                        const std::string text(100 + batch * 5 + row, 'x');
                        value.mutable_string_data()->add_data(text);
                        ASSERT_TRUE(
                            builder.Append(value.SerializeAsString()).ok());
                        expected.emplace_back(text);
                    }
                }
                std::shared_ptr<arrow::Array> array;
                ASSERT_TRUE(builder.Finish(&array).ok());
                field.FillFieldData(array->Slice(1, 5));
            }
            EXPECT_EQ(field.length(), expected.size());
            EXPECT_EQ(field.get_null_count(), nullable ? 3 : 0);
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(field.is_valid(i), expected[i].has_value());
                if (expected[i]) {
                    const auto& row =
                        *static_cast<const Array*>(field.RawValue(i));
                    ASSERT_EQ(row.length(), 1);
                    EXPECT_EQ(row.get_data_unchecked<std::string>(0),
                              *expected[i]);
                }
            }
        }
    }
}

TEST(FieldDataOwnershipTest, VectorArraysKeepCompactedNullableLayout) {
    for (const auto type : {DataType::VECTOR_FLOAT,
                            DataType::VECTOR_FLOAT16,
                            DataType::VECTOR_BFLOAT16,
                            DataType::VECTOR_INT8,
                            DataType::VECTOR_BINARY}) {
        for (bool nullable : {false, true}) {
            for (int capacity : {0, 32}) {
                constexpr int dim = 16;
                const auto width = vector_bytes_per_element(type, dim);
                FieldData<VectorArray> field(dim, type, nullable, capacity);
                std::vector<std::optional<std::string>> expected;
                // Append an all-null batch followed by mixed and all-valid
                // batches; slices and appends both start at non-byte boundaries.
                for (int batch = 0; batch < 3; ++batch) {
                    auto values =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(width));
                    arrow::ListBuilder builder(arrow::default_memory_pool(),
                                               values);
                    ASSERT_TRUE(builder.Append().ok());
                    for (int row = 0; row < 5; ++row) {
                        if (nullable &&
                            (batch == 0 || (batch == 1 && row == 1))) {
                            ASSERT_TRUE(builder.AppendNull().ok());
                            expected.emplace_back(std::nullopt);
                            continue;
                        }
                        ASSERT_TRUE(builder.Append().ok());
                        std::string bytes;
                        for (int vec = 0; vec < row % 3; ++vec) {
                            const std::string vector(
                                width, static_cast<char>(batch * 10 + row));
                            ASSERT_TRUE(values->Append(vector).ok());
                            bytes += vector;
                        }
                        expected.emplace_back(bytes);
                    }
                    std::shared_ptr<arrow::Array> array;
                    ASSERT_TRUE(builder.Finish(&array).ok());
                    field.FillFieldData(array->Slice(1, 5));
                }
                EXPECT_EQ(field.length(), expected.size());
                EXPECT_EQ(field.get_null_count(), nullable ? 6 : 0);
                EXPECT_EQ(field.get_valid_rows(),
                          expected.size() - (nullable ? 6 : 0));
                const auto* rows =
                    static_cast<const VectorArray*>(field.Data());
                size_t valid_row = 0;
                for (size_t i = 0; i < expected.size(); ++i) {
                    EXPECT_EQ(field.is_valid(i), expected[i].has_value());
                    if (!expected[i]) {
                        continue;
                    }
                    const auto& row = rows[nullable ? valid_row++ : i];
                    EXPECT_EQ(row.physical_length(),
                              expected[i]->size() / width);
                    EXPECT_EQ(row.byte_size(), expected[i]->size());
                    if (!expected[i]->empty()) {
                        EXPECT_EQ(std::string_view(row.data(), row.byte_size()),
                                  *expected[i]);
                    }
                }
            }
        }
    }
}

// The null count of nullable data must equal the unset validity bits over the
// filled rows, and the valid-row count the rest, whichever producer filled the
// rows. Non-nullable data filled from input without nulls passes too; with
// nulls in its Arrow input it is checked by ExpectArrowNullsCounted.
void
ExpectNullCount(const FieldDataBase& field, int64_t nulls) {
    int64_t unset = 0;
    for (size_t row = 0; row < field.Length(); ++row) {
        unset += field.is_valid(row) ? 0 : 1;
    }
    EXPECT_EQ(unset, nulls);
    EXPECT_EQ(field.get_null_count(), nulls);
    EXPECT_EQ(field.get_valid_rows(),
              static_cast<int64_t>(field.Length()) - nulls);
}

// Non-nullable data keeps no validity, so every row reads as valid, while the
// null count is the total of the nulls its Arrow input carried.
void
ExpectArrowNullsCounted(const FieldDataBase& field, int64_t nulls) {
    ASSERT_FALSE(field.IsNullable());
    for (size_t row = 0; row < field.Length(); ++row) {
        EXPECT_TRUE(field.is_valid(row));
    }
    EXPECT_EQ(field.get_null_count(), nulls);
    EXPECT_EQ(field.get_valid_rows(),
              static_cast<int64_t>(field.Length()) - nulls);
}

// Pack `valid` LSB first, starting at bit `offset`. The bits before `offset`
// are unset, so a reader that ignores the offset sees extra nulls.
std::vector<uint8_t>
PackValidity(const std::vector<bool>& valid, size_t offset) {
    std::vector<uint8_t> bits((offset + valid.size() + 7) / 8, 0);
    for (size_t i = 0; i < valid.size(); ++i) {
        if (valid[i]) {
            const auto bit = offset + i;
            bits[bit / 8] |= static_cast<uint8_t>(1u << (bit % 8));
        }
    }
    return bits;
}

int64_t
CountNulls(const std::vector<bool>& valid) {
    return std::count(valid.begin(), valid.end(), false);
}

// Fill batches through the four-argument overload: bitmaps that start at bit
// offsets 0, 3 and 13, rows that start at unaligned field positions, and a
// batch without a bitmap.
template <typename T>
void
ExpectFourArgumentFillsCountNulls(DataType type, const T& value) {
    for (int capacity : {0, 64}) {
        SCOPED_TRACE(::testing::Message() << "type=" << static_cast<int>(type)
                                          << " capacity=" << capacity);
        FieldData<T> data(type, true, capacity);
        // Subclasses hide the inherited overload; production calls it
        // through the base class too.
        FieldDataBase& field = data;
        int64_t nulls = 0;
        for (size_t offset : {0, 3, 13}) {
            std::vector<bool> valid(11);
            for (size_t i = 0; i < valid.size(); ++i) {
                valid[i] = (i + offset) % 3 != 0;
            }
            const auto bits = PackValidity(valid, offset);
            std::vector<T> values(valid.size(), value);
            field.FillFieldData(
                values.data(), bits.data(), valid.size(), offset);
            nulls += CountNulls(valid);
        }
        std::vector<T> values(5, value);
        field.FillFieldData(values.data(), nullptr, values.size(), 0);
        ASSERT_EQ(field.Length(), 38);
        ExpectNullCount(field, nulls);
    }
}

TEST(FieldDataNullCountTest, FourArgumentFillCountsNullsAtAnyBitOffset) {
    ExpectFourArgumentFillsCountNulls<int32_t>(DataType::INT32, 7);
    ExpectFourArgumentFillsCountNulls<double>(DataType::DOUBLE, 1.5);
    ExpectFourArgumentFillsCountNulls<std::string>(DataType::VARCHAR, "text");
    ExpectFourArgumentFillsCountNulls<Array>(DataType::ARRAY, Array());
}

TEST(FieldDataNullCountTest, NumericArrowBatchesCountEachNullOnce) {
    for (bool nullable : {false, true}) {
        for (int capacity : {0, 64}) {
            SCOPED_TRACE(::testing::Message() << "nullable=" << nullable
                                              << " capacity=" << capacity);
            FieldData<int64_t> numbers(DataType::INT64, nullable, capacity);
            FieldData<bool> flags(DataType::BOOL, nullable, capacity);
            int64_t nulls = 0;
            for (int batch = 0; batch < 3; ++batch) {
                arrow::Int64Builder number_builder;
                arrow::BooleanBuilder flag_builder;
                // A leading null that the slice drops.
                ASSERT_TRUE(number_builder.AppendNull().ok());
                ASSERT_TRUE(flag_builder.AppendNull().ok());
                for (int row = 0; row < 9; ++row) {
                    if (nullable && batch != 1 && row % 4 == batch) {
                        ASSERT_TRUE(number_builder.AppendNull().ok());
                        ASSERT_TRUE(flag_builder.AppendNull().ok());
                        ++nulls;
                    } else {
                        ASSERT_TRUE(number_builder.Append(row).ok());
                        ASSERT_TRUE(flag_builder.Append(row % 2 == 0).ok());
                    }
                }
                std::shared_ptr<arrow::Array> number_array;
                std::shared_ptr<arrow::Array> flag_array;
                ASSERT_TRUE(number_builder.Finish(&number_array).ok());
                ASSERT_TRUE(flag_builder.Finish(&flag_array).ok());
                numbers.FillFieldData(number_array->Slice(1, 9));
                flags.FillFieldData(flag_array->Slice(1, 9));
            }
            ASSERT_EQ(numbers.Length(), 27);
            ASSERT_EQ(flags.Length(), 27);
            ExpectNullCount(numbers, nulls);
            ExpectNullCount(flags, nulls);
        }
    }
}

TEST(FieldDataNullCountTest, StringAndBinaryArrowBatchesCountEachNullOnce) {
    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        FieldData<std::string> field(DataType::VARCHAR, nullable);
        int64_t nulls = 0;
        const auto fill = [&](auto& builder, int batch) {
            ASSERT_TRUE(builder.AppendNull().ok());
            for (int row = 0; row < 7; ++row) {
                if (nullable && row % 3 == batch % 3) {
                    ASSERT_TRUE(builder.AppendNull().ok());
                    ++nulls;
                } else {
                    ASSERT_TRUE(builder.Append(std::to_string(row)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            ASSERT_TRUE(builder.Finish(&array).ok());
            field.FillFieldData(array->Slice(1, 7));
        };
        for (int batch = 0; batch < 4; ++batch) {
            if (batch % 2 == 0) {
                arrow::StringBuilder builder;
                fill(builder, batch);
            } else {
                arrow::BinaryBuilder builder;
                fill(builder, batch);
            }
        }
        ASSERT_EQ(field.Length(), 28);
        ExpectNullCount(field, nulls);
    }
}

// JSON and GEOMETRY batches used to overwrite the count with the last batch's
// nulls.
TEST(FieldDataNullCountTest, JsonAndGeometryArrowBatchesAccumulateNulls) {
    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        FieldData<Json> json(DataType::JSON, nullable);
        FieldData<Geometry> geometry(DataType::GEOMETRY, nullable);
        int64_t nulls = 0;
        for (int batch = 0; batch < 3; ++batch) {
            arrow::BinaryBuilder builder;
            ASSERT_TRUE(builder.Append("{}").ok());
            for (int row = 0; row < 7; ++row) {
                if (nullable && row % 3 == batch) {
                    ASSERT_TRUE(builder.AppendNull().ok());
                    ++nulls;
                } else {
                    ASSERT_TRUE(
                        builder.Append("{\"a\":" + std::to_string(row) + "}")
                            .ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            ASSERT_TRUE(builder.Finish(&array).ok());
            json.FillFieldData(array->Slice(1, 7));
            geometry.FillFieldData(array->Slice(1, 7));
        }
        ASSERT_EQ(json.Length(), 21);
        ASSERT_EQ(geometry.Length(), 21);
        ExpectNullCount(json, nulls);
        ExpectNullCount(geometry, nulls);
    }
}

// Non-nullable field data counts the nulls of every Arrow batch it is filled
// from: INT64 through the generic fill, VARCHAR through the StringArray and
// BinaryArray fills, JSON and GEOMETRY through their BinaryArray fills. Fills
// from raw pointers carry no validity and add no nulls.
TEST(FieldDataNullCountTest, NonNullableArrowBatchesAccumulateArrowNulls) {
    FieldData<int64_t> numbers(DataType::INT64, false);
    FieldData<std::string> strings(DataType::VARCHAR, false);
    FieldData<std::string> binaries(DataType::VARCHAR, false);
    FieldData<Json> json(DataType::JSON, false);
    FieldData<Geometry> geometry(DataType::GEOMETRY, false);
    int64_t nulls = 0;
    for (int batch = 0; batch < 3; ++batch) {
        arrow::Int64Builder number_builder;
        arrow::StringBuilder string_builder;
        arrow::BinaryBuilder binary_builder;
        // A leading null that the slice drops.
        ASSERT_TRUE(number_builder.AppendNull().ok());
        ASSERT_TRUE(string_builder.AppendNull().ok());
        ASSERT_TRUE(binary_builder.AppendNull().ok());
        for (int row = 0; row < 7; ++row) {
            if (row % 3 == batch) {
                ASSERT_TRUE(number_builder.AppendNull().ok());
                ASSERT_TRUE(string_builder.AppendNull().ok());
                ASSERT_TRUE(binary_builder.AppendNull().ok());
                ++nulls;
            } else {
                const auto text = "{\"a\":" + std::to_string(row) + "}";
                ASSERT_TRUE(number_builder.Append(row).ok());
                ASSERT_TRUE(string_builder.Append(text).ok());
                ASSERT_TRUE(binary_builder.Append(text).ok());
            }
        }
        std::shared_ptr<arrow::Array> number_array;
        std::shared_ptr<arrow::Array> string_array;
        std::shared_ptr<arrow::Array> binary_array;
        ASSERT_TRUE(number_builder.Finish(&number_array).ok());
        ASSERT_TRUE(string_builder.Finish(&string_array).ok());
        ASSERT_TRUE(binary_builder.Finish(&binary_array).ok());
        numbers.FillFieldData(number_array->Slice(1, 7));
        strings.FillFieldData(string_array->Slice(1, 7));
        binaries.FillFieldData(binary_array->Slice(1, 7));
        json.FillFieldData(binary_array->Slice(1, 7));
        geometry.FillFieldData(binary_array->Slice(1, 7));
    }
    ASSERT_EQ(nulls, 7);

    FieldDataBase& number_base = numbers;
    std::vector<int64_t> more_numbers(4, 9);
    number_base.FillFieldData(more_numbers.data(), more_numbers.size());
    FieldDataBase& string_base = strings;
    std::vector<std::string> more_strings(4, "x");
    string_base.FillFieldData(more_strings.data(), more_strings.size());

    ASSERT_EQ(numbers.Length(), 25);
    ASSERT_EQ(strings.Length(), 25);
    ASSERT_EQ(binaries.Length(), 21);
    ASSERT_EQ(json.Length(), 21);
    ASSERT_EQ(geometry.Length(), 21);
    ExpectArrowNullsCounted(numbers, nulls);
    ExpectArrowNullsCounted(strings, nulls);
    ExpectArrowNullsCounted(binaries, nulls);
    ExpectArrowNullsCounted(json, nulls);
    ExpectArrowNullsCounted(geometry, nulls);
}

TEST(FieldDataNullCountTest, ArrayValueListBatchesCountEachNullOnce) {
    proto::schema::TypeSchema type;
    type.set_nullable(true);
    type.mutable_array_element()->set_leaf_type(proto::schema::Int64);
    FieldData<ArrayValue> field(type, true);
    int64_t nulls = 0;
    for (int batch = 0; batch < 3; ++batch) {
        arrow::ListBuilder builder(arrow::default_memory_pool(),
                                   std::make_shared<arrow::Int64Builder>());
        auto* values =
            static_cast<arrow::Int64Builder*>(builder.value_builder());
        ASSERT_TRUE(builder.AppendNull().ok());
        for (int row = 0; row < 6; ++row) {
            if (row % 3 == batch) {
                ASSERT_TRUE(builder.AppendNull().ok());
                ++nulls;
            } else {
                ASSERT_TRUE(builder.Append().ok());
                ASSERT_TRUE(values->Append(row).ok());
            }
        }
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        field.FillFieldData(array->Slice(1, 6));
    }
    ASSERT_EQ(field.Length(), 18);
    ExpectNullCount(field, nulls);
}

TEST(FieldDataNullCountTest, ConstructorsAndNullFillsCountNullsOnce) {
    FieldData<int64_t> numbers(DataType::INT64, true, 10, std::nullopt);
    ExpectNullCount(numbers, 10);
    // Later rows share the last validity byte with the null rows.
    std::vector<int64_t> more(5, 3);
    numbers.FillFieldData(more.data(), nullptr, more.size(), 0);
    ExpectNullCount(numbers, 10);

    FieldData<int64_t> defaulted(
        DataType::INT64, true, 10, std::optional<int64_t>(4));
    ExpectNullCount(defaulted, 0);

    FieldData<std::string> strings(DataType::VARCHAR, true, 6, std::nullopt);
    ExpectNullCount(strings, 6);

    FieldData<Json> json(DataType::JSON, true, 3, std::nullopt);
    ExpectNullCount(json, 3);
    json.add_json_data({Json(simdjson::padded_string(std::string("{}"))),
                        Json(simdjson::padded_string(std::string("[1]")))});
    ExpectNullCount(json, 3);

    // An added ARRAY field is filled with null rows.
    proto::schema::TypeSchema type;
    type.set_nullable(true);
    type.mutable_array_element()->set_leaf_type(proto::schema::Int64);
    FieldData<ArrayValue> arrays(type, true);
    arrays.FillFieldData(std::optional<DefaultValueType>(), 4);
    ExpectNullCount(arrays, 4);

    // Rows 1, 3, 6 and 8 are null.
    using Owned = FieldDataImpl<int64_t, true>;
    Owned owned(1,
                DataType::INT64,
                true,
                FixedVector<int64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
                FixedVector<uint8_t>{0b10110101, 0b00000010});
    ExpectNullCount(owned, 4);
    EXPECT_ANY_THROW(Owned(1,
                           DataType::INT64,
                           true,
                           FixedVector<int64_t>(size_t{9}, int64_t{1}),
                           FixedVector<uint8_t>(size_t{1}, uint8_t{0xFF})));
}

// get_valid_rows() of vector field data counts filled rows, not the buffered
// capacity, and nullable vectors count each null once.
TEST(FieldDataNullCountTest, VectorValidRowsCountFilledRows) {
    using SparseRow = knowhere::sparse::SparseRow<SparseValueType>;
    constexpr int64_t dim = 4;
    for (int capacity : {0, 32}) {
        SCOPED_TRACE(capacity);
        FieldData<FloatVector> dense_data(
            dim, DataType::VECTOR_FLOAT, false, capacity);
        FieldDataBase& dense = dense_data;
        std::vector<float> vectors(3 * dim, 1.0f);
        dense.FillFieldData(vectors.data(), 3);
        ExpectNullCount(dense, 0);

        FieldData<SparseFloatVector> sparse_data(
            DataType::VECTOR_SPARSE_U32_F32, false, capacity);
        FieldDataBase& sparse = sparse_data;
        std::vector<SparseRow> rows(3);
        sparse.FillFieldData(rows.data(), rows.size());
        ExpectNullCount(sparse, 0);

        FieldData<FloatVector> nullable_dense_data(
            dim, DataType::VECTOR_FLOAT, true, capacity);
        FieldData<SparseFloatVector> nullable_sparse_data(
            DataType::VECTOR_SPARSE_U32_F32, true, capacity);
        FieldDataBase& nullable_dense = nullable_dense_data;
        FieldDataBase& nullable_sparse = nullable_sparse_data;
        int64_t nulls = 0;
        for (size_t offset : {0, 5}) {
            std::vector<bool> valid(9);
            for (size_t i = 0; i < valid.size(); ++i) {
                valid[i] = (i + offset) % 2 == 0;
            }
            const auto bits = PackValidity(valid, offset);
            const auto valid_rows =
                valid.size() - static_cast<size_t>(CountNulls(valid));
            std::vector<float> compact(valid_rows * dim, 2.0f);
            nullable_dense.FillFieldData(
                compact.data(), bits.data(), valid.size(), offset);
            std::vector<SparseRow> sparse_rows(valid_rows);
            nullable_sparse.FillFieldData(
                sparse_rows.data(), bits.data(), valid.size(), offset);
            nulls += CountNulls(valid);
        }
        std::vector<float> compact(2 * dim, 3.0f);
        nullable_dense.FillFieldData(compact.data(), nullptr, 2, 0);
        std::vector<SparseRow> sparse_rows(2);
        nullable_sparse.FillFieldData(sparse_rows.data(), nullptr, 2, 0);
        ASSERT_EQ(nullable_dense.Length(), 20);
        ExpectNullCount(nullable_dense, nulls);
        ExpectNullCount(nullable_sparse, nulls);
    }
}

// Fills nullable vector data through the four-argument overload with a mixed
// batch whose bitmap starts at bit 3, an all-null batch, a batch without a
// bitmap and a mixed batch whose bitmap starts at bit 5. make_rows(first,
// count) returns the compact values of stored rows [first, first + count).
// After each batch, check_stored(physical, stored) checks DataSize() and the
// stored rows; physical maps each logical row to its stored row, -1 if null.
template <typename MakeRows, typename CheckStored>
void
ExpectNullableVectorBatches(FieldDataBase& field,
                            MakeRows make_rows,
                            CheckStored check_stored) {
    struct Batch {
        std::vector<bool> valid;
        size_t offset;
        bool has_bitmap;
    };
    const std::vector<Batch> batches{
        {{true, false, true, true, false, true}, 3, true},
        {std::vector<bool>(5, false), 0, true},
        {std::vector<bool>(3, true), 0, false},
        {{false, true, true, false, true, false, true}, 5, true},
    };
    std::vector<int64_t> physical;
    int64_t stored = 0;
    int64_t nulls = 0;
    for (size_t batch = 0; batch < batches.size(); ++batch) {
        SCOPED_TRACE(::testing::Message() << "batch=" << batch);
        const auto& valid = batches[batch].valid;
        const auto bits = PackValidity(valid, batches[batch].offset);
        const auto batch_nulls = CountNulls(valid);
        auto rows =
            make_rows(stored, static_cast<int64_t>(valid.size()) - batch_nulls);
        field.FillFieldData(rows.data(),
                            batches[batch].has_bitmap ? bits.data() : nullptr,
                            valid.size(),
                            batches[batch].offset);
        for (bool row_valid : valid) {
            physical.push_back(row_valid ? stored++ : -1);
        }
        nulls += batch_nulls;
        ASSERT_EQ(field.Length(), physical.size());
        EXPECT_EQ(field.get_null_count(), nulls);
        EXPECT_EQ(
            field.get_valid_rows(),
            static_cast<int64_t>(field.Length()) - field.get_null_count());
        EXPECT_EQ(field.get_valid_rows(), stored);
        for (size_t row = 0; row < physical.size(); ++row) {
            EXPECT_EQ(field.is_valid(row), physical[row] >= 0);
        }
        check_stored(physical, stored);
    }
}

// Nullable vector data stores only its valid rows, so each batch is written
// after the rows already stored, not at its logical start, and DataSize()
// covers only the stored rows.
TEST(FieldDataNullCountTest, NullableVectorBatchesAppendAfterStoredRows) {
    using SparseRow = knowhere::sparse::SparseRow<SparseValueType>;
    constexpr int64_t dim = 4;
    // The values of stored row k depend on k, so a row written at the wrong
    // stored position reads back different values.
    auto value = [](int64_t k, int64_t i) {
        return static_cast<float>(100 + k * 10 + i);
    };
    auto sparse_row = [&](int64_t k) {
        SparseRow row(k % 3 + 1);
        for (size_t i = 0; i < row.size(); ++i) {
            row.set_at(i, k * 10 + i, value(k, i));
        }
        return row;
    };
    auto array_values = [&](int64_t k) {
        std::vector<float> values((k % 3 + 1) * dim);
        for (size_t i = 0; i < values.size(); ++i) {
            values[i] = value(k, i);
        }
        return values;
    };
    for (int capacity : {0, 32}) {
        SCOPED_TRACE(::testing::Message() << "capacity=" << capacity);

        FieldData<FloatVector> dense_data(
            dim, DataType::VECTOR_FLOAT, true, capacity);
        FieldDataBase& dense = dense_data;
        ExpectNullableVectorBatches(
            dense,
            [&](int64_t first, int64_t count) {
                std::vector<float> rows(count * dim);
                for (int64_t k = 0; k < count; ++k) {
                    for (int64_t i = 0; i < dim; ++i) {
                        rows[k * dim + i] = value(first + k, i);
                    }
                }
                return rows;
            },
            [&](const std::vector<int64_t>& physical, int64_t stored) {
                EXPECT_EQ(dense.DataSize(),
                          stored * dim * static_cast<int64_t>(sizeof(float)));
                const auto* data = static_cast<const float*>(dense.Data());
                for (int64_t k = 0; k < stored; ++k) {
                    for (int64_t i = 0; i < dim; ++i) {
                        EXPECT_EQ(data[k * dim + i], value(k, i));
                    }
                }
                for (size_t row = 0; row < physical.size(); ++row) {
                    const void* expected = physical[row] < 0
                                               ? nullptr
                                               : data + physical[row] * dim;
                    EXPECT_EQ(dense.RawValue(row), expected);
                }
            });

        FieldData<SparseFloatVector> sparse_data(
            DataType::VECTOR_SPARSE_U32_F32, true, capacity);
        FieldDataBase& sparse = sparse_data;
        ExpectNullableVectorBatches(
            sparse,
            [&](int64_t first, int64_t count) {
                std::vector<SparseRow> rows;
                for (int64_t k = first; k < first + count; ++k) {
                    rows.push_back(sparse_row(k));
                }
                return rows;
            },
            [&](const std::vector<int64_t>& physical, int64_t stored) {
                const auto* data = static_cast<const SparseRow*>(sparse.Data());
                int64_t bytes = 0;
                for (int64_t k = 0; k < stored; ++k) {
                    const auto expected = sparse_row(k);
                    const auto expected_bytes =
                        static_cast<int64_t>(expected.data_byte_size());
                    bytes += expected_bytes;
                    EXPECT_EQ(sparse.DataSize(k), expected_bytes);
                    ASSERT_EQ(data[k].size(), expected.size());
                    for (size_t i = 0; i < expected.size(); ++i) {
                        EXPECT_EQ(data[k][i].id, expected[i].id);
                        EXPECT_EQ(data[k][i].val, expected[i].val);
                    }
                }
                EXPECT_EQ(sparse.DataSize(), bytes);
                EXPECT_ANY_THROW(sparse.DataSize(stored));
                for (size_t row = 0; row < physical.size(); ++row) {
                    const void* expected =
                        physical[row] < 0 ? nullptr : data + physical[row];
                    EXPECT_EQ(sparse.RawValue(row), expected);
                }
            });

        FieldData<VectorArray> array_data(
            dim, DataType::VECTOR_FLOAT, true, capacity);
        FieldDataBase& arrays = array_data;
        ExpectNullableVectorBatches(
            arrays,
            [&](int64_t first, int64_t count) {
                std::vector<VectorArray> rows;
                rows.reserve(count);
                for (int64_t k = first; k < first + count; ++k) {
                    const auto values = array_values(k);
                    rows.emplace_back(values.data(),
                                      static_cast<int>(values.size() / dim),
                                      dim,
                                      DataType::VECTOR_FLOAT);
                }
                return rows;
            },
            [&](const std::vector<int64_t>&, int64_t stored) {
                const auto* data =
                    static_cast<const VectorArray*>(arrays.Data());
                int64_t bytes = 0;
                for (int64_t k = 0; k < stored; ++k) {
                    const auto expected = array_values(k);
                    const auto expected_bytes = expected.size() * sizeof(float);
                    bytes += expected_bytes;
                    EXPECT_EQ(arrays.DataSize(k),
                              static_cast<int64_t>(expected_bytes));
                    ASSERT_EQ(data[k].byte_size(), expected_bytes);
                    EXPECT_EQ(
                        std::memcmp(
                            data[k].data(), expected.data(), expected_bytes),
                        0);
                }
                EXPECT_EQ(arrays.DataSize(), bytes);
                EXPECT_ANY_THROW(arrays.DataSize(stored));
            });
    }
}

}  // namespace
}  // namespace milvus
