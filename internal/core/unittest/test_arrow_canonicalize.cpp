// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

#include <arrow/array.h>
#include <arrow/array/concatenate.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_nested.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "common/TypesArrow.h"
#include "storage/Util.h"

using milvus::storage::CanonicalizeArrowVariants;

namespace {

std::shared_ptr<arrow::Array>
MakeStringViewArray(const std::vector<std::string>& vals,
                    const std::vector<bool>& valid) {
    arrow::StringViewBuilder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(b.Append(vals[i]).ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

std::shared_ptr<arrow::Array>
MakeLargeStringArray(const std::vector<std::string>& vals,
                     const std::vector<bool>& valid) {
    arrow::LargeStringBuilder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(b.Append(vals[i]).ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

std::shared_ptr<arrow::Array>
MakeBinaryViewArray(const std::vector<std::string>& vals,
                    const std::vector<bool>& valid) {
    arrow::BinaryViewBuilder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(
                b.Append(reinterpret_cast<const uint8_t*>(vals[i].data()),
                         vals[i].size())
                    .ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

std::shared_ptr<arrow::Array>
MakeLargeBinaryArray(const std::vector<std::string>& vals,
                     const std::vector<bool>& valid) {
    arrow::LargeBinaryBuilder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(
                b.Append(reinterpret_cast<const uint8_t*>(vals[i].data()),
                         vals[i].size())
                    .ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

}  // namespace

// ===== CanonicalizeArrowVariants =====

TEST(CanonicalizeArrowVariants, StringViewToString) {
    auto in = MakeStringViewArray({"a", "bb", "ccc"}, {true, true, true});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::STRING);
    auto sa = std::static_pointer_cast<arrow::StringArray>(out);
    ASSERT_EQ(sa->length(), 3);
    EXPECT_EQ(sa->GetString(0), "a");
    EXPECT_EQ(sa->GetString(1), "bb");
    EXPECT_EQ(sa->GetString(2), "ccc");
}

TEST(CanonicalizeArrowVariants, StringViewWithNull) {
    auto in = MakeStringViewArray({"x", "", "z"}, {true, false, true});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::STRING);
    auto sa = std::static_pointer_cast<arrow::StringArray>(out);
    EXPECT_EQ(sa->null_count(), 1);
    EXPECT_TRUE(sa->IsNull(1));
    EXPECT_EQ(sa->GetString(0), "x");
    EXPECT_EQ(sa->GetString(2), "z");
}

TEST(CanonicalizeArrowVariants, LargeStringToString) {
    auto in = MakeLargeStringArray({"hello", "world"}, {true, true});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::STRING);
    auto sa = std::static_pointer_cast<arrow::StringArray>(out);
    EXPECT_EQ(sa->GetString(0), "hello");
    EXPECT_EQ(sa->GetString(1), "world");
}

TEST(CanonicalizeArrowVariants, BinaryViewToBinary) {
    std::string b1{"\x01\x02", 2};
    std::string b2{"\xff\xfe\xfd", 3};
    auto in = MakeBinaryViewArray({b1, b2}, {true, true});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::BINARY);
    auto ba = std::static_pointer_cast<arrow::BinaryArray>(out);
    EXPECT_EQ(ba->GetString(0), b1);
    EXPECT_EQ(ba->GetString(1), b2);
}

TEST(CanonicalizeArrowVariants, LargeBinaryToBinary) {
    auto in = MakeLargeBinaryArray({"abc", "de"}, {true, true});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::BINARY);
    auto ba = std::static_pointer_cast<arrow::BinaryArray>(out);
    EXPECT_EQ(ba->GetString(0), "abc");
    EXPECT_EQ(ba->GetString(1), "de");
}

TEST(CanonicalizeArrowVariants, CanonicalStringPassthrough) {
    arrow::StringBuilder b;
    ASSERT_TRUE(b.Append("foo").ok());
    std::shared_ptr<arrow::Array> in;
    ASSERT_TRUE(b.Finish(&in).ok());
    auto out = CanonicalizeArrowVariants(in);
    EXPECT_EQ(out.get(), in.get());  // zero-copy passthrough
}

TEST(CanonicalizeArrowVariants, CanonicalIntPassthrough) {
    arrow::Int32Builder b;
    ASSERT_TRUE(b.Append(42).ok());
    std::shared_ptr<arrow::Array> in;
    ASSERT_TRUE(b.Finish(&in).ok());
    auto out = CanonicalizeArrowVariants(in);
    EXPECT_EQ(out.get(), in.get());
}

TEST(CanonicalizeArrowVariants, LargeListToList) {
    auto values =
        MakeLargeStringArray({"a", "b", "c", "d"}, {true, true, true, true});
    // Build LargeListArray with offsets [0, 2, 2, 4] -> [[a,b], [], [c,d]]
    arrow::Int64Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 2, 2, 4}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());
    auto large_list_result =
        arrow::LargeListArray::FromArrays(*offsets, *values);
    ASSERT_TRUE(large_list_result.ok());
    auto in = *large_list_result;

    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::LIST);
    auto la = std::static_pointer_cast<arrow::ListArray>(out);
    ASSERT_EQ(la->length(), 3);
    // Inner values must be canonical STRING
    EXPECT_EQ(la->values()->type_id(), arrow::Type::STRING);
    auto inner = std::static_pointer_cast<arrow::StringArray>(la->values());
    EXPECT_EQ(la->value_length(0), 2);
    EXPECT_EQ(la->value_length(1), 0);
    EXPECT_EQ(la->value_length(2), 2);
    EXPECT_EQ(inner->GetString(la->value_offset(0) + 0), "a");
    EXPECT_EQ(inner->GetString(la->value_offset(0) + 1), "b");
    EXPECT_EQ(inner->GetString(la->value_offset(2) + 0), "c");
    EXPECT_EQ(inner->GetString(la->value_offset(2) + 1), "d");
}

TEST(CanonicalizeArrowVariants, ListWithStringViewInnerRecurses) {
    auto values = MakeStringViewArray({"x", "y", "z"}, {true, true, true});
    arrow::Int32Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 1, 3}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());
    auto list_result = arrow::ListArray::FromArrays(*offsets, *values);
    ASSERT_TRUE(list_result.ok());
    auto in = *list_result;

    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::LIST);
    auto la = std::static_pointer_cast<arrow::ListArray>(out);
    EXPECT_EQ(la->values()->type_id(), arrow::Type::STRING);
    EXPECT_EQ(la->length(), 2);
}

TEST(CanonicalizeArrowVariants, FixedSizeListWithViewInnerRecurses) {
    auto values =
        MakeStringViewArray({"a", "b", "c", "d"}, {true, true, true, true});
    auto fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(values->type(), 2), 2, values);
    auto out = CanonicalizeArrowVariants(fsl);
    ASSERT_EQ(out->type_id(), arrow::Type::FIXED_SIZE_LIST);
    auto fsla = std::static_pointer_cast<arrow::FixedSizeListArray>(out);
    EXPECT_EQ(fsla->values()->type_id(), arrow::Type::STRING);
}

TEST(CanonicalizeArrowVariants, EmptyArray) {
    auto in = MakeStringViewArray({}, {});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::STRING);
    EXPECT_EQ(out->length(), 0);
}

namespace {
milvus::FieldMeta
MakeExternalFieldMetaForTest(milvus::DataType data_type,
                             int64_t dim,
                             bool nullable,
                             milvus::DataType element_type) {
    const auto name = milvus::FieldName("field");
    const auto field_id = milvus::FieldId(1000);
    const auto external_field = "external_field";
    if (data_type == milvus::DataType::VECTOR_ARRAY) {
        return milvus::FieldMeta(name,
                                 field_id,
                                 data_type,
                                 element_type,
                                 dim,
                                 std::nullopt,
                                 nullable,
                                 false,
                                 external_field);
    }
    if (milvus::IsVectorDataType(data_type)) {
        return milvus::FieldMeta(name,
                                 field_id,
                                 data_type,
                                 dim,
                                 std::nullopt,
                                 nullable,
                                 std::nullopt,
                                 external_field);
    }
    if (milvus::IsStringDataType(data_type)) {
        return milvus::FieldMeta(name,
                                 field_id,
                                 data_type,
                                 65535,
                                 nullable,
                                 std::nullopt,
                                 external_field);
    }
    if (milvus::IsArrayDataType(data_type)) {
        return milvus::FieldMeta(
            name,
            field_id,
            data_type,
            element_type,
            nullable,
            false,
            std::optional<milvus::DefaultValueType>{std::nullopt},
            external_field);
    }
    return milvus::FieldMeta(
        name, field_id, data_type, nullable, std::nullopt, external_field);
}

std::shared_ptr<arrow::Array>
NormalizeVectorArraysToFixedSizeBinaryForTest(
    const std::vector<std::shared_ptr<arrow::Array>>& arrays,
    milvus::DataType data_type,
    int64_t dim,
    bool nullable = false) {
    AssertInfo(arrays.size() == 1, "test helper expects one array");
    auto field_meta = MakeExternalFieldMetaForTest(
        data_type, dim, nullable, milvus::DataType::NONE);
    return milvus::storage::NormalizeExternalArrow(arrays.front(), field_meta);
}

class ScopedExternalVectorPartialNullPolicy {
 public:
    explicit ScopedExternalVectorPartialNullPolicy(bool enabled)
        : previous_(milvus::storage::GetExternalVectorPartialNullAsRowNull()) {
        milvus::storage::SetExternalVectorPartialNullAsRowNull(enabled);
    }

    ~ScopedExternalVectorPartialNullPolicy() {
        milvus::storage::SetExternalVectorPartialNullAsRowNull(previous_);
    }

 private:
    bool previous_;
};

std::shared_ptr<arrow::Array>
MakeInt32Array(const std::vector<int32_t>& vals,
               const std::vector<bool>& valid) {
    arrow::Int32Builder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(b.Append(vals[i]).ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

std::shared_ptr<arrow::Array>
MakeInt64Array(const std::vector<int64_t>& vals,
               const std::vector<bool>& valid) {
    arrow::Int64Builder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(b.Append(vals[i]).ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}

std::shared_ptr<arrow::Array>
MakeDoubleArray(const std::vector<double>& vals,
                const std::vector<bool>& valid) {
    arrow::DoubleBuilder b;
    for (size_t i = 0; i < vals.size(); ++i) {
        if (!valid[i]) {
            EXPECT_TRUE(b.AppendNull().ok());
        } else {
            EXPECT_TRUE(b.Append(vals[i]).ok());
        }
    }
    std::shared_ptr<arrow::Array> out;
    EXPECT_TRUE(b.Finish(&out).ok());
    return out;
}
}  // namespace

// ===== Scalar numeric mismatch rejection (via NormalizeExternalArrow) =====
// External Arrow numeric types must match the Milvus scalar type exactly.
// Wider integer inputs are rejected instead of implicitly narrowed.

TEST(ScalarNumericMismatch, Int32RejectsInt8) {
    auto in =
        MakeInt32Array({0, 1, 99, -128, 127}, {true, true, true, true, true});
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT8, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(in, field_meta),
                 std::exception);
}

TEST(ScalarNumericMismatch, Int32RejectsInt16) {
    auto in =
        MakeInt32Array({0, 1000, -32768, 32767}, {true, true, true, true});
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT16, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(in, field_meta),
                 std::exception);
}

TEST(ScalarNumericMismatch, Int32RejectsInt8WithNulls) {
    auto in = MakeInt32Array({5, 0, 7}, {true, false, true});
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT8, 0, true, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(in, field_meta),
                 std::exception);
}

TEST(ScalarNumericMismatch, Int32RejectsInt8EvenWhenInRange) {
    auto in = MakeInt32Array({5}, {true});
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT8, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(in, field_meta),
                 std::exception);
}

TEST(ScalarNumericMismatch, ExactMatchPassesThrough) {
    arrow::Int8Builder b;
    ASSERT_TRUE(b.Append(int8_t{5}).ok());
    std::shared_ptr<arrow::Array> in;
    ASSERT_TRUE(b.Finish(&in).ok());
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT8, 0, false, milvus::DataType::NONE);
    auto out = milvus::storage::NormalizeExternalArrow(in, field_meta);
    EXPECT_EQ(out.get(), in.get());
}

TEST(NormalizeExternalArrow, Int64RejectsString) {
    arrow::StringBuilder builder;
    ASSERT_TRUE(builder.AppendValues({"1", "2"}).ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT64, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, Issue49392ScalarMismatchesReject) {
    arrow::StringBuilder string_builder;
    ASSERT_TRUE(string_builder.AppendValues({"abcd", "efgh"}).ok());
    std::shared_ptr<arrow::Array> string_input;
    ASSERT_TRUE(string_builder.Finish(&string_input).ok());

    for (auto data_type : {milvus::DataType::BOOL,
                           milvus::DataType::INT8,
                           milvus::DataType::INT16,
                           milvus::DataType::INT32,
                           milvus::DataType::INT64,
                           milvus::DataType::FLOAT,
                           milvus::DataType::DOUBLE,
                           milvus::DataType::TIMESTAMPTZ}) {
        auto field_meta = MakeExternalFieldMetaForTest(
            data_type, 0, false, milvus::DataType::NONE);
        EXPECT_THROW(
            milvus::storage::NormalizeExternalArrow(string_input, field_meta),
            std::exception);
    }

    auto int64_input = MakeInt64Array({1, 2}, {true, true});
    auto float_field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::FLOAT, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(int64_input, float_field_meta),
        std::exception);
    auto double_field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::DOUBLE, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(int64_input, double_field_meta),
        std::exception);

    auto double_input = MakeDoubleArray({1.0, 2.0}, {true, true});
    auto int64_field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::INT64, 0, false, milvus::DataType::NONE);
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(double_input, int64_field_meta),
        std::exception);
}

TEST(NormalizeExternalArrow, TimestamptzAcceptsTimestampAndInt64) {
    arrow::TimestampBuilder builder(arrow::timestamp(arrow::TimeUnit::MICRO),
                                    arrow::default_memory_pool());
    ASSERT_TRUE(builder.AppendValues({1000, 2000}).ok());
    std::shared_ptr<arrow::Array> timestamp_input;
    ASSERT_TRUE(builder.Finish(&timestamp_input).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::TIMESTAMPTZ, 0, false, milvus::DataType::NONE);
    auto timestamp_out =
        milvus::storage::NormalizeExternalArrow(timestamp_input, field_meta);
    ASSERT_EQ(timestamp_out->type_id(), arrow::Type::INT64);

    auto int64_input = MakeInt64Array({1000, 2000}, {true, true});
    auto int64_out =
        milvus::storage::NormalizeExternalArrow(int64_input, field_meta);
    EXPECT_EQ(int64_out.get(), int64_input.get());
}

TEST(NormalizeExternalArrow, StringLikeFieldsRejectInt64) {
    auto int64_input = MakeInt64Array({1, 2}, {true, true});
    for (auto data_type : {milvus::DataType::VARCHAR,
                           milvus::DataType::STRING,
                           milvus::DataType::TEXT,
                           milvus::DataType::JSON,
                           milvus::DataType::GEOMETRY}) {
        auto field_meta = MakeExternalFieldMetaForTest(
            data_type, 0, false, milvus::DataType::NONE);
        EXPECT_THROW(
            milvus::storage::NormalizeExternalArrow(int64_input, field_meta),
            std::exception);
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary, ListDimMismatchAsserts) {
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1.0f, 2.0f, 3.0f}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 3}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary, ListElementTypeMismatchAsserts) {
    arrow::Int64Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary, ListNullElementAsserts) {
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableListAllNullChildrenBecomeRowNull) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1.0f, 2.0f}).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 4}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    auto binary = std::static_pointer_cast<arrow::BinaryArray>(output);
    ASSERT_EQ(binary->length(), 2);
    EXPECT_TRUE(binary->IsValid(0));
    EXPECT_TRUE(binary->IsNull(1));
    EXPECT_EQ(binary->value_length(0), 2 * sizeof(float));
    EXPECT_EQ(binary->value_length(1), 0);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableFixedSizeListAllNullChildrenBecomeRowNull) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendValues({3.0f, 4.0f}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 2, values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    auto binary = std::static_pointer_cast<arrow::BinaryArray>(output);
    ASSERT_EQ(binary->length(), 2);
    EXPECT_TRUE(binary->IsNull(0));
    EXPECT_TRUE(binary->IsValid(1));
    EXPECT_EQ(binary->value_length(0), 0);
    EXPECT_EQ(binary->value_length(1), 2 * sizeof(float));
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableListPreservesParentNullWhenPromotingAllNullChildren) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    auto values_builder = std::make_shared<arrow::FloatBuilder>();
    arrow::ListBuilder list_builder(arrow::default_memory_pool(),
                                    values_builder);

    ASSERT_TRUE(list_builder.Append().ok());
    ASSERT_TRUE(values_builder->AppendValues({1.0f, 2.0f}).ok());
    ASSERT_TRUE(list_builder.AppendNull().ok());
    ASSERT_TRUE(list_builder.Append().ok());
    ASSERT_TRUE(values_builder->AppendNull().ok());
    ASSERT_TRUE(values_builder->AppendNull().ok());

    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(list_builder.Finish(&input).ok());
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    auto binary = std::static_pointer_cast<arrow::BinaryArray>(output);
    ASSERT_EQ(binary->length(), 3);
    EXPECT_EQ(binary->null_count(), 2);
    EXPECT_TRUE(binary->IsValid(0));
    EXPECT_TRUE(binary->IsNull(1));
    EXPECT_TRUE(binary->IsNull(2));
    EXPECT_EQ(binary->value_length(0), 2 * sizeof(float));
    EXPECT_EQ(binary->value_length(1), 0);
    EXPECT_EQ(binary->value_length(2), 0);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableSlicedListPreservesParentNullAtLogicalOffset) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    auto values_builder = std::make_shared<arrow::FloatBuilder>();
    arrow::ListBuilder list_builder(arrow::default_memory_pool(),
                                    values_builder);

    ASSERT_TRUE(list_builder.Append().ok());
    ASSERT_TRUE(values_builder->AppendValues({1.0f, 2.0f}).ok());
    ASSERT_TRUE(list_builder.AppendNull().ok());
    ASSERT_TRUE(list_builder.Append().ok());
    ASSERT_TRUE(values_builder->AppendValues({3.0f, 4.0f}).ok());

    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(list_builder.Finish(&input).ok());
    auto sliced = input->Slice(1, 2);
    ASSERT_EQ(sliced->offset(), 1);

    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {sliced}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    auto binary = std::static_pointer_cast<arrow::BinaryArray>(output);
    ASSERT_EQ(binary->length(), 2);
    EXPECT_TRUE(binary->IsNull(0));
    ASSERT_TRUE(binary->IsValid(1));
    ASSERT_EQ(binary->value_length(1), 2 * sizeof(float));
    auto view = binary->GetView(1);
    float actual[2];
    std::memcpy(actual, view.data(), view.size());
    EXPECT_FLOAT_EQ(actual[0], 3.0f);
    EXPECT_FLOAT_EQ(actual[1], 4.0f);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableListPartialNullPolicyErrorReturnsDataFormatBroken) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    try {
        static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
            {input}, milvus::DataType::VECTOR_FLOAT, 2, true));
        FAIL() << "expected partial-null vector to be rejected";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableListPartialNullPolicyNullBecomesRowNull) {
    ScopedExternalVectorPartialNullPolicy policy(true);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    EXPECT_TRUE(output->IsNull(0));
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableFixedSizeListPartialNullPolicyErrorReturnsDataFormatBroken) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 1, values);
    try {
        static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
            {input}, milvus::DataType::VECTOR_FLOAT, 2, true));
        FAIL() << "expected partial-null vector to be rejected";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NullableFixedSizeListPartialNullPolicyNullBecomesRowNull) {
    ScopedExternalVectorPartialNullPolicy policy(true);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 1, values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(output->type_id(), arrow::Type::BINARY);
    EXPECT_TRUE(output->IsNull(0));
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     NonNullableListPartialNullPolicyNullStillRejects) {
    ScopedExternalVectorPartialNullPolicy policy(true);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.Append(1.0f).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    try {
        static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
            {input}, milvus::DataType::VECTOR_FLOAT, 2, false));
        FAIL() << "expected non-nullable partial-null vector to be rejected";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary, FixedSizeListDimMismatchAsserts) {
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1.0f, 2.0f, 3.0f}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 3), 1, values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     FixedSizeListElementTypeMismatchAsserts) {
    arrow::Int64Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::int64(), 2), 1, values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     BinaryVectorFixedSizeListUInt8NormalizesToFixedSizeBinary) {
    arrow::UInt8Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({0x01, 0x02, 0x03, 0x04}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::uint8(), 2), 2, values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_BINARY, 16);
    ASSERT_EQ(output->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    auto fsb = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(output);
    ASSERT_EQ(fsb->byte_width(), 2);
    const uint8_t expected0[] = {0x01, 0x02};
    const uint8_t expected1[] = {0x03, 0x04};
    EXPECT_EQ(std::memcmp(fsb->Value(0), expected0, sizeof(expected0)), 0);
    EXPECT_EQ(std::memcmp(fsb->Value(1), expected1, sizeof(expected1)), 0);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     BFloat16VectorFixedSizeListUInt8NormalizesToFixedSizeBinary) {
    arrow::UInt8Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({0x01, 0x02, 0x03, 0x04}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::uint8(), 4), 1, values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_BFLOAT16, 2);
    ASSERT_EQ(output->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    auto fsb = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(output);
    ASSERT_EQ(fsb->byte_width(), 4);
    const uint8_t expected[] = {0x01, 0x02, 0x03, 0x04};
    EXPECT_EQ(std::memcmp(fsb->Value(0), expected, sizeof(expected)), 0);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     BinaryVectorListUInt8NormalizesToFixedSizeBinary) {
    arrow::UInt8Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({0x01, 0x02, 0x03, 0x04}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 4}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto output = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_BINARY, 16);
    ASSERT_EQ(output->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    auto fsb = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(output);
    ASSERT_EQ(fsb->byte_width(), 2);
    const uint8_t expected0[] = {0x01, 0x02};
    const uint8_t expected1[] = {0x03, 0x04};
    EXPECT_EQ(std::memcmp(fsb->Value(0), expected0, sizeof(expected0)), 0);
    EXPECT_EQ(std::memcmp(fsb->Value(1), expected1, sizeof(expected1)), 0);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     BinaryVectorRejectsNonUInt8FixedSizeList) {
    arrow::Int8Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 0, 1, 0, 1, 0, 1, 0}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::int8(), 8), 1, values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_BINARY, 8),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     BFloat16VectorRejectsNonUInt8FixedSizeList) {
    arrow::Int16Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::int16(), 2), 1, values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_BFLOAT16, 2),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     ByteVectorFixedSizeListWidthMismatchAsserts) {
    arrow::UInt8Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({0x01, 0x02, 0x03}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::uint8(), 3), 1, values);
    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_BINARY, 16),
                 std::exception);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     FixedSizeBinaryWidthMismatchAsserts) {
    auto fsb_type = arrow::fixed_size_binary(3 * sizeof(float));
    arrow::FixedSizeBinaryBuilder builder(fsb_type);
    float values[3] = {1.0f, 2.0f, 3.0f};
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(values)).ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    EXPECT_THROW(NormalizeVectorArraysToFixedSizeBinaryForTest(
                     {input}, milvus::DataType::VECTOR_FLOAT, 2),
                 std::exception);
}

TEST(NormalizeVectorArrays, MixedChunkTypesNormalizeIndependently) {
    auto fsb_type = arrow::fixed_size_binary(2 * sizeof(float));
    arrow::FixedSizeBinaryBuilder fsb_builder(fsb_type);
    float fsb_values[2] = {1.0f, 2.0f};
    ASSERT_TRUE(
        fsb_builder.Append(reinterpret_cast<const uint8_t*>(fsb_values)).ok());
    std::shared_ptr<arrow::Array> fsb_input;
    ASSERT_TRUE(fsb_builder.Finish(&fsb_input).ok());

    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({3.0f, 4.0f}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto list_input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, false, milvus::DataType::NONE);
    auto out = milvus::storage::NormalizeArrowForChunkWriter(
        {fsb_input, list_input}, field_meta);

    ASSERT_EQ(out.size(), 2);
    EXPECT_EQ(out[0]->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    EXPECT_EQ(out[1]->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    EXPECT_EQ(std::static_pointer_cast<arrow::FixedSizeBinaryArray>(out[0])
                  ->byte_width(),
              2 * sizeof(float));
    EXPECT_EQ(std::static_pointer_cast<arrow::FixedSizeBinaryArray>(out[1])
                  ->byte_width(),
              2 * sizeof(float));
}

TEST(NormalizeExternalArrow, NullableFloatVectorRejectsBinaryWidthMismatch) {
    arrow::BinaryBuilder builder;
    float values[3] = {1.0f, 2.0f, 3.0f};
    ASSERT_TRUE(
        builder.Append(reinterpret_cast<const uint8_t*>(values), sizeof(values))
            .ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, true, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, FloatVectorRejectsFixedSizeBinaryWidthMismatch) {
    auto fsb_type = arrow::fixed_size_binary(3 * sizeof(float));
    arrow::FixedSizeBinaryBuilder builder(fsb_type);
    float values[3] = {1.0f, 2.0f, 3.0f};
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(values)).ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow,
     NullableFloatVectorRejectsFixedSizeBinaryWidthMismatch) {
    auto fsb_type = arrow::fixed_size_binary(3 * sizeof(float));
    arrow::FixedSizeBinaryBuilder builder(fsb_type);
    float values[3] = {1.0f, 2.0f, 3.0f};
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(values)).ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, true, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, FloatVectorRejectsFixedSizeListInt64) {
    arrow::Int64Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    auto input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::int64(), 2), 1, values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, false, milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, VectorArrayRejectsFixedSizeBinaryWidthMismatch) {
    auto fsb_type = arrow::fixed_size_binary(3 * sizeof(float));
    arrow::FixedSizeBinaryBuilder values_builder(fsb_type);
    float values[3] = {1.0f, 2.0f, 3.0f};
    ASSERT_TRUE(
        values_builder.Append(reinterpret_cast<const uint8_t*>(values)).ok());
    std::shared_ptr<arrow::Array> values_array;
    ASSERT_TRUE(values_builder.Finish(&values_array).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values_array);
    auto field_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_ARRAY,
                                     2,
                                     false,
                                     milvus::DataType::VECTOR_FLOAT);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, VectorArrayRejectsNonListInput) {
    auto input = MakeInt64Array({1, 2}, {true, true});
    auto field_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_ARRAY,
                                     2,
                                     false,
                                     milvus::DataType::VECTOR_FLOAT);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, VectorArrayRejectsOuterNullRow) {
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1.0f, 2.0f}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder inner_offsets_builder;
    ASSERT_TRUE(inner_offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> inner_offsets;
    ASSERT_TRUE(inner_offsets_builder.Finish(&inner_offsets).ok());
    auto inner_list = *arrow::ListArray::FromArrays(*inner_offsets, *values);

    arrow::Int32Builder outer_offsets_builder;
    ASSERT_TRUE(outer_offsets_builder.AppendValues({0, 1, 1}).ok());
    std::shared_ptr<arrow::Array> outer_offsets;
    ASSERT_TRUE(outer_offsets_builder.Finish(&outer_offsets).ok());

    arrow::TypedBufferBuilder<bool> null_bitmap_builder;
    ASSERT_TRUE(null_bitmap_builder.Reserve(2).ok());
    null_bitmap_builder.UnsafeAppend(true);
    null_bitmap_builder.UnsafeAppend(false);
    std::shared_ptr<arrow::Buffer> null_bitmap;
    ASSERT_TRUE(null_bitmap_builder.Finish(&null_bitmap).ok());

    auto outer_offsets_values =
        std::static_pointer_cast<arrow::Int32Array>(outer_offsets)->values();
    auto input =
        std::make_shared<arrow::ListArray>(arrow::list(inner_list->type()),
                                           2,
                                           outer_offsets_values,
                                           inner_list,
                                           null_bitmap,
                                           1);

    auto field_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_ARRAY,
                                     2,
                                     false,
                                     milvus::DataType::VECTOR_FLOAT);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, SparseVectorRejectsString) {
    arrow::StringBuilder builder;
    ASSERT_TRUE(builder.AppendValues({"not_sparse"}).ok());
    std::shared_ptr<arrow::Array> input;
    ASSERT_TRUE(builder.Finish(&input).ok());

    auto field_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_SPARSE_U32_F32,
                                     0,
                                     false,
                                     milvus::DataType::NONE);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, ArrayInt64RejectsStringList) {
    arrow::StringBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({"1", "2"}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::ARRAY, 0, false, milvus::DataType::INT64);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, ArrayInt64RejectsNullElement) {
    arrow::Int64Builder values_builder;
    ASSERT_TRUE(values_builder.Append(1).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::ARRAY, 0, false, milvus::DataType::INT64);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, ArrayVarcharRejectsInt64List) {
    arrow::Int64Builder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::ARRAY, 0, false, milvus::DataType::VARCHAR);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(input, field_meta),
                 std::exception);
}

TEST(NormalizeExternalArrow, ArrayVarcharAcceptsStringList) {
    arrow::StringBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({"a", "b"}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(values_builder.Finish(&values).ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    auto input = *arrow::ListArray::FromArrays(*offsets, *values);
    auto field_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::ARRAY, 0, false, milvus::DataType::VARCHAR);
    auto out = milvus::storage::NormalizeExternalArrow(input, field_meta);
    ASSERT_EQ(out->type_id(), arrow::Type::BINARY);
    ASSERT_EQ(out->length(), 1);
    EXPECT_FALSE(out->IsNull(0));
}

// ===== Sliced-input nullability =====

TEST(CanonicalizeArrowVariants, SlicedLargeListNullsPreserved) {
    // values: [a, b, c, d, e, f]
    auto values = MakeLargeStringArray({"a", "b", "c", "d", "e", "f"},
                                       {true, true, true, true, true, true});
    // 4 rows: [a,b], NULL, [c,d], [e,f]
    arrow::Int64Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 2, 2, 4, 6}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());
    // null bitmap for the LargeListArray: row 1 is null
    arrow::TypedBufferBuilder<bool> nb;
    ASSERT_TRUE(nb.Reserve(4).ok());
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(false);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    std::shared_ptr<arrow::Buffer> null_buf;
    ASSERT_TRUE(nb.Finish(&null_buf).ok());
    auto large_list = std::make_shared<arrow::LargeListArray>(
        arrow::large_list(values->type()),
        4,
        std::static_pointer_cast<arrow::Int64Array>(offsets)->values(),
        values,
        null_buf,
        1,
        0);

    // Slice from offset 1, length 3: should yield [NULL, [c,d], [e,f]]
    auto sliced = large_list->Slice(1, 3);
    ASSERT_TRUE(sliced->IsNull(0));
    ASSERT_FALSE(sliced->IsNull(1));

    auto out = CanonicalizeArrowVariants(sliced);
    ASSERT_EQ(out->type_id(), arrow::Type::LIST);
    ASSERT_EQ(out->length(), 3);
    EXPECT_EQ(out->null_count(), 1);
    EXPECT_TRUE(out->IsNull(0));
    EXPECT_FALSE(out->IsNull(1));
    EXPECT_FALSE(out->IsNull(2));
    auto la = std::static_pointer_cast<arrow::ListArray>(out);
    EXPECT_EQ(la->value_length(0), 0);  // null row → empty range
    EXPECT_EQ(la->value_length(1), 2);
    EXPECT_EQ(la->value_length(2), 2);
}

TEST(CanonicalizeArrowVariants, SlicedFixedSizeListNullsPreserved) {
    auto values =
        MakeStringViewArray({"a", "b", "c", "d", "e", "f", "g", "h"},
                            {true, true, true, true, true, true, true, true});
    arrow::TypedBufferBuilder<bool> nb;
    ASSERT_TRUE(nb.Reserve(4).ok());
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(false);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    std::shared_ptr<arrow::Buffer> null_buf;
    ASSERT_TRUE(nb.Finish(&null_buf).ok());

    auto meta = arrow::KeyValueMetadata::Make({"custom_key"}, {"custom_val"});
    auto value_field = arrow::field("elem", values->type(), false, meta);
    auto fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(value_field, 2), 4, values, null_buf, 1, 0);

    auto sliced = fsl->Slice(1, 2);
    ASSERT_TRUE(sliced->IsNull(0));
    ASSERT_FALSE(sliced->IsNull(1));

    auto out = CanonicalizeArrowVariants(sliced);
    ASSERT_TRUE(out->ValidateFull().ok());
    ASSERT_EQ(out->type_id(), arrow::Type::FIXED_SIZE_LIST);
    EXPECT_EQ(out->offset(), 0);
    EXPECT_EQ(out->length(), 2);
    EXPECT_EQ(out->null_count(), 1);
    EXPECT_TRUE(out->IsNull(0));
    EXPECT_FALSE(out->IsNull(1));

    auto fsla = std::static_pointer_cast<arrow::FixedSizeListArray>(out);
    auto out_type =
        std::static_pointer_cast<arrow::FixedSizeListType>(fsla->type());
    EXPECT_EQ(out_type->list_size(), 2);
    EXPECT_EQ(out_type->value_field()->name(), "elem");
    EXPECT_FALSE(out_type->value_field()->nullable());
    ASSERT_NE(out_type->value_field()->metadata(), nullptr);
    EXPECT_TRUE(out_type->value_field()->metadata()->Equals(*meta));

    ASSERT_EQ(fsla->values()->type_id(), arrow::Type::STRING);
    EXPECT_EQ(fsla->values()->length(), 4);
    auto strings = std::static_pointer_cast<arrow::StringArray>(fsla->values());
    EXPECT_EQ(strings->GetString(fsla->value_offset(1) + 0), "e");
    EXPECT_EQ(strings->GetString(fsla->value_offset(1) + 1), "f");
}

TEST(CanonicalizeArrowVariants,
     SlicedFixedSizeListWithLargeListInnerAndNestedFsl) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(
        fb.AppendValues({99.0f, 1.0f, 2.0f, 3.0f, 4.0f, 5.0f, 6.0f}).ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());

    arrow::Int64Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 1, 1, 3, 5, 6, 7}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());

    auto large_list =
        arrow::LargeListArray::FromArrays(*offsets, *floats).ValueOrDie();

    arrow::TypedBufferBuilder<bool> fsl_nb;
    ASSERT_TRUE(fsl_nb.Reserve(3).ok());
    fsl_nb.UnsafeAppend(true);
    fsl_nb.UnsafeAppend(true);
    fsl_nb.UnsafeAppend(false);
    std::shared_ptr<arrow::Buffer> fsl_null_buf;
    ASSERT_TRUE(fsl_nb.Finish(&fsl_null_buf).ok());

    auto field_meta = arrow::KeyValueMetadata::Make({"role"}, {"vec_pair"});
    auto fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(
            arrow::field("pair", large_list->type(), true, field_meta), 2),
        3,
        large_list,
        fsl_null_buf,
        1,
        0);

    auto out = CanonicalizeArrowVariants(fsl->Slice(1, 2));
    ASSERT_TRUE(out->ValidateFull().ok());
    ASSERT_EQ(out->type_id(), arrow::Type::FIXED_SIZE_LIST);
    EXPECT_EQ(out->offset(), 0);
    EXPECT_EQ(out->length(), 2);
    EXPECT_EQ(out->null_count(), 1);
    EXPECT_FALSE(out->IsNull(0));
    EXPECT_TRUE(out->IsNull(1));

    auto fsla = std::static_pointer_cast<arrow::FixedSizeListArray>(out);
    auto out_type =
        std::static_pointer_cast<arrow::FixedSizeListType>(fsla->type());
    EXPECT_EQ(out_type->value_field()->name(), "pair");
    ASSERT_NE(out_type->value_field()->metadata(), nullptr);
    EXPECT_TRUE(out_type->value_field()->metadata()->Equals(*field_meta));

    ASSERT_EQ(fsla->values()->type_id(), arrow::Type::LIST);
    auto inner_list =
        std::static_pointer_cast<arrow::ListArray>(fsla->values());
    ASSERT_EQ(inner_list->length(), 4);
    auto inner_floats =
        std::static_pointer_cast<arrow::FloatArray>(inner_list->values());
    ASSERT_EQ(inner_list->value_length(0), 2);
    EXPECT_FLOAT_EQ(inner_floats->Value(inner_list->value_offset(0) + 0), 1.0f);
    EXPECT_FLOAT_EQ(inner_floats->Value(inner_list->value_offset(0) + 1), 2.0f);
    ASSERT_EQ(inner_list->value_length(1), 2);
    EXPECT_FLOAT_EQ(inner_floats->Value(inner_list->value_offset(1) + 0), 3.0f);
    EXPECT_FLOAT_EQ(inner_floats->Value(inner_list->value_offset(1) + 1), 4.0f);

    auto nested_vals =
        MakeStringViewArray({"s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"},
                            {true, true, true, true, true, true, true, true});
    auto inner_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(nested_vals->type(), 2), 4, nested_vals);
    auto outer_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(inner_fsl->type(), 2), 2, inner_fsl);
    auto nested_out = CanonicalizeArrowVariants(outer_fsl->Slice(1, 1));
    ASSERT_TRUE(nested_out->ValidateFull().ok());
    auto nested_outer =
        std::static_pointer_cast<arrow::FixedSizeListArray>(nested_out);
    ASSERT_EQ(nested_outer->length(), 1);
    auto nested_inner = std::static_pointer_cast<arrow::FixedSizeListArray>(
        nested_outer->values());
    ASSERT_EQ(nested_inner->length(), 2);
    auto nested_str =
        std::static_pointer_cast<arrow::StringArray>(nested_inner->values());
    const int64_t row0 = nested_outer->value_offset(0);
    EXPECT_EQ(nested_str->GetString(nested_inner->value_offset(row0 + 0) + 0),
              "s4");
    EXPECT_EQ(nested_str->GetString(nested_inner->value_offset(row0 + 0) + 1),
              "s5");
    EXPECT_EQ(nested_str->GetString(nested_inner->value_offset(row0 + 1) + 0),
              "s6");
    EXPECT_EQ(nested_str->GetString(nested_inner->value_offset(row0 + 1) + 1),
              "s7");
}

TEST(CanonicalizeArrowVariants,
     ZeroLengthFixedSizeListWithNonZeroOffsetCanonicalizesInnerType) {
    auto empty_sv = MakeStringViewArray({}, {});
    auto value_field = arrow::field("elem", empty_sv->type(), false);
    auto fsl_data =
        arrow::ArrayData::Make(arrow::fixed_size_list(value_field, 2),
                               0,
                               {nullptr},
                               {empty_sv->data()},
                               0,
                               3);
    auto empty_fsl = std::make_shared<arrow::FixedSizeListArray>(fsl_data);
    ASSERT_TRUE(empty_fsl->ValidateFull().ok());

    auto out = CanonicalizeArrowVariants(empty_fsl);
    ASSERT_TRUE(out->ValidateFull().ok());
    ASSERT_EQ(out->type_id(), arrow::Type::FIXED_SIZE_LIST);
    EXPECT_EQ(out->length(), 0);
    auto fsla = std::static_pointer_cast<arrow::FixedSizeListArray>(out);
    auto out_type =
        std::static_pointer_cast<arrow::FixedSizeListType>(fsla->type());
    EXPECT_EQ(out_type->value_field()->name(), "elem");
    EXPECT_FALSE(out_type->value_field()->nullable());
    EXPECT_EQ(fsla->values()->type_id(), arrow::Type::STRING);
    EXPECT_EQ(fsla->values()->length(), 0);
}

TEST(CanonicalizeArrowVariants, SlicedFixedSizeListRejectsCorruptListChild) {
    auto leaf = MakeInt32Array({1, 2, 3, 4}, {true, true, true, true});
    arrow::Int32Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 1, 2, 3, 4}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());
    auto offsets_buf =
        std::static_pointer_cast<arrow::Int32Array>(offsets)->values();

    auto missing_bitmap_list = std::make_shared<arrow::ListArray>(
        arrow::ArrayData::Make(arrow::list(arrow::int32()),
                               4,
                               {nullptr, offsets_buf},
                               {leaf->data()},
                               1,
                               0));
    auto negative_offset_list = std::make_shared<arrow::ListArray>(
        arrow::ArrayData::Make(arrow::list(arrow::int32()),
                               4,
                               {nullptr, offsets_buf},
                               {leaf->data()},
                               0,
                               -2));

    for (const auto& corrupt_list :
         arrow::ArrayVector{missing_bitmap_list, negative_offset_list}) {
        auto fsl = std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(corrupt_list->type(), 2), 2, corrupt_list);
        try {
            static_cast<void>(CanonicalizeArrowVariants(fsl->Slice(1, 1)));
            FAIL() << "expected corrupt child list to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
        }
    }
}

TEST(CanonicalizeArrowVariants, SlicedCanonicalFixedSizeListPassthrough) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(fb.AppendValues({1.0f, 2.0f, 3.0f, 4.0f, 5.0f, 6.0f}).ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());
    auto fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 3, floats);
    auto sliced = fsl->Slice(1, 2);
    auto out = CanonicalizeArrowVariants(sliced);
    EXPECT_EQ(out.get(), sliced.get());
}

namespace {

void
ExpectBinaryFloat2(const std::shared_ptr<arrow::BinaryArray>& arr,
                   int64_t row,
                   float e0,
                   float e1) {
    ASSERT_EQ(arr->value_length(row), 2 * sizeof(float));
    auto view = arr->GetView(row);
    float actual[2];
    std::memcpy(actual, view.data(), view.size());
    EXPECT_FLOAT_EQ(actual[0], e0);
    EXPECT_FLOAT_EQ(actual[1], e1);
}

void
ExpectFsbFloat2(const std::shared_ptr<arrow::FixedSizeBinaryArray>& arr,
                int64_t row,
                float e0,
                float e1) {
    float actual[2];
    ASSERT_EQ(arr->byte_width(), static_cast<int32_t>(sizeof(actual)));
    std::memcpy(actual, arr->Value(row), sizeof(actual));
    EXPECT_FLOAT_EQ(actual[0], e0);
    EXPECT_FLOAT_EQ(actual[1], e1);
}

void
ExpectSlicedChildVectorNormalization(
    const std::shared_ptr<arrow::Array>& input) {
    auto out = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(out->type_id(), arrow::Type::BINARY);
    auto bin = std::static_pointer_cast<arrow::BinaryArray>(out);
    ASSERT_EQ(bin->length(), 5);
    EXPECT_TRUE(bin->IsValid(0));
    EXPECT_TRUE(bin->IsNull(1));
    EXPECT_TRUE(bin->IsNull(2));
    EXPECT_TRUE(bin->IsValid(3));
    EXPECT_TRUE(bin->IsValid(4));
    ExpectBinaryFloat2(bin, 0, 1.0f, 2.0f);
    ExpectBinaryFloat2(bin, 3, 5.0f, 6.0f);
    ExpectBinaryFloat2(bin, 4, 7.0f, 8.0f);

    auto sliced_outer = input->Slice(1, 4);
    ASSERT_EQ(sliced_outer->offset(), 1);
    auto out_sliced = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {sliced_outer}, milvus::DataType::VECTOR_FLOAT, 2, true);
    ASSERT_EQ(out_sliced->type_id(), arrow::Type::BINARY);
    auto bin_sliced = std::static_pointer_cast<arrow::BinaryArray>(out_sliced);
    ASSERT_EQ(bin_sliced->length(), 4);
    EXPECT_TRUE(bin_sliced->IsNull(0));
    EXPECT_TRUE(bin_sliced->IsNull(1));
    EXPECT_TRUE(bin_sliced->IsValid(2));
    EXPECT_TRUE(bin_sliced->IsValid(3));
    ExpectBinaryFloat2(bin_sliced, 2, 5.0f, 6.0f);
    ExpectBinaryFloat2(bin_sliced, 3, 7.0f, 8.0f);

    auto fsb_out = NormalizeVectorArraysToFixedSizeBinaryForTest(
        {input->Slice(3, 2)}, milvus::DataType::VECTOR_FLOAT, 2, false);
    ASSERT_EQ(fsb_out->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    auto fsb = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(fsb_out);
    ASSERT_EQ(fsb->length(), 2);
    ExpectFsbFloat2(fsb, 0, 5.0f, 6.0f);
    ExpectFsbFloat2(fsb, 1, 7.0f, 8.0f);
}

}  // namespace

TEST(NormalizeVectorArraysToFixedSizeBinary,
     ListWithSlicedChildValuesCopiesAtChildOffset) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(values_builder.AppendValues({99.0f, 98.0f, 1.0f, 2.0f}).ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendValues({5.0f, 6.0f, 7.0f, 8.0f}).ok());
    std::shared_ptr<arrow::Array> raw_values;
    ASSERT_TRUE(values_builder.Finish(&raw_values).ok());

    auto sliced_values = raw_values->Slice(2, 8);
    ASSERT_EQ(sliced_values->offset(), 2);

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 2, 4, 6, 8}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    arrow::TypedBufferBuilder<bool> nb;
    ASSERT_TRUE(nb.Reserve(5).ok());
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(false);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    std::shared_ptr<arrow::Buffer> null_buf;
    ASSERT_TRUE(nb.Finish(&null_buf).ok());

    auto list_input = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::float32()),
        5,
        std::static_pointer_cast<arrow::Int32Array>(offsets)->values(),
        sliced_values,
        null_buf,
        1,
        0);
    ExpectSlicedChildVectorNormalization(list_input);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     FixedSizeListWithSlicedChildValuesCopiesAtChildOffset) {
    ScopedExternalVectorPartialNullPolicy policy(false);
    arrow::FloatBuilder values_builder;
    ASSERT_TRUE(
        values_builder.AppendValues({99.0f, 98.0f, 1.0f, 2.0f, 91.0f, 92.0f})
            .ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendNull().ok());
    ASSERT_TRUE(values_builder.AppendValues({5.0f, 6.0f, 7.0f, 8.0f}).ok());
    std::shared_ptr<arrow::Array> raw_values;
    ASSERT_TRUE(values_builder.Finish(&raw_values).ok());

    auto sliced_values = raw_values->Slice(2, 10);
    ASSERT_EQ(sliced_values->offset(), 2);

    arrow::TypedBufferBuilder<bool> nb;
    ASSERT_TRUE(nb.Reserve(5).ok());
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(false);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    nb.UnsafeAppend(true);
    std::shared_ptr<arrow::Buffer> null_buf;
    ASSERT_TRUE(nb.Finish(&null_buf).ok());

    auto fsl_input = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2),
        5,
        sliced_values,
        null_buf,
        1,
        0);
    ExpectSlicedChildVectorNormalization(fsl_input);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     EmptyListAndFixedSizeListHandleNullAndOffsetEmptyChild) {
    auto null_buf_floats = arrow::MakeArray(
        arrow::ArrayData::Make(arrow::float32(), 0, {nullptr, nullptr}, 0));
    auto zero_buf = arrow::AllocateBuffer(0).ValueOrDie();
    auto offset_empty_floats = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 0, {nullptr, std::move(zero_buf)}, 0, 4));
    ASSERT_TRUE(offset_empty_floats->ValidateFull().ok());

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.Append(0).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    for (const auto& child :
         arrow::ArrayVector{null_buf_floats, offset_empty_floats}) {
        auto empty_list =
            arrow::ListArray::FromArrays(*offsets, *child).ValueOrDie();
        auto empty_fsl = std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(arrow::float32(), 2), 0, child);
        for (const auto& input : arrow::ArrayVector{empty_list, empty_fsl}) {
            auto fsb_out = NormalizeVectorArraysToFixedSizeBinaryForTest(
                {input}, milvus::DataType::VECTOR_FLOAT, 2, false);
            ASSERT_EQ(fsb_out->type_id(), arrow::Type::FIXED_SIZE_BINARY);
            EXPECT_EQ(fsb_out->length(), 0);

            auto bin_out = NormalizeVectorArraysToFixedSizeBinaryForTest(
                {input}, milvus::DataType::VECTOR_FLOAT, 2, true);
            ASSERT_EQ(bin_out->type_id(), arrow::Type::BINARY);
            EXPECT_EQ(bin_out->length(), 0);
        }
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     TruncatedChildBufferRejectsWithDataFormatBroken) {
    auto short_buf0 = arrow::AllocateBuffer(sizeof(float)).ValueOrDie();
    auto short_floats0 = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 2, {nullptr, std::move(short_buf0)}, 0, 0));
    auto short_buf1 = arrow::AllocateBuffer(2 * sizeof(float)).ValueOrDie();
    auto short_floats1 = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 2, {nullptr, std::move(short_buf1)}, 0, 1));
    auto missing_buf_floats = arrow::MakeArray(
        arrow::ArrayData::Make(arrow::float32(), 2, {nullptr, nullptr}, 0, 0));

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());

    for (const auto& child :
         arrow::ArrayVector{short_floats0, short_floats1, missing_buf_floats}) {
        auto list_input =
            arrow::ListArray::FromArrays(*offsets, *child).ValueOrDie();
        auto fsl_input = std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(arrow::float32(), 2), 1, child);
        for (const auto& input : arrow::ArrayVector{list_input, fsl_input}) {
            try {
                static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
                    {input}, milvus::DataType::VECTOR_FLOAT, 2, false));
                FAIL() << "expected invalid child data buffer to be rejected";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
            }
        }
    }

    arrow::TypedBufferBuilder<bool> all_null_nb;
    ASSERT_TRUE(all_null_nb.Reserve(1).ok());
    all_null_nb.UnsafeAppend(false);
    std::shared_ptr<arrow::Buffer> all_null_buf;
    ASSERT_TRUE(all_null_nb.Finish(&all_null_buf).ok());
    auto all_null_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2),
        1,
        missing_buf_floats,
        all_null_buf,
        1,
        0);
    try {
        static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
            {all_null_fsl}, milvus::DataType::VECTOR_FLOAT, 2, true));
        FAIL() << "expected missing child buffer on all-null parent to fail";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(NormalizeExternalArrow,
     OutOfBoundsNumericFixedSizeListSliceRejectsWithDataFormatBroken) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(fb.Append(1.0f).ok());
    ASSERT_TRUE(fb.AppendNull().ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());

    auto out_of_bounds_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 1, floats, nullptr, 0, 1);
    for (bool nullable : {false, true}) {
        auto field_meta =
            MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_FLOAT,
                                         2,
                                         nullable,
                                         milvus::DataType::NONE);
        try {
            static_cast<void>(milvus::storage::NormalizeExternalArrow(
                out_of_bounds_fsl, field_meta));
            FAIL() << "expected out-of-bounds numeric FSL slice to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
        }
    }
}

TEST(NormalizeExternalArrow, ChainedCanonicalizeAndNormalizeWithSlicedOffsets) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(
        fb.AppendValues({90.0f, 91.0f, 92.0f, 93.0f, 1.0f, 2.0f, 3.0f, 4.0f})
            .ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());
    arrow::Int64Builder ll_ob;
    ASSERT_TRUE(ll_ob.AppendValues({0, 2, 4, 6, 8}).ok());
    std::shared_ptr<arrow::Array> ll_offsets;
    ASSERT_TRUE(ll_ob.Finish(&ll_offsets).ok());
    auto large_list =
        arrow::LargeListArray::FromArrays(*ll_offsets, *floats).ValueOrDie();
    auto fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(large_list->type(), 2), 2, large_list);

    auto canonical_fsl = std::static_pointer_cast<arrow::FixedSizeListArray>(
        CanonicalizeArrowVariants(fsl->Slice(1, 1)));
    ASSERT_TRUE(canonical_fsl->ValidateFull().ok());
    ASSERT_EQ(canonical_fsl->length(), 1);
    auto vec_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, false, milvus::DataType::NONE);
    auto normalized_vecs = milvus::storage::NormalizeExternalArrow(
        canonical_fsl->values(), vec_meta);
    ASSERT_EQ(normalized_vecs->type_id(), arrow::Type::FIXED_SIZE_BINARY);
    auto fsb =
        std::static_pointer_cast<arrow::FixedSizeBinaryArray>(normalized_vecs);
    ASSERT_EQ(fsb->length(), 2);
    ExpectFsbFloat2(fsb, 0, 1.0f, 2.0f);
    ExpectFsbFloat2(fsb, 1, 3.0f, 4.0f);

    auto sliced_floats = floats->Slice(4, 4);
    ASSERT_EQ(sliced_floats->offset(), 4);
    auto inner_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 2, sliced_floats);
    arrow::Int32Builder outer_l_ob;
    ASSERT_TRUE(outer_l_ob.AppendValues({0, 1, 2}).ok());
    std::shared_ptr<arrow::Array> outer_l_offsets;
    ASSERT_TRUE(outer_l_ob.Finish(&outer_l_offsets).ok());
    auto outer_list =
        arrow::ListArray::FromArrays(*outer_l_offsets, *inner_fsl).ValueOrDie();
    arrow::Int64Builder outer_ll_ob;
    ASSERT_TRUE(outer_ll_ob.AppendValues({0, 1, 2}).ok());
    std::shared_ptr<arrow::Array> outer_ll_offsets;
    ASSERT_TRUE(outer_ll_ob.Finish(&outer_ll_offsets).ok());
    auto outer_large_list =
        arrow::LargeListArray::FromArrays(*outer_ll_offsets, *inner_fsl)
            .ValueOrDie();

    auto vec_array_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_ARRAY,
                                     2,
                                     false,
                                     milvus::DataType::VECTOR_FLOAT);
    for (const auto& source : arrow::ArrayVector{
             outer_list->Slice(1, 1), outer_large_list->Slice(1, 1)}) {
        auto out_va =
            milvus::storage::NormalizeExternalArrow(source, vec_array_meta);
        ASSERT_TRUE(out_va->ValidateFull().ok());
        auto va_list = std::dynamic_pointer_cast<arrow::ListArray>(out_va);
        ASSERT_NE(va_list, nullptr);
        ASSERT_EQ(va_list->length(), 1);
        ASSERT_EQ(va_list->value_length(0), 1);
        auto va_fsb = std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(
            va_list->values());
        ASSERT_NE(va_fsb, nullptr);
        ExpectFsbFloat2(va_fsb, va_list->value_offset(0), 3.0f, 4.0f);
    }

    auto struct_parent =
        arrow::StructArray::Make({inner_fsl}, std::vector<std::string>{"vec"})
            .ValueOrDie();
    milvus::FieldMeta struct_vec_field(milvus::FieldName("items[vec]"),
                                       milvus::FieldId(102),
                                       milvus::DataType::VECTOR_ARRAY,
                                       milvus::DataType::VECTOR_FLOAT,
                                       2,
                                       std::nullopt,
                                       true,
                                       true,
                                       "items[vec]");
    auto out_struct = milvus::storage::NormalizeExternalArrow(
        struct_parent->Slice(1, 1), struct_vec_field, false, "items");
    ASSERT_TRUE(out_struct->ValidateFull().ok());
    auto struct_list = std::dynamic_pointer_cast<arrow::ListArray>(out_struct);
    ASSERT_NE(struct_list, nullptr);
    ASSERT_EQ(struct_list->length(), 1);
    auto struct_bins =
        std::dynamic_pointer_cast<arrow::BinaryArray>(struct_list->values());
    ASSERT_NE(struct_bins, nullptr);
    ASSERT_EQ(struct_bins->length(), 1);
    ExpectBinaryFloat2(struct_bins, 0, 3.0f, 4.0f);
}

TEST(CanonicalizeArrowVariants,
     ZeroLengthListWithEmptyOffsetsBufferCanonicalizesCleanly) {
    arrow::Int32Builder vb;
    ASSERT_TRUE(vb.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(vb.Finish(&values).ok());

    std::shared_ptr<arrow::Buffer> empty_buf =
        arrow::AllocateBuffer(0).ValueOrDie();
    auto empty_list_zero_buf =
        arrow::MakeArray(arrow::ArrayData::Make(arrow::list(arrow::int32()),
                                                0,
                                                {nullptr, empty_buf},
                                                {values->data()},
                                                0,
                                                0));
    auto empty_list_null_buf =
        arrow::MakeArray(arrow::ArrayData::Make(arrow::list(arrow::int32()),
                                                0,
                                                {nullptr, nullptr},
                                                {values->data()},
                                                0,
                                                0));
    auto empty_large_list_zero_buf = arrow::MakeArray(
        arrow::ArrayData::Make(arrow::large_list(arrow::int32()),
                               0,
                               {nullptr, empty_buf},
                               {values->data()},
                               0,
                               0));

    for (const auto& input : arrow::ArrayVector{empty_list_zero_buf,
                                                empty_list_null_buf,
                                                empty_large_list_zero_buf}) {
        auto out = CanonicalizeArrowVariants(input);
        ASSERT_TRUE(out->ValidateFull().ok());
        ASSERT_EQ(out->type_id(), arrow::Type::LIST);
        EXPECT_EQ(out->length(), 0);
        auto out_list = std::static_pointer_cast<arrow::ListArray>(out);
        EXPECT_EQ(out_list->value_offset(0), 0);
    }
}

TEST(CanonicalizeArrowVariants,
     SlicedFixedSizeListIsolatesOffSliceCorruptInnerRows) {
    arrow::Int32Builder vb;
    ASSERT_TRUE(vb.AppendValues({10, 20, 30, 40}).ok());
    std::shared_ptr<arrow::Array> inner_vals;
    ASSERT_TRUE(vb.Finish(&inner_vals).ok());

    // Inner list has 4 rows: rows 0..1 (off-slice) have corrupt offsets [99, 100],
    // while rows 2..3 (visible when outer FSL is sliced at [1, 2)) are valid.
    auto bad_offsets_buf =
        arrow::AllocateBuffer(5 * sizeof(int32_t)).ValueOrDie();
    auto* raw_offsets =
        reinterpret_cast<int32_t*>(bad_offsets_buf->mutable_data());
    raw_offsets[0] = 99;
    raw_offsets[1] = 100;
    raw_offsets[2] = 0;
    raw_offsets[3] = 2;
    raw_offsets[4] = 4;
    auto inner_list = std::make_shared<arrow::ListArray>(
        arrow::ArrayData::Make(arrow::list(arrow::int32()),
                               4,
                               {nullptr, std::move(bad_offsets_buf)},
                               {inner_vals->data()},
                               0,
                               0));
    auto outer_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(inner_list->type(), 2), 2, inner_list);

    auto out = CanonicalizeArrowVariants(outer_fsl->Slice(1, 1));
    ASSERT_TRUE(out->ValidateFull().ok());
    ASSERT_EQ(out->type_id(), arrow::Type::FIXED_SIZE_LIST);
    auto out_fsl = std::static_pointer_cast<arrow::FixedSizeListArray>(out);
    ASSERT_EQ(out_fsl->offset(), 0);
    ASSERT_EQ(out_fsl->length(), 1);
    auto out_inner =
        std::static_pointer_cast<arrow::ListArray>(out_fsl->values());
    const auto base = out_fsl->value_offset(0);
    EXPECT_EQ(out_inner->value_length(base + 0), 2);
    EXPECT_EQ(out_inner->value_length(base + 1), 2);
    auto out_ints =
        std::static_pointer_cast<arrow::Int32Array>(out_inner->values());
    EXPECT_EQ(out_ints->Value(out_inner->value_offset(base + 0) + 0), 10);
    EXPECT_EQ(out_ints->Value(out_inner->value_offset(base + 1) + 1), 40);

    auto bad_large_offsets_buf =
        arrow::AllocateBuffer(5 * sizeof(int64_t)).ValueOrDie();
    auto* raw_large_offsets =
        reinterpret_cast<int64_t*>(bad_large_offsets_buf->mutable_data());
    raw_large_offsets[0] = 99;
    raw_large_offsets[1] = 100;
    raw_large_offsets[2] = 0;
    raw_large_offsets[3] = 2;
    raw_large_offsets[4] = 4;
    auto inner_large_list = std::make_shared<arrow::LargeListArray>(
        arrow::ArrayData::Make(arrow::large_list(arrow::int32()),
                               4,
                               {nullptr, std::move(bad_large_offsets_buf)},
                               {inner_vals->data()},
                               0,
                               0));
    auto outer_large_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(inner_large_list->type(), 2),
        2,
        inner_large_list);
    auto rebuilt = CanonicalizeArrowVariants(outer_large_fsl->Slice(1, 1));
    ASSERT_TRUE(rebuilt->ValidateFull().ok());
    ASSERT_EQ(rebuilt->type_id(), arrow::Type::FIXED_SIZE_LIST);
    auto rebuilt_fsl =
        std::static_pointer_cast<arrow::FixedSizeListArray>(rebuilt);
    ASSERT_EQ(rebuilt_fsl->length(), 1);
    auto rebuilt_inner =
        std::static_pointer_cast<arrow::ListArray>(rebuilt_fsl->values());
    ASSERT_EQ(rebuilt_inner->length(), 2);
    auto rebuilt_ints =
        std::static_pointer_cast<arrow::Int32Array>(rebuilt_inner->values());
    EXPECT_EQ(rebuilt_ints->Value(rebuilt_inner->value_offset(0) + 0), 10);
    EXPECT_EQ(rebuilt_ints->Value(rebuilt_inner->value_offset(1) + 1), 40);
}

TEST(CanonicalizeArrowVariants,
     CorruptFixedSizeListValidityBitmapRejectsWithDataFormatBroken) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(fb.AppendValues({1.0f, 2.0f, 3.0f, 4.0f}).ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());

    auto missing_bitmap_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::ArrayData::Make(arrow::fixed_size_list(arrow::float32(), 2),
                               2,
                               {nullptr},
                               {floats->data()},
                               1,
                               0));
    auto zero_bitmap = arrow::AllocateBuffer(0).ValueOrDie();
    auto short_bitmap_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::ArrayData::Make(arrow::fixed_size_list(arrow::float32(), 2),
                               2,
                               {std::move(zero_bitmap)},
                               {floats->data()},
                               1,
                               0));

    for (const auto& bad :
         arrow::ArrayVector{missing_bitmap_fsl, short_bitmap_fsl}) {
        try {
            static_cast<void>(CanonicalizeArrowVariants(bad));
            FAIL() << "expected corrupt FSL validity bitmap to be rejected";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
        }
    }
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     ZeroRowParentAcceptsHealthyNonEmptyChildAndRejectsCorruptChild) {
    arrow::FloatBuilder fb;
    ASSERT_TRUE(fb.AppendValues({1.0f, 2.0f, 3.0f, 4.0f}).ok());
    std::shared_ptr<arrow::Array> healthy_floats;
    ASSERT_TRUE(fb.Finish(&healthy_floats).ok());

    arrow::Int32Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 2, 4}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());

    auto healthy_list =
        arrow::ListArray::FromArrays(*offsets, *healthy_floats).ValueOrDie();
    auto healthy_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2), 2, healthy_floats);
    for (const auto& zero_row : arrow::ArrayVector{healthy_list->Slice(1, 0),
                                                   healthy_fsl->Slice(1, 0)}) {
        auto fsb = NormalizeVectorArraysToFixedSizeBinaryForTest(
            {zero_row}, milvus::DataType::VECTOR_FLOAT, 2, false);
        ASSERT_EQ(fsb->type_id(), arrow::Type::FIXED_SIZE_BINARY);
        EXPECT_EQ(fsb->length(), 0);
    }

    auto missing_buf_floats = arrow::MakeArray(
        arrow::ArrayData::Make(arrow::float32(), 2, {nullptr, nullptr}, 0, 0));
    auto short_buf = arrow::AllocateBuffer(sizeof(float)).ValueOrDie();
    auto short_buf_floats = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 2, {nullptr, std::move(short_buf)}, 0, 0));
    arrow::Int32Builder zero_ob;
    ASSERT_TRUE(zero_ob.Append(0).ok());
    std::shared_ptr<arrow::Array> zero_offsets;
    ASSERT_TRUE(zero_ob.Finish(&zero_offsets).ok());

    std::shared_ptr<arrow::Buffer> empty_offsets_buf =
        arrow::AllocateBuffer(0).ValueOrDie();
    for (const auto& corrupt_child :
         arrow::ArrayVector{missing_buf_floats, short_buf_floats}) {
        auto zero_list =
            arrow::ListArray::FromArrays(*zero_offsets, *corrupt_child)
                .ValueOrDie();
        auto zero_list_empty_offsets = arrow::MakeArray(
            arrow::ArrayData::Make(arrow::list(arrow::float32()),
                                   0,
                                   {nullptr, empty_offsets_buf},
                                   {corrupt_child->data()},
                                   0,
                                   0));
        auto zero_list_null_offsets = arrow::MakeArray(
            arrow::ArrayData::Make(arrow::list(arrow::float32()),
                                   0,
                                   {nullptr, nullptr},
                                   {corrupt_child->data()},
                                   0,
                                   0));
        auto zero_fsl = std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(arrow::float32(), 2), 0, corrupt_child);
        for (const auto& input : arrow::ArrayVector{zero_list,
                                                    zero_list_empty_offsets,
                                                    zero_list_null_offsets,
                                                    zero_fsl}) {
            try {
                static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
                    {input}, milvus::DataType::VECTOR_FLOAT, 2, false));
                FAIL() << "expected zero-row parent with corrupt non-empty "
                          "child to fail";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
            }
        }
    }
}

namespace milvus::storage {
arrow::ArrayVector
NormalizeVectorArraysToFixedSizeBinary(const arrow::ArrayVector& arrays,
                                       DataType data_type,
                                       int dim,
                                       const FieldMeta& field_meta);
}

TEST(NormalizeVectorArraysToFixedSizeBinary,
     CorruptChildValidityBitmapAndOobNullChildRejectWithDataFormatBroken) {
    std::shared_ptr<arrow::Buffer> valid_data =
        arrow::AllocateBuffer(4 * sizeof(float)).ValueOrDie();
    std::memset(valid_data->mutable_data(), 0, 4 * sizeof(float));

    auto missing_bitmap_child = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 2, {nullptr, valid_data}, 1, 0));
    auto zero_bitmap = arrow::AllocateBuffer(0).ValueOrDie();
    auto short_bitmap_child = arrow::MakeArray(arrow::ArrayData::Make(
        arrow::float32(), 2, {std::move(zero_bitmap), valid_data}, 1, 0));

    arrow::Int32Builder ob;
    ASSERT_TRUE(ob.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(ob.Finish(&offsets).ok());

    for (const auto& bad_child :
         arrow::ArrayVector{missing_bitmap_child, short_bitmap_child}) {
        auto list_input =
            arrow::ListArray::FromArrays(*offsets, *bad_child).ValueOrDie();
        auto fsl_input = std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(arrow::float32(), 2), 1, bad_child);
        for (const auto& input : arrow::ArrayVector{list_input, fsl_input}) {
            try {
                static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
                    {input}, milvus::DataType::VECTOR_FLOAT, 2, true));
                FAIL() << "expected corrupt child validity bitmap to fail";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
            }
        }
    }

    arrow::FloatBuilder fb;
    ASSERT_TRUE(fb.Append(1.0f).ok());
    ASSERT_TRUE(fb.AppendNull().ok());
    ASSERT_TRUE(fb.Append(3.0f).ok());
    ASSERT_TRUE(fb.Append(4.0f).ok());
    std::shared_ptr<arrow::Array> nullable_floats;
    ASSERT_TRUE(fb.Finish(&nullable_floats).ok());

    auto oob_offsets_buf =
        arrow::AllocateBuffer(2 * sizeof(int32_t)).ValueOrDie();
    auto* raw_oob = reinterpret_cast<int32_t*>(oob_offsets_buf->mutable_data());
    raw_oob[0] = 1000;
    raw_oob[1] = 1002;
    auto oob_list = std::make_shared<arrow::ListArray>(
        arrow::ArrayData::Make(arrow::list(arrow::float32()),
                               1,
                               {nullptr, std::move(oob_offsets_buf)},
                               {nullable_floats->data()},
                               0,
                               0));
    auto oob_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 2),
        1,
        nullable_floats,
        nullptr,
        0,
        100);
    auto direct_vec_meta = MakeExternalFieldMetaForTest(
        milvus::DataType::VECTOR_FLOAT, 2, true, milvus::DataType::NONE);
    for (const auto& oob : arrow::ArrayVector{oob_list, oob_fsl}) {
        try {
            static_cast<void>(NormalizeVectorArraysToFixedSizeBinaryForTest(
                {oob}, milvus::DataType::VECTOR_FLOAT, 2, true));
            FAIL() << "expected out-of-bounds offset with null-bearing child "
                      "to fail";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
        }
        try {
            static_cast<void>(
                milvus::storage::NormalizeVectorArraysToFixedSizeBinary(
                    {oob}, milvus::DataType::VECTOR_FLOAT, 2, direct_vec_meta));
            FAIL() << "expected direct NormalizeVectorArraysToFixedSizeBinary "
                      "to reject out-of-bounds offset before bitmap read";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
        }
    }
}

TEST(NormalizeExternalArrow,
     OutOfBoundsSlicedStructFixedSizeListRejectsWithDataFormatBroken) {
    arrow::Int64Builder sb;
    ASSERT_TRUE(sb.AppendValues({10, 20}).ok());
    std::shared_ptr<arrow::Array> scores;
    ASSERT_TRUE(sb.Finish(&scores).ok());
    auto struct_child =
        arrow::StructArray::Make({scores}, std::vector<std::string>{"score"})
            .ValueOrDie();
    // Arrow 17 ValidateFull checks length * list_size <= child->length (1 * 2 <= 2)
    // without accounting for parent offset=1, which places row 0 at [2, 4).
    auto oob_fsl = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(struct_child->type(), 2),
        1,
        struct_child,
        nullptr,
        0,
        1);
    milvus::FieldMeta field(milvus::FieldName("items[score]"),
                            milvus::FieldId(102),
                            milvus::DataType::ARRAY,
                            milvus::DataType::INT64,
                            true,
                            true,
                            std::nullopt,
                            "items[score]");
    try {
        static_cast<void>(milvus::storage::NormalizeExternalArrow(
            oob_fsl, field, false, "items"));
        FAIL() << "expected out-of-bounds sliced Struct FSL to be rejected";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::DataFormatBroken);
    }
}

TEST(NormalizeExternalArrow, SlicedVectorArrayIsolatesOffSliceWrongDimVectors) {
    arrow::FloatBuilder fb;
    // Inner vector 0 has wrong dim (3 floats); inner vectors 1..2 have valid dim 2.
    ASSERT_TRUE(
        fb.AppendValues({9.0f, 8.0f, 7.0f, 1.0f, 2.0f, 3.0f, 4.0f}).ok());
    std::shared_ptr<arrow::Array> floats;
    ASSERT_TRUE(fb.Finish(&floats).ok());

    arrow::Int32Builder inner_ob;
    ASSERT_TRUE(inner_ob.AppendValues({0, 3, 5, 7}).ok());
    std::shared_ptr<arrow::Array> inner_offsets;
    ASSERT_TRUE(inner_ob.Finish(&inner_offsets).ok());
    auto inner_list =
        arrow::ListArray::FromArrays(*inner_offsets, *floats).ValueOrDie();

    arrow::Int32Builder outer_ob;
    ASSERT_TRUE(outer_ob.AppendValues({0, 1, 2, 3}).ok());
    std::shared_ptr<arrow::Array> outer_offsets;
    ASSERT_TRUE(outer_ob.Finish(&outer_offsets).ok());
    auto outer_list =
        arrow::ListArray::FromArrays(*outer_offsets, *inner_list).ValueOrDie();

    auto vec_array_meta =
        MakeExternalFieldMetaForTest(milvus::DataType::VECTOR_ARRAY,
                                     2,
                                     false,
                                     milvus::DataType::VECTOR_FLOAT);
    auto out = milvus::storage::NormalizeExternalArrow(outer_list->Slice(1, 2),
                                                       vec_array_meta);
    ASSERT_TRUE(out->ValidateFull().ok());
    auto out_list = std::dynamic_pointer_cast<arrow::ListArray>(out);
    ASSERT_NE(out_list, nullptr);
    ASSERT_EQ(out_list->length(), 2);
    ASSERT_EQ(out_list->value_length(0), 1);
    ASSERT_EQ(out_list->value_length(1), 1);
    auto fsb = std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(
        out_list->values());
    ASSERT_NE(fsb, nullptr);
    ASSERT_EQ(fsb->length(), 2);
    ExpectFsbFloat2(fsb, out_list->value_offset(0), 1.0f, 2.0f);
    ExpectFsbFloat2(fsb, out_list->value_offset(1), 3.0f, 4.0f);

    // Off-slice null inner list with non-empty payload (valid in Arrow 17)
    // must not fail CanonicalizeArrowVariants before VECTOR_ARRAY cropping.
    arrow::TypedBufferBuilder<bool> inner_nb;
    ASSERT_TRUE(inner_nb.Reserve(3).ok());
    inner_nb.UnsafeAppend(false);
    inner_nb.UnsafeAppend(true);
    inner_nb.UnsafeAppend(true);
    std::shared_ptr<arrow::Buffer> inner_null_buf;
    ASSERT_TRUE(inner_nb.Finish(&inner_null_buf).ok());
    auto inner_list_with_null_payload = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::float32()),
        3,
        std::static_pointer_cast<arrow::Int32Array>(inner_offsets)->values(),
        floats,
        inner_null_buf,
        1,
        0);
    ASSERT_TRUE(inner_list_with_null_payload->ValidateFull().ok());
    auto outer_with_null_payload =
        arrow::ListArray::FromArrays(*outer_offsets,
                                     *inner_list_with_null_payload)
            .ValueOrDie();
    auto out2 = milvus::storage::NormalizeExternalArrow(
        outer_with_null_payload->Slice(1, 2), vec_array_meta);
    ASSERT_TRUE(out2->ValidateFull().ok());
    auto out2_list = std::dynamic_pointer_cast<arrow::ListArray>(out2);
    ASSERT_NE(out2_list, nullptr);
    ASSERT_EQ(out2_list->length(), 2);
    auto fsb2 = std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(
        out2_list->values());
    ASSERT_NE(fsb2, nullptr);
    ASSERT_EQ(fsb2->length(), 2);
    ExpectFsbFloat2(fsb2, out2_list->value_offset(0), 1.0f, 2.0f);
    ExpectFsbFloat2(fsb2, out2_list->value_offset(1), 3.0f, 4.0f);
}

TEST(CanonicalizeArrowVariants, AllNullStringView) {
    auto in = MakeStringViewArray({"x", "y", "z"}, {false, false, false});
    auto out = CanonicalizeArrowVariants(in);
    ASSERT_EQ(out->type_id(), arrow::Type::STRING);
    EXPECT_EQ(out->null_count(), 3);
    EXPECT_TRUE(out->IsNull(0));
    EXPECT_TRUE(out->IsNull(1));
    EXPECT_TRUE(out->IsNull(2));
}

TEST(NormalizeExternalArrow, OrdinaryStructSingletonProjection) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({10, 20}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto parent = arrow::StructArray::Make({values}, {"score"}).ValueOrDie();
    milvus::FieldMeta field(milvus::FieldName("items[score]"),
                            milvus::FieldId(102),
                            milvus::DataType::ARRAY,
                            milvus::DataType::INT64,
                            true,
                            true,
                            std::nullopt,
                            "items[score]");
    auto result = milvus::storage::NormalizeExternalArrow(parent, field);
    auto list = std::dynamic_pointer_cast<arrow::ListArray>(result);
    ASSERT_NE(list, nullptr);
    ASSERT_EQ(list->length(), 2);
    EXPECT_EQ(list->value_length(0), 1);
    EXPECT_EQ(list->value_length(1), 1);
    EXPECT_TRUE(list->values()->Equals(values));
}

TEST(NormalizeExternalArrow, OrdinaryStructListProjection) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({10, 20, 30}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto child = arrow::StructArray::Make({values}, {"score"}).ValueOrDie();
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 2, 3}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto parent = arrow::ListArray::FromArrays(*offsets, *child).ValueOrDie();
    milvus::FieldMeta field(milvus::FieldName("items[score]"),
                            milvus::FieldId(102),
                            milvus::DataType::ARRAY,
                            milvus::DataType::INT64,
                            true,
                            true,
                            std::nullopt,
                            "items[score]");
    auto result = milvus::storage::NormalizeExternalArrow(parent, field);
    auto list = std::dynamic_pointer_cast<arrow::ListArray>(result);
    ASSERT_NE(list, nullptr);
    EXPECT_TRUE(list->offsets()->Equals(offsets));
    EXPECT_TRUE(list->values()->Equals(values));
    auto sliced =
        milvus::storage::NormalizeExternalArrow(parent->Slice(1, 2), field);
    EXPECT_TRUE(sliced->Equals(result->Slice(1, 2)));
}

TEST(NormalizeExternalArrow, OrdinaryStructNullRowProjection) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({10, 99, 30}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto validity = arrow::Buffer::FromString(std::string(1, char(5)));
    auto parent = arrow::StructArray::Make(
                      {values}, std::vector<std::string>{"score"}, validity, 1)
                      .ValueOrDie();
    milvus::FieldMeta field(milvus::FieldName("items[score]"),
                            milvus::FieldId(102),
                            milvus::DataType::ARRAY,
                            milvus::DataType::INT64,
                            true,
                            true,
                            std::nullopt,
                            "items[score]");
    auto result = milvus::storage::NormalizeExternalArrow(parent, field);
    auto list = std::dynamic_pointer_cast<arrow::ListArray>(result);
    ASSERT_NE(list, nullptr);
    ASSERT_EQ(list->length(), 3);
    EXPECT_TRUE(list->IsNull(1));
    EXPECT_EQ(list->value_length(1), 0);
    auto projected =
        std::dynamic_pointer_cast<arrow::Int64Array>(list->values());
    ASSERT_NE(projected, nullptr);
    ASSERT_EQ(projected->length(), 2);
    EXPECT_EQ(projected->Value(0), 10);
    EXPECT_EQ(projected->Value(1), 30);
    auto sliced =
        milvus::storage::NormalizeExternalArrow(parent->Slice(1, 2), field);
    EXPECT_TRUE(sliced->Equals(result->Slice(1, 2)));
}

TEST(NormalizeExternalArrow, OrdinaryStructRejectsMalformedSource) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({10, 20}).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    milvus::FieldMeta field(milvus::FieldName("items[score]"),
                            milvus::FieldId(102),
                            milvus::DataType::ARRAY,
                            milvus::DataType::INT64,
                            true,
                            true,
                            std::nullopt,
                            "items[score]");
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(values, field, false, "items"),
        milvus::SegcoreError);
    auto missing =
        arrow::StructArray::Make({values}, std::vector<std::string>{"other"})
            .ValueOrDie();
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(missing, field, false, "items"),
        milvus::SegcoreError);
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.AppendValues({"one", "two"}).ok());
    std::shared_ptr<arrow::Array> wrong_values;
    ASSERT_TRUE(strings.Finish(&wrong_values).ok());
    auto wrong = arrow::StructArray::Make({wrong_values},
                                          std::vector<std::string>{"score"})
                     .ValueOrDie();
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(wrong, field, false, "items"),
        milvus::SegcoreError);
    auto validity = arrow::Buffer::FromString(std::string(1, char(1)));
    auto null_object =
        arrow::StructArray::Make(
            {values}, std::vector<std::string>{"score"}, validity, 1)
            .ValueOrDie();
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto parent =
        arrow::ListArray::FromArrays(*offsets, *null_object).ValueOrDie();
    EXPECT_THROW(
        milvus::storage::NormalizeExternalArrow(parent, field, false, "items"),
        milvus::SegcoreError);
}

TEST(NormalizeExternalArrow, OrdinaryStructNullableVectorProjection) {
    float vector[2] = {1, 2};
    arrow::FixedSizeBinaryBuilder builder(
        arrow::fixed_size_binary(sizeof(vector)));
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(vector)).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto parent =
        arrow::StructArray::Make({values}, std::vector<std::string>{"vec"})
            .ValueOrDie();
    milvus::FieldMeta field(milvus::FieldName("items[vec]"),
                            milvus::FieldId(102),
                            milvus::DataType::VECTOR_ARRAY,
                            milvus::DataType::VECTOR_FLOAT,
                            2,
                            std::nullopt,
                            true,
                            true,
                            "items[vec]");
    auto result =
        milvus::storage::NormalizeExternalArrow(parent, field, false, "items");
    auto list = std::dynamic_pointer_cast<arrow::ListArray>(result);
    ASSERT_NE(list, nullptr);
    ASSERT_EQ(list->length(), 2);
    auto vectors =
        std::dynamic_pointer_cast<arrow::BinaryArray>(list->values());
    ASSERT_NE(vectors, nullptr);
    EXPECT_TRUE(vectors->IsValid(0));
    EXPECT_TRUE(vectors->IsNull(1));
    EXPECT_EQ(vectors->GetView(0),
              std::string_view(reinterpret_cast<const char*>(vector),
                               sizeof(vector)));
    EXPECT_EQ(list->value_length(0), 1);
    EXPECT_EQ(list->value_length(1), 1);
}

TEST(NormalizeExternalArrow, OrdinaryStructNestedNullHiddenPayload) {
    arrow::Int32Builder values_builder, offsets_builder;
    ASSERT_TRUE(values_builder.AppendValues({111, 222, 7}).ok());
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 3, 3}).ok());
    std::shared_ptr<arrow::Array> values, offsets;
    ASSERT_TRUE(values_builder.Finish(&values).ok());
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto validity = arrow::Buffer::FromString(std::string(1, char(6)));
    auto tags =
        arrow::ListArray::FromArrays(
            *offsets, *values, arrow::default_memory_pool(), validity, 1)
            .ValueOrDie();
    ASSERT_TRUE(tags->ValidateFull().ok());
    // The strict internal canonicalizer must retain its existing contract.
    EXPECT_THROW(CanonicalizeArrowVariants(tags), milvus::SegcoreError);
    auto objects =
        arrow::StructArray::Make({tags}, std::vector<std::string>{"tags"})
            .ValueOrDie();
    milvus::proto::schema::FieldSchema schema;
    schema.set_name("items[tags]");
    schema.set_fieldid(102);
    schema.set_data_type(milvus::proto::schema::Array);
    schema.set_element_type(milvus::proto::schema::Array);
    schema.set_external_field("items[tags]");
    schema.set_nullable(true);
    schema.set_element_nullable(true);
    auto root = schema.mutable_type_schema();
    root->set_nullable(true);
    auto inner = root->mutable_array_element();
    inner->set_nullable(true);
    inner->mutable_array_element()->set_leaf_type(milvus::proto::schema::Int32);
    auto field = milvus::FieldMeta::ParseFrom(schema);
    auto padded =
        arrow::Concatenate({objects->Slice(2, 1), objects}).ValueOrDie();
    arrow::Int32Builder parent_offsets_builder;
    ASSERT_TRUE(parent_offsets_builder.AppendValues({0, 1, 2, 3, 4}).ok());
    std::shared_ptr<arrow::Array> parent_offsets;
    ASSERT_TRUE(parent_offsets_builder.Finish(&parent_offsets).ok());
    auto list_parent =
        arrow::ListArray::FromArrays(*parent_offsets, *padded).ValueOrDie();
    for (const auto& source : arrow::ArrayVector{
             objects, padded->Slice(1, 3), list_parent->Slice(1, 3)}) {
        auto normalized =
            milvus::storage::NormalizeExternalArrow(source, field);
        auto outer = std::static_pointer_cast<arrow::ListArray>(normalized);
        auto result =
            std::static_pointer_cast<arrow::ListArray>(outer->values());
        EXPECT_TRUE(result->IsNull(0));
        EXPECT_EQ(result->value_length(0), 0);
        EXPECT_EQ(result->value_length(1), 1);
        EXPECT_EQ(result->values()->length(), 1);
        EXPECT_EQ(std::static_pointer_cast<arrow::Int32Array>(result->values())
                      ->Value(0),
                  7);
    }
    schema.set_element_nullable(false);
    schema.mutable_type_schema()->mutable_array_element()->set_nullable(false);
    auto required = milvus::FieldMeta::ParseFrom(schema);
    EXPECT_THROW(milvus::storage::NormalizeExternalArrow(objects, required),
                 milvus::SegcoreError);
}

TEST(NormalizeExternalArrow, OrdinaryStructNullableVectorSlice) {
    const float a[2] = {1, 2}, b[2] = {3, 4};
    arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(sizeof(a)));
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(a)).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(b)).ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto objects =
        arrow::StructArray::Make({values}, std::vector<std::string>{"vec"})
            .ValueOrDie();
    arrow::Int32Builder offset_builder;
    ASSERT_TRUE(offset_builder.AppendValues({0, 1, 2, 3}).ok());
    std::shared_ptr<arrow::Array> offsets;
    ASSERT_TRUE(offset_builder.Finish(&offsets).ok());
    auto parent = arrow::ListArray::FromArrays(*offsets, *objects).ValueOrDie();
    milvus::FieldMeta field(milvus::FieldName("items[vec]"),
                            milvus::FieldId(102),
                            milvus::DataType::VECTOR_ARRAY,
                            milvus::DataType::VECTOR_FLOAT,
                            2,
                            std::nullopt,
                            true,
                            true,
                            "items[vec]");
    for (const auto& source : arrow::ArrayVector{objects, parent}) {
        auto result = milvus::storage::NormalizeExternalArrow(
            source->Slice(1, 2), field, false, "items");
        auto list = std::dynamic_pointer_cast<arrow::ListArray>(result);
        ASSERT_NE(list, nullptr);
        ASSERT_EQ(list->length(), 2);
        auto vectors =
            std::dynamic_pointer_cast<arrow::BinaryArray>(list->values());
        ASSERT_NE(vectors, nullptr);
        EXPECT_TRUE(vectors->IsNull(0));
        EXPECT_TRUE(vectors->IsValid(1));
        EXPECT_EQ(
            vectors->GetView(1),
            std::string_view(reinterpret_cast<const char*>(b), sizeof(b)));
    }
}
