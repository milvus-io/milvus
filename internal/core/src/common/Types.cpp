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

#include "Types.h"

#include <type_traits>

#include "common/Array.h"
#include "common/ArrayValue.h"
#include "common/EasyAssert.h"
#include "common/LoadInfo.h"
#include "common/TypesArrow.h"
#include "common/TypesKnowhere.h"
#include "common/TypesPlanPb.h"
#include "common/TypesSchemaPb.h"
#include "common/VectorTrait.h"
#include "knowhere/binaryset.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "knowhere/operands.h"
#include "pb/common.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"

const RowTypePtr RowType::None = std::make_shared<const RowType>(
    std::vector<std::string>{}, std::vector<milvus::DataType>{});

namespace milvus {

// Guard forward-declared knowhere aliases and sizes in Types_fwd.h.
static_assert(std::is_same_v<bin1, knowhere::bin1>);
static_assert(std::is_same_v<int8, knowhere::int8>);
static_assert(std::is_same_v<MetricType, knowhere::MetricType>);
static_assert(std::is_same_v<IndexVersion, knowhere::IndexVersion>);
static_assert(std::is_same_v<IndexType, knowhere::IndexType>);
static_assert(std::is_same_v<BinaryPtr, std::shared_ptr<knowhere::Binary>>);
static_assert(std::is_same_v<
              BinaryPtr,
              decltype(std::declval<const knowhere::BinarySet&>().GetByName(
                  std::declval<const std::string&>()))>);
static_assert(std::is_same_v<DatasetPtr, std::shared_ptr<knowhere::DataSet>>);
static_assert(std::is_same_v<DatasetPtr,
                             decltype(knowhere::GenDataSet(
                                 0, 0, static_cast<const void*>(nullptr)))>);
static_assert(sizeof(float16) == sizeof(uint16_t));
static_assert(sizeof(bfloat16) == sizeof(uint16_t));
static_assert(std::is_same_v<float, knowhere::sparse_u32_f32::ValueType>);

// Guard opaque proto enum constants in LoadInfo.h and VectorTrait.h.
static_assert(static_cast<int>(proto::common::LoadPriority::HIGH) == 0);
static_assert(FloatVector::schema_data_type ==
              proto::schema::DataType::FloatVector);
static_assert(FloatVector::vector_type == proto::plan::VectorType::FloatVector);
static_assert(FloatVector::placeholder_type ==
              proto::common::PlaceholderType::FloatVector);
static_assert(BinaryVector::schema_data_type ==
              proto::schema::DataType::BinaryVector);
static_assert(BinaryVector::vector_type ==
              proto::plan::VectorType::BinaryVector);
static_assert(BinaryVector::placeholder_type ==
              proto::common::PlaceholderType::BinaryVector);
static_assert(Float16Vector::schema_data_type ==
              proto::schema::DataType::Float16Vector);
static_assert(Float16Vector::vector_type ==
              proto::plan::VectorType::Float16Vector);
static_assert(Float16Vector::placeholder_type ==
              proto::common::PlaceholderType::Float16Vector);
static_assert(BFloat16Vector::schema_data_type ==
              proto::schema::DataType::BFloat16Vector);
static_assert(BFloat16Vector::vector_type ==
              proto::plan::VectorType::BFloat16Vector);
static_assert(BFloat16Vector::placeholder_type ==
              proto::common::PlaceholderType::BFloat16Vector);
static_assert(SparseFloatVector::schema_data_type ==
              proto::schema::DataType::SparseFloatVector);
static_assert(SparseFloatVector::vector_type ==
              proto::plan::VectorType::SparseFloatVector);
static_assert(SparseFloatVector::placeholder_type ==
              proto::common::PlaceholderType::SparseFloatVector);
static_assert(Int8Vector::schema_data_type ==
              proto::schema::DataType::Int8Vector);
static_assert(Int8Vector::vector_type == proto::plan::VectorType::Int8Vector);
static_assert(Int8Vector::placeholder_type ==
              proto::common::PlaceholderType::Int8Vector);
static_assert(EmbListFloatVector::schema_data_type ==
              proto::schema::DataType::ArrayOfVector);
static_assert(EmbListFloatVector::vector_type ==
              proto::plan::VectorType::EmbListFloatVector);
static_assert(EmbListFloatVector::placeholder_type ==
              proto::common::PlaceholderType::EmbListFloatVector);
static_assert(EmbListBinaryVector::schema_data_type ==
              proto::schema::DataType::ArrayOfVector);
static_assert(EmbListBinaryVector::vector_type ==
              proto::plan::VectorType::EmbListBinaryVector);
static_assert(EmbListBinaryVector::placeholder_type ==
              proto::common::PlaceholderType::EmbListBinaryVector);
static_assert(EmbListFloat16Vector::schema_data_type ==
              proto::schema::DataType::ArrayOfVector);
static_assert(EmbListFloat16Vector::vector_type ==
              proto::plan::VectorType::EmbListFloat16Vector);
static_assert(EmbListFloat16Vector::placeholder_type ==
              proto::common::PlaceholderType::EmbListFloat16Vector);
static_assert(EmbListBFloat16Vector::schema_data_type ==
              proto::schema::DataType::ArrayOfVector);
static_assert(EmbListBFloat16Vector::vector_type ==
              proto::plan::VectorType::EmbListBFloat16Vector);
static_assert(EmbListBFloat16Vector::placeholder_type ==
              proto::common::PlaceholderType::EmbListBFloat16Vector);
static_assert(EmbListInt8Vector::schema_data_type ==
              proto::schema::DataType::ArrayOfVector);
static_assert(EmbListInt8Vector::vector_type ==
              proto::plan::VectorType::EmbListInt8Vector);
static_assert(EmbListInt8Vector::placeholder_type ==
              proto::common::PlaceholderType::EmbListInt8Vector);

bool
IsFixedSizeType(DataType type) {
    switch (type) {
        case DataType::NONE:
            return false;
        case DataType::BOOL:
            return TypeTraits<DataType::BOOL>::IsFixedWidth;
        case DataType::INT8:
            return TypeTraits<DataType::INT8>::IsFixedWidth;
        case DataType::INT16:
            return TypeTraits<DataType::INT16>::IsFixedWidth;
        case DataType::INT32:
            return TypeTraits<DataType::INT32>::IsFixedWidth;
        case DataType::INT64:
            return TypeTraits<DataType::INT64>::IsFixedWidth;
        case DataType::TIMESTAMPTZ:
            return TypeTraits<DataType::TIMESTAMPTZ>::IsFixedWidth;
        case DataType::FLOAT:
            return TypeTraits<DataType::FLOAT>::IsFixedWidth;
        case DataType::DOUBLE:
            return TypeTraits<DataType::DOUBLE>::IsFixedWidth;
        case DataType::STRING:
            return TypeTraits<DataType::STRING>::IsFixedWidth;
        case DataType::VARCHAR:
            return TypeTraits<DataType::VARCHAR>::IsFixedWidth;
        case DataType::ARRAY:
            return TypeTraits<DataType::ARRAY>::IsFixedWidth;
        case DataType::JSON:
            return TypeTraits<DataType::JSON>::IsFixedWidth;
        case DataType::ROW:
            return TypeTraits<DataType::ROW>::IsFixedWidth;
        case DataType::VECTOR_BINARY:
            return TypeTraits<DataType::VECTOR_BINARY>::IsFixedWidth;
        case DataType::VECTOR_FLOAT:
            return TypeTraits<DataType::VECTOR_FLOAT>::IsFixedWidth;
        case DataType::GEOMETRY:
            return TypeTraits<DataType::GEOMETRY>::IsFixedWidth;
        case DataType::TEXT:
            return TypeTraits<DataType::TEXT>::IsFixedWidth;
        case DataType::VECTOR_FLOAT16:
            return TypeTraits<DataType::VECTOR_FLOAT16>::IsFixedWidth;
        case DataType::VECTOR_BFLOAT16:
            return TypeTraits<DataType::VECTOR_BFLOAT16>::IsFixedWidth;
        case DataType::VECTOR_SPARSE_U32_F32:
            return TypeTraits<DataType::VECTOR_SPARSE_U32_F32>::IsFixedWidth;
        case DataType::VECTOR_INT8:
            return TypeTraits<DataType::VECTOR_INT8>::IsFixedWidth;
        case DataType::VECTOR_ARRAY:
            return TypeTraits<DataType::VECTOR_ARRAY>::IsFixedWidth;
        default:
            ThrowInfo(DataTypeInvalid, "unknown data type: {}", type);
    }
}

namespace array_detail {

static proto::plan::GenericValue::ValCase
ExpectedLiteralValCase(DataType element_type) {
    switch (element_type) {
        case DataType::BOOL:
            return proto::plan::GenericValue::ValCase::kBoolVal;
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
            return proto::plan::GenericValue::ValCase::kInt64Val;
        case DataType::FLOAT:
        case DataType::DOUBLE:
            return proto::plan::GenericValue::ValCase::kFloatVal;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::GEOMETRY:
            return proto::plan::GenericValue::ValCase::kStringVal;
        default:
            return proto::plan::GenericValue::ValCase::VAL_NOT_SET;
    }
}

}  // namespace array_detail

bool
Array::is_same_array(const proto::plan::Array& arr2) const {
    if (arr2.array_size() != length_) {
        return false;
    }
    if (length_ == 0) {
        return true;
    }
    if (!arr2.same_type()) {
        return false;
    }
    if (has_invalid_element_) {
        // TODO(SpadeA): support nullable proto::plan::Array constants.
        return false;
    }
    const auto expected_val_case =
        array_detail::ExpectedLiteralValCase(element_type_);
    switch (element_type_) {
        case DataType::BOOL: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<bool>(i);
                if (val != arr2.array(i).bool_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<int>(i);
                if (val != arr2.array(i).int64_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::INT64: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<int64_t>(i);
                if (val != arr2.array(i).int64_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::FLOAT: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<float>(i);
                if (val != static_cast<float>(arr2.array(i).float_val())) {
                    return false;
                }
            }
            return true;
        }
        case DataType::DOUBLE: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<double>(i);
                if (val != arr2.array(i).float_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::GEOMETRY: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<std::string>(i);
                if (val != arr2.array(i).string_val()) {
                    return false;
                }
            }
            return true;
        }
        default:
            return false;
    }
}

bool
ArrayView::is_same_array(const proto::plan::Array& arr2) const {
    if (arr2.array_size() != length_) {
        return false;
    }
    if (!arr2.same_type()) {
        return false;
    }
    if (has_invalid_element_) {
        // TODO(SpadeA): support nullable proto::plan::Array constants.
        return false;
    }
    const auto expected_val_case =
        array_detail::ExpectedLiteralValCase(element_type_);
    switch (element_type_) {
        case DataType::BOOL: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<bool>(i);
                if (val != arr2.array(i).bool_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<int>(i);
                if (val != arr2.array(i).int64_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::INT64: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<int64_t>(i);
                if (val != arr2.array(i).int64_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::FLOAT: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<float>(i);
                if (val != static_cast<float>(arr2.array(i).float_val())) {
                    return false;
                }
            }
            return true;
        }
        case DataType::DOUBLE: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<double>(i);
                if (val != arr2.array(i).float_val()) {
                    return false;
                }
            }
            return true;
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::GEOMETRY: {
            for (int i = 0; i < length_; i++) {
                if (arr2.array(i).val_case() != expected_val_case) {
                    return false;
                }
                auto val = get_raw_data<std::string>(i);
                if (val != arr2.array(i).string_val()) {
                    return false;
                }
            }
            return true;
        }
        default:
            return length_ == 0;
    }
}

bool
ArrayValueView::is_same_array(const proto::plan::Array& literal) const {
    const auto length = size();
    if (static_cast<size_t>(literal.array_size()) != length) {
        return false;
    }
    if (length == 0) {
        return true;
    }
    if (!literal.same_type()) {
        return false;
    }
    const auto type = element_type();
    const auto expected_val_case = array_detail::ExpectedLiteralValCase(type);
    if (expected_val_case == proto::plan::GenericValue::ValCase::VAL_NOT_SET) {
        return false;
    }
    for (size_t i = 0; i < length; ++i) {
        const auto& expected = literal.array(static_cast<int>(i));
        if (!is_valid(i) || expected.val_case() != expected_val_case) {
            return false;
        }
        bool same = false;
        switch (type) {
            case DataType::BOOL:
                same = get_data_unchecked<bool>(i) == expected.bool_val();
                break;
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32:
            case DataType::INT64:
                same = get_data_unchecked<int64_t>(i) == expected.int64_val();
                break;
            case DataType::FLOAT:
                same = get_data_unchecked<float>(i) ==
                       static_cast<float>(expected.float_val());
                break;
            case DataType::DOUBLE:
                same = get_data_unchecked<double>(i) == expected.float_val();
                break;
            default:
                same = get_data_unchecked<std::string_view>(i) ==
                       expected.string_val();
                break;
        }
        if (!same) {
            return false;
        }
    }
    return true;
}
}  // namespace milvus
