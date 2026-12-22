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

#include "BinaryArithOpEvalRangeExpr.h"

#include <simdjson.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>

#include "common/Array.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/Tracer.h"
#include "common/Utils.h"
#include "common/VectorArray.h"
#include "exec/expression/Expr.h"
#include "exec/expression/JsonNumberComparison.h"
#include "exec/expression/Utils.h"
#include "fmt/core.h"
#include "index/contracts/query/IVectorReader.h"

#include "opentelemetry/trace/span.h"
#include "common/TypesPlanPb.h"

namespace milvus {
class SkipIndex;

namespace exec {

namespace {

// `length <op> literal` for every valid row of a column ARRAY length batch,
// either as one int64 comparison or as a constant.
struct ArrayLengthCompare {
    std::optional<bitset::CompareOpType> op;
    int64_t value = 0;
    // The result for every valid row when op is unset.
    bool constant = false;

    // Writes the result bits of the batch rows and clears both the result
    // and the validity bits of its NULL rows.
    void
    Apply(const ColumnInterface::ArrayLengthBatch& batch,
          TargetBitmapView res,
          TargetBitmapView valid_res) const {
        auto out = res.view(batch.out_pos, batch.size);
        if (op.has_value()) {
            out.inplace_compare_val(batch.lengths, batch.size, value, *op);
        } else if (constant) {
            out.set();
        } else {
            out.reset();
        }
        if (batch.validity) {
            batch.validity.ApplyMask(out, batch.size);
            batch.validity.ApplyMask(valid_res.view(batch.out_pos, batch.size),
                                     batch.size);
        }
    }
};

ArrayLengthCompare
MakeArrayLengthCompare(proto::plan::OpType op, int64_t value) {
    switch (op) {
        case proto::plan::OpType::Equal:
            return {bitset::CompareOpType::EQ, value};
        case proto::plan::OpType::NotEqual:
            return {bitset::CompareOpType::NE, value};
        case proto::plan::OpType::GreaterThan:
            return {bitset::CompareOpType::GT, value};
        case proto::plan::OpType::GreaterEqual:
            return {bitset::CompareOpType::GE, value};
        case proto::plan::OpType::LessThan:
            return {bitset::CompareOpType::LT, value};
        case proto::plan::OpType::LessEqual:
            return {bitset::CompareOpType::LE, value};
        default:
            ThrowInfo(UnexpectedError,
                      "unsupported operator type for ARRAY length "
                      "expression: {}",
                      op);
    }
}

// A length is an integer in [0, 2^62), so comparing it with a double literal
// equals comparing it with the literal's floor or ceiling clamped to
// [-2^62, 2^62]. NaN, and equality with a literal that no length can equal,
// give a constant.
ArrayLengthCompare
MakeArrayLengthCompare(proto::plan::OpType op, double value) {
    static constexpr double kBound = 4611686018427387904.0;  // 2^62
    const bool not_equal = op == proto::plan::OpType::NotEqual;
    if (std::isnan(value)) {
        return {std::nullopt, 0, not_equal};
    }
    auto clamped = [](double v) {
        return static_cast<int64_t>(std::clamp(v, -kBound, kBound));
    };
    switch (op) {
        case proto::plan::OpType::Equal:
        case proto::plan::OpType::NotEqual:
            if (std::floor(value) != value || std::abs(value) >= kBound) {
                return {std::nullopt, 0, not_equal};
            }
            return MakeArrayLengthCompare(op, static_cast<int64_t>(value));
        case proto::plan::OpType::GreaterThan:
        case proto::plan::OpType::LessEqual:
            return MakeArrayLengthCompare(op, clamped(std::floor(value)));
        case proto::plan::OpType::GreaterEqual:
        case proto::plan::OpType::LessThan:
            return MakeArrayLengthCompare(op, clamped(std::ceil(value)));
        default:
            return MakeArrayLengthCompare(op, int64_t{0});
    }
}

}  // namespace

void
PhyBinaryArithOpEvalRangeExpr::Eval(EvalCtx& context, VectorPtr& result) {
    WaitPrefetch();
    tracer::AutoSpan span(
        "PhyBinaryArithOpEvalRangeExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("data_type", static_cast<int>(expr_->column_.data_type_));
    span.SetAttribute("op_type", static_cast<int>(expr_->op_type_));

    auto input = context.get_offset_input();
    SetHasOffsetInput((input != nullptr));
    auto data_type = expr_->column_.data_type_;
    const bool is_nested_array =
        data_type == DataType::ARRAY &&
        expr_->column_.element_type_ == DataType::ARRAY;
    if (expr_->column_.element_level_ && !is_nested_array) {
        data_type = expr_->column_.element_type_;
    }
    if (IsBitwiseArithOp(expr_->arith_op_type_)) {
        if (data_type == DataType::ARRAY) {
            if (is_nested_array ||
                !IsIntegerDataTypeForBitwise(expr_->column_.element_type_)) {
                ThrowInfo(ErrorCode::ExprInvalid,
                          "bitwise operations can only apply on integer types, "
                          "got ARRAY<{}>",
                          expr_->column_.element_type_);
            }
        } else if (data_type != DataType::JSON &&
                   !IsIntegerDataTypeForBitwise(data_type)) {
            ThrowInfo(ErrorCode::ExprInvalid,
                      "bitwise operations can only apply on integer types, "
                      "got {}",
                      data_type);
        }
        if (expr_->right_operand_.val_case() !=
            proto::plan::GenericValue::ValCase::kInt64Val) {
            ThrowInfo(
                ErrorCode::ExprInvalid,
                "bitwise operations require an integer right operand, got {}",
                expr_->right_operand_.val_case());
        }
    }
    switch (data_type) {
        case DataType::BOOL: {
            result = ExecRangeVisitorImpl<bool>(input);
            break;
        }
        case DataType::INT8: {
            result = ExecRangeVisitorImpl<int8_t>(input);
            break;
        }
        case DataType::INT16: {
            result = ExecRangeVisitorImpl<int16_t>(input);
            break;
        }
        case DataType::INT32: {
            result = ExecRangeVisitorImpl<int32_t>(input);
            break;
        }
        case DataType::INT64: {
            result = ExecRangeVisitorImpl<int64_t>(input);
            break;
        }
        case DataType::FLOAT: {
            result = ExecRangeVisitorImpl<float>(input);
            break;
        }
        case DataType::DOUBLE: {
            result = ExecRangeVisitorImpl<double>(input);
            break;
        }
        case DataType::JSON: {
            auto value_type = expr_->value_.val_case();
            switch (value_type) {
                case proto::plan::GenericValue::ValCase::kBoolVal: {
                    result = ExecRangeVisitorImplForJson<bool>(input);
                    break;
                }
                case proto::plan::GenericValue::ValCase::kInt64Val: {
                    result = ExecRangeVisitorImplForJson<int64_t>(input);
                    break;
                }
                case proto::plan::GenericValue::ValCase::kFloatVal: {
                    result = ExecRangeVisitorImplForJson<double>(input);
                    break;
                }
                default: {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format("unsupported value type {} in expression",
                                    value_type));
                }
            }
            break;
        }
        case DataType::ARRAY: {
            const auto is_array_length =
                expr_->arith_op_type_ == proto::plan::ArithOpType::ArrayLength;
            if (is_nested_array && !is_array_length) {
                ThrowInfo(UnexpectedError,
                          "unsupported arith type for recursive ARRAY: {}",
                          expr_->arith_op_type_);
            }
            const auto elem_type = expr_->column_.element_type_;
            auto value_type = expr_->value_.val_case();
            switch (value_type) {
                case proto::plan::GenericValue::ValCase::kInt64Val: {
                    if (is_array_length) {
                        if (is_nested_array && expr_->column_.element_level_) {
                            result =
                                ExecArrayLength<ArrayValueView, int64_t, true>(
                                    input);
                        } else if (is_native_list_array_) {
                            result =
                                ExecArrayLength<ArrayValueView, int64_t, false>(
                                    input);
                        } else {
                            result = ExecArrayLength<ArrayView, int64_t, false>(
                                input);
                        }
                    } else if (elem_type == DataType::FLOAT) {
                        result = ExecRangeVisitorImplForArray<float>(input);
                    } else if (elem_type == DataType::DOUBLE) {
                        result = ExecRangeVisitorImplForArray<double>(input);
                    } else {
                        result = ExecRangeVisitorImplForArray<int64_t>(input);
                    }
                    break;
                }
                case proto::plan::GenericValue::ValCase::kFloatVal: {
                    if (is_array_length) {
                        if (is_nested_array && expr_->column_.element_level_) {
                            result =
                                ExecArrayLength<ArrayValueView, double, true>(
                                    input);
                        } else if (is_native_list_array_) {
                            result =
                                ExecArrayLength<ArrayValueView, double, false>(
                                    input);
                        } else {
                            result = ExecArrayLength<ArrayView, double, false>(
                                input);
                        }
                    } else if (expr_->column_.element_type_ ==
                               DataType::FLOAT) {
                        result = ExecRangeVisitorImplForArray<float>(input);
                    } else {
                        result = ExecRangeVisitorImplForArray<double>(input);
                    }
                    break;
                }
                default: {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format("unsupported value type {} in expression",
                                    value_type));
                }
            }
            break;
        }
        case DataType::VECTOR_ARRAY: {
            if (expr_->arith_op_type_ !=
                proto::plan::ArithOpType::ArrayLength) {
                ThrowInfo(UnexpectedError,
                          "unsupported arith type for VECTOR_ARRAY: {}",
                          expr_->arith_op_type_);
            }
            auto value_type = expr_->value_.val_case();
            switch (value_type) {
                case proto::plan::GenericValue::ValCase::kInt64Val: {
                    result =
                        ExecArrayLength<VectorArrayView, int64_t, false>(input);
                    break;
                }
                case proto::plan::GenericValue::ValCase::kFloatVal: {
                    result =
                        ExecArrayLength<VectorArrayView, double, false>(input);
                    break;
                }
                default: {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format("unsupported value type {} in expression",
                                    value_type));
                }
            }
            break;
        }
        default:
            ThrowInfo(UnexpectedError,
                      "unsupported data type: {}",
                      expr_->column_.data_type_);
    }
}

template <typename ValueType>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImplForJson(
    OffsetVector* input) {
    using GetType = std::conditional_t<std::is_same_v<ValueType, std::string>,
                                       std::string_view,
                                       ValueType>;
    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    if (!arg_inited_) {
        value_arg_.SetValue<ValueType>(expr_->value_);
        if (expr_->arith_op_type_ == proto::plan::ArithOpType::ArrayLength ||
            IsBitwiseArithOp(expr_->arith_op_type_)) {
            right_operand_arg_.SetValue(ValueType());
        } else {
            right_operand_arg_.SetValue<ValueType>(expr_->right_operand_);
        }
        arg_inited_ = true;
    }

    auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
    auto op_type = expr_->op_type_;
    auto arith_type = expr_->arith_op_type_;
    auto value = value_arg_.GetValue<ValueType>();
    auto right_operand = right_operand_arg_.GetValue<ValueType>();

    // Validate divisor for division/modulo operations
    if ((arith_type == proto::plan::ArithOpType::Div ||
         arith_type == proto::plan::ArithOpType::Mod) &&
        right_operand == 0) {
        ThrowInfo(
            ErrorCode::ExprInvalid,
            "division or modulus by zero in JSON field arithmetic expression");
    }

// For int64_t GetType, uses at_numeric() to extract any JSON number in one
// parse.  int64 values preserve precision; uint64/double fall back to double.
// 'cmp' must reference 'json_v' (auto-typed as int64_t or double).
#define BinaryArithRangeJSONCompare(cmp)                                \
    do {                                                                \
        for (size_t i = 0; i < size; ++i) {                             \
            auto offset = i;                                            \
            if constexpr (filter_type == FilterType::random) {          \
                offset = (offsets) ? offsets[i] : i;                    \
            }                                                           \
            if (valid_data && !valid_data[offset]) {                    \
                res[i] = false;                                         \
                valid_res[i] = false;                                   \
                continue;                                               \
            }                                                           \
            if constexpr (std::is_same_v<GetType, int64_t>) {           \
                auto x_num = ExtractJsonNumberWithUint64DoubleFallback( \
                    data[offset], pointer);                             \
                if (!x_num.has_value()) {                               \
                    res[i] = false;                                     \
                    valid_res[i] = false;                               \
                    continue;                                           \
                }                                                       \
                if (x_num->is_int64) {                                  \
                    auto json_v = x_num->int64_val;                     \
                    res[i] = (cmp);                                     \
                } else {                                                \
                    auto json_v = x_num->double_val;                    \
                    res[i] = (cmp);                                     \
                }                                                       \
            } else {                                                    \
                auto x = data[offset].template at<GetType>(pointer);    \
                if (x.error()) {                                        \
                    res[i] = false;                                     \
                    valid_res[i] = false;                               \
                    continue;                                           \
                }                                                       \
                auto json_v = x.value();                                \
                res[i] = (cmp);                                         \
            }                                                           \
        }                                                               \
    } while (false)

#define BinaryArithRangeJSONBitwiseCompare(cmp)                        \
    do {                                                               \
        for (size_t i = 0; i < size; ++i) {                            \
            auto offset = i;                                           \
            if constexpr (filter_type == FilterType::random) {         \
                offset = (offsets) ? offsets[i] : i;                   \
            }                                                          \
            if (valid_data && !valid_data[offset]) {                   \
                res[i] = false;                                        \
                valid_res[i] = false;                                  \
                continue;                                              \
            }                                                          \
            auto x_num = ExtractJsonNumberWithUint64DoubleFallback(    \
                data[offset], pointer);                                \
            if (!x_num.has_value()) {                                  \
                res[i] = false;                                        \
                valid_res[i] = false;                                  \
                continue;                                              \
            }                                                          \
            int64_t json_i64 = 0;                                      \
            if (x_num->is_int64) {                                     \
                json_i64 = x_num->int64_val;                           \
            } else if (!TryConvertToInt64ForBitwise(x_num->double_val, \
                                                    json_i64)) {       \
                res[i] = false;                                        \
                valid_res[i] = false;                                  \
                continue;                                              \
            }                                                          \
            res[i] = (cmp);                                            \
        }                                                              \
    } while (false)

#define BinaryArithRangeJONCompareArrayLength(cmp)             \
    do {                                                       \
        for (size_t i = 0; i < size; ++i) {                    \
            auto offset = i;                                   \
            if constexpr (filter_type == FilterType::random) { \
                offset = (offsets) ? offsets[i] : i;           \
            }                                                  \
            if (valid_data && !valid_data[offset]) {           \
                res[i] = false;                                \
                valid_res[i] = false;                          \
                continue;                                      \
            }                                                  \
            int array_length = 0;                              \
            auto doc = data[offset].doc();                     \
            auto array = doc.at_pointer(pointer).get_array();  \
            if (array.error()) {                               \
                res[i] = false;                                \
                valid_res[i] = false;                          \
                continue;                                      \
            }                                                  \
            array_length = array.count_elements();             \
            res[i] = (cmp);                                    \
        }                                                      \
    } while (false)

    const int64_t rhs_i64 =
        IsBitwiseArithOp(arith_type) ? expr_->right_operand_.int64_val() : 0;
    auto execute_sub_batch =
        [ op_type, arith_type,
          rhs_i64 ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            ValueType val,
            ValueType right_operand,
            const std::string& pointer) {
        // If data is nullptr, this chunk was skipped by SkipIndex.
        // Nothing to do here since the caller has already handled valid_res.
        if (data == nullptr) {
            return;
        }
        switch (op_type) {
            case proto::plan::OpType::Equal: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand ==
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand ==
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand ==
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length ==
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) == val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) == val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::NotEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand !=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand !=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand !=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length !=
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) != val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) != val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand >
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand >
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand >
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length >
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) > val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) > val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand >=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand >=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand >=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length >=
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) >= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) >= val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand <
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand <
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand <
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length <
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) < val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) < val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        BinaryArithRangeJSONCompare(json_v + right_operand <=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        BinaryArithRangeJSONCompare(json_v - right_operand <=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        BinaryArithRangeJSONCompare(json_v * right_operand <=
                                                    val);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        BinaryArithRangeJSONCompare(
                            safe_div(json_v, right_operand) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        BinaryArithRangeJSONCompare(
                            safe_mod(json_v, right_operand) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::ArrayLength: {
                        BinaryArithRangeJONCompareArrayLength(array_length <=
                                                              val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 & rhs_i64) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 | rhs_i64) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 ^ rhs_i64) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 << rhs_i64) <= val);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        BinaryArithRangeJSONBitwiseCompare(
                            (json_i64 >> rhs_i64) <= val);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported operator type for binary "
                          "arithmetic eval expr: {}",
                          op_type);
        }
    };
    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessDataByOffsets<milvus::Json>(execute_sub_batch,
                                                            std::nullptr_t{},
                                                            input,
                                                            res,
                                                            valid_res,
                                                            value,
                                                            right_operand,
                                                            pointer);
    } else {
        processed_size = ProcessDataByScan<milvus::Json>(execute_sub_batch,
                                                         std::nullptr_t{},
                                                         res,
                                                         valid_res,
                                                         value,
                                                         right_operand,
                                                         pointer);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename ValueType>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImplForArray(
    OffsetVector* input) {
    AssertInfo(expr_->arith_op_type_ != proto::plan::ArithOpType::ArrayLength,
               "ARRAY length must use ExecArrayLength");
    using GetType = std::conditional_t<std::is_same_v<ValueType, std::string>,
                                       std::string_view,
                                       ValueType>;
    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();

    if (!arg_inited_) {
        value_arg_.SetValue<ValueType>(expr_->value_);
        if (IsBitwiseArithOp(expr_->arith_op_type_)) {
            right_operand_arg_.SetValue(ValueType());
        } else {
            right_operand_arg_.SetValue<ValueType>(expr_->right_operand_);
        }
        arg_inited_ = true;
    }

    if (real_batch_size == 0) {
        return nullptr;
    }
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    int index = ParseArraySubscript(expr_->column_.nested_path_);
    auto op_type = expr_->op_type_;
    auto arith_type = expr_->arith_op_type_;
    auto value = value_arg_.GetValue<ValueType>();
    auto right_operand = right_operand_arg_.GetValue<ValueType>();

    // Validate divisor for division/modulo operations
    if ((arith_type == proto::plan::ArithOpType::Div ||
         arith_type == proto::plan::ArithOpType::Mod) &&
        right_operand == 0) {
        ThrowInfo(
            ErrorCode::ExprInvalid,
            "division or modulus by zero in Array field arithmetic expression");
    }

#define BinaryArithRangeArrayCompare(cmp)                                 \
    do {                                                                  \
        for (size_t i = 0; i < size; ++i) {                               \
            auto offset = i;                                              \
            if constexpr (filter_type == FilterType::random) {            \
                offset = (offsets) ? offsets[i] : i;                      \
            }                                                             \
            if (valid_data && !valid_data[offset]) {                      \
                res[i] = false;                                           \
                valid_res[i] = false;                                     \
                continue;                                                 \
            }                                                             \
            if (!HasArrayElementAt(data[offset], index)) {                \
                res[i] = false;                                           \
                valid_res[i] = false;                                     \
                continue;                                                 \
            }                                                             \
            auto value =                                                  \
                data[offset].template get_data_unchecked<GetType>(index); \
            res[i] = (cmp);                                               \
        }                                                                 \
    } while (false)

#define BinaryArithRangeArrayBitwiseCompare(cmp)                          \
    do {                                                                  \
        for (size_t i = 0; i < size; ++i) {                               \
            auto offset = i;                                              \
            if constexpr (filter_type == FilterType::random) {            \
                offset = (offsets) ? offsets[i] : i;                      \
            }                                                             \
            if (valid_data && !valid_data[offset]) {                      \
                res[i] = false;                                           \
                valid_res[i] = false;                                     \
                continue;                                                 \
            }                                                             \
            if (!HasArrayElementAt(data[offset], index)) {                \
                res[i] = false;                                           \
                valid_res[i] = false;                                     \
                continue;                                                 \
            }                                                             \
            const int64_t lhs_i64 =                                       \
                data[offset].template get_data_unchecked<int64_t>(index); \
            res[i] = (cmp);                                               \
        }                                                                 \
    } while (false)

    if (is_nested_array_field_) {
        ThrowInfo(ErrorCode::Unsupported,
                  "nested ARRAY field {} does not support element "
                  "arithmetic",
                  field_id_.get());
    }
    const int64_t rhs_i64 =
        IsBitwiseArithOp(arith_type) ? expr_->right_operand_.int64_val() : 0;
    auto make_sub_batch = [&]<typename ArrayType>() {
        return [ op_type, arith_type,
                 rhs_i64 ]<FilterType filter_type = FilterType::sequential>(
            const ArrayType* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            ValueType val,
            ValueType right_operand,
            int index) {
            AssertInfo(index >= 0,
                       "array arithmetic predicate requires nested path");
            // If data is nullptr, this chunk was skipped by SkipIndex.
            // Nothing to do here since the caller has already handled valid_res.
            if (data == nullptr) {
                return;
            }
            switch (op_type) {
                case proto::plan::OpType::Equal: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(
                                value + right_operand == val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(
                                value - right_operand == val);

                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(
                                value * right_operand == val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) == val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) == val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                case proto::plan::OpType::NotEqual: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(
                                value + right_operand != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(
                                value - right_operand != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(
                                value * right_operand != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) != val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) != val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                case proto::plan::OpType::GreaterThan: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(value + right_operand >
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(value - right_operand >
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(value * right_operand >
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) > val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) > val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                case proto::plan::OpType::GreaterEqual: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(
                                value + right_operand >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(
                                value - right_operand >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(
                                value * right_operand >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) >= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) >= val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                case proto::plan::OpType::LessThan: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(value + right_operand <
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(value - right_operand <
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(value * right_operand <
                                                         val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) < val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) < val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                case proto::plan::OpType::LessEqual: {
                    switch (arith_type) {
                        case proto::plan::ArithOpType::Add: {
                            BinaryArithRangeArrayCompare(
                                value + right_operand <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Sub: {
                            BinaryArithRangeArrayCompare(
                                value - right_operand <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mul: {
                            BinaryArithRangeArrayCompare(
                                value * right_operand <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Div: {
                            BinaryArithRangeArrayCompare(
                                safe_div(value, right_operand) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Mod: {
                            BinaryArithRangeArrayCompare(
                                safe_mod(value, right_operand) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitAnd: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 & rhs_i64) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitOr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 | rhs_i64) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::BitXor: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 ^ rhs_i64) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shl: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 << rhs_i64) <= val);
                            break;
                        }
                        case proto::plan::ArithOpType::Shr: {
                            BinaryArithRangeArrayBitwiseCompare(
                                (lhs_i64 >> rhs_i64) <= val);
                            break;
                        }
                        default:
                            ThrowInfo(
                                UnexpectedError,
                                fmt::format("unsupported arith type for binary "
                                            "arithmetic eval expr: {}",
                                            arith_type));
                    }
                    break;
                }
                default:
                    ThrowInfo(UnexpectedError,
                              "unsupported operator type for binary "
                              "arithmetic eval expr: {}",
                              op_type);
            }
        };
    };

    int64_t processed_size = ProcessArrayRows(
        make_sub_batch, input, res, valid_res, value, right_operand, index);
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename ArrayType, typename ValueType, bool ElementLevel>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecArrayLength(OffsetVector* input) {
    if (expr_->arith_op_type_ != proto::plan::ArithOpType::ArrayLength) {
        ThrowInfo(UnexpectedError,
                  "unsupported arith type for ARRAY length expression: {}",
                  expr_->arith_op_type_);
    }
    AssertInfo(expr_->column_.element_level_ == ElementLevel,
               "ARRAY length element-level mismatch: plan={}, executor={}",
               expr_->column_.element_level_,
               ElementLevel);
    // array_length(s[i][tags]): the length of struct element i's inner Array.
    int nested_index = kWholeArrayOperand;
    if constexpr (std::is_same_v<ArrayType, ArrayValueView>) {
        if (!ElementLevel && IsNestedArrayElementOperand()) {
            nested_index = ParseArraySubscript(expr_->column_.nested_path_);
        } else {
            AssertInfo(
                expr_->column_.nested_path_.empty(),
                "recursive ARRAY length does not support nested path now");
        }
    }

    auto next_batch_size = GetNextRealBatchSize(input, ElementLevel);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;
    if (auto res =
            AdvanceEmptyElementBatch(input, ElementLevel, real_batch_size)) {
        return res;
    }

    if (!arg_inited_) {
        value_arg_.SetValue<ValueType>(expr_->value_);
        arg_inited_ = true;
    }

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    auto op_type = expr_->op_type_;
    auto value = value_arg_.GetValue<ValueType>();

    auto compare_length = [op_type, value](int64_t length) {
        switch (op_type) {
            case proto::plan::OpType::Equal:
                return length == value;
            case proto::plan::OpType::NotEqual:
                return length != value;
            case proto::plan::OpType::GreaterThan:
                return length > value;
            case proto::plan::OpType::GreaterEqual:
                return length >= value;
            case proto::plan::OpType::LessThan:
                return length < value;
            case proto::plan::OpType::LessEqual:
                return length <= value;
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported operator type for ARRAY length "
                          "expression: {}",
                          op_type);
        }
        return false;
    };

    if constexpr (!ElementLevel) {
        if (UsesColumnArrayLengths()) {
            using Rows = ColumnInterface::ArrayLengthRows;
            const Rows rows =
                has_offset_input_
                    ? Rows{OffsetView::From(input->data(), real_batch_size)}
                    : Rows{ColumnInterface::RowRange{current_data_global_pos_,
                                                     real_batch_size}};
            const auto compare = MakeArrayLengthCompare(op_type, value);
            int64_t done = 0;
            array_length_column_->ReadArrayLengths(
                op_ctx_,
                rows,
                [&](const ColumnInterface::ArrayLengthBatch& batch) {
                    AssertInfo(batch.out_pos == done && batch.size >= 0 &&
                                   batch.size <= real_batch_size - done,
                               "ARRAY length batch [{}, +{}) after {} of {}",
                               batch.out_pos,
                               batch.size,
                               done,
                               real_batch_size);
                    compare.Apply(batch, res, valid_res);
                    done += batch.size;
                });
            AssertInfo(done == real_batch_size,
                       "incomplete ARRAY length result");
            if (!has_offset_input_)
                MoveCursorForData();
            return res_vec;
        }
    }

    if constexpr (!ElementLevel && std::is_same_v<ArrayType, VectorArrayView>) {
        if (CaptureDataScanResources().first == nullptr) {
            if (auto struct_offsets = GetStructElementOffsets(field_id_)) {
                if (is_nullable_) {
                    if (struct_offsets->HasRowValidity()) {
                        for (int64_t i = 0; i < real_batch_size; ++i) {
                            const int64_t row_id =
                                has_offset_input_
                                    ? (*input)[i]
                                    : (current_data_global_pos_ + i);
                            if (!struct_offsets->IsRowValid(row_id)) {
                                valid_res[i] = false;
                            }
                        }
                    } else if (has_offset_input_) {
                        std::vector<int64_t> row_ids(input->begin(),
                                                     input->end());
                        segment_->ApplyFieldValidDataByOffsets(op_ctx_,
                                                               field_id_,
                                                               row_ids.data(),
                                                               real_batch_size,
                                                               valid_res);
                    } else {
                        segment_->ApplyFieldValidDataByRange(
                            op_ctx_,
                            field_id_,
                            current_data_global_pos_,
                            real_batch_size,
                            valid_res);
                    }
                }
                if (has_offset_input_) {
                    std::vector<std::pair<int32_t, int32_t>> ranges(
                        real_batch_size);
                    struct_offsets->CopyRowElementRanges(
                        input->data(), real_batch_size, ranges.data());
                    for (int64_t i = 0; i < real_batch_size; ++i) {
                        if (!valid_res[i]) {
                            continue;
                        }
                        res[i] = compare_length(
                            static_cast<int64_t>(ranges[i].second) -
                            static_cast<int64_t>(ranges[i].first));
                    }
                } else {
                    std::vector<int32_t> starts(real_batch_size + 1);
                    struct_offsets->CopyRowElementStarts(
                        current_data_global_pos_,
                        real_batch_size,
                        starts.data());
                    for (int64_t i = 0; i < real_batch_size; ++i) {
                        if (!valid_res[i]) {
                            continue;
                        }
                        res[i] =
                            compare_length(static_cast<int64_t>(starts[i + 1]) -
                                           static_cast<int64_t>(starts[i]));
                    }
                    MoveCursorForData();
                }
                return res_vec;
            }

            // Standalone VECTOR_ARRAY whose raw column was skipped because the
            // vector index holds raw data: query embedding-list offsets from
            // the vector reader.
            std::vector<int64_t> row_ids(real_batch_size);
            if (has_offset_input_) {
                for (int64_t i = 0; i < real_batch_size; ++i) {
                    row_ids[i] = (*input)[i];
                }
            } else {
                for (int64_t i = 0; i < real_batch_size; ++i) {
                    row_ids[i] = current_data_global_pos_ + i;
                }
            }
            if (is_nullable_) {
                if (has_offset_input_) {
                    segment_->ApplyFieldValidDataByOffsets(op_ctx_,
                                                           field_id_,
                                                           row_ids.data(),
                                                           real_batch_size,
                                                           valid_res);
                } else {
                    segment_->ApplyFieldValidDataByRange(
                        op_ctx_,
                        field_id_,
                        current_data_global_pos_,
                        real_batch_size,
                        valid_res);
                }
            }
            std::vector<int64_t> valid_ids;
            std::vector<int64_t> valid_positions;
            valid_ids.reserve(real_batch_size);
            valid_positions.reserve(real_batch_size);
            for (int64_t i = 0; i < real_batch_size; ++i) {
                if (valid_res[i]) {
                    valid_ids.push_back(row_ids[i]);
                    valid_positions.push_back(i);
                }
            }
            if (!valid_ids.empty()) {
                std::optional<segcore::IndexKey> vec_key;
                for (const auto& reg :
                     segment_->IndexRegistrations(field_id_)) {
                    if (reg.kind == segcore::IndexKind::Vector) {
                        vec_key = reg.key;
                        break;
                    }
                }
                AssertInfo(vec_key.has_value(),
                           "VECTOR_ARRAY field {} has neither raw column nor "
                           "vector index",
                           field_id_.get());
                auto reader_base =
                    segment_->CreateIndexReader(op_ctx_, *vec_key);
                auto* vec_reader = dynamic_cast<const index::IVectorReader*>(
                    reader_base.get());
                AssertInfo(vec_reader != nullptr && vec_reader->HasRawData(),
                           "VECTOR_ARRAY index reader for field {} does not "
                           "provide raw data",
                           field_id_.get());
                auto ids_ds = GenIdsDataset(
                    static_cast<int64_t>(valid_ids.size()), valid_ids.data());
                auto [_, offsets] =
                    vec_reader->GetEmbListByIds(ids_ds, vec_reader->Metric());
                AssertInfo(offsets.size() == valid_ids.size() + 1,
                           "GetEmbListByIds returned invalid offsets size {}, "
                           "expected {}",
                           offsets.size(),
                           valid_ids.size() + 1);
                for (size_t j = 0; j < valid_ids.size(); ++j) {
                    res[valid_positions[j]] = compare_length(
                        static_cast<int64_t>(offsets[j + 1] - offsets[j]));
                }
            }
            if (!has_offset_input_) {
                MoveCursorForData();
            }
            return res_vec;
        }
    }

    auto execute_sub_batch =
        [ compare_length,
          nested_index ]<FilterType filter_type = FilterType::sequential>(
            const ArrayType* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res) {
        if (data == nullptr) {
            return;
        }
        for (size_t i = 0; i < size; ++i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                continue;
            }
            if constexpr (std::is_same_v<ArrayType, ArrayValueView>) {
                if (nested_index >= 0) {
                    auto inner =
                        NestedArrayElementAt(data[offset], nested_index);
                    if (!inner.has_value()) {
                        res[i] = valid_res[i] = false;
                        continue;
                    }
                    res[i] =
                        compare_length(static_cast<int64_t>(inner->size()));
                    continue;
                }
            }
            res[i] = compare_length(
                static_cast<int64_t>(GetArrayRowSize(data[offset])));
        }
    };

    int64_t processed_size = 0;
    if (has_offset_input_) {
        if constexpr (ElementLevel) {
            processed_size = ProcessElementLevelByOffsets<ArrayType>(
                execute_sub_batch, std::nullptr_t{}, input, res, valid_res);
        } else {
            processed_size = ProcessDataByOffsets<ArrayType>(
                execute_sub_batch, std::nullptr_t{}, input, res, valid_res);
        }
    } else {
        if constexpr (ElementLevel) {
            processed_size = ProcessElementLevelByScan<ArrayType>(
                execute_sub_batch, std::nullptr_t{}, res, valid_res);
        } else {
            processed_size = ProcessDataByScan<ArrayType>(
                execute_sub_batch, std::nullptr_t{}, res, valid_res);
        }
    }

    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

bool
PhyBinaryArithOpEvalRangeExpr::UsesColumnArrayLengths() const {
    if (!use_column_array_lengths_) {
        const auto& column = expr_->column_;
        if (expr_->arith_op_type_ == proto::plan::ArithOpType::ArrayLength &&
            column.data_type_ == DataType::ARRAY && !column.element_level_ &&
            column.nested_path_.empty()) {
            array_length_column_ = CaptureDataScanResources().first;
        }
        use_column_array_lengths_ = array_length_column_ != nullptr;
    }
    return *use_column_array_lengths_;
}

template <typename T>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImpl(OffsetVector* input) {
    if (exec_path_ == ExprExecPath::ScalarIndex) {
        return ExecRangeVisitorImplForIndex<T>(input);
    } else {
        return ExecRangeVisitorImplForData<T>(input);
    }
}

template <typename T>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImplForIndex(
    OffsetVector* input) {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisionType;
    auto next_batch_size =
        GetNextRealBatchSize(input, expr_->column_.element_level_);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;
    if (auto res = AdvanceEmptyElementBatch(
            input, expr_->column_.element_level_, real_batch_size)) {
        return res;
    }
    if (!arg_inited_) {
        value_arg_.SetValue<HighPrecisionType>(expr_->value_);
        right_operand_arg_.SetValue<HighPrecisionType>(expr_->right_operand_);
        arg_inited_ = true;
    }

    auto value = value_arg_.GetValue<HighPrecisionType>();
    auto right_operand = right_operand_arg_.GetValue<HighPrecisionType>();
    auto op_type = expr_->op_type_;
    auto arith_type = expr_->arith_op_type_;

    auto execute_sub_batch =
        [ op_type,
          arith_type ]<FilterType filter_type = FilterType::sequential>(
            const index::IScalarValueReader<T>* index_ptr,
            size_t sub_batch_size,
            HighPrecisionType value,
            HighPrecisionType right_operand,
            const int32_t* offsets = nullptr) {
        TargetBitmap res;
        switch (op_type) {
            case proto::plan::OpType::Equal: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::Equal,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::NotEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::NotEqual,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterThan,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::GreaterEqual,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessThan,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Add,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Sub,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Mul,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Div,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Mod,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::BitAnd,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::BitOr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::BitXor,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Shl,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpIndexFunc<T,
                                         proto::plan::OpType::LessEqual,
                                         proto::plan::ArithOpType::Shr,
                                         filter_type>
                            func;
                        res = std::move(func(index_ptr,
                                             sub_batch_size,
                                             value,
                                             right_operand,
                                             offsets));
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported operator type for binary "
                          "arithmetic eval expr: {}",
                          op_type);
        }
        return res;
    };
    if (has_offset_input_) {
        auto res = ProcessValueIndexByOffsets<T>(
            execute_sub_batch, input, value, right_operand);

        AssertInfo(res->size() == real_batch_size,
                   "internal error: expr processed rows {} not equal "
                   "expect batch size {}",
                   res->size(),
                   real_batch_size);
        return res;
    } else {
        auto res =
            ProcessValueIndex<T>(execute_sub_batch, value, right_operand);
        AssertInfo(res->size() == real_batch_size,
                   "internal error: expr processed rows {} not equal "
                   "expect batch size {}",
                   res->size(),
                   real_batch_size);
        return res;
    }
}

template <typename T>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImplForData(
    OffsetVector* input) {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisionType;

    auto next_batch_size =
        GetNextRealBatchSize(input, expr_->column_.element_level_);
    if (!next_batch_size.has_value()) {
        return nullptr;
    }
    auto real_batch_size = *next_batch_size;
    if (auto res = AdvanceEmptyElementBatch(
            input, expr_->column_.element_level_, real_batch_size)) {
        return res;
    }

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    if (!arg_inited_) {
        value_arg_.SetValue<HighPrecisionType>(expr_->value_);
        right_operand_arg_.SetValue<HighPrecisionType>(expr_->right_operand_);
        arg_inited_ = true;
    }

    auto value = value_arg_.GetValue<HighPrecisionType>();
    auto right_operand = right_operand_arg_.GetValue<HighPrecisionType>();
    auto op_type = expr_->op_type_;
    auto arith_type = expr_->arith_op_type_;

    auto execute_sub_batch =
        [ op_type,
          arith_type ]<FilterType filter_type = FilterType::sequential>(
            const T* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            HighPrecisionType value,
            HighPrecisionType right_operand) {
        // If data is nullptr, this chunk was skipped by SkipIndex.
        // Nothing to do here since the caller has already handled valid_res.
        if (data == nullptr) {
            return;
        }
        switch (op_type) {
            case proto::plan::OpType::Equal: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::Equal,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::NotEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::NotEqual,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterThan,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::GreaterEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::GreaterEqual,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessThan: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessThan,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            case proto::plan::OpType::LessEqual: {
                switch (arith_type) {
                    case proto::plan::ArithOpType::Add: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Add,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Sub: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Sub,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mul: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Mul,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Div: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Div,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Mod: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Mod,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitAnd: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::BitAnd,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitOr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::BitOr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::BitXor: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::BitXor,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shl: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Shl,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    case proto::plan::ArithOpType::Shr: {
                        ArithOpElementFunc<T,
                                           proto::plan::OpType::LessEqual,
                                           proto::plan::ArithOpType::Shr,
                                           filter_type>
                            func;
                        func(data, size, value, right_operand, res, offsets);
                        break;
                    }
                    default:
                        ThrowInfo(
                            UnexpectedError,
                            fmt::format("unsupported arith type for binary "
                                        "arithmetic eval expr: {}",
                                        arith_type));
                }
                break;
            }
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported operator type for binary "
                          "arithmetic eval expr: {}",
                          op_type);
        }
        // there is a batch operation in ArithOpElementFunc,
        // so not divide data again for the reason that it may reduce performance if the null distribution is scattered
        // but to mask res with valid_data after the batch operation.
        if constexpr (filter_type == FilterType::sequential) {
            // contiguous rows: reuse the vectorized shared helper
            ApplyValidMask(valid_data, res, valid_res, size);
        } else if (valid_data) {
            // scattered by offsets: gather, keep the per-row loop
            for (int i = 0; i < size; i++) {
                auto offset = (offsets) ? offsets[i] : i;
                if (!valid_data[offset]) {
                    res[i] = valid_res[i] = false;
                }
            }
        }
    };

    // Do not invert arithmetic predicates into a source-field range. Integer
    // wraparound/truncation and operation-specific edge cases make that
    // transformation unsafe in general; an empty callback conservatively
    // disables chunk pruning for this expression family.
    SkipPredicate skip_index_func;

    int64_t processed_size;
    if (has_offset_input_) {
        if (expr_->column_.element_level_) {
            // For element-level filtering with offset input
            processed_size = ProcessElementLevelByOffsets<T>(execute_sub_batch,
                                                             skip_index_func,
                                                             input,
                                                             res,
                                                             valid_res,
                                                             value,
                                                             right_operand);
        } else {
            processed_size = ProcessDataByOffsets<T>(execute_sub_batch,
                                                     skip_index_func,
                                                     input,
                                                     res,
                                                     valid_res,
                                                     value,
                                                     right_operand);
        }
    } else {
        if (expr_->column_.element_level_) {
            // For element-level filtering without offset input (brute force)
            processed_size = ProcessElementLevelByScan<T>(execute_sub_batch,
                                                          skip_index_func,
                                                          res,
                                                          valid_res,
                                                          value,
                                                          right_operand);
        } else {
            processed_size = ProcessDataByScan<T>(execute_sub_batch,
                                                  skip_index_func,
                                                  res,
                                                  valid_res,
                                                  value,
                                                  right_operand);
        }
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImpl<int64_t>(
    OffsetVector*);  // add this for macos

}  //namespace exec
}  // namespace milvus

#undef BinaryArithRangeJSONCompare
#undef BinaryArithRangeJONCompareArrayLength
#undef BinaryArithRangeArrayCompare
