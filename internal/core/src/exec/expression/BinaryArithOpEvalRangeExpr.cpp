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
#include <cstdint>
#include <string_view>
#include <variant>
#include <vector>

#include "common/Array.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/Tracer.h"
#include "common/VectorArray.h"
#include "exec/expression/Expr.h"
#include "exec/expression/JsonNumberComparison.h"
#include "exec/expression/Utils.h"
#include "fmt/core.h"
#include "opentelemetry/trace/span.h"

namespace milvus {
class SkipIndex;

namespace exec {

void
PhyBinaryArithOpEvalRangeExpr::Eval(EvalCtx& context, VectorPtr& result) {
    WaitPrefetch();
    tracer::AutoSpan span(
        "PhyBinaryArithOpEvalRangeExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("data_type", static_cast<int>(expr_->column_.data_type_));
    span.SetAttribute("op_type", static_cast<int>(expr_->op_type_));

    auto input = context.get_offset_input();
    SetHasOffsetInput((input != nullptr));
    const auto candidates = SelectiveBitmapInput(context.get_bitmap_input());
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
            result = ExecRangeVisitorImpl<bool>(input, candidates);
            break;
        }
        case DataType::INT8: {
            result = ExecRangeVisitorImpl<int8_t>(input, candidates);
            break;
        }
        case DataType::INT16: {
            result = ExecRangeVisitorImpl<int16_t>(input, candidates);
            break;
        }
        case DataType::INT32: {
            result = ExecRangeVisitorImpl<int32_t>(input, candidates);
            break;
        }
        case DataType::INT64: {
            result = ExecRangeVisitorImpl<int64_t>(input, candidates);
            break;
        }
        case DataType::FLOAT: {
            result = ExecRangeVisitorImpl<float>(input, candidates);
            break;
        }
        case DataType::DOUBLE: {
            result = ExecRangeVisitorImpl<double>(input, candidates);
            break;
        }
        case DataType::JSON: {
            auto value_type = expr_->value_.val_case();
            switch (value_type) {
                case proto::plan::GenericValue::ValCase::kBoolVal: {
                    result =
                        ExecRangeVisitorImplForJson<bool>(input, candidates);
                    break;
                }
                case proto::plan::GenericValue::ValCase::kInt64Val: {
                    result =
                        ExecRangeVisitorImplForJson<int64_t>(input, candidates);
                    break;
                }
                case proto::plan::GenericValue::ValCase::kFloatVal: {
                    result =
                        ExecRangeVisitorImplForJson<double>(input, candidates);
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
    OffsetVector* input, const TargetBitmapView& candidates) {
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
            if (excluded(i)) {                                          \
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
            if (excluded(i)) {                                         \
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
            if (excluded(i)) {                                 \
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
    // The raw-data readers call the callback for every position of the batch,
    // in batch order, so processed_cursor indexes `candidates` both for
    // sequential chunks and for offset input.
    const bool has_candidates = !candidates.empty();
    int64_t processed_cursor = 0;
    auto execute_sub_batch =
        [
            op_type,
            arith_type,
            rhs_i64,
            has_candidates,
            &candidates,
            &processed_cursor
        ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            ValueType val,
            ValueType right_operand,
            const std::string& pointer) {
        // A null data pointer covers rows that the reader skipped; it has
        // already handled their valid_res.
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        // Rows outside bitmap_input keep their initial result.
        const auto excluded = [&](size_t i) {
            return has_candidates && !candidates[processed_cursor + i];
        };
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
        processed_cursor += size;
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
        processed_size = ProcessDataChunks<milvus::Json>(execute_sub_batch,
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

    if constexpr (std::is_same_v<ArrayType, ArrayView> && !ElementLevel) {
        if (UseArrayChunkLengths()) {
            return ExecArrayLengthFromChunks<ValueType>(input, real_batch_size);
        }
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
            processed_size = ProcessDataChunksForElementLevel<ArrayType>(
                execute_sub_batch, std::nullptr_t{}, res, valid_res);
        } else {
            processed_size = ProcessDataChunks<ArrayType>(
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
PhyBinaryArithOpEvalRangeExpr::UseArrayChunkLengths() const {
    if (use_array_chunk_lengths_.has_value()) {
        return *use_array_chunk_lengths_;
    }
    const auto& column = expr_->column_;
    bool use = expr_->arith_op_type_ == proto::plan::ArithOpType::ArrayLength &&
               column.data_type_ == DataType::ARRAY &&
               column.element_type_ != DataType::ARRAY &&
               !column.element_level_ && column.nested_path_.empty() &&
               segment_->type() == SegmentType::Sealed &&
               // Native-list ARRAY columns are ColumnarArrayChunk, which has
               // no per-row (offset, length) table; they keep the view path.
               !is_native_list_array_;
    if (use) {
        // Plain and struct-member ARRAY columns on sealed segments are made
        // of ArrayChunk (see ChunkedArrayColumn / ProxyChunkColumn
        // ArrayViews); keep the column for the chunk loop.
        auto self = const_cast<PhyBinaryArithOpEvalRangeExpr*>(this);
        self->array_length_column_ =
            snapshot_ ? snapshot_->GetDataScanResources(field_id_)
                      : segment_->GetChunkedColumn(field_id_);
        use = array_length_column_ != nullptr;
    }
    use_array_chunk_lengths_ = use;
    return use;
}

template <typename ValueType>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecArrayLengthFromChunks(
    OffsetVector* input, int64_t real_batch_size) {
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);
    const auto value = value_arg_.GetValue<ValueType>();
    const auto& column = *array_length_column_;

    // Offset input: the operator is fixed per expression, so select the
    // comparison once and run a tight loop over the `count` rows of one chunk
    // named by `row_in_chunk`.
    auto fill = [&](const ArrayChunk& chunk,
                    auto&& row_in_chunk,
                    int64_t out_start,
                    int64_t count) {
        auto run = [&](auto cmp) {
            for (int64_t i = 0; i < count; ++i) {
                const auto row = row_in_chunk(i);
                if (!chunk.isValid(row)) {
                    res[out_start + i] = false;
                    valid_res[out_start + i] = false;
                    continue;
                }
                if (cmp(static_cast<int64_t>(chunk.LengthAt(row)))) {
                    res[out_start + i] = true;
                }
            }
        };
        switch (expr_->op_type_) {
            case proto::plan::OpType::Equal:
                run([value](int64_t len) { return len == value; });
                break;
            case proto::plan::OpType::NotEqual:
                run([value](int64_t len) { return len != value; });
                break;
            case proto::plan::OpType::GreaterThan:
                run([value](int64_t len) { return len > value; });
                break;
            case proto::plan::OpType::GreaterEqual:
                run([value](int64_t len) { return len >= value; });
                break;
            case proto::plan::OpType::LessThan:
                run([value](int64_t len) { return len < value; });
                break;
            case proto::plan::OpType::LessEqual:
                run([value](int64_t len) { return len <= value; });
                break;
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported operator type for ARRAY length "
                          "expression: {}",
                          expr_->op_type_);
        }
    };

    if (has_offset_input_) {
        // Offset input (iterative filter): arbitrary rows; pin each chunk
        // once per run of rows that fall into it.
        std::vector<int64_t> rows(input->begin(), input->end());
        auto [cids, offsets_in_chunk] =
            column.GetChunkIDsByOffsets(rows.data(), real_batch_size);
        int64_t i = 0;
        while (i < real_batch_size) {
            int64_t j = i + 1;
            while (j < real_batch_size && cids[j] == cids[i]) {
                ++j;
            }
            auto pw = column.GetChunk(op_ctx_, cids[i]);
            const auto& chunk = *static_cast<const ArrayChunk*>(pw.get());
            fill(
                chunk,
                [&, i](int64_t k) { return offsets_in_chunk[i + k]; },
                i,
                j - i);
            i = j;
        }
        return res_vec;
    }

    // Sequential batch starting at the data cursor; one chunk at a time.
    // The lengths of up to kLengthRun rows are copied into `lengths` and
    // compared at once with the vectorized kernel; then the NULL rows of the
    // chunk range are cleared in the result and the validity. A length is a
    // uint32, which converts exactly to int64 and to double, so the kernel
    // compares the same values with the same operator as the row loop above.
    bitset::CompareOpType cmp_op;
    switch (expr_->op_type_) {
        case proto::plan::OpType::Equal:
            cmp_op = bitset::CompareOpType::EQ;
            break;
        case proto::plan::OpType::NotEqual:
            cmp_op = bitset::CompareOpType::NE;
            break;
        case proto::plan::OpType::GreaterThan:
            cmp_op = bitset::CompareOpType::GT;
            break;
        case proto::plan::OpType::GreaterEqual:
            cmp_op = bitset::CompareOpType::GE;
            break;
        case proto::plan::OpType::LessThan:
            cmp_op = bitset::CompareOpType::LT;
            break;
        case proto::plan::OpType::LessEqual:
            cmp_op = bitset::CompareOpType::LE;
            break;
        default:
            ThrowInfo(UnexpectedError,
                      "unsupported operator type for ARRAY length "
                      "expression: {}",
                      expr_->op_type_);
    }
    constexpr int64_t kLengthRun = 1024;
    std::vector<ValueType> lengths(std::min(real_batch_size, kLengthRun));
    int64_t done = 0;
    while (done < real_batch_size) {
        auto [cid, first] =
            column.GetChunkIDByOffset(current_data_global_pos_ + done);
        auto pw = column.GetChunk(op_ctx_, cid);
        const auto& chunk = *static_cast<const ArrayChunk*>(pw.get());
        const int64_t count =
            std::min<int64_t>(chunk.RowNums() - first, real_batch_size - done);
        AssertInfo(count > 0,
                   "empty chunk range at row {}",
                   current_data_global_pos_ + done);
        for (int64_t k = 0; k < count; k += kLengthRun) {
            const auto n = std::min(count - k, kLengthRun);
            chunk.CopyLengths(first + k, n, lengths.data());
            res.view(done + k, n)
                .inplace_compare_val(lengths.data(), n, value, cmp_op);
        }
        chunk.ApplyValidityMask(first, count, res.view(done, count));
        chunk.ApplyValidityMask(first, count, valid_res.view(done, count));
        done += count;
    }
    MoveCursorForData();
    return res_vec;
}

template <typename T>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImpl(
    OffsetVector* input, const TargetBitmapView& candidates) {
    if (exec_path_ == ExprExecPath::ScalarIndex) {
        return ExecRangeVisitorImplForIndex<T>(input, candidates);
    } else {
        return ExecRangeVisitorImplForData<T>(input);
    }
}

template <typename T>
VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImplForIndex(
    OffsetVector* input, const TargetBitmapView& candidates) {
    using Index = index::ScalarIndex<T>;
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
    auto sub_batch_size = has_offset_input_ ? input->size() : size_per_chunk_;
    // ProcessIndexChunks evaluates every segment row once for all batches, so
    // only an offset batch shares the mask's coordinates.
    const TargetBitmapView* offset_candidates =
        has_offset_input_ && !candidates.empty() ? &candidates : nullptr;
    AssertInfo(offset_candidates == nullptr ||
                   candidates.size() == static_cast<size_t>(real_batch_size),
               "bitmap input size {} does not match offset batch size {}",
               candidates.size(),
               real_batch_size);

    auto execute_sub_batch =
        [ op_type, arith_type, sub_batch_size,
          offset_candidates ]<FilterType filter_type = FilterType::sequential>(
            Index * index_ptr,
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
                                             offsets,
                                             offset_candidates));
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
        auto res = ProcessIndexChunksByOffsets<T>(
            execute_sub_batch, input, value, right_operand);

        AssertInfo(res->size() == real_batch_size,
                   "internal error: expr processed rows {} not equal "
                   "expect batch size {}",
                   res->size(),
                   real_batch_size);
        return res;
    } else {
        auto res =
            ProcessIndexChunks<T>(execute_sub_batch, value, right_operand);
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

    auto skip_index_func =
        [op_ctx = op_ctx_, op_type, arith_type, value, right_operand](
            const SkipIndex& skip_index, FieldId field_id, int64_t chunk_id) {
            return skip_index.CanSkipBinaryArithRange<T>(op_ctx,
                                                         field_id,
                                                         chunk_id,
                                                         op_type,
                                                         arith_type,
                                                         value,
                                                         right_operand);
        };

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
            processed_size =
                ProcessDataChunksForElementLevel<T>(execute_sub_batch,
                                                    skip_index_func,
                                                    res,
                                                    valid_res,
                                                    value,
                                                    right_operand);
        } else {
            processed_size = ProcessDataChunks<T>(execute_sub_batch,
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

void
PhyBinaryArithOpEvalRangeExpr::PrefetchRawData() {
    auto datatype = expr_->column_.data_type_;
    if (expr_->column_.element_level_) {
        datatype = expr_->column_.element_type_;
    }
    if (IsBitwiseArithOp(expr_->arith_op_type_)) {
        if (!IsIntegerDataTypeForBitwise(datatype) ||
            expr_->right_operand_.val_case() !=
                proto::plan::GenericValue::ValCase::kInt64Val ||
            expr_->value_.val_case() !=
                proto::plan::GenericValue::ValCase::kInt64Val) {
            return;
        }
    }

    switch (datatype) {
        case DataType::BOOL: {
            PrefetchRawData<bool>();
            break;
        }
        case DataType::INT8: {
            PrefetchRawData<int8_t>();
            break;
        }
        case DataType::INT16: {
            PrefetchRawData<int16_t>();
            break;
        }
        case DataType::INT32: {
            PrefetchRawData<int32_t>();
            break;
        }
        case DataType::INT64: {
            PrefetchRawData<int64_t>();
            break;
        }
        case DataType::FLOAT: {
            PrefetchRawData<float>();
            break;
        }
        case DataType::DOUBLE: {
            PrefetchRawData<double>();
            break;
        }
        default: {
            SegmentExpr::PrefetchRawData(expr_->column_.field_id_);
            break;
        }
    }
}

template <typename T>
void
PhyBinaryArithOpEvalRangeExpr::PrefetchRawData() {
    using H =
        std::conditional_t<std::is_integral_v<T> && !std::is_same_v<bool, T>,
                           int64_t,
                           T>;
    auto skip_index = GetSkipIndex();
    auto value = GetValueWithCastNumber<H>(expr_->value_);
    auto right_value = GetValueWithCastNumber<H>(expr_->right_operand_);

    std::vector<int64_t> chunks_may_hit;
    for (size_t i = RawDataPrefetchStartChunk(); i < num_data_chunk_; ++i) {
        auto skip =
            skip_index->CanSkipBinaryArithRange<T>(field_id_,
                                                   i,
                                                   expr_->op_type_,
                                                   expr_->arith_op_type_,
                                                   value,
                                                   right_value);
        if (!skip) {
            chunks_may_hit.push_back(i);
        }
    }
    PrefetchChunks(field_id_, chunks_may_hit);
}

template VectorPtr
PhyBinaryArithOpEvalRangeExpr::ExecRangeVisitorImpl<int64_t>(
    OffsetVector*, const TargetBitmapView&);  // add this for macos

}  //namespace exec
}  // namespace milvus

#undef BinaryArithRangeJSONCompare
#undef BinaryArithRangeJONCompareArrayLength
#undef BinaryArithRangeArrayCompare
