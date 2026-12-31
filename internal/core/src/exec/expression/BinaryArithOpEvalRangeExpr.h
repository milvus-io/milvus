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

#pragma once

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <vector>
#include <fmt/core.h>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Vector.h"
#include "exec/expression/Expr.h"
#include "segcore/SegmentInterface.h"
#include "exec/expression/Element.h"

namespace milvus {

namespace exec {

namespace {

template <typename T, typename U>
decltype(auto)
safe_mod(T a, U b) {
    if (b == 0) {
        ThrowInfo(ErrorCode::ExprInvalid,
                  "modulus by zero in arithmetic expression");
    }
    if constexpr (std::is_floating_point_v<T> || std::is_floating_point_v<U>) {
        return std::fmod(a, b);
    } else {
        // x % -1 is always 0, but INT64_MIN % -1 traps (SIGFPE) on x86.
        if (b == -1) {
            return decltype(a % b){0};
        }
        return a % b;
    }
}

// Integer division that rejects the one overflowing case (INT64_MIN / -1)
// instead of trapping (SIGFPE) or wrapping. The caller checks b != 0.
template <typename T, typename U>
decltype(auto)
safe_div(T a, U b) {
    using R = decltype(a / b);
    if constexpr (std::is_integral_v<R> && std::is_signed_v<R>) {
        if (b == -1) {
            if (static_cast<R>(a) == std::numeric_limits<R>::min()) {
                ThrowInfo(ErrorCode::ExprInvalid,
                          "integer overflow in arithmetic expression: {} / -1",
                          a);
            }
            return static_cast<R>(-static_cast<R>(a));
        }
    }
    return a / b;
}

template <typename V>
inline bool
TryConvertToInt64ForBitwise(V value, int64_t& out) {
    if constexpr (std::is_same_v<V, bool>) {
        return false;
    } else if constexpr (std::is_floating_point_v<V>) {
        // -2^63 (-0x1p63) is exact INT64_MIN in IEEE-754 double, whereas +2^63
        // (+0x1p63) exceeds INT64_MAX (double(INT64_MAX) rounds up to +2^63).
        constexpr double kMinInt64AsDouble = -9223372036854775808.0;
        constexpr double kMaxInt64ExclusiveAsDouble = 9223372036854775808.0;
        const double d = static_cast<double>(value);
        if (!std::isfinite(d) || d < kMinInt64AsDouble ||
            d >= kMaxInt64ExclusiveAsDouble) {
            return false;
        }
        out = static_cast<int64_t>(d);
        return true;
    } else {
        out = static_cast<int64_t>(value);
        return true;
    }
}

constexpr bool
IsBitwiseArithOp(proto::plan::ArithOpType op) {
    return op == proto::plan::ArithOpType::BitAnd ||
           op == proto::plan::ArithOpType::BitOr ||
           op == proto::plan::ArithOpType::BitXor ||
           op == proto::plan::ArithOpType::Shl ||
           op == proto::plan::ArithOpType::Shr;
}

constexpr bool
IsIntegerDataTypeForBitwise(DataType dt) {
    return dt == DataType::INT8 || dt == DataType::INT16 ||
           dt == DataType::INT32 || dt == DataType::INT64;
}

inline int64_t
EvalInt64Bitwise(proto::plan::ArithOpType arith_op, int64_t lhs, int64_t rhs) {
    switch (arith_op) {
        case proto::plan::ArithOpType::BitAnd:
            return lhs & rhs;
        case proto::plan::ArithOpType::BitOr:
            return lhs | rhs;
        case proto::plan::ArithOpType::BitXor:
            return lhs ^ rhs;
        case proto::plan::ArithOpType::Shl:
            return lhs << rhs;
        case proto::plan::ArithOpType::Shr:
            return lhs >> rhs;
        default:
            ThrowInfo(UnexpectedError,
                      fmt::format("unsupported arith type:{} for bitwise op",
                                  arith_op));
    }
}

inline milvus::bitset::CompareOpType
ToBitsetCmpOp(proto::plan::OpType cmp_op) {
    switch (cmp_op) {
        case proto::plan::OpType::Equal:
            return milvus::bitset::CompareOpType::EQ;
        case proto::plan::OpType::NotEqual:
            return milvus::bitset::CompareOpType::NE;
        case proto::plan::OpType::GreaterThan:
            return milvus::bitset::CompareOpType::GT;
        case proto::plan::OpType::GreaterEqual:
            return milvus::bitset::CompareOpType::GE;
        case proto::plan::OpType::LessThan:
            return milvus::bitset::CompareOpType::LT;
        case proto::plan::OpType::LessEqual:
            return milvus::bitset::CompareOpType::LE;
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported cmp type:{} for ArithOpElementFunc",
                            cmp_op));
    }
}

inline milvus::bitset::ArithOpType
ToBitsetArithOp(proto::plan::ArithOpType arith_op) {
    switch (arith_op) {
        case proto::plan::ArithOpType::Add:
            return milvus::bitset::ArithOpType::Add;
        case proto::plan::ArithOpType::Sub:
            return milvus::bitset::ArithOpType::Sub;
        case proto::plan::ArithOpType::Mul:
            return milvus::bitset::ArithOpType::Mul;
        case proto::plan::ArithOpType::Div:
            return milvus::bitset::ArithOpType::Div;
        case proto::plan::ArithOpType::Mod:
            return milvus::bitset::ArithOpType::Mod;
        case proto::plan::ArithOpType::BitAnd:
            return milvus::bitset::ArithOpType::BitAnd;
        case proto::plan::ArithOpType::BitOr:
            return milvus::bitset::ArithOpType::BitOr;
        case proto::plan::ArithOpType::BitXor:
            return milvus::bitset::ArithOpType::BitXor;
        case proto::plan::ArithOpType::Shl:
            return milvus::bitset::ArithOpType::Shl;
        case proto::plan::ArithOpType::Shr:
            return milvus::bitset::ArithOpType::Shr;
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
    }
}

template <typename A, typename B>
inline bool
EvalArithCmp(proto::plan::OpType cmp_op, A lhs, B rhs) {
    switch (cmp_op) {
        case proto::plan::OpType::Equal:
            return lhs == rhs;
        case proto::plan::OpType::NotEqual:
            return lhs != rhs;
        case proto::plan::OpType::GreaterThan:
            return lhs > rhs;
        case proto::plan::OpType::GreaterEqual:
            return lhs >= rhs;
        case proto::plan::OpType::LessThan:
            return lhs < rhs;
        case proto::plan::OpType::LessEqual:
            return lhs <= rhs;
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported cmp type:{} for ArithOpElementFunc",
                            cmp_op));
    }
}

template <typename T, typename HighPrecisionType>
inline bool
EvalScalarArithAndCmp(proto::plan::OpType cmp_op,
                      proto::plan::ArithOpType arith_op,
                      T raw,
                      HighPrecisionType right_operand,
                      HighPrecisionType val) {
    switch (arith_op) {
        case proto::plan::ArithOpType::Add:
            return EvalArithCmp(cmp_op, raw + right_operand, val);
        case proto::plan::ArithOpType::Sub:
            return EvalArithCmp(cmp_op, raw - right_operand, val);
        case proto::plan::ArithOpType::Mul:
            return EvalArithCmp(cmp_op, raw * right_operand, val);
        case proto::plan::ArithOpType::Div:
            return EvalArithCmp(cmp_op, safe_div(raw, right_operand), val);
        case proto::plan::ArithOpType::Mod:
            return EvalArithCmp(
                cmp_op,
                safe_mod(static_cast<HighPrecisionType>(raw), right_operand),
                val);
        case proto::plan::ArithOpType::BitAnd:
        case proto::plan::ArithOpType::BitOr:
        case proto::plan::ArithOpType::BitXor:
        case proto::plan::ArithOpType::Shl:
        case proto::plan::ArithOpType::Shr:
            return EvalArithCmp(
                cmp_op,
                EvalInt64Bitwise(arith_op,
                                 static_cast<int64_t>(raw),
                                 static_cast<int64_t>(right_operand)),
                val);
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
    }
}

template <typename T, FilterType filter_type = FilterType::sequential>
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#endif
void
EvalArithElement(
    const T* src,
    size_t size,
    std::conditional_t<std::is_integral_v<T> && !std::is_same_v<bool, T>,
                       int64_t,
                       T> val,
    std::conditional_t<std::is_integral_v<T> && !std::is_same_v<bool, T>,
                       int64_t,
                       T> right_operand,
    TargetBitmapView res,
    proto::plan::OpType cmp_op,
    proto::plan::ArithOpType arith_op,
    const int32_t* offsets = nullptr) {
    if constexpr (!std::is_integral_v<T> || std::is_same_v<T, bool>) {
        if (IsBitwiseArithOp(arith_op)) {
            ThrowInfo(ErrorCode::ExprInvalid,
                      "bitwise operations can only apply on integer types");
        }
    }
    const auto cmp_op_cvt = ToBitsetCmpOp(cmp_op);
    const auto arith_op_cvt = ToBitsetArithOp(arith_op);

    // Validate divisor for division/modulo operations.
    if ((arith_op == proto::plan::ArithOpType::Div ||
         arith_op == proto::plan::ArithOpType::Mod) &&
        right_operand == 0) {
        ThrowInfo(ErrorCode::ExprInvalid,
                  "division or modulus by zero in arithmetic expression");
    }

    bool scalar_path = filter_type == FilterType::random;
    if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
        // Keep -1 off the SIMD path for integer Div/Mod: INT64_MIN / -1 must
        // raise an error (see safe_div) and x % -1 must yield 0 (see safe_mod).
        if ((arith_op == proto::plan::ArithOpType::Div ||
             arith_op == proto::plan::ArithOpType::Mod) &&
            right_operand == -1) {
            scalar_path = true;
        }
    }
    if constexpr (std::is_floating_point_v<T>) {
        // bitset::ArithCompareOperator casts Mod operands to long (truncating
        // sub-1.0 divisors to 0 and overflowing out-of-range floats); route
        // floating-point Mod through safe_mod (std::fmod).
        if (arith_op == proto::plan::ArithOpType::Mod) {
            scalar_path = true;
        }
    }
    if (scalar_path) {
        for (size_t i = 0; i < size; ++i) {
            const auto offset = (filter_type == FilterType::random && offsets)
                                    ? offsets[i]
                                    : static_cast<int32_t>(i);
            res[i] = EvalScalarArithAndCmp(
                cmp_op, arith_op, src[offset], right_operand, val);
        }
        return;
    }
    res.inplace_arith_compare<T>(
        src, right_operand, val, size, arith_op_cvt, cmp_op_cvt);
}

template <typename T, FilterType filter_type>
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#endif
TargetBitmap
EvalArithIndex(
    const index::IScalarValueReader<T>* index,
    size_t size,
    std::conditional_t<std::is_integral_v<T> && !std::is_same_v<bool, T>,
                       int64_t,
                       T> val,
    std::conditional_t<std::is_integral_v<T> && !std::is_same_v<bool, T>,
                       int64_t,
                       T> right_operand,
    proto::plan::OpType cmp_op,
    proto::plan::ArithOpType arith_op,
    const int32_t* offsets = nullptr) {
    if constexpr (!std::is_integral_v<T> || std::is_same_v<T, bool>) {
        if (IsBitwiseArithOp(arith_op)) {
            ThrowInfo(ErrorCode::ExprInvalid,
                      "bitwise operations can only apply on integer types");
        }
    }
    (void)ToBitsetCmpOp(cmp_op);
    (void)ToBitsetArithOp(arith_op);

    // Validate divisor for division/modulo operations.
    if ((arith_op == proto::plan::ArithOpType::Div ||
         arith_op == proto::plan::ArithOpType::Mod) &&
        right_operand == 0) {
        ThrowInfo(ErrorCode::ExprInvalid,
                  "division or modulus by zero in arithmetic expression");
    }

    TargetBitmap res(size);
    // Gather lets a blocked index pin each run once. Bound the offset
    // scratch even when the caller evaluates the entire segment.
    constexpr size_t kBatchRows = 128 * 1024;
    std::vector<int64_t> rows(std::min(size, kBatchRows));
    for (size_t begin = 0; begin < size; begin += rows.size()) {
        const size_t count = std::min(rows.size(), size - begin);
        for (size_t i = 0; i < count; ++i) {
            rows[i] = filter_type == FilterType::random && offsets
                          ? offsets[begin + i]
                          : static_cast<int64_t>(begin + i);
        }
        index->Gather(
            rows.data(), count, [&](int64_t i, const T* value, bool valid) {
                if (valid) {
                    res[begin + i] = EvalScalarArithAndCmp(
                        cmp_op, arith_op, *value, right_operand, val);
                }
            });
    }
    return res;
}

}  // namespace

template <typename T,
          proto::plan::OpType cmp_op,
          proto::plan::ArithOpType arith_op,
          FilterType filter_type = FilterType::sequential>
struct ArithOpElementFunc {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisonType;
    void
    operator()(const T* src,
               size_t size,
               HighPrecisonType val,
               HighPrecisonType right_operand,
               TargetBitmapView res,
               const int32_t* offsets = nullptr) {
        EvalArithElement<T, filter_type>(
            src, size, val, right_operand, res, cmp_op, arith_op, offsets);
    }
};

template <typename T,
          proto::plan::OpType cmp_op,
          proto::plan::ArithOpType arith_op,
          FilterType filter_type>
struct ArithOpIndexFunc {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisonType;
    TargetBitmap
    operator()(const index::IScalarValueReader<T>* index,
               size_t size,
               HighPrecisonType val,
               HighPrecisonType right_operand,
               const int32_t* offsets = nullptr) {
        return EvalArithIndex<T, filter_type>(
            index, size, val, right_operand, cmp_op, arith_op, offsets);
    }
};

class PhyTimestamptzArithCompareExpr;
class PhyBinaryArithOpEvalRangeExpr : public SegmentExpr {
    friend class PhyTimestamptzArithCompareExpr;

 public:
    PhyBinaryArithOpEvalRangeExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::BinaryArithOpEvalRangeExpr>&
            expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr(std::move(input),
                      name,
                      op_ctx,
                      segment,
                      expr->column_.field_id_,
                      expr->column_.nested_path_,
                      DataType::NONE,
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      {},
                      snapshot),
          expr_(expr) {
        // DetermineExecPath();
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    DetermineExecPath() override {
        auto data_type = expr_->column_.data_type_;
        if (expr_->column_.element_level_) {
            data_type = expr_->column_.element_type_;
        }

        // JSON, ARRAY and VECTOR_ARRAY types cannot use index for arith ops.
        if (data_type == DataType::JSON || data_type == DataType::ARRAY ||
            data_type == DataType::VECTOR_ARRAY) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }

        if (segment_->PreferRawColumnForValueLookup(
                field_id_, data_type, snapshot_)) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }

        auto req = MakeIndexRequirement(RequiredReader::ValueLookup);
        req.value_type = data_type;
        SelectAndCreateIndexReader(req);
    }

    bool
    SupportsRawExprCache() const override {
        if (expr_->column_.element_level_) {
            return false;
        }
        switch (expr_->column_.data_type_) {
            case DataType::BOOL:
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32:
            case DataType::INT64:
            case DataType::FLOAT:
            case DataType::DOUBLE:
            case DataType::JSON:
            case DataType::ARRAY:
                return true;
            default:
                return false;
        }
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    bool
    IsSource() const override {
        return true;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

    bool
    IsElementLevelExpression() const override {
        return expr_->column_.element_level_;
    }

 private:
    template <typename T>
    VectorPtr
    ExecRangeVisitorImpl(OffsetVector* input = nullptr);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForIndex(OffsetVector* input = nullptr);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForData(OffsetVector* input = nullptr);

    template <typename ValueType>
    VectorPtr
    ExecRangeVisitorImplForJson(OffsetVector* input = nullptr);

    template <typename ValueType>
    VectorPtr
    ExecRangeVisitorImplForArray(OffsetVector* input = nullptr);

    template <typename ArrayType, typename ValueType, bool ElementLevel>
    VectorPtr
    ExecArrayLength(OffsetVector* input = nullptr);

    bool
    UsesColumnArrayLengths() const;

 public:
    bool
    CanExecuteAllAtOnce() const override {
        // ReadArrayLengths can split the segment range into bounded batches.
        return (segment_->type() == SegmentType::Sealed &&
                UsesColumnArrayLengths() &&
                expr_->column_.element_type_ != DataType::ARRAY &&
                !is_native_list_array_) ||
               SegmentExpr::CanExecuteAllAtOnce();
    }

    // Eval never reads the mask, but it can throw on a row's value
    // (INT64_MIN / -1). The caller must keep the mask so that it still skips
    // a batch in which an earlier clause left no row.
    bool
    ConsumesBitmapInput() const override {
        return true;
    }

 private:
    std::shared_ptr<const milvus::expr::BinaryArithOpEvalRangeExpr> expr_;
    SingleElement right_operand_arg_;
    SingleElement value_arg_;
    bool arg_inited_{false};
    mutable std::optional<bool> use_column_array_lengths_;
    mutable std::shared_ptr<ColumnInterface> array_length_column_;
};

}  //namespace exec
}  // namespace milvus
