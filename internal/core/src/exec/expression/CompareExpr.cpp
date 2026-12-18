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

#include "CompareExpr.h"
#include "exec/expression/ColumnExpr.h"

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "boost/variant/detail/apply_visitor_binary.hpp"
#include "boost/variant/get.hpp"
#include "common/Tracer.h"
#include "fmt/core.h"
#include "folly/FBVector.h"
#include "opentelemetry/trace/span.h"
#include "query/Relational.h"

namespace milvus {
namespace exec {

template <typename F>
static decltype(auto)
DispatchCompareType(DataType type, F&& evaluate) {
    switch (type) {
        case DataType::BOOL:
            return evaluate.template operator()<bool>();
        case DataType::INT8:
            return evaluate.template operator()<int8_t>();
        case DataType::INT16:
            return evaluate.template operator()<int16_t>();
        case DataType::INT32:
            return evaluate.template operator()<int32_t>();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return evaluate.template operator()<int64_t>();
        case DataType::FLOAT:
            return evaluate.template operator()<float>();
        case DataType::DOUBLE:
            return evaluate.template operator()<double>();
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return evaluate.template operator()<std::string_view>();
        default:
            ThrowInfo(
                UnexpectedError, "unsupported compare data type {}", type);
    }
}

ColumnVectorPtr
PhyCompareFilterExpr::GatherValues(const ValueLookupSource& source,
                                   DataType data_type,
                                   const int64_t* offsets,
                                   int64_t count) const {
    if (!source.Covers(offsets, count)) {
        return nullptr;
    }

    auto values = std::make_shared<ColumnVector>(data_type, count);
    TargetBitmapView validity(values->GetValidRawData(), count);
    std::vector<uint8_t> seen(static_cast<size_t>(count), 0);
    DispatchCompareType(data_type, [&]<typename T>() {
        const auto* selected = source.Reader<T>();
        AssertInfo(selected != nullptr,
                   "cached value reader does not match data type {}",
                   data_type);
        auto* data = values->RawAsValues<index::owned_t<T>>();
        selected->Gather(
            offsets, count, [&](int64_t i, const T* value, bool valid) {
                AssertInfo(i >= 0 && i < count,
                           "value gather output {} exceeds batch size {}",
                           i,
                           count);
                const auto pos = static_cast<size_t>(i);
                AssertInfo(
                    seen[pos] == 0, "value gather produced output {} twice", i);
                seen[pos] = 1;
                if (!valid) {
                    validity[pos] = false;
                    return;
                }
                AssertInfo(value != nullptr,
                           "value reader returned a null value for row {}",
                           offsets[pos]);
                // Gather strings are borrowed only during this callback.
                data[pos] = *value;
            });
    });
    for (int64_t i = 0; i < count; ++i) {
        AssertInfo(seen[static_cast<size_t>(i)] != 0,
                   "value gather omitted row {}",
                   offsets[i]);
    }
    return values;
}

bool
PhyCompareFilterExpr::CanUseBothDataCompare() {
    if (can_use_both_data_compare_.has_value()) {
        return *can_use_both_data_compare_;
    }

    can_use_both_data_compare_ = [&]() {
        const auto is_supported_compare_op = [&]() {
            switch (expr_->op_type_) {
                case OpType::Equal:
                case OpType::NotEqual:
                case OpType::GreaterEqual:
                case OpType::GreaterThan:
                case OpType::LessEqual:
                case OpType::LessThan:
                case OpType::PrefixMatch:
                    return true;
                default:
                    return false;
            }
        }();
        if (!is_supported_compare_op) {
            return false;
        }
        const auto can_compare_string_type = [](DataType data_type) {
            return data_type == DataType::VARCHAR ||
                   data_type == DataType::STRING || data_type == DataType::TEXT;
        };
        if (IsStringDataType(expr_->left_data_type_) ||
            IsStringDataType(expr_->right_data_type_)) {
            if (!can_compare_string_type(expr_->left_data_type_) ||
                !can_compare_string_type(expr_->right_data_type_)) {
                return false;
            }
            return CaptureDataColumn(left_field_) != nullptr &&
                   CaptureDataColumn(right_field_) != nullptr;
        }
        if (expr_->op_type_ == OpType::PrefixMatch) {
            return false;
        }
        return true;
    }();
    return *can_use_both_data_compare_;
}

int64_t
PhyCompareFilterExpr::GetNextBatchSize() {
    auto current_rows = GetCurrentRows();

    return current_rows + batch_size_ >= active_count_
               ? active_count_ - current_rows
               : batch_size_;
}

template <typename OpType>
VectorPtr
PhyCompareFilterExpr::ExecCompareWithValueLookup(OpType, EvalCtx& context) {
    auto* input = context.get_offset_input();
    const auto real_batch_size = input != nullptr
                                     ? static_cast<int64_t>(input->size())
                                     : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    std::vector<int64_t> offsets(static_cast<size_t>(real_batch_size));
    if (input != nullptr) {
        for (int64_t i = 0; i < real_batch_size; ++i) {
            offsets[static_cast<size_t>(i)] = (*input)[i];
        }
    } else {
        const auto row_begin = GetCurrentRows();
        for (int64_t i = 0; i < real_batch_size; ++i) {
            offsets[static_cast<size_t>(i)] = row_begin + i;
        }
    }

    const auto left_values = GatherValues(left_value_lookup_,
                                          expr_->left_data_type_,
                                          offsets.data(),
                                          real_batch_size);
    const auto right_values = GatherValues(right_value_lookup_,
                                           expr_->right_data_type_,
                                           offsets.data(),
                                           real_batch_size);

    const auto take_column = [&](const ColumnVectorPtr& gathered,
                                 FieldId field_id,
                                 DataType data_type) -> TakeResultPtr {
        if (gathered) {
            return nullptr;
        }
        const auto column = CaptureDataColumn(field_id);
        AssertInfo(column != nullptr, "field {} has no column", field_id.get());
        auto take = DispatchCompareType(data_type, [&]<typename T>() {
            return column->Take(
                op_ctx_,
                TakeOptions{OffsetView::From(offsets.data(), real_batch_size),
                            TargetTypeOf<T>()});
        });
        AssertInfo(take != nullptr && take->Size() == real_batch_size,
                   "field {} has invalid Take result",
                   field_id.get());
        return take;
    };
    auto left_take =
        take_column(left_values, left_field_, expr_->left_data_type_);
    auto right_take =
        take_column(right_values, right_field_, expr_->right_data_type_);

    const auto read_values = [&]<typename T>(const ColumnVectorPtr& gathered,
                                             const TakeResultPtr& take) {
        const auto* data =
            gathered ? gathered->RawAsValues<index::owned_t<T>>() : nullptr;
        auto items = take ? std::make_optional(take->template Access<T>())
                          : std::nullopt;
        return [data, values = gathered.get(), items](
                   int64_t i) -> std::optional<T> {
            if (values) {
                return values->ValidAt(i) ? std::optional<T>(data[i])
                                          : std::nullopt;
            }
            const auto item = (*items)[i];
            return item.value;
        };
    };

    auto result =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView bits(result->GetRawData(), real_batch_size);
    TargetBitmapView valid(result->GetValidRawData(), real_batch_size);
    // Only the typed read/compare loop participates in the type cross-product.
    DispatchCompareType(expr_->left_data_type_, [&]<typename T>() {
        auto left = read_values.template operator()<T>(left_values, left_take);
        DispatchCompareType(expr_->right_data_type_, [&]<typename U>() {
            auto right =
                read_values.template operator()<U>(right_values, right_take);
            for (int64_t i = 0; i < real_batch_size; ++i) {
                const auto l = left(i);
                const auto r = right(i);
                if (!l || !r) {
                    valid[i] = false;
                    continue;
                }
                bits[i] = milvus::query::Relational<OpType>{}(*l, *r);
            }
        });
    });
    // The sequential cursor (current_data_global_pos_) is advanced once per
    // Eval by the caller, so this path must not move it again.
    return result;
}

void
PhyCompareFilterExpr::SetQueryTimestamp(Timestamp timestamp) {
    const auto& records = segment_->GetUpdatesRecord();
    if (!records.HasUpdates(left_field_) && !records.HasUpdates(right_field_))
        return;
    if (left_column_expr_) {
        left_column_expr_->SetQueryTimestamp(timestamp);
        right_column_expr_->SetQueryTimestamp(timestamp);
        return;
    }
    auto bind = [&](FieldId field, DataType type, ValueLookupSource& lookup) {
        auto logical =
            std::make_shared<expr::ColumnExpr>(expr::ColumnInfo(field, type));
        auto column = std::make_unique<PhyColumnExpr>(
            std::vector<std::shared_ptr<Expr>>{},
            logical,
            "PhyColumnExpr",
            op_ctx_,
            segment_,
            active_count_,
            batch_size_,
            std::move(lookup));
        column->SetSnapshot(snapshot_);
        column->SetQueryTimestamp(timestamp);
        return column;
    };
    left_column_expr_ =
        bind(left_field_, expr_->left_data_type_, left_value_lookup_);
    right_column_expr_ =
        bind(right_field_, expr_->right_data_type_, right_value_lookup_);
}

void
PhyCompareFilterExpr::Eval(EvalCtx& context, VectorPtr& result) {
    tracer::AutoSpan span(
        "PhyCompareFilterExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("op_type", static_cast<int>(expr_->op_type_));
    span.SetAttribute("left_indexed", is_left_indexed_);
    span.SetAttribute("right_indexed", is_right_indexed_);

    auto input = context.get_offset_input();
    SetHasOffsetInput((input != nullptr));
    const auto sequential_batch_size =
        has_offset_input_ ? 0 : GetNextBatchSize();
    // An index without raw row values cannot serve this field-field compare;
    // keep using the Column path when both operands still come from data.
    // For segments where both fields have no index, this also lets SIMD run
    // without a deep call stack in between.
    if (left_column_expr_ ||
        (!is_left_indexed_ && !is_right_indexed_ && CanUseBothDataCompare())) {
        result = ExecCompareExprDispatcherForBothDataSegment(context);
        current_data_global_pos_ += sequential_batch_size;
        return;
    }
    result = ExecCompareExprDispatcherForHybridSegment(context);
    current_data_global_pos_ += sequential_batch_size;
}

VectorPtr
PhyCompareFilterExpr::ExecCompareExprDispatcherForHybridSegment(
    EvalCtx& context) {
    switch (expr_->op_type_) {
        case OpType::Equal: {
            return ExecCompareWithValueLookup(std::equal_to<>{}, context);
        }
        case OpType::NotEqual: {
            return ExecCompareWithValueLookup(std::not_equal_to<>{}, context);
        }
        case OpType::GreaterEqual: {
            return ExecCompareWithValueLookup(std::greater_equal<>{}, context);
        }
        case OpType::GreaterThan: {
            return ExecCompareWithValueLookup(std::greater<>{}, context);
        }
        case OpType::LessEqual: {
            return ExecCompareWithValueLookup(std::less_equal<>{}, context);
        }
        case OpType::LessThan: {
            return ExecCompareWithValueLookup(std::less<>{}, context);
        }
        case OpType::PrefixMatch: {
            return ExecCompareWithValueLookup(
                milvus::query::MatchOp<OpType::PrefixMatch>{}, context);
        }
            // case OpType::PostfixMatch: {
            // }
        default: {
            ThrowInfo(
                UnexpectedError, "unsupported optype: {}", expr_->op_type_);
        }
    }
}

VectorPtr
PhyCompareFilterExpr::ExecCompareExprDispatcherForBothDataSegment(
    EvalCtx& context) {
    switch (expr_->left_data_type_) {
        case DataType::BOOL:
            return ExecCompareLeftType<bool>(context);
        case DataType::INT8:
            return ExecCompareLeftType<int8_t>(context);
        case DataType::INT16:
            return ExecCompareLeftType<int16_t>(context);
        case DataType::INT32:
            return ExecCompareLeftType<int32_t>(context);
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return ExecCompareLeftType<int64_t>(context);
        case DataType::FLOAT:
            return ExecCompareLeftType<float>(context);
        case DataType::DOUBLE:
            return ExecCompareLeftType<double>(context);
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return ExecCompareLeftType<std::string_view>(context);
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported left datatype:{} of compare expr",
                            expr_->left_data_type_));
    }
}

template <typename T>
VectorPtr
PhyCompareFilterExpr::ExecCompareLeftType(EvalCtx& context) {
    const auto right_type = expr_->right_data_type_;
    switch (right_type) {
        case DataType::BOOL:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, bool>(context);
            }
            break;
        case DataType::INT8:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, int8_t>(context);
            }
            break;
        case DataType::INT16:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, int16_t>(context);
            }
            break;
        case DataType::INT32:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, int32_t>(context);
            }
            break;
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, int64_t>(context);
            }
            break;
        case DataType::FLOAT:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, float>(context);
            }
            break;
        case DataType::DOUBLE:
            if constexpr (!IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, double>(context);
            }
            break;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            if constexpr (IsCompareStringViewType<T>) {
                return ExecCompareRightType<T, std::string_view>(context);
            }
            break;
        default:
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported right datatype:{} of compare expr",
                            right_type));
    }
    ThrowInfo(DataTypeInvalid,
              fmt::format("unsupported right datatype:{} of compare expr",
                          right_type));
}

template <typename T, typename U>
VectorPtr
PhyCompareFilterExpr::ExecCompareRightType(EvalCtx& context) {
    auto input = context.get_offset_input();
    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    const auto& bitmap_input = context.get_bitmap_input();
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    auto expr_type = expr_->op_type_;
    size_t processed_cursor = 0;
    auto execute_sub_batch =
        [ expr_type, &bitmap_input, &
          processed_cursor ]<FilterType filter_type = FilterType::sequential>(
            const T* left,
            const U* right,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res) {
        switch (expr_type) {
            case proto::plan::GreaterThan: {
                CompareElementFunc<T, U, proto::plan::GreaterThan, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::GreaterEqual: {
                CompareElementFunc<T, U, proto::plan::GreaterEqual, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::LessThan: {
                CompareElementFunc<T, U, proto::plan::LessThan, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::LessEqual: {
                CompareElementFunc<T, U, proto::plan::LessEqual, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::Equal: {
                CompareElementFunc<T, U, proto::plan::Equal, filter_type> func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::NotEqual: {
                CompareElementFunc<T, U, proto::plan::NotEqual, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            case proto::plan::PrefixMatch: {
                CompareElementFunc<T, U, proto::plan::PrefixMatch, filter_type>
                    func;
                func(left,
                     right,
                     size,
                     res,
                     bitmap_input,
                     processed_cursor,
                     offsets);
                break;
            }
            default:
                ThrowInfo(UnexpectedError,
                          fmt::format("unsupported operator type for "
                                      "compare column expr: {}",
                                      expr_type));
        }
        processed_cursor += size;
    };
    if (left_column_expr_) {
        // ColumnExpr owns each side's native Scan/Take or value reader and
        // applies sparse versions before comparison, including NULL -> value.
        VectorPtr lhs, rhs;
        left_column_expr_->Eval(context, lhs);
        right_column_expr_->Eval(context, rhs);
        auto left = std::static_pointer_cast<ColumnVector>(lhs);
        auto right = std::static_pointer_cast<ColumnVector>(rhs);
        AssertInfo(left && right && left->size() == real_batch_size &&
                       right->size() == real_batch_size,
                   "compare operands do not cover the execution window");
        TargetBitmapView lv(left->GetValidRawData(), real_batch_size);
        TargetBitmapView rv(right->GetValidRawData(), real_batch_size);
        if constexpr (IsCompareStringViewType<T> &&
                      IsCompareStringViewType<U>) {
            const auto* l = left->RawAsValues<std::string>();
            const auto* r = right->RawAsValues<std::string>();
            for (size_t i = 0; i < real_batch_size; ++i) {
                const std::string_view a(l[i]), b(r[i]);
                execute_sub_batch(&a, &b, nullptr, 1, res + i);
            }
        } else {
            execute_sub_batch(left->RawAsValues<T>(),
                              right->RawAsValues<U>(),
                              nullptr,
                              real_batch_size,
                              res);
        }
        for (size_t i = 0; i < real_batch_size; ++i) {
            if (!lv[i] || !rv[i]) {
                valid_res[i] = false;
                res[i] = false;
            }
        }
        return res_vec;
    }
    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessBothDataByOffsetsByTake<T, U>(
            execute_sub_batch, input, res, valid_res);
    } else {
        processed_size = TryProcessBothDataByScan<T, U>(execute_sub_batch,
                                                        real_batch_size,
                                                        res,
                                                        valid_res,
                                                        processed_cursor);
    }
    AssertInfo(processed_size >= 0,
               "Compare Column {} unavailable for fields {} and {}",
               has_offset_input_ ? "Take" : "Scan",
               left_field_.get(),
               right_field_.get());
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
};

}  //namespace exec
}  // namespace milvus
