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
#include "common/TypesPlanPb.h"

namespace milvus {
namespace exec {

namespace {

template <typename T, typename U>
inline bool
EvalHybridRelational(OpType op_type, const T& left, const U& right) {
    switch (op_type) {
        case OpType::Equal:
            return milvus::query::Relational<std::equal_to<>>{}(left, right);
        case OpType::NotEqual:
            return milvus::query::Relational<std::not_equal_to<>>{}(left,
                                                                    right);
        case OpType::GreaterEqual:
            return milvus::query::Relational<std::greater_equal<>>{}(left,
                                                                     right);
        case OpType::GreaterThan:
            return milvus::query::Relational<std::greater<>>{}(left, right);
        case OpType::LessEqual:
            return milvus::query::Relational<std::less_equal<>>{}(left, right);
        case OpType::LessThan:
            return milvus::query::Relational<std::less<>>{}(left, right);
        case OpType::PrefixMatch:
            return milvus::query::Relational<
                milvus::query::MatchOp<OpType::PrefixMatch>>{}(left, right);
        default:
            ThrowInfo(UnexpectedError, "unsupported optype: {}", op_type);
    }
}

}  // namespace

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

bool
PhyCompareFilterExpr::FetchBothDataTake(
    ColumnInterface::TargetType left_target,
    ColumnInterface::TargetType right_target,
    OffsetVector* input,
    TakeResultPtr& left_take,
    TakeResultPtr& right_take) {
    auto left_column = CaptureDataColumn(left_field_);
    auto right_column = CaptureDataColumn(right_field_);
    if (left_column == nullptr || right_column == nullptr) {
        return false;
    }

    const auto offset_view = ColumnInterface::OffsetView::From(
        input->data(), static_cast<int64_t>(input->size()));
    left_take = left_column->Take(
        op_ctx_, ColumnInterface::TakeOptions{offset_view, left_target});
    right_take = right_column->Take(
        op_ctx_, ColumnInterface::TakeOptions{offset_view, right_target});
    if (left_take == nullptr || right_take == nullptr) {
        return false;
    }
    const auto size = static_cast<int64_t>(input->size());
    AssertInfo(left_take->Size() == size && right_take->Size() == size,
               "compare take sizes ({}, {}) do not match input {}",
               left_take->Size(),
               right_take->Size(),
               size);
    return true;
}

template <typename T, typename U>
int64_t
PhyCompareFilterExpr::ProcessBothDataByOffsetsByTake(
    OffsetVector* input,
    TargetBitmapView res,
    TargetBitmapView valid_res,
    const TargetBitmapView& bitmap_input,
    size_t& processed_cursor) {
    TakeResultPtr left_take;
    TakeResultPtr right_take;
    if (!FetchBothDataTake(DataTargetType<T>(),
                           DataTargetType<U>(),
                           input,
                           left_take,
                           right_take)) {
        return -1;
    }
    const auto size = static_cast<int64_t>(input->size());
    const auto expr_type = expr_->op_type_;
    const auto left_is_owned = left_take->IsOwned();
    const auto right_is_owned = right_take->IsOwned();
    if (left_is_owned && right_is_owned) {
        auto left_owned = left_take->GetOwn();
        auto right_owned = right_take->GetOwn();
        AssertInfo(left_owned.size == size && right_owned.size == size &&
                       !left_owned.values.empty() &&
                       !right_owned.values.empty(),
                   "invalid owned compare take results");
        const auto left_data = left_owned.values.data_as<T>();
        const auto right_data = right_owned.values.data_as<U>();
        if (!left_owned.validity && !right_owned.validity) {
            EvalCompareElement<T, U, FilterType::sequential>(left_data,
                                                             right_data,
                                                             size,
                                                             res,
                                                             bitmap_input,
                                                             processed_cursor,
                                                             expr_type);
            processed_cursor += size;
            return size;
        }
        for (int64_t i = 0; i < size; ++i) {
            const auto left_valid =
                !left_owned.validity || left_owned.validity[i];
            const auto right_valid =
                !right_owned.validity || right_owned.validity[i];
            if (!left_valid || !right_valid) {
                res[i] = false;
                valid_res[i] = false;
                continue;
            }
            res[i] = CompareColumnValuesRuntime(
                expr_type, left_data[i], right_data[i]);
            processed_cursor += 1;
        }
    } else {
        const auto left_items = left_take->template Access<T>();
        const auto right_items = right_take->template Access<U>();
        for (int64_t i = 0; i < size; ++i) {
            const auto left_item = left_items[i];
            const auto right_item = right_items[i];
            if (!left_item.is_valid || !right_item.is_valid) {
                res[i] = false;
                valid_res[i] = false;
                continue;
            }
            res[i] = CompareColumnValuesRuntime(
                expr_type, *left_item.value, *right_item.value);
            processed_cursor += 1;
        }
    }
    return size;
}

int64_t
PhyCompareFilterExpr::TryProcessBothDataByScanErased(
    ColumnInterface::TargetType left_target,
    int32_t left_byte_width,
    ColumnInterface::TargetType right_target,
    int32_t right_byte_width,
    bool is_string_compare,
    int64_t real_batch_size,
    TargetBitmapView res,
    TargetBitmapView valid_res,
    size_t& processed_cursor,
    ChunkEvalFn chunk_eval,
    void* eval_ctx) {
    if (!data_scan_initialized_) {
        data_scan_initialized_ = true;
        left_data_column_ = CaptureDataColumn(left_field_);
        right_data_column_ = CaptureDataColumn(right_field_);
    }
    if (left_data_column_ == nullptr || right_data_column_ == nullptr) {
        return -1;
    }

    const auto window_start = GetCurrentRows();
    if (left_data_scan_cursor_ == nullptr) {
        auto left_cursor = left_data_column_->Scan(
            op_ctx_,
            ColumnInterface::ScanOptions::ForData(window_start, left_target));
        auto right_cursor = right_data_column_->Scan(
            op_ctx_,
            ColumnInterface::ScanOptions::ForData(window_start, right_target));
        if (left_cursor == nullptr || right_cursor == nullptr) {
            left_data_column_.reset();
            right_data_column_.reset();
            return -1;
        }
        left_data_scan_cursor_ = std::move(left_cursor);
        right_data_scan_cursor_ = std::move(right_cursor);
    }

    AssertInfo(right_data_scan_cursor_ != nullptr,
               "compare scan cursors are not initialized together");
    try {
        ColumnInterface::ScanBatch left_data_batch;
        ColumnInterface::ScanBatch right_data_batch;
        int64_t left_data_batch_pos = 0;
        int64_t right_data_batch_pos = 0;
        int64_t processed_size = 0;
        while (processed_size < real_batch_size) {
            const auto expected_row = window_start + processed_size;
            const auto remaining = real_batch_size - processed_size;
            if (left_data_batch_pos == left_data_batch.size) {
                if (left_data_scan_cursor_->Position() != expected_row) {
                    left_data_scan_cursor_->Seek(expected_row);
                }
                const auto returned = left_data_scan_cursor_->Next(
                    remaining,
                    ColumnInterface::ScanReadMode::DataAndValidity,
                    &left_data_batch);
                AssertDataScanBatch(
                    returned, left_data_batch, expected_row, remaining);
                left_data_batch_pos = 0;
            }
            if (right_data_batch_pos == right_data_batch.size) {
                if (right_data_scan_cursor_->Position() != expected_row) {
                    right_data_scan_cursor_->Seek(expected_row);
                }
                const auto returned = right_data_scan_cursor_->Next(
                    remaining,
                    ColumnInterface::ScanReadMode::DataAndValidity,
                    &right_data_batch);
                AssertDataScanBatch(
                    returned, right_data_batch, expected_row, remaining);
                right_data_batch_pos = 0;
            }

            const auto left_row =
                left_data_batch.row_id_start + left_data_batch_pos;
            const auto right_row =
                right_data_batch.row_id_start + right_data_batch_pos;
            AssertInfo(left_row == expected_row && right_row == expected_row,
                       "compare data scan row mismatch, left {}, right "
                       "{}, expected {}",
                       left_row,
                       right_row,
                       expected_row);

            auto size = std::min<int64_t>(
                {real_batch_size - processed_size,
                 left_data_batch.size - left_data_batch_pos,
                 right_data_batch.size - right_data_batch_pos});

            AssertInfo(left_data_batch.values.target_type == left_target &&
                           left_data_batch.values.data != nullptr,
                       "scan value view is empty");
            AssertInfo(
                left_data_batch.values.byte_width == left_byte_width,
                "scan value width {} does not match requested type width {}",
                left_data_batch.values.byte_width,
                left_byte_width);
            AssertInfo(right_data_batch.values.target_type == right_target &&
                           right_data_batch.values.data != nullptr,
                       "scan value view is empty");
            AssertInfo(
                right_data_batch.values.byte_width == right_byte_width,
                "scan value width {} does not match requested type width {}",
                right_data_batch.values.byte_width,
                right_byte_width);

            const auto* left_bytes =
                static_cast<const uint8_t*>(left_data_batch.values.data) +
                (left_data_batch.values.offset + left_data_batch_pos) *
                    left_byte_width;
            const auto* right_bytes =
                static_cast<const uint8_t*>(right_data_batch.values.data) +
                (right_data_batch.values.offset + right_data_batch_pos) *
                    right_byte_width;

            const auto left_validity =
                left_data_batch.validity.Subview(left_data_batch_pos);
            const auto right_validity =
                right_data_batch.validity.Subview(right_data_batch_pos);
            if (is_string_compare) {
                if (!left_validity && !right_validity) {
                    chunk_eval(eval_ctx,
                               left_bytes,
                               right_bytes,
                               size,
                               res + processed_size);
                } else {
                    const auto is_valid = [&](int64_t i) {
                        return (!left_validity || left_validity[i]) &&
                               (!right_validity || right_validity[i]);
                    };
                    int64_t row = 0;
                    while (row < size) {
                        if (is_valid(row)) {
                            const auto run_start = row;
                            while (row < size && is_valid(row)) {
                                ++row;
                            }
                            chunk_eval(
                                eval_ctx,
                                left_bytes + run_start * left_byte_width,
                                right_bytes + run_start * right_byte_width,
                                row - run_start,
                                res + processed_size + run_start);
                            continue;
                        }
                        res[processed_size + row] = false;
                        valid_res[processed_size + row] = false;
                        ++processed_cursor;
                        ++row;
                    }
                }
            } else {
                chunk_eval(eval_ctx,
                           left_bytes,
                           right_bytes,
                           size,
                           res + processed_size);
                ApplyValidMask(left_validity,
                               res + processed_size,
                               valid_res + processed_size,
                               size);
                ApplyValidMask(right_validity,
                               res + processed_size,
                               valid_res + processed_size,
                               size);
            }

            processed_size += size;
            left_data_batch_pos += size;
            right_data_batch_pos += size;
        }
    } catch (...) {
        left_data_scan_cursor_.reset();
        right_data_scan_cursor_.reset();
        throw;
    }

    return real_batch_size;
}

VectorPtr
PhyCompareFilterExpr::ExecCompareWithValueLookup(EvalCtx& context) {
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
    const auto op_type = expr_->op_type_;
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
                bits[i] = EvalHybridRelational(op_type, *l, *r);
            }
        });
    });
    // The sequential cursor (current_data_global_pos_) is advanced once per
    // Eval by the caller, so this path must not move it again.
    return result;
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
    if (!is_left_indexed_ && !is_right_indexed_ && CanUseBothDataCompare()) {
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
        case OpType::Equal:
        case OpType::NotEqual:
        case OpType::GreaterEqual:
        case OpType::GreaterThan:
        case OpType::LessEqual:
        case OpType::LessThan:
        case OpType::PrefixMatch:
            return ExecCompareWithValueLookup(context);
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

    size_t processed_cursor = 0;
    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessBothDataByOffsetsByTake<T, U>(
            input, res, valid_res, bitmap_input, processed_cursor);
    } else {
        struct ScanEvalCtx {
            proto::plan::OpType expr_type;
            const TargetBitmapView& bitmap_input;
            size_t& processed_cursor;
        } eval_ctx{expr_->op_type_, bitmap_input, processed_cursor};

        auto chunk_eval = [](void* raw_ctx,
                             const void* left,
                             const void* right,
                             int size,
                             TargetBitmapView chunk_res) {
            auto* ctx = static_cast<ScanEvalCtx*>(raw_ctx);
            EvalCompareElement<T, U, FilterType::sequential>(
                static_cast<const T*>(left),
                static_cast<const U*>(right),
                size,
                chunk_res,
                ctx->bitmap_input,
                ctx->processed_cursor,
                ctx->expr_type);
            ctx->processed_cursor += size;
        };

        processed_size = TryProcessBothDataByScanErased(
            DataTargetType<T>(),
            static_cast<int32_t>(sizeof(T)),
            DataTargetType<U>(),
            static_cast<int32_t>(sizeof(U)),
            IsCompareStringViewType<T> || IsCompareStringViewType<U>,
            real_batch_size,
            res,
            valid_res,
            processed_cursor,
            chunk_eval,
            &eval_ctx);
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
}

}  // namespace exec
}  // namespace milvus
