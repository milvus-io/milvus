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
#include <cstddef>
#include <cstdint>
#include <fmt/core.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "bitset/bitset.h"
#include "bitset/common.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Utils.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "common/type_c.h"
#include "exec/expression/ActiveRows.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ValueLookupSource.h"
#include "expr/ITypeExpr.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "mmap/ColumnInterface.h"
#include "pb/plan.pb.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

template <typename T>
inline constexpr bool IsCompareStringViewType =
    std::is_same_v<std::remove_cv_t<T>, std::string_view>;

template <typename T, typename U, proto::plan::OpType op>
inline bool
CompareColumnValues(const T& left, const U& right) {
    if constexpr (op == proto::plan::OpType::Equal) {
        return left == right;
    } else if constexpr (op == proto::plan::OpType::NotEqual) {
        return left != right;
    } else if constexpr (op == proto::plan::OpType::GreaterThan) {
        return left > right;
    } else if constexpr (op == proto::plan::OpType::LessThan) {
        return left < right;
    } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
        return left >= right;
    } else if constexpr (op == proto::plan::OpType::LessEqual) {
        return left <= right;
    } else if constexpr (op == proto::plan::OpType::PrefixMatch) {
        if constexpr (IsCompareStringViewType<T> &&
                      IsCompareStringViewType<U>) {
            return PrefixMatch(left, right);
        } else {
            ThrowInfo(OpTypeInvalid,
                      "PrefixMatch only supports string compare expr");
        }
    } else {
        ThrowInfo(OpTypeInvalid,
                  fmt::format("unsupported op_type:{} for compare expr", op));
    }
    return false;
}

template <typename T,
          typename U,
          proto::plan::OpType op,
          FilterType filter_type>
struct CompareElementFunc {
    void
    operator()(const T* left,
               const U* right,
               size_t size,
               TargetBitmapView res,
               const TargetBitmapView& bitmap_input,
               size_t start_cursor,
               const int32_t* offsets = nullptr) {
        // This is the original code, kept here for the documentation purposes
        // also, used for iterative filter
        if constexpr (filter_type == FilterType::random) {
            for (int i = 0; i < size; ++i) {
                auto offset = (offsets != nullptr) ? offsets[i] : i;
                res[i] =
                    CompareColumnValues<T, U, op>(left[offset], right[offset]);
            }
            return;
        }

        if (!bitmap_input.empty()) {
            ForEachActiveRow(bitmap_input, start_cursor, size, [&](int i) {
                res[i] = CompareColumnValues<T, U, op>(left[i], right[i]);
            });
            return;
        }

        if constexpr (IsCompareStringViewType<T> ||
                      IsCompareStringViewType<U>) {
            for (int i = 0; i < size; ++i) {
                res[i] = CompareColumnValues<T, U, op>(left[i], right[i]);
            }
            return;
        } else {
            if constexpr (op == proto::plan::OpType::Equal) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::EQ>(
                    left, right, size);
            } else if constexpr (op == proto::plan::OpType::NotEqual) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::NE>(
                    left, right, size);
            } else if constexpr (op == proto::plan::OpType::GreaterThan) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::GT>(
                    left, right, size);
            } else if constexpr (op == proto::plan::OpType::LessThan) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::LT>(
                    left, right, size);
            } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::GE>(
                    left, right, size);
            } else if constexpr (op == proto::plan::OpType::LessEqual) {
                res.inplace_compare_column<T,
                                           U,
                                           milvus::bitset::CompareOpType::LE>(
                    left, right, size);
            } else {
                ThrowInfo(
                    OpTypeInvalid,
                    fmt::format("unsupported op_type:{} for CompareElementFunc",
                                op));
            }
        }
    }
};

class PhyCompareFilterExpr : public Expr {
 public:
    PhyCompareFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::CompareExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : Expr(DataType::BOOL, std::move(input), name, op_ctx),
          left_field_(expr->left_field_id_),
          right_field_(expr->right_field_id_),
          segment_(segment),
          active_count_(active_count),
          snapshot_(snapshot),
          batch_size_(batch_size),
          expr_(expr),
          left_value_lookup_(segment,
                             op_ctx,
                             left_field_,
                             expr->left_data_type_,
                             active_count,
                             snapshot),
          right_value_lookup_(segment,
                              op_ctx,
                              right_field_,
                              expr->right_data_type_,
                              active_count,
                              snapshot) {
        is_left_indexed_ = left_value_lookup_.HasReader();
        is_right_indexed_ = right_value_lookup_.HasReader();
        AssertInfo(
            batch_size_ > 0,
            fmt::format("expr batch size should greater than zero, but now: {}",
                        batch_size_));
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    CollectIndexAccesses(std::vector<IndexAccess>& out) const override {
        if (index_hints_ != nullptr && !index_hints_->empty()) {
            out.push_back(IndexAccess{
                .target =
                    HintTarget{
                        .field_id = left_field_,
                        .is_json = expr_->left_data_type_ == DataType::JSON,
                    },
            });
            out.push_back(IndexAccess{
                .target =
                    HintTarget{
                        .field_id = right_field_,
                        .is_json = expr_->right_data_type_ == DataType::JSON,
                    },
            });
        }
        Expr::CollectIndexAccesses(out);
    }

    void
    SetSnapshot(const segcore::SegmentReadSnapshot* snapshot) override {
        snapshot_ = snapshot;
    }

    void
    MoveCursor() override {
        // Scan cursors receive the absolute segment position on every call.
        // A short-circuited compare window therefore advances only execution
        // state; the next evaluated call seeks both cursors forward.
        if (!has_offset_input_) {
            current_data_global_pos_ += GetNextBatchSize();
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
        return std::nullopt;
    }

    const std::shared_ptr<const milvus::expr::CompareExpr>&
    compare_expr() const noexcept {
        return expr_;
    }

    bool
    CanExecuteAllAtOnce() const override {
        return false;
    }

 private:
    // The single sequential execution position of this expression. Scan
    // cursors are addressed by absolute segment offset, so the position must
    // not depend on a later published chunk layout.
    int64_t
    GetCurrentRows() {
        return current_data_global_pos_;
    }

    // The published raw column generation of one side, preferring the bound
    // request snapshot. Index-only fields have no raw column.
    std::shared_ptr<ColumnInterface>
    CaptureDataColumn(FieldId field_id) const {
        if (snapshot_ != nullptr) {
            return snapshot_->GetDataScanResources(field_id).first;
        }
        return segment_->GetColumn(field_id);
    }

    int64_t
    GetNextBatchSize();

    bool
    CanUseBothDataCompare();

    template <typename T>
    static ColumnInterface::TargetType
    DataTargetType() {
        return milvus::TargetTypeOf<T>();
    }

    // Finite offset input goes through one Take per column, preserving order,
    // duplicates and nulls. Returns -1 when either column cannot serve Take.
    template <typename T, typename U, typename FUNC, typename... ValTypes>
    int64_t
    ProcessBothDataByOffsetsByTake(FUNC func,
                                   OffsetVector* input,
                                   TargetBitmapView res,
                                   TargetBitmapView valid_res,
                                   const ValTypes&... values) {
        auto left_column = CaptureDataColumn(left_field_);
        auto right_column = CaptureDataColumn(right_field_);
        if (left_column == nullptr || right_column == nullptr) {
            return -1;
        }

        const auto offset_view = ColumnInterface::OffsetView::From(
            input->data(), static_cast<int64_t>(input->size()));
        auto left_take = left_column->Take(
            op_ctx_,
            ColumnInterface::TakeOptions{offset_view, DataTargetType<T>()});
        auto right_take = right_column->Take(
            op_ctx_,
            ColumnInterface::TakeOptions{offset_view, DataTargetType<U>()});
        if (left_take == nullptr || right_take == nullptr) {
            return -1;
        }
        const auto size = static_cast<int64_t>(input->size());
        AssertInfo(left_take->Size() == size && right_take->Size() == size,
                   "compare take sizes ({}, {}) do not match input {}",
                   left_take->Size(),
                   right_take->Size(),
                   size);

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
                func.template operator()<FilterType::sequential>(
                    left_data, right_data, nullptr, size, res, values...);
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
                func.template operator()<FilterType::random>(left_data + i,
                                                             right_data + i,
                                                             nullptr,
                                                             1,
                                                             res + i,
                                                             values...);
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
                const auto& left = *left_item.value;
                const auto& right = *right_item.value;
                func.template operator()<FilterType::random>(
                    &left, &right, nullptr, 1, res + i, values...);
            }
        }
        return size;
    }

    template <typename T, typename U, typename FUNC, typename... ValTypes>
    int64_t
    TryProcessBothDataByScan(FUNC func,
                             int64_t real_batch_size,
                             TargetBitmapView res,
                             TargetBitmapView valid_res,
                             size_t& processed_cursor,
                             const ValTypes&... values) {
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
            auto left_cursor =
                left_data_column_->Scan(op_ctx_,
                                        ColumnInterface::ScanOptions::ForData(
                                            window_start, DataTargetType<T>()));
            auto right_cursor = right_data_column_->Scan(
                op_ctx_,
                ColumnInterface::ScanOptions::ForData(window_start,
                                                      DataTargetType<U>()));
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
                AssertInfo(
                    left_row == expected_row && right_row == expected_row,
                    "compare data scan row mismatch, left {}, right "
                    "{}, expected {}",
                    left_row,
                    right_row,
                    expected_row);

                auto size = std::min<int64_t>(
                    {real_batch_size - processed_size,
                     left_data_batch.size - left_data_batch_pos,
                     right_data_batch.size - right_data_batch_pos});
                const auto* left_data =
                    left_data_batch.values.data_as<T>() + left_data_batch_pos;
                const auto* right_data =
                    right_data_batch.values.data_as<U>() + right_data_batch_pos;

                const auto left_validity =
                    left_data_batch.validity.Subview(left_data_batch_pos);
                const auto right_validity =
                    right_data_batch.validity.Subview(right_data_batch_pos);
                if constexpr (IsCompareStringViewType<T> ||
                              IsCompareStringViewType<U>) {
                    if (!left_validity && !right_validity) {
                        func(left_data,
                             right_data,
                             nullptr,
                             size,
                             res + processed_size,
                             values...);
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
                                func(left_data + run_start,
                                     right_data + run_start,
                                     nullptr,
                                     row - run_start,
                                     res + processed_size + run_start,
                                     values...);
                                continue;
                            }
                            res[processed_size + row] = false;
                            valid_res[processed_size + row] = false;
                            ++processed_cursor;
                            ++row;
                        }
                    }
                } else {
                    func(left_data,
                         right_data,
                         nullptr,
                         size,
                         res + processed_size,
                         values...);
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

    template <typename OpType>
    VectorPtr
    ExecCompareWithValueLookup(OpType op, EvalCtx& context);

    ColumnVectorPtr
    GatherValues(const ValueLookupSource& source,
                 DataType data_type,
                 const int64_t* offsets,
                 int64_t count) const;

    VectorPtr
    ExecCompareExprDispatcherForHybridSegment(EvalCtx& context);

    VectorPtr
    ExecCompareExprDispatcherForBothDataSegment(EvalCtx& context);

    template <typename T>
    VectorPtr
    ExecCompareLeftType(EvalCtx& context);

    template <typename T, typename U>
    VectorPtr
    ExecCompareRightType(EvalCtx& context);

    void
    RecordCompareExplain(bool left_used_index,
                         bool right_used_index,
                         int64_t batch_rows);

 private:
    const FieldId left_field_;
    const FieldId right_field_;
    bool is_left_indexed_;
    bool is_right_indexed_;
    int64_t current_data_global_pos_{0};

    const segcore::SegmentInternalInterface* segment_;
    const int64_t active_count_;
    const segcore::SegmentReadSnapshot* snapshot_{nullptr};
    int64_t batch_size_;
    bool explain_recorded_{false};
    IndexDecision left_explain_;
    IndexDecision right_explain_;
    std::shared_ptr<const milvus::expr::CompareExpr> expr_;
    ValueLookupSource left_value_lookup_;
    ValueLookupSource right_value_lookup_;
    std::optional<bool> can_use_both_data_compare_;
    bool data_scan_initialized_{false};
    // Keep both published column generations and their forward-only cursors
    // alive for the expression lifetime.
    std::shared_ptr<ColumnInterface> left_data_column_{nullptr};
    std::shared_ptr<ColumnInterface> right_data_column_{nullptr};
    std::unique_ptr<ColumnInterface::ScanCursor> left_data_scan_cursor_;
    std::unique_ptr<ColumnInterface::ScanCursor> right_data_scan_cursor_;

    static void
    AssertDataScanBatch(bool returned,
                        const ColumnInterface::ScanBatch& batch,
                        int64_t expected_row,
                        int64_t max_rows) {
        AssertInfo(returned && !batch.values.empty() && batch.size > 0 &&
                       batch.row_id_start == expected_row &&
                       batch.size <= max_rows,
                   "invalid compare data scan batch [{}, {}) for request "
                   "[{}, {})",
                   batch.row_id_start,
                   batch.row_id_start + batch.size,
                   expected_row,
                   expected_row + max_rows);
    }
};
}  //namespace exec
}  // namespace milvus
