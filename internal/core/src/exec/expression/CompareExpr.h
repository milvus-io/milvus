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

template <typename T, typename U>
inline bool
CompareColumnValuesRuntime(proto::plan::OpType op,
                           const T& left,
                           const U& right) {
    switch (op) {
        case proto::plan::OpType::Equal:
            return left == right;
        case proto::plan::OpType::NotEqual:
            return left != right;
        case proto::plan::OpType::GreaterThan:
            return left > right;
        case proto::plan::OpType::LessThan:
            return left < right;
        case proto::plan::OpType::GreaterEqual:
            return left >= right;
        case proto::plan::OpType::LessEqual:
            return left <= right;
        case proto::plan::OpType::PrefixMatch:
            if constexpr (IsCompareStringViewType<T> &&
                          IsCompareStringViewType<U>) {
                return PrefixMatch(left, right);
            } else {
                ThrowInfo(OpTypeInvalid,
                          "PrefixMatch only supports string compare expr");
            }
        default:
            ThrowInfo(
                OpTypeInvalid,
                fmt::format("unsupported op_type:{} for compare expr", op));
    }
    return false;
}

template <typename T, typename U, proto::plan::OpType op>
inline bool
CompareColumnValues(const T& left, const U& right) {
    return CompareColumnValuesRuntime(op, left, right);
}

inline milvus::bitset::CompareOpType
ToBitsetCompareOp(proto::plan::OpType op) {
    switch (op) {
        case proto::plan::OpType::Equal:
            return milvus::bitset::CompareOpType::EQ;
        case proto::plan::OpType::NotEqual:
            return milvus::bitset::CompareOpType::NE;
        case proto::plan::OpType::GreaterThan:
            return milvus::bitset::CompareOpType::GT;
        case proto::plan::OpType::LessThan:
            return milvus::bitset::CompareOpType::LT;
        case proto::plan::OpType::GreaterEqual:
            return milvus::bitset::CompareOpType::GE;
        case proto::plan::OpType::LessEqual:
            return milvus::bitset::CompareOpType::LE;
        default:
            ThrowInfo(OpTypeInvalid,
                      fmt::format(
                          "unsupported op_type:{} for CompareElementFunc", op));
    }
}

template <typename T, typename U, FilterType filter_type>
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#endif
void
EvalCompareElement(const T* left,
                   const U* right,
                   size_t size,
                   TargetBitmapView res,
                   const TargetBitmapView& bitmap_input,
                   size_t start_cursor,
                   proto::plan::OpType op,
                   const int32_t* offsets = nullptr) {
    if constexpr (filter_type == FilterType::random) {
        for (size_t i = 0; i < size; ++i) {
            auto offset = (offsets != nullptr) ? offsets[i] : i;
            res[i] =
                CompareColumnValuesRuntime(op, left[offset], right[offset]);
        }
        return;
    }

    if (!bitmap_input.empty()) {
        ForEachActiveRow(bitmap_input, start_cursor, size, [&](int i) {
            res[i] = CompareColumnValuesRuntime(op, left[i], right[i]);
        });
        return;
    }

    if constexpr (IsCompareStringViewType<T> || IsCompareStringViewType<U>) {
        for (size_t i = 0; i < size; ++i) {
            res[i] = CompareColumnValuesRuntime(op, left[i], right[i]);
        }
        return;
    } else {
        const auto cmp_op = ToBitsetCompareOp(op);
        res.inplace_compare_column<T, U>(left, right, size, cmp_op);
    }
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
        EvalCompareElement<T, U, filter_type>(
            left, right, size, res, bitmap_input, start_cursor, op, offsets);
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

    bool
    CanExecuteAllAtOnce() const override {
        return false;
    }

 private:
    using ChunkEvalFn = void (*)(void* ctx,
                                 const void* left,
                                 const void* right,
                                 int size,
                                 TargetBitmapView res);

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

    int64_t
    TryProcessBothDataByScanErased(ColumnInterface::TargetType left_target,
                                   int32_t left_byte_width,
                                   ColumnInterface::TargetType right_target,
                                   int32_t right_byte_width,
                                   bool is_string_compare,
                                   int64_t real_batch_size,
                                   TargetBitmapView res,
                                   TargetBitmapView valid_res,
                                   size_t& processed_cursor,
                                   ChunkEvalFn chunk_eval,
                                   void* eval_ctx);

    // Non-templated take helper for the owned-take path; falls back to the
    // caller's typed Access<T>/Access<U> path when either TakeResult is lazy.
    bool
    FetchBothDataTake(ColumnInterface::TargetType left_target,
                      ColumnInterface::TargetType right_target,
                      OffsetVector* input,
                      TakeResultPtr& left_take,
                      TakeResultPtr& right_take);

    template <typename T, typename U>
    int64_t
    ProcessBothDataByOffsetsByTake(OffsetVector* input,
                                   TargetBitmapView res,
                                   TargetBitmapView valid_res,
                                   const TargetBitmapView& bitmap_input,
                                   size_t& processed_cursor);

    VectorPtr
    ExecCompareWithValueLookup(EvalCtx& context);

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
