// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <memory>
#include "common/Vector.h"
#include "exec/expression/Element.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "pb/plan.pb.h"

namespace milvus::exec {

class PhyTimestamptzArithCompareExpr : public SegmentExpr {
 public:
    PhyTimestamptzArithCompareExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::TimestamptzArithCompareExpr>&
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
                      DataType::TIMESTAMPTZ,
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

    // Eval never reads the mask, but it can throw on a row's value (the
    // interval arithmetic can leave the representable range). The caller must
    // keep the mask so that it still skips a batch in which an earlier clause
    // left no row.
    bool
    ConsumesBitmapInput() const override {
        return true;
    }

    void
    DetermineExecPath() override;

    bool
    SupportsRawExprCache() const override {
        return !expr_->column_.element_level_;
    }

    // Raw data is the designed path whenever it exists; an index on the field
    // is only a fallback value source.
    bool
    ReportsIndexDecline() const override {
        return false;
    }

    std::string
    ToString() const override;

    bool
    IsSource() const override {
        return true;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

 private:
    // `candidates` is SelectiveBitmapInput() of this batch's bitmap_input: empty
    // unless the bitmap excludes a position.
    template <typename T>
    VectorPtr
    ExecCompareVisitorImpl(OffsetVector* input,
                           const TargetBitmapView& candidates);

    template <typename T>
    VectorPtr
    ExecCompareVisitorImplForAll(OffsetVector* input,
                                 const TargetBitmapView& candidates);

    template <typename T>
    VectorPtr
    ExecCompareVisitorImplForIndex(OffsetVector* input,
                                   const TargetBitmapView& candidates);

 private:
    std::shared_ptr<const milvus::expr::TimestamptzArithCompareExpr> expr_;
    bool arg_inited_{false};
    proto::plan::Interval interval_;
    SingleElement compare_value_;
};

}  // namespace milvus::exec
