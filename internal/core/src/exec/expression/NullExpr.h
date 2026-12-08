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

#include <fmt/core.h>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

class PhyNullExpr : public SegmentExpr {
 public:
    PhyNullExpr(std::vector<std::shared_ptr<Expr>> input,
                const std::shared_ptr<const milvus::expr::NullExpr>& expr,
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
    MoveCursor() override;

    bool
    CanExecuteAllAtOnce() const override;

    std::optional<ExprIndexRequirement>
    GetIndexRequirement() const override;

    void
    DetermineExecPath() override;

    void
    PrefetchRawData() override;

    // A nested (JSON path) index cannot answer IS NULL on the column, and the
    // expression drops it on purpose; that is not a declined index.
    bool
    ReportsIndexDecline() const override {
        return false;
    }

    bool
    UsesRawDataForNoRawDataCheck() const override {
        // Non-nullable columns evaluate IS NULL / IS NOT NULL via PreCheckNullable
        // without raw data (e.g., indexed non-nullable fields or direct C++ plans;
        // cgo CheckExternalFieldsInLoadedManifest still gates unindexed fields).
        if (!expr_->column_.element_level_ &&
            (IsOrdinaryVectorDataType(expr_->column_.data_type_) ||
             !expr_->column_.nullable_)) {
            return false;
        }
        return SegmentExpr::UsesRawDataForNoRawDataCheck();
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    bool
    IsSource() const override {
        return true;
    }

    bool
    IsNullOnlyOffsetLookup() const override {
        return null_reader_ != nullptr && (!selected_index_entry_.has_value() ||
                                           !selected_index_entry_->caps.nested);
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
    ColumnVectorPtr
    PreCheckNullable(OffsetVector* input);

    ColumnVectorPtr
    BuildNullResult(TargetBitmap&& field_valid) const;

    VectorPtr
    ExecVectorNull(OffsetVector* input);

    VectorPtr
    ExecElementLevelNull(OffsetVector* input);

    template <typename T>
    VectorPtr
    ExecVisitorImpl(OffsetVector* input);

 private:
    std::shared_ptr<const milvus::expr::NullExpr> expr_;
    int64_t precheck_pos_{0};
};
}  //namespace exec
}  // namespace milvus
