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
#include <stdint.h>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "segcore/json_stats/bson_inverted.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

class PhyExistsFilterExpr : public SegmentExpr {
 public:
    PhyExistsFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::ExistsExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const query::PlanOptions& plan_options = {},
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
                      true,
                      false,
                      plan_options,
                      snapshot),
          expr_(expr) {
        // DetermineExecPath();
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    PrefetchJsonStatsPath(OpContext* ctx,
                          index::JsonKeyStats& stats,
                          const std::string& pointer) const override;

    bool
    SupportsRawExprCache() const override {
        return !expr_->column_.element_level_;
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
    SupportsJsonStatsExecPath() const override {
        return true;
    }

    std::optional<ExprIndexRequirement>
    GetIndexRequirement() const override;

    void
    SetFilterNegated(bool negated) override {
        filter_negated_ = negated;
        // Negated EXISTS may repair legacy stats. Bypass result caching for
        // stats-capable paths rather than maintaining a separate cache key.
        SetResultCacheAllowed(expr_->IsResultCacheAllowed() &&
                              !(negated && CanUseJsonStatsAtInit()));
    }

    void
    DetermineExecPath() override;

 private:
    VectorPtr
    EvalJsonExistsForDataSegment(EvalCtx& context);

    VectorPtr
    EvalJsonExistsForIndex();

    VectorPtr
    EvalJsonExistsForDataSegmentByStats();

    void
    RecheckLegacyJsonStatsExists(TargetBitmapView result);

 private:
    bool filter_negated_{false};
    std::shared_ptr<const milvus::expr::ExistsExpr> expr_;
    PinWrapper<index::BsonInvertedIndex*> bson_index_{nullptr};
};
}  //namespace exec
}  // namespace milvus
