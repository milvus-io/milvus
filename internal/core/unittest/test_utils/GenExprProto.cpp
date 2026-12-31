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

#include "test_utils/GenExprProto.h"

#include <cassert>
#include <string_view>
#include <typeinfo>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "exec/ExplainRecorder.h"
#include "exec/expression/Expr.h"
#include "exec/expression/Utils.h"
#include "expr/ITypeExpr.h"
#include "plan/PlanNode.h"
#include "query/PlanNode.h"

namespace milvus::test {

ColumnVectorPtr
GetColumnVectorForTest(const VectorPtr& result) {
    if (auto convert_vector =
            std::dynamic_pointer_cast<milvus::ColumnVector>(result)) {
        return convert_vector;
    }

    if (result != nullptr &&
        std::string_view(typeid(*result).name()) ==
            std::string_view(typeid(milvus::ColumnVector).name())) {
        return std::static_pointer_cast<milvus::ColumnVector>(result);
    }

    return milvus::exec::GetColumnVector(result);
}

proto::plan::ColumnInfo*
GenColumnInfo(int64_t field_id,
              proto::schema::DataType field_type,
              bool auto_id,
              bool is_pk,
              proto::schema::DataType element_type,
              bool nullable) {
    auto column_info = new proto::plan::ColumnInfo();
    column_info->set_field_id(field_id);
    column_info->set_data_type(field_type);
    column_info->set_is_autoid(auto_id);
    column_info->set_is_primary_key(is_pk);
    column_info->set_element_type(element_type);
    column_info->set_nullable(nullable);
    return column_info;
}

proto::plan::NullExpr*
GenNullExpr(NullExprType op) {
    auto null_expr = new proto::plan::NullExpr();
    null_expr->set_op(op);
    return null_expr;
}

std::unique_ptr<proto::plan::Expr>
GenExpr() {
    return std::make_unique<proto::plan::Expr>();
}

std::shared_ptr<milvus::plan::PlanNode>
CreateRetrievePlanByExpr(std::shared_ptr<milvus::expr::ITypeExpr> expr) {
    auto init_plannode_id = std::stoi(DEFAULT_PLANNODE_ID);
    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;

    plannode =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    plannode = std::make_shared<milvus::plan::MvccNode>(
        std::to_string(init_plannode_id++), sources);
    return plannode;
}

std::shared_ptr<milvus::plan::PlanNode>
CreateRetrievePlanForRandomSample(
    float sample_factor, std::shared_ptr<milvus::expr::ITypeExpr> expr) {
    auto init_plannode_id = std::stoi(DEFAULT_PLANNODE_ID);
    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;

    if (expr) {
        plannode = std::make_shared<plan::FilterBitsNode>(
            std::to_string(init_plannode_id++), expr, sources);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
    }

    plannode = std::make_shared<plan::RandomSampleNode>(
        DEFAULT_PLANNODE_ID, sample_factor, sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    plannode = std::make_shared<milvus::plan::MvccNode>(
        std::to_string(init_plannode_id++), sources);
    return plannode;
}

std::shared_ptr<milvus::plan::PlanNode>
CreateSearchPlanByExpr(std::shared_ptr<milvus::expr::ITypeExpr> expr) {
    auto init_plannode_id = std::stoi(DEFAULT_PLANNODE_ID);
    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;

    plannode =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    plannode = std::make_shared<milvus::plan::MvccNode>(
        std::to_string(init_plannode_id++), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    plannode = std::make_shared<milvus::plan::VectorSearchNode>(
        std::to_string(init_plannode_id++), sources);

    return plannode;
}

namespace {

ColumnVectorPtr
gen_filter_res_impl(milvus::plan::PlanNode* plan_node,
                    const milvus::segcore::SegmentInternalInterface* segment,
                    uint64_t active_count,
                    uint64_t timestamp,
                    FixedVector<int32_t>* offsets,
                    int32_t consistency_level,
                    std::shared_ptr<milvus::exec::ExplainRecorder> explain,
                    const milvus::query::PlanOptions& plan_options) {
    auto filter_node = dynamic_cast<milvus::plan::FilterBitsNode*>(plan_node);
    assert(filter_node != nullptr);
    std::vector<milvus::expr::TypedExprPtr> filters;
    filters.emplace_back(filter_node->filter());
    auto query_context =
        std::make_shared<milvus::exec::QueryContext>(DEAFULT_QUERY_ID,
                                                     segment,
                                                     active_count,
                                                     timestamp,
                                                     0,
                                                     consistency_level,
                                                     plan_options);
    // The production path hands the recorder down from the filter node; this
    // helper builds the contexts directly, so it wires them itself.
    query_context->set_explain(explain);

    std::unique_ptr<milvus::exec::ExecContext> exec_context =
        std::make_unique<milvus::exec::ExecContext>(query_context.get());
    exec_context->set_explain(explain);
    auto exprs_ =
        std::make_unique<milvus::exec::ExprSet>(filters, exec_context.get());
    std::vector<VectorPtr> results_;
    milvus::exec::EvalCtx eval_ctx(exec_context.get(), offsets);
    exprs_->Eval(0, 1, true, eval_ctx, results_);

    AssertInfo(results_.size() == 1 && results_[0] != nullptr,
               "gen_filter_res expects exactly one non-null result");
    return GetColumnVectorForTest(results_[0]);
}

}  // namespace

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets,
               int32_t consistency_level) {
    return gen_filter_res_impl(plan_node,
                               segment,
                               active_count,
                               timestamp,
                               offsets,
                               consistency_level,
                               nullptr,
                               milvus::query::PlanOptions());
}

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets,
               std::shared_ptr<milvus::exec::ExplainRecorder> explain) {
    return gen_filter_res_impl(plan_node,
                               segment,
                               active_count,
                               timestamp,
                               offsets,
                               0,
                               std::move(explain),
                               milvus::query::PlanOptions());
}

ColumnVectorPtr
gen_filter_res(milvus::plan::PlanNode* plan_node,
               const milvus::segcore::SegmentInternalInterface* segment,
               uint64_t active_count,
               uint64_t timestamp,
               FixedVector<int32_t>* offsets,
               std::shared_ptr<milvus::exec::ExplainRecorder> explain,
               const milvus::query::PlanOptions& plan_options) {
    return gen_filter_res_impl(plan_node,
                               segment,
                               active_count,
                               timestamp,
                               offsets,
                               0,
                               std::move(explain),
                               plan_options);
}

}  // namespace milvus::test
