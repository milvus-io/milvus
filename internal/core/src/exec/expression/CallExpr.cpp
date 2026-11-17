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

#include <algorithm>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/Tracer.h"
#include "common/Vector.h"
#include "exec/expression/CallExpr.h"
#include "exec/expression/ColumnExpr.h"
#include "exec/expression/EvalCtx.h"
#include "opentelemetry/trace/span.h"

namespace milvus {
namespace exec {

namespace {

template <typename Fn>
void
ForEachColumnOperand(const ExprPtr& node, Fn&& fn) {
    if (!node) {
        return;
    }
    if (auto col = std::dynamic_pointer_cast<PhyColumnExpr>(node);
        col != nullptr) {
        fn(*col);
        return;
    }
    if (auto nested_call = std::dynamic_pointer_cast<PhyCallExpr>(node);
        nested_call != nullptr) {
        for (const auto& child : nested_call->GetInputsRef()) {
            ForEachColumnOperand(child, fn);
        }
    }
}

FieldId
FirstLogicalColumnFieldId(const expr::TypedExprPtr& node) {
    if (!node) {
        return FieldId(0);
    }
    if (auto col =
            std::dynamic_pointer_cast<const milvus::expr::ColumnExpr>(node);
        col != nullptr) {
        return col->GetColumn().field_id_;
    }
    if (auto nested_call =
            std::dynamic_pointer_cast<const milvus::expr::CallExpr>(node);
        nested_call != nullptr) {
        for (const auto& child : nested_call->inputs()) {
            auto fid = FirstLogicalColumnFieldId(child);
            if (fid.get() != 0) {
                return fid;
            }
        }
    }
    return FieldId(0);
}

}  // namespace

void
PhyCallExpr::RecordExplainDecision() {
    if (explain_ == nullptr || explain_recorded_ || expr_id() == 0) {
        return;
    }
    explain_recorded_ = true;
    for (const auto& input : this->inputs_) {
        ForEachColumnOperand(input, [&](const PhyColumnExpr& col) {
            auto info = col.ResolveExplainInfo();
            for (auto& group : operand_groups_) {
                if (group.info.SameGroup(info)) {
                    group.cols.push_back(&col);
                    return;
                }
            }
            explain_->RecordDecision(expr_id(), info);
            explain_->AddOperandScan(expr_id(), info, 0, 0);
            operand_groups_.push_back(OperandExplainGroup{
                .info = std::move(info),
                .cols = {&col},
            });
        });
    }
    if (!operand_groups_.empty()) {
        return;
    }
    FieldId field_id(0);
    for (const auto& param : expr_->inputs()) {
        field_id = FirstLogicalColumnFieldId(param);
        if (field_id.get() != 0) {
            break;
        }
    }
    explain_->RecordDecision(field_id,
                             expr_id(),
                             /*used_index=*/false,
                             /*index_id=*/0,
                             /*family=*/"",
                             /*nested=*/false,
                             /*path=*/"",
                             DeclineReason::NoIndexOnField);
}

void
PhyCallExpr::Eval(EvalCtx& context, VectorPtr& result) {
    tracer::AutoSpan span("PhyCallExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("function_name", expr_->fun_name());
    RecordExplainDecision();

    auto offset_input = context.get_offset_input();
    SetHasOffsetInput(offset_input != nullptr);
    AssertInfo(inputs_.size() == expr_->inputs().size(),
               "logical call expr needs {} inputs, but {} inputs are provided",
               expr_->inputs().size(),
               inputs_.size());
    std::vector<VectorPtr> args;
    for (auto& input : this->inputs_) {
        VectorPtr arg_result;
        input->Eval(context, arg_result);
        args.push_back(std::move(arg_result));
    }
    RowVector row_vector(std::move(args));
    this->expr_->function_ptr()(row_vector, result);
    if (explain_ != nullptr && expr_id() != 0 && result != nullptr &&
        !operand_groups_.empty()) {
        const int64_t batch_rows = static_cast<int64_t>(result->size());
        if (batch_rows > 0) {
            int64_t max_raw_rows = 0;
            for (const auto& group : operand_groups_) {
                int64_t group_idx = 0;
                int64_t group_raw = 0;
                for (const auto* col : group.cols) {
                    if (col->LastBatchUsedValueReader()) {
                        group_idx = std::max(group_idx, batch_rows);
                    } else {
                        group_raw = std::max(group_raw, col->LastRawReadRows());
                    }
                }
                max_raw_rows = std::max(max_raw_rows, group_raw);
                if (group_idx > 0 || group_raw > 0) {
                    explain_->AddOperandScan(
                        expr_id(), group.info, group_idx, group_raw);
                }
            }
            if (max_raw_rows > 0) {
                ExplainRecorder::AddSlotRawScan(explain_slot(), max_raw_rows);
            }
        }
    }
}

}  // namespace exec
}  // namespace milvus
