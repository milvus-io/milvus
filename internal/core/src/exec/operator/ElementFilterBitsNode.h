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

#include <memory>
#include <string>

#include "exec/Driver.h"
#include "exec/expression/Expr.h"
#include "exec/operator/Operator.h"
#include "exec/QueryContext.h"
#include "common/StructElementOffsets.h"
#include "expr/ITypeExpr.h"

namespace milvus {
namespace exec {

class PhyElementFilterBitsNode : public Operator {
 public:
    PhyElementFilterBitsNode(
        int32_t operator_id,
        DriverContext* ctx,
        const std::shared_ptr<const plan::ElementFilterBitsNode>&
            element_filter_bits_node);

    bool
    IsFilter() const override {
        return true;
    }

    bool
    NeedInput() const override {
        return !input_;
    }

    void
    AddInput(RowVectorPtr& input) override;

    RowVectorPtr
    GetOutput() override;

    bool
    IsFinished() override {
        return is_finished_;
    }

    void
    Close() override {
        Operator::Close();
        if (element_exprs_) {
            if (auto* explain = query_context_->get_explain().get();
                explain != nullptr) {
                explain->AddOpPrefetchWaitNs(get_operator_id(),
                                             element_exprs_->PrefetchWaitNs());
            }
            element_exprs_->Clear();
        }
    }

    BlockingReason
    IsBlocked(ContinueFuture* /* unused */) override {
        return BlockingReason::kNotBlocked;
    }

    void
    PrefetchAsync(const std::shared_ptr<folly::CPUThreadPoolExecutor>
                      prefetch_pool) override {
        element_exprs_->PrefetchAsync(prefetch_pool);
    }

    void
    WaitPrefetch() override {
        element_exprs_->WaitPrefetch();
    }

    std::string
    ToString() const override {
        return "PhyElementFilterBitsNode";
    }

 private:
    friend class ElementFilterBitsNodeCandidateTest;

    std::pair<TargetBitmap, TargetBitmap>
    EvaluateElementExpression(
        const TargetBitmapView& doc_bitset,
        const TargetBitmapView& doc_bitset_valid,
        const IStructElementOffsets* struct_element_offsets);

    std::unique_ptr<ExprSet> element_exprs_;
    QueryContext* query_context_;
    int64_t batch_size_;
    std::string struct_name_;
    bool is_finished_{false};
};

}  // namespace exec
}  // namespace milvus
