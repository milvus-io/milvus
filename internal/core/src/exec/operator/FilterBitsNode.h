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

#include <cstddef>
#include <memory>
#include <optional>
#include <string>

#include "common/Types.h"
#include "exec/Driver.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprCache.h"
#include "exec/operator/Operator.h"
#include "exec/QueryContext.h"

namespace milvus {
namespace exec {

bool
ConvertPredicateToFilteredBitset(TargetBitmapView data,
                                 TargetBitmapView valid,
                                 size_t size);

void
ConvertPredicateToFilteredBitset(ColumnVector& column);

class PhyFilterBitsNode : public Operator {
 public:
    PhyFilterBitsNode(
        int32_t operator_id,
        DriverContext* ctx,
        const std::shared_ptr<const plan::FilterBitsNode>& filter);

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
    IsFinished() override;

    void
    Close() override {
        Operator::Close();
        if (exprs_ != nullptr) {
            exprs_->Clear();
        }
    }

    BlockingReason
    IsBlocked(ContinueFuture* /* unused */) override {
        return BlockingReason::kNotBlocked;
    }

    bool
    AllInputProcessed();

    virtual std::string
    ToString() const override {
        return "PhyFilterBitsNode";
    }

    void
    PrefetchAsync(const std::shared_ptr<folly::CPUThreadPoolExecutor>
                      prefetch_pool) override;

    void
    WaitPrefetch() override {
        if ((!cache_ || !cache_->skip_prefetch) &&
            query_context_->offset_predicate == nullptr && exprs_ != nullptr) {
            exprs_->WaitPrefetch();
        }
    }

 private:
    struct FilterCache {
        ExprResCacheManager::Key key;
        // Zero is the explicit two-stage request path.
        uint64_t policy_epoch;
        bool looked_up = false;
        bool skip_prefetch = false;
        RowVectorPtr output{};
    };

    void
    LookupFilter();

    void
    StoreFilter(TargetBitmapView data);

    void
    EnsureSequentialExprSetInitialized();
    void
    EnsureDeferredFilterAdmitted();

    std::shared_ptr<const plan::FilterBitsNode> filter_node_;
    expr::TypedExprPtr filter_expr_;
    bool deferred_admission_checked_ = false;
    std::unique_ptr<ExprSet> exprs_;
    QueryContext* query_context_;
    int64_t num_processed_rows_;
    int64_t need_process_rows_;
    std::optional<FilterCache> cache_;
};
}  // namespace exec
}  // namespace milvus
