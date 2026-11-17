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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Types_fwd.h"
#include "common/Utils.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/expression/ColumnExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"

namespace milvus {
namespace exec {

class PhyCallExpr : public Expr {
 public:
    PhyCallExpr(std::vector<std::shared_ptr<Expr>> input,
                const std::shared_ptr<const milvus::expr::CallExpr>& expr,
                const std::string& name,
                milvus::OpContext* op_ctx,
                int64_t active_count,
                int64_t batch_size)
        : Expr(DataType::BOOL, std::move(input), name, op_ctx),
          expr_(expr),
          active_count_(active_count),
          batch_size_(batch_size) {
        AssertInfo(
            batch_size_ > 0,
            fmt::format("expr batch size should greater than zero, but now: {}",
                        batch_size_));
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    MoveCursor() override {
        if (!has_offset_input_) {
            for (const auto& input : inputs_) {
                input->MoveCursor();
            }
        }
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    bool
    IsSource() const override {
        return false;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return std::nullopt;
    }

    bool
    CanExecuteAllAtOnce() const override {
        for (const auto& input : inputs_) {
            if (!input->CanExecuteAllAtOnce()) {
                return false;
            }
        }
        return true;
    }

    void
    SetExecuteAllAtOnce() override {
        batch_size_ = active_count_;
        for (auto& input : inputs_) {
            input->SetExecuteAllAtOnce();
        }
    }

 private:
    void
    RecordExplainDecision();

    std::shared_ptr<const milvus::expr::CallExpr> expr_;

    int64_t active_count_{0};

    struct OperandExplainGroup {
        IndexDecision info;
        std::vector<const PhyColumnExpr*> cols;
    };

    const segcore::SegmentInternalInterface* segment_;
    int64_t batch_size_;
    bool explain_recorded_{false};
    std::vector<OperandExplainGroup> operand_groups_;
};

}  // namespace exec
}  // namespace milvus
