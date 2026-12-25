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
#include <cstdint>
#include <fmt/core.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "common/type_c.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ValueLookupSource.h"
#include "expr/ITypeExpr.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

class PhyColumnExpr : public Expr {
 public:
    PhyColumnExpr(std::vector<std::shared_ptr<Expr>> input,
                  const std::shared_ptr<const milvus::expr::ColumnExpr>& expr,
                  const std::string& name,
                  milvus::OpContext* op_ctx,
                  const segcore::SegmentInternalInterface* segment,
                  int64_t active_count,
                  int64_t batch_size,
                  const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : Expr(expr->type(), std::move(input), name, op_ctx),
          segment_(segment),
          active_count_(active_count),
          snapshot_(snapshot),
          batch_size_(batch_size),
          expr_(expr),
          value_lookup_(segment,
                        op_ctx,
                        expr->GetColumn().field_id_,
                        expr->GetColumn().data_type_,
                        active_count,
                        snapshot) {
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
            const auto& col = expr_->GetColumn();
            const bool is_json = col.data_type_ == DataType::JSON;
            out.push_back(IndexAccess{
                .target =
                    HintTarget{
                        .field_id = col.field_id_,
                        .is_json = is_json,
                        .json_path =
                            is_json ? milvus::Json::pointer(col.nested_path_)
                                    : std::string{},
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
        if (!has_offset_input_) {
            current_row_ += GetNextBatchSize();
        }
    }

    bool
    HasValueReader() const {
        return value_lookup_.HasReader();
    }

    bool
    LastBatchUsedValueReader() const {
        return last_batch_used_value_reader_;
    }

    int64_t
    LastRawReadRows() const {
        return last_raw_read_rows_;
    }

    IndexDecision
    ResolveExplainInfo() const {
        return value_lookup_.ResolveExplainDecision(
            expr_->GetColumn().field_id_);
    }

 private:
    int64_t
    GetNextBatchSize() const {
        return std::min(batch_size_, active_count_ - current_row_);
    }

    template <typename T>
    VectorPtr
    DoEval(OffsetVector* input = nullptr);

    template <typename T>
    VectorPtr
    DoEvalFromValueReader(OffsetVector* input);

    template <typename T>
    bool
    GatherFromValueReader(const int64_t* offsets,
                          int64_t count,
                          T* values,
                          TargetBitmapView valid);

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
        return expr_->GetColumn();
    }

    bool
    CanExecuteAllAtOnce() const override {
        return false;
    }

    int64_t current_row_{0};
    int64_t last_raw_read_rows_{0};
    bool last_batch_used_value_reader_{false};
    const segcore::SegmentInternalInterface* segment_;
    const int64_t active_count_;
    const segcore::SegmentReadSnapshot* snapshot_{nullptr};
    std::shared_ptr<ColumnInterface> data_column_;
    ScanResult scan_cursor_;
    int64_t batch_size_;
    std::shared_ptr<const milvus::expr::ColumnExpr> expr_;
    ValueLookupSource value_lookup_;
};

}  //namespace exec
}  // namespace milvus
