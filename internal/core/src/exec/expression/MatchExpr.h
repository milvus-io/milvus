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
#include <mutex>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/expression/Expr.h"
#include "segcore/SegmentChunkReader.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

class PhyMatchFilterExpr : public Expr {
 public:
    PhyMatchFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::MatchExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size)
        : Expr(DataType::BOOL, std::move(input), name, op_ctx),
          expr_(expr),
          segment_(segment),
          segment_chunk_reader_(op_ctx, segment, active_count),
          active_count_(active_count),
          batch_size_(batch_size) {
        size_per_chunk_ = segment_->size_per_chunk();
        // MaskUndeterminedGrowingRows needs UNKNOWN from uncommitted text
        // predicates, including those nested under AND or OR.
        if (segment_->type() != SegmentType::Growing ||
            !HasTextPredicate(expr_)) {
            inputs_[0]->MarkNullRejecting();
        }
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    MoveCursor() override {
        if (!has_offset_input_) {
            int64_t real_batch_size =
                current_pos_ + batch_size_ >= active_count_
                    ? active_count_ - current_pos_
                    : batch_size_;
            current_pos_ += real_batch_size;
            for (auto& input : inputs_) {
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
        return true;
    }

    void
    SetSnapshot(const segcore::SegmentReadSnapshot* snapshot) override {
        segment_chunk_reader_.SetSnapshot(snapshot);
    }

    void
    MarkNullRejecting() override {
        null_rejecting_ = true;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return std::nullopt;
    }

    // Always batched, also when the predicate answers from an index alone.
    // One pass over the segment cannot skip the batches in which an earlier
    // clause left no row. A plan that runs all at once also breaks
    // PhyLikeConjunctExpr on this branch, which is built at run time with
    // the configured batch size.
    bool
    CanExecuteAllAtOnce() const override {
        return false;
    }

 private:
    static bool
    HasTextPredicate(const expr::TypedExprPtr& predicate);

    // Whether the predicate subtree reads the candidate mask. An exact index
    // subtree does not, so projecting row candidates onto elements for it is
    // wasted work. Fixed once the subtree's execution paths are determined,
    // so it is computed on first use and kept.
    bool
    PredicateConsumesBitmapInput() const;

    void
    ApplyStructRowValidity(ColumnVector* col_vec,
                           FieldId field_id,
                           bool is_field_nullable,
                           const OffsetVector* input,
                           int64_t batch_rows);

 private:
    std::shared_ptr<const milvus::expr::MatchExpr> expr_;
    const segcore::SegmentInternalInterface* segment_;
    // Wraps the request-scoped sealed read snapshot when pinned (see
    // SegmentChunkReader::SetSnapshot); falls back to per-call segment access
    // for growing segments / non-pinned paths.
    segcore::SegmentChunkReader segment_chunk_reader_;
    int64_t active_count_;
    int64_t current_pos_{0};
    int64_t batch_size_;
    int64_t size_per_chunk_;
    bool null_rejecting_{false};
    mutable std::once_flag predicate_consumes_bitmap_once_;
    mutable bool predicate_consumes_bitmap_{true};
};

}  // namespace exec
}  // namespace milvus
