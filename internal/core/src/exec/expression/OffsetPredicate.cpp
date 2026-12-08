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

#include "exec/expression/OffsetPredicate.h"

#include <algorithm>
#include <limits>
#include <numeric>
#include <vector>

#include "exec/expression/Expr.h"

namespace milvus::exec {
namespace {
void
BindOffsetInputRecursive(Expr* expr) {
    if (expr == nullptr) {
        return;
    }
    expr->SetHasOffsetInput(true);
    for (const auto& child : expr->GetInputsRef()) {
        BindOffsetInputRecursive(child.get());
    }
}

bool
CanSampleSegmentSources(Expr* expr) {
    if (expr == nullptr) {
        return false;
    }
    if (const auto* seg_expr = dynamic_cast<const SegmentExpr*>(expr);
        seg_expr != nullptr) {
        return seg_expr->HasChunkedFieldDataForSampling();
    }
    const auto& children = expr->GetInputsRef();
    if (children.empty()) {
        return false;
    }
    for (const auto& child : children) {
        if (!CanSampleSegmentSources(child.get())) {
            return false;
        }
    }
    return true;
}
}  // namespace
using EvalStatus = knowhere::CandidateEvalStatus;

struct OffsetPredicate::Worker {
    explicit Worker(const OffsetPredicate& owner)
        : owner(owner),
          query(owner.query_->MakeOffsetContext()),
          ctx(query.get()),
          root(CompileExpression(owner.predicate_, query.get(), {}, false)) {
        AssertInfo(root != nullptr && root->SupportOffsetInput(),
                   "offset predicate is not supported");
        BindOffsetInputRecursive(root.get());
        root->MarkNullRejecting();
    }

    // Compile a task-private physical root directly: sequential filter-cache
    // and batch-LIKE rewrites for a full scan do not apply to arbitrary offsets.
    const OffsetPredicate& owner;
    std::unique_ptr<QueryContext> query;
    ExecContext ctx;
    ExprPtr root;
    OffsetVector offsets;
    std::vector<size_t> lanes;
};

OffsetPredicate::OffsetPredicate(expr::TypedExprPtr predicate,
                                 QueryContext* query)
    : predicate_(std::move(predicate)), query_(query) {
    view_.row_count = query_->get_active_count();
    view_.context = this;
    view_.create_worker = [](const void* ctx, void** out) noexcept {
        if (out == nullptr || ctx == nullptr) {
            return EvalStatus::InvalidArgument;
        }
        *out = nullptr;
        const auto& owner = *static_cast<const OffsetPredicate*>(ctx);
        try {
            *out = new Worker(owner);
            return EvalStatus::Success;
        } catch (...) {
            owner.CaptureFailure();
            return EvalStatus::Failed;
        }
    };
    view_.destroy_worker = [](void* worker) noexcept {
        delete static_cast<Worker*>(worker);
    };
    view_.eval_batch = [](void* state,
                          const int32_t* ids,
                          size_t count,
                          const uint64_t* active,
                          uint64_t* accepted) noexcept {
        if (state == nullptr || (ids == nullptr && count != 0) ||
            (accepted == nullptr && count != 0) ||
            count > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
            return EvalStatus::InvalidArgument;
        }
        auto& worker = *static_cast<Worker*>(state);
        try {
            checkCancellation(worker.query.get());
            worker.offsets.clear();
            worker.lanes.clear();
            std::fill_n(accepted, (count + 63) / 64, uint64_t{0});
            for (size_t i = 0; i < count; ++i) {
                if (active != nullptr &&
                    ((active[i / 64] >> (i % 64)) & uint64_t{1}) == 0) {
                    continue;
                }
                if (ids[i] < 0 || static_cast<size_t>(ids[i]) >=
                                      worker.owner.view_.row_count) {
                    return EvalStatus::InvalidArgument;
                }
                worker.offsets.push_back(ids[i]);
                if (active != nullptr) {
                    worker.lanes.push_back(i);
                }
            }
            if (worker.offsets.empty()) {
                return EvalStatus::Success;
            }
            EvalCtx eval(&worker.ctx, &worker.offsets);
            VectorPtr result;
            worker.root->Eval(eval, result);
            auto column = std::dynamic_pointer_cast<ColumnVector>(result);
            AssertInfo(
                column != nullptr && column->IsBitmap() &&
                    column->size() == worker.offsets.size(),
                "offset predicate must produce one boolean per input row");
            TargetBitmapView truth(column->GetRawData(), column->size());
            TargetBitmapView valid(column->GetValidRawData(), column->size());
            for (size_t i = 0; i < worker.offsets.size(); ++i) {
                if (valid[i] && truth[i]) {
                    const auto lane = active != nullptr ? worker.lanes[i] : i;
                    accepted[lane / 64] |= uint64_t{1} << (lane % 64);
                }
            }
            return EvalStatus::Success;
        } catch (...) {
            worker.owner.CaptureFailure();
            return EvalStatus::Failed;
        }
    };
}

std::optional<double>
OffsetPredicate::SampleFilterRatio(int32_t requested_rows,
                                   Expr* compiled_seq_expr) const {
    if (requested_rows <= 0 || query_ == nullptr) {
        return std::nullopt;
    }
    checkCancellation(query_);
    const auto active = query_->get_active_count();
    const auto* segment = query_->get_segment();
    if (segment == nullptr || active <= 0 ||
        active > static_cast<int64_t>(std::numeric_limits<int32_t>::max())) {
        return std::nullopt;
    }

    if (compiled_seq_expr != nullptr) {
        if (!CanSampleSegmentSources(compiled_seq_expr)) {
            return std::nullopt;
        }
    } else {
        auto check_query = query_->MakeOffsetContext();
        auto check_root =
            CompileExpression(predicate_, check_query.get(), {}, false);
        if (check_root == nullptr ||
            !CanSampleSegmentSources(check_root.get())) {
            return std::nullopt;
        }
    }

    Worker worker(*this);
    constexpr int64_t kMaxSampleRows = 4096;
    const auto count = std::min<int64_t>(
        std::clamp<int64_t>(requested_rows, 1, kMaxSampleRows), active);
    worker.offsets.resize(static_cast<size_t>(count));
    if (count == active) {
        std::iota(worker.offsets.begin(), worker.offsets.end(), int32_t{0});
    } else {
        for (int64_t i = 0; i < count; ++i) {
            worker.offsets[static_cast<size_t>(i)] = static_cast<int32_t>(
                (i * active + active / (2 * count)) / count);
        }
    }

    EvalCtx eval(&worker.ctx, &worker.offsets);
    VectorPtr result;
    worker.root->Eval(eval, result);
    auto column = std::dynamic_pointer_cast<ColumnVector>(result);
    AssertInfo(column != nullptr && column->IsBitmap() &&
                   static_cast<int64_t>(column->size()) == count,
               "offset predicate sample must produce one boolean per row");
    TargetBitmapView truth(column->GetRawData(), column->size());
    TargetBitmapView valid(column->GetValidRawData(), column->size());
    int64_t accepted = 0;
    for (int64_t i = 0; i < count; ++i) {
        if (valid[i] && truth[i]) {
            ++accepted;
        }
    }
    return 1.0 - static_cast<double>(accepted) / static_cast<double>(count);
}

void
OffsetPredicate::CaptureFailure() const noexcept {
    std::lock_guard lock(mutex_);
    if (failure_ == nullptr) {
        failure_ = std::current_exception();
    }
}

void
OffsetPredicate::RethrowIfFailed() const {
    std::lock_guard lock(mutex_);
    if (failure_ != nullptr) {
        std::rethrow_exception(failure_);
    }
}
}  // namespace milvus::exec
