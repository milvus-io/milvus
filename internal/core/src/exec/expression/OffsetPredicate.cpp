// Licensed under the Apache License, Version 2.0.
#include "exec/expression/OffsetPredicate.h"

#include <algorithm>
#include <atomic>
#include <functional>
#include <limits>
#include <random>
#include <string>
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
CollectSegmentSources(Expr* expr,
                      std::vector<const SegmentExpr*>& out_sources) {
    if (expr == nullptr) {
        return false;
    }
    if (const auto* seg_expr = dynamic_cast<const SegmentExpr*>(expr);
        seg_expr != nullptr) {
        if (!seg_expr->HasChunkedFieldDataForSampling()) {
            return false;
        }
        out_sources.push_back(seg_expr);
        return true;
    }
    auto& children = expr->GetInputsRef();
    if (children.empty()) {
        return false;
    }
    for (const auto& child : children) {
        if (!CollectSegmentSources(child.get(), out_sources)) {
            return false;
        }
    }
    return !out_sources.empty();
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
OffsetPredicate::SampleFilterRatio(int32_t requested_rows) const {
    if (requested_rows <= 0 || query_ == nullptr) {
        return std::nullopt;
    }
    const auto active = query_->get_active_count();
    const auto* segment = query_->get_segment();
    if (segment == nullptr || active <= 0 ||
        active > static_cast<int64_t>(std::numeric_limits<int32_t>::max())) {
        return std::nullopt;
    }

    auto check_query = query_->MakeOffsetContext();
    auto check_root =
        CompileExpression(predicate_, check_query.get(), {}, false);
    std::vector<const SegmentExpr*> sources;
    if (check_root == nullptr ||
        !CollectSegmentSources(check_root.get(), sources)) {
        return std::nullopt;
    }
    Worker worker(*this);
    const auto num_chunks = sources.front()->NumSamplingChunks(active);
    if (num_chunks <= 0) {
        return std::nullopt;
    }

    static std::atomic<uint64_t> sample_nonce{1};
    const uint64_t nonce =
        sample_nonce.fetch_add(1, std::memory_order_relaxed) *
        0x9e3779b97f4a7c15ULL;
    const uint64_t seed =
        static_cast<uint64_t>(segment->get_segment_id()) ^
        query_->get_query_timestamp() ^
        static_cast<uint64_t>(std::hash<std::string>{}(query_->query_id())) ^
        nonce;
    std::mt19937_64 random(seed);
    const auto chunk =
        std::uniform_int_distribution<int64_t>(0, num_chunks - 1)(random);
    const auto [first, rows] =
        sources.front()->GetSamplingChunkSpan(chunk, active);
    if (first < 0 || rows <= 0) {
        return std::nullopt;
    }
    for (size_t i = 1; i < sources.size(); ++i) {
        if (!sources[i]->SpanFitsSingleChunk(first, rows)) {
            return std::nullopt;
        }
    }

    const auto count =
        std::min<int64_t>(static_cast<int64_t>(requested_rows), rows);
    worker.offsets.clear();
    worker.offsets.reserve(static_cast<size_t>(count));
    std::uniform_int_distribution<int64_t> choose(0, rows - 1);
    while (static_cast<int64_t>(worker.offsets.size()) < count) {
        const auto offset = static_cast<int32_t>(first + choose(random));
        if (std::find(worker.offsets.begin(), worker.offsets.end(), offset) ==
            worker.offsets.end()) {
            worker.offsets.push_back(offset);
        }
    }
    std::sort(worker.offsets.begin(), worker.offsets.end());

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
