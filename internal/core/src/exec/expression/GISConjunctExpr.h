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

#pragma once

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "common/Geometry.h"
#include "common/PreparedGeometry.h"
#include "common/Types.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "pb/plan.pb.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

// Shared state for one same-column geometry block (a set of GIS predicates on
// the SAME geometry field combined by a single boolean op). Produced by the
// optimizer and shared between the Coarse node (fills coarse_candidates once)
// and the Refine node (exact-refines surviving rows).
struct GISGroupState {
    // One geometry predicate of the block.
    // NOTE: GEOS objects are bound to a per-thread GEOSContextHandle, so the
    // query Geometry / PreparedGeometry MUST be built per-thread inside Eval
    // (mirroring PhyGISFunctionFilterExpr). Only the immutable WKT + op + the
    // segment-level coarse bitmap are shared here.
    struct Pred {
        proto::plan::GISFunctionFilterExpr_GISOp op;
        std::string query_wkt;
        bool has_index{false};
        int64_t expr_id{0};
        bool explain_recorded{false};
        ExplainRecorder::LeafSlot* explain_slot{nullptr};
        // Per-predicate R-Tree coarse bitmap (segment-level, computed once).
        // An all-ones coarse is always CORRECT -- Refine still evaluates the
        // exact predicate -- but it prunes nothing, so the pruning gain
        // silently drops to zero. That is surfaced two ways instead of a
        // per-predicate flag: the refine ratio metric (a ratio near 1 means
        // coarse stopped pruning) and, for the unexpected "index present but
        // unusable" case, a single per-segment LOG_WARN raised by the Coarse
        // node after combining B_coarse.
        TargetBitmap coarse;
    };

    FieldId field_id;
    // Block combine op: true => AND (intersect coarse / && refine),
    //                   false => OR (union coarse / || refine).
    bool is_and{true};
    std::vector<Pred> preds;
    // Denominator of both pruning ratios below: the segment's MVCC-visible row
    // count, captured where the nodes are built (SplitFuseGISConjunct) so it is
    // available even if neither node ever runs.
    int64_t active_count{0};

    // B_coarse = combine(Ci) over all preds. Filled by the Coarse node, read by
    // the Refine node. Cached once per segment for the whole query.
    std::shared_ptr<TargetBitmap> coarse_candidates;
    // A fresh GISGroupState is created per segment (SplitFuseGISConjunct) and
    // per-segment batch execution is single-threaded, so this guard needs no
    // atomicity -- it is only read/written inside PhyGISCoarseConjunctExpr::Eval.
    bool coarse_done{false};
    // Whether Coarse actually pinned and queried an R-Tree index for explain.
    bool explain_meta_ready{false};
    bool explain_used_index{false};
    int64_t explain_index_id{0};
    std::string explain_family;
    std::string explain_path;
    bool explain_nested{false};
    DeclineReason explain_decline_reason{DeclineReason::None};
    // Query-thread-only carry from unindexed/degraded Coarse::Eval to the first
    // Refine::Eval batch so trailing predicates skipped by Refine short-circuit
    // receive zero eval_ns. Never touched from prefetch_pool.
    int64_t pending_degraded_coarse_ns{0};

    void
    RecordPredDecision(ExplainRecorder* explain, Pred& p) {
        if (explain == nullptr || !explain_meta_ready || p.expr_id == 0 ||
            p.explain_recorded) {
            return;
        }
        p.explain_recorded = true;
        explain->RecordDecision(field_id,
                                p.expr_id,
                                explain_used_index,
                                explain_index_id,
                                explain_family,
                                explain_nested,
                                explain_path,
                                explain_decline_reason);
    }

    void
    DistributePrefetchNs(int64_t ns) const noexcept {
        if (ns <= 0) {
            return;
        }
        int64_t active = 0;
        for (const auto& p : preds) {
            if (p.explain_slot != nullptr) {
                ++active;
            }
        }
        if (active == 0) {
            return;
        }
        const int64_t share = ns / active;
        if (share <= 0) {
            return;
        }
        for (const auto& p : preds) {
            if (p.explain_slot != nullptr) {
                ExplainRecorder::AddSlotPrefetchNs(p.explain_slot, share);
            }
        }
    }

    // A state may be destroyed without being evaluated to completion: the
    // FilterBits result cache can bypass the expression tree entirely,
    // cancellation/errors can stop between batches, and an upstream conjunct
    // can skip both GIS nodes. Destructor-based metrics are valid only after
    // both node cursors account for the whole segment and Coarse actually
    // computed B_coarse. MoveCursor maintains these flags for both evaluated
    // and short-circuited batches.
    bool coarse_cursor_complete{false};
    bool refine_cursor_complete{false};

    // --- pruning observability -------------------------------------------
    // The point of split-fusion is that Refine only evaluates survivors. That
    // contract is invisible to ON/OFF equivalence tests: making Refine
    // evaluate every active row keeps every result bit identical and only
    // costs performance. These counters carry the contract out of the operator
    // -- see the destructor, which is the single place that reads them.
    //
    // Rows set in B_coarse after combining every predicate.
    int64_t coarse_selected{0};
    // Survivors of (scalars AND B_coarse) that Refine fetched, i.e. the rows it
    // paid to look at. This is the fetch cost the split exists to shrink and
    // must stay well below active_count for a selective query. It counts every
    // fetched survivor, including null/invalid geometries that are skipped
    // before any exact predicate runs -- Refine still fetched them, so they are
    // part of the cost being measured; the exact predicate (and the geometry
    // construction it needs) runs for the non-null subset.
    int64_t refined_rows{0};

    // Reports the two counters above as ratios of active_count, but only when
    // coarse_done and both cursor-complete flags prove every batch has been
    // accounted for. Defined out-of-line so the Prometheus headers stay out of
    // this one.
    ~GISGroupState();
};

using GISGroupStatePtr = std::shared_ptr<GISGroupState>;

// Test-only hook, invoked from ~GISGroupState alongside the metric emission so
// tests observe exactly what production reports. Production never sets it.
// Pass nullptr to clear. Set it before the query runs, from one thread.
using GISGroupStateObserver = std::function<void(const GISGroupState&)>;
void
SetGISGroupStateObserverForTest(GISGroupStateObserver observer);

// Coarse node: runs each predicate's R-Tree query once (segment-level), combines
// per is_and into coarse_candidates, and emits the per-batch slice. Scheduled
// EARLY (indexed bucket) so its bitmap prunes other predicates via bitmap_input.
class PhyGISCoarseConjunctExpr : public SegmentExpr {
 public:
    PhyGISCoarseConjunctExpr(
        GISGroupStatePtr state,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr({},
                      name,
                      op_ctx,
                      segment,
                      state->field_id,
                      /*nested_path=*/{},
                      DataType::GEOMETRY,
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      {},
                      snapshot),
          st_(std::move(state)) {
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    std::string
    ToString() const override {
        return "PhyGISCoarseConjunctExpr";
    }

    const GISGroupState&
    group_state() const {
        return *st_;
    }

    void
    DetermineExecPath() override {
        auto req = MakeIndexRequirement(RequiredReader::Spatial);
        req.value_type = DataType::GEOMETRY;
        SelectAndCreateIndexReader(req);
    }

    // Must return false even when an R-Tree is present so FilterBits does not
    // force all-at-once execution on the paired Refine node.
    bool
    CanExecuteAllAtOnce() const override {
        EnsureExecPathDetermined();
        return false;
    }

    void
    RecordExplainDecision() override {
        const bool used_index = exec_path_ == ExprExecPath::ScalarIndex &&
                                spatial_reader_ != nullptr &&
                                !coarse_index_degraded_;
        st_->explain_used_index = used_index;
        st_->explain_meta_ready = true;
        if (explain_ == nullptr) {
            return;
        }
        if (used_index && selected_index_entry_.has_value()) {
            if (auto id = selected_index_entry_->key.identity.pre_built_id();
                id.has_value()) {
                st_->explain_index_id = *id;
            }
            st_->explain_family = selected_index_entry_->family;
            st_->explain_path = selected_index_entry_->json_path;
            st_->explain_nested = selected_index_entry_->caps.nested;
        }
        if (!used_index) {
            st_->explain_decline_reason =
                coarse_index_degraded_ ? DeclineReason::IndexUnusable
                                       : ResolveExplainDeclineReason(
                                             /*offset_bypassed=*/false,
                                             /*served_from_cache=*/false);
        }
        for (auto& p : st_->preds) {
            st_->RecordPredDecision(explain_, p);
        }
        RecordExplainHints(explain_,
                           used_index,
                           st_->explain_index_id,
                           st_->explain_decline_reason);
    }

    // The split nodes slice their output by the self-managed segment cursor
    // (current_pos_ / NextBatchSize over active_count_), NOT by an external
    // offset list. They therefore CANNOT serve the offset-input
    // (iterative-filter / rescore) path; reporting false makes
    // IterativeFilterNode fall back to its non-native execution instead of
    // feeding offsets into Eval (which would mis-size the result bitmap).
    bool
    SupportOffsetInput() override {
        return false;
    }

    // Self-managed segment-level cursor (independent of exec_path_, like
    // PhyLikeConjunctExpr): keeps the conjunction's SkipFollowingExprs in sync.
    void
    MoveCursor() override {
        current_pos_ += NextBatchSize();
        st_->coarse_cursor_complete = current_pos_ == active_count_;
    }

    // The coarse node never reads the raw geometry column: it either queries
    // the R-Tree pinned in DetermineExecPath or emits an all-set bitmap. When
    // selection lands on RawData (no usable index), prefetching the raw column
    // would only warm data this node never touches, so make it a no-op. The
    // Refine node, which does read that column, prefetches it itself.
    void
    PrefetchRawData() override {
    }

    void
    SetExplainRecorder(ExplainRecorder* explain) override {
        SegmentExpr::SetExplainRecorder(explain);
        if (st_ != nullptr) {
            for (auto& p : st_->preds) {
                p.explain_slot = (explain != nullptr && p.expr_id != 0)
                                     ? explain->EnsureLeafSlot(p.expr_id)
                                     : nullptr;
            }
        }
    }

 protected:
    void
    AttributePrefetchNs(int64_t ns) override {
        if (st_ != nullptr) {
            st_->DistributePrefetchNs(ns);
        }
    }

 private:
    int64_t
    NextBatchSize() const {
        auto remain = active_count_ - current_pos_;
        return remain < batch_size_ ? remain : batch_size_;
    }

    // Outcome of one predicate's R-Tree coarse query. Anything but kPruned
    // means p.coarse degraded to an all-set bitmap (results stay correct via
    // Refine; R-Tree pruning is lost for the segment); the two degrade causes
    // are kept apart so the caller can raise one accurately-worded per-segment
    // warning for each, instead of one per predicate.
    enum class CoarseOutcome {
        kPruned,         // index answered; p.coarse is a real candidate set
        kIndexUnusable,  // index reported present but the pin yielded none
        kIndexShort,     // legacy index shorter than active_count_ (see
                         // PromoteShortGISCoarseBitmap)
    };

    // Run the R-Tree index query for a single predicate, filling p.coarse.
    CoarseOutcome
    RunRTreeQuery(GISGroupState::Pred& p);

    GISGroupStatePtr st_;
    int64_t current_pos_{0};
    bool coarse_index_degraded_{false};
};

// Refine node: consumes bitmap_input (== scalars AND B_coarse), and for each
// surviving row constructs the row geometry ONCE and evaluates ALL predicates of
// the block against it (fusion, K->1). Scheduled LAST (heavy bucket).
class PhyGISRefineConjunctExpr : public SegmentExpr {
 public:
    PhyGISRefineConjunctExpr(
        GISGroupStatePtr state,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr({},
                      name,
                      op_ctx,
                      segment,
                      state->field_id,
                      /*nested_path=*/{},
                      DataType::GEOMETRY,
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      {},
                      snapshot),
          st_(std::move(state)) {
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    std::string
    ToString() const override {
        return "PhyGISRefineConjunctExpr";
    }

    const GISGroupState&
    group_state() const {
        return *st_;
    }

    bool
    ReportsExecPath() const override {
        return false;
    }

    void
    RecordExplainDecision() override {
    }

    // See PhyGISCoarseConjunctExpr::SupportOffsetInput: the Refine node also
    // slices by its own segment cursor and asserts bitmap_input is sized by
    // real_batch_size, so it cannot consume an external offset list.
    bool
    SupportOffsetInput() override {
        return false;
    }

    // Self-managed segment-level cursor (independent of exec_path_).
    void
    MoveCursor() override {
        current_pos_ += NextBatchSize();
        st_->refine_cursor_complete = current_pos_ == active_count_;
    }

    // Only the coarse node selects an R-Tree reader. Refinement reads raw
    // geometry for survivors, so it must use the raw-data execution path.
    // PrefetchRawData() below also avoids warming the whole geometry column.
    void
    DetermineExecPath() override {
        exec_path_ = ExprExecPath::RawData;
    }

    // Companion raw-data refinement for PhyGISCoarseConjunctExpr; the coarse
    // pass owns index selection and strict hint accounting for the group.
    void
    CollectIndexAccesses(std::vector<IndexAccess>&) const override {
    }
    // Refine reads only survivors -- via the geometry cache or a bulk_subscript
    // over specific offsets -- never a sequential full-column scan, so the base
    // full-column prefetch (prefetch_chunks over every chunk) is mostly wasted.
    // Warm the column only when reads will actually span it: no geometry cache
    // (with a cache the column is never read) AND no R-Tree index (with one,
    // Coarse narrows survivors to a small subset that bulk_subscript fetches
    // lazily). Defined out-of-line so the GeometryCache header stays out of this
    // one.
    void
    PrefetchRawData() override;

    void
    SetExplainRecorder(ExplainRecorder* explain) override {
        SegmentExpr::SetExplainRecorder(explain);
        if (st_ != nullptr) {
            for (auto& p : st_->preds) {
                p.explain_slot = (explain != nullptr && p.expr_id != 0)
                                     ? explain->EnsureLeafSlot(p.expr_id)
                                     : nullptr;
            }
        }
    }

 protected:
    void
    AttributePrefetchNs(int64_t ns) override {
        if (st_ != nullptr) {
            st_->DistributePrefetchNs(ns);
        }
    }

    // DELIBERATELY NOT overridden. This node forces RawData, so the inherited
    // base CanExecuteAllAtOnce() returns false and the refine stage is ALWAYS
    // batched. That is load-bearing, not incidental: overriding it to true would
    // let SetExecuteAllAtOnce set batch_size_ = active_count_, and Eval would
    // then bulk_subscript survivors for the whole segment in one pass -- for an
    // all-ones coarse (no R-Tree) with the geometry cache off (default) that
    // decodes the entire WKB column into one GeometryArray, a whole-column peak
    // in place of a batch-bounded one, and can OOM the QueryNode. Keeping Refine
    // batched also caps the indexed-but-non-selective case (a wide coarse
    // viewport still yields many survivors). See PhyGISCoarseConjunctExpr and
    // PR #50675 review.

 private:
    int64_t
    NextBatchSize() const {
        auto remain = active_count_ - current_pos_;
        return remain < batch_size_ ? remain : batch_size_;
    }

    // Evaluate one predicate against an already-constructed left geometry using
    // a per-thread prepared query geometry (within/contains semantics swapped,
    // mirroring PhyGISFunctionFilterExpr::evaluate_geometry_prepared).
    // `ctx` must be the calling thread's GEOS context: `left` may be a
    // cache-owned geometry whose context is shared across concurrent queries.
    bool
    EvalPrepared(proto::plan::GISFunctionFilterExpr_GISOp op,
                 const PreparedGeometry& prepared,
                 const Geometry& query_geom,
                 const Geometry& left,
                 GEOSContextHandle_t ctx) const;

    GISGroupStatePtr st_;
    int64_t current_pos_{0};
};

}  // namespace exec
}  // namespace milvus
