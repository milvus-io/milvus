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

#include <fmt/core.h>
#include <stdint.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/Geometry.h"
#include "common/OpContext.h"
#include "common/PreparedGeometry.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "common/type_c.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "pb/plan.pb.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

namespace gis_detail {

inline index::SpatialOp
ToSpatialOp(proto::plan::GISFunctionFilterExpr_GISOp op) {
    using PlanOp = proto::plan::GISFunctionFilterExpr_GISOp;
    switch (op) {
        case PlanOp::GISFunctionFilterExpr_GISOp_Equals:
            return index::SpatialOp::Equals;
        case PlanOp::GISFunctionFilterExpr_GISOp_Touches:
            return index::SpatialOp::Touches;
        case PlanOp::GISFunctionFilterExpr_GISOp_Overlaps:
            return index::SpatialOp::Overlaps;
        case PlanOp::GISFunctionFilterExpr_GISOp_Crosses:
            return index::SpatialOp::Crosses;
        case PlanOp::GISFunctionFilterExpr_GISOp_Contains:
            return index::SpatialOp::Contains;
        case PlanOp::GISFunctionFilterExpr_GISOp_Intersects:
            return index::SpatialOp::Intersects;
        case PlanOp::GISFunctionFilterExpr_GISOp_Within:
            return index::SpatialOp::Within;
        case PlanOp::GISFunctionFilterExpr_GISOp_DWithin:
            return index::SpatialOp::DWithin;
        default:
            ThrowInfo(UnexpectedError,
                      "unsupported spatial operator {}",
                      static_cast<int>(op));
    }
}

}  // namespace gis_detail

// Evaluate a single GIS predicate using a prepared query geometry against an
// already-constructed `left` row geometry. This centralizes the prepared
// predicate semantics — notably the contains/within swap
// (left.contains(query) == query.within(left)) — so the per-predicate path
// (PhyGISFunctionFilterExpr::EvalForIndexSegment) and the optimizer's fusion
// path (PhyGISRefineConjunctExpr) stay in lockstep instead of drifting as new
// GISOps are added.
//
// `ctx` MUST be the calling thread's GEOS context (GetThreadLocalGEOSContext).
// The unprepared fallbacks (Equals, DWithin) would otherwise drive GEOS through
// `left`'s own stored context, and `left` is frequently a cache-owned Geometry
// whose context is shared by every concurrent query on that segment+field — a
// GEOS context is not thread-safe, so that is a data race. The prepared
// predicates are unaffected: they run on `prepared`'s context, which the caller
// already built on its own thread.
inline bool
EvaluateGISPreparedOp(proto::plan::GISFunctionFilterExpr_GISOp op,
                      const PreparedGeometry& prepared,
                      const Geometry& query_geom,
                      const Geometry& left,
                      double distance,
                      GEOSContextHandle_t ctx) {
    switch (op) {
        case proto::plan::GISFunctionFilterExpr_GISOp_Intersects:
            // Symmetric: prepared.intersects(left) == left.intersects(query)
            return prepared.intersects(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Touches:
            return prepared.touches(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Overlaps:
            return prepared.overlaps(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Crosses:
            return prepared.crosses(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Contains:
            // left.contains(query) == query.within(left)
            return prepared.within(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Within:
            // left.within(query) == query.contains(left)
            return prepared.contains(left);
        case proto::plan::GISFunctionFilterExpr_GISOp_Equals:
            // No prepared version - fall back to regular geometry, on the
            // caller's per-thread context (see the note on `ctx` above).
            return left.equals(query_geom, ctx);
        case proto::plan::GISFunctionFilterExpr_GISOp_DWithin:
            // Distance-based operation - no prepared version; same per-thread
            // context requirement as Equals above.
            return left.dwithin(query_geom, distance, ctx);
        default:
            ThrowInfo(
                NotImplemented, "unknown GIS op : {}", static_cast<int>(op));
    }
}

// Promote a SHORT R-Tree coarse bitmap to the full active row space.
//
// The R-Tree Query() bitmap is sized by the index row count (Count()), while
// callers combine it in the segment's active row space. When Count() <
// active_count, the index predates placeholder-MBR indexing of
// empty/unparseable geometries: those old builders advanced absolute_offset
// even when they dropped a row, so the missing entries are INTERIOR holes, not
// a trailing suffix. Count() reveals how many entries are missing, not where.
// Once the index is short, therefore, no `false` bit in it is trustworthy as a
// negative -- padding only the tail with 1s (resize(active_count, true)) would
// leave interior holes false and silently drop matching rows. The only safe
// coarse for such an index is the full row space; exact refinement settles it.
//
// Both consumers of an R-Tree coarse bitmap -- the per-predicate path
// (PhyGISFunctionFilterExpr::EvalForIndexSegment) and the optimizer's fusion
// path (PhyGISCoarseConjunctExpr::RunRTreeQuery) -- MUST route through this
// helper so the short-index rule cannot drift between them again.
//
// Returns true when `coarse` was short and has been promoted; false when it
// already spanned (at least) `active_count` rows and was left untouched.
// Validity is deliberately NOT handled here: the per-predicate path reads
// exact field validity from raw data while the fusion path derives nullness in
// Refine.
inline bool
PromoteShortGISCoarseBitmap(TargetBitmap& coarse, int64_t active_count) {
    if (static_cast<int64_t>(coarse.size()) >= active_count) {
        return false;
    }
    coarse = TargetBitmap(active_count, true);
    return true;
}

class PhyGISFunctionFilterExpr : public SegmentExpr {
 public:
    PhyGISFunctionFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::GISFunctionFilterExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr(std::move(input),
                      name,
                      op_ctx,
                      segment,
                      expr->column_.field_id_,
                      expr->column_.nested_path_,
                      DataType::GEOMETRY,
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      {},
                      snapshot),
          expr_(expr) {
        // DetermineExecPath();
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    IndexRequirementResult
    GetIndexRequirement() const override;

    void
    DetermineExecPath() override;

    // ST_IsValid has no index form: DetermineExecPath sends it to raw data
    // whatever index the field has, which is the designed path, not a
    // declined index.
    bool
    ReportsIndexDecline() const override {
        return expr_->op_ != proto::plan::GISFunctionFilterExpr_GISOp_STIsValid;
    }

    void
    RecordExplainDecision() override {
        auto* explain = explain_;
        if (explain == nullptr) {
            return;
        }
        const bool used_index =
            exec_path_ == ExprExecPath::ScalarIndex && !short_index_degraded_;
        int64_t index_id = 0;
        std::string family;
        std::string path;
        bool nested = false;
        if (used_index && selected_index_entry_.has_value()) {
            if (auto id = selected_index_entry_->key.identity.pre_built_id();
                id.has_value()) {
                index_id = *id;
            }
            family = selected_index_entry_->family;
            path = selected_index_entry_->json_path;
            nested = selected_index_entry_->caps.nested;
        }
        DeclineReason reason = DeclineReason::None;
        if (!used_index) {
            reason = short_index_degraded_
                         ? DeclineReason::IndexUnusable
                         : ResolveExplainDeclineReason(
                               /*offset_bypassed=*/false,
                               /*served_from_cache=*/served_from_cache_);
        }
        explain->RecordDecision(field_id_,
                                expr_id_,
                                used_index,
                                index_id,
                                family,
                                nested,
                                path,
                                reason);
        RecordExplainHints(explain, used_index, index_id, reason);
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

    // Expose the logical GIS expr so the optimizer can group same-column GIS
    // predicates into a PhyGISCoarseConjunctExpr / PhyGISRefineConjunctExpr.
    const std::shared_ptr<const milvus::expr::GISFunctionFilterExpr>&
    GetGISExpr() const {
        return expr_;
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    // The GIS filter slices by its own batch cursor (GetNextBatchSize) and never
    // reads the offset-input list, so it cannot serve the offset-input
    // (iterative-filter / rescore) path. Report false so IterativeFilterNode
    // takes its non-native fallback instead of feeding offsets into Eval.
    bool
    SupportOffsetInput() override {
        return false;
    }

    // A skipped batch (conjunct short-circuit via SkipFollowingExprs) must
    // still advance this expression's cursors, otherwise it desynchronizes
    // from its sibling expressions and later batches evaluate the wrong rows.
    // The base MoveCursor() covers every case except the growing interim-index
    // path. EvalForIndexSegment() advances both the global index position and
    // the legacy data chunk cursor, so a skipped batch must mirror both
    // updates here.
    void
    MoveCursor() override {
        if (has_offset_input_ || execute_all_at_once_) {
            return;
        }
        if (UseIndexCursor() && segment_->type() != SegmentType::Sealed) {
            MoveCursorForIndex();
            MoveCursorForData();
            return;
        }
        SegmentExpr::MoveCursor();
    }

 private:
    VectorPtr
    EvalForIndexSegment(const TargetBitmapView& bitmap_input);

    VectorPtr
    EvalForDataSegment(const TargetBitmapView& bitmap_input);

 private:
    std::shared_ptr<const milvus::expr::GISFunctionFilterExpr> expr_;

    /*
     * Segment-level cache: run a single R-Tree Query for all index chunks to
     * obtain coarse candidate bitmaps. Subsequent batches reuse these cached
     * results to avoid repeated ScalarIndex::Query calls per chunk.
     */
    // whether coarse results have been prefetched once
    bool coarse_cached_ = false;
    bool short_index_degraded_ = false;
    // global coarse bitmap (segment-level)
    TargetBitmap coarse_global_;
    // global not-null bitmap (segment-level)
    TargetBitmap coarse_valid_global_;
};
}  //namespace exec
}  // namespace milvus
