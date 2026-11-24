// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/IndexDecision.h"
#include "common/Types.h"
#include "exec/expression/IndexDeclineReason.h"
#include "pb/explain.pb.h"

namespace milvus {
struct IndexHintOption;
namespace segcore {
class SegmentInternalInterface;
class SegmentReadSnapshot;
}  // namespace segcore
}  // namespace milvus

namespace milvus::exec {

using ExplainOp = milvus::proto::explain::ExplainOp;
using IndexDecision = milvus::IndexDecision;

// Engine-neutral sink collecting what one segment executed for one query and
// serializing a single-segment ExplainSegmentGroup. Each predicate leaf is
// represented by one LeafRecord carrying lock-free atomic counters (LeafSlot)
// and a small vector of per-operand access paths.
class ExplainRecorder {
 public:
    struct LeafSlot {
        explicit LeafSlot(int64_t id) noexcept : expr_id(id) {
        }
        LeafSlot(const LeafSlot&) = delete;
        LeafSlot&
        operator=(const LeafSlot&) = delete;

        const int64_t expr_id;
        std::atomic<int64_t> rows_in{0};
        std::atomic<int64_t> raw_scan{0};
        std::atomic<int64_t> rows_out{0};
        std::atomic<int64_t> phase1_idx_scan{0};
        std::atomic<int64_t> eval_ns{0};
        std::atomic<int64_t> prefetch_ns{0};
        std::atomic<bool> rows_recorded{false};
        std::atomic<bool> evaluated{false};
    };

    explicit ExplainRecorder(int64_t rows_total, bool is_growing = false)
        : rows_total_(rows_total), is_growing_(is_growing) {
    }

    class ScopedLeafEval {
     public:
        explicit ScopedLeafEval(ExplainRecorder* recorder) noexcept
            : recorder_(recorder),
              prev_(recorder != nullptr ? recorder->in_leaf_eval_ : false) {
            if (recorder_ != nullptr) {
                recorder_->in_leaf_eval_ = true;
            }
        }
        ~ScopedLeafEval() noexcept {
            if (recorder_ != nullptr) {
                recorder_->in_leaf_eval_ = prev_;
            }
        }
        ScopedLeafEval(const ScopedLeafEval&) = delete;
        ScopedLeafEval&
        operator=(const ScopedLeafEval&) = delete;

     private:
        ExplainRecorder* recorder_;
        bool prev_;
    };

    bool
    in_leaf_eval() const noexcept {
        return in_leaf_eval_;
    }

    void
    SetGrowing(bool is_growing) {
        std::lock_guard lock(mu_);
        is_growing_ = is_growing;
    }

    void
    SetRowsTotal(int64_t rows_total) {
        std::lock_guard lock(mu_);
        rows_total_ = rows_total;
    }

    LeafSlot*
    EnsureLeafSlot(int64_t expr_id) {
        if (expr_id == 0) {
            return nullptr;
        }
        std::lock_guard lock(mu_);
        return &EnsureLeafLocked(expr_id, 0).slot;
    }

    // Pre-registers a compiled predicate leaf so short-circuited leaves still
    // emit skipped_segments=1 aligned with the owning operator.
    LeafSlot*
    RegisterLeaf(int64_t expr_id,
                 FieldId field_id = FieldId(0),
                 int32_t op_step = -1,
                 std::vector<HintTarget> targets = {}) {
        if (expr_id == 0) {
            return nullptr;
        }
        std::lock_guard lock(mu_);
        auto& leaf = EnsureLeafLocked(expr_id, field_id.get());
        leaf.registered = true;
        if (field_id.get() != 0) {
            leaf.field_id = field_id.get();
        }
        if (op_step >= 0) {
            leaf.op_step = op_step;
        }
        if (!targets.empty()) {
            leaf.targets = std::move(targets);
        }
        return &leaf.slot;
    }

    static void
    AddSlotRows(LeafSlot* slot, int64_t rows_in, int64_t rows_out) noexcept {
        if (slot == nullptr) {
            return;
        }
        slot->rows_recorded.store(true, std::memory_order_relaxed);
        if (rows_in > 0) {
            slot->evaluated.store(true, std::memory_order_relaxed);
        }
        if (rows_in != 0) {
            slot->rows_in.fetch_add(rows_in, std::memory_order_relaxed);
        }
        if (rows_out != 0) {
            slot->rows_out.fetch_add(rows_out, std::memory_order_relaxed);
        }
    }

    static void
    AddSlotRawScan(LeafSlot* slot, int64_t rows) noexcept {
        if (slot != nullptr && rows > 0) {
            slot->raw_scan.fetch_add(rows, std::memory_order_relaxed);
        }
    }

    static void
    AddSlotPhase1IdxScan(LeafSlot* slot, int64_t rows) noexcept {
        if (slot == nullptr) {
            return;
        }
        slot->evaluated.store(true, std::memory_order_relaxed);
        if (rows > 0) {
            slot->phase1_idx_scan.fetch_add(rows, std::memory_order_relaxed);
        }
    }

    static void
    AddSlotEvalNs(LeafSlot* slot, int64_t ns) noexcept {
        if (slot != nullptr && ns > 0) {
            slot->eval_ns.fetch_add(ns, std::memory_order_relaxed);
        }
    }

    static void
    AddSlotPrefetchNs(LeafSlot* slot, int64_t ns) noexcept {
        if (slot != nullptr && ns > 0) {
            slot->prefetch_ns.fetch_add(ns, std::memory_order_relaxed);
        }
    }

    void
    MarkEvalEntered(int64_t expr_id) {
        if (expr_id == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        EnsureLeafLocked(expr_id, 0).eval_entered = true;
    }

    void
    MarkLeafEvaluated(int64_t expr_id) {
        if (expr_id == 0) {
            return;
        }
        EnsureLeafSlot(expr_id)->evaluated.store(true,
                                                 std::memory_order_relaxed);
    }

    void
    MarkLeafWholeFilterCached(int64_t expr_id) {
        if (expr_id == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        auto& leaf = EnsureLeafLocked(expr_id, 0);
        leaf.whole_filter_cached = true;
        leaf.slot.evaluated.store(true, std::memory_order_relaxed);
    }

    void
    MarkDomainEmpty(int64_t expr_id) {
        if (expr_id == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        auto& leaf = EnsureLeafLocked(expr_id, 0);
        if (leaf.domain_state == DomainState::Unknown) {
            leaf.domain_state = DomainState::Empty;
        }
    }

    void
    MarkDomainNonEmpty(int64_t expr_id) {
        if (expr_id == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        EnsureLeafLocked(expr_id, 0).domain_state = DomainState::NonEmpty;
    }

    void
    RegisterOp(int32_t step, ExplainOp kind, std::string domain = "") {
        if (step < 0 || kind == proto::explain::EXPLAIN_OP_UNKNOWN) {
            return;
        }
        std::lock_guard lock(mu_);
        EnsureOpSlotLocked(step);
        auto& op = ops_[step];
        op.step = step;
        op.kind = kind;
        if (!domain.empty()) {
            op.domain = std::move(domain);
        }
    }

    void
    SetOpDomain(int32_t step, std::string domain) {
        if (step < 0 || domain.empty()) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].domain = std::move(domain);
        }
    }

    void
    SetOpRows(int32_t step, int64_t rows_in, int64_t rows_out) {
        if (step < 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].rows_in = rows_in;
            ops_[step].rows_out = rows_out;
        }
    }

    void
    AddOpRowsIn(int32_t step, int64_t delta) {
        if (step < 0 || delta == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].rows_in += delta;
        }
    }

    void
    AddOpRowsOut(int32_t step, int64_t delta) {
        if (step < 0 || delta == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].rows_out += delta;
        }
    }

    int32_t
    NextOpStep(int32_t step) const {
        if (step < 0) {
            return -1;
        }
        std::lock_guard lock(mu_);
        for (size_t i = static_cast<size_t>(step) + 1; i < ops_.size(); ++i) {
            if (ops_[i].kind != proto::explain::EXPLAIN_OP_UNKNOWN) {
                return static_cast<int32_t>(i);
            }
        }
        return -1;
    }

    void
    AddOpTimeNs(int32_t step, int64_t ns) {
        if (step < 0 || ns <= 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].time_ns += ns;
        }
    }

    // Credits lazy work performed inside consumer_step's execution window back
    // to producer_step (e.g., CountingVectorIterator pulls or StrictGroup Phase 2
    // vector searches). Signed time_ns allows subtracting before consumer_step
    // records its outer wall duration.
    void
    RecordDelegatedTimeNs(int32_t producer_step,
                          int32_t consumer_step,
                          int64_t ns) {
        if (ns <= 0 || producer_step == consumer_step) {
            return;
        }
        std::lock_guard lock(mu_);
        if (producer_step >= 0 &&
            static_cast<size_t>(producer_step) < ops_.size()) {
            ops_[producer_step].time_ns += ns;
        }
        if (consumer_step >= 0 &&
            static_cast<size_t>(consumer_step) < ops_.size()) {
            ops_[consumer_step].time_ns -= ns;
        }
    }

    void
    AddOpPrefetchWaitNs(int32_t step, int64_t ns) {
        if (step < 0 || ns <= 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].prefetch_wait_ns += ns;
        }
    }

    void
    MarkOpCached(int32_t step) {
        if (step < 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (static_cast<size_t>(step) < ops_.size()) {
            ops_[step].cached = true;
        }
    }

    void
    BindExprToOp(int64_t expr_id, int32_t step) {
        if (expr_id == 0 || step < 0) {
            return;
        }
        std::lock_guard lock(mu_);
        EnsureLeafLocked(expr_id, 0).op_step = step;
    }

    void
    SetDefaultFilterStep(int32_t step) {
        if (step < 0) {
            return;
        }
        std::lock_guard lock(mu_);
        if (default_filter_step_ < 0) {
            default_filter_step_ = step;
        }
    }

    void
    RecordDecision(FieldId field_id,
                   int64_t expr_id,
                   bool used_index,
                   int64_t index_id,
                   std::string family,
                   bool nested,
                   std::string path,
                   DeclineReason decline_reason = DeclineReason::None) {
        std::lock_guard lock(mu_);
        auto& leaf = EnsureLeafLocked(expr_id, field_id.get());
        if (leaf.field_id == 0 && field_id.get() != 0) {
            leaf.field_id = field_id.get();
        }
        FindOrInsertPathLocked(leaf,
                               field_id.get(),
                               used_index,
                               index_id,
                               family,
                               nested,
                               path,
                               decline_reason,
                               /*create=*/true);
    }

    void
    RecordDecision(int64_t expr_id, const IndexDecision& decision) {
        RecordDecision(decision.field_id,
                       expr_id,
                       decision.used_index,
                       decision.index_id,
                       decision.family,
                       decision.nested,
                       decision.path,
                       decision.decline_reason);
    }

    void
    AddRows(int64_t expr_id, int64_t rows_in, int64_t rows_out) {
        if (expr_id == 0) {
            return;
        }
        AddSlotRows(EnsureLeafSlot(expr_id), rows_in, rows_out);
    }

    void
    AddRawScan(int64_t expr_id, int64_t rows) {
        if (expr_id == 0 || rows <= 0) {
            return;
        }
        AddSlotRawScan(EnsureLeafSlot(expr_id), rows);
    }

    void
    AddPhase1IdxScan(int64_t expr_id, int64_t rows) {
        if (expr_id == 0) {
            return;
        }
        AddSlotPhase1IdxScan(EnsureLeafSlot(expr_id), rows);
    }

    void
    AddLeafEvalNs(int64_t expr_id, int64_t ns) {
        if (expr_id == 0 || ns <= 0) {
            return;
        }
        AddSlotEvalNs(EnsureLeafSlot(expr_id), ns);
    }

    void
    AddLeafPrefetchNs(int64_t expr_id, int64_t ns) {
        if (expr_id == 0 || ns <= 0) {
            return;
        }
        AddSlotPrefetchNs(EnsureLeafSlot(expr_id), ns);
    }

    void
    AddOperandScan(FieldId field_id,
                   int64_t expr_id,
                   bool used_index,
                   int64_t index_id,
                   std::string_view family,
                   bool nested,
                   std::string_view path,
                   DeclineReason decline_reason,
                   int64_t idx_rows,
                   int64_t raw_rows) {
        if (expr_id == 0 || (idx_rows < 0 && raw_rows < 0)) {
            return;
        }
        std::lock_guard lock(mu_);
        auto* leaf = FindLeafLocked(expr_id, field_id.get());
        if (leaf == nullptr) {
            return;
        }
        auto* ap = FindOrInsertPathLocked(*leaf,
                                          field_id.get(),
                                          used_index,
                                          index_id,
                                          family,
                                          nested,
                                          path,
                                          decline_reason,
                                          /*create=*/false);
        if (ap == nullptr) {
            return;
        }
        ap->has_operand_scan = true;
        if (idx_rows > 0) {
            ap->operand_idx += idx_rows;
        }
        if (raw_rows > 0) {
            ap->operand_raw += raw_rows;
        }
    }

    void
    AddOperandScan(int64_t expr_id,
                   const IndexDecision& decision,
                   int64_t idx_rows,
                   int64_t raw_rows) {
        AddOperandScan(decision.field_id,
                       expr_id,
                       decision.used_index,
                       decision.index_id,
                       decision.family,
                       decision.nested,
                       decision.path,
                       decision.decline_reason,
                       idx_rows,
                       raw_rows);
    }

    void
    AddElementHits(FieldId field_id,
                   int64_t index_id,
                   int64_t expr_id,
                   int64_t elements) {
        if (elements <= 0) {
            return;
        }
        std::lock_guard lock(mu_);
        auto* leaf = FindLeafLocked(expr_id, field_id.get());
        if (leaf == nullptr) {
            return;
        }
        for (auto& ap : leaf->paths) {
            if (ap.used_index && ap.index_id == index_id) {
                ap.element_hits += elements;
            }
        }
    }

    void
    RegisterHints(const segcore::SegmentInternalInterface& segment,
                  const std::vector<IndexHintOption>& hints,
                  const segcore::SegmentReadSnapshot* snapshot = nullptr);

    void
    MarkHintUsed(int64_t index_id) {
        if (index_id == 0) {
            return;
        }
        std::lock_guard lock(mu_);
        auto it = hint_by_id_.find(index_id);
        if (it != hint_by_id_.end() && hints_[it->second].loaded) {
            hints_[it->second].used = true;
        }
    }

    void
    RecordHintDecline(int64_t index_id, DeclineReason reason) {
        if (index_id == 0 || reason == DeclineReason::None) {
            return;
        }
        std::lock_guard lock(mu_);
        auto it = hint_by_id_.find(index_id);
        if (it == hint_by_id_.end()) {
            return;
        }
        auto& h = hints_[it->second];
        if (h.loaded && reason > h.decline) {
            h.decline = reason;
        }
    }

    template <typename Pred>
    void
    RecordHintTargetDeclineIf(const HintTarget& target,
                              DeclineReason reason,
                              Pred&& pred) {
        if (reason == DeclineReason::None) {
            return;
        }
        std::lock_guard lock(mu_);
        for (auto& h : hints_) {
            if (!h.loaded || !(h.target == target) || !pred(h.index_id)) {
                continue;
            }
            if (reason > h.decline) {
                h.decline = reason;
            }
        }
    }

    void
    RecordHintTargetDecline(const HintTarget& target, DeclineReason reason) {
        RecordHintTargetDeclineIf(
            target, reason, [](int64_t) noexcept { return true; });
    }

    std::string
    Finish() const;

 private:
    enum class DomainState : uint8_t {
        Unknown = 0,
        Empty = 1,
        NonEmpty = 2,
    };

    struct OpSlot {
        int32_t step{0};
        ExplainOp kind{proto::explain::EXPLAIN_OP_UNKNOWN};
        std::string domain;
        int64_t rows_in{0};
        int64_t rows_out{0};
        int64_t time_ns{0};
        int64_t prefetch_wait_ns{0};
        bool cached{false};
    };

    struct AccessPath {
        int64_t field_id{0};
        bool used_index{false};
        int64_t index_id{0};
        bool nested{false};
        std::string family;
        std::string path;
        DeclineReason decline_reason{DeclineReason::None};
        int64_t element_hits{0};
        bool has_operand_scan{false};
        int64_t operand_idx{0};
        int64_t operand_raw{0};
    };

    struct LeafKey {
        int64_t expr_id{0};
        int64_t disambig_field_id{0};

        bool
        operator<(const LeafKey& other) const noexcept {
            const bool a_has = expr_id != 0;
            const bool b_has = other.expr_id != 0;
            if (a_has != b_has) {
                return a_has;
            }
            if (expr_id != other.expr_id) {
                return expr_id < other.expr_id;
            }
            return disambig_field_id < other.disambig_field_id;
        }
    };

    struct LeafRecord {
        LeafRecord(int64_t id, int64_t fid) noexcept : slot(id), field_id(fid) {
        }
        LeafRecord(const LeafRecord&) = delete;
        LeafRecord&
        operator=(const LeafRecord&) = delete;

        LeafSlot slot;
        int64_t field_id{0};
        int32_t op_step{-1};
        bool registered{false};
        bool eval_entered{false};
        bool whole_filter_cached{false};
        DomainState domain_state{DomainState::Unknown};
        std::vector<HintTarget> targets;
        std::vector<AccessPath> paths;
    };

    static LeafKey
    MakeLeafKey(int64_t expr_id, int64_t field_id) noexcept {
        return LeafKey{expr_id, expr_id == 0 ? field_id : 0};
    }

    LeafRecord*
    FindLeafLocked(int64_t expr_id, int64_t field_id) {
        if (expr_id != 0) {
            auto it = by_expr_id_.find(expr_id);
            return it != by_expr_id_.end() ? it->second : nullptr;
        }
        auto it = leaf_map_.find(MakeLeafKey(0, field_id));
        return it != leaf_map_.end() ? it->second : nullptr;
    }

    LeafRecord&
    EnsureLeafLocked(int64_t expr_id, int64_t field_id) {
        if (auto* existing = FindLeafLocked(expr_id, field_id);
            existing != nullptr) {
            if (existing->field_id == 0 && field_id != 0) {
                existing->field_id = field_id;
            }
            return *existing;
        }
        leaves_.emplace_back(expr_id, field_id);
        LeafRecord* ptr = &leaves_.back();
        leaf_map_.emplace(MakeLeafKey(expr_id, field_id), ptr);
        if (expr_id != 0) {
            by_expr_id_.emplace(expr_id, ptr);
        }
        return *ptr;
    }

    static AccessPath*
    FindOrInsertPathLocked(LeafRecord& leaf,
                           int64_t field_id,
                           bool used_index,
                           int64_t index_id,
                           std::string_view family,
                           bool nested,
                           std::string_view path,
                           DeclineReason decline_reason,
                           bool create) {
        for (auto& ap : leaf.paths) {
            if (ap.field_id == field_id && ap.used_index == used_index &&
                ap.index_id == index_id && ap.nested == nested &&
                ap.decline_reason == decline_reason && ap.family == family &&
                ap.path == path) {
                return &ap;
            }
        }
        if (!create) {
            return nullptr;
        }
        leaf.paths.push_back(AccessPath{
            .field_id = field_id,
            .used_index = used_index,
            .index_id = index_id,
            .nested = nested,
            .family = std::string(family),
            .path = std::string(path),
            .decline_reason = decline_reason,
        });
        return &leaf.paths.back();
    }

    void
    EnsureOpSlotLocked(int32_t step) {
        if (static_cast<size_t>(step) >= ops_.size()) {
            ops_.resize(static_cast<size_t>(step) + 1);
        }
    }

    bool
    IsLeafSkipped(const LeafRecord& leaf) const noexcept;

    std::vector<proto::explain::ExplainOpStats*>
    PopulateOps(proto::explain::ExplainSegmentGroup* seg_group) const;

    proto::explain::ExplainOpStats*
    ResolveParentOp(
        const LeafRecord& leaf,
        const std::vector<proto::explain::ExplainOpStats*>& op_nodes,
        proto::explain::ExplainSegmentGroup* seg_group,
        proto::explain::ExplainOpStats*& standalone_filter) const;

    void
    PopulateCondition(int64_t expr_id,
                      const LeafRecord& leaf,
                      proto::explain::ExplainConditionStats* c_pb,
                      int64_t& standalone_out) const;

    DeclineReason
    FallbackHintDeclineLocked(const HintTarget& target) const;

    void
    PopulateHints(proto::explain::ExplainSegmentGroup* seg_group) const;

    struct HintRecord {
        int64_t index_id{0};
        HintTarget target;
        bool loaded{false};
        bool used{false};
        DeclineReason decline{DeclineReason::None};
    };

    int64_t rows_total_;
    bool is_growing_{false};
    bool hints_registered_{false};
    mutable std::mutex mu_;
    std::deque<LeafRecord> leaves_;
    std::unordered_map<int64_t, LeafRecord*> by_expr_id_;
    std::map<LeafKey, LeafRecord*> leaf_map_;
    std::vector<OpSlot> ops_;
    int32_t default_filter_step_{-1};
    std::vector<HintRecord> hints_;
    std::unordered_map<int64_t, size_t> hint_by_id_;
    bool in_leaf_eval_{false};
};

}  // namespace milvus::exec
