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

#include "exec/ExplainRecorder.h"

#include <algorithm>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/QueryInfo.h"
#include "pb/explain.pb.h"
#include "segcore/SegmentInterface.h"

namespace milvus::exec {

namespace {

std::string_view
ConditionDeclineReasonName(DeclineReason reason, bool is_growing) noexcept {
    if (reason == DeclineReason::NoIndexOnField && is_growing) {
        return "growing";
    }
    if (reason == DeclineReason::None) {
        return "unknown";
    }
    return milvus::DeclineReasonName(reason);
}

struct UsedKey {
    int64_t index_id{0};
    std::string family;
    std::string path;

    bool
    operator<(const UsedKey& other) const {
        if (index_id != other.index_id) {
            return index_id < other.index_id;
        }
        if (family != other.family) {
            return family < other.family;
        }
        return path < other.path;
    }
};

struct UsedAccum {
    int64_t idx_scan{0};
    int64_t raw_scan{0};
    int64_t element_hits{0};
};

void
SetTimeAccum(proto::explain::ExplainTimeAccum* dst, int64_t ns) {
    const int64_t clamped = std::max<int64_t>(0, ns);
    dst->set_count(1);
    dst->set_sum_ns(clamped);
    dst->set_min_ns(clamped);
    dst->set_max_ns(clamped);
}

}  // namespace

bool
ExplainRecorder::IsLeafSkipped(const LeafRecord& leaf) const noexcept {
    if (leaf.slot.expr_id == 0 || rows_total_ <= 0 || !leaf.eval_entered ||
        leaf.domain_state == DomainState::Empty) {
        return false;
    }
    return !leaf.slot.evaluated.load(std::memory_order_relaxed);
}

std::vector<proto::explain::ExplainOpStats*>
ExplainRecorder::PopulateOps(
    proto::explain::ExplainSegmentGroup* seg_group) const {
    std::vector<proto::explain::ExplainOpStats*> op_nodes;
    if (ops_.empty()) {
        return op_nodes;
    }
    op_nodes.resize(ops_.size(), nullptr);
    std::map<ExplainOp, int32_t> kind_ordinals;
    for (size_t i = 0; i < ops_.size(); ++i) {
        const auto& op = ops_[i];
        if (op.kind == proto::explain::EXPLAIN_OP_UNKNOWN) {
            continue;
        }
        auto* op_pb = seg_group->add_operators();
        op_pb->set_kind(op.kind);
        const int32_t ordinal = kind_ordinals[op.kind]++;
        if (ordinal > 0) {
            op_pb->set_ordinal(ordinal);
        }
        if (!op.domain.empty()) {
            op_pb->set_domain(op.domain);
        }
        op_pb->set_segments(1);
        if (op.cached) {
            op_pb->set_cached_segments(1);
        }
        op_pb->set_rows_in(op.rows_in);
        op_pb->set_rows_out(op.rows_out);
        SetTimeAccum(op_pb->mutable_time(), op.time_ns);
        SetTimeAccum(op_pb->mutable_prefetch_wait_time(), op.prefetch_wait_ns);
        op_nodes[i] = op_pb;
    }
    return op_nodes;
}

proto::explain::ExplainOpStats*
ExplainRecorder::ResolveParentOp(
    const LeafRecord& leaf,
    const std::vector<proto::explain::ExplainOpStats*>& op_nodes,
    proto::explain::ExplainSegmentGroup* seg_group,
    proto::explain::ExplainOpStats*& standalone_filter) const {
    if (!op_nodes.empty()) {
        int32_t step = leaf.op_step >= 0 ? leaf.op_step : default_filter_step_;
        if (step >= 0 && static_cast<size_t>(step) < op_nodes.size() &&
            op_nodes[step] != nullptr) {
            return op_nodes[step];
        }
        for (auto* candidate : op_nodes) {
            if (candidate != nullptr &&
                candidate->kind() == proto::explain::EXPLAIN_OP_FILTER) {
                return candidate;
            }
        }
    }
    if (standalone_filter == nullptr) {
        standalone_filter = seg_group->add_operators();
        standalone_filter->set_kind(proto::explain::EXPLAIN_OP_FILTER);
        standalone_filter->set_segments(1);
        standalone_filter->set_rows_in(rows_total_);
    }
    return standalone_filter;
}

void
ExplainRecorder::PopulateCondition(int64_t expr_id,
                                   const LeafRecord& leaf,
                                   proto::explain::ExplainConditionStats* c_pb,
                                   int64_t& standalone_out) const {
    c_pb->set_expr_id(expr_id);
    c_pb->set_field_id(leaf.field_id);
    c_pb->set_segments(1);

    const int64_t rows_in = leaf.slot.rows_in.load(std::memory_order_relaxed);
    const int64_t rows_raw = leaf.slot.raw_scan.load(std::memory_order_relaxed);
    const int64_t rows_out = leaf.slot.rows_out.load(std::memory_order_relaxed);
    const int64_t phase1_idx =
        leaf.slot.phase1_idx_scan.load(std::memory_order_relaxed);

    int64_t cond_idx_scan = 0;
    int64_t cond_raw_scan = 0;
    int64_t cond_element_hits = 0;
    std::map<UsedKey, UsedAccum> used_map;
    std::map<std::string_view, int64_t> reason_raw_map;

    for (const auto& ap : leaf.paths) {
        const int64_t raw_scan =
            ap.has_operand_scan ? ap.operand_raw : rows_raw;
        const bool effective_used_index =
            ap.used_index &&
            !(ap.has_operand_scan && rows_in > 0 && ap.operand_idx == 0);
        const int64_t idx_scan =
            effective_used_index
                ? (ap.has_operand_scan
                       ? ap.operand_idx
                       : (phase1_idx > 0 ? phase1_idx : rows_in))
                : 0;

        cond_idx_scan = std::max(cond_idx_scan, idx_scan);
        cond_raw_scan = std::max(cond_raw_scan, raw_scan);
        cond_element_hits += ap.element_hits;

        if (effective_used_index) {
            UsedKey uk{ap.index_id, ap.family, ap.path};
            auto& u = used_map[uk];
            u.idx_scan = std::max(u.idx_scan, idx_scan);
            u.raw_scan = std::max(u.raw_scan, raw_scan);
            u.element_hits += ap.element_hits;
        } else {
            DeclineReason raw_reason = ap.decline_reason;
            if (raw_reason == DeclineReason::None && ap.used_index &&
                !effective_used_index) {
                raw_reason = DeclineReason::IndexUnusable;
            }
            if (auto reason_name =
                    ConditionDeclineReasonName(raw_reason, is_growing_);
                !reason_name.empty()) {
                auto& r_raw = reason_raw_map[reason_name];
                r_raw = std::max(r_raw, raw_scan);
            }
        }
    }

    c_pb->set_rows_in(rows_in);
    c_pb->set_rows_out(rows_out);
    c_pb->set_idx_scan(cond_idx_scan);
    c_pb->set_raw_scan(cond_raw_scan);
    c_pb->set_element_hits(cond_element_hits);
    standalone_out = std::max(standalone_out, rows_out);

    const int64_t eval_ns = leaf.slot.eval_ns.load(std::memory_order_relaxed);
    const int64_t pf_ns = leaf.slot.prefetch_ns.load(std::memory_order_relaxed);
    const bool single_access_path =
        (used_map.size() + reason_raw_map.size()) == 1;
    const bool rows_recorded =
        leaf.slot.rows_recorded.load(std::memory_order_relaxed);
    const bool populate_sub_rows =
        single_access_path && (!leaf.whole_filter_cached || rows_recorded);
    const bool emit_eval_time = expr_id != 0 && !leaf.whole_filter_cached;

    if (expr_id != 0) {
        SetTimeAccum(c_pb->mutable_prefetch_time(), pf_ns);
        if (emit_eval_time) {
            SetTimeAccum(c_pb->mutable_eval_time(), eval_ns);
        }
    }

    for (const auto& [uk, u] : used_map) {
        auto* u_pb = c_pb->add_used();
        u_pb->set_index_id(uk.index_id);
        if (!uk.family.empty()) {
            u_pb->set_family(uk.family);
        }
        if (!uk.path.empty()) {
            u_pb->set_path(uk.path);
        }
        u_pb->set_segments(1);
        u_pb->set_idx_scan(u.idx_scan);
        u_pb->set_raw_scan(u.raw_scan);
        u_pb->set_element_hits(u.element_hits);
        if (populate_sub_rows) {
            u_pb->set_rows_segments(1);
            u_pb->set_rows_in(rows_in);
            u_pb->set_rows_out(rows_out);
        }
        if (single_access_path && expr_id != 0) {
            if (emit_eval_time) {
                SetTimeAccum(u_pb->mutable_eval_time(), eval_ns);
            }
            SetTimeAccum(u_pb->mutable_prefetch_time(), pf_ns);
        }
    }

    bool has_raw_fallback = false;
    for (const auto& [reason, r_raw] : reason_raw_map) {
        if (reason != "not_nullable" && reason != "constant_folded" &&
            (reason != "cached" || r_raw > 0)) {
            has_raw_fallback = true;
        }
        auto* r_pb = c_pb->add_reasons();
        r_pb->set_reason(reason.data(), reason.size());
        r_pb->set_segments(1);
        r_pb->set_raw_scan(r_raw);
        if (populate_sub_rows) {
            r_pb->set_rows_segments(1);
            r_pb->set_rows_in(rows_in);
            r_pb->set_rows_out(rows_out);
        }
        if (single_access_path && expr_id != 0) {
            if (emit_eval_time) {
                SetTimeAccum(r_pb->mutable_eval_time(), eval_ns);
            }
            SetTimeAccum(r_pb->mutable_prefetch_time(), pf_ns);
        }
    }
    if (has_raw_fallback) {
        c_pb->set_raw_scan_segments(1);
    }
}

void
ExplainRecorder::RegisterHints(const segcore::SegmentInternalInterface& segment,
                               const std::vector<IndexHintOption>& hints,
                               const segcore::SegmentReadSnapshot* snapshot) {
    const bool is_growing = segment.type() == SegmentType::Growing;
    std::lock_guard lock(mu_);
    is_growing_ = is_growing;
    if (hints_registered_ || hints.empty()) {
        hints_registered_ = true;
        return;
    }
    hints_registered_ = true;
    if (is_growing) {
        for (const auto& hint : hints) {
            if (hint.index_id != 0 &&
                hint_by_id_.emplace(hint.index_id, hints_.size()).second) {
                hints_.push_back(HintRecord{.index_id = hint.index_id});
            }
        }
        return;
    }

    std::unordered_map<int64_t, std::vector<segcore::IndexRegistration>>
        regs_by_field;
    for (const auto& hint : hints) {
        if (hint.index_id == 0 ||
            hint_by_id_.find(hint.index_id) != hint_by_id_.end()) {
            continue;
        }
        auto [regs_it, inserted] = regs_by_field.try_emplace(hint.field_id);
        if (inserted) {
            regs_it->second =
                snapshot ? snapshot->IndexRegistrations(FieldId(hint.field_id))
                         : segment.IndexRegistrations(FieldId(hint.field_id));
        }
        const auto id_target =
            segcore::IndexIdentity::PreBuiltIndex(hint.index_id);
        const auto it = std::find_if(
            regs_it->second.begin(),
            regs_it->second.end(),
            [&](const auto& reg) { return reg.key.identity == id_target; });
        HintRecord rec{.index_id = hint.index_id};
        if (it != regs_it->second.end()) {
            const bool is_json = it->json_cast_type.data_type() !=
                                 JsonCastType::DataType::UNKNOWN;
            rec.loaded = true;
            rec.target = HintTarget{
                .field_id = FieldId(hint.field_id),
                .is_json = is_json,
                .json_path = is_json ? it->json_path : std::string{},
            };
        }
        hint_by_id_.emplace(hint.index_id, hints_.size());
        hints_.push_back(std::move(rec));
    }
}

DeclineReason
ExplainRecorder::FallbackHintDeclineLocked(const HintTarget& target) const {
    if (rows_total_ <= 0) {
        return DeclineReason::Skipped;
    }
    DeclineReason out = DeclineReason::None;
    for (const auto& [_, leaf_ptr] : leaf_map_) {
        const auto& leaf = *leaf_ptr;
        bool matches =
            std::find(leaf.targets.begin(), leaf.targets.end(), target) !=
            leaf.targets.end();
        if (!matches && leaf.targets.empty() && !target.is_json) {
            matches =
                (leaf.field_id == target.field_id.get()) ||
                std::any_of(leaf.paths.begin(),
                            leaf.paths.end(),
                            [&](const AccessPath& ap) {
                                return ap.field_id == target.field_id.get();
                            });
        }
        if (!matches) {
            continue;
        }
        const bool evaluated =
            leaf.eval_entered && leaf.domain_state != DomainState::Empty &&
            leaf.slot.evaluated.load(std::memory_order_relaxed);
        out = std::max(out,
                       evaluated ? DeclineReason::CapabilityMismatch
                                 : DeclineReason::Skipped);
    }
    return out;
}

void
ExplainRecorder::PopulateHints(
    proto::explain::ExplainSegmentGroup* seg_group) const {
    for (const auto& h : hints_) {
        auto* h_pb = seg_group->add_hints();
        h_pb->set_index_id(h.index_id);
        if (h.used && !is_growing_) {
            h_pb->set_used_segments(1);
            continue;
        }
        std::string_view reason;
        if (is_growing_) {
            reason = "growing";
        } else if (!h.loaded) {
            reason = "not_loaded";
        } else {
            const DeclineReason d = h.decline != DeclineReason::None
                                        ? h.decline
                                        : FallbackHintDeclineLocked(h.target);
            reason = d == DeclineReason::None ? "unreferenced"
                                              : milvus::DeclineReasonName(d);
        }
        auto* r = h_pb->add_unused();
        r->set_reason(reason.data(), reason.size());
        r->set_segments(1);
    }
}

std::string
ExplainRecorder::Finish() const {
    std::lock_guard lock(mu_);
    proto::explain::ExecutionExplain explain_pb;
    auto* seg_group = explain_pb.mutable_group();
    seg_group->set_segments(1);
    seg_group->set_sealed_segments(is_growing_ ? 0 : 1);
    seg_group->set_growing_segments(is_growing_ ? 1 : 0);
    seg_group->set_rows_total(rows_total_);

    auto op_nodes = PopulateOps(seg_group);
    proto::explain::ExplainOpStats* standalone_filter = nullptr;
    int64_t standalone_out = 0;

    for (const auto& [key, leaf_ptr] : leaf_map_) {
        const auto& leaf = *leaf_ptr;
        const bool skipped = IsLeafSkipped(leaf);
        if (leaf.paths.empty() && !skipped) {
            continue;
        }
        auto* parent_op =
            ResolveParentOp(leaf, op_nodes, seg_group, standalone_filter);
        auto* c_pb = parent_op->add_conditions();
        if (skipped) {
            c_pb->set_expr_id(key.expr_id);
            c_pb->set_field_id(leaf.field_id);
            c_pb->set_segments(1);
            c_pb->set_skipped_segments(1);
            if (key.expr_id != 0) {
                SetTimeAccum(
                    c_pb->mutable_prefetch_time(),
                    leaf.slot.prefetch_ns.load(std::memory_order_relaxed));
            }
            continue;
        }
        PopulateCondition(key.expr_id, leaf, c_pb, standalone_out);
    }

    if (standalone_filter != nullptr) {
        standalone_filter->set_rows_out(standalone_out);
    }

    PopulateHints(seg_group);

    return explain_pb.SerializeAsString();
}

}  // namespace milvus::exec
