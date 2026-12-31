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

#include "Expr.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <ratio>

#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/JsonUtils.h"
#include "common/Tracer.h"
#include "exec/expression/AlwaysTrueExpr.h"
#include "exec/expression/BinaryArithOpEvalRangeExpr.h"
#include "exec/expression/BinaryRangeExpr.h"
#include "exec/expression/CallExpr.h"
#include "exec/expression/ColumnExpr.h"
#include "exec/expression/CompareExpr.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/ExistsExpr.h"
#include "exec/expression/GISConjunctExpr.h"
#include "exec/expression/GISFunctionFilterExpr.h"
#include "exec/expression/JsonContainsExpr.h"
#include "exec/expression/LikeConjunctExpr.h"
#include "exec/expression/LogicalBinaryExpr.h"
#include "exec/expression/LogicalUnaryExpr.h"
#include "exec/expression/MatchExpr.h"
#include "exec/expression/MembershipFilterExpr.h"
#include "exec/expression/NullExpr.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "exec/expression/TermExpr.h"
#include "exec/expression/TimestamptzArithCompareExpr.h"
#include "exec/expression/UnaryExpr.h"
#include "exec/expression/ValueExpr.h"
#include "expr/ITypeExpr.h"
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "pb/plan.pb.h"
#include "prometheus/histogram.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/Utils.h"
#include "common/TypesPlanPb.h"

namespace milvus {
namespace exec {

void
Expr::WaitForPrefetches(const std::vector<ExprPtr>& exprs) {
    std::exception_ptr first_error;
    for (const auto& expr : exprs) {
        try {
            expr->WaitPrefetch();
        } catch (...) {
            // Other workers still borrow the request's OpContext.
            if (!first_error) {
                first_error = std::current_exception();
            }
        }
    }
    if (first_error) {
        std::rethrow_exception(first_error);
    }
}

void
Expr::JoinPrefetch(std::optional<folly::Future<folly::Unit>>& pending) {
    auto future = std::move(*pending);
    pending.reset();
    const auto start = std::chrono::steady_clock::now();
    std::move(future).get();
    const auto wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    RecordForegroundPrefetchWaitNs(wait_ns);
}

int64_t
Expr::PrefetchWaitNs() const {
    int64_t total = prefetch_wait_ns_;
    for (const auto& input : inputs_) {
        total += input->PrefetchWaitNs();
    }
    return total;
}

void
SegmentExpr::PrefetchJsonStats() {
    if (active_count_ == 0 || has_offset_input_ ||
        segment_->type() != SegmentType::Sealed) {
        return;
    }
    // Empty IN/CONTAINS has no typed value. EXISTS accepts any cast type.
    if (value_type_ == DataType::NONE && !allow_any_json_cast_type_) {
        return;
    }
    prefetched_json_stats_cache_ = LookupCachedIndexBitmaps();
    if (prefetched_json_stats_cache_.result) {
        return;
    }
    try {
        auto stats = segment_->GetJsonStats(op_ctx_, field_id_);
        if (stats) {
            PrefetchJsonStatsPath(*stats, index::JsonPointer(nested_path_));
        }
    } catch (const std::exception& e) {
        // This is speculative: a preceding predicate may short-circuit.
        // The demand reader retries and reports its own error if used.
        LOG_DEBUG("JSON stats prefetch for field {} failed: {}",
                  field_id_.get(),
                  e.what());
    }
}

void
SegmentExpr::PrefetchJsonStatsPath(index::JsonKeyStats& stats,
                                   const std::string& pointer) const {
    using index::JSONType;
    switch (is_json_contains_ ? DataType::ARRAY : value_type_) {
        case DataType::BOOL:
            stats.PrefetchTypedColumns(op_ctx_, pointer, {JSONType::BOOL});
            break;
        case DataType::INT64:
        case DataType::DOUBLE:
            stats.PrefetchTypedColumns(
                op_ctx_, pointer, {JSONType::INT64, JSONType::DOUBLE});
            break;
        case DataType::VARCHAR:
        case DataType::STRING:
            stats.PrefetchTypedColumns(op_ctx_, pointer, {JSONType::STRING});
            break;
        case DataType::ARRAY:
            stats.PrefetchTypedColumns(op_ctx_, pointer, {JSONType::ARRAY});
            break;
        default:
            break;
    }
}

SegmentExpr::~SegmentExpr() {
    // record accumulated json filter latencies as segment-level metrics.
    // latencies are accumulated in microseconds and converted to milliseconds for Observe.
    // this avoids per-batch metric overhead and provides more meaningful
    // segment-level measurements.
    if (json_filter_bruteforce_latency_us_ > 0) {
        milvus::monitor::internal_json_filter_latency_bruteforce.Observe(
            json_filter_bruteforce_latency_us_ / 1000.0);
    }
    if (json_filter_stats_latency_us_ > 0) {
        milvus::monitor::internal_json_filter_latency_json_stats.Observe(
            json_filter_stats_latency_us_ / 1000.0);
    }
    if (json_stats_shredding_latency_us_ > 0) {
        milvus::monitor::internal_json_stats_latency_shredding.Observe(
            json_stats_shredding_latency_us_ / 1000.0);
    }
    if (json_stats_shared_latency_us_ > 0) {
        milvus::monitor::internal_json_stats_latency_shared.Observe(
            json_stats_shared_latency_us_ / 1000.0);
    }
}

std::string
HintTarget::ToString(const Schema* schema) const {
    if (schema != nullptr && schema->get_dynamic_field_id().has_value() &&
        *schema->get_dynamic_field_id() == field_id) {
        std::vector<std::string> tokens;
        if (!json_path.empty() && json_path[0] == '/') {
            tokens = milvus::parse_json_pointer(json_path);
        }
        if (tokens.empty()) {
            return "dynamic field";
        }
        if (tokens.size() == 1) {
            return fmt::format("field \"{}\"", tokens[0]);
        }
        std::vector<std::string> sub_tokens(tokens.begin() + 1, tokens.end());
        return fmt::format(
            "field \"{}\" path \"{}\"", tokens[0], Json::pointer(sub_tokens));
    }

    std::string field_label;
    if (schema != nullptr) {
        const auto& fields = schema->get_fields();
        if (auto it = fields.find(field_id); it != fields.end()) {
            field_label = it->second.get_name().get();
        }
    }
    if (field_label.empty()) {
        field_label = std::to_string(field_id.get());
    }
    if (is_json && !json_path.empty()) {
        return fmt::format("field \"{}\" path \"{}\"", field_label, json_path);
    }
    return fmt::format("field \"{}\"", field_label);
}

void
ExprSet::ValidateStrictIndexHints() {
    if (!NeedsStrictIndexHintValidation()) {
        return;
    }
    strict_hints_validated_ = true;
    if (query_context_ == nullptr || query_context_->get_active_count() <= 0 ||
        query_context_->get_segment() == nullptr) {
        return;
    }
    const auto& hints = query_context_->get_plan_options().index_hints;
    if (hints.empty()) {
        return;
    }

    std::vector<IndexAccess> accesses;
    for (const auto& root : exprs_) {
        if (root != nullptr) {
            root->CollectIndexAccesses(accesses);
        }
    }
    if (accesses.empty()) {
        return;
    }

    // Strict mode enforces hint consumption on sealed segments that have loaded
    // the hinted index; unloaded, growing, or small unindexed segments carry no
    // matching PreBuiltIndex registration and pass through with normal selection.
    const auto snapshot = query_context_->get_read_snapshot();
    const auto* segment = query_context_->get_segment();
    std::unordered_map<int64_t, std::vector<segcore::IndexRegistration>>
        regs_by_field;

    const IndexHintOption* failed_hint = nullptr;
    HintTarget failed_target;
    DeclineReason failed_reason = DeclineReason::None;

    for (const auto& hint : hints) {
        auto [regs_it, inserted] = regs_by_field.try_emplace(hint.field_id);
        if (inserted) {
            regs_it->second =
                snapshot ? snapshot->IndexRegistrations(FieldId(hint.field_id))
                         : segment->IndexRegistrations(FieldId(hint.field_id));
        }
        const auto id_target =
            segcore::IndexIdentity::PreBuiltIndex(hint.index_id);
        const auto reg_it = std::find_if(
            regs_it->second.begin(),
            regs_it->second.end(),
            [&](const auto& reg) { return reg.key.identity == id_target; });
        if (reg_it == regs_it->second.end()) {
            continue;
        }
        const HintTarget target = HintTargetFromRegistration(*reg_it);
        if (failed_hint != nullptr && !(target == failed_target)) {
            continue;
        }

        bool touched = false;
        bool satisfied = false;
        DeclineReason reason = DeclineReason::None;
        for (const auto& access : accesses) {
            if (!(access.target == target)) {
                continue;
            }
            touched = true;
            if (access.consumed_hint) {
                satisfied = true;
                break;
            }
            reason = std::max(reason, access.ReasonForHint(hint.index_id));
        }
        if (!touched || satisfied) {
            continue;
        }
        if (failed_hint == nullptr || reason > failed_reason) {
            failed_hint = &hint;
            failed_target = target;
            failed_reason = reason;
        }
    }

    if (failed_hint != nullptr) {
        const std::string index_label =
            failed_hint->index_name.empty()
                ? std::to_string(failed_hint->index_id)
                : failed_hint->index_name;
        const auto schema = query_context_->get_read_schema();
        const char* reason_name = DeclineReasonName(failed_reason);
        LOG_WARN(
            "strict index_hints unsatisfied, segmentID:{}, fieldID:{}, "
            "jsonPath:{}, indexID:{}, indexName:{}, reason:{}",
            segment->get_segment_id(),
            failed_hint->field_id,
            failed_target.json_path,
            failed_hint->index_id,
            index_label,
            reason_name);
        ThrowInfo(InvalidParameter,
                  "index_hints index \"{}\" on {} cannot be satisfied "
                  "(strict mode): {}",
                  index_label,
                  failed_target.ToString(schema.get()),
                  reason_name);
    }
}

void
ExprSet::Eval(int32_t begin,
              int32_t end,
              bool initialize,
              EvalCtx& context,
              std::vector<VectorPtr>& results) {
    tracer::AutoSpan span("ExprSet::Eval", tracer::GetRootSpan(), true);
    if (NeedsStrictIndexHintValidation()) {
        ValidateStrictIndexHints();
    }

    results.resize(exprs_.size());
    auto* exec_ctx = context.get_exec_context();
    auto* query_ctx =
        exec_ctx != nullptr ? exec_ctx->get_query_context() : nullptr;
    auto* explain =
        exec_ctx != nullptr ? exec_ctx->get_explain().get() : nullptr;
    if (explain == nullptr) {
        for (size_t i = begin; i < end; ++i) {
            milvus::exec::checkCancellation(query_ctx);
            exprs_[i]->Eval(context, results[i]);
        }
        return;
    }
    if (!explain_eval_marked_) {
        explain_eval_marked_ = true;
        for (size_t i = begin; i < end; ++i) {
            MarkExplainEvalEntered({exprs_[i]}, explain);
        }
    }
    for (size_t i = begin; i < end; ++i) {
        milvus::exec::checkCancellation(query_ctx);
        EvalChildWithExplain(exprs_[i], context, results[i], explain);
    }
}

// Create TTL field filtering expression if schema has TTL field configured
// Returns a single OR expression: ttl_field is null OR ttl_field > physical_us
// This means: keep entities with null TTL (never expire) OR entities with TTL > current time (not expired)
expr::TypedExprPtr
CreateTTLFieldFilterExpression(QueryContext* query_context) {
    auto schema = query_context->get_read_schema();
    if (!schema->get_ttl_field_id().has_value()) {
        return nullptr;
    }

    auto ttl_field_id = schema->get_ttl_field_id().value();
    auto& ttl_field_meta = (*schema)[ttl_field_id];

    // Use entity_ttl_physical_time_us (already converted to physical microseconds in Go layer)
    // instead of query_timestamp (MVCC time) to ensure correct expiration judgment
    // See issue #47413 - Strong consistency uses MVCC timestamp which doesn't advance
    // without new writes, causing entity-level TTL to fail
    int64_t physical_us = query_context->get_entity_ttl_physical_time_us();

    expr::ColumnInfo ttl_column_info(ttl_field_id,
                                     ttl_field_meta.get_data_type(),
                                     {},
                                     ttl_field_meta.is_nullable());

    auto ttl_is_null_expr = std::make_shared<expr::NullExpr>(
        ttl_column_info, proto::plan::NullExpr_NullOp_IsNull);

    proto::plan::GenericValue ttl_threshold;
    ttl_threshold.set_int64_val(physical_us);
    auto ttl_greater_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        ttl_column_info, proto::plan::OpType::GreaterThan, ttl_threshold);

    auto ttl_or_expr = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::Or,
        ttl_is_null_expr,
        ttl_greater_expr);

    // The comparison and its enclosing OR depend on the request's physical
    // time. Skip their result-cache work, but leave the stable IS NULL child
    // and the user filter under their normal cache policies. Internal TTL
    // predicates also never inherit user index_hints / strict enforcement.
    ttl_greater_expr->SetResultCacheAllowed(false);
    ttl_or_expr->SetResultCacheAllowed(false);
    ttl_or_expr->SetIndexHintsAllowed(false);

    return ttl_or_expr;
}

static ExprPtr
CompileExpressionImpl(const expr::TypedExprPtr& expr,
                      QueryContext* context,
                      const std::unordered_set<std::string>& flatten_candidates,
                      bool enable_constant_folding,
                      const std::vector<IndexHintOption>* index_hints,
                      ExplainRecorder* explain);

std::vector<ExprPtr>
CompileExpressions(const std::vector<expr::TypedExprPtr>& sources,
                   ExecContext* context,
                   const std::unordered_set<std::string>& flatten_candidate,
                   bool enable_constant_folding,
                   ExprScope scope,
                   bool apply_index_hints) {
    std::vector<std::shared_ptr<Expr>> exprs;
    exprs.reserve(sources.size());

    auto* query_context = context->get_query_context();
    const auto& plan_hints = query_context->get_plan_options().index_hints;
    const auto* index_hints =
        (apply_index_hints && !plan_hints.empty()) ? &plan_hints : nullptr;
    auto* explain = context != nullptr ? context->get_explain().get() : nullptr;

    // Entity TTL is a parent-row predicate, never an element predicate, and
    // never inherits user index_hints / index_hint_strict or explain.
    auto ttl_expr = scope == ExprScope::Row
                        ? CreateTTLFieldFilterExpression(query_context)
                        : nullptr;

    // Merge TTL expression with the first source expression if TTL exists.
    for (size_t i = 0; i < sources.size(); ++i) {
        expr::TypedExprPtr expr_to_compile = sources[i];
        if (i == 0 && ttl_expr != nullptr) {
            expr_to_compile = std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And, sources[i], ttl_expr);
        }
        exprs.emplace_back(CompileExpressionImpl(expr_to_compile,
                                                 query_context,
                                                 flatten_candidate,
                                                 enable_constant_folding,
                                                 index_hints,
                                                 explain));
    }

    if (OPTIMIZE_EXPR_ENABLED.load()) {
        OptimizeCompiledExprs(context, exprs);
    }

    // Apply polarity to the final tree before execution so EXISTS knows
    // whether legacy stats need an exact recheck.
    for (const auto& expr : exprs) {
        expr->SetFilterNegated(false);
    }

    if (ExprResCacheManager::IsEnabled()) {
        DecorateRawExprCache(exprs,
                             query_context->get_op_context(),
                             query_context->get_enable_sub_expr_cache_write());
    }

    return exprs;
}

static std::optional<std::string>
ShouldFlatten(const expr::TypedExprPtr& expr,
              const std::unordered_set<std::string>& flat_candidates = {}) {
    if (auto call =
            std::dynamic_pointer_cast<const expr::LogicalBinaryExpr>(expr)) {
        if (call->op_type_ == expr::LogicalBinaryExpr::OpType::And ||
            call->op_type_ == expr::LogicalBinaryExpr::OpType::Or) {
            return call->name();
        }
    }
    return std::nullopt;
}

static bool
IsCall(const expr::TypedExprPtr& expr, const std::string& name) {
    if (auto call =
            std::dynamic_pointer_cast<const expr::LogicalBinaryExpr>(expr)) {
        return call->name() == name;
    }
    return false;
}

static bool
AllInputTypeEqual(const expr::TypedExprPtr& expr) {
    const auto& inputs = expr->inputs();
    for (int i = 1; i < inputs.size(); i++) {
        if (inputs[0]->type() != inputs[i]->type()) {
            return false;
        }
    }
    return true;
}

static void
FlattenInput(const expr::TypedExprPtr& input,
             const std::string& flatten_call,
             std::vector<expr::TypedExprPtr>& flat) {
    if (IsCall(input, flatten_call) && AllInputTypeEqual(input) &&
        input->IsIndexHintsAllowed()) {
        for (auto& child : input->inputs()) {
            FlattenInput(child, flatten_call, flat);
        }
    } else {
        flat.emplace_back(input);
    }
}

static std::vector<ExprPtr>
CompileInputsImpl(const expr::TypedExprPtr& expr,
                  QueryContext* context,
                  const std::unordered_set<std::string>& flatten_cadidates,
                  const std::vector<IndexHintOption>* index_hints,
                  ExplainRecorder* explain) {
    std::vector<ExprPtr> compiled_inputs;
    auto flatten = ShouldFlatten(expr);
    for (auto& input : expr->inputs()) {
        if (dynamic_cast<const expr::InputTypeExpr*>(input.get())) {
            AssertInfo(
                dynamic_cast<const expr::FieldAccessTypeExpr*>(expr.get()),
                "An InputReference can only occur under a FieldReference");
        } else {
            if (flatten.has_value()) {
                std::vector<expr::TypedExprPtr> flat_exprs;
                FlattenInput(input, flatten.value(), flat_exprs);
                for (auto& flat_input : flat_exprs) {
                    compiled_inputs.push_back(
                        CompileExpressionImpl(flat_input,
                                              context,
                                              flatten_cadidates,
                                              false,
                                              index_hints,
                                              explain));
                }
            } else {
                compiled_inputs.push_back(
                    CompileExpressionImpl(input,
                                          context,
                                          flatten_cadidates,
                                          false,
                                          index_hints,
                                          explain));
            }
        }
    }
    return compiled_inputs;
}

std::vector<ExprPtr>
CompileInputs(const expr::TypedExprPtr& expr,
              QueryContext* context,
              const std::unordered_set<std::string>& flatten_cadidates,
              ExplainRecorder* explain) {
    const auto& plan_hints = context->get_plan_options().index_hints;
    const auto* index_hints =
        (expr->IsIndexHintsAllowed() && !plan_hints.empty()) ? &plan_hints
                                                             : nullptr;
    return CompileInputsImpl(
        expr, context, flatten_cadidates, index_hints, explain);
}

ExprPtr
CompileExpression(const expr::TypedExprPtr& expr,
                  QueryContext* context,
                  const std::unordered_set<std::string>& flatten_candidates,
                  bool enable_constant_folding,
                  ExplainRecorder* explain) {
    const auto& plan_hints = context->get_plan_options().index_hints;
    const auto* index_hints = plan_hints.empty() ? nullptr : &plan_hints;
    return CompileExpressionImpl(expr,
                                 context,
                                 flatten_candidates,
                                 enable_constant_folding,
                                 index_hints,
                                 explain);
}

static ExprPtr
CompileExpressionImpl(const expr::TypedExprPtr& expr,
                      QueryContext* context,
                      const std::unordered_set<std::string>& flatten_candidates,
                      bool enable_constant_folding,
                      const std::vector<IndexHintOption>* index_hints,
                      ExplainRecorder* explain) {
    const auto* node_hints =
        expr->IsIndexHintsAllowed() ? index_hints : nullptr;
    ExprPtr result;
    auto compiled_inputs = CompileInputsImpl(
        expr, context, flatten_candidates, node_hints, explain);

    auto GetTypes = [](const std::vector<ExprPtr>& exprs) {
        std::vector<DataType> types;
        types.reserve(exprs.size());
        for (auto& expr : exprs) {
            types.push_back(expr->type());
        }
        return types;
    };
    auto input_types = GetTypes(compiled_inputs);
    auto op_ctx = context->get_op_context();
    const auto& plan_options = context->get_plan_options();

    if (auto call = std::dynamic_pointer_cast<const expr::CallExpr>(expr)) {
        result = std::make_shared<PhyCallExpr>(
            std::move(compiled_inputs),
            call,
            "PhyCallExpr",
            op_ctx,
            context->get_active_count(),
            context->query_config()->get_expr_batch_size());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::UnaryRangeFilterExpr>(expr)) {
        result = std::make_shared<PhyUnaryRangeFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyUnaryRangeFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            plan_options,
            context->get_enable_sub_expr_cache_write(),
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::LogicalUnaryExpr>(expr)) {
        result =
            std::make_shared<PhyLogicalUnaryExpr>(std::move(compiled_inputs),
                                                  casted_expr,
                                                  "PhyLogicalUnaryExpr",
                                                  op_ctx);
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::TermFilterExpr>(expr)) {
        result = std::make_shared<PhyTermFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyTermFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->get_query_timestamp(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            plan_options,
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::LogicalBinaryExpr>(expr)) {
        if (casted_expr->op_type_ ==
                milvus::expr::LogicalBinaryExpr::OpType::And ||
            casted_expr->op_type_ ==
                milvus::expr::LogicalBinaryExpr::OpType::Or) {
            result = std::make_shared<PhyConjunctFilterExpr>(
                std::move(compiled_inputs),
                casted_expr->op_type_ ==
                    milvus::expr::LogicalBinaryExpr::OpType::And,
                op_ctx);
        } else {
            result = std::make_shared<PhyLogicalBinaryExpr>(
                std::move(compiled_inputs),
                casted_expr,
                "PhyLogicalBinaryExpr",
                op_ctx);
        }
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::BinaryRangeFilterExpr>(expr)) {
        result = std::make_shared<PhyBinaryRangeFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyBinaryRangeFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            plan_options,
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::AlwaysTrueExpr>(expr)) {
        result = std::make_shared<PhyAlwaysTrueExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyAlwaysTrueExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::BinaryArithOpEvalRangeExpr>(expr)) {
        result = std::make_shared<PhyBinaryArithOpEvalRangeExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyBinaryArithOpEvalRangeExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::TimestamptzArithCompareExpr>(expr)) {
        result = std::make_shared<PhyTimestamptzArithCompareExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyTimestamptzArithCompareExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto casted_expr =
                   std::dynamic_pointer_cast<const milvus::expr::CompareExpr>(
                       expr)) {
        result = std::make_shared<PhyCompareFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyCompareFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_read_snapshot().get());
    } else if (auto casted_expr =
                   std::dynamic_pointer_cast<const milvus::expr::ExistsExpr>(
                       expr)) {
        result = std::make_shared<PhyExistsFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyExistsFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            plan_options,
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::JsonContainsExpr>(expr)) {
        result = std::make_shared<PhyJsonContainsFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyJsonContainsFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            plan_options,
            context->get_read_snapshot().get());
    } else if (auto value_expr =
                   std::dynamic_pointer_cast<const milvus::expr::ValueExpr>(
                       expr)) {
        // used for function call arguments, may emit any type
        result = std::make_shared<PhyValueExpr>(
            std::move(compiled_inputs),
            value_expr,
            "PhyValueExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size());
    } else if (auto column_expr =
                   std::dynamic_pointer_cast<const milvus::expr::ColumnExpr>(
                       expr)) {
        result = std::make_shared<PhyColumnExpr>(
            std::move(compiled_inputs),
            column_expr,
            "PhyColumnExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_read_snapshot().get());
    } else if (auto column_expr =
                   std::dynamic_pointer_cast<const milvus::expr::NullExpr>(
                       expr)) {
        result = std::make_shared<PhyNullExpr>(
            std::move(compiled_inputs),
            column_expr,
            "PhyNullExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto casted_expr = std::dynamic_pointer_cast<
                   const milvus::expr::GISFunctionFilterExpr>(expr)) {
        result = std::make_shared<PhyGISFunctionFilterExpr>(
            std::move(compiled_inputs),
            casted_expr,
            "PhyGISFunctionFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto match_expr =
                   std::dynamic_pointer_cast<const milvus::expr::MatchExpr>(
                       expr)) {
        result = std::make_shared<PhyMatchFilterExpr>(
            std::move(compiled_inputs),
            match_expr,
            "PhyMatchFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size());
        result->SetSnapshot(context->get_read_snapshot().get());
    } else if (auto bloom_filter_expr = std::dynamic_pointer_cast<
                   const milvus::expr::BloomFilterExpr>(expr)) {
        result = std::make_shared<PhyBloomFilterExpr>(
            std::move(compiled_inputs),
            bloom_filter_expr,
            "PhyBloomFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto roaring_filter_expr = std::dynamic_pointer_cast<
                   const milvus::expr::RoaringFilterExpr>(expr)) {
        result = std::make_shared<PhyRoaringFilterExpr>(
            std::move(compiled_inputs),
            roaring_filter_expr,
            "PhyRoaringFilterExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else if (auto value_set_expr =
                   std::dynamic_pointer_cast<const milvus::expr::ValueSetExpr>(
                       expr)) {
        result = std::make_shared<PhyValueSetExpr>(
            std::move(compiled_inputs),
            value_set_expr,
            "PhyValueSetExpr",
            op_ctx,
            context->get_segment(),
            context->get_active_count(),
            context->query_config()->get_expr_batch_size(),
            context->get_consistency_level(),
            context->get_read_snapshot().get());
    } else {
        ThrowInfo(UnexpectedError, "unsupport expr: {}", expr->ToString());
    }
    result->SetResultCacheAllowed(expr->IsResultCacheAllowed());
    result->SetLogicalExpression(expr);
    result->SetIndexHints(node_hints);
    // The plan node id travels with the logical expression; the explain records
    // it so the proxy can group decisions by leaf across segments.
    result->SetExprId(expr->expr_id());
    if (explain != nullptr) {
        bool is_internal_filter = false;
        if (expr->expr_id() == 0) {
            if (const auto* seg_expr =
                    dynamic_cast<const SegmentExpr*>(result.get());
                seg_expr != nullptr) {
                auto schema = context->get_read_schema();
                is_internal_filter =
                    schema != nullptr &&
                    schema->get_ttl_field_id().has_value() &&
                    *schema->get_ttl_field_id() == seg_expr->field_id();
            }
        }
        if (!is_internal_filter) {
            result->SetExplainRecorder(explain);
        }
    }
    if (plan_options.feature_recorder) {
        result->SetFeatureRecorder(plan_options.feature_recorder.get(),
                                   *context->get_read_schema());
    }
    return result;
}
bool
IsLikeExpr(std::shared_ptr<Expr> input) {
    if (input->name() == "PhyUnaryRangeFilterExpr") {
        auto optype = std::static_pointer_cast<PhyUnaryRangeFilterExpr>(input)
                          ->GetLogicalExpr()
                          ->op_type_;
        switch (optype) {
            case proto::plan::PrefixMatch:
            case proto::plan::PostfixMatch:
            case proto::plan::InnerMatch:
            case proto::plan::Match:
            case proto::plan::RegexMatch:
                return true;
            default:
                return false;
        }
    }
    // Also check NOT(like/regex) — e.g. !~ expands to NOT(RegexMatch)
    if (input->name() == "PhyUnaryExpr") {
        auto& children = input->GetInputsRef();
        if (!children.empty()) {
            return IsLikeExpr(children[0]);
        }
    }
    return false;
}

// Split same-column geometry predicates of an AND conjunction into a cheap
// Coarse(R-Tree) node (bucketed early, prunes others) and an expensive Refine
// node (bucketed last, consumes bitmap_input + fuses per-row construction).
// Gated by queryNode.segcore.enableGISSplitFusion. See
// docs/design-docs/design_docs/20260727-gis-filter-coarse-refine-split-fusion.md.
static void
SplitFuseGISConjunct(std::shared_ptr<milvus::exec::PhyConjunctFilterExpr>& expr,
                     ExecContext* context) {
    if (!milvus::segcore::SegcoreConfig::default_config()
             .get_enable_gis_split_fusion()) {
        return;
    }
    // Algebra requires an AND parent to hoist B_coarse / B_refine.
    if (!expr->IsAnd()) {
        return;
    }
    auto* qc = context->get_query_context();
    const auto snapshot = qc->get_read_snapshot();
    auto* segment = qc->get_segment();
    if (!segment) {
        return;
    }
    auto active = qc->get_active_count();
    auto bs = qc->query_config()->get_expr_batch_size();
    auto cl = qc->get_consistency_level();
    auto* op_ctx = qc->get_op_context();

    auto as_groupable_gis = [](const std::shared_ptr<Expr>& e)
        -> std::shared_ptr<PhyGISFunctionFilterExpr> {
        auto g = std::dynamic_pointer_cast<PhyGISFunctionFilterExpr>(e);
        if (!g) {
            return nullptr;
        }
        // Whitelist only the binary topological predicates the coarse/refine
        // split + fusion path actually supports: they carry a non-empty query
        // WKT and have a case in EvaluateGISPreparedOp. Everything else is left
        // on the baseline per-predicate path. In particular:
        //   - DWithin carries a distance (not handled by the prepared fusion);
        //   - STIsValid is a UNARY op with an EMPTY query WKT and is routed to
        //     RawData by DetermineExecPath -- grouping it would construct a
        //     Geometry from "" (GEOS returns null -> AssertInfo throws) and has
        //     no EvaluateGISPreparedOp case, crashing valid queries.
        switch (g->GetGISExpr()->op_) {
            case proto::plan::GISFunctionFilterExpr_GISOp_Equals:
            case proto::plan::GISFunctionFilterExpr_GISOp_Touches:
            case proto::plan::GISFunctionFilterExpr_GISOp_Overlaps:
            case proto::plan::GISFunctionFilterExpr_GISOp_Crosses:
            case proto::plan::GISFunctionFilterExpr_GISOp_Contains:
            case proto::plan::GISFunctionFilterExpr_GISOp_Intersects:
            case proto::plan::GISFunctionFilterExpr_GISOp_Within:
                return g;
            default:
                // DWithin, STIsValid, Invalid, and any future op: not grouped.
                return nullptr;
        }
    };

    auto emit_split_nodes =
        [&](int64_t field,
            bool is_and,
            const std::vector<std::shared_ptr<PhyGISFunctionFilterExpr>>&
                leaves,
            std::vector<std::shared_ptr<Expr>>& out) {
            auto state = std::make_shared<GISGroupState>();
            state->field_id = FieldId(field);
            state->is_and = is_and;
            // Denominator for the pruning ratios reported when the state dies;
            // set here so it is valid even if neither node ever executes.
            state->active_count = active;
            for (auto& g : leaves) {
                auto le = g->GetGISExpr();
                // Guard at the point of use, independent of the
                // as_groupable_gis whitelist above: the split path drops
                // DWithin's distance (Pred carries no distance,
                // EvalPrepared hardcodes 0.0) and RunRTreeQuery performs no
                // bbox expansion, so a grouped DWithin would silently
                // under-match. Fail loudly if a future whitelist edit ever
                // lets it through.
                AssertInfo(
                    le->op_ != proto::plan::GISFunctionFilterExpr_GISOp_DWithin,
                    "DWithin must not enter the GIS split/fusion group: the "
                    "grouped path drops its distance and skips the coarse "
                    "bbox expansion");
                GISGroupState::Pred p;
                p.op = le->op_;
                p.query_wkt = le->geometry_wkt_;
                p.has_index = (snapshot ? snapshot->HasIndex(FieldId(field))
                                        : segment->HasIndex(FieldId(field)));
                p.expr_id = g->expr_id();
                state->preds.push_back(std::move(p));
            }
            auto coarse = std::make_shared<PhyGISCoarseConjunctExpr>(
                state,
                "PhyGISCoarseConjunctExpr",
                op_ctx,
                segment,
                active,
                bs,
                cl,
                snapshot.get());
            coarse->SetIndexHints(leaves.front()->GetIndexHints());
            // The coarse pass is where the R-Tree serves the group. The refine
            // pass always re-checks its candidates on raw data by design, so
            // it records no exec path feature bits.
            if (qc->get_plan_options().feature_recorder) {
                coarse->SetFeatureRecorder(
                    qc->get_plan_options().feature_recorder.get(),
                    *qc->get_read_schema());
            }
            auto refine = std::make_shared<PhyGISRefineConjunctExpr>(
                state,
                "PhyGISRefineConjunctExpr",
                op_ctx,
                segment,
                active,
                bs,
                cl,
                snapshot.get());
            if (const auto& explain = context->get_explain();
                explain != nullptr) {
                coarse->SetExplainRecorder(explain.get());
                refine->SetExplainRecorder(explain.get());
            }
            out.push_back(std::move(coarse));
            out.push_back(std::move(refine));
        };

    const auto& inputs = expr->GetInputsRef();
    std::vector<std::shared_ptr<Expr>> kept;
    std::vector<std::shared_ptr<Expr>> new_nodes;
    std::map<int64_t, std::vector<std::shared_ptr<PhyGISFunctionFilterExpr>>>
        direct;
    bool changed = false;

    for (const auto& child : inputs) {
        if (auto g = as_groupable_gis(child)) {
            direct[g->GetGISExpr()->column_.field_id_.get()].push_back(g);
            changed = true;
            continue;
        }
        // Shape B: a child sub-conjunction made entirely of same-field GIS
        // predicates (e.g. the "ST OR ST OR ..." group after query rewrite).
        if (auto sub =
                std::dynamic_pointer_cast<PhyConjunctFilterExpr>(child)) {
            const auto& sc = sub->GetInputsRef();
            bool pure = !sc.empty();
            int64_t field = -1;
            std::vector<std::shared_ptr<PhyGISFunctionFilterExpr>> leaves;
            for (const auto& c2 : sc) {
                auto g = as_groupable_gis(c2);
                if (!g) {
                    pure = false;
                    break;
                }
                int64_t f = g->GetGISExpr()->column_.field_id_.get();
                if (field == -1) {
                    field = f;
                } else if (field != f) {
                    pure = false;
                    break;
                }
                leaves.push_back(g);
            }
            if (pure && field != -1) {
                emit_split_nodes(field, sub->IsAnd(), leaves, new_nodes);
                changed = true;
                continue;
            }
        }
        kept.push_back(child);
    }

    if (!changed) {
        return;
    }
    // Trivial case: a single same-field GIS predicate with no R-Tree index and
    // no other prunable sibling (no scalar leaf kept, no Shape-B group). The
    // split would add a Coarse node that allocates a full-set bitmap for zero
    // pruning benefit and gains nothing from fusion (only one predicate), so
    // leave the original leaf untouched.
    if (kept.empty() && new_nodes.empty() && direct.size() == 1) {
        auto it = direct.begin();
        if (it->second.size() == 1 &&
            !(snapshot ? snapshot->HasIndex(FieldId(it->first))
                       : segment->HasIndex(FieldId(it->first)))) {
            return;
        }
    }
    // NOTE: when a field appears BOTH as a direct AND-leaf here and inside a
    // Shape-B subgroup (e.g. `ST_A(geo) AND (ST_B(geo) OR ST_C(geo))`), this
    // emits two independent coarse/refine pairs for that field, so the row
    // geometry is constructed twice and the R-Tree runs twice — the result is
    // still correct but part of the K->1 fusion win is lost. Merging them would
    // require GISGroupState to carry a top-level-AND of {is_and, preds}
    // sub-blocks; tracked as a follow-up (kept out of this PR to stay focused).
    for (auto& kv : direct) {
        // Direct leaves are children of THIS AND conjunction -> combine = AND.
        emit_split_nodes(kv.first, /*is_and=*/true, kv.second, new_nodes);
    }

    std::vector<std::shared_ptr<Expr>> rebuilt;
    rebuilt.reserve(kept.size() + new_nodes.size());
    for (auto& e : kept) {
        rebuilt.push_back(e);
    }
    for (auto& e : new_nodes) {
        rebuilt.push_back(e);
    }
    expr->RebuildInputs(std::move(rebuilt));
}

static bool
CanPromoteToIndexedExpr(const segcore::SegmentInternalInterface* segment,
                        const segcore::SegmentReadSnapshot* snapshot,
                        const std::shared_ptr<Expr>& input) {
    const auto* seg_expr = dynamic_cast<const SegmentExpr*>(input.get());
    if (seg_expr == nullptr) {
        return false;
    }
    const auto req = seg_expr->GetIndexRequirement();
    if (!req.has_value()) {
        return false;
    }
    const auto peeked = snapshot
                            ? snapshot->PeekIndexCapabilities(req->field_id)
                            : segment->PeekIndexCapabilities(req->field_id);
    if (peeked.empty()) {
        return false;
    }

    std::vector<segcore::IndexCapabilityEntry> entries;
    entries.reserve(peeked.size());
    for (const auto& [reg, cap] : peeked) {
        if (reg.pk_index_type != segcore::PkIndexType::UNKNOWN) {
            continue;
        }
        if (cap.has_value()) {
            entries.push_back(segcore::IndexCapabilityEntry{
                .key = reg.key,
                .json_path = reg.json_path,
                .json_cast_type = reg.json_cast_type,
                .family = cap->family,
                .value_type = cap->value_type,
                .caps = cap->caps,
                .params = reg.params,
            });
            continue;
        }
        // Unresolved lazy entry without static capability (cold HYBRID, cold
        // JSON path projection, or cold nested StructArray index): build a
        // zero-I/O placeholder so first-query reordering matches warm state.
        if (reg.kind == segcore::IndexKind::Vector) {
            continue;
        }
        if (reg.kind == segcore::IndexKind::Ngram) {
            entries.push_back(segcore::IndexCapabilityEntry{
                .key = reg.key,
                .json_path = reg.json_path,
                .json_cast_type = reg.json_cast_type,
                .family = index::families::kNgram,
                .value_type = DataType::VARCHAR,
                .caps = {.ngram_candidates = true, .exact = false},
                .params = reg.params,
            });
            continue;
        }
        if (reg.kind == segcore::IndexKind::Scalar) {
            DataType placeholder_type = req->value_type;
            index::ReaderCaps placeholder_caps{
                .predicate = true,
                .pattern_match = IsStringDataType(req->value_type),
                .nested = req->require_nested,
                .exact = !req->require_nested,
            };
            if (reg.json_cast_type.data_type() !=
                JsonCastType::DataType::UNKNOWN) {
                const auto elem = reg.json_cast_type.element_type();
                placeholder_type = (elem == JsonCastType::DataType::BOOL ||
                                    elem == JsonCastType::DataType::DOUBLE ||
                                    elem == JsonCastType::DataType::VARCHAR)
                                       ? reg.json_cast_type.ToMilvusDataType()
                                       : DataType::NONE;
                placeholder_caps.pattern_match =
                    reg.json_cast_type.data_type() ==
                    JsonCastType::DataType::VARCHAR;
                placeholder_caps.nested = false;
                placeholder_caps.json_paths = true;
                placeholder_caps.exact = true;
            }
            // Cold scalar entry with unknown concrete family (e.g. cold HYBRID):
            // fall back to kBitmap as the conservative lower bound so pattern
            // promotion matches warm state.
            const std::string placeholder_family =
                (!reg.family.empty() && reg.family != index::families::kHybrid)
                    ? reg.family
                    : std::string(index::families::kBitmap);
            entries.push_back(segcore::IndexCapabilityEntry{
                .key = reg.key,
                .json_path = reg.json_path,
                .json_cast_type = reg.json_cast_type,
                .family = placeholder_family,
                .value_type = placeholder_type,
                .caps = placeholder_caps,
                .params = reg.params,
            });
        }
    }

    const segcore::FieldIndexCapability capabilities(req->field_id,
                                                     std::move(entries));
    const auto decision = exec::DetermineExecPath(*req, capabilities);
    if (decision.candidates.empty()) {
        return false;
    }
    if (req->reader == RequiredReader::PatternMatch) {
        if (!req->has_pattern) {
            return false;
        }
        const auto* top = capabilities.Find(decision.candidates.front());
        return top != nullptr &&
               index_path_detail::SupportsFastExactPatternLookup(
                   top->family, top->caps, req->pattern_op);
    }
    return true;
}

void
ReorderConjunctExpr(std::shared_ptr<milvus::exec::PhyConjunctFilterExpr>& expr,
                    ExecContext* context,
                    bool& has_heavy_operation) {
    const auto snapshot = context->get_query_context()->get_read_snapshot();
    auto* segment = context->get_query_context()->get_segment();
    if (!segment || !expr) {
        return;
    }
    // Rewrite same-column geometry predicates into Coarse + Refine nodes before
    // bucketing, so the buckets below schedule coarse early / refine last.
    SplitFuseGISConjunct(expr, context);
    std::vector<size_t> reorder;
    std::vector<size_t> numeric_expr;
    std::vector<size_t> indexed_expr;
    std::vector<size_t> string_expr;
    std::vector<size_t> str_like_expr;
    std::vector<size_t> json_expr;
    std::vector<size_t> json_like_expr;
    std::vector<size_t> array_expr;
    std::vector<size_t> array_like_expr;
    std::vector<size_t> compare_expr;
    std::vector<size_t> other_expr;
    // Membership probes (bloom_match, roaring_match, value sets).
    std::vector<size_t> membership_expr;
    std::vector<size_t> heavy_conjunct_expr;
    std::vector<size_t> light_conjunct_expr;
    // Record all LIKE expression indices for potential batch ngram optimization
    std::vector<size_t> like_indices;

    const auto& inputs = expr->GetInputsRef();
    bool and_conjunction = expr->IsAnd();
    for (int i = 0; i < inputs.size(); i++) {
        const auto& input = inputs[i];

        // GIS split-fusion nodes: coarse runs early (indexed bucket) so its
        // R-Tree bitmap prunes others; refine runs last (heavy bucket) so it
        // consumes the full bitmap_input and only refines surviving rows.
        if (input->name() == "PhyGISCoarseConjunctExpr") {
            indexed_expr.push_back(i);
            continue;
        }
        if (input->name() == "PhyGISRefineConjunctExpr") {
            heavy_conjunct_expr.push_back(i);
            has_heavy_operation = true;
            continue;
        }

        // bloom_match's per-row cost is ~one hash + one 256-bit block probe —
        // about a normal string compare, NOT a heavy LIKE/regex/JSON op. But it
        // never uses an index (the index-only fallback still reverse-looks-up per
        // row), so it must not be bucketed as a cheap numeric_expr (INT) or an
        // index-accelerated indexed_expr (indexed VARCHAR) and run FIRST. Place it
        // in the string-compare tier so it runs after numeric + indexed
        // predicates, whose result already prunes the rows it has to probe.
        //
        // roaring_match sits in the same tier for the same reasons: its per-row
        // cost is a binary search over the bitmap's containers rather than a
        // hash, but it is likewise index-less (its index-only fallback also
        // reverse-looks-up per row), so it must run after the numeric and
        // indexed predicates that can prune what it has to probe.
        //
        // A value set probes rows too unless it finds an index to look its
        // values up in. Which one it does is not known here: choosing the path
        // can open a cold index, and that belongs to prefetch.
        if (input->name() == "PhyBloomFilterExpr" ||
            input->name() == "PhyRoaringFilterExpr" ||
            input->name() == "PhyValueSetExpr") {
            // A JSON-path membership probe parses JSON and resolves a pointer
            // per evaluated row, which is a heavy operation; bucket it with
            // the other JSON predicates instead of the string-compare tier so
            // it runs after cheaper predicates that can prune its rows.
            if (input->IsSource() && input->GetColumnInfo().has_value() &&
                IsJsonDataType(input->GetColumnInfo()->data_type_)) {
                json_expr.push_back(i);
                has_heavy_operation = true;
            } else {
                membership_expr.push_back(i);
            }
            continue;
        }

        if (input->IsSource() && input->GetColumnInfo().has_value()) {
            auto column = input->GetColumnInfo().value();
            if (IsNumericDataType(column.data_type_)) {
                numeric_expr.push_back(i);
                continue;
            }
            if (CanPromoteToIndexedExpr(segment, snapshot.get(), input)) {
                indexed_expr.push_back(i);
                if (and_conjunction && IsLikeExpr(input)) {
                    like_indices.push_back(i);
                }
                continue;
            }

            if (IsStringDataType(column.data_type_)) {
                if (IsLikeExpr(input)) {
                    has_heavy_operation = true;
                    str_like_expr.push_back(i);
                    if (and_conjunction) {
                        like_indices.push_back(i);
                    }
                } else {
                    string_expr.push_back(i);
                }
                continue;
            }

            if (IsArrayDataType(column.data_type_)) {
                if (IsLikeExpr(input)) {
                    has_heavy_operation = true;
                    array_like_expr.push_back(i);
                    if (and_conjunction) {
                        like_indices.push_back(i);
                    }
                } else {
                    array_expr.push_back(i);
                }
                continue;
            }

            if (IsJsonDataType(column.data_type_)) {
                if (IsLikeExpr(input)) {
                    json_like_expr.push_back(i);
                    if (and_conjunction) {
                        like_indices.push_back(i);
                    }
                } else {
                    json_expr.push_back(i);
                }
                has_heavy_operation = true;
                continue;
            }
        }

        // NOTE: do NOT extend this recursion through PhyLogicalUnaryExpr (NOT).
        // The GIS split nodes' all-ones `valid` is only sound because a split
        // group can never sit under a negation -- see the PRECONDITION in
        // GISConjunctExpr.cpp. Reordering (and thus splitting) a conjunction
        // under a NOT would negate that all-ones `valid` into selecting
        // null-geometry rows.
        if (input->name() == "PhyConjunctFilterExpr") {
            bool sub_expr_heavy = false;
            auto sub_expr =
                std::static_pointer_cast<PhyConjunctFilterExpr>(input);
            ReorderConjunctExpr(sub_expr, context, sub_expr_heavy);
            has_heavy_operation |= sub_expr_heavy;
            if (sub_expr_heavy) {
                heavy_conjunct_expr.push_back(i);
            } else {
                light_conjunct_expr.push_back(i);
            }
            continue;
        }

        if (input->name() == "PhyCompareFilterExpr") {
            compare_expr.push_back(i);
            has_heavy_operation = true;
            continue;
        }

        other_expr.push_back(i);
    }

    reorder.reserve(inputs.size());
    // Final reorder sequence:
    // 1. Numeric column expressions (fastest to evaluate)
    // 2. Indexed column expressions (can use index for efficient filtering)
    // 3. String column expressions
    // 4. Membership probe expressions: bloom_match, roaring_match and value
    //    sets (~string-compare cost, run after numeric + indexed so their
    //    result already prunes the probe)
    // 5. Light conjunct expressions (conjunctions without heavy operations)
    // 6. Other expressions
    // 7. Array column expression
    // 8. String like expression
    // 9. Array like expression
    // 10. JSON column expressions (expensive to evaluate)
    // 11. JSON like expression (more expensive than common json compare)
    // 12. Heavy conjunct expressions (conjunctions with heavy operations)
    // 13. Compare filter expressions (most expensive, comparing two columns)
    reorder.insert(reorder.end(), numeric_expr.begin(), numeric_expr.end());
    reorder.insert(reorder.end(), indexed_expr.begin(), indexed_expr.end());
    reorder.insert(reorder.end(), string_expr.begin(), string_expr.end());
    reorder.insert(
        reorder.end(), membership_expr.begin(), membership_expr.end());
    reorder.insert(
        reorder.end(), light_conjunct_expr.begin(), light_conjunct_expr.end());
    reorder.insert(reorder.end(), other_expr.begin(), other_expr.end());
    reorder.insert(reorder.end(), array_expr.begin(), array_expr.end());
    reorder.insert(reorder.end(), str_like_expr.begin(), str_like_expr.end());
    reorder.insert(
        reorder.end(), array_like_expr.begin(), array_like_expr.end());
    reorder.insert(reorder.end(), json_expr.begin(), json_expr.end());
    reorder.insert(reorder.end(), json_like_expr.begin(), json_like_expr.end());

    // Reserve position for like_conjunct (will be added to inputs_ at runtime)
    bool has_batch_like = like_indices.size() > 1;
    if (has_batch_like) {
        reorder.push_back(
            inputs.size());  // inputs.size() will be like_conjunct's index
        expr->SetLikeIndices(std::move(like_indices));
    }
    reorder.insert(
        reorder.end(), heavy_conjunct_expr.begin(), heavy_conjunct_expr.end());
    reorder.insert(reorder.end(), compare_expr.begin(), compare_expr.end());

    size_t expected_size = inputs.size() + (has_batch_like ? 1 : 0);
    AssertInfo(reorder.size() == expected_size,
               "reorder size:{} but expected size:{}",
               reorder.size(),
               expected_size);

    expr->Reorder(reorder);
}

inline void
OptimizeCompiledExprs(ExecContext* context, const std::vector<ExprPtr>& exprs) {
    std::chrono::high_resolution_clock::time_point start =
        std::chrono::high_resolution_clock::now();
    for (const auto& expr : exprs) {
        if (expr->name() == "PhyConjunctFilterExpr") {
            LOG_DEBUG("before reoder filter expression: {}", expr->ToString());
            auto conjunct_expr =
                std::static_pointer_cast<PhyConjunctFilterExpr>(expr);
            bool has_heavy_operation = false;
            ReorderConjunctExpr(conjunct_expr, context, has_heavy_operation);
            LOG_DEBUG("after reorder filter expression: {}", expr->ToString());
        }
    }
    std::chrono::high_resolution_clock::time_point end =
        std::chrono::high_resolution_clock::now();
    double cost =
        std::chrono::duration<double, std::micro>(end - start).count();
    milvus::monitor::internal_core_optimize_expr_latency.Observe(cost / 1000);
}

namespace {

HintTarget
TargetFromColumnInfo(const milvus::expr::ColumnInfo& col) {
    const bool is_json = col.data_type_ == DataType::JSON;
    return HintTarget{
        .field_id = col.field_id_,
        .is_json = is_json,
        .json_path =
            is_json ? milvus::Json::pointer(col.nested_path_) : std::string{},
    };
}

void
AppendUniqueTarget(std::vector<HintTarget>& out, HintTarget target) {
    if (target.field_id.get() != 0 &&
        std::find(out.begin(), out.end(), target) == out.end()) {
        out.push_back(std::move(target));
    }
}

void
CollectSubtreeTargets(const ExprPtr& expr, std::vector<HintTarget>& out) {
    if (!expr) {
        return;
    }
    if (auto cached = std::dynamic_pointer_cast<RawExprCacheAdapter>(expr)) {
        CollectSubtreeTargets(cached->wrapped_expr(), out);
        return;
    }
    if (auto like_conjunct =
            std::dynamic_pointer_cast<PhyLikeConjunctExpr>(expr)) {
        for (const auto& leaf : like_conjunct->ngram_exprs()) {
            CollectSubtreeTargets(leaf, out);
        }
        return;
    }
    if (auto gis_coarse =
            std::dynamic_pointer_cast<PhyGISCoarseConjunctExpr>(expr)) {
        AppendUniqueTarget(
            out, HintTarget{.field_id = gis_coarse->group_state().field_id});
        return;
    }
    if (auto gis_refine =
            std::dynamic_pointer_cast<PhyGISRefineConjunctExpr>(expr)) {
        AppendUniqueTarget(
            out, HintTarget{.field_id = gis_refine->group_state().field_id});
        return;
    }
    if (auto cmp = std::dynamic_pointer_cast<PhyCompareFilterExpr>(expr)) {
        const auto& ce = cmp->compare_expr();
        AppendUniqueTarget(
            out,
            HintTarget{.field_id = ce->left_field_id_,
                       .is_json = ce->left_data_type_ == DataType::JSON});
        AppendUniqueTarget(
            out,
            HintTarget{.field_id = ce->right_field_id_,
                       .is_json = ce->right_data_type_ == DataType::JSON});
        return;
    }
    if (auto col = expr->GetColumnInfo(); col.has_value()) {
        AppendUniqueTarget(out, TargetFromColumnInfo(*col));
    }
    for (const auto& child : expr->GetInputsRef()) {
        CollectSubtreeTargets(child, out);
    }
}

template <typename Fn>
void
ForEachCompiledExplainLeaf(const ExprPtr& expr, Fn&& fn) {
    if (!expr) {
        return;
    }
    if (auto cached = std::dynamic_pointer_cast<RawExprCacheAdapter>(expr)) {
        ForEachCompiledExplainLeaf(cached->wrapped_expr(), fn);
        return;
    }
    if (auto like_conjunct =
            std::dynamic_pointer_cast<PhyLikeConjunctExpr>(expr)) {
        for (const auto& leaf : like_conjunct->ngram_exprs()) {
            if (leaf && leaf->expr_id() != 0) {
                FieldId fid(0);
                std::vector<HintTarget> targets;
                if (auto col = leaf->GetColumnInfo(); col.has_value()) {
                    fid = col->field_id_;
                    AppendUniqueTarget(targets, TargetFromColumnInfo(*col));
                }
                fn(leaf->expr_id(), fid, std::move(targets));
            }
        }
        return;
    }
    if (auto gis_coarse =
            std::dynamic_pointer_cast<PhyGISCoarseConjunctExpr>(expr)) {
        const auto& st = gis_coarse->group_state();
        for (const auto& p : st.preds) {
            if (p.expr_id != 0) {
                fn(p.expr_id,
                   st.field_id,
                   std::vector<HintTarget>{
                       HintTarget{.field_id = st.field_id}});
            }
        }
        return;
    }
    if (auto gis_refine =
            std::dynamic_pointer_cast<PhyGISRefineConjunctExpr>(expr)) {
        const auto& st = gis_refine->group_state();
        for (const auto& p : st.preds) {
            if (p.expr_id != 0) {
                fn(p.expr_id,
                   st.field_id,
                   std::vector<HintTarget>{
                       HintTarget{.field_id = st.field_id}});
            }
        }
        return;
    }
    for (const auto& child : expr->GetInputsRef()) {
        ForEachCompiledExplainLeaf(child, fn);
    }
    if (expr->expr_id() != 0) {
        FieldId fid(0);
        if (auto col = expr->GetColumnInfo(); col.has_value()) {
            fid = col->field_id_;
        }
        std::vector<HintTarget> targets;
        CollectSubtreeTargets(expr, targets);
        if (fid.get() == 0 && !targets.empty()) {
            fid = targets.front().field_id;
        }
        fn(expr->expr_id(), fid, std::move(targets));
    }
}

template <typename Fn>
void
ForEachCompiledExplainExprId(const ExprPtr& expr, Fn&& fn) {
    ForEachCompiledExplainLeaf(
        expr, [&](int64_t expr_id, FieldId, std::vector<HintTarget>) {
            fn(expr_id);
        });
}

}  // namespace

void
MarkExplainEvalEntered(const std::vector<ExprPtr>& exprs,
                       ExplainRecorder* explain) {
    if (explain == nullptr) {
        return;
    }
    for (const auto& expr : exprs) {
        ForEachCompiledExplainExprId(
            expr, [&](int64_t expr_id) { explain->MarkEvalEntered(expr_id); });
    }
}

void
RecordWholeFilterCacheHitExplain(const std::vector<ExprPtr>& exprs,
                                 ExplainRecorder* explain,
                                 int64_t rows_in,
                                 int64_t rows_out) {
    if (explain == nullptr) {
        return;
    }
    std::vector<HintTarget> filter_targets;
    for (const auto& expr : exprs) {
        CollectSubtreeTargets(expr, filter_targets);
    }
    for (const auto& target : filter_targets) {
        explain->RecordHintTargetDecline(target, DeclineReason::Cached);
    }
    const bool bare_single_leaf =
        exprs.size() == 1 && exprs[0] != nullptr && exprs[0]->expr_id() != 0;
    std::set<int64_t> seen;
    for (const auto& expr : exprs) {
        ForEachCompiledExplainLeaf(
            expr,
            [&](int64_t expr_id, FieldId field_id, std::vector<HintTarget>) {
                if (!seen.insert(expr_id).second) {
                    return;
                }
                explain->RecordDecision(field_id,
                                        expr_id,
                                        /*used_index=*/false,
                                        /*index_id=*/0,
                                        /*family=*/"",
                                        /*nested=*/false,
                                        /*path=*/"",
                                        DeclineReason::Cached);
                explain->MarkLeafWholeFilterCached(expr_id);
                if (bare_single_leaf) {
                    explain->AddRows(expr_id, rows_in, rows_out);
                }
            });
    }
}

void
MarkExplainDomainEmpty(const ExprPtr& expr, ExplainRecorder* explain) {
    if (explain == nullptr || !expr) {
        return;
    }
    ForEachCompiledExplainExprId(
        expr, [&](int64_t expr_id) { explain->MarkDomainEmpty(expr_id); });
}

void
MarkExplainDomainNonEmpty(const ExprPtr& expr, ExplainRecorder* explain) {
    if (explain == nullptr || !expr) {
        return;
    }
    ForEachCompiledExplainExprId(
        expr, [&](int64_t expr_id) { explain->MarkDomainNonEmpty(expr_id); });
}

void
RegisterCompiledExplainLeaves(const std::vector<ExprPtr>& exprs,
                              ExplainRecorder* explain,
                              int32_t op_step) {
    if (explain == nullptr) {
        return;
    }
    if (op_step >= 0) {
        explain->SetDefaultFilterStep(op_step);
    }
    for (const auto& expr : exprs) {
        ForEachCompiledExplainLeaf(
            expr,
            [&](int64_t expr_id,
                FieldId field_id,
                std::vector<HintTarget> targets) {
                explain->RegisterLeaf(
                    expr_id, field_id, op_step, std::move(targets));
            });
    }
}

TargetBitmap
EvalExprSetOverAllBatches(ExprSet& expr_set,
                          EvalCtx& eval_ctx,
                          int64_t total_rows,
                          const char* what) {
    std::vector<VectorPtr> results;
    TargetBitmap bitset;
    TargetBitmap valid_bitset;
    // Appending past capacity reallocates to the exact new size and copies
    // the whole prefix; both bitmaps end at total_rows bits.
    const auto final_rows =
        static_cast<size_t>(std::max<int64_t>(total_rows, 0));
    bitset.reserve(final_rows);
    valid_bitset.reserve(final_rows);
    while (static_cast<int64_t>(bitset.size()) < total_rows) {
        expr_set.Eval(0, 1, true, eval_ctx, results);

        AssertInfo(results.size() == 1 && results[0] != nullptr,
                   "{}: filter expr returned null result",
                   what);
        auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        if (col_vec == nullptr) {
            ThrowInfo(
                UnexpectedError, "{}: result should be ColumnVector", what);
        }
        if (!col_vec->IsBitmap()) {
            ThrowInfo(UnexpectedError, "{}: result should be bitmap", what);
        }
        auto col_vec_size = col_vec->size();
        AssertInfo(col_vec_size > 0,
                   "{}: filter expr returned empty batch after {} of {} rows",
                   what,
                   bitset.size(),
                   total_rows);
        TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
        bitset.append(view);
        TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec_size);
        valid_bitset.append(valid_view);
    }
    AssertInfo(static_cast<int64_t>(bitset.size()) == total_rows,
               "{}: filter bitset size {} must match total rows {}",
               what,
               bitset.size(),
               total_rows);
    // Fold UNKNOWN (NULL) into FALSE explicitly (data &= valid) instead of
    // relying on the convention that UNKNOWN rows carry data=0.
    bitset.inplace_and(valid_bitset, bitset.size());
    return bitset;
}

}  // namespace exec
}  // namespace milvus
