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

#include "FilterBitsNode.h"

#include <algorithm>
#include <chrono>
#include <ratio>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/AlwaysTrueExpr.h"
#include "exec/expression/CompareExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "exec/expression/Utils.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "index/ScalarIndex.h"
#include "monitor/Monitor.h"
#include "plan/PlanNode.h"
#include "prometheus/histogram.h"
#include "query/Utils.h"

namespace milvus {
namespace exec {

namespace {

ExprCacheSignature
BuildExprCacheKey(const plan::FilterBitsNode& filter,
                  QueryContext* query_context) {
    auto key = filter.filter()->CacheSignature().Derive(3);
    auto* segment =
        query_context != nullptr ? query_context->get_segment() : nullptr;
    if (segment != nullptr &&
        segment->get_schema_snapshot()->get_ttl_field_id().has_value()) {
        key = key.Derive(
                     segment->get_schema_snapshot()->get_ttl_field_id()->get())
                  .Derive(query_context->get_entity_ttl_physical_time_us());
    }
    return key;
}

Expr*
UnwrapSinglePredicateRoot(const ExprPtr& expr) {
    if (expr == nullptr) {
        return nullptr;
    }
    Expr* current = expr.get();
    if (auto* adapter = dynamic_cast<RawExprCacheAdapter*>(current)) {
        current = adapter->wrapped_expr().get();
        if (current == nullptr) {
            return nullptr;
        }
    }
    if (dynamic_cast<const PhyAlwaysTrueExpr*>(current) != nullptr) {
        return nullptr;
    }
    if (dynamic_cast<const SegmentExpr*>(current) != nullptr ||
        dynamic_cast<const PhyCompareFilterExpr*>(current) != nullptr) {
        return current;
    }
    return nullptr;
}

bool
AppendBatchValidIds(const uint64_t* data_words,
                    const uint64_t* valid_words,
                    size_t batch_size,
                    size_t row_base,
                    size_t cap,
                    std::vector<int32_t>& out) {
    const size_t full_words = batch_size / 64;
    const size_t tail_bits = batch_size % 64;
    for (size_t w = 0; w < full_words; ++w) {
        for (uint64_t word = data_words[w] & valid_words[w]; word != 0;
             word &= word - 1) {
            if (out.size() >= cap) {
                return false;
            }
            out.push_back(static_cast<int32_t>(row_base + w * 64 +
                                               __builtin_ctzll(word)));
        }
    }
    if (tail_bits > 0) {
        uint64_t word = (data_words[full_words] & valid_words[full_words]) &
                        ((uint64_t{1} << tail_bits) - 1);
        for (; word != 0; word &= word - 1) {
            if (out.size() >= cap) {
                return false;
            }
            out.push_back(static_cast<int32_t>(row_base + full_words * 64 +
                                               __builtin_ctzll(word)));
        }
    }
    return true;
}

template <typename Fn>
index::SparseQueryResult
DispatchScalarIndexSparse(DataType dt,
                          const index::IndexBase* raw_idx,
                          Fn&& fn) {
    auto run = [&]<typename T>() {
        auto* idx = const_cast<index::ScalarIndex<T>*>(
            dynamic_cast<const index::ScalarIndex<T>*>(raw_idx));
        return idx ? fn.template operator()<T>(idx)
                   : index::SparseQueryResult::Unsupported;
    };
    switch (dt) {
        case DataType::BOOL:
            return run.template operator()<bool>();
        case DataType::INT8:
            return run.template operator()<int8_t>();
        case DataType::INT16:
            return run.template operator()<int16_t>();
        case DataType::INT32:
            return run.template operator()<int32_t>();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return run.template operator()<int64_t>();
        case DataType::FLOAT:
            return run.template operator()<float>();
        case DataType::DOUBLE:
            return run.template operator()<double>();
        case DataType::VARCHAR:
        case DataType::STRING:
            return run.template operator()<std::string>();
        default:
            return index::SparseQueryResult::Unsupported;
    }
}

index::SparseQueryResult
TryEvalSinglePredIndexOrPkSparse(
    const expr::TypedExprPtr& expr,
    const segcore::SegmentInternalInterface* segment,
    milvus::OpContext* op_ctx,
    int64_t active_count,
    size_t cap,
    std::vector<int32_t>& out) {
    if (!expr || !segment || active_count <= 0) {
        return index::SparseQueryResult::Unsupported;
    }
    auto schema = segment->get_schema_snapshot();
    const auto pk_fid = schema->get_primary_field_id();
    const size_t lim = static_cast<size_t>(active_count);

    auto eval_col = [&](const expr::ColumnInfo& col,
                        auto&& pk_fn,
                        auto&& idx_fn) -> index::SparseQueryResult {
        if (col.element_level_ || !col.nested_path_.empty() ||
            !schema->has_field(col.field_id_)) {
            return index::SparseQueryResult::Unsupported;
        }
        const auto dt = (*schema)[col.field_id_].get_data_type();
        if (dt == DataType::JSON || dt == DataType::ARRAY) {
            return index::SparseQueryResult::Unsupported;
        }
        if (pk_fid.has_value() && *pk_fid == col.field_id_) {
            if (dt != DataType::INT64 && dt != DataType::VARCHAR) {
                return index::SparseQueryResult::Unsupported;
            }
            return pk_fn(dt);
        }
        auto pinned = segment->PinIndex(op_ctx, col.field_id_, false);
        if (pinned.size() != 1 || pinned[0].get() == nullptr) {
            return index::SparseQueryResult::Unsupported;
        }
        return DispatchScalarIndexSparse(dt, pinned[0].get(), idx_fn);
    };

    auto parse_pk = [](DataType dt, const proto::plan::GenericValue& v) {
        return dt == DataType::VARCHAR
                   ? PkType(GetValueFromProto<std::string>(v))
                   : PkType(GetValueFromProto<int64_t>(v));
    };

    auto run_pk_bounds =
        [&](const PkType* lo, bool lo_inc, const PkType* hi, bool hi_inc) {
            out.clear();
            if (!segment->TryPkBoundsSparse(
                    op_ctx, lo, lo_inc, hi, hi_inc, active_count, cap, out)) {
                out.clear();
                return index::SparseQueryResult::ExceededCap;
            }
            index::NormalizeSparseValidIds(out, lim, cap);
            return index::SparseQueryResult::Matched;
        };

    if (const auto* term =
            dynamic_cast<const expr::TermFilterExpr*>(expr.get())) {
        if (term->is_in_field_) {
            return index::SparseQueryResult::Unsupported;
        }
        return eval_col(
            term->column_,
            [&](DataType dt) {
                IdArray ids;
                for (const auto& v : term->vals_) {
                    if (dt == DataType::INT64) {
                        ids.mutable_int_id()->add_data(
                            GetValueFromProto<int64_t>(v));
                    } else {
                        ids.mutable_str_id()->add_data(
                            GetValueFromProto<std::string>(v));
                    }
                }
                return segment->TrySearchIdsSparse(
                           ids, active_count, cap, out, op_ctx)
                           ? index::SparseQueryResult::Matched
                           : index::SparseQueryResult::ExceededCap;
            },
            [&]<typename T>(index::ScalarIndex<T>* idx) {
                if constexpr (std::is_same_v<T, bool>) {
                    bool vals[2];
                    size_t n = 0;
                    bool seen[2] = {false, false};
                    for (const auto& v : term->vals_) {
                        const bool b = GetValueFromProto<bool>(v);
                        if (!seen[b]) {
                            vals[n++] = b;
                            seen[b] = true;
                        }
                    }
                    return idx->TryQuerySparse(
                        n, vals, nullptr, false, nullptr, false, lim, cap, out);
                } else {
                    std::vector<T> vals;
                    vals.reserve(term->vals_.size());
                    for (const auto& v : term->vals_) {
                        bool overflowed = false;
                        auto c =
                            GetValueFromProtoWithOverflow<T>(v, overflowed);
                        if (!overflowed) {
                            vals.push_back(std::move(c));
                        }
                    }
                    return idx->TryQuerySparse(vals.size(),
                                               vals.data(),
                                               nullptr,
                                               false,
                                               nullptr,
                                               false,
                                               lim,
                                               cap,
                                               out);
                }
            });
    }

    if (const auto* unary =
            dynamic_cast<const expr::UnaryRangeFilterExpr*>(expr.get())) {
        const auto op = unary->op_type_;
        if (op != proto::plan::OpType::Equal &&
            op != proto::plan::OpType::LessThan &&
            op != proto::plan::OpType::LessEqual &&
            op != proto::plan::OpType::GreaterThan &&
            op != proto::plan::OpType::GreaterEqual) {
            return index::SparseQueryResult::Unsupported;
        }
        const bool is_eq = (op == proto::plan::OpType::Equal);
        const bool is_upper = (op == proto::plan::OpType::LessThan ||
                               op == proto::plan::OpType::LessEqual);
        const bool inc = is_eq || (op == proto::plan::OpType::LessEqual ||
                                   op == proto::plan::OpType::GreaterEqual);
        return eval_col(
            unary->column_,
            [&](DataType dt) {
                PkType pk = parse_pk(dt, unary->val_);
                return run_pk_bounds((is_eq || !is_upper) ? &pk : nullptr,
                                     (is_eq || !is_upper) && inc,
                                     (is_eq || is_upper) ? &pk : nullptr,
                                     (is_eq || is_upper) && inc);
            },
            [&]<typename T>(index::ScalarIndex<T>* idx) {
                if constexpr (std::is_integral_v<T> &&
                              !std::is_same_v<T, bool>) {
                    const auto hp = GetValueFromProto<int64_t>(unary->val_);
                    if (milvus::query::gt_ub<T>(hp) ||
                        milvus::query::lt_lb<T>(hp)) {
                        return index::SparseQueryResult::Unsupported;
                    }
                }
                const T val = GetValueFromProto<T>(unary->val_);
                return is_eq ? idx->TryQuerySparse(1,
                                                   &val,
                                                   nullptr,
                                                   false,
                                                   nullptr,
                                                   false,
                                                   lim,
                                                   cap,
                                                   out)
                             : idx->TryQuerySparse(0,
                                                   nullptr,
                                                   is_upper ? nullptr : &val,
                                                   !is_upper && inc,
                                                   is_upper ? &val : nullptr,
                                                   is_upper && inc,
                                                   lim,
                                                   cap,
                                                   out);
            });
    }

    if (const auto* bin =
            dynamic_cast<const expr::BinaryRangeFilterExpr*>(expr.get())) {
        return eval_col(
            bin->column_,
            [&](DataType dt) {
                PkType lo = parse_pk(dt, bin->lower_val_);
                PkType hi = parse_pk(dt, bin->upper_val_);
                return run_pk_bounds(
                    &lo, bin->lower_inclusive_, &hi, bin->upper_inclusive_);
            },
            [&]<typename T>(index::ScalarIndex<T>* idx) {
                if constexpr (std::is_integral_v<T> &&
                              !std::is_same_v<T, bool>) {
                    const auto lhp =
                        GetValueFromProto<int64_t>(bin->lower_val_);
                    const auto hhp =
                        GetValueFromProto<int64_t>(bin->upper_val_);
                    if (milvus::query::gt_ub<T>(lhp) ||
                        milvus::query::lt_lb<T>(lhp) ||
                        milvus::query::gt_ub<T>(hhp) ||
                        milvus::query::lt_lb<T>(hhp)) {
                        return index::SparseQueryResult::Unsupported;
                    }
                }
                const T lo = GetValueFromProto<T>(bin->lower_val_);
                const T hi = GetValueFromProto<T>(bin->upper_val_);
                return idx->TryQuerySparse(0,
                                           nullptr,
                                           &lo,
                                           bin->lower_inclusive_,
                                           &hi,
                                           bin->upper_inclusive_,
                                           lim,
                                           cap,
                                           out);
            });
    }

    return index::SparseQueryResult::Unsupported;
}

}  // namespace

bool
ConvertPredicateToFilteredBitset(TargetBitmapView data,
                                 TargetBitmapView valid,
                                 const size_t size) {
    // FilterBitsNode outputs a filtered-row bitset: 1 means excluded. A SQL-style
    // predicate passes only when it is definitely TRUE, so UNKNOWN/NULL must be
    // excluded together with FALSE.
    if (valid.all()) {
        data.flip();
        return true;
    }

    data.inplace_and(valid, size);
    data.flip();
    valid.set();
    return false;
}

PhyFilterBitsNode::PhyFilterBitsNode(
    int32_t operator_id,
    DriverContext* driverctx,
    const std::shared_ptr<const plan::FilterBitsNode>& filter)
    : Operator(driverctx,
               filter->output_type(),
               operator_id,
               filter->id(),
               "PhyFilterBitsNode"),
      filter_expr_(filter->filter()) {
    ExecContext* exec_context = operator_context_->get_exec_context();
    query_context_ = exec_context->get_query_context();
    std::vector<expr::TypedExprPtr> filters;
    filters.emplace_back(filter->filter());
    // This operator folds UNKNOWN predicate rows into the excluded set
    // (ConvertPredicateToFilteredBitset), i.e. it is a null-rejecting
    // consumer: let conjunctions in the predicate tree drop UNKNOWN rows
    // from their active sets early.
    exprs_ = std::make_unique<ExprSet>(
        filters, exec_context, /*null_rejecting=*/true);
    need_process_rows_ = query_context_->get_active_count();
    num_processed_rows_ = 0;

    enable_expr_cache_ = query_context_->get_enable_expr_cache();
    const bool want_cache_key =
        enable_expr_cache_ ||
        query_context_->query_config()->filter_map_config().enabled;
    if (want_cache_key) {
        bool all_cacheable = true;
        const bool cache_setup_completed = RunExprCacheBestEffort([&]() {
            // Only cache the predicate result when EVERY expression in it is
            // cacheable. A bloom_match subtree is non-cacheable (its slim
            // ToString cache key cannot distinguish distinct filter blobs),
            // and that propagates up, so a predicate containing bloom_match is
            // never cached and can never reuse another query's bitmap.
            for (const auto& e : exprs_->exprs()) {
                if (e && !e->IsCacheable()) {
                    all_cacheable = false;
                    break;
                }
            }
            if (all_cacheable) {
                expr_cache_key_ = BuildExprCacheKey(*filter, query_context_);
            }
        });
        if (!cache_setup_completed || !all_cacheable) {
            enable_expr_cache_ = false;
            expr_cache_key_.reset();
        }
    }
}

void
PhyFilterBitsNode::AddInput(RowVectorPtr& input) {
    input_ = std::move(input);
}

bool
PhyFilterBitsNode::AllInputProcessed() {
    if (num_processed_rows_ == need_process_rows_) {
        input_ = nullptr;
        return true;
    }
    return false;
}

bool
PhyFilterBitsNode::IsFinished() {
    return AllInputProcessed();
}

RowVectorPtr
PhyFilterBitsNode::GetOutput() {
    milvus::exec::checkCancellation(query_context_);

    if (AllInputProcessed()) {
        return nullptr;
    }

    // Cache read: Stage 2 of two-stage search reuses the bitset cached by Stage 1.
    // Cache lives in the process-level ExprResCacheManager keyed by
    // (segment_id, snapshot generation, signature + dynamic filter context), so
    // cross-query reuse is automatic only when the effective predicate matches.
    auto* cache_segment = query_context_->get_segment();
    Expr* single_pred_leaf = exprs_->exprs().size() == 1
                                 ? UnwrapSinglePredicateRoot(exprs_->exprs()[0])
                                 : nullptr;
    const std::optional<size_t> sparse_cap =
        single_pred_leaf != nullptr
            ? query_context_->query_config()->filter_map_config().ExceptionCap(
                  need_process_rows_)
            : std::nullopt;
    const bool has_cache_identity =
        expr_cache_key_.has_value() &&
        ExprCacheHelper::HasCacheIdentity(
            cache_segment, query_context_->get_read_snapshot().get()) &&
        cache_segment->type() == SegmentType::Sealed &&
        ExprResCacheManager::IsEnabled();
    const bool can_use_cache = enable_expr_cache_ && has_cache_identity;
    const bool can_use_sparse_cache =
        sparse_cap.has_value() && has_cache_identity;

    if (can_use_cache || can_use_sparse_cache) {
        RowVectorPtr cached_output;
        RunExprCacheBestEffort([&]() {
            auto key = ExprCacheHelper::MakeKey(
                cache_segment,
                query_context_->get_read_snapshot().get(),
                *expr_cache_key_);
            ExprResCacheManager::Value cached;
            cached.active_count = need_process_rows_;
            if (!ExprResCacheManager::Instance().Get(key, cached)) {
                return;
            }
            if (cached.sparse_valid_ids != nullptr &&
                (!sparse_cap.has_value() ||
                 cached.sparse_valid_ids->size() <= *sparse_cap)) {
                std::vector<VectorPtr> col_res;
                col_res.push_back(ColumnVector::FromSortedValidIds(
                    need_process_rows_, cached.sparse_valid_ids));
                cached_output = std::make_shared<RowVector>(std::move(col_res));
                num_processed_rows_ = need_process_rows_;
                return;
            }
            if (!can_use_cache || cached.result == nullptr ||
                cached.valid_result == nullptr ||
                cached.result->size() != need_process_rows_) {
                return;
            }

            std::vector<VectorPtr> col_res;
            // Get returns a private pair. Keep its lease with the returned
            // column while moving the bitmaps instead of cloning them again.
            col_res.push_back(ExprCacheHelper::MoveToColumn(
                cached.result, cached.valid_result));
            cached_output = std::make_shared<RowVector>(std::move(col_res));
            num_processed_rows_ = need_process_rows_;
        });
        if (cached_output != nullptr) {
            return cached_output;
        }
    }

    tracer::AutoSpan span(
        "PhyFilterBitsNode::Execute", tracer::GetRootSpan(), true);
    tracer::AddEvent(fmt::format("input_rows: {}", need_process_rows_));

    exprs_->WaitPrefetch();

    std::chrono::high_resolution_clock::time_point scalar_start =
        std::chrono::high_resolution_clock::now();

    EvalCtx eval_ctx(operator_context_->get_exec_context());

    auto try_put_dense_cache = [&](TargetBitmapView res_view,
                                   TargetBitmapView valid_view) {
        if (!can_use_cache) {
            return;
        }
        RunExprCacheBestEffort([&]() {
            auto key = ExprCacheHelper::MakeKey(
                cache_segment,
                query_context_->get_read_snapshot().get(),
                *expr_cache_key_);
            auto& mgr = ExprResCacheManager::Instance();
            auto ticket =
                mgr.ObserveMiss(key, need_process_rows_, cache_segment->type());
            if (ticket.admitted) {
                ExprResCacheManager::Value v;
                v.result = std::make_shared<TargetBitmap>(res_view);
                v.valid_result = std::make_shared<TargetBitmap>(valid_view);
                v.active_count = need_process_rows_;
                mgr.PutAdmitted(key, v, ticket);
            }
        });
    };

    auto finish_sparse_output =
        [&](std::vector<int32_t>&& valid_ids) -> RowVectorPtr {
        auto shared_ids =
            std::make_shared<const std::vector<int32_t>>(std::move(valid_ids));
        num_processed_rows_ = need_process_rows_;
        if (can_use_sparse_cache) {
            RunExprCacheBestEffort([&]() {
                auto key = ExprCacheHelper::MakeKey(
                    cache_segment,
                    query_context_->get_read_snapshot().get(),
                    *expr_cache_key_);
                auto& mgr = ExprResCacheManager::Instance();
                auto ticket = mgr.ObserveMiss(
                    key, need_process_rows_, cache_segment->type());
                if (ticket.admitted) {
                    ExprResCacheManager::Value v;
                    v.sparse_valid_ids = shared_ids;
                    v.active_count = need_process_rows_;
                    mgr.PutAdmitted(key, v, ticket);
                }
            });
        }
        std::vector<VectorPtr> col_res;
        col_res.push_back(ColumnVector::FromSortedValidIds(
            need_process_rows_, std::move(shared_ids)));
        double scalar_cost =
            std::chrono::duration<double, std::micro>(
                std::chrono::high_resolution_clock::now() - scalar_start)
                .count();
        milvus::monitor::internal_core_search_latency_scalar.Observe(
            scalar_cost / 1000);
        return std::make_shared<RowVector>(std::move(col_res));
    };

    if (sparse_cap.has_value()) {
        std::vector<int32_t> sparse_ids;
        const auto status =
            TryEvalSinglePredIndexOrPkSparse(filter_expr_,
                                             cache_segment,
                                             query_context_->get_op_context(),
                                             need_process_rows_,
                                             *sparse_cap,
                                             sparse_ids);
        if (status == index::SparseQueryResult::Matched) {
            return finish_sparse_output(std::move(sparse_ids));
        }
        if (status == index::SparseQueryResult::Unsupported &&
            !single_pred_leaf->CanExecuteAllAtOnce()) {
            bool stayed_sparse = true;
            TargetBitmap dense_filtered;
            while (num_processed_rows_ < need_process_rows_) {
                VectorPtr batch_res;
                single_pred_leaf->Eval(eval_ctx, batch_res);
                auto col_vec =
                    std::dynamic_pointer_cast<ColumnVector>(batch_res);
                AssertInfo(col_vec && col_vec->IsBitmap(),
                           "PhyFilterBitsNode result should be bitmap "
                           "ColumnVector");
                const size_t bsize = col_vec->size();
                if (stayed_sparse) {
                    const auto* dwords = reinterpret_cast<const uint64_t*>(
                        col_vec->GetRawData());
                    const auto* vwords = reinterpret_cast<const uint64_t*>(
                        col_vec->GetValidRawData());
                    if (!AppendBatchValidIds(dwords,
                                             vwords,
                                             bsize,
                                             num_processed_rows_,
                                             *sparse_cap,
                                             sparse_ids)) {
                        stayed_sparse = false;
                        if (num_processed_rows_ > 0) {
                            dense_filtered.resize(num_processed_rows_, true);
                            for (int32_t id : sparse_ids) {
                                if (id >= 0 && id < num_processed_rows_) {
                                    dense_filtered.reset(
                                        static_cast<size_t>(id));
                                }
                            }
                        }
                        sparse_ids.clear();
                    }
                }
                if (!stayed_sparse) {
                    TargetBitmapView view(col_vec->GetRawData(), bsize);
                    TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                                bsize);
                    ConvertPredicateToFilteredBitset(view, valid_view, bsize);
                    dense_filtered.append(view);
                }
                num_processed_rows_ += bsize;
            }
            if (stayed_sparse) {
                return finish_sparse_output(std::move(sparse_ids));
            }
            TargetBitmap dense_valid(need_process_rows_, true);
            try_put_dense_cache(TargetBitmapView(dense_filtered),
                                TargetBitmapView(dense_valid));
            std::vector<VectorPtr> col_res;
            col_res.push_back(std::make_shared<ColumnVector>(
                std::move(dense_filtered), std::move(dense_valid)));
            double scalar_cost =
                std::chrono::duration<double, std::micro>(
                    std::chrono::high_resolution_clock::now() - scalar_start)
                    .count();
            milvus::monitor::internal_core_search_latency_scalar.Observe(
                scalar_cost / 1000);
            return std::make_shared<RowVector>(std::move(col_res));
        }
    }

    TargetBitmap bitset;
    TargetBitmap valid_bitset;

    // optimization: if all expressions can be executed at once,
    // execute in a single pass and flip in-place to avoid bitmap copies.
    if (exprs_->CanExecuteAllAtOnce()) {
        tracer::AddEvent("expr_execute_all_at_once");
        exprs_->SetExecuteAllAtOnce();

        exprs_->Eval(0, 1, true, eval_ctx, results_);
        AssertInfo(results_.size() == 1 && results_[0] != nullptr,
                   "PhyFilterBitsNode result size should be size one and not "
                   "be nullptr");
        auto col_vec = std::dynamic_pointer_cast<ColumnVector>(results_[0]);
        AssertInfo(col_vec && col_vec->IsBitmap(),
                   "PhyFilterBitsNode result should be bitmap ColumnVector");

        auto col_vec_size = col_vec->size();
        TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
        TargetBitmapView valid_view(col_vec->GetValidRawData(), col_vec_size);
        ConvertPredicateToFilteredBitset(view, valid_view, col_vec_size);
        num_processed_rows_ = col_vec_size;

        AssertInfo(col_vec_size == need_process_rows_,
                   "bitset size: {}, need_process_rows_: {}",
                   col_vec_size,
                   need_process_rows_);

        try_put_dense_cache(view, valid_view);

        std::vector<VectorPtr> col_res;
        col_res.push_back(std::move(results_[0]));

        std::chrono::high_resolution_clock::time_point scalar_end =
            std::chrono::high_resolution_clock::now();
        double scalar_cost =
            std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
                .count();
        milvus::monitor::internal_core_search_latency_scalar.Observe(
            scalar_cost / 1000);

        return std::make_shared<RowVector>(std::move(col_res));
    }

    while (num_processed_rows_ < need_process_rows_) {
        exprs_->Eval(0, 1, true, eval_ctx, results_);

        AssertInfo(results_.size() == 1 && results_[0] != nullptr,
                   "PhyFilterBitsNode result size should be size one and not "
                   "be nullptr");

        if (auto col_vec =
                std::dynamic_pointer_cast<ColumnVector>(results_[0])) {
            if (col_vec->IsBitmap()) {
                auto col_vec_size = col_vec->size();
                TargetBitmapView view(col_vec->GetRawData(), col_vec_size);
                bitset.append(view);
                TargetBitmapView valid_view(col_vec->GetValidRawData(),
                                            col_vec_size);
                valid_bitset.append(valid_view);
                num_processed_rows_ += col_vec_size;
            } else {
                ThrowInfo(UnexpectedError,
                          "PhyFilterBitsNode result should be bitmap");
            }
        } else {
            ThrowInfo(UnexpectedError,
                      "PhyFilterBitsNode result should be ColumnVector");
        }
    }
    TargetBitmapView bitset_view(bitset);
    TargetBitmapView valid_bitset_view(valid_bitset);
    ConvertPredicateToFilteredBitset(
        bitset_view, valid_bitset_view, bitset.size());

    AssertInfo(bitset.size() == need_process_rows_,
               "bitset size: {}, need_process_rows_: {}",
               bitset.size(),
               need_process_rows_);
    Assert(valid_bitset.size() == need_process_rows_);

    // Cache write: clone bitset into ExprResCacheManager — Stage 1 of two-stage
    // search. Must clone before move since Stage 1 still owns the bitset for
    // the ColumnVector return value below.
    try_put_dense_cache(bitset_view, valid_bitset_view);

    // num_processed_rows_ = need_process_rows_;
    std::vector<VectorPtr> col_res;
    col_res.push_back(std::make_shared<ColumnVector>(std::move(bitset),
                                                     std::move(valid_bitset)));
    std::chrono::high_resolution_clock::time_point scalar_end =
        std::chrono::high_resolution_clock::now();
    double scalar_cost =
        std::chrono::duration<double, std::micro>(scalar_end - scalar_start)
            .count();
    milvus::monitor::internal_core_search_latency_scalar.Observe(scalar_cost /
                                                                 1000);

    return std::make_shared<RowVector>(std::move(col_res));
}

}  // namespace exec
}  // namespace milvus
