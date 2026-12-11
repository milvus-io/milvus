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

#include "segcore/search_segment_iterator_c.h"

#include <folly/CancellationToken.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "bitset/bitset.h"
#include "common/BitsetView.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldDataInterface.h"
#include "common/OpContext.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/Utils.h"
#include "futures/Executor.h"
#include "futures/Future.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "knowhere/comp/index_param.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"

namespace milvus::segcore {
namespace {

struct CandidateHit {
    float score;
    int64_t offset;
    PkType pk;
    bool has_pk{false};
};

void
SetFieldDataElementTypeIfNeeded(milvus::proto::schema::FieldData* field_data,
                                const milvus::FieldMeta& field_meta) {
    if (field_meta.get_data_type() == milvus::DataType::ARRAY) {
        field_data->mutable_scalars()->mutable_array_data()->set_element_type(
            milvus::proto::schema::DataType(field_meta.get_element_type()));
    } else if (field_meta.get_data_type() == milvus::DataType::VECTOR_ARRAY) {
        field_data->mutable_vectors()->mutable_vector_array()->set_element_type(
            milvus::proto::schema::DataType(field_meta.get_element_type()));
    }
}

void
SerializeSearchResultData(milvus::proto::schema::SearchResultData& result_data,
                          CProto* out_proto) {
    for (auto& field_data : *result_data.mutable_fields_data()) {
        milvus::SyncFieldDataRowValidData(&field_data);
    }
    const auto size = result_data.ByteSizeLong();
    if (size == 0) {
        out_proto->proto_blob = nullptr;
        out_proto->proto_size = 0;
        return;
    }
    void* buf = std::malloc(size);
    AssertInfo(buf != nullptr,
               "failed to allocate {} bytes for segment iterator chunk",
               size);
    if (!result_data.SerializeToArray(buf, static_cast<int>(size))) {
        std::free(buf);
        ThrowInfo(ErrorCode::UnexpectedError,
                  "failed to serialize SearchResultData for segment iterator");
    }
    out_proto->proto_blob = buf;
    out_proto->proto_size = static_cast<int64_t>(size);
}

void
InitTypedEmptyIds(milvus::proto::schema::IDs* ids, DataType pk_type) {
    if (pk_type == DataType::INT64) {
        ids->mutable_int_id();
    } else if (IsStringDataType(pk_type)) {
        ids->mutable_str_id();
    }
}

void
AppendEmptyOutputFields(const query::Plan& output_plan,
                        milvus::proto::schema::SearchResultData* result_data) {
    const auto& schema = output_plan.schema_;
    for (auto field_id : output_plan.target_entries_) {
        const auto& field_meta = schema->operator[](field_id);
        auto field_data =
            field_meta.is_vector()
                ? CreateEmptyVectorDataArray(0, field_meta)
                : CreateEmptyScalarDataArray(0, field_meta);
        field_data->set_field_name(field_meta.get_name().get());
        SetFieldDataElementTypeIfNeeded(field_data.get(), field_meta);
        result_data->mutable_fields_data()->AddAllocated(field_data.release());
    }
}

bool
CompareCandidate(const CandidateHit& lhs, const CandidateHit& rhs) {
    if (lhs.score != rhs.score) {
        return lhs.score > rhs.score;
    }
    if (lhs.has_pk && rhs.has_pk) {
        return lhs.pk < rhs.pk;
    }
    return lhs.offset < rhs.offset;
}

class SearchSegmentIterator {
 public:
    static std::unique_ptr<SearchSegmentIterator>
    Open(const SegmentInterface* raw_segment,
         const query::Plan* plan,
         const query::PlaceholderGroup* phg,
         Timestamp timestamp,
         int32_t consistency_level,
         Timestamp collection_ttl,
         int64_t entity_ttl_physical_time_us,
         bool enable_expr_cache,
         int64_t full_topk,
         int64_t batch_size,
         double scale_factor,
         const folly::CancellationToken& cancel_token,
         tracer::SpanPtr span) {
        if (full_topk <= 0) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "segment iterator full_topk must be positive, got {}",
                      full_topk);
        }
        if (batch_size <= 0) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "segment iterator batch_size must be positive, got {}",
                      batch_size);
        }
        if (std::isnan(scale_factor)) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "segment iterator scale_factor must not be NaN");
        }
        if (raw_segment == nullptr ||
            raw_segment->type() != SegmentType::Sealed) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator supports sealed segments only");
        }
        auto* sealed =
            dynamic_cast<const ChunkedSegmentSealedImpl*>(raw_segment);
        if (sealed == nullptr) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment {} is not ChunkedSegmentSealedImpl",
                      raw_segment->get_segment_id());
        }
        if (plan == nullptr || plan->plan_node_ == nullptr ||
            plan->schema_ == nullptr || phg == nullptr || phg->size() != 1) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator requires a single placeholder group");
        }
        if (plan->schema_->is_external_collection()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator does not support external collections");
        }

        const auto& ph = phg->at(0);
        const auto& search_info = plan->plan_node_->search_info_;
        if (ph.num_of_queries_ <= 0 || ph.element_level_ ||
            !ph.offsets_.empty() || ph.blob_.empty()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator supports dense row-level ANN search "
                      "only");
        }
        const int64_t nq = ph.num_of_queries_;
        if (ph.blob_.size() % static_cast<size_t>(nq) != 0) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "segment iterator query blob size {} is not divisible by "
                      "nq {}",
                      ph.blob_.size(),
                      nq);
        }
        const size_t query_byte_stride =
            ph.blob_.size() / static_cast<size_t>(nq);
        if (search_info.has_group_by() ||
            search_info.iterative_filter_execution ||
            search_info.iterator_v2_info_.has_value() ||
            search_info.global_refine_enable_ ||
            search_info.search_topk_ratio_ != 0.0f ||
            search_info.refine_topk_ratio_ != 0.0f ||
            search_info.element_level() || search_info.topk_ <= 0) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator supports plain ANN search only");
        }
        if (index::GetValueFromConfig<float>(search_info.search_params_, RADIUS)
                .has_value() ||
            index::GetValueFromConfig<float>(search_info.search_params_,
                                             RANGE_FILTER)
                .has_value()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator does not support range search");
        }
        if (std::dynamic_pointer_cast<const plan::VectorSearchNode>(
                plan->plan_node_->plannodes_) == nullptr) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator requires VectorSearchNode as root");
        }

        const auto pk_field_id_opt = plan->schema_->get_primary_field_id();
        AssertInfo(pk_field_id_opt.has_value(),
                   "Cannot get primary key field from schema");
        const auto pk_field_id = pk_field_id_opt.value();
        const auto& pk_meta = plan->schema_->operator[](pk_field_id);
        AssertInfo(IsPrimaryKeyDataType(pk_meta.get_data_type()),
                   "Primary key field is not INT64 or VARCHAR type");

        const auto field_id = search_info.field_id_;
        const auto& vec_meta = plan->schema_->operator[](field_id);
        if (vec_meta.get_data_type() == DataType::VECTOR_SPARSE_U32_F32 ||
            vec_meta.get_data_type() == DataType::VECTOR_ARRAY) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator supports dense vector fields only");
        }

        auto iter = std::make_unique<SearchSegmentIterator>(
            sealed,
            pk_field_id,
            pk_meta,
            nq,
            query_byte_stride,
            full_topk,
            std::min(batch_size, full_topk),
            scale_factor,
            PositivelyRelated(search_info.metric_type_),
            timestamp,
            search_info);

        iter->output_plan_ = std::make_unique<query::Plan>(plan->schema_);
        iter->output_plan_->target_entries_ = plan->target_entries_;
        iter->output_plan_->target_dynamic_fields_ =
            plan->target_dynamic_fields_;
        iter->output_plan_->take_for_output_allowed_ =
            plan->take_for_output_allowed_;

        OpContext open_ctx(cancel_token);
        open_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        open_ctx.trace_span = std::move(span);

        // Validate schema and acquire a read lease strictly for Open().
        const_cast<ChunkedSegmentSealedImpl*>(sealed)->LazyCheckSchema(
            plan->schema_, &open_ctx);
        auto read_lease = sealed->AcquireReadLease(cancel_token);
        sealed->ValidateSchemaCompatibility(plan->schema_);
        sealed->ValidateLogicalFields(plan->access_entries_);

        if (!sealed->FieldAccessible(field_id)) {
            iter->MarkAllExhausted();
            iter->total_data_cnt_ = 0;
            iter->RecordOpenStorageCost(open_ctx);
            return iter;
        }

        const auto* internal_seg =
            static_cast<const SegmentInternalInterface*>(sealed);
        const auto active_count = internal_seg->get_active_count(timestamp);
        if (active_count == 0) {
            iter->MarkAllExhausted();
            iter->total_data_cnt_ = 0;
            iter->RecordOpenStorageCost(open_ctx);
            return iter;
        }

        sealed->check_search(plan);
        iter->read_snapshot_ = sealed->CaptureReadSnapshot();
        iter->total_data_cnt_ = active_count;

        const auto effective_ttl_physical_us =
            entity_ttl_physical_time_us > 0
                ? entity_ttl_physical_time_us
                : static_cast<int64_t>(TimestampToPhysicalMs(timestamp)) * 1000;
        auto prefilter_plan =
            query::ProtoParser::ExtractFilterOnlyPlan(plan->plan_node_->plannodes_);
        if (prefilter_plan != nullptr) {
            auto plan_fragment = plan::PlanFragment(prefilter_plan);
            auto query_context = std::make_shared<exec::QueryContext>(
                DEAFULT_QUERY_ID,
                sealed,
                active_count,
                timestamp,
                collection_ttl,
                consistency_level,
                plan->plan_node_->plan_options_,
                std::make_shared<exec::QueryConfig>(),
                nullptr,
                std::unordered_map<std::string,
                                   std::shared_ptr<exec::BaseConfig>>(),
                effective_ttl_physical_us);
            query_context->set_read_schema(plan->schema_);
            query_context->set_read_snapshot(iter->read_snapshot_);
            if (enable_expr_cache) {
                query_context->set_enable_expr_cache(true);
                query_context->set_enable_sub_expr_cache_write(false);
            }
            query_context->set_op_context(&open_ctx);

            auto row =
                query::ExecPlanNodeVisitor::ExecuteTask(plan_fragment,
                                                        query_context);
            if (query_context->bitset_is_element_level()) {
                ThrowInfo(ExprInvalid,
                          "element-level filter bitset cannot be used for "
                          "row-level vector search");
            }
            if (!query_context->get_all_rows_visible()) {
                if (row == nullptr) {
                    iter->MarkAllExhausted();
                    iter->total_data_cnt_ = 0;
                    iter->RecordOpenStorageCost(open_ctx);
                    return iter;
                }
                auto col_input = exec::GetColumnVector(row);
                AssertInfo(col_input != nullptr,
                           "segment iterator pre-filter output is null");
                TargetBitmapView view(col_input->GetRawData(),
                                      col_input->size());
                if (view.all()) {
                    iter->MarkAllExhausted();
                    iter->total_data_cnt_ = active_count;
                    iter->RecordOpenStorageCost(open_ctx);
                    return iter;
                }
                iter->filter_col_owner_ = std::move(col_input);
                iter->filter_bitset_ =
                    BitsetView(reinterpret_cast<const uint8_t*>(
                                   iter->filter_col_owner_->GetRawData()),
                               iter->filter_col_owner_->size());
                iter->total_data_cnt_ =
                    static_cast<int64_t>(iter->filter_bitset_.size());
            }
        }

        // Own a private copy of the query vectors so PlaceholderGroup can be
        // deleted as soon as Open() returns.
        iter->query_blob_ = ph.blob_;
        iter->RecordOpenStorageCost(open_ctx);
        return iter;
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    Next(const folly::CancellationToken& cancel_token,
         const tracer::TraceContext& trace_ctx,
         tracer::SpanPtr span,
         int64_t min_query_index) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));

        AdvancePastSkippedQueries(min_query_index);

        if (cur_q_ >= nq_) {
            chunk->used_interim_index = used_interim_index_;
            if (!emitted_any_chunk_) {
                FillEmptyMetadataChunk(chunk.get());
                emitted_any_chunk_ = true;
                return chunk;
            }
            chunk->eof = true;
            return chunk;
        }

        // Acquire SegmentReadLease strictly for this pull so long idle pauses
        // never block sealed segment publication.
        auto read_lease = segment_->AcquireReadLease(cancel_token);
        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        pull_ctx.trace_span = std::move(span);

        int64_t pulled_count = 0;

        // Batched Pull 1 across remaining queries preserves Knowhere/Cardinal
        // multi-query parallelism while reusing the single pre-filter bitset.
        if (!initial_batch_done_) {
            CheckCancellation(&pull_ctx,
                              segment_->get_segment_id(),
                              "SearchSegmentIteratorNext");
            const int64_t start_q = cur_q_;
            const int64_t batch_nq = nq_ - start_q;
            const int64_t init_k = std::min(batch_size_, full_topk_);
            SearchInfo step_info = BuildStepSearchInfo(init_k, trace_ctx);
            SearchResult sr;
            static_cast<const SegmentInternalInterface*>(segment_)
                ->vector_search(
                    step_info,
                    query_blob_.data() +
                        static_cast<size_t>(start_q) * query_byte_stride_,
                    nullptr,
                    batch_nq,
                    timestamp_,
                    filter_bitset_,
                    &pull_ctx,
                    sr);
            used_interim_index_ |= sr.used_interim_index_;
            initial_batch_done_ = true;

            const size_t total_res =
                std::min(sr.seg_offsets_.size(), sr.distances_.size());
            const size_t stride = static_cast<size_t>(init_k);
            for (int64_t local_q = 0; local_q < batch_nq; ++local_q) {
                auto& qs = queries_[static_cast<size_t>(start_q + local_q)];
                qs.cur_k = init_k;
                const size_t begin = static_cast<size_t>(local_q) * stride;
                const size_t end = std::min(begin + stride, total_res);
                int64_t valid_count = 0;
                std::unordered_set<int64_t> step_seen;
                step_seen.reserve(end > begin ? end - begin : 0);
                for (size_t i = begin; i < end; ++i) {
                    const int64_t offset = sr.seg_offsets_[i];
                    if (offset < 0 || offset == INVALID_SEG_OFFSET) {
                        continue;
                    }
                    ++valid_count;
                    if (!step_seen.insert(offset).second) {
                        continue;
                    }
                    const float score = positively_related_
                                            ? sr.distances_[i]
                                            : -sr.distances_[i];
                    qs.pending.push_back(
                        CandidateHit{score, offset, std::monostate{}, false});
                }
                pulled_count += valid_count;
                if (valid_count < init_k || init_k >= full_topk_) {
                    qs.exhausted = true;
                }
            }
        }

        while (cur_q_ < nq_) {
            auto& qs = queries_[static_cast<size_t>(cur_q_)];
            const int64_t remaining = full_topk_ - qs.emitted;
            if (remaining <= 0 ||
                (qs.exhausted && qs.pending_pos >= qs.pending.size())) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }

            while (qs.pending_pos >= qs.pending.size() && !qs.exhausted) {
                CheckCancellation(&pull_ctx,
                                  segment_->get_segment_id(),
                                  "SearchSegmentIteratorNext");
                int64_t next_k = 0;
                if (qs.cur_k >= full_topk_) {
                    qs.exhausted = true;
                    break;
                }
                if (scale_factor_ <= 1.0 || !std::isfinite(scale_factor_)) {
                    next_k = full_topk_;
                } else {
                    const double scaled =
                        std::ceil(static_cast<double>(qs.cur_k) * scale_factor_);
                    if (scaled >= static_cast<double>(full_topk_)) {
                        next_k = full_topk_;
                    } else {
                        next_k = std::max(qs.cur_k + 1,
                                          static_cast<int64_t>(scaled));
                    }
                }

                SearchInfo step_info = BuildStepSearchInfo(next_k, trace_ctx);
                SearchResult sr;
                static_cast<const SegmentInternalInterface*>(segment_)
                    ->vector_search(
                        step_info,
                        query_blob_.data() +
                            static_cast<size_t>(cur_q_) * query_byte_stride_,
                        nullptr,
                        1,
                        timestamp_,
                        filter_bitset_,
                        &pull_ctx,
                        sr);
                used_interim_index_ |= sr.used_interim_index_;
                qs.cur_k = next_k;

                const size_t n_res =
                    std::min(sr.seg_offsets_.size(), sr.distances_.size());
                int64_t valid_count = 0;
                qs.pending.clear();
                qs.pending_pos = 0;
                qs.pending_sorted = false;
                std::unordered_set<int64_t> step_seen;
                step_seen.reserve(n_res);
                for (size_t i = 0; i < n_res; ++i) {
                    const int64_t offset = sr.seg_offsets_[i];
                    if (offset < 0 || offset == INVALID_SEG_OFFSET) {
                        continue;
                    }
                    ++valid_count;
                    if (qs.emitted_offsets.count(offset) > 0 ||
                        !step_seen.insert(offset).second) {
                        continue;
                    }
                    const float score = positively_related_
                                            ? sr.distances_[i]
                                            : -sr.distances_[i];
                    qs.pending.push_back(
                        CandidateHit{score, offset, std::monostate{}, false});
                }
                pulled_count += valid_count;
                if (valid_count < next_k || next_k >= full_topk_) {
                    qs.exhausted = true;
                }
            }

            if (qs.pending_pos >= qs.pending.size()) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }
            if (!qs.pending_sorted) {
                ResolveMissingPks(qs.pending, &pull_ctx);
                std::sort(
                    qs.pending.begin(), qs.pending.end(), CompareCandidate);
                qs.pending_sorted = true;
            }
            break;
        }

        chunk->used_interim_index = used_interim_index_;
        chunk->pulled_count = pulled_count;

        if (cur_q_ >= nq_) {
            const auto remote_bytes =
                pull_ctx.storage_usage.scanned_cold_bytes.load();
            const auto total_bytes =
                pull_ctx.storage_usage.scanned_total_bytes.load();
            if (!emitted_any_chunk_) {
                FillEmptyMetadataChunk(chunk.get());
                chunk->scanned_remote_bytes += remote_bytes;
                chunk->scanned_total_bytes += total_bytes;
                emitted_any_chunk_ = true;
                return chunk;
            }
            chunk->scanned_remote_bytes = remote_bytes;
            chunk->scanned_total_bytes = total_bytes;
            chunk->eof = true;
            return chunk;
        }

        const int64_t emit_q = cur_q_;
        auto& qs = queries_[static_cast<size_t>(emit_q)];
        const int64_t remaining = full_topk_ - qs.emitted;
        const int64_t available =
            static_cast<int64_t>(qs.pending.size() - qs.pending_pos);
        // Emit all already-computed hits when no output fields need lazy
        // FillTargetEntry hydration, avoiding redundant CGO round-trips.
        const int64_t emit_cap =
            output_plan_->target_entries_.empty() ? available : batch_size_;
        const int64_t emit_n = std::min({emit_cap, remaining, available});

        milvus::proto::schema::SearchResultData result_data;
        result_data.set_num_queries(nq_);
        result_data.set_top_k(full_topk_);
        for (int64_t q = 0; q < nq_; ++q) {
            result_data.add_topks(q == emit_q ? emit_n : 0);
        }
        result_data.set_primary_field_name(pk_field_meta_.get_name().get());

        auto* ids = result_data.mutable_ids();
        const auto pk_type = pk_field_meta_.get_data_type();
        if (pk_type == DataType::INT64) {
            auto* int_ids = ids->mutable_int_id()->mutable_data();
            int_ids->Reserve(static_cast<int>(emit_n));
            for (int64_t i = 0; i < emit_n; ++i) {
                int_ids->Add(
                    std::get<int64_t>(qs.pending[qs.pending_pos + i].pk));
            }
        } else {
            auto* str_id = ids->mutable_str_id();
            str_id->mutable_data()->Reserve(static_cast<int>(emit_n));
            for (int64_t i = 0; i < emit_n; ++i) {
                str_id->add_data(
                    std::get<std::string>(qs.pending[qs.pending_pos + i].pk));
            }
        }

        auto* scores = result_data.mutable_scores();
        scores->Reserve(static_cast<int>(emit_n));
        for (int64_t i = 0; i < emit_n; ++i) {
            scores->Add(qs.pending[qs.pending_pos + i].score);
        }

        int64_t fill_remote_bytes = 0;
        int64_t fill_total_bytes = 0;
        if (!output_plan_->target_entries_.empty()) {
            SearchResult tmp_res;
            tmp_res.segment_ = const_cast<ChunkedSegmentSealedImpl*>(segment_);
            tmp_res.read_snapshot_ = read_snapshot_;
            tmp_res.seg_offsets_.resize(static_cast<size_t>(emit_n));
            tmp_res.distances_.resize(static_cast<size_t>(emit_n));
            for (int64_t i = 0; i < emit_n; ++i) {
                const auto& h = qs.pending[qs.pending_pos + i];
                tmp_res.seg_offsets_[i] = h.offset;
                tmp_res.distances_[i] = h.score;
            }
            static_cast<const SegmentInternalInterface*>(segment_)
                ->FillTargetEntry(output_plan_.get(), tmp_res, &pull_ctx);
            fill_remote_bytes =
                tmp_res.search_storage_cost_.scanned_remote_bytes;
            fill_total_bytes = tmp_res.search_storage_cost_.scanned_total_bytes;
            for (auto field_id : output_plan_->target_entries_) {
                const auto& field_meta =
                    output_plan_->schema_->operator[](field_id);
                auto field_data =
                    std::move(tmp_res.output_fields_data_[field_id]);
                AssertInfo(field_data != nullptr,
                           "missing output field {} in segment iterator chunk",
                           field_id.get());
                SetFieldDataElementTypeIfNeeded(field_data.get(), field_meta);
                result_data.mutable_fields_data()->AddAllocated(
                    field_data.release());
            }
        }

        if (!qs.exhausted) {
            qs.emitted_offsets.reserve(qs.emitted_offsets.size() +
                                       static_cast<size_t>(emit_n));
            for (int64_t i = 0; i < emit_n; ++i) {
                qs.emitted_offsets.insert(
                    qs.pending[qs.pending_pos + i].offset);
            }
        }
        qs.pending_pos += static_cast<size_t>(emit_n);
        qs.emitted += emit_n;
        if (qs.pending_pos >= qs.pending.size()) {
            qs.pending.clear();
            qs.pending_pos = 0;
            qs.pending_sorted = false;
        }
        if (qs.emitted >= full_topk_ || (qs.exhausted && qs.pending.empty())) {
            ReleaseQueryState(qs);
            ++cur_q_;
        }

        const bool is_first = !emitted_any_chunk_;
        emitted_any_chunk_ = true;
        chunk->is_first_chunk = is_first;
        chunk->total_data_cnt = is_first ? total_data_cnt_ : 0;
        if (is_first) {
            result_data.set_all_search_count(total_data_cnt_);
            chunk->scanned_remote_bytes = open_scanned_remote_bytes_;
            chunk->scanned_total_bytes = open_scanned_total_bytes_;
            open_scanned_remote_bytes_ = 0;
            open_scanned_total_bytes_ = 0;
        }
        chunk->scanned_remote_bytes +=
            pull_ctx.storage_usage.scanned_cold_bytes.load() +
            fill_remote_bytes;
        chunk->scanned_total_bytes +=
            pull_ctx.storage_usage.scanned_total_bytes.load() +
            fill_total_bytes;

        SerializeSearchResultData(result_data, &chunk->proto);
        return chunk;
    }

    SearchSegmentIterator(const ChunkedSegmentSealedImpl* segment,
                          FieldId pk_field_id,
                          const FieldMeta& pk_field_meta,
                          int64_t nq,
                          size_t query_byte_stride,
                          int64_t full_topk,
                          int64_t batch_size,
                          double scale_factor,
                          bool positively_related,
                          Timestamp timestamp,
                          SearchInfo search_info)
        : segment_(segment),
          pk_field_id_(pk_field_id),
          pk_field_meta_(pk_field_meta),
          nq_(nq),
          query_byte_stride_(query_byte_stride),
          full_topk_(full_topk),
          batch_size_(batch_size),
          scale_factor_(scale_factor),
          positively_related_(positively_related),
          timestamp_(timestamp),
          search_info_(std::move(search_info)),
          queries_(static_cast<size_t>(nq)) {
    }

 private:
    struct QueryState {
        int64_t cur_k{0};
        int64_t emitted{0};
        bool exhausted{false};
        bool pending_sorted{false};
        std::unordered_set<int64_t> emitted_offsets;
        std::vector<CandidateHit> pending;
        size_t pending_pos{0};
    };

    static void
    ReleaseQueryState(QueryState& qs) {
        std::vector<CandidateHit>().swap(qs.pending);
        std::unordered_set<int64_t>().swap(qs.emitted_offsets);
        qs.pending_pos = 0;
        qs.pending_sorted = false;
    }

    void
    MarkAllExhausted() {
        initial_batch_done_ = true;
        cur_q_ = nq_;
    }

    void
    AdvancePastSkippedQueries(int64_t min_query_index) {
        const int64_t target = std::clamp(min_query_index, int64_t{0}, nq_);
        while (cur_q_ < target) {
            ReleaseQueryState(queries_[static_cast<size_t>(cur_q_)]);
            ++cur_q_;
        }
    }

    SearchInfo
    BuildStepSearchInfo(int64_t step_k,
                        const tracer::TraceContext& trace_ctx) const {
        SearchInfo info = search_info_;
        info.topk_ = step_k;
        info.trace_ctx_ = trace_ctx;
        if (info.search_params_.is_object()) {
            info.search_params_[knowhere::meta::TOPK] = step_k;
            for (const char* key : {index::HNSW_QUERY_EF,
                                    index::DISK_ANN_QUERY_LIST,
                                    index::DISK_ANN_SEARCH_LIST_SIZE}) {
                auto val =
                    index::GetValueFromConfig<int64_t>(info.search_params_, key);
                if (val.has_value() && val.value() < step_k) {
                    info.search_params_[key] = step_k;
                }
            }
        }
        return info;
    }

    void
    RecordOpenStorageCost(const OpContext& open_ctx) {
        open_scanned_remote_bytes_ =
            open_ctx.storage_usage.scanned_cold_bytes.load();
        open_scanned_total_bytes_ =
            open_ctx.storage_usage.scanned_total_bytes.load();
    }

    void
    ResolveMissingPks(std::vector<CandidateHit>& hits, OpContext* pull_ctx) {
        std::vector<size_t> missing_idx;
        std::vector<int64_t> offsets;
        for (size_t i = 0; i < hits.size(); ++i) {
            if (!hits[i].has_pk) {
                missing_idx.push_back(i);
                offsets.push_back(hits[i].offset);
            }
        }
        if (offsets.empty()) {
            return;
        }
        auto pk_data = BulkSubscriptWithSnapshot(
            segment_,
            read_snapshot_,
            pull_ctx,
            pk_field_id_,
            pk_field_meta_,
            offsets.data(),
            static_cast<int64_t>(offsets.size()));
        AssertInfo(pk_data != nullptr,
                   "failed to resolve PKs for segment iterator");
        std::vector<PkType> pks(offsets.size());
        ParsePksFromFieldData(pks, *pk_data);
        for (size_t i = 0; i < missing_idx.size(); ++i) {
            hits[missing_idx[i]].pk = std::move(pks[i]);
            hits[missing_idx[i]].has_pk = true;
        }
    }

    void
    FillEmptyMetadataChunk(CSearchSegmentIteratorChunk* chunk) {
        milvus::proto::schema::SearchResultData result_data;
        result_data.set_num_queries(nq_);
        result_data.set_top_k(full_topk_);
        for (int64_t q = 0; q < nq_; ++q) {
            result_data.add_topks(0);
        }
        result_data.set_primary_field_name(pk_field_meta_.get_name().get());
        result_data.set_all_search_count(total_data_cnt_);
        InitTypedEmptyIds(result_data.mutable_ids(),
                          pk_field_meta_.get_data_type());
        AppendEmptyOutputFields(*output_plan_, &result_data);
        SerializeSearchResultData(result_data, &chunk->proto);
        chunk->is_first_chunk = true;
        chunk->total_data_cnt = total_data_cnt_;
        chunk->scanned_remote_bytes = open_scanned_remote_bytes_;
        chunk->scanned_total_bytes = open_scanned_total_bytes_;
        open_scanned_remote_bytes_ = 0;
        open_scanned_total_bytes_ = 0;
        chunk->eof = false;
    }

    const ChunkedSegmentSealedImpl* segment_;
    FieldId pk_field_id_;
    FieldMeta pk_field_meta_;
    int64_t nq_;
    size_t query_byte_stride_;
    int64_t full_topk_;
    int64_t batch_size_;
    double scale_factor_;
    bool positively_related_;
    Timestamp timestamp_;
    SearchInfo search_info_;

    std::shared_ptr<const SegmentReadSnapshot> read_snapshot_;
    aligned_vector<char> query_blob_;
    ColumnVectorPtr filter_col_owner_;
    BitsetView filter_bitset_;
    std::unique_ptr<query::Plan> output_plan_;

    int64_t total_data_cnt_{0};
    int64_t open_scanned_remote_bytes_{0};
    int64_t open_scanned_total_bytes_{0};
    bool used_interim_index_{false};
    bool emitted_any_chunk_{false};
    bool initial_batch_done_{false};
    int64_t cur_q_{0};
    std::vector<QueryState> queries_;
};

}  // namespace
}  // namespace milvus::segcore

extern "C" {

CFuture*
AsyncOpenSearchSegmentIterator(CTraceContext c_trace,
                               CSegmentInterface c_segment,
                               CSearchPlan c_plan,
                               CPlaceholderGroup c_placeholder_group,
                               uint64_t timestamp,
                               int32_t consistency_level,
                               uint64_t collection_ttl,
                               uint64_t entity_ttl_physical_time_us,
                               bool enable_expr_cache,
                               int64_t full_topk,
                               int64_t batch_size,
                               double scale_factor) {
    auto* segment =
        static_cast<const milvus::segcore::SegmentInterface*>(c_segment);
    auto* plan = static_cast<const milvus::query::Plan*>(c_plan);
    auto* phg =
        reinterpret_cast<const milvus::query::PlaceholderGroup*>(
            c_placeholder_group);
    auto future =
        milvus::futures::Future<milvus::segcore::SearchSegmentIterator>::async(
            milvus::futures::getSearchCPUExecutor(),
            milvus::futures::ExecutePriority::HIGH,
            [c_trace,
             segment,
             plan,
             phg,
             timestamp,
             consistency_level,
             collection_ttl,
             entity_ttl_physical_time_us,
             enable_expr_cache,
             full_topk,
             batch_size,
             scale_factor](folly::CancellationToken cancel_token) {
                milvus::tracer::TraceContext trace_ctx{
                    c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
                auto span = milvus::tracer::StartSpan(
                    "SegCoreOpenSearchSegmentIterator", &trace_ctx);
                milvus::tracer::SetRootSpan(span);
                auto iter = milvus::segcore::SearchSegmentIterator::Open(
                    segment,
                    plan,
                    phg,
                    timestamp,
                    consistency_level,
                    collection_ttl,
                    entity_ttl_physical_time_us,
                    enable_expr_cache,
                    full_topk,
                    batch_size,
                    scale_factor,
                    cancel_token,
                    span);
                span->End();
                milvus::tracer::CloseRootSpan();
                return iter.release();
            });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

CFuture*
AsyncNextSearchSegmentIterator(CTraceContext c_trace,
                               CSearchSegmentIterator c_iter,
                               int64_t min_query_index) {
    auto* iter =
        static_cast<milvus::segcore::SearchSegmentIterator*>(c_iter);
    auto future =
        milvus::futures::Future<CSearchSegmentIteratorChunk>::async(
            milvus::futures::getSearchCPUExecutor(),
            milvus::futures::ExecutePriority::HIGH,
            [c_trace, iter, min_query_index](
                folly::CancellationToken cancel_token) {
                AssertInfo(iter != nullptr, "null search segment iterator");
                milvus::tracer::TraceContext trace_ctx{
                    c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
                auto span = milvus::tracer::StartSpan(
                    "SegCoreNextSearchSegmentIterator", &trace_ctx);
                milvus::tracer::SetRootSpan(span);
                auto chunk = iter->Next(
                    cancel_token, trace_ctx, span, min_query_index);
                span->End();
                milvus::tracer::CloseRootSpan();
                return chunk.release();
            });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

void
DeleteSearchSegmentIteratorChunk(CSearchSegmentIteratorChunk* chunk) {
    if (chunk == nullptr) {
        return;
    }
    if (chunk->proto.proto_blob != nullptr) {
        std::free(const_cast<void*>(chunk->proto.proto_blob));
        chunk->proto.proto_blob = nullptr;
        chunk->proto.proto_size = 0;
    }
    delete chunk;
}

void
DeleteSearchSegmentIterator(CSearchSegmentIterator c_iter) {
    delete static_cast<milvus::segcore::SearchSegmentIterator*>(c_iter);
}

}  // extern "C"
