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
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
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
#include "index/contracts/IIndex.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_node.h"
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
         int64_t batch_size,
         const folly::CancellationToken& cancel_token,
         const tracer::TraceContext& trace_ctx,
         tracer::SpanPtr span) {
        if (batch_size <= 0) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "segment iterator batch_size must be positive, got {}",
                      batch_size);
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
        if (ph.num_of_queries_ != 1 || ph.element_level_ ||
            !ph.offsets_.empty() || ph.blob_.empty()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator supports single-query dense row-level "
                      "ANN search only");
        }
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
            search_info.topk_,
            batch_size,
            PositivelyRelated(search_info.metric_type_));

        iter->output_plan_ = std::make_unique<query::Plan>(plan->schema_);
        iter->output_plan_->target_entries_ = plan->target_entries_;
        iter->output_plan_->target_dynamic_fields_ =
            plan->target_dynamic_fields_;
        iter->output_plan_->take_for_output_allowed_ =
            plan->take_for_output_allowed_;

        iter->op_ctx_ = std::make_unique<OpContext>(cancel_token);
        iter->op_ctx_->runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        iter->op_ctx_->trace_span = span;

        // Validate schema and acquire a read lease strictly for Open().
        const_cast<ChunkedSegmentSealedImpl*>(sealed)->LazyCheckSchema(
            plan->schema_, iter->op_ctx_.get());
        auto read_lease = sealed->AcquireReadLease(cancel_token);
        sealed->ValidateSchemaCompatibility(plan->schema_);
        sealed->ValidateLogicalFields(plan->access_entries_);

        if (!sealed->FieldAccessible(field_id)) {
            iter->exhausted_ = true;
            iter->total_data_cnt_ = 0;
            iter->open_scanned_remote_bytes_ =
                iter->op_ctx_->storage_usage.scanned_cold_bytes.load();
            iter->open_scanned_total_bytes_ =
                iter->op_ctx_->storage_usage.scanned_total_bytes.load();
            return iter;
        }

        const auto* internal_seg =
            static_cast<const SegmentInternalInterface*>(sealed);
        const auto active_count = internal_seg->get_active_count(timestamp);
        if (active_count == 0) {
            iter->exhausted_ = true;
            iter->total_data_cnt_ = 0;
            iter->open_scanned_remote_bytes_ =
                iter->op_ctx_->storage_usage.scanned_cold_bytes.load();
            iter->open_scanned_total_bytes_ =
                iter->op_ctx_->storage_usage.scanned_total_bytes.load();
            return iter;
        }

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
            query_context->set_op_context(iter->op_ctx_.get());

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
                    iter->exhausted_ = true;
                    iter->total_data_cnt_ = 0;
                    iter->RecordOpenStorageCost();
                    return iter;
                }
                auto col_input = exec::GetColumnVector(row);
                AssertInfo(col_input != nullptr,
                           "segment iterator pre-filter output is null");
                TargetBitmapView view(col_input->GetRawData(),
                                      col_input->size());
                if (view.all()) {
                    iter->exhausted_ = true;
                    iter->total_data_cnt_ = active_count;
                    iter->RecordOpenStorageCost();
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

        // Own a private copy of the single query vector so PlaceholderGroup can
        // be deleted as soon as Open() returns.
        iter->query_blob_ = ph.blob_;
        iter->query_dataset_ =
            knowhere::GenDataSet(1, vec_meta.get_dim(), iter->query_blob_.data());
        iter->query_dataset_->SetIsSparse(false);

        SearchInfo open_search_info = search_info;
        open_search_info.trace_ctx_ = trace_ctx;
        auto opened = sealed->OpenIndexedVectorIterator(
            plan,
            iter->read_snapshot_,
            open_search_info,
            iter->query_dataset_,
            iter->filter_bitset_,
            iter->op_ctx_.get());
        iter->index_reader_pin_ = std::move(opened.index_reader);
        iter->used_interim_index_ = opened.used_interim_index;
        iter->iterator_ = std::move(opened.iterator);
        if (iter->iterator_ == nullptr) {
            iter->exhausted_ = true;
        }
        iter->RecordOpenStorageCost();
        iter->op_ctx_->trace_span.reset();
        return iter;
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    Next(const folly::CancellationToken& cancel_token, tracer::SpanPtr span) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));
        chunk->used_interim_index = used_interim_index_;

        const int64_t remaining = topk_ - emitted_;
        if (remaining <= 0 || (exhausted_ && pending_.empty())) {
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
        op_ctx_->cancellation_token = cancel_token;
        op_ctx_->trace_span = std::move(span);

        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;

        const int64_t want = std::min(batch_size_, remaining);
        std::vector<CandidateHit> collected;
        collected.reserve(static_cast<size_t>(want) + 8);
        int64_t pulled_count = 0;

        if (!pending_.empty()) {
            collected.insert(collected.end(),
                             std::make_move_iterator(pending_.begin()),
                             std::make_move_iterator(pending_.end()));
            pending_.clear();
        }

        while (true) {
            const bool tie_group_complete =
                static_cast<int64_t>(collected.size()) >= want &&
                collected.back().score < collected[want - 1].score;
            if (!tie_group_complete && !exhausted_) {
                std::optional<float> cut_score;
                if (static_cast<int64_t>(collected.size()) >= want) {
                    std::sort(collected.begin(),
                              collected.end(),
                              CompareCandidate);
                    cut_score = collected[want - 1].score;
                }
                while (true) {
                    CheckCancellation(&pull_ctx,
                                      segment_->get_segment_id(),
                                      "SearchSegmentIteratorNext");
                    auto has_next = iterator_->HasNext();
                    if (!has_next.has_value()) {
                        ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                                  "knowhere iterator HasNext failed: {}",
                                  has_next.what());
                    }
                    if (!has_next.value()) {
                        exhausted_ = true;
                        break;
                    }
                    auto next = iterator_->Next();
                    if (!next.has_value()) {
                        ThrowInfo(KnowhereStatusToErrorCode(next.error()),
                                  "knowhere iterator Next failed: {}",
                                  next.what());
                    }
                    ++pulled_count;

                    const int64_t offset = next.value().first;
                    const float score = positively_related_
                                            ? next.value().second
                                            : -next.value().second;
                    if (offset < 0) {
                        continue;
                    }
                    if (cut_score.has_value() && score < *cut_score) {
                        pending_.push_back(
                            CandidateHit{score, offset, std::monostate{}, false});
                        break;
                    }
                    if (has_last_emitted_ && score > last_emitted_score_) {
                        continue;
                    }
                    collected.push_back(
                        CandidateHit{score, offset, std::monostate{}, false});
                    if (!cut_score.has_value() &&
                        static_cast<int64_t>(collected.size()) >= want) {
                        std::sort(collected.begin(),
                                  collected.end(),
                                  CompareCandidate);
                        cut_score = collected[want - 1].score;
                    }
                }
            }

            ResolveMissingPks(collected, &pull_ctx);
            if (has_last_emitted_) {
                collected.erase(
                    std::remove_if(
                        collected.begin(),
                        collected.end(),
                        [this](const CandidateHit& h) {
                            if (h.score > last_emitted_score_) {
                                return true;
                            }
                            return h.score == last_emitted_score_ &&
                                   h.pk <= last_emitted_pk_;
                        }),
                    collected.end());
            }

            if (exhausted_) {
                break;
            }
            if (static_cast<int64_t>(collected.size()) >= want) {
                std::sort(collected.begin(), collected.end(), CompareCandidate);
                if (!pending_.empty() ||
                    collected.back().score < collected[want - 1].score) {
                    break;
                }
            }
            if (!pending_.empty()) {
                collected.insert(collected.end(),
                                 std::make_move_iterator(pending_.begin()),
                                 std::make_move_iterator(pending_.end()));
                pending_.clear();
            }
        }

        chunk->pulled_count = pulled_count;

        if (collected.empty()) {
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

        std::sort(collected.begin(), collected.end(), CompareCandidate);

        const int64_t emit_n =
            std::min(want, static_cast<int64_t>(collected.size()));
        if (static_cast<int64_t>(collected.size()) > emit_n) {
            pending_.insert(
                pending_.begin(),
                std::make_move_iterator(collected.begin() + emit_n),
                std::make_move_iterator(collected.end()));
            collected.resize(static_cast<size_t>(emit_n));
        }

        last_emitted_score_ = collected.back().score;
        last_emitted_pk_ = collected.back().pk;
        has_last_emitted_ = true;
        emitted_ += emit_n;

        milvus::proto::schema::SearchResultData result_data;
        result_data.set_num_queries(1);
        result_data.set_top_k(topk_);
        result_data.add_topks(emit_n);
        result_data.set_primary_field_name(pk_field_meta_.get_name().get());

        auto* ids = result_data.mutable_ids();
        const auto pk_type = pk_field_meta_.get_data_type();
        if (pk_type == DataType::INT64) {
            auto* int_ids = ids->mutable_int_id()->mutable_data();
            int_ids->Reserve(static_cast<int>(emit_n));
            for (const auto& h : collected) {
                int_ids->Add(std::get<int64_t>(h.pk));
            }
        } else {
            auto* str_id = ids->mutable_str_id();
            str_id->mutable_data()->Reserve(static_cast<int>(emit_n));
            for (const auto& h : collected) {
                str_id->add_data(std::get<std::string>(h.pk));
            }
        }

        auto* scores = result_data.mutable_scores();
        scores->Reserve(static_cast<int>(emit_n));
        for (const auto& h : collected) {
            scores->Add(h.score);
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
                tmp_res.seg_offsets_[i] = collected[i].offset;
                tmp_res.distances_[i] = collected[i].score;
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

        op_ctx_->trace_span.reset();
        SerializeSearchResultData(result_data, &chunk->proto);
        return chunk;
    }

    SearchSegmentIterator(const ChunkedSegmentSealedImpl* segment,
                          FieldId pk_field_id,
                          const FieldMeta& pk_field_meta,
                          int64_t topk,
                          int64_t batch_size,
                          bool positively_related)
        : segment_(segment),
          pk_field_id_(pk_field_id),
          pk_field_meta_(pk_field_meta),
          topk_(topk),
          batch_size_(batch_size),
          positively_related_(positively_related) {
    }

 private:
    void
    RecordOpenStorageCost() {
        open_scanned_remote_bytes_ =
            op_ctx_->storage_usage.scanned_cold_bytes.load();
        open_scanned_total_bytes_ =
            op_ctx_->storage_usage.scanned_total_bytes.load();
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
        result_data.set_num_queries(1);
        result_data.set_top_k(topk_);
        result_data.add_topks(0);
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

    // Lifetime anchors are declared BEFORE iterator_ so C++ destroys iterator_
    // first (reverse-order destruction) before any borrowed snapshot, reader,
    // OpContext, query vector buffer, or filter bitmap is freed.
    const ChunkedSegmentSealedImpl* segment_;
    FieldId pk_field_id_;
    FieldMeta pk_field_meta_;
    int64_t topk_;
    int64_t batch_size_;
    bool positively_related_;

    std::shared_ptr<const SegmentReadSnapshot> read_snapshot_;
    index::IIndexReaderBasePtr index_reader_pin_;
    std::unique_ptr<OpContext> op_ctx_;
    aligned_vector<char> query_blob_;
    knowhere::DataSetPtr query_dataset_;
    ColumnVectorPtr filter_col_owner_;
    BitsetView filter_bitset_;
    std::unique_ptr<query::Plan> output_plan_;

    int64_t total_data_cnt_{0};
    int64_t open_scanned_remote_bytes_{0};
    int64_t open_scanned_total_bytes_{0};
    int64_t emitted_{0};
    bool used_interim_index_{false};
    bool emitted_any_chunk_{false};
    bool exhausted_{false};
    bool has_last_emitted_{false};
    float last_emitted_score_{0.0f};
    PkType last_emitted_pk_{std::monostate{}};
    std::vector<CandidateHit> pending_;

    // Must remain the last member so it is destroyed before all anchors above.
    knowhere::IndexNode::IteratorPtr iterator_;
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
                               int64_t batch_size) {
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
             batch_size](folly::CancellationToken cancel_token) {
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
                    batch_size,
                    cancel_token,
                    trace_ctx,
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
                               CSearchSegmentIterator c_iter) {
    auto* iter =
        static_cast<milvus::segcore::SearchSegmentIterator*>(c_iter);
    auto future =
        milvus::futures::Future<CSearchSegmentIteratorChunk>::async(
            milvus::futures::getSearchCPUExecutor(),
            milvus::futures::ExecutePriority::HIGH,
            [c_trace, iter](folly::CancellationToken cancel_token) {
                AssertInfo(iter != nullptr, "null search segment iterator");
                milvus::tracer::TraceContext trace_ctx{
                    c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
                auto span = milvus::tracer::StartSpan(
                    "SegCoreNextSearchSegmentIterator", &trace_ctx);
                milvus::tracer::SetRootSpan(span);
                auto chunk = iter->Next(cancel_token, span);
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
