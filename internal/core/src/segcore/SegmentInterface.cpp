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

#include "SegmentInterface.h"
#include "segcore/UpdatesRecord.h"

#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <ratio>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ChunkedSegmentSealedImpl.h"
#include "NamedType/named_type_impl.hpp"
#include "Utils.h"
#include "bitset/bitset.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/GeometryCache.h"
#include "common/OpContext.h"
#include "common/QueryResult.h"
#include "common/SystemProperty.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "expr/ITypeExpr.h"
#include "fmt/core.h"
#include "futures/Future.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "monitor/Monitor.h"
#include "monitor/QueryMetrics.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "plan/PlanNodeIdGenerator.h"
#include "prometheus/histogram.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/OutputFields.h"
#include "storage/LoadContext.h"
#include "storage/Util.h"

namespace milvus::segcore {

namespace {

void
FillEmptyRetrieveFields(const Schema& schema,
                        const std::vector<FieldId>& field_ids,
                        proto::segcore::RetrieveResults& results,
                        int64_t segment_id,
                        milvus::OpContext* op_ctx,
                        bool ignore_non_pk = false,
                        bool fill_ids = false) {
    auto fields_data = results.mutable_fields_data();
    auto ids = results.mutable_ids();
    auto pk_field_id = schema.get_primary_field_id();
    for (auto field_id : field_ids) {
        const bool is_system = SystemProperty::Instance().IsSystem(field_id);
        const bool is_pk =
            pk_field_id.has_value() && pk_field_id.value() == field_id;
        if (!is_system && ignore_non_pk && !is_pk) {
            continue;
        }
        CheckCancellation(
            op_ctx, segment_id, field_id.get(), "FillTargetEntry");
        if (is_system) {
            auto col = std::make_unique<DataArray>();
            col->set_field_id(field_id.get());
            col->set_type(proto::schema::DataType::Int64);
            col->mutable_scalars()->mutable_long_data();
            fields_data->AddAllocated(col.release());
            continue;
        }

        const auto& field_meta = schema[field_id];
        if (fill_ids && is_pk) {
            if (field_meta.get_data_type() == DataType::INT64) {
                ids->mutable_int_id();
            } else {
                ids->mutable_str_id();
            }
        }
        if (!ignore_non_pk) {
            auto col = field_meta.is_vector()
                           ? CreateEmptyVectorDataArray(0, field_meta)
                           : CreateEmptyScalarDataArray(0, field_meta);
            fields_data->AddAllocated(col.release());
        }
    }
}

}  // namespace

SegmentInternalInterface::SegmentInternalInterface()
    : updates_record_(std::make_shared<UpdatesRecord>()) {
}

void
SegmentInternalInterface::GCUpdates(Timestamp safe_ts) {
    updates_record_->GC(safe_ts);
}

std::vector<int64_t>
SegmentInternalInterface::ResolveUpdateOffsets(const std::vector<PkType>&,
                                               Timestamp) const {
    ThrowInfo(Unsupported, "Segment does not support PK update resolution");
}

void
SegmentInternalInterface::ApplyUpdates(
    const IdArray& ids,
    Timestamp timestamp,
    const std::vector<UpdateAssignment>& assignments,
    OpContext* op_ctx) {
    auto schema = get_schema_snapshot();
    const auto pk = schema->get_primary_field_id();
    ApplyUpdatesWithSchema(*schema,
                           pk ? (*schema)[*pk].get_data_type() : DataType::NONE,
                           ids,
                           timestamp,
                           assignments,
                           op_ctx);
}

void
SegmentInternalInterface::ApplyUpdatesWithSchema(
    const Schema& fields,
    DataType pk_type,
    const IdArray& ids,
    Timestamp timestamp,
    const std::vector<UpdateAssignment>& assignments,
    OpContext* op_ctx) {
    auto check_cancel = [&] {
        CheckCancellation(op_ctx, get_segment_id(), "ApplyUpdates");
    };
    check_cancel();
    if (pk_type == DataType::NONE) {
        ThrowInfo(FieldNotLoaded, "PK field unavailable for update");
    }
    if (!((pk_type == DataType::INT64 && ids.has_int_id()) ||
          (pk_type == DataType::VARCHAR && ids.has_str_id())) ||
        GetSizeOfIdArray(ids) == 0) {
        ThrowInfo(DataFormatBroken, "Invalid primary keys for update");
    }
    std::vector<PkType> keys(GetSizeOfIdArray(ids));
    ParsePksFromIDs(keys, pk_type, ids);
    const int64_t count = get_row_count();
    auto rows = ResolveUpdateOffsets(keys, timestamp);
    // Growing PK insertion precedes publication of its contiguous ACK prefix.
    std::erase_if(rows, [count](int64_t row) { return row >= count; });
    if (!rows.empty() && get_deleted_count()) {
        BitsetType deleted(count, false);
        BitsetTypeView view(deleted);
        mask_with_delete(view, count, timestamp);
        std::erase_if(rows, [&](int64_t row) { return deleted[row]; });
    }
    updates_record_->Apply(fields,
                           count,
                           rows,
                           timestamp,
                           assignments,
                           check_cancel,
                           type() == SegmentType::Sealed);
}

std::shared_ptr<milvus::exec::SimpleGeometryCache>
SegmentInternalInterface::GetGeometryCache(FieldId field_id) const {
    return milvus::exec::SimpleGeometryCacheManager::Instance().GetCache(
        segment_instance_uid(), get_segment_id(), field_id);
}

void
SegmentInternalInterface::FillPrimaryKeys(const query::Plan* plan,
                                          SearchResult& results,
                                          milvus::OpContext* op_ctx) const {
    milvus::monitor::QueryStageTimer timer(
        milvus::monitor::QueryStage::FillPrimaryKeys);
    std::shared_lock lck(mutex_);
    AssertInfo(plan, "empty plan");
    auto size = results.distances_.size();
    AssertInfo(results.seg_offsets_.size() == size,
               "Size of result distances is not equal to size of ids");
    Assert(results.primary_keys_.size() == 0);
    results.primary_keys_.resize(size);

    auto schema =
        type() == SegmentType::Growing ? get_schema_snapshot() : plan->schema_;
    auto pk_field_id_opt = schema->get_primary_field_id();
    AssertInfo(pk_field_id_opt.has_value(),
               "Cannot get primary key offset from schema");
    auto pk_field_id = pk_field_id_opt.value();
    AssertInfo(IsPrimaryKeyDataType((*schema)[pk_field_id].get_data_type()),
               "Primary key field is not INT64 or VARCHAR type");

    segcore::CheckCancellation(op_ctx, get_segment_id(), "FillPrimaryKeys");
    // Use a per-call OpContext for storage_usage; sharing op_ctx across
    // segments would make each segment's search_storage_cost_ accumulate
    // every prior segment's bytes.
    storage::LoadContext read(op_ctx);
    auto& local_ctx = read.ctx;
    auto field_data = bulk_subscript(
        &local_ctx, pk_field_id, results.seg_offsets_.data(), size);
    results.pk_type_ = DataType(field_data->type());

    ParsePksFromFieldData(results.primary_keys_, *field_data);
    results.search_storage_cost_.scanned_remote_bytes +=
        local_ctx.storage_usage.scanned_cold_bytes.load();
    results.search_storage_cost_.scanned_total_bytes +=
        local_ctx.storage_usage.scanned_total_bytes.load();
}

void
SegmentInternalInterface::FillTargetEntry(const query::Plan* plan,
                                          SearchResult& results,
                                          milvus::OpContext* op_ctx) const {
    AssertInfo(plan, "empty plan");
    auto size = results.distances_.size();
    AssertInfo(results.seg_offsets_.size() == size,
               "Size of result distances is not equal to size of ids");

    auto fetch_one = [this, plan, &results, size](
                         FieldId field_id, milvus::OpContext* field_ctx) {
        auto& field_meta = plan->schema_->operator[](field_id);
        auto dynamic_field_id = plan->schema_->get_dynamic_field_id();
        const auto* dynamic_fields =
            dynamic_field_id.has_value() &&
                    dynamic_field_id.value() == field_id &&
                    !plan->target_dynamic_fields_.empty()
                ? &plan->target_dynamic_fields_
                : nullptr;
        return BulkSubscriptWithSnapshot(this,
                                         results.read_snapshot_,
                                         field_ctx,
                                         field_id,
                                         field_meta,
                                         results.seg_offsets_.data(),
                                         size,
                                         dynamic_fields,
                                         results.query_timestamp_);
    };
    auto fetched_fields = FetchOutputFields(
        plan->target_entries_, get_segment_id(), op_ctx, fetch_one);
    for (auto& fetched : fetched_fields) {
        results.output_fields_data_[fetched.field_id] =
            std::move(fetched.field_data);
        results.search_storage_cost_.scanned_remote_bytes +=
            fetched.scanned_remote_bytes;
        results.search_storage_cost_.scanned_total_bytes +=
            fetched.scanned_total_bytes;
    }
}

bool
SegmentInternalInterface::FieldAccessible(
    FieldId field_id, const SegmentReadSnapshotPtr& snapshot) const {
    if (auto* sealed = dynamic_cast<const ChunkedSegmentSealedImpl*>(this)) {
        auto state = sealed->ToPublishedState(snapshot);
        AssertInfo(state != nullptr,
                   "sealed field check requires a read snapshot");
        return sealed->FieldAccessibleFromState(*state, field_id);
    }
    return HasFieldData(field_id) || HasIndex(field_id);
}

std::unique_ptr<SearchResult>
SegmentInternalInterface::Search(
    const query::Plan* plan,
    const query::PlaceholderGroup* placeholder_group,
    Timestamp timestamp,
    const folly::CancellationToken& cancel_token,
    int32_t consistency_level,
    Timestamp collection_ttl,
    int64_t entity_ttl_physical_time_us,
    bool filter_only,
    bool enable_expr_cache,
    milvus::tracer::SpanPtr trace_span,
    const tracer::TraceContext* trace_ctx) const {
    return SearchWithSnapshot(CaptureReadSnapshot(),
                              plan,
                              placeholder_group,
                              timestamp,
                              cancel_token,
                              consistency_level,
                              collection_ttl,
                              entity_ttl_physical_time_us,
                              filter_only,
                              enable_expr_cache,
                              std::move(trace_span),
                              trace_ctx);
}

std::unique_ptr<SearchResult>
SegmentInternalInterface::SearchWithSnapshot(
    const SegmentReadSnapshotPtr& snapshot,
    const query::Plan* plan,
    const query::PlaceholderGroup* placeholder_group,
    Timestamp timestamp,
    const folly::CancellationToken& cancel_token,
    int32_t consistency_level,
    Timestamp collection_ttl,
    int64_t entity_ttl_physical_time_us,
    bool filter_only,
    bool enable_expr_cache,
    milvus::tracer::SpanPtr trace_span,
    const tracer::TraceContext* trace_ctx) const {
    std::shared_lock lck(mutex_);
    milvus::tracer::AddEvent("obtained_segment_lock_mutex");

    if (auto* sealed = dynamic_cast<const ChunkedSegmentSealedImpl*>(this)) {
        auto state = sealed->ToPublishedState(snapshot);
        AssertInfo(state != nullptr, "sealed search requires a read snapshot");
        sealed->CheckSearchFromState(*state, plan);
    } else {
        check_search(plan);
    }
    query::ExecPlanNodeVisitor visitor(*this,
                                       timestamp,
                                       placeholder_group,
                                       cancel_token,
                                       consistency_level,
                                       collection_ttl,
                                       entity_ttl_physical_time_us,
                                       std::move(trace_span),
                                       trace_ctx);
    visitor.SetReadSnapshot(snapshot);
    visitor.SetReadSchema(plan->schema_);
    visitor.SetFilterOnly(filter_only);
    visitor.SetEnableExprCache(enable_expr_cache);
    auto results = std::make_unique<SearchResult>();
    *results = visitor.get_moved_result(*plan->plan_node_);
    results->segment_ = (void*)this;
    results->query_timestamp_ = timestamp;
    return results;
}

// Determine the actual result row count for the output-size guard.
//
// ExecPlanNodeVisitor produces results via two mutually exclusive paths:
//
//   1. Bitmap path (normal query):
//      Pipeline outputs a bitmap covering the full segment, then find_first()
//      selects matching offsets into result_offsets_.  result_offsets_.size()
//      is the true result count.  field_data_ is empty.
//      total_data_cnt_ = segment active count (NOT the match count).
//
//   2. Columnar path (ORDER BY / aggregation):
//      Pipeline outputs final columns directly into field_data_.
//      result_offsets_ is empty (find_first is never called).
//      total_data_cnt_ = first_column->size() = actual output row count.
//
// We must NOT fall back to total_data_cnt_ when result_offsets_ is empty
// on the bitmap path (zero matches), because that would use the full
// segment row count and falsely trigger the output-size guard.
int64_t
GetResultRowCount(const RetrieveResult& retrieve_results) {
    auto offset_count =
        static_cast<int64_t>(retrieve_results.result_offsets_.size());
    if (offset_count > 0) {
        return offset_count;
    }
    // Columnar path: pipeline produced field_data_ directly.
    if (!retrieve_results.field_data_.empty()) {
        return retrieve_results.total_data_cnt_;
    }
    // Bitmap path with zero matches: no offsets, no field_data_.
    return 0;
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::Retrieve(tracer::TraceContext* trace_ctx,
                                   const query::RetrievePlan* plan,
                                   Timestamp timestamp,
                                   int64_t limit_size,
                                   bool ignore_non_pk,
                                   const folly::CancellationToken& cancel_token,
                                   int32_t consistency_level,
                                   Timestamp collection_ttl,
                                   int64_t entity_ttl_physical_time_us) const {
    return RetrieveWithSnapshot(CaptureReadSnapshot(),
                                trace_ctx,
                                plan,
                                timestamp,
                                limit_size,
                                ignore_non_pk,
                                cancel_token,
                                consistency_level,
                                collection_ttl,
                                entity_ttl_physical_time_us);
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::RetrieveWithSnapshot(
    const SegmentReadSnapshotPtr& snapshot,
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* plan,
    Timestamp timestamp,
    int64_t limit_size,
    bool ignore_non_pk,
    const folly::CancellationToken& cancel_token,
    int32_t consistency_level,
    Timestamp collection_ttl,
    int64_t entity_ttl_physical_time_us) const {
    AssertInfo(snapshot || type() == SegmentType::Growing,
               "sealed retrieval requires a read snapshot");
    std::shared_lock lck(mutex_);
    tracer::AutoSpan span("Retrieve", tracer::GetRootSpan(), true);
    const bool candidates = plan->mode_ == query::RetrieveMode::Candidates;
    AssertInfo(candidates || plan->mode_ == query::RetrieveMode::Normal,
               "invalid retrieve mode");
    if (candidates) {
        AssertInfo(limit_size > 0, "candidate byte budget must be positive");
        AssertInfo(plan->plan_node_ && plan->plan_node_->plannodes_,
                   "candidate retrieval requires a plan node");
        if (plan->plan_node_->has_order_by_ ||
            plan->plan_node_->query_iterator_cursor_.has_value() ||
            (dynamic_cast<const plan::MvccNode*>(
                 plan->plan_node_->plannodes_.get()) == nullptr &&
             dynamic_cast<const plan::ElementFilterBitsNode*>(
                 plan->plan_node_->plannodes_.get()) == nullptr)) {
            ThrowInfo(NotImplemented,
                      "candidate retrieval supports only plain or "
                      "element-filter Query");
        }
    }
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    query::ExecPlanNodeVisitor visitor(*this,
                                       timestamp,
                                       cancel_token,
                                       consistency_level,
                                       collection_ttl,
                                       entity_ttl_physical_time_us);
    visitor.SetReadSnapshot(snapshot);
    visitor.SetReadSchema(plan->schema_);
    if (candidates) {
        visitor.SetRetrieveCandidateBudget(limit_size);
    }
    auto retrieve_results = visitor.get_retrieve_result(*plan->plan_node_);

    retrieve_results.segment_ = (void*)this;
    results->set_has_more_result(retrieve_results.has_more_result);
    results->set_scanned_remote_bytes(
        retrieve_results.retrieve_storage_cost_.scanned_remote_bytes);
    results->set_scanned_total_bytes(
        retrieve_results.retrieve_storage_cost_.scanned_total_bytes);

    auto result_rows = GetResultRowCount(retrieve_results);
    int64_t output_data_size = 0;
    bool check_decoded_size = false;
    if (!candidates && result_rows > 0) {
        const auto* sealed =
            dynamic_cast<const ChunkedSegmentSealedImpl*>(this);
        for (auto field_id : plan->field_ids_) {
            if (sealed) {
                const auto estimate = sealed->EstimateFieldSize(field_id);
                output_data_size += estimate.avg_bytes * result_rows;
                check_decoded_size |= estimate.requires_decoded_check;
            } else {
                output_data_size += get_field_avg_size(field_id) * result_rows;
            }
        }
    }
    if (output_data_size > limit_size) {
        ThrowInfo(
            RetrieveError,
            fmt::format("query results exceed the limit size ", limit_size));
    }

    results->set_all_retrieve_count(retrieve_results.total_data_cnt_);
    results->mutable_offset()->Add(retrieve_results.result_offsets_.begin(),
                                   retrieve_results.result_offsets_.end());

    // Element-level query support: serialize element_level flag and element_indices
    if (retrieve_results.element_level_) {
        results->set_element_level(true);
        // element_indices_ is vector<vector<int32_t>>, serialize each doc's indices
        for (const auto& indices : retrieve_results.element_indices_) {
            auto* elem_indices = results->add_element_indices();
            elem_indices->mutable_indices()->Add(indices.begin(),
                                                 indices.end());
        }
    }

    if (candidates) {
        // Carry offsets and optional element lists; defer all field reads.
        milvus::futures::throwIfCancelled(cancel_token);
        if (results->ByteSizeLong() > static_cast<uint64_t>(limit_size)) {
            ThrowInfo(InvalidParameter,
                      "grep candidate result exceeds the retrieve byte budget "
                      "(limit={} bytes); add a more selective filter",
                      limit_size);
        }
        return results;
    }

    std::chrono::high_resolution_clock::time_point get_target_entry_start =
        std::chrono::high_resolution_clock::now();
    // Carry the upstream cancel_token down into FillTargetEntry so the
    // take()/Arrow-convert path can short-circuit on abort.
    milvus::OpContext fte_op_ctx;
    fte_op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
    fte_op_ctx.cancellation_token = cancel_token;
    // Size estimation is complete. Field reads use their own protection.
    lck.unlock();
    if (retrieve_results.field_data_.empty()) {
        FillTargetEntryWithSnapshot(snapshot,
                                    trace_ctx,
                                    plan,
                                    results,
                                    retrieve_results.result_offsets_.data(),
                                    retrieve_results.result_offsets_.size(),
                                    ignore_non_pk,
                                    true,
                                    &fte_op_ctx,
                                    timestamp);
    } else if (!plan->plan_node_->pipeline_field_ids_.empty()) {
        // Non-aggregation ORDER BY (single-project or two-project mode):
        // Pipeline output contains [pk, sort_cols, ..., hidden columns].
        // FillOrderByResult strips hidden columns, sets field_id on each
        // DataArray, bulk-fetches deferred fields (if any), populates system
        // fields, restores element indices when present, and fills PK-based
        // IDs for proxy reduce.
        //
        // Aggregation + ORDER BY does NOT set pipeline_field_ids_ and produces
        // final columns directly, falling through to FillTargetEntryDirectly.
        FillOrderByResult(
            plan, results, retrieve_results, &fte_op_ctx, timestamp);
    } else {
        FillTargetEntryDirectly(trace_ctx, results, retrieve_results);
    }
    std::chrono::high_resolution_clock::time_point get_target_entry_end =
        std::chrono::high_resolution_clock::now();
    double get_entry_cost = std::chrono::duration<double, std::micro>(
                                get_target_entry_end - get_target_entry_start)
                                .count();
    milvus::monitor::internal_core_retrieve_get_target_entry_latency.Observe(
        get_entry_cost / 1000);

    milvus::futures::throwIfCancelled(cancel_token);
    // A filter can select only long values from a mostly NULL growing field.
    // Check the fields actually returned, excluding deferred projections.
    if (type() == SegmentType::Growing && result_rows > 0) {
        const auto& fields = results->fields_data();
        check_decoded_size =
            std::any_of(fields.begin(), fields.end(), [](const auto& field) {
                return IsVariableDataType(static_cast<DataType>(field.type()));
            });
    }
    // Physical widths and group averages do not bound the serialized output.
    if (check_decoded_size && !plan->plan_node_->has_percentile_ &&
        results->ByteSizeLong() > static_cast<uint64_t>(limit_size)) {
        ThrowInfo(RetrieveError,
                  "query results exceed the limit size {}",
                  limit_size);
    }
    if (plan->plan_node_->has_percentile_ && limit_size > 0 &&
        results->ByteSizeLong() > limit_size) {
        ThrowInfo(RetrieveError,
                  "query aggregate results exceed the limit size {}",
                  limit_size);
    }
    return results;
}

void
SegmentInternalInterface::FillTargetEntryDirectly(
    tracer::TraceContext* trace_ctx,
    const std::unique_ptr<proto::segcore::RetrieveResults>& results,
    RetrieveResult& retrieveResult) const {
    auto fields_data = results->mutable_fields_data();
    for (auto& field_data : retrieveResult.field_data_) {
        auto* allocated_data = new DataArray(std::move(field_data));
        fields_data->AddAllocated(allocated_data);
    }
    retrieveResult.field_data_.clear();
}

void
SegmentInternalInterface::FillOrderByResult(
    const query::RetrievePlan* plan,
    const std::unique_ptr<proto::segcore::RetrieveResults>& results,
    RetrieveResult& retrieveResult,
    milvus::OpContext* op_ctx,
    std::optional<Timestamp> query_timestamp) const {
    auto fields_data = results->mutable_fields_data();
    auto& deferred = plan->plan_node_->deferred_field_ids_;

    // Pipeline layout:
    //   row-level:     [...user_columns..., SegmentOffsetFieldID]
    //   element-level: [...user_columns..., ElementIndexFieldID,
    //                   SegmentOffsetFieldID]
    // The last column is always SegmentOffsetFieldID carrying segment offsets.
    auto total_cols = retrieveResult.field_data_.size();
    AssertInfo(total_cols >= 2,
               "ORDER BY expects at least 2 pipeline columns "
               "(pk + SegmentOffsetFieldID), got: {}",
               total_cols);

    // Move all non-hidden columns to results.
    // Set field_id on each DataArray so QN-side AppendFieldData can match
    // fields correctly (pipeline-produced DataArrays have field_id=0 by default).
    auto& pipeline_ids = plan->plan_node_->pipeline_field_ids_;
    AssertInfo(pipeline_ids.size() == total_cols,
               "pipeline_field_ids size ({}) must match pipeline column "
               "count ({})",
               pipeline_ids.size(),
               total_cols);

    size_t segment_offset_col_idx = total_cols;
    size_t element_index_col_idx = total_cols;
    for (size_t i = 0; i < pipeline_ids.size(); i++) {
        if (pipeline_ids[i] == SegmentOffsetFieldID) {
            segment_offset_col_idx = i;
        } else if (pipeline_ids[i] == ElementIndexFieldID) {
            element_index_col_idx = i;
        }
    }
    AssertInfo(segment_offset_col_idx != total_cols,
               "ORDER BY pipeline must contain SegmentOffsetFieldID");

    for (size_t i = 0; i < total_cols; i++) {
        if (i == segment_offset_col_idx || i == element_index_col_idx) {
            continue;
        }
        auto* data = new DataArray(std::move(retrieveResult.field_data_[i]));
        data->set_field_id(pipeline_ids[i].get());
        fields_data->AddAllocated(data);
    }

    // Extract segment offsets from the hidden SegmentOffsetFieldID column.
    auto& offset_col = retrieveResult.field_data_[segment_offset_col_idx];
    auto& offset_data = offset_col.scalars().long_data().data();
    auto topk_count = offset_data.size();

    // Populate results->offset() so QN-side MergeSegcoreRetrieveResults
    // won't filter out this result (it checks len(r.GetOffset()) == 0).
    results->mutable_offset()->Add(offset_data.begin(), offset_data.end());

    if (element_index_col_idx != total_cols) {
        auto& element_index_col =
            retrieveResult.field_data_[element_index_col_idx];
        auto& element_index_data =
            element_index_col.scalars().long_data().data();
        AssertInfo(element_index_data.size() == topk_count,
                   "element index column size ({}) must match offset column "
                   "size ({})",
                   element_index_data.size(),
                   topk_count);
        results->set_element_level(true);
        results->clear_element_indices();
        for (auto element_index : element_index_data) {
            AssertInfo(element_index >= 0 &&
                           element_index <= std::numeric_limits<int32_t>::max(),
                       "invalid element index: {}",
                       element_index);
            auto* elem_indices = results->add_element_indices();
            elem_indices->add_indices(static_cast<int32_t>(element_index));
        }
    }

    std::vector<FieldId> fields_to_fetch(deferred.begin(), deferred.end());
    for (auto field_id : plan->field_ids_) {
        if (SystemProperty::Instance().IsSystem(field_id)) {
            fields_to_fetch.push_back(field_id);
        }
    }

    auto fetch_one = [this,
                      plan,
                      &offset_data,
                      topk_count,
                      query_timestamp,
                      snapshot = retrieveResult.read_snapshot_](
                         FieldId field_id, milvus::OpContext* field_ctx) {
        if (SystemProperty::Instance().IsSystem(field_id)) {
            auto system_type =
                SystemProperty::Instance().GetSystemFieldType(field_id);
            FixedVector<int64_t> output(topk_count);
            bulk_subscript(field_ctx,
                           system_type,
                           offset_data.data(),
                           topk_count,
                           output.data());

            auto data_array = std::make_unique<DataArray>();
            data_array->set_field_id(field_id.get());
            data_array->set_type(milvus::proto::schema::DataType::Int64);
            auto data = reinterpret_cast<const int64_t*>(output.data());
            data_array->mutable_scalars()
                ->mutable_long_data()
                ->mutable_data()
                ->Add(data, data + topk_count);
            return data_array;
        }

        auto dynamic_field_id = plan->schema_->get_dynamic_field_id();
        const auto* names = dynamic_field_id && *dynamic_field_id == field_id &&
                                    !plan->target_dynamic_fields_.empty()
                                ? &plan->target_dynamic_fields_
                                : nullptr;
        auto col =
            BulkSubscriptWithSnapshot(this,
                                      snapshot,
                                      field_ctx,
                                      field_id,
                                      plan->schema_->operator[](field_id),
                                      offset_data.data(),
                                      topk_count,
                                      names,
                                      query_timestamp);
        auto& field_meta = plan->schema_->operator[](field_id);
        if (field_meta.get_data_type() == DataType::ARRAY) {
            col->mutable_scalars()->mutable_array_data()->set_element_type(
                proto::schema::DataType(field_meta.get_element_type()));
        }
        return col;
    };

    if (topk_count == 0) {
        FillEmptyRetrieveFields(*plan->schema_,
                                fields_to_fetch,
                                *results,
                                get_segment_id(),
                                op_ctx);
    } else {
        auto fetched_fields = FetchOutputFields(
            fields_to_fetch, get_segment_id(), op_ctx, fetch_one);
        for (auto& fetched : fetched_fields) {
            fields_data->AddAllocated(fetched.field_data.release());
            results->set_scanned_remote_bytes(results->scanned_remote_bytes() +
                                              fetched.scanned_remote_bytes);
            results->set_scanned_total_bytes(results->scanned_total_bytes() +
                                             fetched.scanned_total_bytes);
        }
    }

    retrieveResult.field_data_.clear();

    // Populate IDs from PK column (position 0) for proxy ReduceByPK.
    if (results->fields_data_size() > 0) {
        auto ids = results->mutable_ids();
        auto& pk_data = results->fields_data(0);
        auto pk_field_id = plan->schema_->get_primary_field_id();
        if (pk_field_id.has_value()) {
            auto pk_type = plan->schema_->GetFieldType(pk_field_id.value());
            if (pk_type == DataType::INT64) {
                auto int_ids = ids->mutable_int_id();
                auto& src = pk_data.scalars().long_data();
                int_ids->mutable_data()->Add(src.data().begin(),
                                             src.data().end());
            } else if (pk_type == DataType::VARCHAR) {
                auto str_ids = ids->mutable_str_id();
                auto& src = pk_data.scalars().string_data();
                for (int i = 0; i < src.data_size(); ++i) {
                    *(str_ids->mutable_data()->Add()) = src.data(i);
                }
            }
        }
    }
}

void
SegmentInternalInterface::FillTargetEntry(
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* plan,
    const std::unique_ptr<proto::segcore::RetrieveResults>& results,
    const int64_t* offsets,
    int64_t size,
    bool ignore_non_pk,
    bool fill_ids,
    milvus::OpContext* op_ctx,
    std::optional<Timestamp> query_timestamp) const {
    FillTargetEntryWithSnapshot(size == 0 ? nullptr : CaptureReadSnapshot(),
                                trace_ctx,
                                plan,
                                results,
                                offsets,
                                size,
                                ignore_non_pk,
                                fill_ids,
                                op_ctx,
                                query_timestamp);
}

void
SegmentInternalInterface::FillTargetEntryWithSnapshot(
    const SegmentReadSnapshotPtr& snapshot,
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* plan,
    const std::unique_ptr<proto::segcore::RetrieveResults>& results,
    const int64_t* offsets,
    int64_t size,
    bool ignore_non_pk,
    bool fill_ids,
    milvus::OpContext* op_ctx,
    std::optional<Timestamp> query_timestamp) const {
    tracer::AutoSpan span("FillTargetEntry", tracer::GetRootSpan());

    if (size == 0) {
        FillEmptyRetrieveFields(*plan->schema_,
                                plan->field_ids_,
                                *results,
                                get_segment_id(),
                                op_ctx,
                                ignore_non_pk,
                                fill_ids);
        return;
    }

    auto chunked = dynamic_cast<const ChunkedSegmentSealedImpl*>(this);
    auto pinned =
        chunked ? ChunkedSegmentSealedImpl::ToPublishedState(snapshot)
                : std::shared_ptr<
                      const ChunkedSegmentSealedImpl::PublishedSegmentState>();

    // Fast path: use take() API for eligible output fields.
    // Use dynamic_cast to avoid adding new virtual methods (vtable layout
    // change causes SIGSEGV in cgo boundary).
    if (chunked) {
        AssertInfo(pinned != nullptr, "sealed output requires a read snapshot");
        if (chunked->TryTakeForRetrieve(plan,
                                        results,
                                        offsets,
                                        size,
                                        ignore_non_pk,
                                        fill_ids,
                                        pinned,
                                        op_ctx,
                                        query_timestamp)) {
            return;
        }
    }

    auto fields_data = results->mutable_fields_data();
    auto ids = results->mutable_ids();
    auto pk_field_id = plan->schema_->get_primary_field_id();

    auto is_pk_field = [pk_field_id](const FieldId& field_id) -> bool {
        return pk_field_id.has_value() && pk_field_id.value() == field_id;
    };

    std::vector<FieldId> field_ids;
    field_ids.reserve(plan->field_ids_.size());
    for (auto field_id : plan->field_ids_) {
        if (SystemProperty::Instance().IsSystem(field_id) || !ignore_non_pk ||
            is_pk_field(field_id)) {
            field_ids.push_back(field_id);
        }
    }

    auto fetch_one = [this, plan, offsets, size, snapshot, query_timestamp](
                         FieldId field_id, milvus::OpContext* field_ctx) {
        if (SystemProperty::Instance().IsSystem(field_id)) {
            auto system_type =
                SystemProperty::Instance().GetSystemFieldType(field_id);

            FixedVector<int64_t> output(size);
            bulk_subscript(
                field_ctx, system_type, offsets, size, output.data());

            auto data_array = std::make_unique<DataArray>();
            data_array->set_field_id(field_id.get());
            data_array->set_type(milvus::proto::schema::DataType::Int64);

            auto scalar_array = data_array->mutable_scalars();
            auto data = reinterpret_cast<const int64_t*>(output.data());
            auto obj = scalar_array->mutable_long_data();
            obj->mutable_data()->Add(data, data + size);
            return data_array;
        }

        auto& field_meta = plan->schema_->operator[](field_id);
        const std::vector<std::string>* dynamic_field_names =
            (plan->schema_->get_dynamic_field_id().has_value() &&
             plan->schema_->get_dynamic_field_id().value() == field_id &&
             !plan->target_dynamic_fields_.empty())
                ? &plan->target_dynamic_fields_
                : nullptr;
        auto col = BulkSubscriptWithSnapshot(this,
                                             snapshot,
                                             field_ctx,
                                             field_id,
                                             field_meta,
                                             offsets,
                                             size,
                                             dynamic_field_names,
                                             query_timestamp);
        // todo(SpadeA): consider vector array?
        if (field_meta.get_data_type() == DataType::ARRAY) {
            col->mutable_scalars()->mutable_array_data()->set_element_type(
                proto::schema::DataType(field_meta.get_element_type()));
        }
        return col;
    };

    auto fetched_fields =
        FetchOutputFields(field_ids, get_segment_id(), op_ctx, fetch_one);

    for (auto& fetched : fetched_fields) {
        auto field_id = fetched.field_id;
        auto& col = fetched.field_data;
        results->set_scanned_remote_bytes(results->scanned_remote_bytes() +
                                          fetched.scanned_remote_bytes);
        results->set_scanned_total_bytes(results->scanned_total_bytes() +
                                         fetched.scanned_total_bytes);
        if (SystemProperty::Instance().IsSystem(field_id)) {
            fields_data->AddAllocated(col.release());
            continue;
        }

        auto& field_meta = plan->schema_->operator[](field_id);
        if (fill_ids && is_pk_field(field_id)) {
            // Reduction needs IDs for merge-sort. Candidate scans defer this
            // materialization until Grep has selected the surviving offsets.
            auto col_data = col.get();
            switch (field_meta.get_data_type()) {
                case DataType::INT64: {
                    auto int_ids = ids->mutable_int_id();
                    auto& src_data = col_data->scalars().long_data();
                    int_ids->mutable_data()->Add(src_data.data().begin(),
                                                 src_data.data().end());
                    break;
                }
                case DataType::VARCHAR: {
                    auto str_ids = ids->mutable_str_id();
                    auto& src_data = col_data->scalars().string_data();
                    for (auto i = 0; i < src_data.data_size(); ++i) {
                        *(str_ids->mutable_data()->Add()) = src_data.data(i);
                    }
                    break;
                }
                default: {
                    ThrowInfo(DataTypeInvalid,
                              fmt::format("unsupported datatype {}",
                                          field_meta.get_data_type()));
                }
            }
        }
        if (!ignore_non_pk) {
            // when ignore_non_pk is false, it indicates two situations:
            //  1. No need to do the two-phase Retrieval, the target entries should be returned as the first Retrieval
            //      is done, below two cases are included:
            //       a. There is only one segment;
            //       b. No pagination is used;
            //  2. The FillTargetEntry was called by the second Retrieval (by offsets).
            fields_data->AddAllocated(col.release());
        }
    }
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::Retrieve(
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* Plan,
    const int64_t* offsets,
    int64_t size,
    const folly::CancellationToken& cancel_token,
    std::optional<Timestamp> query_timestamp) const {
    return RetrieveWithSnapshot(
        CaptureReadSnapshot(), trace_ctx, Plan, offsets, size, cancel_token, query_timestamp);
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::RetrieveWithSnapshot(
    const SegmentReadSnapshotPtr& snapshot,
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* Plan,
    const int64_t* offsets,
    int64_t size,
    const folly::CancellationToken& cancel_token,
    std::optional<Timestamp> query_timestamp) const {
    tracer::AutoSpan span("RetrieveByOffsets", tracer::GetRootSpan());
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    std::chrono::high_resolution_clock::time_point get_target_entry_start =
        std::chrono::high_resolution_clock::now();
    // Carry the upstream cancel_token down into the take() + Arrow-convert
    // path so RetrieveByOffsets on external fields can short-circuit.
    milvus::OpContext fte_op_ctx;
    fte_op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
    fte_op_ctx.cancellation_token = cancel_token;
    FillTargetEntryWithSnapshot(snapshot,
                                trace_ctx,
                                Plan,
                                results,
                                offsets,
                                size,
                                false,
                                false,
                                &fte_op_ctx,
                                query_timestamp);
    std::chrono::high_resolution_clock::time_point get_target_entry_end =
        std::chrono::high_resolution_clock::now();
    double get_entry_cost = std::chrono::duration<double, std::micro>(
                                get_target_entry_end - get_target_entry_start)
                                .count();
    milvus::monitor::internal_core_retrieve_get_target_entry_latency.Observe(
        get_entry_cost / 1000);
    return results;
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::RetrieveIdentitiesByOffsets(
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* plan,
    const int64_t* offsets,
    int64_t size,
    bool take_for_output_allowed,
    const folly::CancellationToken& cancel_token) const {
    return RetrieveIdentitiesByOffsetsWithSnapshot(CaptureReadSnapshot(),
                                                   trace_ctx,
                                                   plan,
                                                   offsets,
                                                   size,
                                                   take_for_output_allowed,
                                                   cancel_token);
}

std::unique_ptr<proto::segcore::RetrieveResults>
SegmentInternalInterface::RetrieveIdentitiesByOffsetsWithSnapshot(
    const SegmentReadSnapshotPtr& snapshot,
    tracer::TraceContext* trace_ctx,
    const query::RetrievePlan* plan,
    const int64_t* offsets,
    int64_t size,
    bool take_for_output_allowed,
    const folly::CancellationToken& cancel_token) const {
    std::shared_lock lck(mutex_);
    milvus::futures::throwIfCancelled(cancel_token);
    AssertInfo(size >= 0 && (size == 0 || offsets != nullptr),
               "invalid identity offsets");
    const auto pk = plan->schema_->get_primary_field_id();
    AssertInfo(pk.has_value(), "identity retrieval requires a primary key");
    query::RetrievePlan projection(plan->schema_);
    projection.field_ids_ = {*pk, TimestampFieldID};
    projection.take_for_output_allowed_ = take_for_output_allowed;
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    if (size > 0) {
        results->mutable_offset()->Add(offsets, offsets + size);
    }
    milvus::OpContext op_ctx(cancel_token);
    FillTargetEntryWithSnapshot(snapshot,
                                trace_ctx,
                                &projection,
                                results,
                                offsets,
                                size,
                                true,
                                true,
                                &op_ctx);
    milvus::futures::throwIfCancelled(cancel_token);
    return results;
}

int64_t
SegmentInternalInterface::get_real_count() const {
    if (get_deleted_count() == 0) {
        return get_row_count();
    }

#if 0
    auto insert_cnt = get_row_count();
    BitsetType bitset_holder;
    bitset_holder.resize(insert_cnt, false);
    mask_with_delete(bitset_holder, insert_cnt, MAX_TIMESTAMP);
    return bitset_holder.size() - bitset_holder.count();
#endif
    auto plan = std::make_unique<query::RetrievePlan>(get_schema_snapshot());
    plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;
    plannode = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId());
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    // ProjectNode consumes the MVCC bitmap and materializes valid rows.
    // Without it, AggregationNode would see input->size() == total rows
    // instead of the actual valid row count after MVCC filtering.
    plannode = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{},
        std::vector<std::string>{},
        std::vector<DataType>{},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    plannode = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{agg_name},
        std::move(aggregates),
        sources);

    plan->plan_node_->plannodes_ = plannode;
    auto res = Retrieve(nullptr,
                        plan.get(),
                        MAX_TIMESTAMP,
                        INT64_MAX,
                        false,
                        folly::CancellationToken(),
                        0,
                        0);
    AssertInfo(res->fields_data().size() == 1,
               "count result should only have one column");
    AssertInfo(res->fields_data()[0].has_scalars(),
               "count result should match scalar");
    AssertInfo(res->fields_data()[0].scalars().has_long_data(),
               "count result should match long data");
    AssertInfo(res->fields_data()[0].scalars().long_data().data_size() == 1,
               "count result should only have one row");
    return res->fields_data()[0].scalars().long_data().data(0);
}

int64_t
SegmentInternalInterface::get_fields_avg_size(
    const std::vector<FieldId>& field_ids) const {
    std::shared_lock lock(mutex_);
    int64_t size = 0;
    for (auto field_id : field_ids) {
        size += get_field_avg_size(field_id);
    }
    return size;
}

int64_t
SegmentInternalInterface::get_field_avg_size(FieldId field_id) const {
    AssertInfo(field_id.get() >= 0,
               "invalid field id, should be greater than or equal to 0");
    if (SystemProperty::Instance().IsSystem(field_id)) {
        if (field_id == TimestampFieldID || field_id == RowFieldID) {
            return sizeof(int64_t);
        }

        ThrowInfo(FieldIDInvalid, "unsupported system field id");
    }

    auto field_meta = get_field_meta(field_id);
    auto data_type = field_meta.get_data_type();

    // Retrieve already holds mutex_; acquiring it again may deadlock
    // when a writer is waiting.
    if (IsVariableDataType(data_type)) {
        return GetVariableFieldStatsUnlocked(field_id).AvgSize();
    } else {
        return field_meta.get_sizeof();
    }
}

void
SegmentInternalInterface::set_field_avg_size(FieldId field_id,
                                             int64_t num_rows,
                                             int64_t field_size) {
    AssertInfo(field_id.get() >= 0,
               "invalid field id, should be greater than or equal to 0");
    auto field_meta = get_field_meta(field_id);
    set_field_avg_size(field_meta, num_rows, field_size);
}

void
SegmentInternalInterface::set_field_avg_size(const FieldMeta& field_meta,
                                             int64_t num_rows,
                                             int64_t field_size) {
    auto field_id = field_meta.get_id();
    AssertInfo(field_id.get() >= 0,
               "invalid field id, should be greater than or equal to 0");
    auto data_type = field_meta.get_data_type();

    std::unique_lock lck(mutex_);
    if (IsVariableDataType(data_type)) {
        AssertInfo(num_rows > 0,
                   "The num rows of field data should be greater than 0");
        auto& stats = variable_field_stats_[field_id];
        stats.rows += num_rows;
        stats.total_bytes += field_size;
    }
}

FieldSkipMetricsView
SegmentInternalInterface::GetFieldSkipMetrics(FieldId field_id) const {
    if (auto* sealed = dynamic_cast<const ChunkedSegmentSealedImpl*>(this)) {
        return sealed->GetFieldSkipMetrics(field_id);
    }
    return {};
}

std::unique_ptr<DataArray>
SegmentInternalInterface::bulk_subscript_not_exist_field(
    const milvus::FieldMeta& field_meta,
    int64_t row_begin,
    int64_t count,
    const IStructElementOffsets& offsets) const {
    std::vector<int64_t> row_ids(count);
    std::iota(row_ids.begin(), row_ids.end(), row_begin);
    auto schema = get_schema_snapshot();
    auto struct_name = GetStructNameForArrayField(field_meta);
    AssertInfo(struct_name.has_value() && field_meta.is_element_nullable(),
               "field {} is not an element-nullable struct sub-field",
               field_meta.get_id().get());
    std::vector<int32_t> starts(count + 1);
    offsets.CopyRowElementStarts(row_begin, count, starts.data());
    std::vector<int32_t> lengths(count);
    for (int64_t i = 0; i < count; ++i) {
        lengths[i] = starts[i + 1] - starts[i];
    }
    for (auto sibling_id : schema->get_field_ids()) {
        if (sibling_id == field_meta.get_id() ||
            GetStructNameForArrayField((*schema)[sibling_id]) != struct_name ||
            !is_field_exist(sibling_id)) {
            continue;
        }
        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto sibling =
            bulk_subscript(&op_ctx, sibling_id, row_ids.data(), count);
        const auto& validity = GetFieldDataRowValidData(*sibling);
        return CreateNullStructSubFieldDataArray(
            field_meta, lengths.data(), count, [&](int64_t i) {
                return validity.empty() || validity.Get(i);
            });
    }
    return CreateNullStructSubFieldDataArray(
        field_meta, lengths.data(), count, [&](int64_t) {
            return !field_meta.is_nullable();
        });
}

std::unique_ptr<DataArray>
SegmentInternalInterface::bulk_subscript_not_exist_field(
    const milvus::FieldMeta& field_meta,
    const int64_t* row_ids,
    int64_t count) const {
    auto schema = get_schema_snapshot();
    auto struct_name = GetStructNameForArrayField(field_meta);
    if (!struct_name.has_value() || !field_meta.is_element_nullable()) {
        return bulk_subscript_not_exist_field(field_meta, count);
    }
    for (auto sibling_id : schema->get_field_ids()) {
        if (sibling_id == field_meta.get_id() ||
            GetStructNameForArrayField((*schema)[sibling_id]) != struct_name ||
            !is_field_exist(sibling_id)) {
            continue;
        }
        auto offsets = GetStructElementOffsets(sibling_id);
        if (!offsets) {
            continue;
        }
        std::vector<int32_t> lengths(count);
        for (int64_t i = 0; i < count; ++i) {
            auto range = offsets->ElementIDRangeOfRow(row_ids[i]);
            lengths[i] = range.second - range.first;
        }
        milvus::OpContext op_ctx;
        op_ctx.runtime_load_priority = milvus::LoadSchedulingPriority::High;
        auto sibling = bulk_subscript(&op_ctx, sibling_id, row_ids, count);
        const auto& validity = GetFieldDataRowValidData(*sibling);
        return CreateNullStructSubFieldDataArray(
            field_meta, lengths.data(), count, [&](int64_t i) {
                return validity.empty() || validity.Get(i);
            });
    }
    return bulk_subscript_not_exist_field(field_meta, count);
}

std::unique_ptr<DataArray>
SegmentInternalInterface::bulk_subscript_not_exist_field(
    const milvus::FieldMeta& field_meta, int64_t count) const {
    auto data_type = field_meta.get_data_type();
    if (IsVectorDataType(data_type)) {
        AssertInfo(field_meta.is_nullable(),
                   "Non-nullable vector field should not reach here");

        auto create_count = IsVectorArrayDataType(data_type) ? count : 0;
        auto result = CreateEmptyVectorDataArray(create_count, field_meta);

        auto valid_data = MutableFieldDataRowValidData(result.get());
        for (int64_t i = 0; i < count; ++i) {
            valid_data->Add(false);
        }
        return result;
    }

    auto result = CreateEmptyScalarDataArray(count, field_meta);
    if (field_meta.default_value().has_value()) {
        if (field_meta.is_nullable()) {
            auto res =
                MutableFieldDataRowValidData(result.get())->mutable_data();
            for (int64_t i = 0; i < count; ++i) {
                res[i] = true;
            }
        }
        switch (field_meta.get_data_type()) {
            case DataType::BOOL: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_bool_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] = field_meta.default_value()->bool_data();
                }
                break;
            }
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_int_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] = field_meta.default_value()->int_data();
                }
                break;
            }
            case DataType::INT64: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_long_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] = field_meta.default_value()->long_data();
                }
                break;
            }
            case DataType::FLOAT: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_float_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] = field_meta.default_value()->float_data();
                }
                break;
            }
            case DataType::DOUBLE: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_double_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] = field_meta.default_value()->double_data();
                }
                break;
            }
            case DataType::TIMESTAMPTZ: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_timestamptz_data()
                                    ->mutable_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr[i] =
                        field_meta.default_value()->timestamptz_data();
                }
                break;
            }
            case DataType::VARCHAR:
            case DataType::TEXT: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_string_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr->at(i) = field_meta.default_value()->string_data();
                }
                break;
            }
            // for enabling dynamic field, normal json not support default value yet
            case DataType::JSON: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_json_data()
                                    ->mutable_data();

                for (int64_t i = 0; i < count; ++i) {
                    data_ptr->at(i) = field_meta.default_value()->bytes_data();
                }
                break;
            }
            case DataType::GEOMETRY: {
                auto data_ptr = result->mutable_scalars()
                                    ->mutable_geometry_data()
                                    ->mutable_data();
                const auto& wkb =
                    storage::GetGeometryDefaultWkb(*field_meta.default_value());
                for (int64_t i = 0; i < count; ++i) {
                    data_ptr->at(i) = wkb;
                }
                break;
            }
            default: {
                ThrowInfo(DataTypeInvalid,
                          fmt::format("unsupported default value type {}",
                                      field_meta.get_data_type()));
            }
        }
        return result;
    }
    // Without a default value the column can only read as all-null;
    // CreateEmptyScalarDataArray already sized valid_data to all-false.
    AssertInfo(field_meta.is_nullable(),
               "Non-nullable scalar field without default value should not "
               "reach here");
    return result;
}

std::shared_ptr<index::JsonKeyStats>
SegmentInternalInterface::GetJsonStats(milvus::OpContext* op_ctx,
                                       FieldId field_id) const {
    std::shared_lock lock(mutex_);
    auto iter = json_stats_.find(field_id);
    if (iter == json_stats_.end()) {
        return nullptr;
    }
    return iter->second;
}

}  // namespace milvus::segcore
