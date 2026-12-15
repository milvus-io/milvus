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

#include "query/ExecPlanNodeVisitor.h"

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <utility>

#include "common/Array.h"
#include "common/Tracer.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "exec/Task.h"
#include "exec/operator/Utils.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "google/protobuf/message.h"
#include "index/contracts/query/IVectorReader.h"
#include "log/Log.h"
#include "monitor/ClusterQueryMetrics.h"
#include "opentelemetry/trace/span.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/PlanImpl.h"
#include "query/PlanProto.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Utils.h"
#include "storage/ThreadPools.h"

namespace milvus::query {

static SearchResult
empty_search_result(int64_t num_queries, bool element_level = false) {
    SearchResult final_result;
    final_result.total_nq_ = num_queries;
    final_result.unity_topK_ = 0;  // no result
    final_result.total_data_cnt_ = 0;
    final_result.element_level_ = element_level;
    return final_result;
}

RowVectorPtr
ExecPlanNodeVisitor::ExecuteTask(
    plan::PlanFragment& plan,
    std::shared_ptr<milvus::exec::QueryContext> query_context) {
    tracer::AutoSpan span("ExecuteTask", tracer::GetRootSpan(), true);
    span.SetAttribute("active_count", query_context->get_active_count());

    LOG_DEBUG("plannode: {}, active_count: {}, timestamp: {}",
              plan.plan_node_->ToString(),
              query_context->get_active_count(),
              query_context->get_query_timestamp());

    auto task =
        milvus::exec::Task::Create(DEFAULT_TASK_ID, plan, 0, query_context);
    RowVectorPtr ret = nullptr;
    int64_t processed_num = 0;
    for (;;) {
        auto result = task->Next();
        if (!result) {
            if (ret && !ret->childrens().empty()) {
                auto first_column =
                    std::dynamic_pointer_cast<ColumnVector>(ret->child(0));
                AssertInfo(first_column,
                           "first column must be a column vector");
                if (first_column->IsBitmap()) {
                    if (query_context->bitset_is_element_level()) {
                        Assert(processed_num ==
                               query_context->get_active_element_count());
                    } else {
                        Assert(processed_num ==
                               query_context->get_active_count());
                    }
                }
            }
            break;
        }
        processed_num += result->size();
        if (ret) {
            const auto& childrens = result->childrens();
            AssertInfo(childrens.size() == ret->childrens().size(),
                       "column count of row vectors in different rounds"
                       "should be consistent, ret_column_count:{}, "
                       "new_result_column_count:{}",
                       childrens.size(),
                       ret->childrens().size());
            for (auto i = 0; i < childrens.size(); i++) {
                if (auto column_vec =
                        std::dynamic_pointer_cast<ColumnVector>(childrens[i])) {
                    auto ret_column_vector =
                        std::dynamic_pointer_cast<ColumnVector>(ret->child(i));
                    ret_column_vector->append(*column_vec);
                } else {
                    ThrowInfo(UnexpectedError, "expr return type not matched");
                }
            }
        } else {
            ret = result;
        }
    }
    span.SetAttribute("total_rows", processed_num);
    span.SetAttribute("matched_rows",
                      ret ? processed_num - ret->nullCount() : 0);
    return ret;
}

template <typename S, typename T>
void
fillTypedDataArray(void* src_raw_data, int64_t count, T* dst) {
    static_assert(IsScalar<T>);
    const S* src_data = static_cast<const S*>(src_raw_data);
    for (auto i = 0; i < count; i++) {
        dst[i] = src_data[i];
    }
}

template <typename S, typename T>
void
fillTypedDataPtrArray(void* src_raw_data,
                      int64_t count,
                      google::protobuf::RepeatedPtrField<T>* dst) {
    static_assert(IsScalar<T>);
    const S* src_data = static_cast<const S*>(src_raw_data);
    for (int i = 0; i < count; i++) {
        dst->at(i) = T(src_data[i]);
    }
}

void
fillDataArrayFromColumnVector(const ColumnVectorPtr& column_vector,
                              DataArray& data_array) {
    auto column_raw_data = column_vector->GetRawData();
    auto column_data_size = column_vector->size();

    // Always copy validity data from ColumnVector
    // ColumnVector always tracks validity via valid_values_, so we should
    // always propagate it to ensure correctness for nullable fields
    auto valid_data = MutableFieldDataRowValidData(&data_array);
    const uint8_t* src_bitmap =
        static_cast<const uint8_t*>(column_vector->GetValidRawData());
    AssertInfo(src_bitmap,
               "GetValidRawData() returned null, ColumnVector validity data "
               "should always be initialized");
    // Process 8 bits at a time for better performance
    size_t full_bytes = column_data_size / 8;
    size_t remainder = column_data_size % 8;
    size_t idx = 0;
    for (size_t byte_idx = 0; byte_idx < full_bytes; byte_idx++) {
        uint8_t byte_val = src_bitmap[byte_idx];
        (*valid_data)[idx + 0] = (byte_val >> 0) & 1;
        (*valid_data)[idx + 1] = (byte_val >> 1) & 1;
        (*valid_data)[idx + 2] = (byte_val >> 2) & 1;
        (*valid_data)[idx + 3] = (byte_val >> 3) & 1;
        (*valid_data)[idx + 4] = (byte_val >> 4) & 1;
        (*valid_data)[idx + 5] = (byte_val >> 5) & 1;
        (*valid_data)[idx + 6] = (byte_val >> 6) & 1;
        (*valid_data)[idx + 7] = (byte_val >> 7) & 1;
        idx += 8;
    }
    // Handle remaining bits
    if (remainder > 0) {
        uint8_t byte_val = src_bitmap[full_bytes];
        for (size_t bit = 0; bit < remainder; bit++) {
            (*valid_data)[idx++] = (byte_val >> bit) & 1;
        }
    }

    switch (column_vector->type()) {
        case DataType::BOOL: {
            auto bool_data = data_array.mutable_scalars()->mutable_bool_data();
            fillTypedDataArray<bool>(column_raw_data,
                                     column_data_size,
                                     bool_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::INT8: {
            auto int_data = data_array.mutable_scalars()->mutable_int_data();
            fillTypedDataArray<int8_t, int32_t>(
                column_raw_data,
                column_data_size,
                int_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::INT16: {
            auto int_data = data_array.mutable_scalars()->mutable_int_data();
            fillTypedDataArray<int16_t, int32_t>(
                column_raw_data,
                column_data_size,
                int_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::INT32: {
            auto int_data = data_array.mutable_scalars()->mutable_int_data();
            fillTypedDataArray<int32_t>(
                column_raw_data,
                column_data_size,
                int_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::INT64: {
            auto longData = data_array.mutable_scalars()->mutable_long_data();
            fillTypedDataArray<int64_t>(
                column_raw_data,
                column_data_size,
                longData->mutable_data()->mutable_data());
            break;
        }
        case DataType::TIMESTAMPTZ: {
            auto timestamptzData =
                data_array.mutable_scalars()->mutable_timestamptz_data();
            fillTypedDataArray<int64_t>(
                column_raw_data,
                column_data_size,
                timestamptzData->mutable_data()->mutable_data());
            break;
        }
        case DataType::FLOAT: {
            auto float_data =
                data_array.mutable_scalars()->mutable_float_data();
            fillTypedDataArray<float>(
                column_raw_data,
                column_data_size,
                float_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::DOUBLE: {
            auto double_data =
                data_array.mutable_scalars()->mutable_double_data();
            fillTypedDataArray<double>(
                column_raw_data,
                column_data_size,
                double_data->mutable_data()->mutable_data());
            break;
        }
        case DataType::VARCHAR:
        case DataType::STRING: {
            auto string_data =
                data_array.mutable_scalars()->mutable_string_data();
            fillTypedDataPtrArray<std::string>(
                column_raw_data, column_data_size, string_data->mutable_data());
            break;
        }
        case DataType::ARRAY: {
            auto* arrays = column_vector->RawAsValues<Array>();
            auto* array_data =
                data_array.mutable_scalars()->mutable_array_data();
            for (size_t row = 0; row < column_data_size; ++row) {
                if (column_vector->ValidAt(row)) {
                    arrays[row].output_data(*array_data->mutable_data(row));
                }
            }
            break;
        }
        default: {
            ThrowInfo(
                DataTypeInvalid,
                fmt::format("unsupported data type {}", column_vector->type()));
        }
    }
}

void
ExecPlanNodeVisitor::visit(RetrievePlanNode& node) {
    assert(!retrieve_result_opt_.has_value());
    auto segment =
        dynamic_cast<const segcore::SegmentInternalInterface*>(&segment_);
    AssertInfo(segment, "Support SegmentSmallIndex Only");
    RetrieveResult retrieve_result;
    retrieve_result.total_data_cnt_ = 0;

    auto active_count = segment->get_active_count(timestamp_);
    if (retrieve_candidate_budget_ && active_count == 0) {
        retrieve_result.has_more_result = false;
        retrieve_result.element_level_ =
            dynamic_cast<const plan::ElementFilterBitsNode*>(
                node.plannodes_.get()) != nullptr;
        retrieve_result_opt_ = std::move(retrieve_result);
        return;
    }

    // Get plan
    auto plan = plan::PlanFragment(node.plannodes_);

    // Set query context
    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID,
        segment,
        active_count,
        timestamp_,
        collection_ttl_timestamp_,
        consistency_level_,
        node.plan_options_,
        std::make_shared<milvus::exec::QueryConfig>(),
        nullptr,
        std::unordered_map<std::string,
                           std::shared_ptr<milvus::exec::BaseConfig>>(),
        entity_ttl_physical_time_us_);

    // Pin the sealed published snapshot exactly once for this request.
    query_context->set_read_schema(read_schema_);
    query_context->set_read_snapshot(segment->CaptureReadSnapshot());

    // Set op context to query context
    auto op_context = milvus::OpContext(cancel_token_);
    op_context.runtime_load_priority =
        milvus::proto::common::LoadPriority::HIGH;
    query_context->set_op_context(&op_context);

    // Do task execution
    auto result = ExecuteTask(plan, query_context);
    setupRetrieveResult(
        result, op_context, node, retrieve_result, segment, query_context);
}

void
ExecPlanNodeVisitor::setupRetrieveResult(
    const milvus::RowVectorPtr& result,
    const OpContext& op_context,
    const RetrievePlanNode& node,
    RetrieveResult& tmp_retrieve_result,
    const segcore::SegmentInternalInterface* segment,
    std::shared_ptr<milvus::exec::QueryContext> query_context) {
    // Preserve element mode even when execution produces no rows.
    tmp_retrieve_result.element_level_ =
        dynamic_cast<const plan::ElementFilterBitsNode*>(
            node.plannodes_.get()) != nullptr;
    if (result == nullptr) {
        // Return empty field_data arrays with correct schema (0 rows, N columns)
        // to ensure result structure matches the expected output type.
        auto output_type = node.plannodes_->output_type();
        if (output_type && output_type->column_count() > 0) {
            auto column_count = output_type->column_count();
            tmp_retrieve_result.field_data_.resize(column_count);
            for (size_t i = 0; i < column_count; i++) {
                DataArray data_array;
                auto col_type = output_type->column_type(i);
                milvus::segcore::CreateScalarDataArray(
                    data_array,
                    0,
                    col_type,
                    output_type->column_element_type(i),
                    false);
                tmp_retrieve_result.field_data_[i] = std::move(data_array);
            }
        }
        tmp_retrieve_result.has_more_result = false;
        retrieve_result_opt_ = std::move(tmp_retrieve_result);
        return;
    }
    AssertInfo(!result->childrens().empty(),
               "Result row vector must have at least one column");
    auto first_column =
        std::dynamic_pointer_cast<ColumnVector>(result->child(0));
    AssertInfo(first_column,
               "children inside row vector must be of column vector for now");
    tmp_retrieve_result.total_data_cnt_ = first_column->size();
    if (first_column->IsBitmap()) {
        BitsetTypeView view(first_column->GetRawData(), first_column->size());
        if (query_context->bitset_is_element_level()) {
            // Element-level query: bitset is element-level, need to convert to (doc_id, element_index)
            tmp_retrieve_result.element_level_ = true;
            tracer::AutoSpan _(
                "Element Level Find", tracer::GetRootSpan(), true);
            auto struct_element_offsets =
                query_context->get_struct_element_offsets();
            auto [doc_offsets, element_indices, has_more] =
                segment->find_first_n_element(retrieve_candidate_budget_
                                                  ? segcore::Unlimited
                                                  : node.limit_,
                                              view,
                                              struct_element_offsets.get(),
                                              node.query_iterator_cursor_);
            tmp_retrieve_result.result_offsets_ = std::move(doc_offsets);
            tmp_retrieve_result.element_indices_ = std::move(element_indices);
            tmp_retrieve_result.has_more_result = has_more;
        } else {
            tracer::AutoSpan _("Find Limit Pk", tracer::GetRootSpan());
            auto limit = node.limit_;
            if (retrieve_candidate_budget_) {
                // Candidate extraction stays complete; Grep applies its soft
                // scan threshold after optional index filtering.
                const auto reserved_rows = view.size() - view.count();
                limit = segcore::Unlimited;
                if (reserved_rows >
                    static_cast<uint64_t>(*retrieve_candidate_budget_) /
                        sizeof(int64_t)) {
                    ThrowInfo(InvalidParameter,
                              "grep candidate offsets exceed the retrieve byte "
                              "budget "
                              "(limit={} bytes); add a more selective filter",
                              *retrieve_candidate_budget_);
                }
            }
            auto results_pair = segment->find_first_n(limit, view);
            tmp_retrieve_result.result_offsets_ = std::move(results_pair.first);
            tmp_retrieve_result.has_more_result = results_pair.second;
        }
        retrieve_result_opt_ = std::move(tmp_retrieve_result);
    } else {
        // load data in the result vector into retrieve_result
        tracer::AutoSpan _("Load Column Data", tracer::GetRootSpan());
        auto column_count = result->childrens().size();
        tmp_retrieve_result.field_data_.resize(column_count);
        for (auto i = 0; i < column_count; i++) {
            auto column_vec =
                std::dynamic_pointer_cast<ColumnVector>(result->child(i));
            AssertInfo(
                column_vec,
                "children inside row vector must be of column vector for now");
            DataArray data_array;
            // Always allocate valid_data to ensure proper null handling
            // The actual validity values will be copied from ColumnVector
            // in fillDataArrayFromColumnVector
            milvus::segcore::CreateScalarDataArray(data_array,
                                                   column_vec->size(),
                                                   column_vec->type(),
                                                   column_vec->element_type(),
                                                   true);
            fillDataArrayFromColumnVector(column_vec, data_array);
            tmp_retrieve_result.field_data_[i] = std::move(data_array);
        }
        retrieve_result_opt_ = std::move(tmp_retrieve_result);
    }
    retrieve_result_opt_->retrieve_storage_cost_.scanned_remote_bytes =
        op_context.storage_usage.scanned_cold_bytes.load();
    retrieve_result_opt_->retrieve_storage_cost_.scanned_total_bytes =
        op_context.storage_usage.scanned_total_bytes.load();
}

void
ExecPlanNodeVisitor::visit(VectorPlanNode& node) {
    assert(!search_result_opt_.has_value());
    auto segment =
        dynamic_cast<const segcore::SegmentInternalInterface*>(&segment_);
    AssertInfo(segment, "support SegmentSmallIndex Only");

    auto active_count = segment->get_active_count(timestamp_);

    // Keep the features of this scan separate from other segments that
    // execute the same plan. A batched scan can serve different requests.
    auto options = node.plan_options_;
    if (options.feature_recorder) {
        options.feature_recorder = std::make_shared<FeatureRecorder>();
    }
    // Handle filter-only mode: execute only the filter and return valid_count
    if (filter_only_) {
        SearchResult filter_only_result;
        filter_only_result.total_nq_ =
            (placeholder_group_ != nullptr && !placeholder_group_->empty())
                ? placeholder_group_->at(0).num_of_queries_
                : 0;
        filter_only_result.unity_topK_ = 0;
        filter_only_result.total_data_cnt_ = 0;

        if (active_count == 0) {
            filter_only_result.valid_count_ = 0;
            search_result_opt_ = std::move(filter_only_result);
            return;
        }

        auto filter_only_plan =
            ProtoParser::ExtractFilterOnlyPlan(node.plannodes_);

        int64_t valid_count = active_count;
        if (filter_only_plan == nullptr) {
            // Unsupported plan structure (e.g. no extractable pre-filter
            // subtree). Degrade gracefully: assume all active rows pass
            // the filter so the optimizer stays on the conservative side.
            LOG_DEBUG(
                "ExtractFilterOnlyPlan returned nullptr, degrading to "
                "valid_count = active_count ({})",
                active_count);
        } else {
            auto plan_fragment = plan::PlanFragment(filter_only_plan);
            auto query_context = std::make_shared<milvus::exec::QueryContext>(
                DEAFULT_QUERY_ID,
                segment,
                active_count,
                timestamp_,
                collection_ttl_timestamp_,
                consistency_level_,
                options,
                std::make_shared<milvus::exec::QueryConfig>(),
                nullptr,
                std::unordered_map<std::string,
                                   std::shared_ptr<milvus::exec::BaseConfig>>(),
                entity_ttl_physical_time_us_);

            // Pin the sealed published snapshot exactly once for this request.
            query_context->set_read_schema(read_schema_);
            query_context->set_read_snapshot(segment->CaptureReadSnapshot());

            if (enable_expr_cache_) {
                query_context->set_enable_expr_cache(true);
                query_context->set_enable_sub_expr_cache_write(false);
            }

            auto op_context = milvus::OpContext(cancel_token_);
            op_context.runtime_load_priority =
                milvus::kUrgentRuntimeLoadPriority;
            op_context.trace_span = trace_span_;
            query_context->set_op_context(&op_context);

            auto result = ExecuteTask(plan_fragment, query_context);

            if (result != nullptr && !result->childrens().empty()) {
                auto col_vec = std::dynamic_pointer_cast<ColumnVector>(
                    result->childrens()[0]);
                if (col_vec != nullptr) {
                    BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
                    // Bitset convention: bit=1 means the row is filtered OUT
                    // (excluded). So valid rows = total active rows minus the
                    // set bits.  Do NOT invert this subtraction.
                    valid_count = active_count - view.count();
                }
            }
        }
        LOG_DEBUG("filter only result validCount: {}, activeCount: {}",
                  valid_count,
                  active_count);
        if (options.feature_recorder) {
            filter_only_result.scan_feature_bits_ =
                options.feature_recorder->Bits();
            node.plan_options_.feature_recorder->Merge(
                filter_only_result.scan_feature_bits_);
        }
        filter_only_result.valid_count_ = valid_count;
        search_result_opt_ = std::move(filter_only_result);
        return;
    }

    // PreExecute: skip all calculation
    if (active_count == 0) {
        const auto& placeholder = placeholder_group_->at(0);
        search_result_opt_ = empty_search_result(placeholder.num_of_queries_,
                                                 placeholder.element_level_);
        return;
    }

    // Pre-FilterBitsNode zero-I/O short-circuit when cluster routing confirms
    // every query in this batch has zero candidate clusters on this sealed segment.
    if (cluster_hints_ && placeholder_group_ && !placeholder_group_->empty()) {
        const auto& placeholder = placeholder_group_->at(0);
        const auto& si = node.search_info_;
        const auto nq = placeholder.num_of_queries_;
        const auto field_id = si.field_id_;
        if (segment->type() == SegmentType::Sealed &&
            !placeholder.element_level_ && !si.has_group_by() &&
            !si.iterative_filter_execution &&
            !si.iterator_v2_info_.has_value() &&
            !milvus::exec::UseVectorIterator(si) &&
            !si.search_params_.contains("radius") && !si.metric_type_.empty() &&
            segment->get_row_count() == cluster_hints_->expected_rows &&
            cluster_hints_->Valid(
                cluster_hints_->expected_rows, field_id.get(), nq)) {
            const auto& field_meta =
                segment->get_schema_snapshot()->operator[](field_id);
            if (IsDenseFloatVectorDataType(field_meta.get_data_type())) {
                const bool all_empty =
                    std::all_of(cluster_hints_->queries.begin(),
                                cluster_hints_->queries.end(),
                                [](const auto& q) {
                                    return q.has_value() && q->clusters.empty();
                                });
                if (all_empty) {
                    // Verify the sealed segment's vector index on field_id is a supported
                    // CPU ANN index (never FLAT / INDEX_FAISS_IDMAP or unsupported GPU index).
                    // If the segment reports an index whose reader cannot be inspected here,
                    // defer safely to the leaf operator.
                    bool index_eligible = true;
                    bool saw_vector_reg = false;
                    for (const auto& reg :
                         segment->IndexRegistrations(field_id)) {
                        if (reg.kind != segcore::IndexKind::Vector) {
                            continue;
                        }
                        saw_vector_reg = true;
                        milvus::OpContext op_ctx(cancel_token_);
                        auto index_reader =
                            segment->CreateIndexReader(&op_ctx, reg.key);
                        const auto* vec_reader =
                            dynamic_cast<const index::IVectorReader*>(
                                index_reader.get());
                        if (vec_reader == nullptr ||
                            !IsClusterSupportedKnowhereIndexType(
                                vec_reader->KnowhereIndexType())) {
                            index_eligible = false;
                            break;
                        }
                    }
                    if (segment->HasIndex(field_id) && !saw_vector_reg) {
                        index_eligible = false;
                    }
                    if (index_eligible) {
                        milvus::monitor::ObserveClusterLeaf(0, nq, 0);
                        search_result_opt_ =
                            empty_search_result(nq, placeholder.element_level_);
                        search_result_opt_->read_snapshot_ =
                            segment->CaptureReadSnapshot();
                        return;
                    }
                }
            }
        }
    }

    // Construct plan fragment
    auto plan = plan::PlanFragment(node.plannodes_);

    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID,
        segment,
        active_count,
        timestamp_,
        collection_ttl_timestamp_,
        consistency_level_,
        options,
        std::make_shared<milvus::exec::QueryConfig>(),
        nullptr,
        std::unordered_map<std::string,
                           std::shared_ptr<milvus::exec::BaseConfig>>(),
        entity_ttl_physical_time_us_);

    // Pin the sealed published snapshot exactly once for this request.
    query_context->set_read_schema(read_schema_);
    query_context->set_read_snapshot(segment->CaptureReadSnapshot());

    auto search_info = node.search_info_;
    search_info.cluster_search_hints = cluster_hints_;
    query_context->set_search_info(search_info, trace_ctx_);
    query_context->set_placeholder_group(placeholder_group_);
    if (enable_expr_cache_) {
        query_context->set_enable_expr_cache(true);
        query_context->set_enable_sub_expr_cache_write(false);
    }

    // Set op context to query context
    auto op_context = milvus::OpContext(cancel_token_);
    op_context.runtime_load_priority = milvus::kUrgentRuntimeLoadPriority;
    op_context.trace_span = trace_span_;
    query_context->set_op_context(&op_context);

    // Do plan fragment task work
    auto result = ExecuteTask(plan, query_context);

    // Store result
    search_result_opt_ = std::move(query_context->get_search_result());
    if (options.feature_recorder) {
        search_result_opt_->scan_feature_bits_ =
            options.feature_recorder->Bits();
        node.plan_options_.feature_recorder->Merge(
            search_result_opt_->scan_feature_bits_);
    }
    search_result_opt_->read_snapshot_ = query_context->get_read_snapshot();
    search_result_opt_->search_storage_cost_.scanned_remote_bytes =
        op_context.storage_usage.scanned_cold_bytes.load();
    search_result_opt_->search_storage_cost_.scanned_total_bytes =
        op_context.storage_usage.scanned_total_bytes.load();
}

}  // namespace milvus::query
