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
#include "common/RangeSearchHelper.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/Utils.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "futures/Executor.h"
#include "futures/Future.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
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
    CompositeGroupKey group_key;
};

struct GroupByColumnMeta {
    FieldId field_id;
    std::string field_name;
    DataType resolved_type;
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
    for (auto& field_data : *result_data.mutable_group_by_field_values()) {
        milvus::SyncFieldDataRowValidData(&field_data);
    }
    if (result_data.has_group_by_field_value()) {
        milvus::SyncFieldDataRowValidData(
            result_data.mutable_group_by_field_value());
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

DataType
ResolveGroupByColumnType(DataType field_type,
                         const std::optional<DataType>& json_type) {
    switch (field_type) {
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
        case DataType::BOOL:
        case DataType::VARCHAR:
            return field_type;
        case DataType::JSON: {
            if (!json_type.has_value()) {
                return DataType::VARCHAR;
            }
            switch (json_type.value()) {
                case DataType::BOOL:
                case DataType::INT8:
                case DataType::INT16:
                case DataType::INT32:
                case DataType::INT64:
                case DataType::VARCHAR:
                    return json_type.value();
                default:
                    ThrowInfo(ErrorCode::Unsupported,
                              "unsupported json_type {} for group-by segment "
                              "iterator",
                              json_type.value());
            }
        }
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "unsupported data type {} for group-by segment iterator",
                      field_type);
    }
}

void
InitTypedGroupByScalar(milvus::proto::schema::FieldData* field_data,
                       DataType dt) {
    auto* scalars = field_data->mutable_scalars();
    switch (dt) {
        case DataType::BOOL:
            scalars->mutable_bool_data();
            break;
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
            scalars->mutable_int_data();
            break;
        case DataType::INT64:
            scalars->mutable_long_data();
            break;
        case DataType::TIMESTAMPTZ:
            scalars->mutable_timestamptz_data();
            break;
        case DataType::VARCHAR:
            scalars->mutable_string_data();
            break;
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "unsupported resolved group-by data type {}",
                      dt);
    }
}

void
AppendGroupByColumns(const std::vector<GroupByColumnMeta>& columns,
                     const std::vector<CandidateHit>& hits,
                     milvus::proto::schema::SearchResultData* result_data) {
    const int n = static_cast<int>(hits.size());
    for (size_t col = 0; col < columns.size(); ++col) {
        const auto& meta = columns[col];
        auto* field_data = result_data->add_group_by_field_values();
        field_data->set_field_id(meta.field_id.get());
        field_data->set_field_name(meta.field_name);
        field_data->set_type(
            static_cast<milvus::proto::schema::DataType>(meta.resolved_type));
        InitTypedGroupByScalar(field_data, meta.resolved_type);
        if (n == 0) {
            continue;
        }
        auto* valid_data = milvus::MutableFieldDataRowValidData(field_data);
        valid_data->Reserve(n);
        switch (meta.resolved_type) {
            case DataType::BOOL: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_bool_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(false);
                    } else {
                        valid_data->Add(true);
                        data->Add(std::get<bool>(val.value()));
                    }
                }
                break;
            }
            case DataType::INT8: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_int_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(0);
                    } else {
                        valid_data->Add(true);
                        data->Add(static_cast<int32_t>(
                            std::get<int8_t>(val.value())));
                    }
                }
                break;
            }
            case DataType::INT16: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_int_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(0);
                    } else {
                        valid_data->Add(true);
                        data->Add(static_cast<int32_t>(
                            std::get<int16_t>(val.value())));
                    }
                }
                break;
            }
            case DataType::INT32: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_int_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(0);
                    } else {
                        valid_data->Add(true);
                        data->Add(std::get<int32_t>(val.value()));
                    }
                }
                break;
            }
            case DataType::INT64: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_long_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(0);
                    } else {
                        valid_data->Add(true);
                        data->Add(std::get<int64_t>(val.value()));
                    }
                }
                break;
            }
            case DataType::TIMESTAMPTZ: {
                auto* data = field_data->mutable_scalars()
                                 ->mutable_timestamptz_data()
                                 ->mutable_data();
                data->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        data->Add(0);
                    } else {
                        valid_data->Add(true);
                        data->Add(std::get<int64_t>(val.value()));
                    }
                }
                break;
            }
            case DataType::VARCHAR: {
                auto* str_data =
                    field_data->mutable_scalars()->mutable_string_data();
                str_data->mutable_data()->Reserve(n);
                for (const auto& h : hits) {
                    const auto& val = h.group_key[col];
                    if (!val.has_value() ||
                        std::holds_alternative<std::monostate>(val.value())) {
                        valid_data->Add(false);
                        str_data->add_data("");
                    } else {
                        valid_data->Add(true);
                        str_data->add_data(std::get<std::string>(val.value()));
                    }
                }
                break;
            }
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported resolved group-by data type {}",
                          meta.resolved_type);
        }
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
        const bool is_group_by = search_info.has_group_by();
        const auto radius_opt =
            index::GetValueFromConfig<float>(search_info.search_params_, RADIUS);
        const auto range_filter_opt = index::GetValueFromConfig<float>(
            search_info.search_params_, RANGE_FILTER);
        if (range_filter_opt.has_value() && !radius_opt.has_value()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator requires radius when range_filter is "
                      "set");
        }
        const bool is_range_search = radius_opt.has_value();
        const bool is_iterative_filter = search_info.iterative_filter_execution;
        if (search_info.iterator_v2_info_.has_value() ||
            search_info.global_refine_enable_ ||
            search_info.search_topk_ratio_ != 0.0f ||
            search_info.refine_topk_ratio_ != 0.0f ||
            search_info.element_level() || search_info.topk_ <= 0 ||
            (is_group_by && is_range_search) ||
            (is_group_by && is_iterative_filter) ||
            (is_range_search && is_iterative_filter)) {
            ThrowInfo(ErrorCode::Unsupported,
                      "segment iterator does not support this search mode");
        }

        int64_t kept_group_size = 1;
        std::vector<GroupByColumnMeta> group_by_columns;
        bool retain_iterator_order = false;
        float range_search_level = 0.01f;
        expr::TypedExprPtr iterative_filter_expr;
        if (is_group_by) {
            if (std::dynamic_pointer_cast<const plan::SearchGroupByNode>(
                    plan->plan_node_->plannodes_) == nullptr) {
                ThrowInfo(ErrorCode::Unsupported,
                          "group-by segment iterator requires "
                          "SearchGroupByNode as root");
            }
            kept_group_size = std::max<int64_t>(1, search_info.KeptGroupSize());
            if (search_info.strict_group_size_ && kept_group_size > 1) {
                ThrowInfo(ErrorCode::Unsupported,
                          "group-by segment iterator does not support "
                          "strict_group_size with group_size > 1");
            }
            group_by_columns.reserve(search_info.group_by_field_ids_.size());
            for (const auto& gb_fid : search_info.group_by_field_ids_) {
                const auto& gb_meta = plan->schema_->operator[](gb_fid);
                group_by_columns.push_back(GroupByColumnMeta{
                    gb_fid,
                    gb_meta.get_name().get(),
                    ResolveGroupByColumnType(gb_meta.get_data_type(),
                                             search_info.json_type_),
                });
            }
        } else if (is_iterative_filter) {
            auto iter_filter_node =
                std::dynamic_pointer_cast<const plan::IterativeFilterNode>(
                    plan->plan_node_->plannodes_);
            if (iter_filter_node == nullptr ||
                iter_filter_node->filter() == nullptr ||
                iter_filter_node->sources().size() != 1 ||
                std::dynamic_pointer_cast<const plan::VectorSearchNode>(
                    iter_filter_node->sources()[0]) == nullptr) {
                ThrowInfo(ErrorCode::Unsupported,
                          "iterative-filter segment iterator requires "
                          "doc-level IterativeFilterNode over "
                          "VectorSearchNode");
            }
            iterative_filter_expr = iter_filter_node->filter();
        } else {
            if (std::dynamic_pointer_cast<const plan::VectorSearchNode>(
                    plan->plan_node_->plannodes_) == nullptr) {
                ThrowInfo(ErrorCode::Unsupported,
                          "segment iterator requires VectorSearchNode as root");
            }
            if (is_range_search) {
                if (range_filter_opt.has_value()) {
                    CheckRangeSearchParam(*radius_opt,
                                          *range_filter_opt,
                                          search_info.metric_type_);
                }
                retain_iterator_order =
                    index::GetValueFromConfig<bool>(search_info.search_params_,
                                                    PAGE_RETAIN_ORDER)
                        .value_or(false);
                range_search_level = std::clamp(
                    index::GetValueFromConfig<float>(
                        search_info.search_params_, "range_search_level")
                        .value_or(0.01f),
                    0.0f,
                    0.5f);
            }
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

        int64_t max_hits = full_topk;
        if (is_group_by && kept_group_size > 1) {
            if (max_hits > (int64_t{1} << 62) / kept_group_size) {
                max_hits = int64_t{1} << 62;
            } else {
                max_hits *= kept_group_size;
            }
        }
        const int64_t effective_batch_size = std::min(batch_size, max_hits);
        const bool is_plain_ann_iterator = !is_group_by && !is_range_search &&
                                           !is_iterative_filter &&
                                           scale_factor < 0.0;
        const Mode mode = is_group_by
                              ? Mode::GroupBy
                              : (is_range_search
                                     ? Mode::RangeSearch
                                     : (is_iterative_filter
                                            ? Mode::IterativeFilter
                                            : (is_plain_ann_iterator
                                                   ? Mode::PlainANNIterator
                                                   : Mode::PlainANN)));

        auto iter = std::make_unique<SearchSegmentIterator>(
            mode,
            sealed,
            pk_field_id,
            pk_meta,
            nq,
            query_byte_stride,
            full_topk,
            kept_group_size,
            effective_batch_size,
            scale_factor,
            PositivelyRelated(search_info.metric_type_),
            timestamp,
            search_info,
            plan->plan_node_->plan_options_.expr_use_json_stats,
            std::move(group_by_columns),
            radius_opt.value_or(0.0f),
            range_filter_opt,
            retain_iterator_order,
            range_search_level);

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
        if (is_group_by || is_range_search || is_iterative_filter ||
            is_plain_ann_iterator) {
            iter->iter_op_ctx_ = std::make_unique<OpContext>(
                iter->iter_cancel_source_.getToken());
            iter->iter_op_ctx_->runtime_load_priority =
                milvus::proto::common::LoadPriority::HIGH;
            iter->iter_op_ctx_->trace_span = open_ctx.trace_span;
            DeferLambda([&]() {
                if (iter->iter_op_ctx_ != nullptr) {
                    iter->iter_op_ctx_->trace_span = nullptr;
                }
            });
            folly::CancellationCallback open_cancel_cb(cancel_token, [&]() {
                iter->iter_cancel_source_.requestCancellation();
            });

            if (is_iterative_filter) {
                iter->iter_query_ctx_ = std::make_shared<exec::QueryContext>(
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
                iter->iter_query_ctx_->set_read_schema(plan->schema_);
                iter->iter_query_ctx_->set_read_snapshot(iter->read_snapshot_);
                iter->iter_query_ctx_->set_enable_sub_expr_cache_write(false);
                iter->iter_query_ctx_->set_op_context(iter->iter_op_ctx_.get());
                iter->iter_exec_ctx_ = std::make_unique<exec::ExecContext>(
                    iter->iter_query_ctx_.get());
                std::vector<expr::TypedExprPtr> filters{iterative_filter_expr};
                iter->iter_exprs_ = std::make_unique<exec::ExprSet>(
                    filters,
                    iter->iter_exec_ctx_.get(),
                    /*null_rejecting=*/true);
                for (const auto& expr : iter->iter_exprs_->exprs()) {
                    if (!expr->SupportOffsetInput()) {
                        ThrowInfo(ErrorCode::Unsupported,
                                  "iterative-filter segment iterator requires "
                                  "offset-input expression support");
                    }
                }
            }

            SearchInfo iter_search_info = search_info;
            if (is_plain_ann_iterator) {
                iter_search_info.topk_ = effective_batch_size;
                if (!iter_search_info.search_params_.is_object()) {
                    iter_search_info.search_params_ = nlohmann::json::object();
                }
                iter_search_info.search_params_[knowhere::meta::TOPK] =
                    effective_batch_size;
                const int64_t iter_ef =
                    std::max<int64_t>(effective_batch_size, 32);
                auto cur_ef = index::GetValueFromConfig<int64_t>(
                    iter_search_info.search_params_, index::HNSW_QUERY_EF);
                if (!cur_ef.has_value() || cur_ef.value() > iter_ef) {
                    iter_search_info.search_params_[index::HNSW_QUERY_EF] =
                        iter_ef;
                }
                if (iter_search_info.search_params_.contains(
                        index::DISK_ANN_QUERY_LIST) &&
                    !iter_search_info.search_params_.contains(
                        index::DISK_ANN_SEARCH_LIST_SIZE)) {
                    iter_search_info
                        .search_params_[index::DISK_ANN_SEARCH_LIST_SIZE] =
                        iter_search_info.search_params_.at(
                            index::DISK_ANN_QUERY_LIST);
                }
                auto cur_sl = index::GetValueFromConfig<int64_t>(
                    iter_search_info.search_params_,
                    index::DISK_ANN_SEARCH_LIST_SIZE);
                if (!cur_sl.has_value() || cur_sl.value() > iter_ef) {
                    iter_search_info
                        .search_params_[index::DISK_ANN_SEARCH_LIST_SIZE] =
                        iter_ef;
                }
            }

            auto query_ds = knowhere::GenDataSet(
                nq, vec_meta.get_dim(), iter->query_blob_.data());
            query_ds->SetIsSparse(false);

            auto opened = sealed->OpenIndexedVectorIterators(
                plan,
                iter->read_snapshot_,
                is_plain_ann_iterator ? iter_search_info : search_info,
                query_ds,
                iter->filter_bitset_,
                iter->iter_op_ctx_.get(),
                /*configure_range_search=*/is_range_search);
            iter->used_interim_index_ = opened.used_interim_index;
            iter->index_reader_ = std::move(opened.index_reader);
            for (int64_t q = 0; q < nq; ++q) {
                auto& qs = iter->queries_[static_cast<size_t>(q)];
                qs.iterator = std::move(opened.iterators[static_cast<size_t>(q)]);
                if (is_group_by) {
                    qs.group_map.emplace(static_cast<int>(full_topk),
                                         static_cast<int>(kept_group_size),
                                         /*strict_group_size=*/false,
                                         static_cast<int>(kept_group_size));
                }
                if (qs.iterator == nullptr) {
                    qs.exhausted = true;
                }
            }
            iter->RecordOpenStorageCost(open_ctx);
            iter->open_scanned_remote_bytes_ +=
                iter->iter_op_ctx_->storage_usage.scanned_cold_bytes.exchange(0);
            iter->open_scanned_total_bytes_ +=
                iter->iter_op_ctx_->storage_usage.scanned_total_bytes.exchange(
                    0);
            return iter;
        }
        iter->RecordOpenStorageCost(open_ctx);
        return iter;
    }

    ~SearchSegmentIterator() {
        iter_cancel_source_.requestCancellation();
        for (auto& qs : queries_) {
            ReleaseQueryState(qs);
        }
        queries_.clear();
        index_reader_.reset();
        iter_exprs_.reset();
        iter_exec_ctx_.reset();
        iter_query_ctx_.reset();
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    Next(const folly::CancellationToken& cancel_token,
         const tracer::TraceContext& trace_ctx,
         tracer::SpanPtr span,
         int64_t min_query_index) {
        if (mode_ == Mode::GroupBy) {
            return NextGroupBy(cancel_token, std::move(span), min_query_index);
        }
        if (mode_ == Mode::RangeSearch) {
            return NextRangeSearch(
                cancel_token, std::move(span), min_query_index);
        }
        if (mode_ == Mode::IterativeFilter) {
            return NextIterativeFilter(
                cancel_token, std::move(span), min_query_index);
        }
        if (mode_ == Mode::PlainANNIterator) {
            return NextPlainANNIterator(
                cancel_token, std::move(span), min_query_index);
        }
        return NextPlainANN(
            cancel_token, trace_ctx, std::move(span), min_query_index);
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    NextPlainANN(const folly::CancellationToken& cancel_token,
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

    std::unique_ptr<CSearchSegmentIteratorChunk>
    NextGroupBy(const folly::CancellationToken& cancel_token,
                tracer::SpanPtr span,
                int64_t min_query_index) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));
        chunk->used_interim_index = used_interim_index_;

        AdvancePastSkippedQueries(min_query_index);

        if (cur_q_ >= nq_) {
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
        folly::CancellationCallback next_cancel_cb(cancel_token, [&]() {
            iter_cancel_source_.requestCancellation();
        });
        if (iter_op_ctx_ != nullptr) {
            iter_op_ctx_->trace_span = span;
        }
        DeferLambda([&]() {
            if (iter_op_ctx_ != nullptr) {
                iter_op_ctx_->trace_span = nullptr;
            }
        });
        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        pull_ctx.trace_span = span;

        // Construct MultiFieldDataGetter per pull so SealedDataGetter's
        // OpContext pointer stays valid and chunk pins release between pulls.
        exec::MultiFieldDataGetter data_getter(&pull_ctx,
                                               *segment_,
                                               search_info_.group_by_field_ids_,
                                               search_info_.json_path_,
                                               search_info_.json_type_,
                                               search_info_.strict_cast_,
                                               read_snapshot_.get(),
                                               use_json_stats_);

        int64_t pulled_count = 0;
        int64_t emit_q = -1;
        std::vector<CandidateHit> accepted;
        accepted.reserve(static_cast<size_t>(batch_size_));
        CompositeGroupKey scratch_key;

        while (cur_q_ < nq_) {
            auto& qs = queries_[static_cast<size_t>(cur_q_)];
            if (qs.exhausted || qs.iterator == nullptr ||
                !qs.group_map.has_value() || qs.group_map->IsGroupResEnough()) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }

            accepted.clear();
            while (static_cast<int64_t>(accepted.size()) < batch_size_ &&
                   !qs.group_map->IsGroupResEnough()) {
                CheckCancellation(&pull_ctx,
                                  segment_->get_segment_id(),
                                  "SearchSegmentIteratorNextGroupBy");
                auto has_next = qs.iterator->HasNext();
                if (!has_next.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                              "group-by segment iterator HasNext failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              has_next.what());
                }
                if (!has_next.value()) {
                    qs.exhausted = true;
                    break;
                }
                auto offset_dis_pair = qs.iterator->Next();
                if (!offset_dis_pair.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(offset_dis_pair.error()),
                              "group-by segment iterator Next failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              offset_dis_pair.what());
                }
                ++pulled_count;

                const int64_t row_offset = offset_dis_pair.value().first;
                if (row_offset < 0 || row_offset == INVALID_SEG_OFFSET) {
                    continue;
                }
                const float raw_dis = offset_dis_pair.value().second;
                const float score = positively_related_ ? raw_dis : -raw_dis;

                data_getter.GetInto(row_offset, scratch_key);
                if (qs.group_map->Push(scratch_key)) {
                    accepted.push_back(CandidateHit{score,
                                                    row_offset,
                                                    std::monostate{},
                                                    false,
                                                    std::move(scratch_key)});
                }
            }

            const bool query_done =
                qs.exhausted || qs.group_map->IsGroupResEnough();
            if (query_done) {
                ReleaseQueryState(qs);
                ++cur_q_;
            }
            if (!accepted.empty()) {
                emit_q = query_done ? (cur_q_ - 1) : cur_q_;
                break;
            }
        }

        chunk->pulled_count = pulled_count;
        return FinalizeAcceptedChunk(std::move(chunk),
                                     emit_q,
                                     accepted,
                                     &pull_ctx,
                                     /*with_group_by=*/true);
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    NextRangeSearch(const folly::CancellationToken& cancel_token,
                    tracer::SpanPtr span,
                    int64_t min_query_index) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));
        chunk->used_interim_index = used_interim_index_;

        AdvancePastSkippedQueries(min_query_index);

        if (cur_q_ >= nq_) {
            if (!emitted_any_chunk_) {
                FillEmptyMetadataChunk(chunk.get());
                emitted_any_chunk_ = true;
                return chunk;
            }
            chunk->eof = true;
            return chunk;
        }

        auto read_lease = segment_->AcquireReadLease(cancel_token);
        folly::CancellationCallback next_cancel_cb(cancel_token, [&]() {
            iter_cancel_source_.requestCancellation();
        });
        if (iter_op_ctx_ != nullptr) {
            iter_op_ctx_->trace_span = span;
        }
        DeferLambda([&]() {
            if (iter_op_ctx_ != nullptr) {
                iter_op_ctx_->trace_span = nullptr;
            }
        });
        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        pull_ctx.trace_span = span;

        auto is_first_closer = [&](float d1, float d2) {
            return positively_related_ ? (d1 > d2) : (d1 < d2);
        };
        auto too_close = [&](float dist) {
            return range_filter_.has_value() &&
                   is_first_closer(dist, *range_filter_);
        };
        auto same_or_too_far = [&](float dist) {
            return !is_first_closer(dist, radius_);
        };

        int64_t pulled_count = 0;
        int64_t emit_q = -1;
        std::vector<CandidateHit> accepted;
        accepted.reserve(static_cast<size_t>(batch_size_));

        while (cur_q_ < nq_) {
            auto& qs = queries_[static_cast<size_t>(cur_q_)];
            const int64_t remaining = full_topk_ - qs.emitted;
            if (qs.exhausted || qs.iterator == nullptr || remaining <= 0) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }

            accepted.clear();
            const int64_t want = std::min(batch_size_, remaining);
            while (static_cast<int64_t>(accepted.size()) < want) {
                CheckCancellation(&pull_ctx,
                                  segment_->get_segment_id(),
                                  "SearchSegmentIteratorNextRangeSearch");
                auto has_next = qs.iterator->HasNext();
                if (!has_next.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                              "range-search segment iterator HasNext failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              has_next.what());
                }
                if (!has_next.value()) {
                    qs.exhausted = true;
                    break;
                }
                auto offset_dis_pair = qs.iterator->Next();
                if (!offset_dis_pair.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(offset_dis_pair.error()),
                              "range-search segment iterator Next failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              offset_dis_pair.what());
                }
                ++pulled_count;
                ++qs.num_next;

                const int64_t row_offset = offset_dis_pair.value().first;
                if (row_offset < 0 || row_offset == INVALID_SEG_OFFSET) {
                    continue;
                }
                const float raw_dis = offset_dis_pair.value().second;
                if (too_close(raw_dis)) {
                    continue;
                }
                if (same_or_too_far(raw_dis)) {
                    if (retain_iterator_order_) {
                        qs.exhausted = true;
                        break;
                    }
                    ++qs.consecutive_over_bound;
                    if (qs.consecutive_over_bound >
                        static_cast<size_t>(std::ceil(
                            static_cast<double>(qs.num_next) *
                            static_cast<double>(range_search_level_)))) {
                        qs.exhausted = true;
                        break;
                    }
                    continue;
                }
                qs.consecutive_over_bound = 0;
                const float score = positively_related_ ? raw_dis : -raw_dis;
                accepted.push_back(CandidateHit{score,
                                                row_offset,
                                                std::monostate{},
                                                false,
                                                {}});
            }

            qs.emitted += static_cast<int64_t>(accepted.size());
            const bool query_done = qs.exhausted || qs.emitted >= full_topk_;
            if (query_done) {
                ReleaseQueryState(qs);
                ++cur_q_;
            }
            if (!accepted.empty()) {
                emit_q = query_done ? (cur_q_ - 1) : cur_q_;
                break;
            }
        }

        chunk->pulled_count = pulled_count;
        return FinalizeAcceptedChunk(std::move(chunk),
                                     emit_q,
                                     accepted,
                                     &pull_ctx,
                                     /*with_group_by=*/false);
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    NextIterativeFilter(const folly::CancellationToken& cancel_token,
                        tracer::SpanPtr span,
                        int64_t min_query_index) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));
        chunk->used_interim_index = used_interim_index_;

        AdvancePastSkippedQueries(min_query_index);

        if (cur_q_ >= nq_) {
            if (!emitted_any_chunk_) {
                FillEmptyMetadataChunk(chunk.get());
                emitted_any_chunk_ = true;
                return chunk;
            }
            chunk->eof = true;
            return chunk;
        }

        auto read_lease = segment_->AcquireReadLease(cancel_token);
        folly::CancellationCallback next_cancel_cb(cancel_token, [&]() {
            iter_cancel_source_.requestCancellation();
        });
        if (iter_op_ctx_ != nullptr) {
            iter_op_ctx_->trace_span = span;
        }
        DeferLambda([&]() {
            if (iter_op_ctx_ != nullptr) {
                iter_op_ctx_->trace_span = nullptr;
            }
        });
        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        pull_ctx.trace_span = span;

        int64_t pulled_count = 0;
        int64_t emit_q = -1;
        std::vector<CandidateHit> accepted;
        accepted.reserve(static_cast<size_t>(batch_size_));
        FixedVector<int32_t> offsets;
        FixedVector<float> distances;
        std::vector<VectorPtr> eval_results;

        while (cur_q_ < nq_) {
            auto& qs = queries_[static_cast<size_t>(cur_q_)];
            const int64_t remaining = full_topk_ - qs.emitted;
            if (qs.exhausted || qs.iterator == nullptr || remaining <= 0) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }

            accepted.clear();
            const int64_t want = std::min(batch_size_, remaining);
            exec::EvalCtx eval_ctx(iter_exec_ctx_.get());
            while (static_cast<int64_t>(accepted.size()) < want &&
                   !qs.exhausted) {
                offsets.clear();
                distances.clear();
                const int64_t probe_limit =
                    want - static_cast<int64_t>(accepted.size());
                offsets.reserve(static_cast<size_t>(probe_limit));
                distances.reserve(static_cast<size_t>(probe_limit));
                while (static_cast<int64_t>(offsets.size()) < probe_limit) {
                    CheckCancellation(&pull_ctx,
                                      segment_->get_segment_id(),
                                      "SearchSegmentIteratorNextIterativeFilter");
                    auto has_next = qs.iterator->HasNext();
                    if (!has_next.has_value()) {
                        ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                                  "iterative-filter segment iterator HasNext "
                                  "failed on segment {}: {}",
                                  segment_->get_segment_id(),
                                  has_next.what());
                    }
                    if (!has_next.value()) {
                        qs.exhausted = true;
                        break;
                    }
                    auto offset_dis_pair = qs.iterator->Next();
                    if (!offset_dis_pair.has_value()) {
                        ThrowInfo(
                            KnowhereStatusToErrorCode(offset_dis_pair.error()),
                            "iterative-filter segment iterator Next failed on "
                            "segment {}: {}",
                            segment_->get_segment_id(),
                            offset_dis_pair.what());
                    }
                    ++pulled_count;

                    const int64_t row_offset = offset_dis_pair.value().first;
                    if (row_offset < 0 || row_offset == INVALID_SEG_OFFSET) {
                        continue;
                    }
                    offsets.emplace_back(static_cast<int32_t>(row_offset));
                    distances.emplace_back(offset_dis_pair.value().second);
                }
                if (offsets.empty()) {
                    break;
                }

                eval_ctx.set_offset_input(&offsets);
                eval_results.clear();
                iter_exprs_->Eval(0, 1, true, eval_ctx, eval_results);
                AssertInfo(eval_results.size() == 1 &&
                               eval_results[0] != nullptr,
                           "iterative-filter segment iterator expr eval "
                           "returned empty result");
                auto col_vec =
                    std::dynamic_pointer_cast<ColumnVector>(eval_results[0]);
                AssertInfo(col_vec != nullptr,
                           "iterative-filter segment iterator expr eval "
                           "result is not ColumnVector");
                const auto col_vec_size = col_vec->size();
                AssertInfo(col_vec_size == offsets.size(),
                           "iterative-filter segment iterator bitset size {} "
                           "!= offsets size {}",
                           col_vec_size,
                           offsets.size());
                TargetBitmapView bitsetview(col_vec->GetRawData(),
                                            col_vec_size);
                // Fold UNKNOWN into FALSE explicitly (data &= valid) to match
                // PhyIterativeFilterNode's null-rejecting semantics.
                TargetBitmapView validview(col_vec->GetValidRawData(),
                                           col_vec_size);
                bitsetview.inplace_and(validview, col_vec_size);

                for (size_t i = 0; i < offsets.size(); ++i) {
                    if (bitsetview[i]) {
                        const float score = positively_related_
                                                ? distances[i]
                                                : -distances[i];
                        accepted.push_back(CandidateHit{
                            score,
                            static_cast<int64_t>(offsets[i]),
                            std::monostate{},
                            false,
                            {}});
                        if (static_cast<int64_t>(accepted.size()) >= want) {
                            break;
                        }
                    }
                }
            }

            qs.emitted += static_cast<int64_t>(accepted.size());
            const bool query_done = qs.exhausted || qs.emitted >= full_topk_;
            if (query_done) {
                ReleaseQueryState(qs);
                ++cur_q_;
            }
            if (!accepted.empty()) {
                emit_q = query_done ? (cur_q_ - 1) : cur_q_;
                break;
            }
        }

        chunk->pulled_count = pulled_count;
        return FinalizeAcceptedChunk(std::move(chunk),
                                     emit_q,
                                     accepted,
                                     &pull_ctx,
                                     /*with_group_by=*/false);
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    NextPlainANNIterator(const folly::CancellationToken& cancel_token,
                         tracer::SpanPtr span,
                         int64_t min_query_index) {
        auto chunk = std::make_unique<CSearchSegmentIteratorChunk>();
        std::memset(chunk.get(), 0, sizeof(CSearchSegmentIteratorChunk));
        chunk->used_interim_index = used_interim_index_;

        AdvancePastSkippedQueries(min_query_index);

        if (cur_q_ >= nq_) {
            if (!emitted_any_chunk_) {
                FillEmptyMetadataChunk(chunk.get());
                emitted_any_chunk_ = true;
                return chunk;
            }
            chunk->eof = true;
            return chunk;
        }

        auto read_lease = segment_->AcquireReadLease(cancel_token);
        folly::CancellationCallback next_cancel_cb(cancel_token, [&]() {
            iter_cancel_source_.requestCancellation();
        });
        if (iter_op_ctx_ != nullptr) {
            iter_op_ctx_->trace_span = span;
        }
        DeferLambda([&]() {
            if (iter_op_ctx_ != nullptr) {
                iter_op_ctx_->trace_span = nullptr;
            }
        });
        OpContext pull_ctx(cancel_token);
        pull_ctx.runtime_load_priority =
            milvus::proto::common::LoadPriority::HIGH;
        pull_ctx.trace_span = span;

        int64_t pulled_count = 0;
        int64_t emit_q = -1;
        std::vector<CandidateHit> accepted;
        accepted.reserve(static_cast<size_t>(batch_size_));

        while (cur_q_ < nq_) {
            auto& qs = queries_[static_cast<size_t>(cur_q_)];
            const int64_t remaining = full_topk_ - qs.emitted;
            if (qs.exhausted || qs.iterator == nullptr || remaining <= 0) {
                ReleaseQueryState(qs);
                ++cur_q_;
                continue;
            }

            accepted.clear();
            const int64_t want = std::min(batch_size_, remaining);
            while (static_cast<int64_t>(accepted.size()) < want) {
                CheckCancellation(&pull_ctx,
                                  segment_->get_segment_id(),
                                  "SearchSegmentIteratorNextPlainANNIterator");
                auto has_next = qs.iterator->HasNext();
                if (!has_next.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                              "plain-ann segment iterator HasNext failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              has_next.what());
                }
                if (!has_next.value()) {
                    qs.exhausted = true;
                    break;
                }
                auto offset_dis_pair = qs.iterator->Next();
                if (!offset_dis_pair.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(offset_dis_pair.error()),
                              "plain-ann segment iterator Next failed on "
                              "segment {}: {}",
                              segment_->get_segment_id(),
                              offset_dis_pair.what());
                }
                ++pulled_count;

                const int64_t row_offset = offset_dis_pair.value().first;
                if (row_offset < 0 || row_offset == INVALID_SEG_OFFSET) {
                    continue;
                }
                const float raw_dis = offset_dis_pair.value().second;
                const float score = positively_related_ ? raw_dis : -raw_dis;
                accepted.push_back(CandidateHit{score,
                                                row_offset,
                                                std::monostate{},
                                                false,
                                                {}});
            }

            qs.emitted += static_cast<int64_t>(accepted.size());
            const bool query_done = qs.exhausted || qs.emitted >= full_topk_;
            if (query_done) {
                ReleaseQueryState(qs);
                ++cur_q_;
            }
            if (!accepted.empty()) {
                emit_q = query_done ? (cur_q_ - 1) : cur_q_;
                break;
            }
        }

        chunk->pulled_count = pulled_count;
        return FinalizeAcceptedChunk(std::move(chunk),
                                     emit_q,
                                     accepted,
                                     &pull_ctx,
                                     /*with_group_by=*/false);
    }

    std::unique_ptr<CSearchSegmentIteratorChunk>
    FinalizeAcceptedChunk(std::unique_ptr<CSearchSegmentIteratorChunk> chunk,
                          int64_t emit_q,
                          std::vector<CandidateHit>& accepted,
                          OpContext* pull_ctx,
                          bool with_group_by) {
        const int64_t iter_remote_bytes =
            iter_op_ctx_ != nullptr
                ? iter_op_ctx_->storage_usage.scanned_cold_bytes.exchange(0)
                : 0;
        const int64_t iter_total_bytes =
            iter_op_ctx_ != nullptr
                ? iter_op_ctx_->storage_usage.scanned_total_bytes.exchange(0)
                : 0;

        if (emit_q < 0 || accepted.empty()) {
            const auto remote_bytes =
                pull_ctx->storage_usage.scanned_cold_bytes.load() +
                iter_remote_bytes;
            const auto total_bytes =
                pull_ctx->storage_usage.scanned_total_bytes.load() +
                iter_total_bytes;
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

        ResolveMissingPks(accepted, pull_ctx);
        std::sort(accepted.begin(), accepted.end(), CompareCandidate);

        const int64_t emit_n = static_cast<int64_t>(accepted.size());
        milvus::proto::schema::SearchResultData result_data;
        result_data.set_num_queries(nq_);
        result_data.set_top_k(full_topk_);
        result_data.mutable_topks()->Reserve(static_cast<int>(nq_));
        for (int64_t q = 0; q < nq_; ++q) {
            result_data.add_topks(q == emit_q ? emit_n : 0);
        }
        result_data.set_primary_field_name(pk_field_meta_.get_name().get());

        auto* ids = result_data.mutable_ids();
        const auto pk_type = pk_field_meta_.get_data_type();
        if (pk_type == DataType::INT64) {
            auto* int_ids = ids->mutable_int_id()->mutable_data();
            int_ids->Reserve(static_cast<int>(emit_n));
            for (const auto& h : accepted) {
                int_ids->Add(std::get<int64_t>(h.pk));
            }
        } else {
            auto* str_id = ids->mutable_str_id();
            str_id->mutable_data()->Reserve(static_cast<int>(emit_n));
            for (const auto& h : accepted) {
                str_id->add_data(std::get<std::string>(h.pk));
            }
        }

        auto* scores = result_data.mutable_scores();
        scores->Reserve(static_cast<int>(emit_n));
        for (const auto& h : accepted) {
            scores->Add(h.score);
        }

        if (with_group_by) {
            AppendGroupByColumns(group_by_columns_, accepted, &result_data);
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
                tmp_res.seg_offsets_[static_cast<size_t>(i)] =
                    accepted[static_cast<size_t>(i)].offset;
                tmp_res.distances_[static_cast<size_t>(i)] =
                    accepted[static_cast<size_t>(i)].score;
            }
            static_cast<const SegmentInternalInterface*>(segment_)
                ->FillTargetEntry(output_plan_.get(), tmp_res, pull_ctx);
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
            pull_ctx->storage_usage.scanned_cold_bytes.load() +
            iter_remote_bytes + fill_remote_bytes;
        chunk->scanned_total_bytes +=
            pull_ctx->storage_usage.scanned_total_bytes.load() +
            iter_total_bytes + fill_total_bytes;

        SerializeSearchResultData(result_data, &chunk->proto);
        return chunk;
    }

    enum class Mode {
        PlainANN,
        PlainANNIterator,
        GroupBy,
        RangeSearch,
        IterativeFilter,
    };

    SearchSegmentIterator(Mode mode,
                          const ChunkedSegmentSealedImpl* segment,
                          FieldId pk_field_id,
                          const FieldMeta& pk_field_meta,
                          int64_t nq,
                          size_t query_byte_stride,
                          int64_t full_topk,
                          int64_t kept_group_size,
                          int64_t batch_size,
                          double scale_factor,
                          bool positively_related,
                          Timestamp timestamp,
                          SearchInfo search_info,
                          bool use_json_stats,
                          std::vector<GroupByColumnMeta> group_by_columns,
                          float radius,
                          std::optional<float> range_filter,
                          bool retain_iterator_order,
                          float range_search_level)
        : mode_(mode),
          segment_(segment),
          pk_field_id_(pk_field_id),
          pk_field_meta_(pk_field_meta),
          nq_(nq),
          query_byte_stride_(query_byte_stride),
          full_topk_(full_topk),
          kept_group_size_(kept_group_size),
          batch_size_(batch_size),
          scale_factor_(scale_factor),
          positively_related_(positively_related),
          timestamp_(timestamp),
          search_info_(std::move(search_info)),
          use_json_stats_(use_json_stats),
          group_by_columns_(std::move(group_by_columns)),
          radius_(radius),
          range_filter_(range_filter),
          retain_iterator_order_(retain_iterator_order),
          range_search_level_(range_search_level),
          queries_(static_cast<size_t>(nq)) {
    }

 private:
    struct QueryState {
        int64_t cur_k{0};
        int64_t emitted{0};
        size_t num_next{0};
        size_t consecutive_over_bound{0};
        bool exhausted{false};
        bool pending_sorted{false};
        std::unordered_set<int64_t> emitted_offsets;
        std::vector<CandidateHit> pending;
        size_t pending_pos{0};
        knowhere::IndexNode::IteratorPtr iterator;
        std::optional<exec::CompositeGroupByMap> group_map;
    };

    static void
    ReleaseQueryState(QueryState& qs) {
        std::vector<CandidateHit>().swap(qs.pending);
        std::unordered_set<int64_t>().swap(qs.emitted_offsets);
        qs.pending_pos = 0;
        qs.pending_sorted = false;
        qs.iterator.reset();
        qs.group_map.reset();
        qs.exhausted = true;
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
        if (!group_by_columns_.empty()) {
            AppendGroupByColumns(group_by_columns_, {}, &result_data);
        }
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

    Mode mode_;
    const ChunkedSegmentSealedImpl* segment_;
    FieldId pk_field_id_;
    FieldMeta pk_field_meta_;
    int64_t nq_;
    size_t query_byte_stride_;
    int64_t full_topk_;
    int64_t kept_group_size_;
    int64_t batch_size_;
    double scale_factor_;
    bool positively_related_;
    Timestamp timestamp_;
    SearchInfo search_info_;
    bool use_json_stats_{true};
    std::vector<GroupByColumnMeta> group_by_columns_;
    float radius_{0.0f};
    std::optional<float> range_filter_;
    bool retain_iterator_order_{false};
    float range_search_level_{0.01f};

    // Member declaration order enforces reverse-order RAII teardown:
    // queries_ (Knowhere iterators) -> index_reader_ -> iter_exprs_ ->
    // iter_exec_ctx_ -> iter_query_ctx_ -> iter_op_ctx_ ->
    // iter_cancel_source_ -> filter_col_owner_ -> read_snapshot_.
    std::shared_ptr<const SegmentReadSnapshot> read_snapshot_;
    aligned_vector<char> query_blob_;
    ColumnVectorPtr filter_col_owner_;
    BitsetView filter_bitset_;
    std::unique_ptr<query::Plan> output_plan_;
    folly::CancellationSource iter_cancel_source_;
    std::unique_ptr<OpContext> iter_op_ctx_;
    std::shared_ptr<exec::QueryContext> iter_query_ctx_;
    std::unique_ptr<exec::ExecContext> iter_exec_ctx_;
    std::unique_ptr<exec::ExprSet> iter_exprs_;
    index::IIndexReaderBasePtr index_reader_;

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
