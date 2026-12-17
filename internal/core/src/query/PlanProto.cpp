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

#include "PlanProto.h"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cmath>
#include <limits>
#include <initializer_list>
#include <map>
#include <memory>

#include "segcore/SegcoreConfig.h"
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/RoaringMembership.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "exec/expression/function/FunctionFactory.h"
#include "expr/ITypeExpr.h"
#include "glog/logging.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/comp/materialized_view.h"
#include "knowhere/config.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "nlohmann/json_fwd.hpp"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "plan/PlanNodeIdGenerator.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "rescores/Scorer.h"

namespace milvus::query {
namespace planpb = milvus::proto::plan;

namespace {
// QueryNode supplies a snapshot of server settings. These are Milvus-only
// controls and must not be forwarded to the backend.
void
ParseStrictGroupSettings(SearchInfo& info) {
    auto& params = info.search_params_;
    if (auto it = params.find(kStrictGroupSkipRefine); it != params.end()) {
        if (!it->is_boolean()) {
            ThrowInfo(InvalidParameter,
                      "strict group skip refine must be boolean");
        }
        info.strict_group_skip_refine_ = it->get<bool>();
        params.erase(it);
    }
    if (auto it = params.find(kStrictGroupPhase1CandidateWeight);
        it != params.end()) {
        if (!it->is_number_integer() ||
            (it->is_number_unsigned() &&
             it->get<uint64_t>() >
                 static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) ||
            it->get<int64_t>() < 0) {
            ThrowInfo(InvalidParameter,
                      "strict group phase-one candidate weight must be a "
                      "nonnegative int64");
        }
        info.strict_group_phase1_candidate_weight_ = it->get<int64_t>();
        params.erase(it);
    }
    if (auto it = params.find(kStrictGroupStrategy); it != params.end()) {
        if (!it->is_string() || (*it != "original" && *it != "per_group")) {
            ThrowInfo(InvalidParameter,
                      "strict group strategy must be original or per_group");
        }
        info.strict_group_strategy_ = *it == "per_group"
                                          ? StrictGroupStrategy::PerGroup
                                          : StrictGroupStrategy::Original;
        params.erase(it);
    }
}
}  // namespace

void
ProtoParser::PlanOptionsFromProto(
    const proto::plan::PlanOption& plan_option_proto,
    PlanOptions& plan_options) {
    plan_options.expr_use_json_stats = plan_option_proto.expr_use_json_stats();
    if (plan_option_proto.collect_feature_bits()) {
        plan_options.feature_recorder = std::make_shared<FeatureRecorder>();
    }
    LOG_TRACE("plan_options.expr_use_json_stats: {}",
              plan_options.expr_use_json_stats);
}

SearchInfo
ProtoParser::ParseSearchInfo(const planpb::VectorANNS& anns_proto) {
    SearchInfo search_info;
    auto& query_info_proto = anns_proto.query_info();
    auto field_id = FieldId(anns_proto.field_id());
    search_info.field_id_ = field_id;

    search_info.metric_type_ = query_info_proto.metric_type();
    search_info.topk_ = query_info_proto.topk();
    search_info.round_decimal_ = query_info_proto.round_decimal();
    search_info.search_params_ =
        nlohmann::json::parse(query_info_proto.search_params());
    ParseStrictGroupSettings(search_info);
    search_info.materialized_view_involved =
        query_info_proto.materialized_view_involved();
    // currently, iterative filter does not support range search
    if (!search_info.search_params_.contains(RADIUS)) {
        if (query_info_proto.hints() != "") {
            if (query_info_proto.hints() == "disable") {
                search_info.iterative_filter_execution = false;
            } else if (query_info_proto.hints() == ITERATIVE_FILTER) {
                search_info.iterative_filter_execution = true;
            } else {
                // check if hints is valid
                ThrowInfo(ConfigInvalid,
                          "hints: {} not supported",
                          query_info_proto.hints());
            }
        } else if (search_info.search_params_.contains(HINTS)) {
            if (search_info.search_params_[HINTS] == ITERATIVE_FILTER) {
                search_info.iterative_filter_execution = true;
            } else {
                // check if hints is valid
                ThrowInfo(ConfigInvalid,
                          "hints: {} not supported",
                          search_info.search_params_[HINTS].dump());
            }
        }
    }

    if (query_info_proto.bm25_avgdl() > 0) {
        search_info.search_params_[knowhere::meta::BM25_AVGDL] =
            query_info_proto.bm25_avgdl();
    }

    // Parse group by field IDs (support both new multi-field and old single-field API)
    if (query_info_proto.group_by_field_ids_size() > 0) {
        // Defense-in-depth: all of the checks below (field-count upper bound,
        // positive id, duplicate id) should be enforced by the Go proxy in the
        // request pre-check phase — this kind of input validation is a proxy
        // responsibility, not something to push down to segcore. These checks
        // are kept here only as a safety net and should never trigger in
        // practice; companion Go PR owns the primary gate.
        constexpr int MAX_GROUPBY_FIELDS = 10;
        if (query_info_proto.group_by_field_ids_size() > MAX_GROUPBY_FIELDS) {
            ThrowInfo(ConfigInvalid,
                      "too many group_by fields: {} (max allowed: {})",
                      query_info_proto.group_by_field_ids_size(),
                      MAX_GROUPBY_FIELDS);
        }
        std::set<int64_t> seen_ids;
        for (int i = 0; i < query_info_proto.group_by_field_ids_size(); i++) {
            auto id = query_info_proto.group_by_field_ids(i);
            if (id <= 0) {
                ThrowInfo(ConfigInvalid,
                          "invalid group_by field id {} (must be > 0)",
                          id);
            }
            if (!seen_ids.insert(id).second) {
                ThrowInfo(ConfigInvalid,
                          "duplicate group_by field id {} in "
                          "group_by_field_ids",
                          id);
            }
            search_info.group_by_field_ids_.push_back(FieldId(id));
        }
    } else if (query_info_proto.group_by_field_id() > 0) {
        // Backward compatibility: single-field API converts to group_by_field_ids_
        search_info.group_by_field_ids_.push_back(
            FieldId(query_info_proto.group_by_field_id()));
    }

    if (!search_info.group_by_field_ids_.empty()) {
        search_info.group_size_ = query_info_proto.group_size() > 0
                                      ? query_info_proto.group_size()
                                      : 1;
        search_info.max_group_size_ = query_info_proto.max_group_size();
        search_info.strict_group_size_ = query_info_proto.strict_group_size();
        // Always set json_path to distinguish between unset and empty string
        // Empty string means accessing the entire JSON object
        search_info.json_path_ = query_info_proto.json_path();
        if (query_info_proto.json_type() !=
            milvus::proto::schema::DataType::None) {
            search_info.json_type_ =
                static_cast<milvus::DataType>(query_info_proto.json_type());
        }
        search_info.strict_cast_ = query_info_proto.strict_cast();
    }

    // Read global refine config from proto (set by queryHook in Go side)
    {
        auto search_topk_ratio = query_info_proto.search_topk_ratio();
        auto refine_topk_ratio = query_info_proto.refine_topk_ratio();
        if (search_topk_ratio > 0 && search_topk_ratio < 1.0f) {
            ThrowInfo(ConfigInvalid,
                      "search_topk_ratio for global refine must be >= 1.0, but "
                      "got {}",
                      search_topk_ratio);
        }
        if (refine_topk_ratio > 0 && refine_topk_ratio < 1.0f) {
            ThrowInfo(ConfigInvalid,
                      "refine_topk_ratio for global refine must be >= 1.0, but "
                      "got {}",
                      refine_topk_ratio);
        }
        bool global_refine_enable =
            search_topk_ratio > 0 && refine_topk_ratio > 0;
        search_info.global_refine_enable_ = global_refine_enable;
        if (global_refine_enable) {
            search_info.search_topk_ratio_ = search_topk_ratio;
            search_info.refine_topk_ratio_ = refine_topk_ratio;
        }
    }

    if (query_info_proto.has_search_iterator_v2_info()) {
        auto& iterator_v2_info_proto =
            query_info_proto.search_iterator_v2_info();
        search_info.iterator_v2_info_ = SearchIteratorV2Info{
            iterator_v2_info_proto.token(),
            iterator_v2_info_proto.batch_size(),
        };
        if (iterator_v2_info_proto.has_last_bound()) {
            search_info.iterator_v2_info_->last_bound =
                iterator_v2_info_proto.last_bound();
        }
        if (iterator_v2_info_proto.has_last_primary_key()) {
            search_info.iterator_v2_info_->last_primary_key =
                iterator_v2_info_proto.last_primary_key();
        }
        if (iterator_v2_info_proto.has_primary_key_type()) {
            search_info.iterator_v2_info_->primary_key_type =
                static_cast<milvus::DataType>(
                    iterator_v2_info_proto.primary_key_type());
        }
        if (iterator_v2_info_proto.has_last_element_index()) {
            search_info.iterator_v2_info_->last_element_index =
                iterator_v2_info_proto.last_element_index();
        }
    }

    return search_info;
}

std::string
getAggregateOpName(planpb::AggregateOp op) {
    switch (op) {
        case planpb::sum:
            return "sum";
        case planpb::count:
            return "count";
        case planpb::avg:
            return "avg";
        case planpb::min:
            return "min";
        case planpb::max:
            return "max";
        case planpb::m2:
            return "m2";
        case planpb::mean:
            return "mean";
        case planpb::percentile:
            return "percentile";
        default:
            ThrowInfo(OpTypeInvalid, "Unknown op type for aggregation");
    }
}

namespace {

// Adds a non-zero field id once while preserving first-seen order.
void
AddAccessFieldID(std::vector<FieldId>& field_ids, int64_t field_id) {
    if (field_id == 0) {
        return;
    }
    auto it = std::find_if(
        field_ids.begin(), field_ids.end(), [field_id](FieldId id) {
            return id.get() == field_id;
        });
    if (it == field_ids.end()) {
        field_ids.emplace_back(FieldId(field_id));
    }
}

// Walks a plan proto tree and records every ColumnInfo field reference.
void
CollectColumnInfoFieldIDs(const google::protobuf::Message& message,
                          std::vector<FieldId>& field_ids) {
    if (message.GetDescriptor() == proto::plan::ColumnInfo::descriptor()) {
        const auto& column_info =
            static_cast<const proto::plan::ColumnInfo&>(message);
        AddAccessFieldID(field_ids, column_info.field_id());
        return;
    }

    const auto* descriptor = message.GetDescriptor();
    const auto* reflection = message.GetReflection();
    for (int i = 0; i < descriptor->field_count(); ++i) {
        const auto* field = descriptor->field(i);
        if (field->cpp_type() !=
            google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            continue;
        }
        if (field->is_repeated()) {
            auto size = reflection->FieldSize(message, field);
            for (int j = 0; j < size; ++j) {
                CollectColumnInfoFieldIDs(
                    reflection->GetRepeatedMessage(message, field, j),
                    field_ids);
            }
            continue;
        }
        if (reflection->HasField(message, field)) {
            CollectColumnInfoFieldIDs(reflection->GetMessage(message, field),
                                      field_ids);
        }
    }
}

// Builds the unified field-reference list used by external manifest checks.
std::vector<FieldId>
CollectAccessFieldIDs(const proto::plan::PlanNode& plan_node_proto) {
    std::vector<FieldId> field_ids;
    auto add_field_id = [&](int64_t field_id) {
        AddAccessFieldID(field_ids, field_id);
    };
    // This list is consumed by the external-collection manifest guard. It is
    // deliberately a field-reference list, not a data/index-readiness list:
    // external output can be served by take(), while predicates/group-by/etc.
    // may use loaded columns or indexes. Both only need the current loaded
    // manifest to contain the referenced external column.
    if (plan_node_proto.has_vector_anns()) {
        const auto& vector_anns = plan_node_proto.vector_anns();
        add_field_id(vector_anns.field_id());
        if (vector_anns.has_query_info()) {
            const auto& query_info = vector_anns.query_info();
            add_field_id(query_info.query_field_id());
            add_field_id(query_info.group_by_field_id());
            for (auto field_id : query_info.group_by_field_ids()) {
                add_field_id(field_id);
            }
        }
    }

    if (plan_node_proto.has_query()) {
        const auto& query = plan_node_proto.query();
        for (auto field_id : query.group_by_field_ids()) {
            add_field_id(field_id);
        }
        for (const auto& aggregate : query.aggregates()) {
            add_field_id(aggregate.field_id());
        }
        for (const auto& order_by : query.order_by_fields()) {
            add_field_id(order_by.field_id());
        }
    }

    CollectColumnInfoFieldIDs(plan_node_proto, field_ids);
    for (auto field_id : plan_node_proto.output_field_ids()) {
        add_field_id(field_id);
    }
    return field_ids;
}

// A StructArray contributes one scalar per selected element to aggregation.
// Keep the physical column type for ordinary projections and ORDER BY.
static DataType
AggregationInputType(const SchemaPtr& schema, FieldId id) {
    const auto& field = (*schema)[id];
    if (field.get_data_type() == DataType::ARRAY &&
        GetStructNameForArrayField(field).has_value()) {
        return field.get_element_type();
    }
    return field.get_data_type();
}

// Helper function to process group_by fields
void
ProcessGroupByFields(const proto::plan::QueryPlanNode& query,
                     const SchemaPtr& schema,
                     std::vector<expr::FieldAccessTypeExprPtr>& groupingKeys,
                     std::vector<FieldId>& project_id_list,
                     std::vector<std::string>& project_name_list,
                     std::vector<milvus::DataType>& project_type_list) {
    auto group_by_field_count = query.group_by_field_ids_size();
    groupingKeys.reserve(group_by_field_count);
    project_id_list.reserve(group_by_field_count);
    project_name_list.reserve(group_by_field_count);
    project_type_list.reserve(group_by_field_count);

    auto insert_project_field_if_not_exist = [&](FieldId field_id,
                                                 const std::string& field_name,
                                                 milvus::DataType field_type) {
        if (std::count(project_id_list.begin(),
                       project_id_list.end(),
                       field_id) == 0) {
            project_id_list.emplace_back(field_id);
            project_name_list.emplace_back(field_name);
            project_type_list.emplace_back(field_type);
        }
    };

    for (int i = 0; i < group_by_field_count; i++) {
        auto input_field_id = query.group_by_field_ids(i);
        AssertInfo(input_field_id > 0,
                   "input field_id to group by must be positive, "
                   "but is:{}",
                   input_field_id);
        auto field_id = FieldId(input_field_id);
        auto field_type = AggregationInputType(schema, field_id);
        auto field_name = schema->GetFieldName(field_id);
        groupingKeys.emplace_back(
            std::make_shared<const expr::FieldAccessTypeExpr>(
                field_type, field_name, field_id));
        insert_project_field_if_not_exist(field_id, field_name, field_type);
    }
}

// Helper function to process aggregates
void
ProcessAggregates(const proto::plan::QueryPlanNode& query,
                  const SchemaPtr& schema,
                  std::vector<plan::AggregationNode::Aggregate>& aggregates,
                  std::vector<std::string>& agg_names,
                  std::vector<FieldId>& project_id_list,
                  std::vector<std::string>& project_name_list,
                  std::vector<milvus::DataType>& project_type_list) {
    aggregates.reserve(query.aggregates_size());
    agg_names.reserve(query.aggregates_size());

    auto insert_project_field_if_not_exist = [&](FieldId field_id,
                                                 const std::string& field_name,
                                                 milvus::DataType field_type) {
        if (std::count(project_id_list.begin(),
                       project_id_list.end(),
                       field_id) == 0) {
            project_id_list.emplace_back(field_id);
            project_name_list.emplace_back(field_name);
            project_type_list.emplace_back(field_type);
        }
    };

    for (int i = 0; i < query.aggregates_size(); i++) {
        const auto& aggregate = query.aggregates(i);
        auto agg_name = getAggregateOpName(aggregate.op());
        agg_names.emplace_back(agg_name);
        auto input_agg_field_id = aggregate.field_id();
        if (aggregate.op() == planpb::percentile && input_agg_field_id <= 0) {
            ThrowInfo(DataFormatBroken,
                      "Invalid percentile field ID {}",
                      input_agg_field_id);
        }
        if (input_agg_field_id == 0) {
            // count(*) do not need input project columns
            auto call = std::make_shared<const expr::CallExpr>(
                agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
            aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
            aggregates.back().resultType_ =
                GetAggResultType(agg_name, DataType::NONE);
        } else {
            AssertInfo(input_agg_field_id > 0,
                       "input field_id to aggregate must be "
                       "positive or zero, but is:{}",
                       input_agg_field_id);
            auto field_id = FieldId(input_agg_field_id);
            auto field_type = AggregationInputType(schema, field_id);
            auto field_name = schema->GetFieldName(field_id);
            auto agg_input = std::make_shared<const expr::FieldAccessTypeExpr>(
                field_type, field_name, field_id);
            std::vector<expr::TypedExprPtr> inputs{agg_input};
            if (aggregate.has_percentile() &&
                aggregate.percentile().targets_size() > 0) {
                for (auto id : query.group_by_field_ids()) {
                    FieldId key(id);
                    inputs.emplace_back(
                        std::make_shared<const expr::FieldAccessTypeExpr>(
                            schema->GetFieldType(key),
                            schema->GetFieldName(key),
                            key));
                }
            }
            auto call = std::make_shared<const expr::CallExpr>(
                agg_name, std::move(inputs), nullptr);
            aggregates.emplace_back(plan::AggregationNode::Aggregate(call));
            aggregates.back().rawInputTypes_.emplace_back(field_type);
            if (aggregate.op() == planpb::percentile) {
                if (aggregate.input_type() !=
                    static_cast<proto::schema::DataType>(field_type)) {
                    ThrowInfo(DataFormatBroken,
                              "Invalid percentile plan for field {}",
                              input_agg_field_id);
                }
                aggregates.back().percentile_ =
                    std::make_shared<proto::plan::PercentileScan>(
                        aggregate.percentile());
                aggregates.back().resultElementType_ = DataType::INT64;
                aggregates.back().resultType_ = DataType::ARRAY;
            } else {
                aggregates.back().resultType_ =
                    GetAggResultType(agg_name, field_type);
            }
            insert_project_field_if_not_exist(field_id, field_name, field_type);
        }
    }
}

namespace {
using FilteredAggregation = plan::ProjectNode::FilteredAggregation;

// Bind the entire predicate. Taking only one side of a compound filter
// would silently drop the remaining conditions when bypassing the bitmap.
struct ElementBounds {
    const expr::ColumnInfo* column = nullptr;
    plan::ElementRange range;

    bool
    Bind(const expr::ColumnInfo& c) {
        if (!c.element_level_ || !c.nested_path_.empty() ||
            (c.element_type_ != DataType::FLOAT &&
             c.element_type_ != DataType::DOUBLE)) {
            return false;
        }
        if (column && (column->field_id_ != c.field_id_ ||
                       column->element_type_ != c.element_type_)) {
            return false;
        }
        column = &c;
        return true;
    }

    bool
    Bound(const planpb::GenericValue& value, planpb::OpType op) {
        if (!value.has_float_val()) {
            return false;
        }
        const double x = value.float_val();
        if (!std::isfinite(x) ||
            (column->element_type_ == DataType::FLOAT &&
             std::abs(x) > std::numeric_limits<float>::max())) {
            return false;
        }
        if ((op == planpb::GreaterThan || op == planpb::GreaterEqual) &&
            !std::isfinite(range.lower)) {
            range.lower = x;
            range.include_lower = op == planpb::GreaterEqual;
            return true;
        }
        if ((op == planpb::LessThan || op == planpb::LessEqual) &&
            !std::isfinite(range.upper)) {
            range.upper = x;
            range.include_upper = op == planpb::LessEqual;
            return true;
        }
        return false;
    }

    bool
    Unary(const expr::TypedExprPtr& predicate) {
        auto* u =
            dynamic_cast<const expr::UnaryRangeFilterExpr*>(predicate.get());
        return u && u->extra_values_.empty() && Bind(u->column_) &&
               Bound(u->val_, u->op_type_);
    }

    bool
    Parse(const expr::TypedExprPtr& predicate) {
        if (auto* r = dynamic_cast<const expr::BinaryRangeFilterExpr*>(
                predicate.get())) {
            return Bind(r->column_) &&
                   Bound(r->lower_val_,
                         r->lower_inclusive_ ? planpb::GreaterEqual
                                             : planpb::GreaterThan) &&
                   Bound(r->upper_val_,
                         r->upper_inclusive_ ? planpb::LessEqual
                                             : planpb::LessThan);
        }
        if (auto* both =
                dynamic_cast<const expr::LogicalBinaryExpr*>(predicate.get())) {
            return both->op_type_ == expr::LogicalBinaryExpr::OpType::And &&
                   both->inputs().size() == 2 && Unary(both->inputs()[0]) &&
                   Unary(both->inputs()[1]);
        }
        return Unary(predicate);
    }
};

std::optional<FilteredAggregation>
PlanFilteredAggregation(const plan::ElementFilterBitsNode& filter,
                        const planpb::QueryPlanNode& query,
                        const SchemaPtr& schema) {
    ElementBounds bounds;
    if (query.aggregates_size() == 0 ||
        !bounds.Parse(filter.element_filter())) {
        return std::nullopt;
    }
    const auto id = bounds.column->field_id_;
    const auto& field = (*schema)[id];
    if (field.get_data_type() != DataType::ARRAY || field.is_nullable() ||
        field.is_native_list_array() ||
        field.get_element_type() != bounds.column->element_type_ ||
        GetStructNameForArrayField(field) != filter.struct_name()) {
        return std::nullopt;
    }
    for (auto key : query.group_by_field_ids()) {
        const auto type = schema->GetFieldType(FieldId(key));
        if (!(IsNumericDataType(type) || IsStringDataType(type) ||
              type == DataType::BOOL || type == DataType::TIMESTAMPTZ)) {
            return std::nullopt;
        }
    }
    using Mode = FilteredAggregation::Mode;
    auto mode = Mode::Count;
    // AVG reaches segcore as SUM and COUNT of the same scalar child.
    for (const auto& a : query.aggregates()) {
        if (a.op() == planpb::count && a.field_id() == 0) {
            continue;
        }
        if (a.field_id() != id.get()) {
            return std::nullopt;
        }
        switch (a.op()) {
            case planpb::count:
                break;
            case planpb::min:
            case planpb::max:
                mode = query.aggregates_size() == 1
                           ? (a.op() == planpb::max ? Mode::Maximum
                                                    : Mode::Minimum)
                           : Mode::Values;
                break;
            case planpb::sum:
                mode = Mode::Values;
                break;
            default:
                return std::nullopt;
        }
    }
    return FilteredAggregation{
        id,
        bounds.range,
        mode,
        static_cast<size_t>(query.group_by_field_ids_size())};
}
}  // namespace

// Helper function to build ProjectNode and AggregationNode
plan::PlanNodePtr
BuildProjectAndAggregationNodes(
    const proto::plan::QueryPlanNode& query,
    const SchemaPtr& schema,
    const std::vector<plan::PlanNodePtr>& sources,
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys,
    std::vector<std::string> agg_names,
    std::vector<plan::AggregationNode::Aggregate> aggregates,
    std::vector<FieldId> project_id_list,
    std::vector<std::string> project_name_list,
    std::vector<milvus::DataType> project_type_list) {
    plan::PlanNodePtr plannode = sources.empty() ? nullptr : sources[0];

    // Always build ProjectNode when aggregation is present.
    // An unfused projection provides one row per match. A fused projection
    // can also convey the number of matches per parent run for COUNT(*).
    {
        std::optional<FieldId> element_field;
        for (auto id : project_id_list) {
            if (AggregationInputType(schema, id) != schema->GetFieldType(id)) {
                element_field = id;
                break;
            }
        }
        const auto* filter =
            dynamic_cast<const plan::ElementFilterBitsNode*>(plannode.get());
        auto filtered = filter ? PlanFilteredAggregation(*filter, query, schema)
                               : std::nullopt;
        // Duplicate grouping keys share a projection slot. Leave those plans
        // on the regular path rather than interpreting a value as a key.
        if (filtered && project_id_list.size() !=
                            filtered->num_keys + element_field.has_value()) {
            filtered.reset();
        }
        // The fused projection consumes the same MVCC and document mask.
        // Only the element bitmap is redundant.
        plannode = std::make_shared<plan::ProjectNode>(
            milvus::plan::GetNextPlanNodeId(),
            std::move(project_id_list),
            std::move(project_name_list),
            std::move(project_type_list),
            filtered ? filter->sources() : sources,
            element_field,
            filtered);
    }

    // Build AggregationNode
    std::vector<plan::PlanNodePtr> agg_sources =
        plannode ? std::vector<plan::PlanNodePtr>{plannode} : sources;
    return std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::move(agg_names),
        std::move(aggregates),
        std::move(agg_sources));
}
// Helper function to build ProjectNode for ORDER BY queries.
// Returns {ProjectNode, deferred_field_ids, pipeline_field_ids}.
// deferred_field_ids is empty for single-project mode (all columns materialized
// in the first project), or non-empty for two-project mode (variable-width or
// vector non-sort output columns deferred until after TopK).
// pipeline_field_ids mirrors project_ids so FillOrderByResult can stamp
// the correct field_id on each DataArray produced by the pipeline.
std::tuple<plan::PlanNodePtr, std::vector<FieldId>, std::vector<FieldId>>
BuildOrderByProjectNode(const proto::plan::QueryPlanNode& query,
                        const planpb::PlanNode& plan_node_proto,
                        const SchemaPtr& schema,
                        const std::vector<plan::PlanNodePtr>& sources,
                        bool is_element_level) {
    std::vector<FieldId> project_ids;
    std::vector<std::string> project_names;
    std::vector<milvus::DataType> project_types;

    // Positional layout contract:
    //   [pk, orderby_fields, non-sort-output-fields]
    // PK at position 0 for proxy reduce/dedup.
    // ORDER BY fields at positions 1..N for sorting.
    // Remaining output fields at positions N+1..M.
    std::set<int64_t> seen_field_ids;
    auto pk_field_id = schema->get_primary_field_id();
    if (pk_field_id.has_value()) {
        auto pk_fid = pk_field_id.value();
        seen_field_ids.insert(pk_fid.get());
        project_ids.push_back(pk_fid);
        project_names.push_back(schema->GetFieldName(pk_fid));
        project_types.push_back(schema->GetFieldType(pk_fid));
    }
    auto order_by_field_count = query.order_by_fields_size();
    for (int i = 0; i < order_by_field_count; i++) {
        auto fid_raw = query.order_by_fields(i).field_id();
        if (seen_field_ids.insert(fid_raw).second) {
            auto fid = FieldId(fid_raw);
            project_ids.push_back(fid);
            project_names.push_back(schema->GetFieldName(fid));
            project_types.push_back(schema->GetFieldType(fid));
        }
    }

    // Collect non-sort output fields and check whether any must be late
    // materialized. ProjectNode only materializes scalar columns, so vector
    // outputs must be deferred just like variable-width outputs.
    // Skip system fields (RowFieldID, TimestampFieldID) — they are handled
    // separately in FillTargetEntry and must not enter the pipeline.
    std::vector<FieldId> non_sort_output_fields;
    bool requires_late_materialization = false;
    for (auto fid_raw : plan_node_proto.output_field_ids()) {
        if (seen_field_ids.count(fid_raw) == 0) {
            auto fid = FieldId(fid_raw);
            if (SystemProperty::Instance().IsSystem(fid)) {
                continue;
            }
            non_sort_output_fields.push_back(fid);
            auto field_type = schema->GetFieldType(fid);
            if (IsVariableDataType(field_type) ||
                IsVectorDataType(field_type)) {
                requires_late_materialization = true;
            }
        }
    }

    std::vector<FieldId> deferred_field_ids;
    if (requires_late_materialization) {
        // Two-project mode: defer ALL non-sort output fields until after TopK.
        deferred_field_ids = non_sort_output_fields;
    } else {
        // Single-project mode: materialize all columns in the first project.
        for (auto& fid : non_sort_output_fields) {
            seen_field_ids.insert(fid.get());
            project_ids.push_back(fid);
            project_names.push_back(schema->GetFieldName(fid));
            project_types.push_back(schema->GetFieldType(fid));
        }
    }

    // Element-level ORDER BY sorts logical element rows. Keep the matched
    // element index in a hidden column so result assembly can restore SDK
    // offsets after TopK reorders rows.
    if (is_element_level) {
        project_ids.push_back(ElementIndexFieldID);
        project_names.push_back("ElementIndex");
        project_types.push_back(DataType::INT64);
    }

    // Always append SegmentOffsetFieldID as the last pipeline column.
    // FillOrderByResult uses these offsets to populate system fields
    // (e.g., TimestampField for QN-side pk+ts dedup) and, in two-project
    // mode, to bulk-fetch deferred fields via late materialization.
    project_ids.push_back(SegmentOffsetFieldID);
    project_names.push_back("SegmentOffset");
    project_types.push_back(DataType::INT64);

    // Save pipeline field IDs before moving project_ids into ProjectNode.
    auto pipeline_field_ids = project_ids;

    auto plannode =
        std::make_shared<plan::ProjectNode>(milvus::plan::GetNextPlanNodeId(),
                                            std::move(project_ids),
                                            std::move(project_names),
                                            std::move(project_types),
                                            sources);
    return {
        plannode, std::move(deferred_field_ids), std::move(pipeline_field_ids)};
}

// Helper function to build OrderByNode with sorting keys.
plan::PlanNodePtr
BuildOrderByNode(const proto::plan::QueryPlanNode& query,
                 const SchemaPtr& schema,
                 const std::vector<plan::PlanNodePtr>& sources) {
    auto order_by_field_count = query.order_by_fields_size();
    std::vector<expr::FieldAccessTypeExprPtr> sorting_keys;
    std::vector<plan::SortOrder> sorting_orders;
    sorting_keys.reserve(order_by_field_count);
    sorting_orders.reserve(sorting_keys.capacity());

    for (int i = 0; i < order_by_field_count; i++) {
        auto& order_by_field = query.order_by_fields(i);
        auto input_field_id = order_by_field.field_id();
        AssertInfo(input_field_id > 0,
                   "input field_id to order by must be positive, "
                   "but is:{}",
                   input_field_id);
        auto field_id = FieldId(input_field_id);
        auto field_type = schema->GetFieldType(field_id);
        auto field_name = schema->GetFieldName(field_id);

        sorting_keys.emplace_back(
            std::make_shared<const expr::FieldAccessTypeExpr>(
                field_type, field_name, field_id));
        sorting_orders.emplace_back(plan::SortOrder(
            order_by_field.ascending(), order_by_field.nulls_first()));
    }

    // Proxy appends missing grouping keys to ORDER BY before dispatch.
    // Keep the segment limit for grouped queries only when the received order
    // covers every grouping key. Otherwise a later reducer may need a partial
    // group discarded by this segment.
    // Queries without grouping keys retain their existing local limit.
    const bool has_complete_group_order = std::all_of(
        query.group_by_field_ids().begin(),
        query.group_by_field_ids().end(),
        [&](int64_t group_id) {
            return std::any_of(query.order_by_fields().begin(),
                               query.order_by_fields().end(),
                               [&](const auto& field) {
                                   return field.field_id() == group_id;
                               });
        });
    const bool can_apply_limit =
        query.group_by_field_ids_size() == 0 || has_complete_group_order;
    return std::make_shared<plan::OrderByNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(sorting_keys),
        std::move(sorting_orders),
        can_apply_limit ? query.limit() : -1,
        sources);
}
}  // namespace

std::unique_ptr<VectorPlanNode>
ProtoParser::PlanNodeFromProto(const planpb::PlanNode& plan_node_proto) {
    Assert(plan_node_proto.has_vector_anns());
    auto& anns_proto = plan_node_proto.vector_anns();

    // Parse search information from proto
    auto plan_node = std::make_unique<VectorPlanNode>();
    plan_node->placeholder_tag_ = anns_proto.placeholder_tag();
    plan_node->search_info_ = ParseSearchInfo(anns_proto);

    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;

    // Build plan node chain based on predicate and filter execution strategy
    if (anns_proto.has_predicates()) {
        auto* predicate_proto = &anns_proto.predicates();
        bool is_element_level = predicate_proto->expr_case() ==
                                proto::plan::Expr::kElementFilterExpr;

        // Parse expressions based on filter type (similar to RandomSampleExpr pattern)
        expr::TypedExprPtr element_expr = nullptr;
        expr::TypedExprPtr doc_expr = nullptr;
        std::string struct_name;

        if (is_element_level) {
            // Element-level query: extract both element_expr and optional doc-level predicate
            auto& element_filter_expr = predicate_proto->element_filter_expr();
            element_expr = ParseExprs(element_filter_expr.element_expr());
            struct_name = element_filter_expr.struct_name();

            if (element_filter_expr.has_predicate()) {
                doc_expr = ParseExprs(element_filter_expr.predicate());
            }
        } else {
            // Document-level query: only doc expr
            doc_expr = ParseExprs(anns_proto.predicates());
        }

        if (is_element_level && !doc_expr &&
            schema->get_ttl_field_id().has_value()) {
            // CompileExpressions adds entity TTL in the parent-row scope.
            doc_expr = std::make_shared<expr::AlwaysTrueExpr>();
        }

        bool is_iterative =
            plan_node->search_info_.iterative_filter_execution &&
            !plan_node->search_info_.has_group_by();
        if (is_iterative) {
            plannode = std::make_shared<milvus::plan::MvccNode>(
                milvus::plan::GetNextPlanNodeId());
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

            plannode = std::make_shared<milvus::plan::VectorSearchNode>(
                milvus::plan::GetNextPlanNodeId(), sources);
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

            // Add element-level filter if needed
            if (is_element_level) {
                bool has_doc_pred = (doc_expr != nullptr);
                plannode = std::make_shared<plan::IterativeElementFilterNode>(
                    milvus::plan::GetNextPlanNodeId(),
                    element_expr,
                    struct_name,
                    sources,
                    has_doc_pred);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
            }

            // Add doc-level filter if present
            if (doc_expr) {
                plannode = std::make_shared<plan::IterativeFilterNode>(
                    milvus::plan::GetNextPlanNodeId(), doc_expr, sources);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
            }
        } else {
            if (doc_expr) {
                plannode = std::make_shared<plan::FilterBitsNode>(
                    milvus::plan::GetNextPlanNodeId(), doc_expr);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

                if (!is_element_level &&
                    plan_node->search_info_.materialized_view_involved) {
                    const auto expr_info = plannode->GatherInfo();
                    knowhere::MaterializedViewSearchInfo
                        materialized_view_search_info;
                    for (const auto& [expr_field_id, vals] :
                         expr_info.field_id_to_values) {
                        materialized_view_search_info
                            .field_id_to_touched_categories_cnt[expr_field_id] =
                            vals.size();
                    }
                    materialized_view_search_info.is_pure_and =
                        expr_info.is_pure_and;
                    materialized_view_search_info.has_not = expr_info.has_not;

                    plan_node->search_info_.search_params_
                        [knowhere::meta::MATERIALIZED_VIEW_SEARCH_INFO] =
                        materialized_view_search_info;
                }
            }

            plannode = std::make_shared<milvus::plan::MvccNode>(
                milvus::plan::GetNextPlanNodeId(), sources);
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

            if (is_element_level) {
                plannode = std::make_shared<plan::ElementFilterBitsNode>(
                    milvus::plan::GetNextPlanNodeId(),
                    element_expr,
                    struct_name,
                    sources);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
            }

            plannode = std::make_shared<milvus::plan::VectorSearchNode>(
                milvus::plan::GetNextPlanNodeId(), sources);
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
        }
    } else {
        // No user filter. Force non-iterative: the iterative path requires
        // an IterativeFilterNode for row-by-row post-filtering, which doesn't
        // apply here (TTL uses bitmap pre-filtering via FilterBitsNode).
        plan_node->search_info_.iterative_filter_execution = false;

        // When entity-level TTL is enabled, add an AlwaysTrueExpr so that
        // CompileExpressions injects the TTL bitmap filter at runtime.
        // (issue #47977)
        if (schema->get_ttl_field_id().has_value()) {
            auto always_true_expr = std::make_shared<expr::AlwaysTrueExpr>();
            plannode = std::make_shared<plan::FilterBitsNode>(
                milvus::plan::GetNextPlanNodeId(), always_true_expr);
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
        }

        plannode = std::make_shared<milvus::plan::MvccNode>(
            milvus::plan::GetNextPlanNodeId(), sources);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

        plannode = std::make_shared<milvus::plan::VectorSearchNode>(
            milvus::plan::GetNextPlanNodeId(), sources);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
    }

    if (plan_node->search_info_.has_group_by()) {
        plannode = std::make_shared<milvus::plan::SearchGroupByNode>(
            milvus::plan::GetNextPlanNodeId(), sources);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
    }

    plan_node->plannodes_ = plannode;

    PlanOptionsFromProto(plan_node_proto.plan_options(),
                         plan_node->plan_options_);

    return plan_node;
}

std::unique_ptr<RetrievePlanNode>
ProtoParser::RetrievePlanNodeFromProto(
    const planpb::PlanNode& plan_node_proto) {
    Assert(plan_node_proto.has_predicates() || plan_node_proto.has_query());

    milvus::plan::PlanNodePtr plannode;
    std::vector<milvus::plan::PlanNodePtr> sources;

    auto plan_node = std::make_unique<RetrievePlanNode>();
    if (plan_node_proto.has_predicates()) {  // version before 2023.03.30.
        auto& predicate_proto = plan_node_proto.predicates();
        auto expr = ParseExprs(predicate_proto);
        plannode = std::make_shared<plan::FilterBitsNode>(
            milvus::plan::GetNextPlanNodeId(), expr);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
        plannode = std::make_shared<milvus::plan::MvccNode>(
            milvus::plan::GetNextPlanNodeId(), sources);
        plan_node->plannodes_ = std::move(plannode);
    } else {
        // mvccNode--->FilterBitsNode or
        // aggNode---> projectNode --->mvccNode--->FilterBitsNode
        auto& query = plan_node_proto.query();

        // 1. Parse predicates and build FilterBitsNode / RandomSampleNode
        expr::TypedExprPtr element_expr = nullptr;
        std::string struct_name;
        bool is_element_level = false;

        auto parse_expr_to_filter_node =
            [&](const proto::plan::Expr& predicate_proto) {
                auto expr = ParseExprs(predicate_proto);
                plannode = std::make_shared<plan::FilterBitsNode>(
                    milvus::plan::GetNextPlanNodeId(), expr, sources);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
            };

        if (query.has_predicates()) {
            auto* predicate_proto = &query.predicates();
            if (predicate_proto->expr_case() ==
                proto::plan::Expr::kElementFilterExpr) {
                is_element_level = true;
                auto& ef = predicate_proto->element_filter_expr();
                element_expr = ParseExprs(ef.element_expr());
                struct_name = ef.struct_name();
                if (ef.has_predicate()) {
                    parse_expr_to_filter_node(ef.predicate());
                } else if (schema->get_ttl_field_id().has_value()) {
                    plannode = std::make_shared<plan::FilterBitsNode>(
                        milvus::plan::GetNextPlanNodeId(),
                        std::make_shared<expr::AlwaysTrueExpr>(),
                        sources);
                    sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
                }
            } else if (predicate_proto->expr_case() ==
                       proto::plan::Expr::kRandomSampleExpr) {
                auto& sample_expr = predicate_proto->random_sample_expr();
                if (sample_expr.has_predicate()) {
                    parse_expr_to_filter_node(sample_expr.predicate());
                }
                plannode = std::make_shared<plan::RandomSampleNode>(
                    milvus::plan::GetNextPlanNodeId(),
                    sample_expr.sample_factor(),
                    sources);
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
            } else {
                parse_expr_to_filter_node(query.predicates());
            }
        }
        if (query.has_query_iterator_cursor()) {
            AssertInfo(is_element_level,
                       "query iterator cursor is only supported for "
                       "element-level query");
            const auto& cursor_proto = query.query_iterator_cursor();
            QueryIteratorCursor cursor;
            if (cursor_proto.has_last_int_pk()) {
                cursor.last_pk = cursor_proto.last_int_pk();
            } else if (cursor_proto.has_last_str_pk()) {
                cursor.last_pk = cursor_proto.last_str_pk();
            } else {
                ThrowInfo(ErrorCode::UnexpectedError,
                          "query iterator cursor requires last primary key");
            }
            cursor.last_element_offset = cursor_proto.last_element_offset();
            plan_node->query_iterator_cursor_ = std::move(cursor);
        }

        // 2. Build MvccNode
        plannode = std::make_shared<milvus::plan::MvccNode>(
            milvus::plan::GetNextPlanNodeId(), sources);
        sources = std::vector<milvus::plan::PlanNodePtr>{plannode};

        // 3. Build ElementFilterBitsNode if element-level
        if (is_element_level) {
            plannode = std::make_shared<plan::ElementFilterBitsNode>(
                milvus::plan::GetNextPlanNodeId(),
                element_expr,
                struct_name,
                sources);
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
        }

        // 4. Build ProjectNode and AggregationNode if needed
        auto group_by_field_count = query.group_by_field_ids_size();
        auto agg_functions_count = query.aggregates_size();
        plan_node->has_percentile_ =
            std::any_of(query.aggregates().begin(),
                        query.aggregates().end(),
                        [](const auto& aggregate) {
                            return aggregate.op() == planpb::percentile;
                        });
        if (group_by_field_count > 0 || agg_functions_count > 0) {
            std::vector<FieldId> project_id_list;
            std::vector<std::string> project_name_list;
            std::vector<milvus::DataType> project_type_list;
            std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
            std::vector<plan::AggregationNode::Aggregate> aggregates;
            std::vector<std::string> agg_names;

            // Process group_by fields
            ProcessGroupByFields(query,
                                 schema,
                                 groupingKeys,
                                 project_id_list,
                                 project_name_list,
                                 project_type_list);

            // Process aggregates
            ProcessAggregates(query,
                              schema,
                              aggregates,
                              agg_names,
                              project_id_list,
                              project_name_list,
                              project_type_list);

            // Build ProjectNode and AggregationNode
            plannode =
                BuildProjectAndAggregationNodes(query,
                                                schema,
                                                sources,
                                                std::move(groupingKeys),
                                                std::move(agg_names),
                                                std::move(aggregates),
                                                std::move(project_id_list),
                                                std::move(project_name_list),
                                                std::move(project_type_list));
            sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
        }

        // 5. Build OrderByNode if needed
        auto order_by_field_count = query.order_by_fields_size();
        if (order_by_field_count > 0) {
            // Without aggregation, the source is MvccNode which has
            // no output_type (bitmap-only). Insert a ProjectNode to
            // materialize column data so OrderByNode can sort it.
            bool has_aggregation =
                (group_by_field_count > 0 || agg_functions_count > 0);
            if (!has_aggregation) {
                auto [project, deferred, pipeline_ids] =
                    BuildOrderByProjectNode(query,
                                            plan_node_proto,
                                            schema,
                                            sources,
                                            is_element_level);
                plannode = project;
                sources = std::vector<milvus::plan::PlanNodePtr>{plannode};
                plan_node->deferred_field_ids_ = std::move(deferred);
                plan_node->pipeline_field_ids_ = std::move(pipeline_ids);
            }
            plannode = BuildOrderByNode(query, schema, sources);
            plan_node->has_order_by_ = true;
        }
        plan_node->plannodes_ = plannode;
        plan_node->limit_ = query.limit();
    }

    PlanOptionsFromProto(plan_node_proto.plan_options(),
                         plan_node->plan_options_);
    return plan_node;
}

// A plan may carry a large bloom_match or roaring_match blob. Expanding it via
// ShortDebugString() octal-escapes every non-printable byte (~4x blow-up), and a
// compact Roaring body can encode millions of exact member values while the
// whole plan still fits below a generic byte threshold. Large plans are elided
// entirely; small plans are cheap to copy and have every membership blob
// replaced before rendering.
static constexpr size_t kMaxPlanDebugBytes = 4096;

// Counts what was dropped so the rendered line can still say it happened.
struct UnknownFieldElision {
    size_t field_count = 0;
    size_t byte_count = 0;
};

// Unknown fields are, by definition, bytes this build cannot interpret, so it
// cannot judge whether they are sensitive: a membership blob from a newer peer
// arrives this way and ShortDebugString() would print it verbatim. Drop the
// content but keep the fact, which is the useful signal when diagnosing a
// version skew.
static void
ClearUnknownFields(google::protobuf::Message* message,
                   UnknownFieldElision* elision) {
    auto* unknown = message->GetReflection()->MutableUnknownFields(message);
    if (unknown->empty()) {
        return;
    }
    const auto before = message->ByteSizeLong();
    elision->field_count += static_cast<size_t>(unknown->field_count());
    unknown->Clear();
    elision->byte_count += before - message->ByteSizeLong();
}

static void
RedactMembershipFilterBlobs(google::protobuf::Message* message,
                            UnknownFieldElision* elision) {
    ClearUnknownFields(message, elision);

    // Elide the blob, then fall through to the recursive walk below rather
    // than returning: these messages own submessages (column_info) that can
    // carry unknown fields of their own, and returning here left them intact.
    if (message->GetDescriptor() ==
        proto::plan::BloomFilterExpr::descriptor()) {
        auto* bloom = static_cast<proto::plan::BloomFilterExpr*>(message);
        const auto size = bloom->filter_blob().size();
        bloom->set_filter_blob("<" + std::to_string(size) + " bytes elided>");
    } else if (message->GetDescriptor() ==
               proto::plan::RoaringFilterExpr::descriptor()) {
        auto* roaring = static_cast<proto::plan::RoaringFilterExpr*>(message);
        const auto size = roaring->bitmap_blob().size();
        roaring->set_bitmap_blob("<" + std::to_string(size) + " bytes elided>");
    }

    const auto* descriptor = message->GetDescriptor();
    const auto* reflection = message->GetReflection();

    for (int i = 0; i < descriptor->field_count(); ++i) {
        const auto* field = descriptor->field(i);
        if (field->cpp_type() !=
            google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            continue;
        }
        if (field->is_repeated()) {
            const auto size = reflection->FieldSize(*message, field);
            for (int j = 0; j < size; ++j) {
                RedactMembershipFilterBlobs(
                    reflection->MutableRepeatedMessage(message, field, j),
                    elision);
            }
        } else if (reflection->HasField(*message, field)) {
            RedactMembershipFilterBlobs(
                reflection->MutableMessage(message, field), elision);
        }
    }
}

using BloomBlobOwners =
    std::unordered_map<const std::string*, std::shared_ptr<const std::string>>;

// Move one Bloom body out of a uniquely owned protobuf tree before parsing.
// The string object's address remains stable and is used only as a temporary
// key; logical expressions take shared ownership of the moved string.
static void
ExtractBloomFilterBlob(planpb::BloomFilterExpr* bloom,
                       BloomBlobOwners* owners) {
    auto* source_blob = bloom->mutable_filter_blob();
    const auto inserted =
        owners
            ->emplace(
                source_blob,
                std::make_shared<const std::string>(std::move(*source_blob)))
            .second;
    AssertInfo(inserted, "duplicate Bloom blob protobuf address");
}

// Follow only schema edges that can contain another Expr. In particular, Term
// and JSONContains GenericValue lists are leaves, so large IN predicates do not
// pay a reflection walk over every value while looking for Bloom expressions.
static void
ExtractBloomFilterBlobs(planpb::Expr* expr, BloomBlobOwners* owners) {
    switch (expr->expr_case()) {
        case planpb::Expr::kBloomFilterExpr:
            ExtractBloomFilterBlob(expr->mutable_bloom_filter_expr(), owners);
            return;
        case planpb::Expr::kUnaryExpr: {
            auto* unary = expr->mutable_unary_expr();
            if (unary->has_child()) {
                ExtractBloomFilterBlobs(unary->mutable_child(), owners);
            }
            return;
        }
        case planpb::Expr::kBinaryExpr: {
            auto* binary = expr->mutable_binary_expr();
            if (binary->has_left()) {
                ExtractBloomFilterBlobs(binary->mutable_left(), owners);
            }
            if (binary->has_right()) {
                ExtractBloomFilterBlobs(binary->mutable_right(), owners);
            }
            return;
        }
        case planpb::Expr::kBinaryArithExpr: {
            auto* binary = expr->mutable_binary_arith_expr();
            if (binary->has_left()) {
                ExtractBloomFilterBlobs(binary->mutable_left(), owners);
            }
            if (binary->has_right()) {
                ExtractBloomFilterBlobs(binary->mutable_right(), owners);
            }
            return;
        }
        case planpb::Expr::kCallExpr: {
            auto* call = expr->mutable_call_expr();
            for (int i = 0; i < call->function_parameters_size(); ++i) {
                ExtractBloomFilterBlobs(call->mutable_function_parameters(i),
                                        owners);
            }
            return;
        }
        case planpb::Expr::kRandomSampleExpr: {
            auto* random_sample = expr->mutable_random_sample_expr();
            if (random_sample->has_predicate()) {
                ExtractBloomFilterBlobs(random_sample->mutable_predicate(),
                                        owners);
            }
            return;
        }
        case planpb::Expr::kElementFilterExpr: {
            auto* element_filter = expr->mutable_element_filter_expr();
            if (element_filter->has_element_expr()) {
                ExtractBloomFilterBlobs(element_filter->mutable_element_expr(),
                                        owners);
            }
            if (element_filter->has_predicate()) {
                ExtractBloomFilterBlobs(element_filter->mutable_predicate(),
                                        owners);
            }
            return;
        }
        case planpb::Expr::kMatchExpr: {
            auto* match = expr->mutable_match_expr();
            if (match->has_predicate()) {
                ExtractBloomFilterBlobs(match->mutable_predicate(), owners);
            }
            return;
        }
        default:
            return;
    }
}

static BloomBlobOwners
ExtractBloomFilterBlobs(planpb::PlanNode* root) {
    BloomBlobOwners owners;
    switch (root->node_case()) {
        case planpb::PlanNode::kVectorAnns: {
            auto* vector_anns = root->mutable_vector_anns();
            if (vector_anns->has_predicates()) {
                ExtractBloomFilterBlobs(vector_anns->mutable_predicates(),
                                        &owners);
            }
            break;
        }
        case planpb::PlanNode::kPredicates:
            ExtractBloomFilterBlobs(root->mutable_predicates(), &owners);
            break;
        case planpb::PlanNode::kQuery: {
            auto* query = root->mutable_query();
            if (query->has_predicates()) {
                ExtractBloomFilterBlobs(query->mutable_predicates(), &owners);
            }
            break;
        }
        default:
            break;
    }
    return owners;
}

static BloomBlobOwners
ExtractBloomFilterBlobs(planpb::ScoreFunction* root) {
    BloomBlobOwners owners;
    if (root->has_filter()) {
        ExtractBloomFilterBlobs(root->mutable_filter(), &owners);
    }
    return owners;
}

std::string
PlanProtoDebugString(const proto::plan::PlanNode& plan_node_proto) {
    const auto size = plan_node_proto.ByteSizeLong();
    if (size > kMaxPlanDebugBytes) {
        return "<" + std::to_string(size) + " bytes, elided>";
    }

    // Copying is bounded by kMaxPlanDebugBytes. This avoids mutating a plan that
    // may be read concurrently while still retaining useful non-sensitive plan
    // structure in debug logs.
    auto redacted = plan_node_proto;
    UnknownFieldElision elision;
    RedactMembershipFilterBlobs(&redacted, &elision);
    auto rendered = redacted.ShortDebugString();
    if (elision.field_count != 0) {
        rendered += " <" + std::to_string(elision.field_count) +
                    " unknown fields, " + std::to_string(elision.byte_count) +
                    " bytes elided>";
    }
    return rendered;
}

static void
LogPlanProtoDebug(const char* what,
                  const proto::plan::PlanNode& plan_node_proto) {
    if (!VLOG_IS_ON(GLOG_DEBUG)) {
        return;
    }
    LOG_DEBUG("create {} plan from proto: {}",
              what,
              PlanProtoDebugString(plan_node_proto));
}

std::unique_ptr<Plan>
ProtoParser::CreatePlan(const proto::plan::PlanNode& plan_node_proto) {
    LogPlanProtoDebug("search", plan_node_proto);
    return CreatePlanImpl(plan_node_proto);
}

std::unique_ptr<Plan>
ProtoParser::CreatePlanImpl(const proto::plan::PlanNode& plan_node_proto) {
    auto plan = std::make_unique<Plan>(schema);
    plan->plan_node_ = PlanNodeFromProto(plan_node_proto);
    plan->tag2field_["$0"] = plan->plan_node_->search_info_.field_id_;
    plan->access_entries_ = CollectAccessFieldIDs(plan_node_proto);
    ExtractedPlanInfo extra_info(schema->get_field_id_bitset_size());
    extra_info.add_involved_field(plan->plan_node_->search_info_.field_id_);
    plan->extra_info_opt_ = std::move(extra_info);

    for (auto field_id_raw : plan_node_proto.output_field_ids()) {
        auto field_id = FieldId(field_id_raw);
        plan->target_entries_.push_back(field_id);
    }
    for (const auto& dynamic_field : plan_node_proto.dynamic_fields()) {
        plan->target_dynamic_fields_.push_back(dynamic_field);
    }

    return plan;
}

std::unique_ptr<Plan>
ProtoParser::CreatePlan(
    std::unique_ptr<proto::plan::PlanNode> plan_node_proto) {
    AssertInfo(plan_node_proto != nullptr, "plan node owner must not be null");
    LogPlanProtoDebug("search", *plan_node_proto);
    auto bloom_blob_owners = ExtractBloomFilterBlobs(plan_node_proto.get());
    return ProtoParser(schema, std::move(bloom_blob_owners))
        .CreatePlanImpl(*plan_node_proto);
}

std::unique_ptr<RetrievePlan>
ProtoParser::CreateRetrievePlan(const proto::plan::PlanNode& plan_node_proto) {
    LogPlanProtoDebug("retrieve", plan_node_proto);
    return CreateRetrievePlanImpl(plan_node_proto);
}

std::unique_ptr<RetrievePlan>
ProtoParser::CreateRetrievePlanImpl(
    const proto::plan::PlanNode& plan_node_proto) {
    auto retrieve_plan = std::make_unique<RetrievePlan>(schema);
    retrieve_plan->plan_node_ = RetrievePlanNodeFromProto(plan_node_proto);
    retrieve_plan->access_entries_ = CollectAccessFieldIDs(plan_node_proto);
    for (auto field_id_raw : plan_node_proto.output_field_ids()) {
        auto field_id = FieldId(field_id_raw);
        retrieve_plan->field_ids_.push_back(field_id);
    }
    for (const auto& dynamic_field : plan_node_proto.dynamic_fields()) {
        retrieve_plan->target_dynamic_fields_.push_back(dynamic_field);
    }
    return retrieve_plan;
}

std::unique_ptr<RetrievePlan>
ProtoParser::CreateRetrievePlan(
    std::unique_ptr<proto::plan::PlanNode> plan_node_proto) {
    AssertInfo(plan_node_proto != nullptr, "plan node owner must not be null");
    LogPlanProtoDebug("retrieve", *plan_node_proto);
    auto bloom_blob_owners = ExtractBloomFilterBlobs(plan_node_proto.get());
    return ProtoParser(schema, std::move(bloom_blob_owners))
        .CreateRetrievePlanImpl(*plan_node_proto);
}

expr::TypedExprPtr
ProtoParser::ParseUnaryRangeExprs(const proto::plan::UnaryRangeExpr& expr_pb) {
    auto& column_info = expr_pb.column_info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (column_info.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() ==
               static_cast<DataType>(column_info.element_type()));
    } else {
        Assert(data_type == static_cast<DataType>(column_info.data_type()));
    }
    std::vector<::milvus::proto::plan::GenericValue> extra_values;
    extra_values.reserve(expr_pb.extra_values_size());
    for (const auto& val : expr_pb.extra_values()) {
        extra_values.emplace_back(val);
    }
    return std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(column_info),
        expr_pb.op(),
        expr_pb.value(),
        std::move(extra_values));
}

expr::TypedExprPtr
ProtoParser::ParseNullExprs(const proto::plan::NullExpr& expr_pb) {
    auto& column_info = expr_pb.column_info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (column_info.is_element_level()) {
        // `$[x] IS NULL` checks one struct element of a scalar, nested Array
        // or vector sub-field.
        Assert(data_type == DataType::ARRAY ||
               data_type == DataType::VECTOR_ARRAY);
        Assert(field.get_element_type() ==
               static_cast<DataType>(column_info.element_type()));
    } else {
        Assert(data_type == static_cast<DataType>(column_info.data_type()));
    }
    return std::make_shared<milvus::expr::NullExpr>(
        expr::ColumnInfo(column_info), expr_pb.op());
}

expr::TypedExprPtr
ProtoParser::ParseBinaryRangeExprs(
    const proto::plan::BinaryRangeExpr& expr_pb) {
    auto& columnInfo = expr_pb.column_info();
    auto field_id = FieldId(columnInfo.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (columnInfo.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() == (DataType)columnInfo.element_type());
    } else {
        Assert(data_type == (DataType)columnInfo.data_type());
    }
    return std::make_shared<expr::BinaryRangeFilterExpr>(
        columnInfo,
        expr_pb.lower_value(),
        expr_pb.upper_value(),
        expr_pb.lower_inclusive(),
        expr_pb.upper_inclusive());
}

expr::TypedExprPtr
ProtoParser::ParseTimestamptzArithCompareExprs(
    const proto::plan::TimestamptzArithCompareExpr& expr_pb) {
    auto& columnInfo = expr_pb.timestamptz_column();
    auto field_id = FieldId(columnInfo.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (columnInfo.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() == (DataType)columnInfo.element_type());
    } else {
        Assert(data_type == (DataType)columnInfo.data_type());
    }
    return std::make_shared<expr::TimestamptzArithCompareExpr>(
        columnInfo,
        expr_pb.arith_op(),
        expr_pb.interval(),
        expr_pb.compare_op(),
        expr_pb.compare_value());
}

expr::TypedExprPtr
ProtoParser::ParseMatchExprs(const proto::plan::MatchExpr& expr_pb) {
    auto struct_name = expr_pb.struct_name();
    auto match_type = expr_pb.match_type();
    auto count = expr_pb.count();
    auto predicate = this->ParseExprs(expr_pb.predicate());
    return std::make_shared<expr::MatchExpr>(
        struct_name, match_type, count, predicate);
}

expr::TypedExprPtr
ProtoParser::ParseRoaringFilterExprs(
    const proto::plan::RoaringFilterExpr& expr_pb) {
    auto& column_info = expr_pb.column_info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();
    Assert(data_type == static_cast<DataType>(column_info.data_type()));
    // Mirrors the proxy's accepted type set exactly. Roaring indexes integers,
    // so there is no VARCHAR or JSON path: hashing a string into the key space
    // would reintroduce the false positives this expression exists to avoid.
    switch (data_type) {
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
            break;
        default:
            ThrowInfo(ExprInvalid,
                      "membership_match(type=roaring) does not support field "
                      "data type: {}",
                      data_type);
    }
    auto membership = RoaringMembership::Parse(expr_pb.bitmap_blob());
    return std::make_shared<expr::RoaringFilterExpr>(
        expr::ColumnInfo(column_info), std::move(membership));
}

expr::TypedExprPtr
ProtoParser::ParseBloomFilterExprs(
    const proto::plan::BloomFilterExpr& expr_pb) {
    auto& column_info = expr_pb.column_info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();
    Assert(data_type == static_cast<DataType>(column_info.data_type()));
    // bloom_match supports scalar INT8/16/32/64, VARCHAR, and JSON paths
    // (design doc 20260707). The request content picks the field, so an
    // unsupported type is an input error.
    switch (data_type) {
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
        case DataType::VARCHAR:
        case DataType::JSON:
            break;
        default:
            ThrowInfo(ExprInvalid,
                      "membership_match(type=bloom) does not support field "
                      "data type: {}",
                      data_type);
    }
    std::shared_ptr<const std::string> filter_blob;
    if (const auto it =
            bloom_blob_owners_.find(std::addressof(expr_pb.filter_blob()));
        it != bloom_blob_owners_.end()) {
        filter_blob = it->second;
    } else {
        filter_blob =
            std::make_shared<const std::string>(expr_pb.filter_blob());
    }
    return std::make_shared<expr::BloomFilterExpr>(
        expr::ColumnInfo(column_info), std::move(filter_blob));
}

expr::TypedExprPtr
ProtoParser::ParseCallExprs(const proto::plan::CallExpr& expr_pb) {
    const auto param_count = expr_pb.function_parameters_size();
    std::vector<expr::TypedExprPtr> parameters;
    parameters.reserve(param_count);
    std::vector<DataType> func_param_type_list;
    func_param_type_list.reserve(param_count);
    for (const auto& param_expr : expr_pb.function_parameters()) {
        // function parameter can be any type
        auto e = this->ParseExprs(param_expr, TypeIsAny);
        parameters.push_back(e);
        func_param_type_list.push_back(e->type());
    }
    auto& factory = exec::expression::FunctionFactory::Instance();
    exec::expression::FilterFunctionRegisterKey func_sig{
        expr_pb.function_name(), std::move(func_param_type_list)};

    auto function = factory.GetFilterFunction(func_sig);
    if (function == nullptr) {
        ThrowInfo(ExprInvalid, "function {} not found.", func_sig.ToString());
    }
    return std::make_shared<expr::CallExpr>(
        expr_pb.function_name(), parameters, function);
}

expr::TypedExprPtr
ProtoParser::ParseCompareExprs(const proto::plan::CompareExpr& expr_pb) {
    auto& left_column_info = expr_pb.left_column_info();
    auto left_field_id = FieldId(left_column_info.field_id());
    auto& left_field = schema->operator[](left_field_id);
    auto left_data_type = left_field.get_data_type();

    if (left_column_info.is_element_level()) {
        Assert(left_data_type == DataType::ARRAY);
        Assert(left_field.get_element_type() ==
               static_cast<DataType>(left_column_info.element_type()));
    } else {
        Assert(left_data_type ==
               static_cast<DataType>(left_column_info.data_type()));
    }

    auto& right_column_info = expr_pb.right_column_info();
    auto right_field_id = FieldId(right_column_info.field_id());
    auto& right_field = schema->operator[](right_field_id);
    auto right_data_type = right_field.get_data_type();

    if (right_column_info.is_element_level()) {
        Assert(right_data_type == DataType::ARRAY);
        Assert(right_field.get_element_type() ==
               static_cast<DataType>(right_column_info.element_type()));
    } else {
        Assert(right_data_type ==
               static_cast<DataType>(right_column_info.data_type()));
    }

    return std::make_shared<expr::CompareExpr>(left_field_id,
                                               right_field_id,
                                               left_data_type,
                                               right_data_type,
                                               expr_pb.op());
}

expr::TypedExprPtr
ProtoParser::ParseTermExprs(const proto::plan::TermExpr& expr_pb) {
    auto& columnInfo = expr_pb.column_info();
    auto field_id = FieldId(columnInfo.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (columnInfo.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() == (DataType)columnInfo.element_type());
    } else {
        Assert(data_type == (DataType)columnInfo.data_type());
    }
    std::vector<::milvus::proto::plan::GenericValue> values;
    values.reserve(expr_pb.values_size());
    for (size_t i = 0; i < expr_pb.values_size(); i++) {
        values.emplace_back(expr_pb.values(i));
    }
    return std::make_shared<expr::TermFilterExpr>(
        columnInfo, std::move(values), expr_pb.is_in_field());
}

expr::TypedExprPtr
ProtoParser::ParseUnaryExprs(const proto::plan::UnaryExpr& expr_pb) {
    auto op = static_cast<expr::LogicalUnaryExpr::OpType>(expr_pb.op());
    Assert(op == expr::LogicalUnaryExpr::OpType::LogicalNot);
    auto child_expr = this->ParseExprs(expr_pb.child());
    return std::make_shared<expr::LogicalUnaryExpr>(op, child_expr);
}

expr::TypedExprPtr
ProtoParser::ParseBinaryExprs(const proto::plan::BinaryExpr& expr_pb) {
    auto op = static_cast<expr::LogicalBinaryExpr::OpType>(expr_pb.op());
    auto left_expr = this->ParseExprs(expr_pb.left());
    auto right_expr = this->ParseExprs(expr_pb.right());
    return std::make_shared<expr::LogicalBinaryExpr>(op, left_expr, right_expr);
}

expr::TypedExprPtr
ProtoParser::ParseBinaryArithOpEvalRangeExprs(
    const proto::plan::BinaryArithOpEvalRangeExpr& expr_pb) {
    auto& column_info = expr_pb.column_info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (column_info.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        if (field.is_nested_array()) {
            Assert(expr_pb.arith_op() == proto::plan::ArithOpType::ArrayLength);
            Assert(static_cast<DataType>(column_info.data_type()) ==
                   DataType::ARRAY);
            Assert(static_cast<DataType>(column_info.element_type()) ==
                   DataType::ARRAY);
            Assert(column_info.nested_path().empty());
        } else {
            Assert(field.get_element_type() ==
                   static_cast<DataType>(column_info.element_type()));
        }
    } else {
        Assert(data_type == static_cast<DataType>(column_info.data_type()));
    }
    return std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        column_info,
        expr_pb.op(),
        expr_pb.arith_op(),
        expr_pb.value(),
        expr_pb.right_operand());
}

expr::TypedExprPtr
ProtoParser::ParseExistExprs(const proto::plan::ExistsExpr& expr_pb) {
    auto& column_info = expr_pb.info();
    auto field_id = FieldId(column_info.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (column_info.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() ==
               static_cast<DataType>(column_info.element_type()));
    } else {
        Assert(data_type == static_cast<DataType>(column_info.data_type()));
    }
    return std::make_shared<expr::ExistsExpr>(column_info);
}

expr::TypedExprPtr
ProtoParser::ParseJsonContainsExprs(
    const proto::plan::JSONContainsExpr& expr_pb) {
    auto& columnInfo = expr_pb.column_info();
    auto field_id = FieldId(columnInfo.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (columnInfo.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(static_cast<DataType>(columnInfo.data_type()) ==
               DataType::ARRAY);
        Assert(field.is_nested_array());
        const auto& logical_element =
            field.get_array_type_schema().array_element().array_element();
        Assert(logical_element.has_leaf_type() &&
               IsPrimitiveType(logical_element.leaf_type()));
        Assert(static_cast<DataType>(logical_element.leaf_type()) ==
               static_cast<DataType>(columnInfo.element_type()));
    } else {
        Assert(data_type == (DataType)columnInfo.data_type());
        if (field.is_nested_array()) {
            // array_contains*(s[i][tags], ...): the inner Array of struct
            // element i, typed by its leaf.
            Assert(columnInfo.nested_path_size() == 1);
            const auto& leaf =
                field.get_array_type_schema().array_element().array_element();
            Assert(leaf.has_leaf_type() &&
                   static_cast<DataType>(leaf.leaf_type()) ==
                       static_cast<DataType>(columnInfo.element_type()));
        }
    }
    std::vector<::milvus::proto::plan::GenericValue> values;
    values.reserve(expr_pb.elements_size());
    for (size_t i = 0; i < expr_pb.elements_size(); i++) {
        values.emplace_back(expr_pb.elements(i));
    }
    return std::make_shared<expr::JsonContainsExpr>(
        columnInfo,
        expr_pb.op(),
        expr_pb.elements_same_type(),
        std::move(values));
}

expr::TypedExprPtr
ProtoParser::ParseColumnExprs(const proto::plan::ColumnExpr& expr_pb) {
    return std::make_shared<expr::ColumnExpr>(expr_pb.info());
}

expr::TypedExprPtr
ProtoParser::ParseValueExprs(const proto::plan::ValueExpr& expr_pb) {
    return std::make_shared<expr::ValueExpr>(expr_pb.value());
}

expr::TypedExprPtr
ProtoParser::ParseGISFunctionFilterExprs(
    const proto::plan::GISFunctionFilterExpr& expr_pb) {
    auto& columnInfo = expr_pb.column_info();
    auto field_id = FieldId(columnInfo.field_id());
    auto& field = schema->operator[](field_id);
    auto data_type = field.get_data_type();

    if (columnInfo.is_element_level()) {
        Assert(data_type == DataType::ARRAY);
        Assert(field.get_element_type() == (DataType)columnInfo.element_type());
    } else {
        Assert(data_type == (DataType)columnInfo.data_type());
    }

    auto expr = std::make_shared<expr::GISFunctionFilterExpr>(
        columnInfo, expr_pb.op(), expr_pb.wkt_string(), expr_pb.distance());
    return expr;
}

expr::TypedExprPtr
ProtoParser::CreateAlwaysTrueExprs() {
    return std::make_shared<expr::AlwaysTrueExpr>();
}

expr::TypedExprPtr
ProtoParser::ParseExprs(const proto::plan::Expr& expr_pb,
                        TypeCheckFunction type_check) {
    using ppe = proto::plan::Expr;
    expr::TypedExprPtr result;
    switch (expr_pb.expr_case()) {
        case ppe::kUnaryRangeExpr: {
            result = ParseUnaryRangeExprs(expr_pb.unary_range_expr());
            break;
        }
        case ppe::kBinaryExpr: {
            result = ParseBinaryExprs(expr_pb.binary_expr());
            break;
        }
        case ppe::kUnaryExpr: {
            result = ParseUnaryExprs(expr_pb.unary_expr());
            break;
        }
        case ppe::kTermExpr: {
            result = ParseTermExprs(expr_pb.term_expr());
            break;
        }
        case ppe::kBinaryRangeExpr: {
            result = ParseBinaryRangeExprs(expr_pb.binary_range_expr());
            break;
        }
        case ppe::kCompareExpr: {
            result = ParseCompareExprs(expr_pb.compare_expr());
            break;
        }
        case ppe::kBinaryArithOpEvalRangeExpr: {
            result = ParseBinaryArithOpEvalRangeExprs(
                expr_pb.binary_arith_op_eval_range_expr());
            break;
        }
        case ppe::kExistsExpr: {
            result = ParseExistExprs(expr_pb.exists_expr());
            break;
        }
        case ppe::kAlwaysTrueExpr: {
            result = CreateAlwaysTrueExprs();
            break;
        }
        case ppe::kJsonContainsExpr: {
            result = ParseJsonContainsExprs(expr_pb.json_contains_expr());
            break;
        }
        case ppe::kCallExpr: {
            result = ParseCallExprs(expr_pb.call_expr());
            break;
        }
            // may emit various types
        case ppe::kColumnExpr: {
            result = ParseColumnExprs(expr_pb.column_expr());
            break;
        }
        case ppe::kValueExpr: {
            result = ParseValueExprs(expr_pb.value_expr());
            break;
        }
        case ppe::kNullExpr: {
            result = ParseNullExprs(expr_pb.null_expr());
            break;
        }
        case ppe::kGisfunctionFilterExpr: {
            result =
                ParseGISFunctionFilterExprs(expr_pb.gisfunction_filter_expr());
            break;
        }
        case ppe::kTimestamptzArithCompareExpr: {
            result = ParseTimestamptzArithCompareExprs(
                expr_pb.timestamptz_arith_compare_expr());
            break;
        }
        case ppe::kElementFilterExpr: {
            ThrowInfo(UnexpectedError,
                      "ElementFilterExpr should be handled at PlanNode level, "
                      "not in ParseExprs");
        }
        case ppe::kMatchExpr: {
            result = ParseMatchExprs(expr_pb.match_expr());
            break;
        }
        case ppe::kBloomFilterExpr: {
            result = ParseBloomFilterExprs(expr_pb.bloom_filter_expr());
            break;
        }
        case ppe::kRoaringFilterExpr: {
            result = ParseRoaringFilterExprs(expr_pb.roaring_filter_expr());
            break;
        }
        default: {
            // Report only the oneof discriminant. Printing the node would put
            // the whole expression into the message, and a membership-filter
            // node carries a client blob up to 128 MiB of user values — which
            // then travels back to the client and into logs. An old QueryNode
            // that does not know a newer node type lands here, so this is
            // exactly the path a rolling upgrade exercises -- a version skew,
            // not caller input, so it must not be blamed on the request
            // (ExprInvalid is an InputError and would stop replica failover).
            ThrowInfo(UnexpectedError,
                      "unsupported or unset expr proto node (expr_case: {})",
                      static_cast<int>(expr_pb.expr_case()));
        }
    }
    if (type_check(result->type())) {
        return result;
    }
    ThrowInfo(UnexpectedError,
              "expr type check failed, actual type: {}",
              result->type());
}

std::shared_ptr<rescores::Scorer>
ProtoParser::ParseScorer(const proto::plan::ScoreFunction& function) {
    expr::TypedExprPtr expr = nullptr;
    if (function.has_filter()) {
        expr = ParseExprs(function.filter());
    }

    switch (function.type()) {
        case proto::plan::FunctionTypeWeight:
            return std::make_shared<rescores::WeightScorer>(expr,
                                                            function.weight());
        case proto::plan::FunctionTypeRandom:
            return std::make_shared<rescores::RandomScorer>(
                expr, function.weight(), function.params());
        default:
            ThrowInfo(UnexpectedError, "unknown function type");
    }
}

std::shared_ptr<rescores::Scorer>
ProtoParser::ParseScorer(std::unique_ptr<proto::plan::ScoreFunction> function) {
    AssertInfo(function != nullptr, "score function owner must not be null");
    auto bloom_blob_owners = ExtractBloomFilterBlobs(function.get());
    return ProtoParser(schema, std::move(bloom_blob_owners))
        .ParseScorer(*function);
}

std::shared_ptr<plan::PlanNode>
ProtoParser::ExtractFilterOnlyPlan(
    const std::shared_ptr<plan::PlanNode>& root_node) {
    if (!root_node) {
        return nullptr;
    }

    // Find VectorSearchNode and extract its source subtree.
    // This preserves the original plan node sequence (pre-filter nodes chain).
    std::function<std::shared_ptr<plan::PlanNode>(
        const std::shared_ptr<plan::PlanNode>&)>
        find_prefilter_subtree =
            [&](const std::shared_ptr<plan::PlanNode>& node)
        -> std::shared_ptr<plan::PlanNode> {
        if (!node) {
            return nullptr;
        }
        if (std::dynamic_pointer_cast<plan::VectorSearchNode>(node)) {
            const auto& sources = node->sources();
            if (sources.empty()) {
                return nullptr;
            }
            // Return the pre-filter subtree directly without modification
            return sources[0];
        }
        for (const auto& source : node->sources()) {
            auto result = find_prefilter_subtree(source);
            if (result) {
                return result;
            }
        }
        return nullptr;
    };

    return find_prefilter_subtree(root_node);
}

}  // namespace milvus::query
