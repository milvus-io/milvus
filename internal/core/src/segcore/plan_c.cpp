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

#include <algorithm>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string.h>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "NamedType/underlying_functionalities.hpp"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/IndexMeta.h"
#include "common/QueryInfo.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "query/SearchBruteForce.h"
#include "segcore/Collection.h"
#include "segcore/plan_c.h"

// Note: serialized_expr_plan is of binary format
CStatus
CreateSearchPlanByExpr(CCollection c_col,
                       const void* serialized_expr_plan,
                       const int64_t size,
                       CSearchPlan* res_plan) {
    auto col = static_cast<milvus::segcore::Collection*>(c_col);
    auto schema = col->get_schema();

    try {
        auto res = milvus::query::CreateSearchPlanByExpr(
            schema, serialized_expr_plan, size);
        auto col_index_meta = col->get_index_meta();
        auto field_id = milvus::query::GetFieldID(res.get());
        // A collection loaded while it had no vector field and no index
        // carries no index meta at all. Once a vector field is added to it,
        // a search on that field is in the same state as a search on any
        // vector field whose index is not loaded.
        if (col_index_meta == nullptr ||
            !col_index_meta->HasField(milvus::FieldId(field_id))) {
            auto status = CStatus();
            status.error_code = milvus::FieldNotLoaded;
            auto field_name =
                (*schema)[milvus::FieldId(field_id)].get_name().get();
            std::string err_msg =
                "field index of the field: " + field_name +
                " is not loaded, please reload the collection";
            status.error_msg = strdup(err_msg.c_str());
            *res_plan = nullptr;
            return status;
        }

        auto field_index_meta =
            col_index_meta->GetFieldIndexMeta(milvus::FieldId(field_id));
        auto& search_info = res->plan_node_->search_info_;
        search_info.metric_type_ = field_index_meta.GeMetricType();
        milvus::query::PopulateBruteForceIndexParams(search_info,
                                                     field_index_meta);

        auto status = CStatus();
        status.error_code = milvus::Success;
        status.error_msg = "";
        auto plan = (CSearchPlan)res.release();
        *res_plan = plan;
        return status;
    } catch (milvus::SegcoreError& e) {
        auto status = CStatus();
        status.error_code = e.get_error_code();
        status.error_msg = strdup(e.what());
        *res_plan = nullptr;
        return status;
    } catch (std::exception& e) {
        *res_plan = nullptr;
        return milvus::FailureCStatus(&e);
    } catch (...) {
        *res_plan = nullptr;
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

CStatus
ParsePlaceholderGroup(CSearchPlan c_plan,
                      const void* placeholder_group_blob,
                      const int64_t blob_size,
                      CPlaceholderGroup* res_placeholder_group) {
    auto plan = (milvus::query::Plan*)c_plan;

    try {
        auto res = milvus::query::ParsePlaceholderGroup(
            plan, (const uint8_t*)(placeholder_group_blob), blob_size);

        auto status = CStatus();
        status.error_code = milvus::Success;
        status.error_msg = "";
        auto group = (CPlaceholderGroup)res.release();
        *res_placeholder_group = group;
        return status;
    } catch (std::exception& e) {
        *res_placeholder_group = nullptr;
        return milvus::FailureCStatus(&e);
    } catch (...) {
        *res_placeholder_group = nullptr;
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

int64_t
GetNumOfQueries(CPlaceholderGroup placeholder_group) {
    auto res = milvus::query::GetNumOfQueries(
        static_cast<milvus::query::PlaceholderGroup*>(placeholder_group));
    return res;
}

int64_t
GetTopK(CSearchPlan plan) {
    auto res = milvus::query::GetTopK(static_cast<milvus::query::Plan*>(plan));
    return res;
}

uint64_t
GetSearchPlanFeatureBits(CSearchPlan c_plan) {
    auto plan = static_cast<milvus::query::Plan*>(c_plan);
    if (plan == nullptr || plan->plan_node_ == nullptr) {
        return 0;
    }
    const auto& recorder = plan->plan_node_->plan_options_.feature_recorder;
    return recorder ? recorder->Bits() : 0;
}

uint64_t
GetRetrievePlanFeatureBits(CRetrievePlan c_plan) {
    auto plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
    if (plan == nullptr || plan->plan_node_ == nullptr) {
        return 0;
    }
    const auto& recorder = plan->plan_node_->plan_options_.feature_recorder;
    return recorder ? recorder->Bits() : 0;
}

int32_t
GetSearchPlanExplainLevel(CSearchPlan c_plan) {
    auto plan = static_cast<milvus::query::Plan*>(c_plan);
    if (plan == nullptr || plan->plan_node_ == nullptr) {
        return static_cast<int32_t>(
            milvus::proto::plan::ExplainLevel::ExplainLevelNone);
    }
    return static_cast<int32_t>(plan->plan_node_->plan_options_.explain_level);
}

int32_t
GetRetrievePlanExplainLevel(CRetrievePlan c_plan) {
    auto plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
    if (plan == nullptr || plan->plan_node_ == nullptr) {
        return static_cast<int32_t>(
            milvus::proto::plan::ExplainLevel::ExplainLevelNone);
    }
    return static_cast<int32_t>(plan->plan_node_->plan_options_.explain_level);
}

int64_t
GetGroupSize(CSearchPlan plan) {
    auto search_plan = static_cast<milvus::query::Plan*>(plan);
    return search_plan->plan_node_->search_info_.KeptGroupSize();
}

void
SetSearchPlanTakeForOutputAllowed(CSearchPlan plan, bool allowed) {
    auto search_plan = static_cast<milvus::query::Plan*>(plan);
    search_plan->take_for_output_allowed_ = allowed;
}

CStatus
GetFieldID(CSearchPlan plan, int64_t* field_id) {
    try {
        auto p = static_cast<const milvus::query::Plan*>(plan);
        *field_id = milvus::query::GetFieldID(p);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

const char*
GetMetricType(CSearchPlan plan) {
    auto search_plan = static_cast<milvus::query::Plan*>(plan);
    auto& metric_str = search_plan->plan_node_->search_info_.metric_type_;
    return strdup(metric_str.c_str());
}

bool
HasTargetEntries(CSearchPlan plan) {
    auto search_plan = static_cast<milvus::query::Plan*>(plan);
    return !search_plan->target_entries_.empty();
}

void
SetMetricType(CSearchPlan plan, const char* metric_type) {
    auto search_plan = static_cast<milvus::query::Plan*>(plan);
    if (search_plan->plan_node_->search_info_.metric_type_ == "") {
        search_plan->plan_node_->search_info_.metric_type_ =
            std::string(metric_type);
    }
}

void
DeleteSearchPlan(CSearchPlan cPlan) {
    auto plan = static_cast<milvus::query::Plan*>(cPlan);
    delete plan;
}

void
DeletePlaceholderGroup(CPlaceholderGroup cPlaceholder_group) {
    auto placeHolder_group =
        static_cast<milvus::query::PlaceholderGroup*>(cPlaceholder_group);
    delete placeHolder_group;
}

CStatus
CreateRetrievePlanByExpr(CCollection c_col,
                         const void* serialized_expr_plan,
                         const int64_t size,
                         CRetrievePlan* res_plan) {
    auto col = static_cast<milvus::segcore::Collection*>(c_col);

    try {
        auto res = milvus::query::CreateRetrievePlanByExpr(
            col->get_schema(), serialized_expr_plan, size);

        auto status = CStatus();
        status.error_code = milvus::Success;
        status.error_msg = "";
        auto plan = (CRetrievePlan)res.release();
        *res_plan = plan;
        return status;
    } catch (milvus::SegcoreError& e) {
        auto status = CStatus();
        status.error_code = e.get_error_code();
        status.error_msg = strdup(e.what());
        *res_plan = nullptr;
        return status;
    } catch (std::exception& e) {
        *res_plan = nullptr;
        return milvus::FailureCStatus(&e);
    } catch (...) {
        *res_plan = nullptr;
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

void
DeleteRetrievePlan(CRetrievePlan c_plan) {
    auto plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
    delete plan;
}

void
SetRetrievePlanTakeForOutputAllowed(CRetrievePlan c_plan, bool allowed) {
    auto plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
    plan->take_for_output_allowed_ = allowed;
}

CStatus
SetRetrievePlanMode(CRetrievePlan c_plan, CRetrieveMode mode) {
    try {
        AssertInfo(c_plan != nullptr, "retrieve plan is null");
        AssertInfo(mode == RetrieveModeNormal || mode == RetrieveModeCandidates,
                   "invalid retrieve mode: {}",
                   static_cast<int>(mode));
        auto* plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
        plan->mode_ = mode == RetrieveModeCandidates
                          ? milvus::query::RetrieveMode::Candidates
                          : milvus::query::RetrieveMode::Normal;
        return CStatus{milvus::Success, ""};
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

bool
ShouldIgnoreNonPk(CRetrievePlan c_plan) {
    auto plan = static_cast<milvus::query::RetrievePlan*>(c_plan);
    if (plan->mode_ == milvus::query::RetrieveMode::Candidates) {
        return true;
    }
    // ORDER BY queries must not use two-phase retrieval: the pipeline
    // returns data in a positional layout [pk, orderby, remaining] that
    // the Go-side Remap depends on.  RetrieveByOffsets would re-fetch
    // via FillTargetEntry in field_ids_ order, breaking that layout.
    if (plan->plan_node_ && plan->plan_node_->has_order_by_) {
        return false;
    }
    auto pk_field = plan->schema_->get_primary_field_id();
    auto only_contain_pk = pk_field.has_value() &&
                           plan->field_ids_.size() == 1 &&
                           pk_field.value() == plan->field_ids_[0];
    return !only_contain_pk;
}
