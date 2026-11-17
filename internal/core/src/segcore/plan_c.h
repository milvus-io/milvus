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

#pragma once

#ifdef __cplusplus
extern "C" {
#endif

#include <stdint.h>
#include <stdbool.h>

#include "common/common_type_c.h"
#include "segcore/collection_c.h"

typedef void* CSearchPlan;
typedef void* CPlaceholderGroup;
typedef void* CRetrievePlan;

// Note: serialized_expr_plan is of binary format
CStatus
CreateSearchPlanByExpr(CCollection c_col,
                       const void* serialized_expr_plan,
                       const int64_t size,
                       CSearchPlan* res_plan);

CStatus
ParsePlaceholderGroup(CSearchPlan c_plan,
                      const void* placeholder_group_blob,
                      const int64_t blob_size,
                      CPlaceholderGroup* res_placeholder_group);

int64_t
GetNumOfQueries(CPlaceholderGroup placeholder_group);

int64_t
GetTopK(CSearchPlan plan);

int64_t
GetGroupSize(CSearchPlan plan);

void
SetSearchPlanTakeForOutputAllowed(CSearchPlan plan, bool allowed);

CStatus
GetFieldID(CSearchPlan plan, int64_t* field_id);

const char*
GetMetricType(CSearchPlan plan);

bool
HasTargetEntries(CSearchPlan plan);

void
SetMetricType(CSearchPlan plan, const char* metric_type);

// Execution feature bits the plan recorded across every segment it ran on
// (milvus::FeatureBit), or 0 when the plan does not collect them.
uint64_t
GetSearchPlanFeatureBits(CSearchPlan plan);

uint64_t
GetRetrievePlanFeatureBits(CRetrievePlan plan);

int32_t
GetSearchPlanExplainLevel(CSearchPlan plan);

int32_t
GetRetrievePlanExplainLevel(CRetrievePlan plan);

void
DeleteSearchPlan(CSearchPlan plan);

void
DeletePlaceholderGroup(CPlaceholderGroup placeholder_group);

CStatus
CreateRetrievePlanByExpr(CCollection c_col,
                         const void* serialized_expr_plan,
                         const int64_t size,
                         CRetrievePlan* res_plan);

void
DeleteRetrievePlan(CRetrievePlan plan);

void
SetRetrievePlanTakeForOutputAllowed(CRetrievePlan plan, bool allowed);

typedef enum CRetrieveMode {
    RetrieveModeNormal = 0,
    RetrieveModeCandidates = 1,
} CRetrieveMode;

// Set before using the request-local plan concurrently. Does not change its
// Query limit or output fields. Candidates mode supports plain document Query.
CStatus
SetRetrievePlanMode(CRetrievePlan plan, CRetrieveMode mode);

bool
ShouldIgnoreNonPk(CRetrievePlan plan);

#ifdef __cplusplus
}
#endif
