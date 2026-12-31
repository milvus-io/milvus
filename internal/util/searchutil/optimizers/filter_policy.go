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

package optimizers

import (
	"context"
	"encoding/json"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	searchHintsKey    = "hints"
	searchRadiusKey   = "radius"
	inFilterHint      = "in_filter"
	disableFilterHint = "disable"
)

func isKnownFilterHint(h string) bool {
	return h == "" || h == disableFilterHint || h == inFilterHint
}

// ResolveSearchFilterStrategy evaluates in-filter eligibility before Two-Stage
// Search runs. When autoFilterStrategy.enable is true, the installed
// InFilterQueryHook owns the decision regardless of any explicit request hint;
// when false (the default), only an explicit "in_filter" hint enables in-filter.
func ResolveSearchFilterStrategy(
	_ context.Context,
	req *querypb.SearchRequest,
	queryHook QueryHook,
	indexType string,
	scalarIndexTypes func(int64) []string,
) (bool, error) {
	if req == nil || req.GetReq() == nil {
		return false, nil
	}
	if req.GetReq().GetIsAdvanced() {
		return false, SanitizeSearchRequestInternalParams(req.GetReq())
	}
	if len(req.GetReq().GetSerializedExprPlan()) == 0 {
		return false, nil
	}
	var plan planpb.PlanNode
	if proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &plan) != nil {
		return false, nil
	}
	anns := plan.GetVectorAnns()
	queryInfo := anns.GetQueryInfo()
	if queryInfo == nil {
		return false, nil
	}
	params, hadInternal, err := decodeSanitizedSearchParams(queryInfo.GetSearchParams())
	if err != nil {
		return false, err
	}

	explicitHint, validHint := extractExplicitHint(queryInfo, params)
	if !validHint || !isKnownFilterHint(explicitHint) {
		if hadInternal {
			return false, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		return false, nil
	}

	// Explicit scalar index_hints require pre-filter scalar index selection
	// (and strict enforcement), so auto in_filter must not take over or skip
	// two-stage search.
	if len(plan.GetPlanOptions().GetIndexHints()) > 0 {
		if hadInternal {
			return false, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		return false, nil
	}

	policyHook, _ := queryHook.(extension.InFilterQueryHook)
	if policyHook == nil {
		policyHook = ActiveInFilterHook()
	}
	autoFilterEnabled := paramtable.Get().AutoIndexConfig.AutoFilterStrategyEnable.GetAsBool()
	_, isRange := params[searchRadiusKey]
	effectiveIndexType := indexType
	if effectiveIndexType == "" || effectiveIndexType == common.AutoIndexName {
		if paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
			if configured := paramtable.Get().AutoIndexConfig.IndexType.GetValue(); configured != "" {
				effectiveIndexType = configured
			}
		}
	}

	if autoFilterEnabled {
		hadExplicitHint := clearExplicitHint(queryInfo, params)
		var useInFilter bool
		var sampleRows int32
		if policyHook != nil && anns.GetPredicates() != nil {
			useInFilter, sampleRows = policyHook.ShouldUseInFilter(extension.FilterStrategyInput{
				AutoFilterEnabled: true,
				IndexType:         effectiveIndexType,
				ExplicitHint:      explicitHint,
				IsRangeSearch:     isRange,
				ScalarIndexTypes:  scalarIndexTypes,
				Anns:              anns,
			})
		}
		if useInFilter {
			if err := applyAutoInFilterParams(params, true, sampleRows); err != nil {
				return false, err
			}
			return true, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		if hadInternal || hadExplicitHint {
			return false, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		return false, nil
	}

	// autoFilterStrategy.enable == false (default): strictly follow explicit request hint.
	useInFilter := explicitHint == inFilterHint && !isRange && anns.GetPredicates() != nil
	if useInFilter {
		needUpdate := hadInternal
		if queryInfo.GetHints() != inFilterHint {
			queryInfo.Hints = inFilterHint
			needUpdate = true
		}
		if needUpdate {
			return true, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		return true, nil
	}
	if hadInternal {
		return false, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
	}
	return false, nil
}

func clearExplicitHint(queryInfo *planpb.QueryInfo, params map[string]json.RawMessage) bool {
	var cleared bool
	if queryInfo.GetHints() != "" && !queryInfo.GetMaterializedViewInvolved() {
		queryInfo.Hints = ""
		cleared = true
	}
	if _, ok := params[searchHintsKey]; ok {
		delete(params, searchHintsKey)
		cleared = true
	}
	return cleared
}

func decodeSanitizedSearchParams(raw string) (map[string]json.RawMessage, bool, error) {
	if raw == "" {
		return make(map[string]json.RawMessage), false, nil
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &params); err != nil {
		return nil, false, merr.WrapErrParameterInvalidMsg("invalid search params: %s", err)
	}
	if params == nil {
		params = make(map[string]json.RawMessage)
	}
	_, hadAuto := params[common.AutoInFilterKey]
	_, hadSample := params[common.AutoInFilterSampleRowsKey]
	delete(params, common.AutoInFilterKey)
	delete(params, common.AutoInFilterSampleRowsKey)
	return params, hadAuto || hadSample, nil
}

// inspectInFilterSearchParams parses auto in-filter flags and validates explicit
// hints in a single JSON unmarshal pass before queryHook.Run overwrites SearchParams.
func inspectInFilterSearchParams(queryInfo *planpb.QueryInfo, isSecondStageSearch bool) (autoInFilter bool, sampleRows int32, explicitInFilter bool, err error) {
	if queryInfo == nil {
		return false, 0, false, nil
	}
	topHint := queryInfo.GetHints()
	if !isKnownFilterHint(topHint) {
		return false, 0, false, merr.WrapErrParameterInvalidMsg("hints: %s not supported", topHint)
	}
	explicitInFilter = topHint == inFilterHint
	raw := queryInfo.GetSearchParams()
	if raw == "" {
		return false, 0, explicitInFilter, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &params) != nil {
		return false, 0, explicitInFilter, nil
	}
	if topHint == "" {
		hint, ok := extractExplicitHint(queryInfo, params)
		if !ok || !isKnownFilterHint(hint) {
			return false, 0, false, merr.WrapErrParameterInvalidMsg("hints: %s not supported", hint)
		}
		if hint == inFilterHint {
			explicitInFilter = true
		}
	}
	if !isSecondStageSearch {
		var enabled bool
		if rawAuto, ok := params[common.AutoInFilterKey]; ok && json.Unmarshal(rawAuto, &enabled) == nil && enabled {
			autoInFilter = true
			if rawRows, ok := params[common.AutoInFilterSampleRowsKey]; ok {
				_ = json.Unmarshal(rawRows, &sampleRows)
			}
		}
	}
	return autoInFilter, sampleRows, explicitInFilter, nil
}

func setAutoInFilterFlag(raw string, enabled bool, sampleRows int32) (string, error) {
	params, _, err := decodeSanitizedSearchParams(raw)
	if err != nil {
		return "", err
	}
	if err := applyAutoInFilterParams(params, enabled, sampleRows); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func applyAutoInFilterParams(params map[string]json.RawMessage, enabled bool, sampleRows int32) error {
	if !enabled {
		return nil
	}
	params[common.AutoInFilterKey] = json.RawMessage("true")
	if sampleRows > 0 {
		encodedRows, err := json.Marshal(sampleRows)
		if err != nil {
			return err
		}
		params[common.AutoInFilterSampleRowsKey] = encodedRows
	}
	return nil
}

func marshalUpdatedSearchParams(
	req *querypb.SearchRequest,
	plan *planpb.PlanNode,
	queryInfo *planpb.QueryInfo,
	params map[string]json.RawMessage,
) error {
	encoded, err := json.Marshal(params)
	if err != nil {
		return err
	}
	queryInfo.SearchParams = string(encoded)
	serialized, err := proto.Marshal(plan)
	if err != nil {
		return merr.WrapErrParameterInvalid("marshalable search plan", "plan with marshal error", err.Error())
	}
	req.Req.SerializedExprPlan = serialized
	return nil
}

func extractExplicitHint(queryInfo *planpb.QueryInfo, params map[string]json.RawMessage) (string, bool) {
	if h := queryInfo.GetHints(); h != "" {
		return h, true
	}
	if raw, ok := params[searchHintsKey]; ok {
		var h string
		if json.Unmarshal(raw, &h) != nil {
			return string(raw), false
		}
		return h, true
	}
	return "", true
}

// SanitizeSearchRequestInternalParams strips reserved internal __auto_in_filter*
// keys from a search request (including every SubSearchRequest of a HybridSearch).
func SanitizeSearchRequestInternalParams(req *internalpb.SearchRequest) error {
	if req == nil {
		return nil
	}
	if req.GetIsAdvanced() {
		for _, sub := range req.GetSubReqs() {
			if sub == nil || len(sub.GetSerializedExprPlan()) == 0 {
				continue
			}
			sanitized, changed, err := sanitizeSerializedPlanBytes(sub.GetSerializedExprPlan())
			if err != nil {
				return err
			}
			if changed {
				sub.SerializedExprPlan = sanitized
			}
		}
		return nil
	}
	if len(req.GetSerializedExprPlan()) == 0 {
		return nil
	}
	sanitized, changed, err := sanitizeSerializedPlanBytes(req.GetSerializedExprPlan())
	if err != nil {
		return err
	}
	if changed {
		req.SerializedExprPlan = sanitized
	}
	return nil
}

func sanitizeSerializedPlanBytes(serialized []byte) ([]byte, bool, error) {
	var plan planpb.PlanNode
	if proto.Unmarshal(serialized, &plan) != nil {
		return serialized, false, nil
	}
	queryInfo := plan.GetVectorAnns().GetQueryInfo()
	if queryInfo == nil {
		return serialized, false, nil
	}
	params, hadInternal, err := decodeSanitizedSearchParams(queryInfo.GetSearchParams())
	if err != nil {
		return nil, false, err
	}
	if !hadInternal {
		return serialized, false, nil
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return nil, false, err
	}
	queryInfo.SearchParams = string(encoded)
	updated, err := proto.Marshal(&plan)
	if err != nil {
		return nil, false, merr.WrapErrParameterInvalid("marshalable search plan", "plan with marshal error", err.Error())
	}
	return updated, true, nil
}
