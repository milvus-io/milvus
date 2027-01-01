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
	"encoding/json"
	"strconv"

	"github.com/milvus-io/milvus/internal/util/searchutil/planview"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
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

type filterOnlyDecision uint8

const (
	checkPredicate filterOnlyDecision = iota
	allowFilterOnly
	skipFilterOnly
)

// SearchPlan holds a shard attempt's metadata and filter decision. The
// decoded expression is needed only while making the decision.
type SearchPlan struct {
	view       planview.View
	filterOnly filterOnlyDecision
	dirty      bool
}

// PrepareSearchPlan applies filter policy in memory. Write the plan only
// when dispatching a filter-only request or after final tuning.
func PrepareSearchPlan(
	req *internalpb.SearchRequest,
	applyPolicy bool,
	queryHook QueryHook,
	indexType string,
	scalarIndexTypes func(int64) []string,
) (*SearchPlan, error) {
	view, err := planview.Decode(req.GetSerializedExprPlan())
	if err != nil {
		return nil, merr.WrapErrParameterInvalid("valid serialized search plan", "no unmarshalable one", err.Error())
	}
	plan := &SearchPlan{view: view}
	anns := view.Plan.GetVectorAnns()
	queryInfo := anns.GetQueryInfo()
	if queryInfo == nil {
		return plan, nil
	}
	params, changed, err := decodeSanitizedSearchParams(queryInfo.GetSearchParams())
	if err != nil {
		return nil, err
	}

	hint, validHint := extractExplicitHint(queryInfo, params)
	_, isRange := params[searchRadiusKey]
	switch {
	case !applyPolicy || !validHint || !isKnownFilterHint(hint) || len(view.Plan.GetPlanOptions().GetIndexHints()) > 0:
		// Only strip reserved parameters. Explicit scalar index hints need
		// pre-filter index selection and must not bypass two-stage search.
	case paramtable.Get().AutoIndexConfig.AutoFilterStrategyEnable.GetAsBool():
		// The policy owns the decision even when the request has an explicit hint.
		if clearExplicitHint(queryInfo, params) {
			changed = true
		}
		policyHook, _ := queryHook.(extension.InFilterQueryHook)
		if policyHook == nil {
			policyHook = ActiveInFilterHook()
		}
		if policyHook != nil && anns.GetPredicates() != nil {
			// Keep the metadata view compact when the policy inspects the filter.
			input := shallowcopy.Message(anns)
			input.Predicates, err = plan.decodePredicate()
			if err != nil {
				return nil, err
			}
			useInFilter, sampleRows := policyHook.ShouldUseInFilter(extension.FilterStrategyInput{
				AutoFilterEnabled: true,
				IndexType:         filterIndexType(indexType),
				ExplicitHint:      hint,
				IsRangeSearch:     isRange,
				ScalarIndexTypes:  scalarIndexTypes,
				Anns:              input,
			})
			if useInFilter {
				plan.filterOnly = skipFilterOnly
				applyAutoInFilterParams(params, sampleRows)
				changed = true
			}
		}
	case hint == inFilterHint && !isRange && anns.GetPredicates() != nil:
		plan.filterOnly = skipFilterOnly
		if queryInfo.GetHints() != inFilterHint {
			queryInfo.Hints = inFilterHint
			changed = true
		}
	}

	if changed {
		encoded, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		queryInfo.SearchParams = string(encoded)
		plan.dirty = true
	}
	return plan, nil
}

func filterIndexType(indexType string) string {
	cfg := &paramtable.Get().AutoIndexConfig
	if (indexType == "" || indexType == common.AutoIndexName) && cfg.Enable.GetAsBool() {
		if configured := cfg.IndexType.GetValue(); configured != "" {
			return configured
		}
	}
	return indexType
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

func setAutoInFilterFlag(raw string, sampleRows int32) (string, error) {
	params, _, err := decodeSanitizedSearchParams(raw)
	if err != nil {
		return "", err
	}
	applyAutoInFilterParams(params, sampleRows)
	encoded, err := json.Marshal(params)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func applyAutoInFilterParams(params map[string]json.RawMessage, sampleRows int32) {
	params[common.AutoInFilterKey] = json.RawMessage("true")
	if sampleRows > 0 {
		params[common.AutoInFilterSampleRowsKey] = json.RawMessage(strconv.FormatInt(int64(sampleRows), 10))
	}
}

// Older planners can label element filters as ordinary row filters. Keep
// only the decision for the filter-only RPC.
func (p *SearchPlan) decodePredicate() (*planpb.Expr, error) {
	predicate, err := p.view.DecodePredicate()
	if err != nil {
		return nil, merr.WrapErrParameterInvalid("valid serialized search plan", "no unmarshalable one", err.Error())
	}
	p.filterOnly = allowFilterOnly
	if predicate.GetElementFilterExpr() != nil {
		p.filterOnly = skipFilterOnly
	}
	return predicate, nil
}

// PrepareFilterOnly writes sanitized parameters only when a first round is needed.
func (p *SearchPlan) PrepareFilterOnly(req *querypb.SearchRequest, effectiveSegments int) (bool, error) {
	if !shouldUseTwoStageSearch(req, effectiveSegments) {
		return false, nil
	}
	if p.filterOnly == checkPredicate {
		if _, err := p.decodePredicate(); err != nil {
			return false, err
		}
	}
	if p.filterOnly == skipFilterOnly {
		return false, nil
	}
	if err := p.writeIfChanged(req.Req); err != nil {
		return false, err
	}
	return true, nil
}

func (p *SearchPlan) writeIfChanged(req *internalpb.SearchRequest) error {
	if !p.dirty {
		return nil
	}
	serialized, err := p.view.Marshal()
	if err != nil {
		return merr.WrapErrParameterInvalid("marshalable search plan", "plan with marshal error", err.Error())
	}
	req.SerializedExprPlan = serialized
	p.dirty = false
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
