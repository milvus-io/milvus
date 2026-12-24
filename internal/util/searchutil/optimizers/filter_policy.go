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
	"math"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	searchHintsKey                     = "hints"
	searchRadiusKey                    = "radius"
	inFilterHint                       = "in_filter"
	iterativeFilterHint                = "iterative_filter"
	disableFilterHint                  = "disable"
	defaultBuiltinInFilterMaxRatio     = 0.70
	builtinInFilterMinSegmentRows      = int64(20000)
	builtinInFilterMinEligibleMultiple = int64(20)
)

func isKnownFilterHint(h string) bool {
	return h == "" || h == disableFilterHint || h == iterativeFilterHint || h == inFilterHint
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

	explicitHint := extractExplicitHint(queryInfo, params)
	if !isKnownFilterHint(explicitHint) {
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

	// autoFilterStrategy.enable == false (default):
	// 1) When an external InFilterQueryHook is installed (e.g. closed-source plugin),
	//    keep default empty hint on Pre-Filter and follow explicit hints strictly.
	// 2) When no external hook is installed (open-source Milvus), trigger built-in
	//    Fusing In-Filter on default empty hint for unindexed VarChar/String predicates
	//    on HNSW-family vector indexes, delegating sample size to Segcore's unified
	//    OffsetPredicate::SampleFilterRatio while honoring explicit hints.
	if policyHook == nil && explicitHint == "" && !isRange && anns.GetPredicates() != nil &&
		paramtable.Get().QueryNodeCfg.BuiltinInFilterEnable.GetAsBool() &&
		shouldUseBuiltinOssInFilter(effectiveIndexType, scalarIndexTypes, anns) {
		if err := applyAutoInFilterParams(params, true, 0); err != nil {
			return false, err
		}
		return true, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
	}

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

// EvaluateBuiltinSegmentInFilter applies the built-in open-source segment-level
// filter-ratio, segment-size, and topK guardrails when no external InFilterQueryHook
// is registered.
func EvaluateBuiltinSegmentInFilter(input extension.SegmentInFilterInput) bool {
	cfg := &paramtable.Get().QueryNodeCfg
	if !cfg.BuiltinInFilterEnable.GetAsBool() {
		return false
	}
	r := input.SampledFilterRatio
	if math.IsNaN(r) || math.IsInf(r, 0) || r < 0.0 || r >= 1.0 {
		return false
	}
	if input.SegmentRows > 0 && input.SegmentRows < builtinInFilterMinSegmentRows {
		return false
	}
	maxRatio := cfg.BuiltinInFilterMaxRatio.GetAsFloat()
	if math.IsNaN(maxRatio) || math.IsInf(maxRatio, 0) || maxRatio <= 0.0 || maxRatio >= 1.0 {
		maxRatio = defaultBuiltinInFilterMaxRatio
	}
	if r > maxRatio+1e-9 {
		return false
	}
	if input.SegmentRows > 0 && input.TopK > 0 {
		expectedMatches := (1.0 - r) * float64(input.SegmentRows)
		if expectedMatches+1e-6 < float64(input.TopK*builtinInFilterMinEligibleMultiple) {
			return false
		}
	}
	return true
}

func shouldUseBuiltinOssInFilter(indexType string, scalarIndexTypes func(int64) []string, anns *planpb.VectorANNS) bool {
	if anns == nil || anns.GetPredicates() == nil {
		return false
	}
	switch anns.GetVectorType() {
	case planpb.VectorType_FloatVector,
		planpb.VectorType_Float16Vector,
		planpb.VectorType_BFloat16Vector,
		planpb.VectorType_Int8Vector:
	default:
		return false
	}
	if qi := anns.GetQueryInfo(); qi != nil {
		if qi.GetGroupByFieldId() > 0 || len(qi.GetGroupByFieldIds()) > 0 ||
			qi.GetSearchIteratorV2Info() != nil || qi.GetMaterializedViewInvolved() {
			return false
		}
	}
	if !isBuiltinHnswIndexType(indexType) {
		return false
	}
	valid, matched := matchBuiltinUnindexedStringExpr(anns.GetPredicates(), scalarIndexTypes)
	return valid && matched
}

func isBuiltinHnswIndexType(indexType string) bool {
	switch strings.ToUpper(strings.TrimSpace(indexType)) {
	case "", common.AutoIndexName, "HNSW", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ":
		return true
	default:
		return false
	}
}

func isValidBuiltinOffsetColumn(col *planpb.ColumnInfo) bool {
	if col == nil || col.GetIsElementLevel() {
		return false
	}
	switch col.GetDataType() {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_Timestamptz,
		schemapb.DataType_String,
		schemapb.DataType_VarChar:
		return len(col.GetNestedPath()) == 0
	case schemapb.DataType_Array:
		return len(col.GetNestedPath()) == 0
	case schemapb.DataType_JSON:
		return true
	default:
		return false
	}
}

func isUnindexedStringTriggerColumn(col *planpb.ColumnInfo, scalarIndexTypes func(int64) []string) bool {
	if col == nil || col.GetIsPrimaryKey() || col.GetIsElementLevel() || len(col.GetNestedPath()) > 0 {
		return false
	}
	if col.GetDataType() != schemapb.DataType_VarChar && col.GetDataType() != schemapb.DataType_String {
		return false
	}
	if scalarIndexTypes != nil && col.GetFieldId() > 0 {
		for _, idx := range scalarIndexTypes(col.GetFieldId()) {
			if strings.TrimSpace(idx) != "" {
				return false
			}
		}
	}
	return true
}

func isSupportedBuiltinUnaryRangeOp(op planpb.OpType) bool {
	switch op {
	case planpb.OpType_Equal,
		planpb.OpType_NotEqual,
		planpb.OpType_GreaterThan,
		planpb.OpType_GreaterEqual,
		planpb.OpType_LessThan,
		planpb.OpType_LessEqual,
		planpb.OpType_PrefixMatch,
		planpb.OpType_PostfixMatch,
		planpb.OpType_InnerMatch,
		planpb.OpType_Match,
		planpb.OpType_RegexMatch:
		return true
	default:
		return false
	}
}

// matchBuiltinUnindexedStringExpr verifies that the entire predicate tree is
// offset-evaluable (valid == true) and contains at least one unindexed non-PK
// VarChar/String comparison, range, IN, or pattern-match leaf (matched == true).
func matchBuiltinUnindexedStringExpr(expr *planpb.Expr, scalarIndexTypes func(int64) []string) (valid bool, matched bool) {
	if expr == nil {
		return false, false
	}
	switch node := expr.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		be := node.BinaryExpr
		if be == nil || (be.GetOp() != planpb.BinaryExpr_LogicalAnd && be.GetOp() != planpb.BinaryExpr_LogicalOr) {
			return false, false
		}
		okL, hitL := matchBuiltinUnindexedStringExpr(be.GetLeft(), scalarIndexTypes)
		if !okL {
			return false, false
		}
		okR, hitR := matchBuiltinUnindexedStringExpr(be.GetRight(), scalarIndexTypes)
		return okR, okR && (hitL || hitR)
	case *planpb.Expr_UnaryExpr:
		ue := node.UnaryExpr
		if ue == nil || ue.GetOp() != planpb.UnaryExpr_Not {
			return false, false
		}
		return matchBuiltinUnindexedStringExpr(ue.GetChild(), scalarIndexTypes)
	case *planpb.Expr_UnaryRangeExpr:
		ure := node.UnaryRangeExpr
		if ure == nil || !isSupportedBuiltinUnaryRangeOp(ure.GetOp()) || !isValidBuiltinOffsetColumn(ure.GetColumnInfo()) {
			return false, false
		}
		return true, isUnindexedStringTriggerColumn(ure.GetColumnInfo(), scalarIndexTypes)
	case *planpb.Expr_BinaryRangeExpr:
		bre := node.BinaryRangeExpr
		if bre == nil || !isValidBuiltinOffsetColumn(bre.GetColumnInfo()) {
			return false, false
		}
		return true, isUnindexedStringTriggerColumn(bre.GetColumnInfo(), scalarIndexTypes)
	case *planpb.Expr_TermExpr:
		te := node.TermExpr
		if te == nil || !isValidBuiltinOffsetColumn(te.GetColumnInfo()) {
			return false, false
		}
		return true, isUnindexedStringTriggerColumn(te.GetColumnInfo(), scalarIndexTypes)
	case *planpb.Expr_NullExpr:
		ne := node.NullExpr
		if ne == nil || !isValidBuiltinOffsetColumn(ne.GetColumnInfo()) {
			return false, false
		}
		return true, false
	case *planpb.Expr_JsonContainsExpr:
		jce := node.JsonContainsExpr
		if jce == nil || jce.GetOp() == planpb.JSONContainsExpr_Invalid || !isValidBuiltinOffsetColumn(jce.GetColumnInfo()) {
			return false, false
		}
		return true, false
	case *planpb.Expr_ExistsExpr:
		ee := node.ExistsExpr
		if ee == nil || !isValidBuiltinOffsetColumn(ee.GetInfo()) {
			return false, false
		}
		return true, false
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		bae := node.BinaryArithOpEvalRangeExpr
		if bae == nil || !isValidBuiltinOffsetColumn(bae.GetColumnInfo()) {
			return false, false
		}
		return true, false
	default:
		return false, false
	}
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

// inspectInFilterSearchParams parses auto in-filter flags and explicit
// in_filter hints in a single JSON unmarshal pass before queryHook.Run.
func inspectInFilterSearchParams(queryInfo *planpb.QueryInfo, isSecondStageSearch bool) (autoInFilter bool, sampleRows int32, explicitInFilter bool) {
	if queryInfo == nil {
		return false, 0, false
	}
	explicitInFilter = queryInfo.GetHints() == inFilterHint
	raw := queryInfo.GetSearchParams()
	if raw == "" {
		return false, 0, explicitInFilter
	}
	var params map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &params) != nil {
		return false, 0, explicitInFilter
	}
	if !explicitInFilter && extractExplicitHint(queryInfo, params) == inFilterHint {
		explicitInFilter = true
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
	return autoInFilter, sampleRows, explicitInFilter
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

func extractExplicitHint(queryInfo *planpb.QueryInfo, params map[string]json.RawMessage) string {
	if h := queryInfo.GetHints(); h != "" {
		return h
	}
	if raw, ok := params[searchHintsKey]; ok {
		var h string
		if json.Unmarshal(raw, &h) == nil {
			return h
		}
	}
	return ""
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
