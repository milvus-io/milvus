package optimizers

import (
	"context"
	"encoding/json"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	searchHintsKey     = "hints"
	searchRadiusKey    = "radius"
	innerIterativeHint = "inner-iterative"
)

// ResolveSearchFilterStrategy evaluates iterative filter eligibility before
// Two-Stage Search runs (Jump 1). When iterative deferred filtering is selected,
// skipTwoStage is true so Stage 1 full-segment pre-filtering is bypassed.
func ResolveSearchFilterStrategy(
	_ context.Context,
	req *querypb.SearchRequest,
	queryHook QueryHook,
	indexType string,
	scalarIndexTypeFunc func(fieldID int64) string,
) (bool, error) {
	if req == nil || req.GetReq() == nil || len(req.GetReq().GetSerializedExprPlan()) == 0 {
		return false, nil
	}
	var plan planpb.PlanNode
	if err := proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &plan); err != nil {
		return false, nil
	}
	anns := plan.GetVectorAnns()
	if anns == nil || anns.GetQueryInfo() == nil {
		return false, nil
	}
	queryInfo := anns.GetQueryInfo()
	params, hadInternal, err := decodeSanitizedSearchParams(queryInfo.GetSearchParams())
	if err != nil {
		return false, err
	}

	explicitHint := extractExplicitHint(queryInfo, params)
	if explicitHint == innerIterativeHint {
		if hadInternal {
			return true, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
		}
		return true, nil
	}

	var autoIterative bool
	var sampleRows int32
	if queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool() && anns.GetPredicates() != nil {
		if policyHook, ok := queryHook.(extension.IterativeFilterQueryHook); ok {
			effectiveIndexType := indexType
			if effectiveIndexType == "" || effectiveIndexType == common.AutoIndexName {
				if configured := paramtable.Get().AutoIndexConfig.IndexType.GetValue(); configured != "" {
					effectiveIndexType = configured
				}
			}
			_, isRange := params[searchRadiusKey]
			autoIterative, sampleRows = policyHook.ShouldUseAutoIterative(extension.FilterStrategyInput{
				CollectionID:        req.GetReq().GetCollectionID(),
				IndexType:           effectiveIndexType,
				ExplicitHint:        explicitHint,
				IsRangeSearch:       isRange,
				GlobalRefineEnabled: paramtable.Get().AutoIndexConfig.GlobalRefineEnable.GetAsBool(),
				Anns:                anns,
				ScalarIndexTypeFunc: scalarIndexTypeFunc,
			})
		}
	}

	if autoIterative {
		if err := applyAutoIterativeParams(params, true, sampleRows); err != nil {
			return false, err
		}
		return true, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
	}
	if hadInternal {
		return false, marshalUpdatedSearchParams(req, &plan, queryInfo, params)
	}
	return false, nil
}

func hasIterativeFilterSelection(req *querypb.SearchRequest) bool {
	if req == nil || req.GetReq() == nil || len(req.GetReq().GetSerializedExprPlan()) == 0 {
		return false
	}
	var plan planpb.PlanNode
	if proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &plan) != nil {
		return false
	}
	queryInfo := plan.GetVectorAnns().GetQueryInfo()
	if queryInfo == nil {
		return false
	}
	params, _, err := decodeSanitizedSearchParams(queryInfo.GetSearchParams())
	if err != nil {
		return false
	}
	if extractExplicitHint(queryInfo, params) == innerIterativeHint {
		return true
	}
	auto, _ := parseAutoIterativeFlags(queryInfo.GetSearchParams())
	return auto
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
	_, hadAuto := params[common.AutoIterativeFilterKey]
	_, hadSample := params[common.AutoIterativeSampleRowsKey]
	delete(params, common.AutoIterativeFilterKey)
	delete(params, common.AutoIterativeSampleRowsKey)
	return params, hadAuto || hadSample, nil
}

func parseAutoIterativeFlags(raw string) (bool, int32) {
	if raw == "" {
		return false, 0
	}
	var params map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &params) != nil {
		return false, 0
	}
	var enabled bool
	if rawAuto, ok := params[common.AutoIterativeFilterKey]; !ok || json.Unmarshal(rawAuto, &enabled) != nil || !enabled {
		return false, 0
	}
	var sampleRows int32
	if rawRows, ok := params[common.AutoIterativeSampleRowsKey]; ok {
		_ = json.Unmarshal(rawRows, &sampleRows)
	}
	return true, sampleRows
}

func setAutoIterativeFlag(raw string, enabled bool, sampleRows int32) (string, error) {
	params, _, err := decodeSanitizedSearchParams(raw)
	if err != nil {
		return "", err
	}
	if err := applyAutoIterativeParams(params, enabled, sampleRows); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func applyAutoIterativeParams(params map[string]json.RawMessage, enabled bool, sampleRows int32) error {
	if !enabled {
		return nil
	}
	params[common.AutoIterativeFilterKey] = json.RawMessage("true")
	if sampleRows > 0 {
		encodedRows, err := json.Marshal(sampleRows)
		if err != nil {
			return err
		}
		params[common.AutoIterativeSampleRowsKey] = encodedRows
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
