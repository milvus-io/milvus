package optimizers

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// QueryHook is extension.QueryHook: the tuning hook a queryNode.soPath plug-in
// exports, or the one a distribution compiled in. It lives in pkg/extension so
// a distribution can implement it; every consumer in the tree keeps this name.
type QueryHook = extension.QueryHook

// OptimizeSearchParams optimizes search parameters using the query hook and applies Knowhere search defaults.
// numSegments is the effective segment number, pre-computed by the caller via CalculateEffectiveSegmentNum.
// isSecondStageSearch is true for the vector search stage of two-stage search, refer to delegator_twostage.go.
// At this time, we need to set WithFilterKey to false to allow some aggressive optimizations.
func OptimizeSearchParams(ctx context.Context, req *querypb.SearchRequest, queryHook QueryHook, numSegments int, isSecondStageSearch bool, dimFunc func(fieldID int64) int64, indexType string) (*querypb.SearchRequest, error) {
	useQueryHook := queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool()
	useKnowhereDefaults := paramtable.Get().KnowhereConfig.Enable.GetAsBool() &&
		paramtable.Get().KnowhereConfig.HasIndexParams(indexType, paramtable.SearchStage)
	if !useQueryHook {
		req.Req.IsTopkReduce = false
		req.Req.IsRecallEvaluation = false
	}

	collectionId := req.GetReq().GetCollectionID()
	log := mlog.With(mlog.Int64("collection", collectionId))

	serializedPlan := req.GetReq().GetSerializedExprPlan()
	// plan not found
	if serializedPlan == nil {
		if !useQueryHook && !useKnowhereDefaults {
			return req, nil
		}
		log.Warn(ctx, "serialized plan not found")
		return req, merr.WrapErrParameterInvalid("serialized search plan", "nil")
	}

	channelNum := req.GetTotalChannelNum()
	// not set, change to conservative channel num 1
	if channelNum <= 0 {
		channelNum = 1
	}

	plan := planpb.PlanNode{}
	err := proto.Unmarshal(serializedPlan, &plan)
	if err != nil {
		log.Warn(ctx, "failed to unmarshal plan", mlog.Err(err))
		return nil, merr.WrapErrParameterInvalid("valid serialized search plan", "no unmarshalable one", err.Error())
	}

	switch plan.GetNode().(type) {
	case *planpb.PlanNode_VectorAnns:
		queryInfo := plan.GetVectorAnns().GetQueryInfo()
		if queryInfo == nil {
			return nil, merr.WrapErrParameterInvalidMsg("missing search query info")
		}
		var params map[string]any
		var autoIterative bool
		var autoSampleRows int32
		if !isSecondStageSearch {
			autoIterative, autoSampleRows = parseAutoIterativeFlags(queryInfo.GetSearchParams())
		}
		explicitIterative := isExplicitInnerIterative(queryInfo)
		if explicitIterative && queryInfo.GetHints() == "" {
			queryInfo.Hints = innerIterativeHint
		}
		if useQueryHook {
			// use shardNum * segments num in shard to estimate total segment number
			estSegmentNum := numSegments * int(channelNum)
			metrics.QueryNodeSearchHitSegmentNum.WithLabelValues(paramtable.GetStringNodeID(), fmt.Sprint(collectionId), metrics.SearchLabel).Observe(float64(estSegmentNum))

			withFilter := (plan.GetVectorAnns().GetPredicates() != nil)
			params = map[string]any{
				common.TopKKey:         queryInfo.GetTopk(),
				common.SearchParamKey:  queryInfo.GetSearchParams(),
				common.SegmentNumKey:   estSegmentNum,
				common.WithFilterKey:   withFilter && !isSecondStageSearch,
				common.DataTypeKey:     int32(plan.GetVectorAnns().GetVectorType()),
				common.WithOptimizeKey: paramtable.Get().AutoIndexConfig.EnableOptimize.GetAsBool() && req.GetReq().GetIsTopkReduce() && queryInfo.GetGroupByFieldId() < 0,
				common.CollectionKey:   req.GetReq().GetCollectionID(),
				common.RecallEvalKey:   req.GetReq().GetIsRecallEvaluation(),
			}
			if withFilter && channelNum > 1 {
				params[common.ChannelNumKey] = channelNum
			}
			globalRefineEnable := paramtable.Get().AutoIndexConfig.GlobalRefineEnable.GetAsBool() && !autoIterative && !explicitIterative
			// Only check dim threshold and other conditions when global refine is enabled to reduce overhead
			if globalRefineEnable && (req.GetReq().GetSearchType() == internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER || req.GetReq().GetSearchType() == internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER) {
				isFloatVector := plan.GetVectorAnns().GetVectorType() <= planpb.VectorType_BFloat16Vector && plan.GetVectorAnns().GetVectorType() >= planpb.VectorType_FloatVector
				minDimThreshold := paramtable.Get().AutoIndexConfig.GlobalRefineMinDimThreshold.GetAsInt64()
				// Disable global refine for group_by, non-float vector queries, and low-dimension vectors
				if queryInfo.GetGroupByFieldId() < 0 && isFloatVector && dimFunc(plan.GetVectorAnns().GetFieldId()) >= minDimThreshold {
					params[common.SearchTopkRatioKey] = float32(paramtable.Get().AutoIndexConfig.GlobalRefineSearchTopkRatio.GetAsFloat())
					params[common.RefineTopkRatioKey] = float32(paramtable.Get().AutoIndexConfig.GlobalRefineRefineTopkRatio.GetAsFloat())
				}
			}
			err := queryHook.Run(params)
			if err != nil {
				log.Warn(ctx, "failed to execute queryHook", mlog.Err(err))
				return nil, merr.WrapErrServiceUnavailable(err.Error(), "queryHook execution failed")
			}
			finalTopk := params[common.TopKKey].(int64)
			isTopkReduce := req.GetReq().GetIsTopkReduce() && (finalTopk < queryInfo.GetTopk()) && !isSecondStageSearch
			queryInfo.Topk = finalTopk
			// Pass global refine decision to C++ via proto after hook validation
			if globalRefineVal, ok := params[common.GlobalRefineKey]; ok && globalRefineVal.(bool) {
				queryInfo.SearchTopkRatio = params[common.SearchTopkRatioKey].(float32)
				queryInfo.RefineTopkRatio = params[common.RefineTopkRatioKey].(float32)
				metrics.QueryNodeGlobalRefineCount.WithLabelValues(paramtable.GetStringNodeID(), fmt.Sprint(collectionId)).Inc()
			} else {
				queryInfo.SearchTopkRatio = 0
				queryInfo.RefineTopkRatio = 0
			}
			req.Req.IsTopkReduce = isTopkReduce
			if isRecallEvaluation, ok := params[common.RecallEvalKey]; ok {
				req.Req.IsRecallEvaluation = isRecallEvaluation.(bool) && queryInfo.GetGroupByFieldId() < 0
			} else {
				req.Req.IsRecallEvaluation = false
			}
		}

		if useKnowhereDefaults {
			if params == nil {
				params = map[string]any{common.SearchParamKey: queryInfo.GetSearchParams()}
			}
			if err := paramtable.Get().KnowhereConfig.MergeIndexParamsJSON(indexType, paramtable.SearchStage, params); err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("invalid search params: %s", err.Error())
			}
		}
		if params != nil {
			queryInfo.SearchParams = params[common.SearchParamKey].(string)
		}
		if autoIterative {
			updatedSearchParams, err := setAutoIterativeFlag(queryInfo.GetSearchParams(), true, autoSampleRows)
			if err != nil {
				return nil, err
			}
			queryInfo.SearchParams = updatedSearchParams
		}

		changed, err := applyStrictGroupSettings(ctx, queryInfo)
		if err != nil {
			return nil, err
		}
		if useQueryHook || useKnowhereDefaults || changed || autoIterative || explicitIterative {
			serializedExprPlan, err := proto.Marshal(&plan)
			if err != nil {
				log.Warn(ctx, "failed to marshal optimized plan", mlog.Err(err))
				return nil, merr.WrapErrParameterInvalid("marshalable search plan", "plan with marshal error", err.Error())
			}
			req.Req.SerializedExprPlan = serializedExprPlan
		}
		log.Debug(ctx, "optimized search params done", mlog.Any("queryInfo", queryInfo))
	default:
		log.Warn(ctx, "not supported node type", mlog.String("nodeType", fmt.Sprintf("%T", plan.GetNode())))
	}
	return req, nil
}

// CalculateEffectiveSegmentNum delegates to queryHook.CalculateEffectiveSegmentNum when
// a hook is available; otherwise returns len(rowCounts) (the raw sealed segment count).
func CalculateEffectiveSegmentNum(queryHook QueryHook, rowCounts []int64, topk int64) int {
	if queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
		return queryHook.CalculateEffectiveSegmentNum(rowCounts, topk)
	}
	return len(rowCounts)
}

// ShouldUseTwoStageSearch determines if two-stage search should be used for this request
// based on paramtable config, segment count, topk, and search type.
func ShouldUseTwoStageSearch(req *querypb.SearchRequest, effectiveSegmentNum int) bool {
	if !paramtable.Get().AutoIndexConfig.TwoStageSearchEnabled.GetAsBool() {
		return false
	}
	if effectiveSegmentNum < paramtable.Get().AutoIndexConfig.TwoStageSearchMinNumSegments.GetAsInt() || req.GetReq().GetTopk() < paramtable.Get().AutoIndexConfig.TwoStageSearchMinTopk.GetAsInt64() {
		return false
	}
	return req.GetReq().GetSearchType() == internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER
}

// applyStrictGroupSettings runs after the hook, including when it is disabled.
// Server settings override caller/hook values; unrelated JSON values retain
// their exact numeric/string types. The serialized plan freezes this snapshot.
func applyStrictGroupSettings(ctx context.Context, info *planpb.QueryInfo) (bool, error) {
	raw := info.GetSearchParams()
	if raw == "" {
		raw = "{}"
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &params); err != nil {
		return false, merr.WrapErrParameterInvalidMsg("invalid search params: %s", err)
	}
	if params == nil {
		params = make(map[string]json.RawMessage)
	}
	_, hadStrategy := params[common.StrictGroupStrategyKey]
	_, hadPhase1 := params[common.StrictGroupPhase1CandidateWeightKey]
	_, hadSkipRefine := params[common.StrictGroupSkipRefineKey]
	delete(params, common.StrictGroupStrategyKey)
	delete(params, common.StrictGroupPhase1CandidateWeightKey)
	delete(params, common.StrictGroupSkipRefineKey)
	eligible := info.GetStrictGroupSize() && info.GetGroupSize() > 1 && (info.GetGroupByFieldId() > 0 || len(info.GetGroupByFieldIds()) > 0)
	if eligible {
		cfg := &paramtable.Get().QueryNodeCfg
		phase1, err := strconv.ParseInt(cfg.StrictGroupPhase1CandidateWeight.GetValue(), 10, 64)
		if err != nil || phase1 < 0 {
			return false, merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupPhase1CandidateWeight.Key)
		}
		skipRefine, err := strconv.ParseBool(cfg.StrictGroupSkipRefine.GetValue())
		if err != nil {
			return false, merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupSkipRefine.Key)
		}
		params[common.StrictGroupPhase1CandidateWeightKey] = json.RawMessage(strconv.FormatInt(phase1, 10))
		params[common.StrictGroupSkipRefineKey] = json.RawMessage(strconv.FormatBool(skipRefine))
		strategy := cfg.StrictGroupStrategy.GetValue()
		if strategy != "original" && strategy != "per_group" {
			return false, merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupStrategy.Key)
		}
		params[common.StrictGroupStrategyKey] = json.RawMessage(strconv.Quote(strategy))
		// Log the injected snapshot, not a second read that could race a refresh.
		// Caller payloads are never logged. Use the standard logging level.
		mlog.Debug(ctx, "strict_group_config_snapshot",
			mlog.Int64("node_id", paramtable.GetNodeID()),
			mlog.String("strategy", strategy),
			mlog.Int64("phase1_candidate_weight", phase1),
			mlog.Bool("skip_refine", skipRefine))
	}
	if !eligible && !hadStrategy && !hadPhase1 && !hadSkipRefine {
		return false, nil
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return false, err
	}
	info.SearchParams = string(encoded)
	return true, nil
}
