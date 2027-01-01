package optimizers

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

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

// OptimizeSearchParams updates the request and its decoded plan in place.
// numSegments includes any adjustment from the first round of two-stage search.
// During the second round the hook can treat the search as unfiltered.
func OptimizeSearchParams(
	ctx context.Context,
	req *querypb.SearchRequest,
	prepared *SearchPlan,
	queryHook QueryHook,
	numSegments int,
	isSecondStageSearch bool,
	vectorDim int64,
	indexType string,
) error {
	useQueryHook := queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool()
	useKnowhereDefaults := paramtable.Get().KnowhereConfig.Enable.GetAsBool() &&
		paramtable.Get().KnowhereConfig.HasIndexParams(indexType, paramtable.SearchStage)
	if !useQueryHook {
		req.Req.IsTopkReduce = false
		req.Req.IsRecallEvaluation = false
	}

	collectionId := req.GetReq().GetCollectionID()
	log := mlog.With(mlog.Int64("collection", collectionId))

	if req.GetReq().GetSerializedExprPlan() == nil {
		if !useQueryHook && !useKnowhereDefaults {
			return nil
		}
		log.Warn(ctx, "serialized plan not found")
		return merr.WrapErrParameterInvalid("serialized search plan", "nil")
	}

	channelNum := max(1, req.GetTotalChannelNum())

	plan := prepared.view.Plan
	switch plan.GetNode().(type) {
	case *planpb.PlanNode_VectorAnns:
		queryInfo := plan.GetVectorAnns().GetQueryInfo()
		if queryInfo == nil {
			return merr.WrapErrParameterInvalidMsg("missing search query info")
		}
		var params map[string]any
		autoInFilter, autoSampleRows, explicitInFilter, err := inspectInFilterSearchParams(queryInfo, isSecondStageSearch)
		if err != nil {
			return err
		}
		originalParams := queryInfo.GetSearchParams()
		if explicitInFilter && queryInfo.GetHints() == "" {
			queryInfo.Hints = inFilterHint
			prepared.dirty = true
		}
		if useQueryHook {
			// use shardNum * segments num in shard to estimate total segment number
			estSegmentNum := numSegments * int(channelNum)
			metrics.QueryNodeSearchHitSegmentNum.WithLabelValues(paramtable.GetStringNodeID(), fmt.Sprint(collectionId), metrics.SearchLabel).Observe(float64(estSegmentNum))

			withFilter := plan.GetVectorAnns().GetPredicates() != nil
			hasGroupBy := queryInfo.GetGroupByFieldId() >= 0 || len(queryInfo.GetGroupByFieldIds()) > 0
			params = map[string]any{
				common.TopKKey:         queryInfo.GetTopk(),
				common.SearchParamKey:  queryInfo.GetSearchParams(),
				common.SegmentNumKey:   estSegmentNum,
				common.WithFilterKey:   withFilter && !isSecondStageSearch,
				common.DataTypeKey:     int32(plan.GetVectorAnns().GetVectorType()),
				common.WithOptimizeKey: paramtable.Get().AutoIndexConfig.EnableOptimize.GetAsBool() && req.GetReq().GetIsTopkReduce() && !hasGroupBy,
				common.CollectionKey:   req.GetReq().GetCollectionID(),
				common.RecallEvalKey:   req.GetReq().GetIsRecallEvaluation(),
			}
			if withFilter && channelNum > 1 {
				params[common.ChannelNumKey] = channelNum
			}
			globalRefineEnable := paramtable.Get().AutoIndexConfig.GlobalRefineEnable.GetAsBool()
			// Only check dim threshold and other conditions when global refine is enabled to reduce overhead
			if globalRefineEnable && (req.GetReq().GetSearchType() == internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER || req.GetReq().GetSearchType() == internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER) {
				isFloatVector := plan.GetVectorAnns().GetVectorType() <= planpb.VectorType_BFloat16Vector && plan.GetVectorAnns().GetVectorType() >= planpb.VectorType_FloatVector
				minDimThreshold := paramtable.Get().AutoIndexConfig.GlobalRefineMinDimThreshold.GetAsInt64()
				// Disable global refine for group_by, non-float vector queries, and low-dimension vectors
				if !hasGroupBy && isFloatVector && vectorDim >= minDimThreshold {
					params[common.SearchTopkRatioKey] = float32(paramtable.Get().AutoIndexConfig.GlobalRefineSearchTopkRatio.GetAsFloat())
					params[common.RefineTopkRatioKey] = float32(paramtable.Get().AutoIndexConfig.GlobalRefineRefineTopkRatio.GetAsFloat())
				}
			}
			err := queryHook.Run(params)
			if err != nil {
				log.Warn(ctx, "failed to execute queryHook", mlog.Err(err))
				return merr.WrapErrServiceUnavailable(err.Error(), "queryHook execution failed")
			}
			finalTopk := params[common.TopKKey].(int64)
			req.Req.IsTopkReduce = req.GetReq().GetIsTopkReduce() && finalTopk < queryInfo.GetTopk() && !isSecondStageSearch
			var searchRatio, refineRatio float32
			if globalRefine, ok := params[common.GlobalRefineKey]; ok && globalRefine.(bool) {
				searchRatio = params[common.SearchTopkRatioKey].(float32)
				refineRatio = params[common.RefineTopkRatioKey].(float32)
				metrics.QueryNodeGlobalRefineCount.WithLabelValues(paramtable.GetStringNodeID(), fmt.Sprint(collectionId)).Inc()
			}
			if finalTopk != queryInfo.GetTopk() || searchRatio != queryInfo.GetSearchTopkRatio() || refineRatio != queryInfo.GetRefineTopkRatio() {
				queryInfo.Topk = finalTopk
				queryInfo.SearchTopkRatio = searchRatio
				queryInfo.RefineTopkRatio = refineRatio
				prepared.dirty = true
			}
			if isRecallEvaluation, ok := params[common.RecallEvalKey]; ok {
				req.Req.IsRecallEvaluation = isRecallEvaluation.(bool) && !hasGroupBy
			} else {
				req.Req.IsRecallEvaluation = false
			}
		}

		if useKnowhereDefaults {
			if params == nil {
				params = map[string]any{common.SearchParamKey: queryInfo.GetSearchParams()}
			}
			if err := paramtable.Get().KnowhereConfig.MergeIndexParamsJSON(indexType, paramtable.SearchStage, params); err != nil {
				return merr.WrapErrParameterInvalidMsg("invalid search params: %s", err.Error())
			}
		}
		if params != nil {
			updated := params[common.SearchParamKey].(string)
			if autoInFilter && updated != originalParams {
				updated, err = setAutoInFilterFlag(updated, autoSampleRows)
				if err != nil {
					return err
				}
			}
			queryInfo.SearchParams = updated
		}

		if err := applyStrictGroupSettings(ctx, queryInfo); err != nil {
			return err
		}
		if queryInfo.GetSearchParams() != originalParams {
			prepared.dirty = true
		}
		log.Debug(ctx, "optimized search params done", mlog.Any("queryInfo", queryInfo))
	default:
		log.Warn(ctx, "not supported node type", mlog.String("nodeType", fmt.Sprintf("%T", plan.GetNode())))
	}
	return prepared.writeIfChanged(req.Req)
}

// CalculateEffectiveSegmentNum delegates to queryHook.CalculateEffectiveSegmentNum when
// a hook is available; otherwise returns len(rowCounts) (the raw sealed segment count).
func CalculateEffectiveSegmentNum(queryHook QueryHook, rowCounts []int64, topk int64) int {
	if queryHook != nil && paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
		return queryHook.CalculateEffectiveSegmentNum(rowCounts, topk)
	}
	return len(rowCounts)
}

// shouldUseTwoStageSearch determines if two-stage search should be used for this request
// based on paramtable config, segment count, topk, and search type.
func shouldUseTwoStageSearch(req *querypb.SearchRequest, effectiveSegmentNum int) bool {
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
func applyStrictGroupSettings(ctx context.Context, info *planpb.QueryInfo) error {
	raw := info.GetSearchParams()
	if raw == "" {
		raw = "{}"
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &params); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid search params: %s", err)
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
			return merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupPhase1CandidateWeight.Key)
		}
		skipRefine, err := strconv.ParseBool(cfg.StrictGroupSkipRefine.GetValue())
		if err != nil {
			return merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupSkipRefine.Key)
		}
		params[common.StrictGroupPhase1CandidateWeightKey] = json.RawMessage(strconv.FormatInt(phase1, 10))
		params[common.StrictGroupSkipRefineKey] = json.RawMessage(strconv.FormatBool(skipRefine))
		strategy := cfg.StrictGroupStrategy.GetValue()
		if strategy != "original" && strategy != "per_group" {
			return merr.WrapErrServiceUnavailable("invalid server config: " + cfg.StrictGroupStrategy.Key)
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
		return nil
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return err
	}
	info.SearchParams = string(encoded)
	return nil
}
