package queryclient

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A new value is constructed for every shard attempt. Only successful ANN
// responses enter reduction; filter counts never enter the search reducer.
type twoStageSearch struct {
	options            *viewpb.SearchExecutionOptions
	filters            map[int64]*internalpb.SearchResults
	tuned              bool
	completed          bool
	isTopkReduce       bool
	isRecallEvaluation bool
}

type searchOptimization struct {
	stages     []twoStageSearch
	options    *viewpb.SearchExecutionOptions
	subOptions []*viewpb.SearchExecutionOptions
}

func effectiveSealedSegmentNum(hook optimizers.QueryHook, info *viewpb.SearchOptimizationInfo, topk int64) int {
	if rows := info.GetSealedSegmentRowCounts(); len(rows) > 0 && len(rows) == int(info.GetSealedSegmentCount()) {
		return optimizers.CalculateEffectiveSegmentNum(hook, rows, topk)
	}
	return int(info.GetSealedSegmentCount())
}

// Each attempt owns its filter results. Streams keep the expanded requests so
// each child retains its own recall and TopK flags, which the parent aggregates.
func (s *shardViewQueryClient) prepareSearchOptimization(ctx context.Context, response *viewpb.PlannedQuery, shardID qviews.ShardID, channelNum int32, stage *searchOptimization, streams []*internalpb.SearchRequest) error {
	plan := response.GetPlan()
	req := plan.GetLegacySearchRequest()
	if req == nil {
		return nil
	}
	info := response.GetClientOptimizeInfo()
	*stage = searchOptimization{}
	if !req.GetIsAdvanced() {
		stage.stages = make([]twoStageSearch, 1)
		optimized, err := s.optimizeSearch(ctx, plan, shardID, channelNum, req, info.GetSearchOptimization(), -1, &stage.stages[0])
		if err != nil {
			return err
		}
		stage.options = stage.stages[0].options
		plan.Request = &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: optimized}
		if streams != nil {
			streams[0] = optimized
		}
		return nil
	}

	requests := streams
	if requests == nil {
		var err error
		requests, err = viewquery.BuildSubSearchRequests(req)
		if err != nil {
			return err
		}
	}
	infos := info.GetSubSearchOptimizations()
	if len(infos) != 0 && len(infos) != len(requests) {
		return merr.WrapErrServiceInternalMsg("hybrid optimization inputs do not match subrequests")
	}
	stage.stages = make([]twoStageSearch, len(requests))
	group, groupCtx := errgroup.WithContext(ctx)
	for i, sub := range requests {
		if req.SubReqs[i].GetSkip() {
			continue
		}
		group.Go(func() error {
			var subInfo *viewpb.SearchOptimizationInfo
			if len(infos) != 0 {
				subInfo = infos[i]
			}
			optimized, err := s.optimizeSearch(groupCtx, plan, shardID, channelNum, sub, subInfo, i, &stage.stages[i])
			if err == nil {
				requests[i] = optimized
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if streams != nil {
		// Streams dispatch the expanded requests and their individual stages.
		// The parent may be shared across vchannels and must remain read-only.
		return nil
	}

	req.IsTopkReduce, req.IsRecallEvaluation = false, false
	for i, optimized := range requests {
		if req.SubReqs[i].GetSkip() || optimized.GetSerializedExprPlan() == nil {
			continue
		}
		req.IsTopkReduce = req.IsTopkReduce || optimized.GetIsTopkReduce()
		req.IsRecallEvaluation = req.IsRecallEvaluation || optimized.GetIsRecallEvaluation()
		if err := viewquery.UpdateSubSearchRequest(req.SubReqs[i], optimized, false); err != nil {
			return err
		}
		if opts := stage.stages[i].options; opts != nil {
			if stage.subOptions == nil {
				stage.subOptions = make([]*viewpb.SearchExecutionOptions, len(requests))
			}
			stage.subOptions[i] = opts
		}
	}
	return nil
}

// Older planners can label element filters as ordinary row filters. Leave
// malformed plans to OptimizeSearchParams for validation before dispatch.
func supportsFilterOnly(serializedPlan []byte) bool {
	var plan planpb.PlanNode
	return proto.Unmarshal(serializedPlan, &plan) == nil && plan.GetVectorAnns().GetPredicates().GetElementFilterExpr() == nil
}

func (s *shardViewQueryClient) optimizeSearch(ctx context.Context, plan *viewpb.QueryPlan, shardID qviews.ShardID, channelNum int32, req *internalpb.SearchRequest, info *viewpb.SearchOptimizationInfo, subIndex int, stage *twoStageSearch) (*internalpb.SearchRequest, error) {
	if len(plan.GetWorkNodes()) == 0 || req.GetSerializedExprPlan() == nil {
		return req, nil
	}
	candidate := shallowcopy.Message(req)
	var skipTwoStage bool
	if subIndex >= 0 || info == nil || info.GetSealedSegmentCount() == 0 {
		if err := optimizers.SanitizeSearchRequestInternalParams(candidate); err != nil {
			return nil, err
		}
	} else {
		var err error
		skipTwoStage, err = optimizers.ResolveSearchFilterStrategy(
			ctx,
			&querypb.SearchRequest{Req: candidate},
			s.queryHook,
			info.GetIndexType(),
			func(fid int64) []string { return info.GetFieldIndexTypes()[fid].GetIndexTypes() },
		)
		if err != nil {
			return nil, err
		}
	}
	effective := effectiveSealedSegmentNum(s.queryHook, info, candidate.GetTopk())
	if !skipTwoStage && info.GetSealedSegmentCount() > 0 &&
		optimizers.ShouldUseTwoStageSearch(&querypb.SearchRequest{Req: candidate}, effective) &&
		supportsFilterOnly(candidate.GetSerializedExprPlan()) {
		counts, err := s.filterSearch(ctx, plan, shardID, candidate, subIndex, stage)
		if err != nil {
			return nil, err
		}
		if len(counts) == int(info.GetSealedSegmentCount()) {
			effective = optimizers.CalculateEffectiveSegmentNum(s.queryHook, counts, candidate.GetTopk())
			stage.options = &viewpb.SearchExecutionOptions{EnableExprCache: true}
		}
	}
	// Tuning replaces the serialized plan and flags. The vector payload stays read-only.
	optimized, err := optimizers.OptimizeSearchParams(ctx, &querypb.SearchRequest{
		Req: candidate, TotalChannelNum: max(1, channelNum),
	}, s.queryHook, effective, stage.options != nil, func(int64) int64 { return info.GetVectorDim() }, info.GetIndexType())
	if err != nil {
		return nil, err
	}
	stage.tuned = true
	stage.completed = stage.options != nil
	stage.isTopkReduce = optimized.Req.GetIsTopkReduce()
	stage.isRecallEvaluation = optimized.Req.GetIsRecallEvaluation()
	return optimized.Req, nil
}

func (s *shardViewQueryClient) filterSearch(ctx context.Context, plan *viewpb.QueryPlan, shardID qviews.ShardID, req *internalpb.SearchRequest, subIndex int, stage *twoStageSearch) ([]int64, error) {
	selections := make(map[int64]*viewpb.SegmentSelection)
	nodes := make([]qviews.WorkNode, 0, len(plan.GetWorkNodes()))
	for _, worker := range plan.GetWorkNodes() {
		if worker.GetQueryNode() == nil {
			continue
		}
		qn := qviews.NewQueryNode(worker.GetQueryNode().GetNodeId())
		selection := worker.GetSegmentSelection()
		if subIndex >= 0 && len(worker.GetSubSelections()) > 0 {
			if len(worker.GetSubSelections()) != len(plan.GetLegacySearchRequest().GetSubReqs()) {
				return nil, merr.WrapErrServiceInternalMsg("hybrid segment selections do not match subrequests")
			}
			selection = worker.SubSelections[subIndex]
		}
		if selection.GetMode() != viewpb.SegmentSelection_None {
			selections[qn.ID] = selection
			nodes = append(nodes, qn)
		}
	}
	stage.filters = make(map[int64]*internalpb.SearchResults, len(nodes))
	// A mirrored worker must not mutate payloads borrowed by the other
	// branch or by a subsequent ANN round.
	copyRequest := shallowcopy.Message[*internalpb.SearchRequest]
	if ctx.Value(mirrorRaceKey{}) != nil {
		copyRequest = proto.CloneOf[*internalpb.SearchRequest]
	}
	var mu sync.Mutex
	err := s.fanOutToWorkNodes(ctx, nodes, plan, shardID, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
		workerReq := copyRequest(req)
		workerReq.MvccTimestamp = legacyMVCCForNode(plan.GetMvcc(), node)
		response, err := s.queryServiceClient.SearchOnView(ctx, node, &viewpb.SearchOnViewRequest{
			LegacyReq: workerReq,
			ShardId:   shardID.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(),
			SegmentSelection: selections[node.(qviews.QueryNode).ID],
			ExecutionOptions: &viewpb.SearchExecutionOptions{FilterOnly: true, EnableExprCache: true},
		})
		if err != nil {
			return err
		}
		result := response.GetLegacyResults()
		if result == nil {
			return merr.WrapErrServiceInternalMsg("filter-only search returned no result")
		}
		if err := merr.Error(result.GetStatus()); err != nil {
			return err
		}
		mu.Lock()
		stage.filters[node.(qviews.QueryNode).ID] = result
		mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}

	var counts []int64
	seen := make(map[int64]struct{})
	for _, result := range stage.filters {
		if len(result.GetFilterValidCounts()) != len(result.GetSealedSegmentIDsSearched()) {
			// Old executors may not supply statistics. Search normally rather
			// than tuning against partial cardinalities.
			return nil, nil
		}
		for i, count := range result.GetFilterValidCounts() {
			if count < 0 {
				return nil, merr.WrapErrServiceInternalMsg("filter-only search returned negative count %d", count)
			}
			id := result.GetSealedSegmentIDsSearched()[i]
			if _, duplicate := seen[id]; duplicate {
				return nil, merr.WrapErrServiceInternalMsg("filter-only search returned duplicate segment %d", id)
			}
			seen[id] = struct{}{}
			counts = append(counts, count)
		}
	}
	return counts, nil
}

func (s *searchOptimization) merge(node qviews.WorkNode, response *viewpb.SearchOnViewResponse, collect bool) error {
	result := response.GetLegacyResults()
	if collect && merr.Ok(result.GetStatus()) {
		for i := range s.stages {
			if err := s.stages[i].mergeReadUsage(node, result); err != nil {
				return err
			}
		}
	}
	if result != nil && result.GetIsAdvanced() {
		anyPlanned := false
		anyTopkReduce := false
		for i := range s.stages {
			if s.stages[i].tuned || s.stages[i].isTopkReduce {
				anyPlanned = true
			}
			if s.stages[i].isTopkReduce {
				anyTopkReduce = true
			}
		}
		if anyPlanned {
			topkReduce := false
			if anyTopkReduce {
				for _, sub := range result.GetSubResults() {
					reqIndex := sub.GetReqIndex()
					if reqIndex < 0 || reqIndex >= int64(len(s.stages)) {
						continue
					}
					if s.stages[reqIndex].isTopkReduce && searchSubResultExecuted(sub) {
						topkReduce = true
						break
					}
				}
			}
			result.IsTopkReduce = topkReduce
		}
	}
	for i := range s.stages {
		s.stages[i].mergeFeatures(node, response)
	}
	return nil
}

func (s *twoStageSearch) mergeReadUsage(node qviews.WorkNode, result *internalpb.SearchResults) error {
	qn, ok := node.(qviews.QueryNode)
	if !ok {
		return nil
	}
	if filter := s.filters[qn.ID]; filter != nil {
		usage, err := querymeter.CollectSearchUsage([]*internalpb.SearchResults{result, filter})
		if err != nil {
			return err
		}
		result.SearchReadUsage = usage
	}
	return nil
}

func searchDataExecuted(slicedBlob []byte, slicedNumCount, slicedOffset int64, data *schemapb.SearchResultData) bool {
	return len(slicedBlob) > 0 ||
		slicedNumCount > 0 ||
		slicedOffset > 0 ||
		len(data.GetScores()) > 0 ||
		typeutil.GetSizeOfIDs(data.GetIds()) > 0 ||
		data.GetAllSearchCount() > 0
}

func searchSubResultExecuted(sub *internalpb.SubSearchResults) bool {
	if sub == nil {
		return false
	}
	return searchDataExecuted(sub.GetSlicedBlob(), sub.GetSlicedNumCount(), sub.GetSlicedOffset(), sub.GetResultData())
}

// searchResultExecuted reports whether a non-advanced worker result reflects at
// least one executed segment rather than a zero-execution emptySearchResults
// (e.g., when worker-side optimizeAndPin pruned all segments).
func searchResultExecuted(result *internalpb.SearchResults) bool {
	if result == nil {
		return false
	}
	return result.GetBase() != nil ||
		result.GetCostAggregation().GetTotalRelatedDataSize() > 0 ||
		searchDataExecuted(result.GetSlicedBlob(), result.GetSlicedNumCount(), result.GetSlicedOffset(), result.GetResultData())
}

func (s *twoStageSearch) mergeFeatures(node qviews.WorkNode, response *viewpb.SearchOnViewResponse) {
	result := response.GetLegacyResults()
	if result == nil {
		return
	}
	// For non-advanced results (plain Batch and all Streaming sub-searches),
	// recompute IsTopkReduce from the optimizer's planned flag and actual
	// execution evidence. This clears stale IsTopkReduce=true on zero-execution
	// results from older workers while restoring IsTopkReduce=true when older
	// workers omit tuning flags on executed results.
	// Advanced (Hybrid Batch) results are recomputed across all stages once in
	// searchOptimization.merge so an executed non-reduced sub-search cannot
	// mask a pruned reduced sub-search via parent-level flag propagation.
	if !result.GetIsAdvanced() && (s.tuned || s.isTopkReduce) {
		result.IsTopkReduce = s.isTopkReduce && searchResultExecuted(result)
	}
	result.IsRecallEvaluation = result.IsRecallEvaluation || s.isRecallEvaluation
	if qn, ok := node.(qviews.QueryNode); ok {
		if filter := s.filters[qn.ID]; filter != nil {
			result.FeatureBits |= filter.GetFeatureBits()
			result.ScannedRemoteBytes += filter.GetScannedRemoteBytes()
			result.ScannedTotalBytes += filter.GetScannedTotalBytes()
			if cost := filter.GetCostAggregation(); cost != nil {
				if result.CostAggregation == nil {
					result.CostAggregation = &internalpb.CostAggregation{}
				}
				result.CostAggregation.ServiceTime += cost.GetServiceTime()
			}
		}
	}
	if s.completed {
		bit, _ := featureusage.ExecBit(featureusage.FeatureTwoStageSearch)
		result.FeatureBits |= bit
	}
}
