package queryclient

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Reduce runs after all shard attempts finish. A retry has already discarded
// that shard's partial results, so each bucket represents one successful plan.
// A successful plan without collected results still contributes an empty result
// and its snapshot, independently of which optimizations were applied.
func (c *legacyQueryCollector) Reduce(ctx context.Context, req *LegacyQueryRequest, plans []ShardPlan) ([]*internalpb.RetrieveResults, error) {
	results := make([]*internalpb.RetrieveResults, 0, len(plans))
	for _, plan := range plans {
		inputs := c.results[plan.ShardID.String()]
		var readUsage *internalpb.QueryReadUsage
		if req.Req.GetCollectQueryReadUsage() {
			readUsage = &internalpb.QueryReadUsage{}
			for _, input := range inputs {
				if err := querymeter.AddReadUsage(readUsage, input.GetCostAggregation().GetQueryReadUsage()); err != nil {
					return nil, err
				}
			}
		}
		if len(inputs) == 0 {
			empty := &internalpb.RetrieveResults{Status: merr.Success()}
			inputs = []*internalpb.RetrieveResults{empty}
		}
		hasAggregation := len(req.Req.GetGroupByFieldIds()) > 0 || len(req.Req.GetAggregates()) > 0
		var result *internalpb.RetrieveResults
		if len(inputs) == 1 && !hasAggregation {
			result = inputs[0]
		} else {
			var err error
			result, err = segments.RunDelegatorQueryPipeline(ctx, &querypb.QueryRequest{Req: req.Req}, req.Schema, inputs)
			if err != nil {
				return nil, err
			}
			costs := make([]*internalpb.CostAggregation, 0, len(inputs))
			for _, input := range inputs {
				costs = append(costs, input.GetCostAggregation())
			}
			result.CostAggregation = mergeLegacyCosts(costs)
		}
		if readUsage != nil {
			if result.CostAggregation == nil {
				result.CostAggregation = &internalpb.CostAggregation{}
			}
			result.CostAggregation.QueryReadUsage = readUsage
		}
		result.FeatureBits |= executionSummaryFeatureBits(plan.ExecutionSummary)
		result.MvccTimestamp = max(plan.Mvcc.GetGrowingTimetick(), plan.Mvcc.GetTransformingTimetick())
		results = append(results, result)
	}
	return results, nil
}

func (c *legacySearchCollector) Reduce(ctx context.Context, req *internalpb.SearchRequest, plans []ShardPlan) ([]*internalpb.SearchResults, error) {
	results := make([]*internalpb.SearchResults, 0, len(plans))
	for _, plan := range plans {
		inputs := c.results[plan.ShardID.String()]
		if len(inputs) == 0 {
			empty, err := viewquery.EmptySearchResults(req)
			if err != nil {
				return nil, err
			}
			inputs = []*internalpb.SearchResults{empty}
		}
		result, err := reduceLegacyShardSearch(ctx, req, inputs)
		if err != nil {
			return nil, err
		}
		if req.GetCollectSearchReadUsage() {
			result.SearchReadUsage, err = querymeter.CollectSearchUsage(inputs)
			if err != nil {
				return nil, err
			}
		}
		result.FeatureBits |= executionSummaryFeatureBits(plan.ExecutionSummary)
		result.ChannelsMvcc = map[string]uint64{plan.ShardID.VChannel: max(plan.Mvcc.GetGrowingTimetick(), plan.Mvcc.GetTransformingTimetick())}
		results = append(results, result)
	}
	return results, nil
}

func checkSingleSearchResultMaxOutputSize(result *internalpb.SearchResults) error {
	if result == nil {
		return nil
	}
	check := func(rd *schemapb.SearchResultData) error {
		if rd == nil || len(rd.GetFieldsData()) == 0 {
			return nil
		}
		maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
		if typeutil.CalcFieldDataPayloadSize(rd.GetFieldsData()...) > maxOutputSize {
			return merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
		return nil
	}
	if err := check(result.GetResultData()); err != nil {
		return err
	}
	for _, sub := range result.GetSubResults() {
		if err := check(sub.GetResultData()); err != nil {
			return err
		}
	}
	return nil
}

func reduceLegacyShardSearch(ctx context.Context, req *internalpb.SearchRequest, inputs []*internalpb.SearchResults) (*internalpb.SearchResults, error) {
	if len(inputs) == 1 {
		if err := checkSingleSearchResultMaxOutputSize(inputs[0]); err != nil {
			return nil, err
		}
		return inputs[0], nil
	}
	costs := make([]*internalpb.CostAggregation, 0, len(inputs))
	var scannedRemote, scannedTotal int64
	var featureBits uint64
	var topkReduce, recallEvaluation bool
	for _, input := range inputs {
		costs = append(costs, input.GetCostAggregation())
		scannedRemote += input.GetScannedRemoteBytes()
		scannedTotal += input.GetScannedTotalBytes()
		featureBits |= input.GetFeatureBits()
		topkReduce = topkReduce || input.GetIsTopkReduce()
		recallEvaluation = recallEvaluation || input.GetIsRecallEvaluation()
	}
	cost := mergeLegacyCosts(costs)
	info := reduce.NewReduceSearchResultInfo(req.GetNq(), req.GetTopk()).WithMetricType(req.GetMetricType()).WithGroupSize(req.GetGroupSize()).WithGroupByFieldIdsFromProto(req.GetGroupByFieldId(), req.GetGroupByFieldIds())
	var result *internalpb.SearchResults
	var err error
	// Advanced node responses already contain SubResults. Merge by ReqIndex
	// before assembling the shard response; do not wrap these envelopes again.
	if req.GetIsAdvanced() {
		reduced := make([]*internalpb.SearchResults, len(req.GetSubReqs()))
		buckets := make([][]*internalpb.SearchResults, len(reduced))
		for _, input := range inputs {
			for _, sub := range input.GetSubResults() {
				i := sub.GetReqIndex()
				if i < 0 || i >= int64(len(buckets)) {
					return nil, merr.WrapErrServiceInternalMsg("invalid sub-search result index %d", i)
				}
				buckets[i] = append(buckets[i], &internalpb.SearchResults{HitLocations: sub.HitLocations, MetricType: sub.GetMetricType(), NumQueries: sub.GetNumQueries(), TopK: sub.GetTopK(), SlicedBlob: sub.GetSlicedBlob(), ResultData: sub.GetResultData(), SlicedNumCount: sub.GetSlicedNumCount(), SlicedOffset: sub.GetSlicedOffset()})
			}
		}
		for i, sub := range req.GetSubReqs() {
			subInfo := reduce.NewReduceSearchResultInfo(sub.GetNq(), sub.GetTopk()).WithMetricType(sub.GetMetricType()).WithGroupSize(sub.GetGroupSize()).WithGroupByFieldIdsFromProto(sub.GetGroupByFieldId(), req.GetGroupByFieldIds())
			reduced[i], err = segments.ReduceSearchResults(ctx, buckets[i], subInfo)
			if err != nil {
				return nil, err
			}
		}
		result, err = segments.ReduceAdvancedSearchResults(ctx, reduced)
		if err != nil {
			return nil, err
		}
		result.Explain = mergeExplain(inputs)
	} else {
		result, err = segments.ReduceSearchOnQueryNode(ctx, inputs, info)
		if err != nil {
			return nil, err
		}
	}
	// Preserve accounting even for empty worker results discarded by reducers.
	result.ScannedRemoteBytes, result.ScannedTotalBytes = scannedRemote, scannedTotal
	result.FeatureBits |= featureBits
	result.IsTopkReduce, result.IsRecallEvaluation = topkReduce, recallEvaluation
	result.CostAggregation = cost
	result.Status = merr.Success()
	return result, nil
}

// mergeExplain preserves worker-assembled advanced search explains across the
// sub-result re-bucketing above (plain search reduction merges Explain inside
// ReduceSearchResults).
func mergeExplain(inputs []*internalpb.SearchResults) *explainpb.ExecutionExplain {
	nodes := make([]*explainpb.ExecutionExplain, 0, len(inputs))
	for _, input := range inputs {
		if node := input.GetExplain(); node != nil {
			nodes = append(nodes, node)
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	if len(nodes) == 1 {
		return nodes[0]
	}
	return explain.Merge(nodes...)
}

func mergeLegacyCosts(costs []*internalpb.CostAggregation) *internalpb.CostAggregation {
	result := &internalpb.CostAggregation{}
	var related int64
	selected := false
	for _, cost := range costs {
		related += cost.GetTotalRelatedDataSize()
		if cost != nil && (!selected || cost.GetResponseTime() > result.GetResponseTime()) {
			selected = true
			result = proto.Clone(cost).(*internalpb.CostAggregation)
		}
	}
	result.TotalRelatedDataSize = related
	return result
}

// Metrics own their bit allocation. Only known statistics-pruning facts map to
// SegmentPrune usage; partition filtering and unknown summary bits do not.
func executionSummaryFeatureBits(summary *viewpb.ExecutionSummary) uint64 {
	const pruningMask uint32 = 1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering | 1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByVectorFiltering
	if summary.GetGlobalOptimizer().GetFlags()&pruningMask != 0 {
		bit, _ := featureusage.ExecBit(featureusage.FeatureSegmentPrune)
		return bit
	}
	return 0
}
