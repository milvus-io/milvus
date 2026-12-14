package queryclient

import (
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type searchCollector struct {
	mu      sync.Mutex
	results map[qviews.ShardID][]*internalpb.SearchResults
}

func newSearchCollector() *searchCollector {
	return &searchCollector{
		results: make(map[qviews.ShardID][]*internalpb.SearchResults),
	}
}

func (c *searchCollector) Add(shardID qviews.ShardID, resp *viewpb.SearchOnViewResponse) error {
	result := resp.GetLegacyResults()
	if result == nil {
		return merr.WrapErrServiceInternalMsg("missing legacy search result for shard %s", shardID.String())
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.results[shardID] = append(c.results[shardID], result)
	return nil
}

func (c *searchCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID)
}

type queryCollector struct {
	requireComplete bool
	mu              sync.Mutex
	results         map[qviews.ShardID][]*internalpb.RetrieveResults
}

func newQueryCollector() *queryCollector {
	return &queryCollector{
		results: make(map[qviews.ShardID][]*internalpb.RetrieveResults),
	}
}

func (c *queryCollector) Add(shardID qviews.ShardID, resp *viewpb.QueryOnViewResponse) error {
	result := resp.GetLegacyResults()
	if result == nil {
		return merr.WrapErrServiceInternalMsg("missing legacy query result for shard %s", shardID.String())
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}

	if c.requireComplete && result.GetHasMoreResult() {
		return merr.WrapErrServiceInternalMsg("incomplete QueryView batch for complex delete")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.results[shardID] = append(c.results[shardID], result)
	return nil
}

func (c *queryCollector) ResetShard(shardID qviews.ShardID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.results, shardID)
}

// Reduce runs after all shard attempts finish. A retry has already discarded
// that shard's partial results, so each bucket represents one successful plan.
// A successful plan without collected results still contributes an empty result
// and its snapshot, independently of which optimizations were applied.
func (c *queryCollector) Reduce(ctx context.Context, req *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema, plans []ShardPlan) ([]*internalpb.RetrieveResults, error) {
	results := make([]*internalpb.RetrieveResults, 0, len(plans))
	for _, plan := range plans {
		inputs := c.results[plan.ShardID]
		var readUsage *internalpb.QueryReadUsage
		if req.GetCollectQueryReadUsage() {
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
		hasAggregation := len(req.GetGroupByFieldIds()) > 0 || len(req.GetAggregates()) > 0
		var result *internalpb.RetrieveResults
		if len(inputs) == 1 && !hasAggregation {
			result = inputs[0]
		} else {
			var err error
			result, err = segments.RunDelegatorQueryPipeline(ctx, &querypb.QueryRequest{Req: req}, schema, inputs)
			if err != nil {
				return nil, err
			}
			costs := make([]*internalpb.CostAggregation, 0, len(inputs))
			for _, input := range inputs {
				costs = append(costs, input.GetCostAggregation())
			}
			result.CostAggregation = mergeShardCosts(costs)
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

func (c *searchCollector) Reduce(ctx context.Context, req *internalpb.SearchRequest, plans []ShardPlan) ([]*internalpb.SearchResults, error) {
	results := make([]*internalpb.SearchResults, 0, len(plans))
	for _, plan := range plans {
		inputs := c.results[plan.ShardID]
		if len(inputs) == 0 {
			empty, err := viewquery.EmptySearchResults(req)
			if err != nil {
				return nil, err
			}
			inputs = []*internalpb.SearchResults{empty}
		}
		result, err := reduceShardSearch(ctx, req, inputs)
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

func reduceShardSearch(ctx context.Context, req *internalpb.SearchRequest, inputs []*internalpb.SearchResults) (*internalpb.SearchResults, error) {
	if len(inputs) == 1 {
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
	cost := mergeShardCosts(costs)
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
				buckets[i] = append(buckets[i], &internalpb.SearchResults{MetricType: sub.GetMetricType(), NumQueries: sub.GetNumQueries(), TopK: sub.GetTopK(), SlicedBlob: sub.GetSlicedBlob(), ResultData: sub.GetResultData(), SlicedNumCount: sub.GetSlicedNumCount(), SlicedOffset: sub.GetSlicedOffset()})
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
	} else {
		result, err = segments.ReduceSearchOnQueryNode(ctx, inputs, info)
	}
	if err != nil {
		return nil, err
	}
	// Preserve accounting even for empty worker results discarded by reducers.
	result.ScannedRemoteBytes, result.ScannedTotalBytes = scannedRemote, scannedTotal
	result.FeatureBits |= featureBits
	result.IsTopkReduce, result.IsRecallEvaluation = topkReduce, recallEvaluation
	result.CostAggregation = cost
	result.Status = merr.Success()
	return result, nil
}

func mergeShardCosts(costs []*internalpb.CostAggregation) *internalpb.CostAggregation {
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
