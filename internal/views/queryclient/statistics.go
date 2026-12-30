package queryclient

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Statistics makes one SN call per attempt, followed only by the selected QNs.
// Counts are current physical statistics, not MVCC/TTL-filtered query results.
// barrierMVCC reuses Phase 1 barrier coverage; zero uses ordinary Strong sampling.
func (c *legacyClient) Statistics(ctx context.Context, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (count int64, err error) {
	ctx = c.shardClient.withRetryContext(ctx)
	defer func() { err = QueryRetryContextFromContext(ctx).publicError(err) }()
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, collectionID)
	if err != nil {
		return 0, err
	}
	counts := make([]int64, len(vchannels))
	if err := fanOut(ctx, len(vchannels), func(groupCtx context.Context, i int) error {
		rows, err := c.shardClient.statistics(groupCtx, vchannels[i], collectionID, req, barrierMVCC)
		counts[i] = rows
		return err
	}); err != nil {
		return 0, err
	}
	var rows int64
	for _, count := range counts {
		rows += count
	}
	return rows, nil
}

func (s *shardExecutor) statistics(ctx context.Context, channel string, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error) {
	params := &shardExecParams{
		selection:    s.selectionConfig(),
		mode:         execStatistics,
		collectionID: collectionID,
		barrierMVCC:  barrierMVCC,
		buildPlanReq: func(vchannel string) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: collectionID, Vchannel: vchannel,
				Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: req},
			}
		},
	}
	dispatch := func(ctx context.Context, a *plannedShard, _ time.Time) (result attemptResult[int64]) {
		result.plan = a.plan
		var rows atomic.Int64
		timer := clientFanout.Begin()
		defer timer.EndError(&result.err)
		plan := a.response
		statistics := a.response.GetGrowingInlineResponse().GetStatisticsResponse()
		if statistics == nil || plan.GetStatisticsRequest() == nil {
			result.err = merr.WrapErrServiceInternalMsg("statistics response misses growing result or partition scope")
			return result
		}
		for _, node := range plan.WorkNodes {
			if node.GetQueryNode() == nil {
				result.err = merr.WrapErrServiceInternalMsg("statistics plan contains a non-QueryNode worker")
				return result
			}
		}
		// Each retry replaces both the growing count and any partial QN counts.
		rows.Store(statistics.GetRowCount())
		workers := s.dispatch(a.opts)
		result.err = workers.fanOutToWorkNodes(ctx, a.plan.WorkNodes, plan, a.plan.ShardID, func(ctx context.Context, node qviews.WorkNode, plan *executionPlan, shard qviews.ShardID) error {
			response, err := workers.StatisticsOnView(ctx, node, &viewpb.StatisticsOnViewRequest{
				ShardId: shard.IntoProto(), Version: plan.Version, Mvcc: plan.Mvcc,
				PartitionIds: plan.GetStatisticsRequest().GetPartitionIds(),
			})
			if err != nil {
				return err
			}
			rows.Add(response.GetRowCount())
			return nil
		})
		if result.err == nil {
			result.value = rows.Load()
		}
		return result
	}
	result := executeShard(ctx, s, channel, params, &shardRetryState{}, dispatch)
	return result.value, result.err
}
