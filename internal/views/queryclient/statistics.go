package queryclient

import (
	"context"
	"sync/atomic"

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

func (s *shardViewQueryClient) statistics(ctx context.Context, channel string, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error) {
	var rows atomic.Int64
	_, err := s.executeShard(ctx, channel, &shardExecParams{
		collectionID: collectionID,
		barrierMVCC:  barrierMVCC,
		buildPlanReq: func(vchannel string) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: collectionID, Vchannel: vchannel,
				Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: req},
			}
		},
		execute: func(ctx context.Context, a *plannedShard) (result *ShardPlan, err error) {
			timer := clientFanout.Begin()
			defer timer.EndError(&err)
			plan := a.response.GetPlan()
			statistics := a.response.GetGrowingInlineResponse().GetStatisticsResponse()
			if statistics == nil || plan.GetStatisticsRequest() == nil {
				return a.plan, merr.WrapErrServiceInternalMsg("statistics response misses growing result or partition scope")
			}
			for _, node := range plan.GetWorkNodes() {
				if node.GetQueryNode() == nil {
					return a.plan, merr.WrapErrServiceInternalMsg("statistics plan contains a non-QueryNode worker")
				}
			}
			// Each retry replaces both the growing count and any partial QN counts.
			rows.Store(statistics.GetRowCount())
			err = s.fanOutToWorkNodes(a.executionContext(ctx), a.plan.WorkNodes, plan, a.plan.ShardID, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shard qviews.ShardID) error {
				response, err := s.queryServiceClient.StatisticsOnView(ctx, node, &viewpb.StatisticsOnViewRequest{
					ShardId: shard.IntoProto(), Version: plan.GetVersion(), Mvcc: plan.GetMvcc(),
					PartitionIds: plan.GetStatisticsRequest().GetPartitionIds(),
				})
				if err != nil {
					return err
				}
				rows.Add(response.GetRowCount())
				return nil
			})
			return a.plan, err
		},
	})
	if err != nil {
		return 0, err
	}
	return rows.Load(), nil
}
