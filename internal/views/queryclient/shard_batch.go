package queryclient

import (
	"context"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// runShardBatch joins all workers before reduction. Plan order follows the
// resolver even when shards finish or replan out of order.
func runShardBatch(ctx context.Context, channels []string, run func(context.Context, string) (*ShardPlan, error)) ([]ShardPlan, error) {
	plans := make([]ShardPlan, len(channels))
	group, groupCtx := errgroup.WithContext(ctx)
	for i, channel := range channels {
		group.Go(func() error {
			plan, err := run(groupCtx, channel)
			if err != nil {
				return err
			}
			plans[i] = *plan
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return plans, nil
}

func (c *viewQueryClientImpl) searchBatch(ctx context.Context, req *internalpb.SearchRequest) ([]*internalpb.SearchResults, []ShardPlan, error) {
	channels, err := c.deps.ShardResolver.ResolveVChannels(ctx, req.CollectionID)
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}
	collector := newSearchCollector()
	plans, err := runShardBatch(ctx, channels, func(ctx context.Context, channel string) (*ShardPlan, error) {
		return c.shardClient.Search(ctx, &ShardSearchRequest{
			TotalChannelNum: int32(len(channels)), VChannel: channel,
			Req: req, BarrierMVCC: req.GetMvccTimestamp(), Reducer: collector,
		})
	})
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}
	rows, err := collector.Reduce(ctx, req, plans)
	return rows, plans, ToMilvusError(err)
}

func (c *viewQueryClientImpl) queryBatch(ctx context.Context, req *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema, complete bool) ([]*internalpb.RetrieveResults, []ShardPlan, error) {
	channels, err := c.deps.ShardResolver.ResolveVChannels(ctx, req.CollectionID)
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}
	collector := newQueryCollector()
	collector.requireComplete = complete
	plans, err := runShardBatch(ctx, channels, func(ctx context.Context, channel string) (*ShardPlan, error) {
		return c.shardClient.Query(ctx, &ShardQueryRequest{
			VChannel: channel, Req: req, Schema: schema,
			BarrierMVCC: req.GetMvccTimestamp(), Reducer: collector,
		})
	})
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}
	rows, err := collector.Reduce(ctx, req, schema, plans)
	return rows, plans, ToMilvusError(err)
}

// Requery failure aborts the whole parent operation. Retrying Phase 1 here would
// mix its old reduced search results with a new schema or data snapshot.
func (c *viewQueryClientImpl) queryRetainedPlans(ctx context.Context, req *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema, plans []ShardPlan, percentile bool) (rows []*internalpb.RetrieveResults, err error) {
	defer func() { err = ToMilvusError(err) }()
	bases := make([]*internalpb.RetrieveRequest, len(plans))
	for i, plan := range plans {
		if len(plan.WorkNodes) == 0 {
			continue
		}
		base := req
		if percentile {
			base, err = percentileRequest(plan, req.Aggregates)
			if err != nil {
				return nil, err
			}
		}
		bases[i] = base
	}
	collector := newQueryCollector()
	group, groupCtx := errgroup.WithContext(ctx)
	for i, plan := range plans {
		base := bases[i]
		executionCtx := contextutil.WithQueryWALReplica(groupCtx, plan.walReplica)
		for _, node := range plan.WorkNodes {
			group.Go(func() error {
				request := proto.CloneOf(base)
				request.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
				response, err := c.shardClient.queryServiceClient.QueryOnView(executionCtx, node, &viewpb.QueryOnViewRequest{
					SegmentSelection: qviews.WorkNodeSelection(&viewpb.QueryPlan{WorkNodes: plan.Selections}, node).GetSegmentSelection(),
					LegacyReq:        request,
					ShardId:          plan.ShardID.IntoProto(),
					Version:          plan.Version,
					Mvcc:             plan.Mvcc,
				})
				if err != nil {
					return err
				}
				if !request.GetCollectQueryReadUsage() && isEmptySuccessfulQueryResponse(response) {
					return nil
				}
				return collector.Add(plan.ShardID, response)
			})
		}
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return collector.Reduce(ctx, req, schema, plans)
}

// Prepare all payloads before dispatch so a failed decode cannot leave workers running.
func percentileRequest(plan ShardPlan, scans []*planpb.Aggregate) (*internalpb.RetrieveRequest, error) {
	if plan.plannedRetrieve == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing planned percentile request")
	}
	base := proto.CloneOf(plan.plannedRetrieve)
	expr := &planpb.PlanNode{}
	if err := proto.Unmarshal(base.SerializedExprPlan, expr); err != nil {
		return nil, merr.Wrap(err, "decode retained percentile plan")
	}
	query := expr.GetQuery()
	query.Aggregates = scans
	query.OrderByFields = nil
	query.Limit = -1
	payload, err := proto.Marshal(expr)
	if err != nil {
		return nil, err
	}
	base.SerializedExprPlan = payload
	base.Aggregates = query.Aggregates
	base.OrderByFields = nil
	base.Limit = -1
	return base, nil
}
