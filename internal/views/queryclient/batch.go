package queryclient

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (req *ShardSearchRequest) params() *shardExecParams {
	return &shardExecParams{
		collectionID:     req.Req.CollectionID,
		consistencyLevel: req.Req.ConsistencyLevel,
		mvcc:             req.MVCC,
		retryErrors:      req.retryErrors,
		barrierMVCC:      req.BarrierMVCC,
		planHedgeOp:      "plan_search",
		hedgeOp:          "search",
		buildPlanReq: func(vchannel string) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: req.Req.CollectionID, Vchannel: vchannel, PartitionIds: req.Req.PartitionIDs,
				Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: req.Req},
			}
		},
	}
}

func (req *ShardQueryRequest) params() *shardExecParams {
	return &shardExecParams{
		collectionID:     req.Req.CollectionID,
		consistencyLevel: req.Req.ConsistencyLevel,
		mvcc:             req.MVCC,
		retryErrors:      req.retryErrors,
		barrierMVCC:      req.BarrierMVCC,
		planHedgeOp:      "plan_query",
		hedgeOp:          "query",
		buildPlanReq: func(vchannel string) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: req.Req.CollectionID, Vchannel: vchannel, PartitionIds: req.Req.PartitionIDs,
				Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: req.Req},
			}
		},
	}
}

type batchReducer[T any] interface {
	Add(qviews.ShardID, *T) error
	ResetShard(qviews.ShardID)
}

// A branch owns its responses until the foreground caller picks a winner.
// A background mirror drops both buffered and late responses.
type batchResponses[T any] struct {
	mu        sync.Mutex
	values    []*T
	discarded bool
}

func (b *batchResponses[T]) add(resp *T) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.discarded {
		b.values = append(b.values, resp)
	}
}

func (b *batchResponses[T]) discard() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.discarded = true
	b.values = nil
}

func batch[T any](s *shardViewQueryClient,
	prepare func(context.Context, *plannedShard, *searchOptimization) error,
	dispatch func(context.Context, qviews.WorkNode, *viewpb.QueryPlan, qviews.ShardID, *searchOptimization) (*T, error),
	reducer batchReducer[T],
) func(context.Context, *plannedShard, *hedgeRound) (*ShardPlan, error) {
	// Keep the reducer and the caller's request out of background callbacks.
	run := func(ctx context.Context, a *plannedShard, responses *batchResponses[T]) (err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		ctx = a.executionContext(ctx)
		var stage searchOptimization
		if prepare != nil {
			if err = prepare(ctx, a, &stage); err != nil {
				return err
			}
		}
		return s.fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response.Plan, a.plan.ShardID, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, id qviews.ShardID) error {
			resp, err := dispatch(ctx, node, plan, id, &stage)
			if err == nil && resp != nil {
				responses.add(resp)
			}
			return err
		})
	}
	return func(ctx context.Context, primary *plannedShard, h *hedgeRound) (*ShardPlan, error) {
		var result attemptResult[*batchResponses[T]]
		if primary.mirror != nil {
			result = raceMirror(ctx, s.ctx, primary, run)
		} else {
			result = raceAttempts(ctx, primary, h, func(ctx context.Context, a *plannedShard) attemptResult[*batchResponses[T]] {
				responses := &batchResponses[T]{values: make([]*T, 0, len(a.plan.WorkNodes))}
				return attemptResult[*batchResponses[T]]{value: responses, plan: a.plan, err: run(ctx, a, responses)}
			})
		}
		if result.err != nil {
			return result.plan, result.err
		}
		for _, resp := range result.value.values {
			if err := reducer.Add(result.plan.ShardID, resp); err != nil {
				reducer.ResetShard(result.plan.ShardID)
				return result.plan, err
			}
		}
		return result.plan, nil
	}
}

func (s *shardViewQueryClient) Search(ctx context.Context, req *ShardSearchRequest) (*ShardPlan, error) {
	params := req.params()
	params.allowMirror = true
	channelCount, collectUsage := req.TotalChannelNum, req.Req.GetCollectSearchReadUsage()
	params.execute = batch(s, func(ctx context.Context, a *plannedShard, stage *searchOptimization) error {
		return s.prepareSearchOptimization(ctx, a.response, a.plan.ShardID, channelCount, stage, nil)
	}, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, id qviews.ShardID, stage *searchOptimization) (*viewpb.SearchOnViewResponse, error) {
		resp, err := s.queryServiceClient.SearchOnView(ctx, node, &viewpb.SearchOnViewRequest{
			ExecutionOptions:    stage.options,
			SubExecutionOptions: stage.subOptions,
			LegacyReq:           legacySearchRequestForNode(plan, node),
			SegmentSelection:    qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
			SubSelections:       qviews.WorkNodeSelection(plan, node).GetSubSelections(),
			ShardId:             id.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(),
		})
		if err != nil {
			return nil, err
		}
		if err := merr.Error(resp.GetLegacyResults().GetStatus()); err != nil {
			return nil, err
		}
		if err := stage.merge(node, resp, collectUsage); err != nil {
			return nil, err
		}
		return resp, nil
	}, req.Reducer)
	return s.executeShard(ctx, req.VChannel, params)
}

func (s *shardViewQueryClient) Query(ctx context.Context, req *ShardQueryRequest) (*ShardPlan, error) {
	params := req.params()
	params.allowMirror = true
	collectUsage := req.Req.GetCollectQueryReadUsage()
	params.execute = batch(s, nil, func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, id qviews.ShardID, _ *searchOptimization) (*viewpb.QueryOnViewResponse, error) {
		resp, err := s.queryServiceClient.QueryOnView(ctx, node, &viewpb.QueryOnViewRequest{
			LegacyReq:        legacyRetrieveRequestForNode(plan, node),
			SegmentSelection: qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
			ShardId:          id.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(),
		})
		if err != nil {
			return nil, err
		}
		if err := merr.Error(resp.GetLegacyResults().GetStatus()); err != nil {
			return nil, err
		}
		if !collectUsage && isEmptySuccessfulQueryResponse(resp) {
			return nil, nil
		}
		return resp, nil
	}, req.Reducer)
	return s.executeShard(ctx, req.VChannel, params)
}
