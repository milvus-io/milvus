package queryclient

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func (req *ShardSearchRequest) params(cfg SelectionConfig, mode shardExecMode) *shardExecParams {
	return &shardExecParams{
		selection:        cfg,
		mode:             mode,
		round:            req.round,
		collectionID:     req.Req.CollectionID,
		consistencyLevel: req.Req.ConsistencyLevel,
		mvcc:             req.MVCC,
		wholeRetry:       req.wholeRetry,
		barrierMVCC:      req.BarrierMVCC,
		buildPlanReq: func(vchannel string) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: req.Req.CollectionID, Vchannel: vchannel, PartitionIds: req.Req.PartitionIDs,
				Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: req.Req},
			}
		},
	}
}

func (req *ShardQueryRequest) params(cfg SelectionConfig, mode shardExecMode) *shardExecParams {
	return &shardExecParams{
		selection:        cfg,
		mode:             mode,
		collectionID:     req.Req.CollectionID,
		consistencyLevel: req.Req.ConsistencyLevel,
		mvcc:             req.MVCC,
		wholeRetry:       req.wholeRetry,
		barrierMVCC:      req.BarrierMVCC,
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

// raceMirror owns first-success publication and warmup lifetime. The target
// runs without foreground routing state from the outset. Only observations
// available at foreground completion can affect this request.
func runMirror[T any](ctx context.Context, s *shardExecutor, primary *plannedShard,
	run func(context.Context, *plannedShard, *batchResponses[T]) error,
) attemptResult[*batchResponses[T]] {
	// Either loser may finish an RPC after the winner returns. Buffer both
	// branches and publish only the evidence available at that boundary.
	failures := &workerFailures{deferred: true}
	var branches [2]error
	result := raceMirror(ctx, s.ctx, primary, func(ctx context.Context, a *plannedShard, responses *batchResponses[T]) error {
		index := 0
		if a != primary {
			index = 1
			ctx = WithQueryRetryContext(ctx, nil)
		}
		a.opts.failures = failures
		err := run(ctx, a, responses)
		branches[index] = err
		return err
	})
	for _, failure := range failures.take() {
		failure.observe(ctx, primary.opts.observation, s.breaker)
	}
	if result.err != nil && ctx.Err() == nil {
		// Both branches have joined. A mixed failure must not unlock the
		// one permitted overload switch.
		result.err = selectFailure(ctx, branches[:])
		if classifyQueryError(result.err) == queryQNOverload &&
			(classifyQueryError(branches[0]) != queryQNOverload || classifyQueryError(branches[1]) != queryQNOverload) {
			primary.hasDifferentReplica = false
		}
	}
	return result
}

func batch[T any](s *shardExecutor, params *shardExecParams, r *shardRetryState,
	prepare func(context.Context, *plannedShard, *searchOptimization) error,
	dispatch func(context.Context, workerDispatcher, qviews.WorkNode, *executionPlan, qviews.ShardID, *searchOptimization) (*T, error),
	reducer batchReducer[T],
) shardDispatch[*batchResponses[T]] {
	// Keep the reducer and the caller's request out of background callbacks.
	run := func(ctx context.Context, a *plannedShard, responses *batchResponses[T]) (err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		workers := s.dispatch(a.opts)
		var stage searchOptimization
		if prepare != nil {
			if err = prepare(ctx, a, &stage); err != nil {
				return err
			}
		}
		return workers.fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response, a.plan.ShardID, func(ctx context.Context, node qviews.WorkNode, plan *executionPlan, id qviews.ShardID) error {
			resp, err := dispatch(ctx, workers, node, plan, id, &stage)
			if err == nil && resp != nil {
				responses.add(resp)
			}
			return err
		})
	}
	return func(ctx context.Context, primary *plannedShard, _ time.Time) attemptResult[*batchResponses[T]] {
		var result attemptResult[*batchResponses[T]]
		if primary.mirror != nil {
			result = runMirror(ctx, s, primary, run)
		} else if params.selection.HedgeEnabled && primary.hasDifferentReplica &&
			r.overload == nil && r.retry.CanClaimExecHedge(r.key) {
			result = runHedge(ctx, s, r, params.selection, primary, run)
		} else {
			result.plan = primary.plan
			result.value = &batchResponses[T]{values: make([]*T, 0, len(primary.plan.WorkNodes))}
			result.err = run(ctx, primary, result.value)
		}
		if result.err != nil {
			return result
		}
		for _, resp := range result.value.values {
			if err := reducer.Add(result.plan.ShardID, resp); err != nil {
				reducer.ResetShard(result.plan.ShardID)
				result.err = err
				return result
			}
		}
		return result
	}
}

func (s *shardExecutor) Search(ctx context.Context, req *ShardSearchRequest) (*ShardPlan, error) {
	params := req.params(s.selectionConfig(), execBatch)
	r := &shardRetryState{}
	channelCount, collectUsage := req.TotalChannelNum, req.Req.GetCollectSearchReadUsage()
	dispatch := batch(s, params, r, func(ctx context.Context, a *plannedShard, stage *searchOptimization) error {
		return s.dispatch(a.opts).prepareSearchOptimization(ctx, a.response, a.plan.ShardID, channelCount, stage, nil)
	}, func(ctx context.Context, workers workerDispatcher, node qviews.WorkNode, plan *executionPlan, id qviews.ShardID, stage *searchOptimization) (*viewpb.SearchOnViewResponse, error) {
		resp, err := workers.SearchOnView(ctx, wal.WrapNode(node, plan.source), &viewpb.SearchOnViewRequest{
			ExecutionOptions:    stage.options,
			SubExecutionOptions: stage.subOptions,
			LegacyReq:           legacySearchRequestForNode(plan, node),
			SegmentSelection:    qviews.WorkNodeSelection(plan.WorkNodes, node).GetSegmentSelection(),
			SubSelections:       qviews.WorkNodeSelection(plan.WorkNodes, node).GetSubSelections(),
			ShardId:             id.IntoProto(), Version: plan.Version, Mvcc: plan.Mvcc,
		})
		if err != nil {
			return nil, err
		}
		if err := stage.merge(node, resp, collectUsage); err != nil {
			return nil, err
		}
		return resp, nil
	}, req.Reducer)
	result := executeShard(ctx, s, req.VChannel, params, r, dispatch)
	return result.plan, result.err
}

func (s *shardExecutor) Query(ctx context.Context, req *ShardQueryRequest) (*ShardPlan, error) {
	params := req.params(s.selectionConfig(), execBatch)
	r := &shardRetryState{}
	collectUsage := req.Req.GetCollectQueryReadUsage()
	dispatch := batch(s, params, r, nil, func(ctx context.Context, workers workerDispatcher, node qviews.WorkNode, plan *executionPlan, id qviews.ShardID, _ *searchOptimization) (*viewpb.QueryOnViewResponse, error) {
		resp, err := workers.QueryOnView(ctx, wal.WrapNode(node, plan.source), &viewpb.QueryOnViewRequest{
			LegacyReq:        legacyRetrieveRequestForNode(plan, node),
			SegmentSelection: qviews.WorkNodeSelection(plan.WorkNodes, node).GetSegmentSelection(),
			ShardId:          id.IntoProto(), Version: plan.Version, Mvcc: plan.Mvcc,
		})
		if err != nil {
			return nil, err
		}
		if !collectUsage && isEmptySuccessfulQueryResponse(resp) {
			return nil, nil
		}
		return resp, nil
	}, req.Reducer)
	result := executeShard(ctx, s, req.VChannel, params, r, dispatch)
	return result.plan, result.err
}
