package queryclient

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A worker stream must outlive setup. Each sub-search has its own cancel
// function; only a setup failure cancels all the sub-searches together.
func openWorkerStreams[T any](ctx context.Context, s *shardViewQueryClient, a *plannedShard, count int, register func(context.CancelFunc),
	open func(context.Context, qviews.WorkNode, int) (reduce.ReduceStream[T], error),
	combine func(int, []reduce.ReduceStream[T]) (reduce.ReduceStream[T], error),
) (streams []reduce.ReduceStream[T], err error) {
	workerCtxs := make([]context.Context, count)
	cancels := make([]context.CancelFunc, count)
	children := make([][]reduce.ReduceStream[T], count)
	failures := make([]workerFailures, count)
	hybrid := a.response.Plan.GetLegacySearchRequest().GetIsAdvanced()
	for i := range count {
		if hybrid {
			workerCtxs[i], cancels[i] = commonctx.MergeContext(ctx, s.ctx)
		} else {
			// The ordinary stream's parent already follows client shutdown.
			workerCtxs[i], cancels[i] = context.WithCancel(ctx) //nolint:gosec // G118: workerGroup owns cancellation on success, cancelAll on failure.
		}
		workerCtxs[i] = context.WithValue(workerCtxs[i], workerFailuresKey{}, &failures[i])
		if register != nil {
			register(cancels[i])
		}
	}
	cancelAll := func() {
		for _, cancel := range cancels {
			cancel()
		}
	}
	defer func() {
		if err != nil {
			cancelAll()
			for _, group := range children {
				for _, child := range group {
					closeStream(ctx, child)
				}
			}
			for _, stream := range streams {
				closeStream(ctx, stream)
			}
			streams = nil
		}
	}()
	var mu sync.Mutex
	err = s.fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response.Plan, a.plan.ShardID, func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryPlan, id qviews.ShardID) error {
		for i := range count {
			child, err := open(workerCtxs[i], node, i)
			if err != nil {
				cancelAll()
				return err
			}
			if child != nil { // Skipped hybrid sub-searches have no worker stream.
				mu.Lock()
				children[i] = append(children[i], child)
				mu.Unlock()
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i := range count {
		childStream, combineErr := combine(i, children[i])
		if combineErr != nil {
			return streams, combineErr
		}
		stream := &arbitratedStream[T]{ReduceStream: childStream, failures: &failures[i], ctx: workerCtxs[i]}
		children[i] = nil
		if hybrid {
			streams = append(streams, &shardReduceStream[T]{stream: stream, ctx: workerCtxs[i], cancel: cancels[i], plan: a.plan})
		} else {
			streams = append(streams, &workerGroup[T]{ReduceStream: stream, cancel: cancels[i]})
		}
	}
	return streams, nil
}

// Shard reducers join the other children on failure. Arbitrate their raw
// errors before deciding whether this stream may restart.
type arbitratedStream[T any] struct {
	reduce.ReduceStream[T]
	ctx      context.Context
	failures *workerFailures
}

func (s *arbitratedStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil || errors.Is(err, io.EOF) {
		return chunk, err
	}
	errs := []error{err}
	for _, failure := range s.failures.take() {
		errs = append(errs, failure)
	}
	return chunk, selectFailure(s.ctx, errs)
}

type workerGroup[T any] struct {
	reduce.ReduceStream[T]
	cancel context.CancelFunc
}

func (g *workerGroup[T]) Close() error {
	g.cancel()
	return g.ReduceStream.Close()
}

func closeStream(ctx context.Context, stream io.Closer) {
	if err := stream.Close(); err != nil {
		mlog.Warn(ctx, "failed to close discarded shard stream", mlog.Err(err))
	}
}

// SearchStreams opens one reducer for ordinary Search or one per hybrid sub-search.
func (s *shardViewQueryClient) SearchStreams(ctx context.Context, req *ShardSearchRequest, chunkBytes int) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("SearchStreams requires a Search request")
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	params := request.params()
	var register func(context.CancelFunc)
	requests := []*internalpb.SearchRequest{request.Req}
	if request.Req.GetIsAdvanced() {
		var err error
		requests, err = viewquery.BuildSubSearchRequests(request.Req)
		if err != nil {
			return nil, nil, err
		}
		// All sub-searches commit to the same plan at successful setup.
		params.hybrid = true
		register = req.registerCancel
	}
	return streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, func(planCtx, streamCtx context.Context, a *plannedShard) (streams []searchreducestream.ReduceStream, err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response.Plan
		planned := []*internalpb.SearchRequest{plan.GetLegacySearchRequest()}
		if request.Req.GetIsAdvanced() {
			planned, err = viewquery.BuildSubSearchRequests(plan.GetLegacySearchRequest())
			if err != nil {
				return nil, err
			}
			if len(planned) != len(requests) {
				return nil, merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-search count")
			}
		}
		var stage searchOptimization
		if err := s.prepareSearchOptimization(a.executionContext(planCtx), a.response, a.plan.ShardID, request.TotalChannelNum, &stage, planned); err != nil {
			return nil, err
		}
		return openWorkerStreams(a.executionContext(streamCtx), s, a, len(requests), register, func(ctx context.Context, node qviews.WorkNode, i int) (searchreducestream.ReduceStream, error) {
			selection := qviews.WorkNodeSelection(plan, node)
			segments := selection.GetSegmentSelection()
			if request.Req.GetIsAdvanced() {
				if plan.GetLegacySearchRequest().GetSubReqs()[i].GetSkip() {
					return nil, nil
				}
				if subs := selection.GetSubSelections(); len(subs) > 0 {
					if len(subs) != len(requests) {
						return nil, merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-selection count")
					}
					segments = subs[i]
				}
			}
			subStage := &stage.stages[i]
			workerRequest := proto.Clone(planned[i]).(*internalpb.SearchRequest)
			workerRequest.MvccTimestamp = legacyMVCCForNode(plan.GetMvcc(), node)
			stream, err := s.queryServiceClient.SearchOnViewStream(ctx, node, &viewpb.SearchOnViewRequest{
				LegacyReq: workerRequest, SegmentSelection: segments, ShardId: a.plan.ShardID.IntoProto(),
				Version: plan.Version, Mvcc: plan.GetMvcc(), StreamChunkBytes: int64(chunkBytes), ExecutionOptions: subStage.options,
			})
			if err != nil {
				return nil, err
			}
			if stream == nil {
				return nil, merr.WrapErrServiceInternalMsg("SearchOnViewStream returned a nil stream for work node %s", node.String())
			}
			child := &workerReduceStream[*internalpb.SearchResults]{ReduceStream: stream}
			if subStage.filters != nil || subStage.isTopkReduce || subStage.isRecallEvaluation {
				// Include tuning flags even when no filter round ran.
				child.onFirstChunk = func(chunk *internalpb.SearchResults) error {
					subStage.mergeFeatures(node, &viewpb.SearchOnViewResponse{LegacyResults: chunk})
					if planned[i].GetCollectSearchReadUsage() {
						return subStage.mergeReadUsage(node, chunk)
					}
					return nil
				}
			}
			return child, nil
		}, func(i int, children []searchreducestream.ReduceStream) (searchreducestream.ReduceStream, error) {
			return searchreducestream.NewShardReduceStream(requests[i], children, chunkBytes)
		})
	})
}

func (s *shardViewQueryClient) QueryStream(ctx context.Context, req *ShardQueryRequest, chunkBytes int) (queryreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("QueryStream requires a Query request")
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	params := request.params()
	streams, plan, err := streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, func(_ context.Context, ctx context.Context, a *plannedShard) (streams []queryreducestream.ReduceStream, err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response.Plan
		return openWorkerStreams(a.executionContext(ctx), s, a, 1, nil, func(ctx context.Context, node qviews.WorkNode, _ int) (queryreducestream.ReduceStream, error) {
			stream, err := s.queryServiceClient.QueryOnViewStream(ctx, node, &viewpb.QueryOnViewRequest{
				LegacyReq: legacyRetrieveRequestForNode(plan, node), SegmentSelection: qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
				ShardId: a.plan.ShardID.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(), StreamChunkBytes: int64(chunkBytes),
			})
			if err != nil {
				return nil, err
			}
			if stream == nil {
				return nil, merr.WrapErrServiceInternalMsg("QueryOnViewStream returned a nil stream for work node %s", node.String())
			}
			return stream, nil
		}, func(_ int, children []queryreducestream.ReduceStream) (queryreducestream.ReduceStream, error) {
			return queryreducestream.NewShardReduceStream(ctx, request.Req, request.Schema, children, chunkBytes)
		})
	})
	if err != nil {
		return nil, nil, err
	}
	return streams[0], plan, nil
}

// Planning and filter RPCs end with setup. Successful worker streams outlive it.
type streamOpener[T any] func(planCtx, streamCtx context.Context, a *plannedShard) ([]reduce.ReduceStream[T], error)

func streamShard[T any](ctx, setupCtx context.Context, register func(context.CancelFunc), s *shardViewQueryClient,
	channel string, params *shardExecParams, open streamOpener[T],
) ([]reduce.ReduceStream[T], *ShardPlan, error) {
	ctx = s.withRetryContext(ctx)
	if setupCtx == nil {
		setupCtx = ctx
	} else {
		setupCtx = WithQueryRetryContext(setupCtx, QueryRetryContextFromContext(ctx))
	}
	if params.hybrid {
		var streams []reduce.ReduceStream[T]
		params.execute = func(attemptCtx context.Context, a *plannedShard) (*ShardPlan, error) {
			var err error
			streams, err = open(attemptCtx, ctx, a)
			return a.plan, err
		}
		plan, err := s.executeShard(setupCtx, channel, params)
		return streams, plan, err
	}
	// The shard owns a longer-lived context than the setup fanout. Close
	// cancels opening, the first receive, and any replan before waiting.
	ctx, cancel := commonctx.MergeContext(ctx, s.ctx)
	if register != nil {
		register(cancel)
	}
	retry := &shardRetryState{}
	params.retryState = retry
	published := &ShardPlan{}
	var stream reduce.ReduceStream[T]
	var stop context.CancelFunc
	params.execute = func(execCtx context.Context, a *plannedShard) (*ShardPlan, error) {
		var attemptCtx context.Context
		attemptCtx, stop = context.WithCancel(ctx)
		streams, err := open(execCtx, attemptCtx, a)
		if err != nil {
			stop()
			return a.plan, err
		}
		stream = streams[0]
		return a.plan, nil
	}
	plan, err := s.executeShard(setupCtx, channel, params)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	*published = *plan
	shard := &shardReduceStream[T]{
		stream: stream, ctx: ctx, cancel: cancel, workerCancel: stop, plan: published,
		restart: func(err error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareRetry(ctx, err); err != nil {
				return nil, nil, nil, err
			}
			next, err := s.executeShard(ctx, channel, params)
			return stream, stop, next, err
		},
	}
	return []reduce.ReduceStream[T]{shard}, published, nil
}

// publicStream is the collection-level boundary. Worker evidence has been
// recorded and shard-local recovery has finished before this conversion.
type publicStream[T any] struct {
	reduce.ReduceStream[T]
	retry *QueryRetryContext
}

func (s *publicStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil || errors.IsAny(err, io.EOF, io.ErrClosedPipe) {
		return chunk, err
	}
	return chunk, s.retry.publicStreamError(err)
}
