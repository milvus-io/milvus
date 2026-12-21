package queryclient

import (
	"context"
	"io"
	"sync"
	"time"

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
	hybrid := a.response.Plan.GetLegacySearchRequest().GetIsAdvanced()
	for i := range count {
		if hybrid {
			workerCtxs[i], cancels[i] = commonctx.MergeContext(ctx, s.ctx)
		} else {
			// The ordinary stream's parent already follows client shutdown.
			workerCtxs[i], cancels[i] = context.WithCancel(ctx) //nolint:gosec // G118: workerGroup owns cancellation on success, cancelAll on failure.
		}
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
	var first sync.Once
	var firstErr error
	err = s.fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response.Plan, a.plan.ShardID, func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryPlan, id qviews.ShardID) error {
		for i := range count {
			child, err := open(workerCtxs[i], node, i)
			if err != nil {
				first.Do(func() {
					firstErr = &workNodeFailure{node: node, shardID: id, err: err}
					cancelAll()
				})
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
		return nil, firstErr
	}
	for i := range count {
		stream, combineErr := combine(i, children[i])
		if combineErr != nil {
			return streams, combineErr
		}
		children[i] = nil
		if hybrid {
			streams = append(streams, &shardReduceStream[T]{stream: stream, ctx: workerCtxs[i], cancel: cancels[i], plan: a.plan})
		} else {
			streams = append(streams, &workerGroup[T]{ReduceStream: stream, cancel: cancels[i]})
		}
	}
	return streams, nil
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
		// The shared plan can still hedge before any sub-search opens.
		// Once open, sub-searches cannot hedge or restart independently.
		params.hedgeOp = ""
		register = req.registerCancel
	} else {
		params.hedgeOp = "search_stream"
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
			child := &workerReduceStream[*internalpb.SearchResults]{ReduceStream: stream, node: node, shardID: a.plan.ShardID}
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
	params.hedgeOp = "query_stream"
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
			return &workerReduceStream[*internalpb.RetrieveResults]{ReduceStream: stream, node: node, shardID: a.plan.ShardID}, nil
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
	if setupCtx == nil {
		setupCtx = ctx
	}
	if params.hedgeOp == "" {
		var streams []reduce.ReduceStream[T]
		params.execute = func(attemptCtx context.Context, a *plannedShard, _ *hedgeRound) (*ShardPlan, error) {
			var err error
			streams, err = open(attemptCtx, ctx, a)
			return a.plan, err
		}
		plan, err := s.executeShard(setupCtx, channel, params)
		return streams, plan, err
	}
	// The shard owns a longer-lived context than the setup errgroup. Close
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
	params.execute = func(execCtx context.Context, a *plannedShard, h *hedgeRound) (*ShardPlan, error) {
		var attemptCtx context.Context
		attemptCtx, stop = context.WithCancel(ctx)
		if h != nil {
			pending, err := startStreamRace(attemptCtx, a, h, open, published)
			if err != nil {
				stop()
				return a.plan, err
			}
			stream = pending
		} else {
			streams, err := open(execCtx, attemptCtx, a)
			if err != nil {
				stop()
				return a.plan, err
			}
			stream = streams[0]
		}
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
			if err := retry.prepareRetry(err, true); err != nil {
				return nil, nil, nil, err
			}
			next, err := s.executeShard(ctx, channel, params)
			return stream, stop, next, err
		},
	}
	return []reduce.ReduceStream[T]{shard}, published, nil
}

type firstResult[T any] struct {
	stream   reduce.ReduceStream[T]
	chunk    T
	eof      bool
	closeErr error
}

// Stream setup returns as soon as one reducer is open, even if the other
// attempt is still planning. Neither reducer consumes a chunk before demand.
type hedgedStream[T any] struct {
	demand    chan struct{}
	done      chan attemptResult[firstResult[T]]
	winner    reduce.ReduceStream[T]
	closeErr  error
	published *ShardPlan
}

func startStreamRace[T any](ctx context.Context, primary *plannedShard, h *hedgeRound, open streamOpener[T], published *ShardPlan) (*hedgedStream[T], error) {
	pending := &hedgedStream[T]{
		demand: make(chan struct{}), done: make(chan attemptResult[firstResult[T]], 1), published: published,
	}
	opened := make(chan struct{}, 2)
	done := pending.done
	go func() {
		done <- raceAttempts(ctx, primary, h, func(ctx context.Context, a *plannedShard) attemptResult[firstResult[T]] {
			result := attemptResult[firstResult[T]]{plan: a.plan}
			streams, err := open(ctx, ctx, a)
			if err != nil {
				result.err = err
				return result
			}
			stream := streams[0]
			// Other vchannels may still be opening. Stop before publishing
			// readiness, and never rearm a timer that already fired.
			openedAt := time.Now()
			remaining := h.deadline.Sub(openedAt)
			paused := a == primary && remaining > 0 && h.timer.Stop()
			opened <- struct{}{}
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-pending.demand:
				result.idle = time.Since(openedAt)
				if paused {
					h.timer.Reset(remaining)
				}
				// Close must also wake children whose Recv waits for Close.
				closed := make(chan struct{})
				stop := context.AfterFunc(ctx, func() {
					closeStream(ctx, stream)
					close(closed)
				})
				result.value.chunk, err = stream.Recv()
				if !stop() {
					<-closed
					result.err = ctx.Err()
					return result
				}
			}
			if err != nil && !errors.Is(err, io.EOF) {
				result.value.closeErr = stream.Close()
				result.err = err
				return result
			}
			result.value.stream = stream
			result.value.eof = errors.Is(err, io.EOF)
			result.discard = func() { closeStream(ctx, stream) }
			return result
		})
	}()
	select {
	case <-opened:
		return pending, nil
	case result := <-pending.done:
		return nil, result.err
	}
}

func (s *hedgedStream[T]) Recv() (T, error) {
	if s.winner != nil {
		return s.winner.Recv()
	}
	close(s.demand)
	result := <-s.done
	s.done = nil
	var zero T
	if result.err != nil {
		s.closeErr = result.value.closeErr
		return zero, result.err
	}
	*s.published = *result.plan
	s.winner = result.value.stream
	if result.value.eof {
		return zero, io.EOF
	}
	return result.value.chunk, nil
}

func (s *hedgedStream[T]) Close() error {
	// The owning shard cancels both attempts before joining us.
	if s.done != nil {
		result := <-s.done
		s.done = nil
		s.winner = result.value.stream
	}
	if s.winner != nil {
		return s.winner.Close()
	}
	return s.closeErr
}

func (s *hedgedStream[T]) Interrupt() (T, error) {
	if s.winner != nil {
		return s.winner.Interrupt()
	}
	var zero T
	return zero, merr.Wrap(merr.ErrServiceUnimplemented, "shard stream Interrupt before first output")
}
