package queryclient

import (
	"context"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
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
) (streams []*workerGroup[T], err error) {
	workerCtxs := make([]context.Context, count)
	cancels := make([]context.CancelFunc, count)
	children := make([][]reduce.ReduceStream[T], count)
	failures := make([]workerFailures, count)
	hybrid := a.response.GetLegacySearchRequest().GetIsAdvanced()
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
	err = s.fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response, a.plan.ShardID, func(_ context.Context, node qviews.WorkNode, _ *executionPlan, id qviews.ShardID) error {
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
		streams = append(streams, &workerGroup[T]{arbitratedStream: stream, cancel: cancels[i]})
	}
	return streams, nil
}

// Shard reducers join the other children on failure. Arbitrate their raw
// errors before deciding whether this stream may restart.
type arbitratedStream[T any] struct {
	reduce.ReduceStream[T]
	ctx       context.Context
	failures  *workerFailures
	onFirst   func()
	onFailure func(error)
}

func (s *arbitratedStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil || errors.Is(err, io.EOF) {
		if s.onFirst != nil && s.ctx.Err() == nil {
			s.onFirst()
			s.onFirst = nil
		}
		return chunk, err
	}
	errs := []error{err}
	for _, failure := range s.failures.take() {
		errs = append(errs, failure)
	}
	// Closing a sibling can cancel this worker context after a real failure
	// has already arrived. Keep its evidence for branch or round arbitration.
	ctx := s.ctx
	if s.onFailure != nil || ctx.Value(breakerGateKey{}) != nil {
		ctx = context.WithoutCancel(ctx)
	}
	err = selectFailure(ctx, errs)
	if s.onFailure != nil && classifyQueryError(err) != queryCanceled {
		s.onFailure(err)
	}
	return chunk, err
}

type workerGroup[T any] struct {
	*arbitratedStream[T]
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
	// A late opener can outlive the caller. Snapshot reducer inputs without
	// copying vector payloads. Hybrid expansion already owns its requests.
	hybrid, channels := request.Req.GetIsAdvanced(), request.TotalChannelNum
	var requests []*internalpb.SearchRequest
	if hybrid {
		var err error
		requests, err = viewquery.BuildSubSearchRequests(request.Req)
		if err != nil {
			return nil, nil, err
		}
		// All sub-searches commit to the same plan at successful setup.
		params.hybrid = true
		params.round = req.round
	} else {
		reducerReq := shallowcopy.Message(request.Req)
		reducerReq.GroupByFieldIds = slices.Clone(reducerReq.GroupByFieldIds)
		requests = []*internalpb.SearchRequest{reducerReq}
	}
	return streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, func(planCtx, streamCtx context.Context, a *plannedShard, register func(context.CancelFunc)) (streams []*workerGroup[*internalpb.SearchResults], err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response
		planned := []*internalpb.SearchRequest{plan.GetLegacySearchRequest()}
		if hybrid {
			planned, err = viewquery.BuildSubSearchRequests(plan.GetLegacySearchRequest())
			if err != nil {
				return nil, err
			}
			if len(planned) != len(requests) {
				return nil, merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-search count")
			}
		}
		var stage searchOptimization
		if err := s.prepareSearchOptimization(a.executionContext(planCtx), a.response, a.plan.ShardID, channels, &stage, planned); err != nil {
			return nil, err
		}
		return openWorkerStreams(a.executionContext(streamCtx), s, a, len(requests), register, func(ctx context.Context, node qviews.WorkNode, i int) (searchreducestream.ReduceStream, error) {
			selection := qviews.WorkNodeSelection(plan.WorkNodes, node)
			segments := selection.GetSegmentSelection()
			if hybrid {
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
			workerRequest.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
			stream, err := s.queryServiceClient.SearchOnViewStream(ctx, targetNode(node, plan.source), &viewpb.SearchOnViewRequest{
				LegacyReq: workerRequest, SegmentSelection: segments, ShardId: a.plan.ShardID.IntoProto(),
				Version: plan.Version, Mvcc: plan.Mvcc, StreamChunkBytes: int64(chunkBytes), ExecutionOptions: subStage.options,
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
	// The immutable schema is shared. Keep the reducer's order and aggregate
	// specifications independent of the caller without copying its wire plan.
	schema := request.Schema
	reducerReq := shallowcopy.Message(request.Req)
	reducerReq.SerializedExprPlan = nil
	reducerReq = proto.CloneOf(reducerReq)
	streams, plan, err := streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, func(_ context.Context, ctx context.Context, a *plannedShard, _ func(context.CancelFunc)) (streams []*workerGroup[*internalpb.RetrieveResults], err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response
		return openWorkerStreams(a.executionContext(ctx), s, a, 1, nil, func(ctx context.Context, node qviews.WorkNode, _ int) (queryreducestream.ReduceStream, error) {
			stream, err := s.queryServiceClient.QueryOnViewStream(ctx, targetNode(node, plan.source), &viewpb.QueryOnViewRequest{
				LegacyReq: legacyRetrieveRequestForNode(plan, node), SegmentSelection: qviews.WorkNodeSelection(plan.WorkNodes, node).GetSegmentSelection(),
				ShardId: a.plan.ShardID.IntoProto(), Version: plan.Version, Mvcc: plan.Mvcc, StreamChunkBytes: int64(chunkBytes),
			})
			if err != nil {
				return nil, err
			}
			if stream == nil {
				return nil, merr.WrapErrServiceInternalMsg("QueryOnViewStream returned a nil stream for work node %s", node.String())
			}
			return stream, nil
		}, func(_ int, children []queryreducestream.ReduceStream) (queryreducestream.ReduceStream, error) {
			return queryreducestream.NewShardReduceStream(ctx, reducerReq, schema, children, chunkBytes)
		})
	})
	if err != nil {
		return nil, nil, err
	}
	return streams[0], plan, nil
}

// Planning and filter RPCs end with setup. Successful worker streams outlive it.
type streamOpener[T any] func(planCtx, streamCtx context.Context, a *plannedShard, register func(context.CancelFunc)) ([]*workerGroup[T], error)

type streamResult[T any] struct {
	streams        []reduce.ReduceStream[T]
	streamCancel   context.CancelFunc
	replicaID      int64
	hedgeSent      bool
	hasAlternative bool
}

// Only the foreground installs receive hooks. A priming failure belongs to
// setup and cannot authorize a whole-request retry in a later receive round.
func (result *streamResult[T]) publish(groups []*workerGroup[T], first []firstChunk[T], params *shardExecParams, plan *ShardPlan) {
	result.streams = make([]reduce.ReduceStream[T], len(groups))
	var remaining atomic.Int32
	remaining.Store(int32(len(groups)))
	for i, group := range groups {
		var stream reduce.ReduceStream[T] = group
		if first != nil {
			primed := &primedReduceStream[T]{ReduceStream: group, hasFirst: true, first: first[i].value, firstErr: first[i].err}
			if params.hybrid {
				cancel := result.streamCancel
				primed.onClose = func() {
					if remaining.Add(-1) == 0 {
						cancel()
					}
				}
			}
			stream = primed
		}
		if params.hybrid {
			if round := params.round; round != nil {
				observation := shardReceiveFailure{
					key: params.retryState.key, replicaID: result.replicaID,
					hedgeSent: result.hedgeSent, hasAlternative: result.hasAlternative,
					wasOverloadSwitch: params.retryState.fromOverloadSwitch,
				}
				group.onFailure = func(err error) {
					failure := observation
					failure.err = err
					round.record(failure)
				}
			}
			stream = &shardReduceStream[T]{stream: stream, ctx: group.ctx, cancel: group.cancel, plan: plan}
		}
		result.streams[i] = stream
	}
}

func observeFirstChunks[T any](ctx context.Context, groups []*workerGroup[T], a *plannedShard, sample func()) {
	var remaining atomic.Int32
	for i, group := range groups {
		req := a.response.GetLegacySearchRequest()
		if req.GetIsAdvanced() && req.GetSubReqs()[i].GetSkip() {
			continue
		}
		remaining.Add(1)
		group.onFirst = func() {
			if remaining.Add(-1) == 0 {
				sample()
			}
		}
	}
	if remaining.Load() == 0 && ctx.Err() == nil {
		sample()
	}
}

func streamShard[T any](ctx, setupCtx context.Context, register func(context.CancelFunc), s *shardViewQueryClient,
	channel string, params *shardExecParams, open streamOpener[T],
) ([]reduce.ReduceStream[T], *ShardPlan, error) {
	ctx = s.withRetryContext(ctx)
	params.streaming = true
	params.selection = s.selectionConfig()
	ctx = context.WithValue(ctx, qnScopeKey{}, qnScope{params.collectionID, params.selection.Decay})
	if setupCtx == nil {
		setupCtx = ctx
	} else {
		setupCtx = WithQueryRetryContext(setupCtx, QueryRetryContextFromContext(ctx))
	}
	var cancel context.CancelFunc
	if !params.hybrid {
		ctx, cancel = commonctx.MergeContext(ctx, s.ctx)
		if register != nil {
			register(cancel)
		}
		register = nil
	}
	retry := &shardRetryState{}
	params.retryState = retry
	var current streamResult[T]
	params.execute = func(execCtx context.Context, a *plannedShard) (*ShardPlan, error) {
		cfg, key, started := params.selection, retry.key, retry.attemptStarted
		sample := func() {
			now := time.Now()
			s.stats.recordShard(key.collectionID, now, now.Sub(started), cfg.Decay)
		}
		if cfg.HedgeEnabled && a.hasDifferentReplica && retry.overload == nil && retry.retry.CanClaimExecHedge(key) {
			result := runStreamHedge(execCtx, ctx, s, params, a, open)
			if result.err == nil {
				current = result.value
				if register != nil {
					register(current.streamCancel)
				}
				sample()
			}
			return result.plan, result.err
		}
		attemptCtx := ctx
		var stop context.CancelFunc
		if !params.hybrid {
			attemptCtx, stop = context.WithCancel(ctx)
		}
		groups, err := open(execCtx, attemptCtx, a, register)
		if err != nil {
			if stop != nil {
				stop()
			}
			return a.plan, err
		}
		current = streamResult[T]{
			streamCancel: stop, replicaID: a.plan.ShardID.ReplicaID, hasAlternative: a.hasDifferentReplica,
		}
		observeFirstChunks(execCtx, groups, a, sample)
		current.publish(groups, nil, params, a.plan)
		return a.plan, nil
	}
	plan, err := s.executeShard(setupCtx, channel, params)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return nil, nil, err
	}
	if params.hybrid {
		return current.streams, plan, nil
	}
	published := *plan
	shard := &shardReduceStream[T]{
		stream: current.streams[0], ctx: ctx, cancel: cancel, workerCancel: current.streamCancel, plan: &published,
		restart: func(err error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareRetry(ctx, err); err != nil {
				return nil, nil, nil, err
			}
			next, err := s.executeShard(ctx, channel, params)
			return current.streams[0], current.streamCancel, next, err
		},
	}
	return []reduce.ReduceStream[T]{shard}, &published, nil
}

// publicStream is the collection-level boundary. Worker evidence has been
// recorded and shard-local recovery has finished before this conversion.
type publicStream[T any] struct {
	reduce.ReduceStream[T]
	retry *QueryRetryContext
	round *hybridReceiveRound
}

func (s *publicStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil || errors.IsAny(err, io.EOF, io.ErrClosedPipe) {
		return chunk, err
	}
	if s.round != nil {
		// The final reducer may hide a veto from another vchannel. Defer all
		// Hybrid retry charges until the owner has joined the entire round.
		return chunk, ToMilvusError(err)
	}
	return chunk, s.retry.publicStreamError(err)
}
