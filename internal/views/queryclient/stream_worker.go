package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

// workerReduceStream merges attempt-local search metadata once.
type workerReduceStream[T any] struct {
	reduce.ReduceStream[T]
	onFirstChunk func(T) error // Adds attempt-local Search metadata exactly once.
}

func (s *workerReduceStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil && s.onFirstChunk != nil {
		err = s.onFirstChunk(chunk)
		s.onFirstChunk = nil
	}
	return chunk, err
}

// A worker stream must outlive setup. Each sub-search has its own cancel
// function; only a setup failure cancels all the sub-searches together.
func openWorkerStreams[T any](ctx context.Context, s *shardExecutor, a *plannedShard, count int, register func(context.CancelFunc),
	open func(context.Context, workerDispatcher, qviews.WorkNode, int) (reduce.ReduceStream[T], error),
	combine func(int, []reduce.ReduceStream[T]) (reduce.ReduceStream[T], error),
) (streams []*workerGroup[T], err error) {
	workerCtxs := make([]context.Context, count)
	cancels := make([]context.CancelFunc, count)
	children := make([][]reduce.ReduceStream[T], count)
	failures := make([]reducerFailures, count)
	hybrid := a.response.GetLegacySearchRequest().GetIsAdvanced()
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
	err = s.dispatch(a.opts).fanOutToWorkNodes(ctx, a.plan.WorkNodes, a.response, a.plan.ShardID, func(_ context.Context, node qviews.WorkNode, _ *executionPlan, id qviews.ShardID) error {
		for i := range count {
			opts := a.opts
			opts.failures = &failures[i]
			child, err := open(workerCtxs[i], s.dispatch(opts), node, i)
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
		stream := &arbitratedStream[T]{ReduceStream: childStream, failures: &failures[i], gated: a.opts.gate != nil, ctx: workerCtxs[i]}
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
	failures  *reducerFailures
	gated     bool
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
	if s.onFailure != nil || s.gated {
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
