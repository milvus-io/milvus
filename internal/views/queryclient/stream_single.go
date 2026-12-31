package queryclient

import (
	"context"
	"io"
	"sync"

	"google.golang.org/protobuf/proto"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (o openedStream[T]) single() reduce.ReduceStream[T] {
	if o.first == nil {
		return o.groups[0]
	}
	first := o.first[0]
	return ha.NewPrimedReduceStream[T](o.groups[0], first.value, first.err, nil)
}

func (o openedStream[T]) publishSingle(ctx context.Context, cancel context.CancelFunc, plan *ShardPlan,
	retry *shardRetryState, setup func(context.Context) attemptResult[openedStream[T]],
) *shardReduceStream[T] {
	published := *plan
	return &shardReduceStream[T]{
		stream: o.single(), ctx: ctx, cancel: cancel, workerCancel: o.streamCancel, plan: &published,
		restart: func(err error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareRetry(ctx, err); err != nil {
				return nil, nil, nil, err
			}
			next := setup(ctx)
			if next.err != nil {
				return nil, nil, nil, next.err
			}
			return next.value.single(), next.value.streamCancel, next.plan, nil
		},
	}
}

// shardReduceStream can replace a failed vchannel attempt only before returning
// its first Chunk. After that boundary, the parent must discard its own state too.
type shardReduceStream[T any] struct {
	recvMu       sync.Mutex                                                                  // Serializes receive, replacement and final cleanup.
	stream       reduce.ReduceStream[T]                                                      // Owns the current per-vchannel reducer.
	ctx          context.Context                                                             // Bounds both receiving and replanning.
	cancel       context.CancelFunc                                                          // Cancels worker RPCs and a pending replan before Close waits.
	plan         *ShardPlan                                                                  // Winning plan; callers read it only after Close.
	workerCancel context.CancelFunc                                                          // Cancels the workers for the current attempt before a retry.
	restart      func(error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) // Reopens with the same shard retry state.
	terminal     error                                                                       // Preserves EOF or a terminal failure across later Recv calls.
	closed       bool                                                                        // Rejects receives after Close completes.
	closeOnce    sync.Once                                                                   // Runs cancellation and cleanup once.
	closeErr     error                                                                       // Retains cleanup failure for repeated Close calls.
}

func (s *shardReduceStream[T]) Recv() (T, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	var zero T
	if s.closed {
		return zero, io.ErrClosedPipe
	}
	for s.terminal == nil {
		if err := s.ctx.Err(); err != nil {
			s.terminal = err
			break
		}
		chunk, err := s.stream.Recv()
		if err == nil {
			s.restart = nil // Release the request and retry state on the ownership boundary.
			return chunk, nil
		}
		if s.restart == nil || !canRestartStream(err) {
			s.terminal = err
			break
		}
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if closeErr := s.stream.Close(); closeErr != nil {
			mlog.Warn(s.ctx, "failed to close shard stream before retry", mlog.Err(closeErr))
			s.terminal = err
			break
		}
		next, workerCancel, plan, restartErr := s.restart(err)
		if restartErr != nil {
			s.terminal = restartErr
			break
		}
		s.stream = next
		s.workerCancel = workerCancel
		*s.plan = *plan
	}
	return zero, s.terminal
}

func (s *shardReduceStream[T]) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.recvMu.Lock()
		defer s.recvMu.Unlock()
		s.closed = true
		if s.workerCancel != nil {
			s.workerCancel()
		}
		s.closeErr = s.stream.Close()
	})
	return s.closeErr
}

func (s *shardReduceStream[T]) Interrupt() (T, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.stream.Interrupt()
}

func (s *shardExecutor) QueryStream(ctx context.Context, req *ShardQueryRequest, chunkBytes int) (queryreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("QueryStream requires a Query request")
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	params := request.params(s.selectionConfig(), execStream)
	// The immutable schema is shared. Keep the reducer's order and aggregate
	// specifications independent of the caller without copying its wire plan.
	schema := request.Schema
	reducerReq := shallowcopy.Message(request.Req)
	reducerReq.SerializedExprPlan = nil
	reducerReq = proto.CloneOf(reducerReq)
	streams, plan, err := streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, nil, func(_ context.Context, ctx context.Context, a *plannedShard, _ func(context.CancelFunc)) (streams []*workerGroup[*internalpb.RetrieveResults], err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response
		return openWorkerStreams(ctx, s, a, 1, nil, func(ctx context.Context, workers workerDispatcher, node qviews.WorkNode, _ int) (queryreducestream.ReduceStream, error) {
			stream, err := workers.QueryOnViewStream(ctx, wal.WrapNode(node, plan.source), &viewpb.QueryOnViewRequest{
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
