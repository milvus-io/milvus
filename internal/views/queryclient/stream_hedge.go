package queryclient

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/reduce"
)

// Recv is serial, but Close may race with either the handoff or a later
// receive. Never hold the cache lock across a call into the underlying stream.
type primedReduceStream[T any] struct {
	reduce.ReduceStream[T]
	mu        sync.Mutex
	hasFirst  bool
	first     T
	firstErr  error
	closed    bool
	closeOnce sync.Once
	closeErr  error
	onClose   func()
}

func (s *primedReduceStream[T]) Recv() (T, error) {
	var zero T
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, io.ErrClosedPipe
	}
	if s.hasFirst || s.firstErr != nil {
		chunk, err := s.first, s.firstErr
		s.first, s.hasFirst = zero, false
		s.mu.Unlock()
		return chunk, err
	}
	s.mu.Unlock()
	return s.ReduceStream.Recv()
}

func (s *primedReduceStream[T]) Close() error {
	s.closeOnce.Do(func() {
		var zero T
		s.mu.Lock()
		s.closed = true
		s.first, s.hasFirst, s.firstErr = zero, false, nil
		s.mu.Unlock()
		s.closeErr = s.ReduceStream.Close()
		if s.onClose != nil {
			s.onClose()
		}
	})
	return s.closeErr
}

type firstChunk[T any] struct {
	value T
	err   error
}

// The branch owns the raw streams from open through priming, even when
// its completion is queued. Only the foreground can transfer ownership.
type streamBranch[T any] struct {
	mu                       sync.Mutex
	discarded, published     bool
	streams                  []*workerGroup[T]
	planCancel, streamCancel context.CancelFunc
	gate                     breakerGate
}

// claim follows a successful prime. Only the foreground can discard the
// branch from this point. Once claimed, setup cancellation cannot reach it.
func (b *streamBranch[T]) claim(execCtx context.Context) ([]*workerGroup[T], error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := execCtx.Err(); err != nil {
		return nil, err
	}
	b.published = true
	streams := b.streams
	b.streams = nil
	return streams, nil
}

func (b *streamBranch[T]) discard() {
	b.mu.Lock()
	if b.published || b.discarded {
		b.mu.Unlock()
		return
	}
	b.discarded = true
	streams := b.streams
	b.streams = nil
	b.mu.Unlock()

	b.planCancel()
	b.streamCancel()
	for _, stream := range streams {
		go closeStream(stream.ctx, stream)
	}
}

func (b *streamBranch[T]) prime(execCtx, planCtx, streamCtx context.Context, shard *plannedShard, open streamOpener[T]) ([]firstChunk[T], error) {
	defer b.planCancel()
	streams, err := open(planCtx, streamCtx, shard, nil)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.discarded {
		b.mu.Unlock()
		for _, stream := range streams {
			closeStream(stream.ctx, stream)
		}
		return nil, context.Canceled
	}
	b.streams = streams
	b.mu.Unlock()

	first := make([]firstChunk[T], len(streams))
	// Use the foreground context for arbitration. Discard cancels the
	// branch to unblock siblings, never the independent cause of failure.
	err = fanOut(execCtx, len(streams), func(_ context.Context, i int) error {
		chunk, err := streams[i].Recv()
		if err != nil && !errors.Is(err, io.EOF) {
			b.discard()
			return err
		}
		first[i] = firstChunk[T]{chunk, err}
		return nil
	})
	return first, err
}

func runStreamHedge[T any](execCtx, streamCtx context.Context, s *shardViewQueryClient, params *shardExecParams,
	primary *plannedShard, open streamOpener[T],
) attemptResult[streamResult[T]] {
	r, cfg := params.retryState, params.selection

	var branches [2]*streamBranch[T]
	discard := func(i int) {
		b := branches[i]
		b.gate.freezeAndReplay(s.breaker)
		b.discard()
	}
	first, shard, winner, sent, err := raceQN(execCtx, s, r, cfg, primary, func(branch context.Context, i int, shard *plannedShard) func() ([]firstChunk[T], error) {
		b := &streamBranch[T]{}
		branches[i] = b
		bind := func(parent context.Context) (context.Context, context.CancelFunc) {
			ctx := context.WithValue(parent, mirrorRaceKey{}, true)
			ctx = context.WithValue(ctx, breakerGateKey{}, &b.gate)
			if tracker := branch.Value(pendingQNKey{}); tracker != nil {
				ctx = context.WithValue(ctx, pendingQNKey{}, tracker)
			}
			return context.WithCancel(ctx)
		}
		var plan, stream context.Context
		plan, b.planCancel = bind(branch)
		stream, b.streamCancel = bind(streamCtx)

		return func() ([]firstChunk[T], error) { return b.prime(execCtx, plan, stream, shard, open) }
	}, discard)
	result := attemptResult[streamResult[T]]{plan: shard.plan, err: err}
	if err != nil {
		return result
	}
	b := branches[winner]
	streams, err := b.claim(execCtx)
	if err != nil {
		discard(winner)
		result.err = err
		return result
	}
	b.gate.activate(s.breaker)
	result.value = streamResult[T]{streamCancel: b.streamCancel, replicaID: result.plan.ShardID.ReplicaID, hedgeSent: sent, hasAlternative: shard.hasDifferentReplica}
	result.value.publish(streams, first, params, result.plan)
	return result
}
