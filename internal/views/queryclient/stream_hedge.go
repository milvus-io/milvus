package queryclient

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"
)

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
	gate                     failureGate
	observation              *dispatchObservation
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

func runStreamHedge[T any](execCtx, streamCtx context.Context, s *shardExecutor, cfg SelectionConfig, r *shardRetryState,
	primary *plannedShard, open streamOpener[T],
) attemptResult[openedStream[T]] {
	var branches [2]*streamBranch[T]
	discard := func(i int) {
		b := branches[i]
		b.gate.freezeAndReplay(execCtx, b.observation, s.breaker)
		b.discard()
	}
	first, shard, winner, sent, err := raceQN(execCtx, s, r, cfg, primary, func(branch context.Context, i int, shard *plannedShard) func() ([]firstChunk[T], error) {
		b := &streamBranch[T]{observation: shard.opts.observation}
		branches[i] = b
		shard.opts.gate = &b.gate
		var plan, stream context.Context
		plan, b.planCancel = context.WithCancel(branch)        // #nosec G118 -- prime and discard both cancel planning.
		stream, b.streamCancel = context.WithCancel(streamCtx) // #nosec G118 -- discard cancels losers. The published stream owns the winner.

		return func() ([]firstChunk[T], error) { return b.prime(execCtx, plan, stream, shard, open) }
	}, discard)
	result := attemptResult[openedStream[T]]{plan: shard.plan, err: err}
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
	b.gate.activate(execCtx, b.observation, s.breaker)
	result.value = openedStream[T]{
		groups: streams, first: first, streamCancel: b.streamCancel,
		hedgeSent: sent, hasAlternative: shard.hasDifferentReplica,
	}
	return result
}
