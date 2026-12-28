package queryclient

import (
	"context"
	"io"
	"sync"
	"time"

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
	id := r.key.collectionID
	p99, _ := s.stats.P99(id, time.Now())
	timer := time.NewTimer(max(cfg.HedgeMinDelay, p99))
	defer timer.Stop()

	type completion struct {
		index int
		first []firstChunk[T]
		err   error
	}
	done := make(chan completion, 2)
	shards := [2]*plannedShard{primary}
	var branches [2]*streamBranch[T]
	tracker := &pendingQNTracker{}
	launch := func(i int) {
		shard := shards[i]
		b := &streamBranch[T]{}
		branches[i] = b
		bind := func(parent context.Context) (context.Context, context.CancelFunc) {
			ctx := context.WithValue(parent, mirrorRaceKey{}, true)
			ctx = context.WithValue(ctx, breakerGateKey{}, &b.gate)
			if i == 0 {
				ctx = context.WithValue(ctx, pendingQNKey{}, tracker)
			}
			return context.WithCancel(ctx)
		}
		var plan, stream context.Context
		plan, b.planCancel = bind(execCtx)
		stream, b.streamCancel = bind(streamCtx)
		go func() {
			first, err := b.prime(execCtx, plan, stream, shard, open)
			done <- completion{i, first, err}
		}()
	}
	defer func() {
		for _, b := range branches {
			if b != nil {
				b.gate.freezeAndReplay(s.breaker)
				b.discard()
			}
		}
	}()
	launch(0)
	result := attemptResult[streamResult[T]]{plan: primary.plan}
	var failures [2]error
	for remaining := 1; remaining > 0; {
		select {
		case <-execCtx.Done():
			result.err = execCtx.Err()
			return result
		case <-timer.C:
			if len(done) != 0 {
				continue
			}
			shards[1] = s.selectHedge(execCtx, r, cfg, tracker, func() bool { return len(done) != 0 })
			if shards[1] != nil {
				launch(1)
				remaining++
			}
		case c := <-done:
			timer.Stop()
			remaining--
			if c.err != nil {
				failures[c.index] = c.err
				continue
			}
			b := branches[c.index]
			streams, err := b.claim(execCtx)
			if err != nil {
				result.err = err
				return result
			}
			sent := shards[1] != nil
			if sent {
				now := time.Now()
				if c.index == 1 {
					seen := make(map[int64]bool)
					for _, call := range tracker.MarkPendingOvertaken() {
						if !seen[call.nodeID] {
							seen[call.nodeID] = true
							s.stats.record(execCtx, qnKey{id, call.nodeID}, call.start, now, cfg.Decay, queryNodeFailure)
						}
					}
					countHedge("won")
				}
				loser := branches[1-c.index]
				loser.gate.freezeAndReplay(s.breaker)
				loser.discard()
				s.stats.RecordHedge(id, now, c.index == 1, cfg.Decay)
			}
			b.gate.activate(s.breaker)
			result.plan = shards[c.index].plan
			result.value = streamResult[T]{
				streamCancel: b.streamCancel, replicaID: result.plan.ShardID.ReplicaID,
				hedgeSent: sent, hasAlternative: primary.hasDifferentReplica,
			}
			result.value.publish(streams, c.first, params, result.plan)
			return result
		}
	}
	result.err = selectFailure(execCtx, failures[:])
	if shards[1] != nil && execCtx.Err() == nil {
		if classifyQueryError(result.err) == queryQNOverload {
			primary.hasDifferentReplica = false
			r.retry.markOverloadSwitched(r.key)
		}
		if !isQueryInputError(result.err) {
			s.stats.RecordHedge(id, time.Now(), false, cfg.Decay)
		}
	}
	return result
}
