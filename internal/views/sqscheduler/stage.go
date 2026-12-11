package sqscheduler

import (
	"context"
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// finishAfterVisits runs assembly on the last successful worker while it still
// holds a slot. No worker waits for another segment.
func finishAfterVisits(count int, visit func(context.Context, int) error, finish func(context.Context) error) func(context.Context, int) error {
	var remaining atomic.Int64
	remaining.Store(int64(count))
	return func(ctx context.Context, index int) error {
		if err := visit(ctx, index); err != nil {
			return err
		}
		if remaining.Add(-1) == 0 {
			return finish(ctx)
		}
		return nil
	}
}

func invalidStage() error { return merr.WrapErrServiceInternalMsg("invalid query stage input") }

// Each initial stage is an independent chain. Publication under scheduler.mu
// joins their final results or wakes the RPC on the first failure.
type handleExecution struct {
	remaining   int
	done        chan struct{}
	err         error
	observation SQObservation
}

func newExecution(branches int) *handleExecution {
	return &handleExecution{remaining: branches, done: make(chan struct{})}
}

func submitExecution[T any](h *SQHandle, requests []*stageRequest, result func() T) (*Future[T], error) {
	run := newExecution(len(requests))
	for _, r := range requests {
		r.execution = run
	}
	s := h.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if h.rank != 0 {
		return nil, invalidStage()
	}
	if err := s.enqueueBatchLocked(h, requests); err != nil {
		return nil, err
	}
	return &Future[T]{execution: run, result: result}, nil
}

func (r *stageRequest) then(next func() *stageRequest) {
	r.next = func() (*stageRequest, error) { return next(), nil }
}

// Called by physical workers after operator execution, including NQ followers.
// The last successful visitor prepares successor entries outside scheduler.mu.
// Publication waits for every worker to report completion under the lock.
func (r *stageRequest) prepareSuccessor() error {
	if r.completed.Add(1) == int64(len(r.entries)) {
		if r.next != nil {
			var err error
			r.successor, err = r.next()
			if err != nil {
				return err
			}
		}
		if r.successor == nil && r.release != nil {
			r.owner.own(r.release)
			r.release = nil
		}
	}
	return nil
}
