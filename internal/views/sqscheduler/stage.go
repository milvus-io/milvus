package sqscheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// submitWork enqueues an already executable batch. The release callback owns
// the stage inputs through physical completion (including cancellation).
func submitWork[T any](ctx context.Context, s *SQScheduler, h *SQHandle, op string, count int, continuation, gpu bool, visit func(context.Context, int) error, result func() T, release func()) (*Future[T], error) {
	r := newSQRequest(ctx, op, count)
	r.gpu, r.continuation, r.release = gpu, continuation, release
	r.bind = func([]*sqRequest) physicalStage { return physicalStage{visit: visit} }
	stages, err := s.submitBatch(h, []*sqRequest{r})
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	return &Future[T]{stage: stages[0], result: result}, nil
}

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

type stageTiming struct{ exit, start, end time.Time }

func interval(start, end, from, to time.Time) time.Duration {
	if start.IsZero() {
		return 0
	}
	if end.IsZero() || end.After(to) {
		end = to
	}
	if start.Before(from) {
		start = from
	}
	return max(0, end.Sub(start))
}

// A joined stage may already have been dispatched. Attribute only the portion
// a logical subscriber actually waited for.
func (r *sqRequest) observedSince(from, to time.Time) (out SQObservation) {
	for _, item := range r.entries {
		out.QueueDuration += interval(r.enqueued, item.timing.exit, from, to)
		out.ExecutionDuration += interval(item.timing.start, item.timing.end, from, to)
	}
	return out
}

type subscription struct {
	handle *SQHandle
	from   time.Time
	stage  *sqRequest
	stop   func() bool
}

// A subscriber can finish independently while native work retains its inputs.
func (s *SQScheduler) subscribeLocked(h *SQHandle, r *sqRequest, from time.Time) *sqRequest {
	f := &sqRequest{done: make(chan struct{})}
	sub := &subscription{handle: h, from: from, stage: f}
	select {
	case <-r.done:
		s.publish(r, sub, r.err)
		return f
	default:
	}
	// A worker may have failed before this handle joined a draining shared stage.
	err := context.Cause(h.ctx)
	if err == nil && r.group != nil {
		err = context.Cause(r.group.ctx)
	}
	if err != nil {
		s.publish(r, sub, err)
		return f
	}
	if r.subscribers == nil {
		r.subscribers = make(map[*subscription]struct{})
	}
	r.subscribers[sub] = struct{}{}
	// A dedicated request already watches the handle in enqueueLocked. Only a
	// subscriber to independently owned work needs its own cancellation callback.
	if r.ctx != h.ctx {
		sub.stop = context.AfterFunc(h.ctx, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if _, ok := r.subscribers[sub]; ok {
				s.publish(r, sub, context.Cause(h.ctx))
			}
		})
	}
	return f
}

func (s *SQScheduler) publishAll(r *sqRequest, err error) {
	for sub := range r.subscribers {
		s.publish(r, sub, err)
	}
}

func (s *SQScheduler) publish(r *sqRequest, sub *subscription, err error) {
	delete(r.subscribers, sub)
	if sub.stop != nil {
		sub.stop()
	}
	if err != nil {
		sub.handle.Fail(err)
	}
	sub.stage.err = context.Cause(sub.handle.ctx)
	sub.stage.observation = r.observedSince(sub.from, time.Now())
	close(sub.stage.done)
}

type sharedStage[T any] struct {
	mu   sync.Mutex
	work *Future[T]
}

func (p *sharedStage[T]) join(h *SQHandle, start func() (*Future[T], error)) (*Future[T], error) {
	from := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := context.Cause(h.ctx); err != nil {
		return nil, err
	}
	if p.work == nil {
		work, err := start()
		if err != nil {
			return nil, h.Fail(err)
		}
		p.work = work
	}
	h.scheduler.mu.Lock()
	defer h.scheduler.mu.Unlock()
	return &Future[T]{stage: h.scheduler.subscribeLocked(h, p.work.stage, from), result: p.work.result}, nil
}

func invalidStage() error { return merr.WrapErrServiceInternalMsg("invalid query stage input") }
