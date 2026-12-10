package sqscheduler

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// submitWork enqueues an already executable batch. The release callback owns
// the stage inputs through physical completion (including cancellation).
func submitWork[T any](r *stageRequest, s *SQScheduler, h *SQHandle, continuation, gpu bool, visit func(context.Context, int) error, result func() T, release func()) (*Future[T], error) {
	r.gpu, r.continuation, r.release = gpu, continuation, release
	r.visit = visit
	stages, err := s.submitBatch(h, []*stageRequest{r})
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

// Publish the logical result as soon as its owner can proceed. Physical
// scans terminate independently and keep every member's inputs until then.
func (r *stageRequest) publish() {
	out := r.result
	if out == nil {
		return
	}
	r.result = nil
	if r.err != nil {
		r.owner.Fail(r.err)
	}
	out.err = context.Cause(r.owner.ctx)
	out.observation = r.observation
	if r.active > 0 {
		now := time.Now()
		for _, e := range r.entries {
			if e.running != nil && !e.started.IsZero() {
				out.observation.ExecutionDuration += now.Sub(e.started)
			}
		}
	}
	close(out.done)
	if r.owner.stageReady != nil {
		select {
		case r.owner.stageReady <- struct{}{}:
		default:
		}
	}
}

func invalidStage() error { return merr.WrapErrServiceInternalMsg("invalid query stage input") }
