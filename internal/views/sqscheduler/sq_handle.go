package sqscheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
)

type SQInput[T any] struct{ Payload T }

type SQObservation struct {
	QueueDuration     time.Duration
	ExecutionDuration time.Duration
}

type SQOutput[T any] struct {
	Payload     T
	Observation SQObservation
}

type Future[T any] struct {
	stage  *stageRequest
	result func() T
}

func (f *Future[T]) Done() <-chan struct{} { return f.stage.done }
func (f *Future[T]) Await() (out SQOutput[T], err error) {
	<-f.stage.done
	out.Observation = f.stage.observation
	if f.stage.err == nil {
		out.Payload = f.result()
	}
	return out, f.stage.err
}

type SQMeta struct {
	Operation string
	RequestID int64
	Username  string
}

// A handle owns the input and intermediate resources of one logical RPC.
type SQHandle struct {
	rank      uint64 // assigned on first successful admission under scheduler.mu
	scheduler *SQScheduler
	ctx       context.Context
	cancel    context.CancelCauseFunc
	meta      SQMeta
	mu        sync.Mutex
	closed    bool
	releases  []func()
	// Initial admission and dispatch state, guarded by scheduler.mu.
	stageReady        chan struct{}
	admissionDeadline time.Time
	queueExpires      time.Time
	queueTimer        *time.Timer
	dispatched        bool
	initialReqs       []*stageRequest
}

func (h *SQHandle) startQueueBudget(requests []*stageRequest, now time.Time) {
	expires := queueDeadline(h.admissionDeadline, now)
	if expires.IsZero() {
		return
	}
	h.initialReqs = requests
	if !h.hasPendingInitial() {
		h.initialReqs = nil
		return
	}
	h.queueExpires = expires
	h.queueTimer = time.AfterFunc(time.Until(expires), func() {
		select {
		case h.scheduler.expired <- h:
		case <-h.scheduler.stop:
		}
	})
}

func (h *SQHandle) hasPendingInitial() bool {
	for _, r := range h.initialReqs {
		if r.pending > 0 {
			return true
		}
	}
	return false
}

func (h *SQHandle) clearQueueBudget() {
	if h.queueTimer != nil {
		h.queueTimer.Stop()
		h.queueTimer = nil
	}
	h.queueExpires = time.Time{}
	h.initialReqs = nil
}

func (h *SQHandle) markDispatched() {
	h.dispatched = true
	h.clearQueueBudget()
}

func (s *SQScheduler) BeginSQ(ctx context.Context, in SQInput[SQMeta]) (SQOutput[*SQHandle], error) {
	deadline := contextutil.QueryQueueDeadline(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SQOutput[*SQHandle]{}, viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err := context.Cause(ctx); err != nil {
		return SQOutput[*SQHandle]{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	h := &SQHandle{scheduler: s, ctx: ctx, cancel: cancel, meta: in.Payload, admissionDeadline: deadline}
	s.handles[h] = struct{}{}
	s.observeHandles()
	s.wg.Add(1)
	return SQOutput[*SQHandle]{Payload: h}, nil
}

// own transfers a reference to the handle. Close and adoption may race.
func (h *SQHandle) own(release func()) {
	h.mu.Lock()
	if !h.closed {
		h.releases = append(h.releases, release)
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	release()
}

// Fail aborts the logical RPC and returns the first cause. Call it with a non-nil error.
// Physical batches keep their independent references until their workers exit.
func (h *SQHandle) Fail(cause error) error {
	h.cancel(cause)
	return context.Cause(h.ctx)
}

// StageReady wakes a coordinator multiplexing several futures on this handle.
// Notifications coalesce; on each wake inspect all outstanding futures. The
// initial wake includes stages that finished before subscription.
func (h *SQHandle) StageReady() <-chan struct{} {
	h.scheduler.mu.Lock()
	defer h.scheduler.mu.Unlock()
	if h.stageReady == nil {
		h.stageReady = make(chan struct{}, 1)
		h.stageReady <- struct{}{}
	}
	return h.stageReady
}

// Context also cancels coordinator-side preparation when the worker stops.
func (h *SQHandle) Context() context.Context { return h.ctx }

func (h *SQHandle) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	releases := h.releases
	h.releases = nil
	h.cancel(context.Canceled)
	h.mu.Unlock()
	for i := len(releases) - 1; i >= 0; i-- {
		releases[i]()
	}
	h.scheduler.mu.Lock()
	h.clearQueueBudget()
	delete(h.scheduler.handles, h)
	h.scheduler.observeHandles()
	h.scheduler.mu.Unlock()
	h.scheduler.wg.Done()
}

// retain acquires a stage reference before Close can release the handle's last one.
func (h *SQHandle) retain(refs *atomic.Int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := context.Cause(h.ctx); err != nil {
		return err
	}
	refs.Add(1)
	return nil
}
