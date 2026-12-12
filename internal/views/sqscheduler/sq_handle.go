package sqscheduler

import (
	"context"
	"sync"
	"time"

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
	execution *handleExecution
	result    func() T
}

func (f *Future[T]) Done() <-chan struct{} { return f.execution.done }
func (f *Future[T]) Await() (out SQOutput[T], err error) {
	<-f.execution.done
	out.Observation = f.execution.observation
	if f.execution.err == nil {
		out.Payload = f.result()
	}
	return out, f.execution.err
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
	queueExpires   time.Time
	queueTimer     *time.Timer
	started        bool
	lastService    uint64
	primarySlots   int
	initialPending int
	lanes          [2]handleLane
	initialReqs    []*stageRequest

	// Handle metrics under scheduler.mu, from first enqueue to logical completion.
	enqueued        time.Time
	budgetExhausted bool
	inFlight        int // All physical task memberships, including NQ followers.
	stallSince      time.Time
	stall           time.Duration
}

func (h *SQHandle) startQueueBudget(requests []*stageRequest, now time.Time) {
	expires := queueDeadline(h.ctx, now)
	if expires.IsZero() {
		return
	}
	h.initialReqs = requests
	for _, r := range requests {
		h.initialPending += r.pending
	}
	if h.initialPending == 0 {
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

func (h *SQHandle) clearQueueBudget() {
	if h.queueTimer != nil {
		h.queueTimer.Stop()
		h.queueTimer = nil
	}
	h.queueExpires = time.Time{}
	h.initialPending = 0
	h.initialReqs = nil
}

func (s *SQScheduler) BeginSQ(ctx context.Context, in SQInput[SQMeta]) (SQOutput[*SQHandle], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SQOutput[*SQHandle]{}, viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err := context.Cause(ctx); err != nil {
		return SQOutput[*SQHandle]{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	h := &SQHandle{scheduler: s, ctx: ctx, cancel: cancel, meta: in.Payload}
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
	delete(h.scheduler.started, h)
	delete(h.scheduler.handles, h)
	h.scheduler.observeHandles()
	h.scheduler.mu.Unlock()
	h.scheduler.wg.Done()
}
