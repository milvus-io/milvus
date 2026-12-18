package sqscheduler

import (
	"container/list"
	"context"
	"slices"
	"time"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type SQInput[T any] struct{ Payload T }

type SQObservation struct {
	// HandleQueueDuration counts wall time with no claimed work after submission.
	// QueueDuration and ExecutionDuration sum individual task intervals.
	HandleQueueDuration time.Duration
	QueueDuration       time.Duration
	ExecutionDuration   time.Duration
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

// SQHandle owns one RPC. All workers, including NQ followers, commit
// transitions under scheduler.mu so changing readiness and publishing a lane
// are atomic. Operators run outside that lock on disjoint entries.
type SQHandle struct {
	scheduler         *SQScheduler
	ctx               context.Context
	cancel            context.CancelCauseFunc
	meta              SQMeta
	closed            bool
	rank              uint64
	background        bool // fixed at BeginSQ, including successors and merged followers
	cpu, gpu          handleLane
	run               *handleExecution
	stages            []*stageRequest // current stage per independent branch
	releases          []func()        // completed branches owned by the RPC until Close
	admissionDeadline time.Time
	queueExpires      time.Time
	queueTimer        *time.Timer
	initialPending    int
	admission         *admissionQueue
	waiter            *list.Element
}

// Future reads only the published result. Canceled physical work may still drain.
type handleExecution struct {
	done         chan struct{}
	remaining    int
	active       int       // logical claims across all branches, including batch members
	waitingSince time.Time // valid while active == 0 and the execution is pending
	stopCancel   func() bool
	err          error
	observation  SQObservation
}

func (h *SQHandle) leaveAdmission() {
	h.admission.waiting.Remove(h.waiter)
	h.admission, h.waiter = nil, nil
}

func (h *SQHandle) notify() {
	select {
	case h.scheduler.canceled <- h:
	case <-h.run.done:
	}
}

func (h *SQHandle) clearQueueBudget() {
	if h.queueTimer != nil {
		h.queueTimer.Stop()
		h.queueTimer = nil
	}
	h.queueExpires = time.Time{}
	h.initialPending = 0
}

func (s *SQScheduler) BeginSQ(ctx context.Context, in SQInput[SQMeta]) (SQOutput[*SQHandle], error) {
	deadline := contextutil.QueryQueueDeadline(ctx)
	// Snapshot the policy outside the dispatcher lock. A config refresh
	// must never change the ordering of a handle already in a heap.
	meta := in.Payload
	background := meta.Operation == "search" && meta.Username != "" &&
		slices.Contains(paramtable.Get().QueryViewCfg.BackgroundSearchUsers.GetAsStrings(), meta.Username)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SQOutput[*SQHandle]{}, viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err := context.Cause(ctx); err != nil {
		return SQOutput[*SQHandle]{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	h := &SQHandle{scheduler: s, ctx: ctx, cancel: cancel, meta: meta, background: background, admissionDeadline: deadline}
	s.handles[h] = struct{}{}
	s.observeHandles()
	s.wg.Add(1)
	return SQOutput[*SQHandle]{Payload: h}, nil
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
	s := h.scheduler
	s.mu.Lock()
	if h.closed {
		s.mu.Unlock()
		return
	}
	h.cancel(context.Canceled)
	h.terminateLocked(context.Cause(h.ctx))
	h.closed = true
	delete(s.handles, h)
	s.observeHandles()
	s.mu.Unlock()
	for i := len(h.releases) - 1; i >= 0; i-- {
		h.releases[i]()
	}
	h.releases = nil
	s.wg.Done()
}

// The first failure wakes the RPC immediately. An in-flight member retains its
// inputs until the worker finishes, even if the rest of the batch survives.
func (h *SQHandle) terminateLocked(err error) {
	run := h.run
	if run == nil || run.remaining == 0 {
		return
	}
	run.err = h.Fail(err)
	outcome := queueOutcome(run.err)
	s := h.scheduler
	now := time.Now()
	if run.active == 0 {
		run.observation.HandleQueueDuration += now.Sub(run.waitingSince)
	}
	for _, r := range h.stages {
		if r == nil {
			continue
		}
		removed := 0
		for _, e := range r.entries {
			if s.queue.remove(e) {
				removed++
			}
			if task := e.running; task != nil {
				if !e.started.IsZero() {
					r.observation.ExecutionDuration += now.Sub(e.started)
				}
				task.live--
				if task.live == 0 && task.cancel != nil {
					task.cancel(run.err)
				}
			}
		}
		s.observeExit(r, removed, outcome)
		h.recordLocked(r)
		if r.active == 0 {
			h.retireLocked(r)
		}
	}
	// The last waiting batch can leave without a reservation. Do not
	// transfer its turn to an unrelated batch arriving after cancellation.
	if h.background && s.foregroundStreak > 0 && s.queue.peekBackground(true) == nil {
		s.foregroundStreak = 0
	}
	s.observeDepth()
	h.finishLocked()
}

func (h *SQHandle) recordLocked(r *stageRequest) {
	h.run.observation.QueueDuration += r.observation.QueueDuration
	h.run.observation.ExecutionDuration += r.observation.ExecutionDuration
	h.scheduler.observeCompletion(r)
}

// Keep potentially blocking provider cleanup off the dispatcher, the
// cancellation loop and any worker continuing another member of an NQ batch.
// Close drains finished branches. The last physical user of a closed handle
// hands cleanup to the scheduler's shutdown wait group.
func (h *SQHandle) retireLocked(r *stageRequest) {
	h.stages[r.branch] = nil
	if r.release == nil {
		return
	}
	if h.closed {
		h.scheduler.wg.Go(r.release)
	} else {
		h.releases = append(h.releases, r.release)
	}
}

func (h *SQHandle) finishLocked() {
	if h.admission != nil {
		h.leaveAdmission()
	}
	h.clearQueueBudget()
	h.run.stopCancel()
	h.run.remaining = 0
	close(h.run.done)
}
