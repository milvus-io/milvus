// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package loadscheduler

import (
	"container/heap"
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

// Admission owns a successful resource reservation independently of the plan.
type Admission interface{ Release() }

// Prepared owns the plan and untransferred results. Admit must not consume it;
// retry permits reusing the plan after a capacity refusal. A failed Admit must
// return no admission. Execute joins all companion work before returning.
// Close preserves successful results until the completion callback takes them.
type Prepared interface {
	Admit(context.Context) (admission Admission, retry bool, err error)
	Execute(context.Context) error
	Close()
}

type state uint8

const (
	preparing state = iota
	waiting
	delayed
	admitting
	running
	finishing
	finished
)

// Only physical resource refusals exhaust the plan's retry budget.
// Inflight throttling is normal queueing and can outlast a single load.
const maxPhysicalRefusals = 5

// A refusal exposes this signal only if the request exceeds the entire
// byte budget. The scheduler can yield the execution slot while it waits.
type oversizedRefusal interface {
	AdmissionIdle() <-chan struct{}
	StillOversized() bool
}

type task struct {
	scheduler  *Scheduler
	ctx        context.Context
	cancel     context.CancelFunc
	stopCancel func() bool

	state   state
	pending bool
	started bool

	prepared  Prepared
	complete  func(error)
	admission Admission
	err       error

	priority int
	sequence uint64
	index    int

	retry   retryState
	metrics taskMetrics
}

type retryState struct {
	physicalRefusals  int
	at                time.Time
	oversizedRefusals int
	byteLimited       bool
	maxOtherBytes     uint64
}

// Scheduler orders physical loading and performs admission without occupying a
// worker. A separate bounded cleanup executor keeps canceled plan destruction
// out of the dispatch loop and caller locks. The supplied pool remains caller-owned.
type Scheduler struct {
	mu           sync.Mutex
	pool         *conc.Pool[any]
	maxPending   int
	maxExecuting int
	executing    int
	pending      int
	closed       bool
	tasks        map[*task]struct{}
	ready        taskHeap
	// The preferred task stays in ready so cancellation and priority updates
	// follow the normal queue path. No execution slot is held while draining.
	exclusive   *task
	draining    oversizedRefusal
	retry       taskHeap
	sequence    uint64
	selections  int
	wake        chan struct{}
	cleanup     chan *task
	loopDone    chan struct{}
	cleanupDone chan struct{}
	drain       sync.WaitGroup
	closeOnce   sync.Once
	poolBlocked *stage.Timer // Protected by mu; one interval per scheduler, not per task.
}

// New starts a scheduler. The pool must enable conc.WithReservation; maxPending
// bounds preparation, queued plans and cleanup that has not released its plan.
// maxExecuting limits physical loads from handoff through cleanup, independently of other pool users.
func New(pool *conc.Pool[any], maxPending, maxExecuting int) *Scheduler {
	if pool == nil || pool.Changes() == nil || maxPending <= 0 || maxExecuting <= 0 {
		panic(merr.WrapErrServiceInternalMsg("load scheduler requires a reservation pool and positive preparation and execution limits"))
	}
	s := &Scheduler{pool: pool, maxPending: maxPending, maxExecuting: maxExecuting, tasks: make(map[*task]struct{}), retry: taskHeap{delayed: true}, wake: make(chan struct{}, 1), cleanup: make(chan *task, maxPending), loopDone: make(chan struct{}), cleanupDone: make(chan struct{})}
	go s.run()
	go s.clean()
	return s
}

// Permit owns a preparation window slot until Submit succeeds or Release runs.
// Its owner must finish local cleanup before Release, even during shutdown.
type Permit struct{ task *task }

// TryPrepare does not wait for the preparation window. ctx must outlive a
// NodeScheduler invocation: it controls the task through execution and cleanup.
func (s *Scheduler) TryPrepare(ctx context.Context) (*Permit, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.pending == s.maxPending || ctx.Err() != nil {
		return nil, false
	}
	taskCtx, cancel := context.WithCancel(ctx) // #nosec G118 -- Permit.Release or Scheduler.finish cancels the task.
	t := &task{scheduler: s, ctx: taskCtx, cancel: cancel, state: preparing, pending: true, index: -1}
	s.pending++
	s.tasks[t] = struct{}{}
	s.drain.Add(1)
	t.stopCancel = context.AfterFunc(taskCtx, func() { s.cancel(t) })
	return &Permit{task: t}, true
}

func (p *Permit) Context() context.Context { return p.task.ctx }

// Cancel interrupts preparation without releasing the permit.
func (p *Permit) Cancel() { p.task.cancel() }

// Submit transfers the prepared task only on success. On error the caller still
// owns its resources and must Close them before releasing the permit.
// complete must defer release of its business references. Catching its panic can
// preserve scheduler accounting, but cannot repair the callback's own state.
func (p *Permit) Submit(priority int, prepared Prepared, complete func(error)) (*Handle, error) {
	t := p.task
	s := t.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.state != preparing || prepared == nil {
		return nil, merr.WrapErrServiceInternalMsg("invalid load preparation handoff")
	}
	if err := t.ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed {
		return nil, merr.WrapErrServiceUnavailableMsg("load scheduler closed")
	}
	s.sequence++
	t.sequence = s.sequence
	t.priority = priority
	t.prepared = prepared
	t.complete = complete
	t.metrics.beginTask()
	s.enqueueReadyLocked(t)
	s.Notify()
	return &Handle{task: t}, nil
}

// Release abandons preparation. It is a no-op after a successful Submit.
func (p *Permit) Release() {
	t := p.task
	s := t.scheduler
	s.mu.Lock()
	if t.state != preparing {
		s.mu.Unlock()
		return
	}
	s.removeLocked(t)
	s.mu.Unlock()
	t.stopCancel()
	t.cancel()
	s.drain.Done()
}

// Handle controls a submitted task; cancellation does not wait for cleanup.
type Handle struct{ task *task }

func (h *Handle) Cancel() { h.task.scheduler.cancel(h.task) }

// UpdatePriority updates queued work without changing its original enqueue age.
func (h *Handle) UpdatePriority(priority int) {
	t := h.task
	s := t.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.priority == priority {
		return
	}
	switch t.state {
	case waiting:
		t.priority = priority
		heap.Fix(&s.ready, t.index)
		s.Notify()
	case delayed, admitting:
		t.priority = priority
	}
}

func (s *Scheduler) cancel(t *task) {
	s.mu.Lock()
	s.cancelLocked(t)
	s.mu.Unlock()
	s.Notify()
}

func (s *Scheduler) cancelLocked(t *task) {
	t.stopCancel()
	t.cancel()
	switch t.state {
	case waiting:
		heap.Remove(&s.ready, t.index)
		s.cleanupLocked(t, t.ctx.Err())
	case delayed:
		heap.Remove(&s.retry, t.index)
		s.cleanupLocked(t, t.ctx.Err())
	}
}

// Notify requests another dispatch attempt after a resource or limit change.
// Notifications coalesce; durable task state is always protected by mu.
func (s *Scheduler) Notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Close cancels and joins preparation owners, queued/running tasks and cleanup.
// Call outside manager locks and never from this scheduler's completion callback.
// It does not close the shared execution pool.
func (s *Scheduler) Close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.endPoolBlockedLocked(context.Canceled)
		for t := range s.tasks {
			s.cancelLocked(t)
		}
		s.mu.Unlock()
		s.Notify()
		<-s.loopDone
		s.drain.Wait()
		close(s.cleanup)
		<-s.cleanupDone
	})
}

func (s *Scheduler) run() {
	defer close(s.loopDone)
	for {
		changes := s.pool.Changes()
		if s.dispatch() {
			continue
		}
		s.mu.Lock()
		closed := s.closed
		var idle <-chan struct{}
		blocked, drain := s.exclusive, s.draining
		var retryAt time.Time
		if drain != nil {
			idle = drain.AdmissionIdle()
			retryAt = blocked.retry.at
		} else if s.retry.Len() > 0 {
			retryAt = s.retry.tasks[0].retry.at
		}
		s.mu.Unlock()
		if closed {
			return
		}
		// A live increase or disabling the throttle can end a drain before
		// the last load finishes. Sample capacity outside the scheduler lock.
		if drain != nil && !time.Now().Before(retryAt) {
			required := drain.StillOversized()
			s.mu.Lock()
			if s.exclusive == blocked {
				if required {
					blocked.retry.at = time.Now().Add(time.Second)
				} else {
					s.draining = nil
				}
			}
			s.mu.Unlock()
			continue
		}
		var timer *time.Timer
		var timerCh <-chan time.Time
		if !retryAt.IsZero() {
			timer = time.NewTimer(time.Until(retryAt))
			timerCh = timer.C
		}
		select {
		case <-s.wake:
		case <-changes:
		case <-timerCh:
		case <-idle:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (s *Scheduler) enqueueReadyLocked(t *task) {
	// Only tasks waiting in the same backlog share a fairness counter.
	if s.ready.Len() == 0 {
		s.selections = 0
	}
	t.state = waiting
	heap.Push(&s.ready, t)
}

func (s *Scheduler) dispatch() bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	now := time.Now()
	for s.retry.Len() > 0 && !s.retry.tasks[0].retry.at.After(now) {
		t := heap.Pop(&s.retry).(*task)
		s.enqueueReadyLocked(t)
	}
	if s.ready.Len() == 0 {
		s.endPoolBlockedLocked(nil)
		s.mu.Unlock()
		return false
	}
	index := 0
	oldest := s.exclusive == nil && s.selections >= 8
	if s.exclusive != nil {
		index = s.exclusive.index
		if s.draining != nil && !s.pool.IsClosed() && s.exclusive.ctx.Err() == nil {
			select {
			case <-s.draining.AdmissionIdle():
				s.draining = nil
			default:
				s.mu.Unlock()
				return false
			}
		}
	}
	var slot *conc.PoolSlot[any]
	if s.executing < s.maxExecuting {
		slot, _ = s.pool.TryAcquireSlot()
	}
	if slot == nil {
		if s.pool.IsClosed() {
			t := heap.Remove(&s.ready, index).(*task)
			err := t.ctx.Err()
			if err == nil {
				err = merr.WrapErrServiceUnavailableMsg("load execution pool closed")
			}
			s.cleanupLocked(t, err)
			s.mu.Unlock()
			return true
		}
		if s.poolBlocked == nil {
			timer := poolBlockedStage.Begin()
			s.poolBlocked = &timer
		}
		s.mu.Unlock()
		return false
	}
	s.endPoolBlockedLocked(nil)
	if oldest {
		for i, t := range s.ready.tasks {
			if t.sequence < s.ready.tasks[index].sequence {
				index = i
			}
		}
	}
	t := heap.Remove(&s.ready, index).(*task)
	if err := t.ctx.Err(); err != nil {
		s.cleanupLocked(t, err)
		s.mu.Unlock()
		slot.Release()
		return true
	}
	if s.exclusive == t {
		s.exclusive, s.draining = nil, nil
		t.retry.oversizedRefusals = 0
	} else if oldest {
		s.selections = 0
	} else {
		s.selections++
	}
	t.state = admitting
	s.mu.Unlock()
	var admission Admission
	var retry bool
	admissionTimer := admissionStage.Begin()
	err := invoke(t.ctx, "admission", func() error {
		var err error
		admission, retry, err = t.prepared.Admit(t.ctx)
		return err
	})
	result := stage.Outcome(err)
	if canceled := t.ctx.Err(); canceled != nil {
		result = stage.Outcome(canceled)
	} else if retry && err != nil {
		result = stage.NotReady
	}
	admissionTimer.EndResult(result)
	s.mu.Lock()
	t.admission = admission
	if canceled := t.ctx.Err(); canceled != nil {
		err = canceled
		retry = false
	}
	if err != nil {
		slot.Release()
		if retry && admission == nil && !s.closed {
			s.retryAdmissionLocked(t, err)
		} else {
			s.cleanupLocked(t, err)
		}
		s.mu.Unlock()
		return true
	}
	// Start can finish immediately. Keep the lock through the ownership transfer
	// so the worker and failed-start observer see the complete handoff state.
	t.state = running
	future, err := slot.Start(func() (any, error) { s.execute(t); return nil, nil })
	if err != nil {
		slot.Release()
		s.cleanupLocked(t, err)
	} else {
		s.executing++
		s.drain.Add(1)
		go s.observeStart(t, future)
	}
	s.mu.Unlock()
	return true
}

func (s *Scheduler) execute(t *task) {
	returned := false
	defer func() {
		if !returned {
			t.err = merr.WrapErrServiceInternalMsg("physical load exited before returning")
		}
		s.finish(t)
	}()
	s.mu.Lock()
	t.metrics.beginWorker(t.priority, t.ctx.Err())
	t.started = true
	// Keep the preparation slot through the pool preHandler. If it panics,
	// failed-start cleanup remains bounded by the preparation window.
	s.pending--
	t.pending = false
	s.mu.Unlock()
	if t.err = t.ctx.Err(); t.err == nil {
		t.err = invoke(t.ctx, "execution", func() error { return t.prepared.Execute(t.ctx) })
	}
	returned = true
}

// A pool preHandler can fail before the task closure starts. Observe the future
// so that this accepted-but-unstarted task still releases its plan and admission.
func (s *Scheduler) observeStart(t *task, future *conc.Future[any]) {
	defer s.drain.Done()
	err := future.Err()
	s.mu.Lock()
	started := t.started
	if !started {
		if err == nil {
			err = merr.WrapErrServiceInternalMsg("load pool worker exited before starting the task")
		}
		// Keep the execution slot until failed-start cleanup finishes.
		t.err = err
	}
	s.mu.Unlock()
	if !started {
		s.finish(t)
	}
}

// cleanupLocked cannot block: each queued cleanup still owns one of the bounded
// pending slots, and a task is enqueued only once.
func (s *Scheduler) cleanupLocked(t *task, err error) {
	if s.exclusive == t {
		s.exclusive, s.draining = nil, nil
	}
	t.state = finishing
	t.err = err
	s.cleanup <- t
}

func (s *Scheduler) clean() {
	defer close(s.cleanupDone)
	for t := range s.cleanup {
		s.finish(t)
	}
}

func (s *Scheduler) retryAdmissionLocked(t *task, err error) {
	var oversized oversizedRefusal
	var limited interface{ MaxOtherInflightBytes() uint64 }
	t.retry.byteLimited = false
	delay := 100 * time.Millisecond
	if errors.As(err, &oversized) {
		t.retry.oversizedRefusals++
		if t.retry.oversizedRefusals >= 2 {
			s.exclusive, s.draining = t, oversized
			t.retry.at = time.Now().Add(time.Second)
			s.enqueueReadyLocked(t)
			return
		}
	} else {
		t.retry.oversizedRefusals = 0
		if errors.As(err, &limited) {
			t.retry.byteLimited = true
			t.retry.maxOtherBytes = limited.MaxOtherInflightBytes()
			// Release normally wakes a waiter. Recheck live limit changes
			// and releases outside this scheduler even without a notification.
			delay = time.Second
		} else {
			t.retry.physicalRefusals++
			if t.retry.physicalRefusals >= maxPhysicalRefusals {
				s.cleanupLocked(t, err)
				return
			}
			delay <<= t.retry.physicalRefusals - 1
		}
	}
	// Rejoin behind peers already waiting, including on the fairness turn.
	t.state = delayed
	s.sequence++
	t.sequence = s.sequence
	t.retry.at = time.Now().Add(delay + time.Duration(rand.IntN(25))*time.Millisecond)
	heap.Push(&s.retry, t)
}

// Give one byte-limited plan an early turn. Never bypass backoff for
// cache, memory or disk pressure, or the separate oversized drain rule.
func (s *Scheduler) retryBytesLocked(remaining uint64) {
	var best *task
	// Bound lock hold time even with an unusually large preparation window.
	// Later heap entries retain their normal timer.
	const maxCandidates = 128
	for _, t := range s.retry.tasks[:min(maxCandidates, s.retry.Len())] {
		if !t.retry.byteLimited || remaining > t.retry.maxOtherBytes {
			continue
		}
		if best == nil || t.priority > best.priority ||
			(t.priority == best.priority && t.sequence < best.sequence) {
			best = t
		}
	}
	if best != nil {
		heap.Remove(&s.retry, best.index)
		s.enqueueReadyLocked(best)
	}
}

func (s *Scheduler) finish(t *task) {
	t.stopCancel()
	s.mu.Lock()
	t.metrics.beginCleanup(t.priority, t.err)
	s.mu.Unlock()
	var cleanupErr error
	record := func(err error) {
		if cleanupErr == nil {
			cleanupErr = err
		}
		if t.err == nil {
			t.err = err
		}
	}
	var remaining uint64
	var released bool
	defer func() {
		t.metrics.endTask(t.err, cleanupErr)
		t.cancel()
		s.mu.Lock()
		if released {
			s.retryBytesLocked(remaining)
		}
		s.removeLocked(t)
		s.mu.Unlock()
		s.drain.Done()
	}()
	if t.admission != nil {
		defer func() {
			err := invoke(t.ctx, "admission release", func() error {
				t.admission.Release()
				if a, ok := t.admission.(interface{ InflightAfterRelease() (uint64, bool) }); ok {
					remaining, released = a.InflightAfterRelease()
				}
				return nil
			})
			record(err)
		}()
	}
	record(invoke(t.ctx, "cleanup", func() error { t.prepared.Close(); return nil }))
	if t.complete != nil {
		record(invoke(t.ctx, "completion", func() error { t.complete(t.err); return nil }))
	}
}

// A task panic must not strand the scheduler or prevent its remaining cleanup.
func invoke(ctx context.Context, phase string, fn func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = merr.WrapErrServiceInternalMsg("physical load %s panicked: %v", phase, value)
			mlog.Error(ctx, "physical load panicked", mlog.String("phase", phase), mlog.Err(err))
		}
	}()
	return fn()
}

func (s *Scheduler) removeLocked(t *task) {
	if t.state == running {
		s.executing--
	}
	t.state = finished
	delete(s.tasks, t)
	if t.pending {
		s.pending--
		t.pending = false
	}
	s.Notify()
}
