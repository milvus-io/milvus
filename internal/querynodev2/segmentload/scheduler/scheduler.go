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

package scheduler

import (
	"container/heap"
	"container/list"
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Admission owns a reservation independently of the plan. Release reports
// newly available capacity, or the zero value if nothing was released.
type Admission interface {
	// InflightAtAdmission includes this task and all earlier outstanding reservations.
	InflightAtAdmission() InflightHint
	Release() InflightHint
}

// InflightHint identifies which waiters may retry. Admission rechecks live limits.
type InflightHint struct {
	UsedBytes  uint64
	LimitBytes uint64 // An updated limit, or zero to use the limit at refusal.
	CheckBytes bool
	CheckGPU   bool
}

// These methods run under the scheduler lock and must only compare snapshots.
type inflightRefusal interface {
	CanRetryAfter(InflightHint) bool
	// Waiting for a GPU slot alone must not block unrelated loads.
	ByteLimited() bool
}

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

// Inflight throttling is normal queueing and can outlast a single load.
const maxPhysicalRefusals = 5

const maxRetryPromotions = 128

const priorityTurns = 8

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
	ageIndex int

	retry   retryState
	metrics taskMetrics
}

type retryState struct {
	physicalRefusals  int
	at                time.Time
	oversizedRefusals int
	inflight          inflightRefusal
	promotedBy        InflightHint // Only an early retry can pass unused capacity to another waiter.
}

// Scheduler orders physical loading and performs admission without occupying a
// worker. A single cleanup worker keeps canceled plan destruction
// out of the dispatch loop and caller locks. The supplied pool remains caller-owned.
type Scheduler struct {
	mu            sync.Mutex
	pool          *Pool
	maxPending    func() int
	pending       int
	waiters       list.List // Preparation notifications in arrival order, never prepared plans.
	waitPriority  typeutil.IndexedHeap[*PreparationWait]
	waitTurns     int
	windowCheckAt time.Time
	closed        bool
	tasks         map[*task]struct{}
	ready         readyQueue
	// A preferred task stays in its queue for cancellation and priority updates.
	// Byte waiters stay delayed until enough capacity returns or their timer fires.
	exclusive   *task
	draining    oversizedRefusal
	retry       taskHeap
	sequence    uint64
	selections  int
	wake        chan struct{}
	cleanup     []*task
	cleanupWake chan struct{}
	loopDone    chan struct{}
	cleanupDone chan struct{}
	drain       sync.WaitGroup
	closeOnce   sync.Once
	poolBlocked *stage.Timer // Protected by mu; one interval per scheduler, not per task.

	// Releases while the single dispatcher is in Admit.
	unclaimed    InflightHint
	claimedBytes InflightHint // A promoted peer cannot run ahead of a new exclusive waiter.
}

// New starts a scheduler on the node load pool. TryPrepare samples
// maxPending on every request. A limit of -1 disables the preparation cap.
func New(pool *Pool, maxPending func() int) *Scheduler {
	if pool == nil || maxPending == nil {
		panic(merr.WrapErrServiceInternalMsg("load scheduler requires a load pool and a preparation limit provider"))
	}
	s := &Scheduler{
		pool: pool, maxPending: maxPending, tasks: make(map[*task]struct{}),
		retry: taskHeap{delayed: true}, wake: make(chan struct{}, 1),
		cleanupWake: make(chan struct{}, 1), loopDone: make(chan struct{}), cleanupDone: make(chan struct{}),
	}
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
	limit := s.maxPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || (limit != -1 && s.pending >= limit) || ctx.Err() != nil {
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

// PreparationWait owns one notification, without reserving a permit.
type PreparationWait struct {
	scheduler *Scheduler
	position  *list.Element
	index     int
	priority  int32
	sequence  uint64
	wake      func()
}

func (s *Scheduler) removeWaiterLocked(w *PreparationWait) {
	s.waitPriority.Remove(w.index)
	s.waiters.Remove(w.position)
	w.position = nil
}

// OnPreparationAvailable returns a handle even for an immediate wake so a
// canceled resource can pass on the notification. It returns nil after Close.
func (s *Scheduler) OnPreparationAvailable(priority int32, wake func()) *PreparationWait {
	limit := s.maxPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	w := &PreparationWait{scheduler: s, priority: priority, wake: wake}
	// A permit may have returned since TryPrepare failed.
	if limit == -1 || s.pending < limit {
		s.drain.Go(wake)
		return w
	}
	if s.waitPriority == nil {
		s.waitPriority = typeutil.NewIndexedHeap(func(a, b *PreparationWait) bool {
			if a.priority != b.priority {
				return a.priority > b.priority
			}
			return a.sequence < b.sequence
		}, func(w *PreparationWait, index int) { w.index = index })
	}
	s.sequence++
	w.sequence = s.sequence
	w.position = s.waiters.PushBack(w)
	s.waitPriority.Push(w)
	if s.waiters.Len() == 1 {
		s.waitTurns = 0
		s.windowCheckAt = time.Now().Add(time.Second)
		s.Notify()
	}
	return w
}

// Refresh replaces the callback without changing the waiter's age. A dispatched
// notification has already consumed its turn and requires a new registration.
func (w *PreparationWait) Refresh(priority int32, wake func()) bool {
	if w == nil {
		return false
	}
	s := w.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.position == nil || s.closed {
		return false
	}
	w.wake = wake
	if priority != w.priority {
		w.priority = priority
		s.waitPriority.Fix(w.index)
	}
	return true
}

// Stop is idempotent. Set passOn when a live manager returns an unused notification.
func (w *PreparationWait) Stop(passOn bool) {
	if w == nil {
		return
	}
	s := w.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.position != nil {
		s.removeWaiterLocked(w)
	} else if passOn && w.wake != nil {
		s.wakeNextIfAvailableLocked()
	}
	w.wake = nil
}

func (s *Scheduler) releasePendingLocked(t *task) {
	s.pending--
	t.pending = false
	s.wakeNextIfAvailableLocked()
}

func (s *Scheduler) wakeNextIfAvailableLocked() {
	if s.waiters.Len() == 0 || s.closed {
		return
	}
	// A live reduction can leave the window full even after a release.
	if limit := s.maxPending(); limit == -1 || s.pending < limit {
		s.wakeWaitersLocked(1)
	}
}

func (s *Scheduler) wakeWaitersLocked(n int) {
	for !s.closed && n > 0 && s.waiters.Len() > 0 {
		w := s.waitPriority.Peek()
		if s.waitTurns >= priorityTurns {
			w = s.waiters.Front().Value.(*PreparationWait)
			s.waitTurns = 0
		} else {
			s.waitTurns++
		}
		s.removeWaiterLocked(w)
		// The manager can hold its lock while returning a permit.
		s.drain.Go(w.wake)
		n--
	}
}

func (s *Scheduler) recheckPreparationWindow() {
	limit, batch := s.maxPending(), s.pool.Cap()
	s.mu.Lock()
	defer s.mu.Unlock()
	// Removing the cap must not create a goroutine for every waiting segment at once.
	if limit != -1 {
		batch = min(batch, limit-s.pending)
	}
	s.wakeWaitersLocked(batch)
}

func (p *Permit) Context() context.Context { return p.task.ctx }

// AwaitingExecution reports whether live work can still wait for dispatch.
// It is a snapshot, not a barrier against worker startup.
func (p *Permit) AwaitingExecution() bool {
	t := p.task
	t.scheduler.mu.Lock()
	defer t.scheduler.mu.Unlock()
	return t.ctx.Err() == nil && (t.state == preparing || t.state == waiting || t.state == delayed || t.state == admitting)
}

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

// Release abandons preparation after local cleanup. err records the outcome
// if physical loading began. Release is a no-op after a successful Submit.
func (p *Permit) Release(err error) {
	t := p.task
	s := t.scheduler
	s.mu.Lock()
	if t.state != preparing {
		s.mu.Unlock()
		return
	}
	s.removeLocked(t)
	s.mu.Unlock()
	t.metrics.load.End(err)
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
	case running, finishing:
		// Unstarted tasks are timed until worker entry or the start of cleanup.
		if !t.metrics.enqueued.IsZero() {
			t.priority = priority
		}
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

// StartInflightSampler runs once per node, outside dispatch and scheduler locks.
// Only an increase in the enforced limit should return a retry hint.
func (s *Scheduler) StartInflightSampler(period time.Duration, sample func(queued bool) InflightHint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.drain.Go(func() {
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-s.loopDone:
				return
			case <-ticker.C:
			}
			s.mu.Lock()
			queued := s.ready.Len() != 0 || s.retry.Len() != 0
			s.mu.Unlock()
			hint := sample(queued)
			if !hint.CheckBytes {
				continue
			}
			s.mu.Lock()
			if s.draining != nil {
				// Force a live size check before waiting for the last worker.
				s.exclusive.retry.at = time.Now()
				s.Notify()
			} else {
				s.retryInflightLocked(hint)
			}
			s.mu.Unlock()
		}
	})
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
		close(s.cleanupWake)
		<-s.cleanupDone
	})
}

func (s *Scheduler) run() {
	defer close(s.loopDone)
	for {
		if s.dispatch() {
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		var idle, changes <-chan struct{}
		blocked, drain := s.exclusive, s.draining
		waitingForBytes := blocked != nil && blocked.state == delayed
		if s.ready.Len() > 0 || waitingForBytes {
			// During a drain, pool closure matters but a free slot cannot unblock the task.
			changes = s.pool.changes(drain == nil && !waitingForBytes)
			if changes == nil {
				s.mu.Unlock()
				continue
			}
		}
		var retryAt time.Time
		if drain != nil {
			idle = drain.AdmissionIdle()
			retryAt = blocked.retry.at
		} else if s.retry.Len() > 0 {
			retryAt = s.retry.tasks[0].retry.at
		}
		var windowCheckAt time.Time
		if s.waiters.Len() > 0 {
			windowCheckAt = s.windowCheckAt
		}
		s.mu.Unlock()
		// A live increase or disabling the throttle can end a drain before
		// the last load finishes. Sample capacity outside the scheduler lock.
		if drain != nil && !time.Now().Before(retryAt) {
			required := drain.StillOversized()
			s.mu.Lock()
			if s.exclusive == blocked && blocked.retry.at.Equal(retryAt) {
				if required {
					blocked.retry.at = time.Now().Add(time.Second)
				} else {
					s.draining = nil
				}
			}
			s.mu.Unlock()
			continue
		}
		if !windowCheckAt.IsZero() && (retryAt.IsZero() || windowCheckAt.Before(retryAt)) {
			retryAt = windowCheckAt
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
	// Check for limit increases even when more loads are ready to dispatch.
	if s.waiters.Len() > 0 && !now.Before(s.windowCheckAt) {
		s.windowCheckAt = now.Add(time.Second)
		s.mu.Unlock()
		s.recheckPreparationWindow()
		return true
	}
	for n := 0; s.retry.Len() > 0 && !s.retry.tasks[0].retry.at.After(now); n++ {
		if n == maxRetryPromotions {
			// Let cancellations and priority changes through between batches.
			s.mu.Unlock()
			return true
		}
		t := heap.Pop(&s.retry).(*task)
		s.enqueueReadyLocked(t)
	}
	if t := s.exclusive; t != nil && t.state == delayed {
		if !s.pool.IsClosed() {
			s.mu.Unlock()
			return false
		}
		heap.Remove(&s.retry, t.index)
		s.enqueueReadyLocked(t)
	}
	if s.ready.Len() == 0 {
		s.endPoolBlockedLocked(nil)
		s.mu.Unlock()
		return false
	}
	index := 0
	oldest := s.exclusive == nil && s.selections >= priorityTurns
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
	if !s.pool.tryAcquire() {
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
		index = s.ready.oldest.Peek().index
	}
	t := heap.Remove(&s.ready, index).(*task)
	if err := t.ctx.Err(); err != nil {
		s.cleanupLocked(t, err)
		s.mu.Unlock()
		s.pool.releaseSlot()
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
	inflightRetry := t.retry.inflight != nil
	s.unclaimed = InflightHint{}
	s.claimedBytes = InflightHint{}
	s.mu.Unlock()
	var admission Admission
	var retry bool
	var after InflightHint
	admissionTimer := admissionStage.Begin()
	err := invoke(t.ctx, "admission", func() error {
		var err error
		admission, retry, err = t.prepared.Admit(t.ctx)
		if err != nil {
			var rollback interface{ InflightAfterRollback() InflightHint }
			if errors.As(err, &rollback) {
				after = rollback.InflightAfterRollback()
			}
		} else if inflightRetry && admission != nil {
			after = admission.InflightAtAdmission()
		}
		return err
	})
	admissionTimer.EndResult(AdmissionOutcome(t.ctx, retry, err))
	s.mu.Lock()
	t.admission = admission
	if canceled := t.ctx.Err(); canceled != nil {
		err = canceled
		retry = false
	}
	if err != nil {
		if admission == nil {
			s.pool.releaseSlot()
			// The rollback supersedes any earlier hint, even on cancellation.
			if after.CheckBytes || after.CheckGPU {
				t.retry.promotedBy = InflightHint{}
				s.promoteInflightLocked(after)
			}
		}
		if retry && admission == nil && !s.closed {
			s.retryAdmissionLocked(t, err)
		} else {
			s.cleanupLocked(t, err)
		}
		s.mu.Unlock()
		return true
	}
	t.retry.inflight = nil
	// A CPU retry can leave both byte capacity and a GPU slot available.
	s.promoteInflightLocked(after)
	// Register the worker and its observer before shutdown can start waiting.
	t.state = running
	future := s.pool.start(func() (any, error) { s.execute(t); return nil, nil })
	s.drain.Add(1)
	go s.observeStart(t, future)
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
	// the task still counts as pending until cleanup finishes.
	s.releasePendingLocked(t)
	s.mu.Unlock()
	if t.err = t.ctx.Err(); t.err == nil {
		t.err = invoke(t.ctx, "execution", func() error { return t.prepared.Execute(t.ctx) })
	}
	returned = true
}

// The future completes even if submission fails or the preHandler exits
// before execute runs. Return capacity once and clean up unstarted tasks.
func (s *Scheduler) observeStart(t *task, future *conc.Future[any]) {
	defer s.drain.Done()
	// The future closes after the worker returns, publishing its write to started.
	err := future.Err()
	if t.started {
		return
	}
	if err == nil {
		err = merr.WrapErrServiceInternalMsg("load pool worker exited before starting the task")
	}
	t.err = err
	s.finish(t)
}

// Queue cleanup without waiting under s.mu, even if the limit shrank or is disabled.
func (s *Scheduler) cleanupLocked(t *task, err error) {
	if s.exclusive == t {
		s.exclusive, s.draining = nil, nil
	}
	t.state = finishing
	t.err = err
	if t.admission != nil {
		// The held execution slot bounds concurrent cleanup and must not wait behind queued cancellations.
		go s.finish(t)
		return
	}
	s.promoteInflightLocked(t.retry.promotedBy)
	s.cleanup = append(s.cleanup, t)
	if len(s.cleanup) == 1 {
		// Only the empty-to-nonempty transition signals the single consumer.
		s.cleanupWake <- struct{}{}
	}
}

func (s *Scheduler) clean() {
	defer close(s.cleanupDone)
	for range s.cleanupWake {
		s.mu.Lock()
		batch := s.cleanup
		s.cleanup = nil
		s.mu.Unlock()
		for i, t := range batch {
			batch[i] = nil
			s.finish(t)
		}
	}
}

func (s *Scheduler) retryAdmissionLocked(t *task, err error) {
	previous := t.retry.inflight
	t.retry.inflight = nil
	hint := t.retry.promotedBy
	t.retry.promotedBy = InflightHint{}
	var oversized oversizedRefusal
	delay := 100 * time.Millisecond
	if errors.As(err, &oversized) {
		t.retry.oversizedRefusals++
		if t.retry.oversizedRefusals >= 2 {
			s.exclusive, s.draining = t, oversized
			t.retry.at = time.Now().Add(time.Second)
			// A limit hint can arrive during Admit, before the drain is visible.
			// Releases also carry the current limit, so recheck even if it did not grow.
			if s.unclaimed.LimitBytes != 0 || s.claimedBytes.LimitBytes != 0 {
				t.retry.at = time.Now()
			}
			s.enqueueReadyLocked(t)
			return
		}
	} else {
		t.retry.oversizedRefusals = 0
		if errors.As(err, &t.retry.inflight) {
			// Repeated small admissions can otherwise consume every partial release.
			if previous != nil && previous.ByteLimited() && t.retry.inflight.ByteLimited() {
				s.exclusive = t
			}
			// Release normally wakes a waiter. Recheck live limit changes
			// and releases outside this scheduler even without a notification.
			delay = time.Second
		} else {
			// A physical refusal leaves the hint unused. Another in-flight refusal invalidates it.
			s.promoteInflightLocked(hint)
			t.retry.physicalRefusals++
			if t.retry.physicalRefusals >= maxPhysicalRefusals {
				s.cleanupLocked(t, err)
				return
			}
			delay <<= t.retry.physicalRefusals - 1
		}
	}
	// Rejoin behind peers already waiting, including on the fairness turn.
	s.sequence++
	t.sequence = s.sequence
	if t.retry.inflight != nil && t.retry.inflight.CanRetryAfter(s.unclaimed) {
		t.retry.promotedBy = s.unclaimed
		s.enqueueReadyLocked(t)
		return
	}
	if s.exclusive == t && t.retry.inflight.CanRetryAfter(s.claimedBytes) {
		// The promoted peer still owns the hint if this attempt is canceled.
		s.enqueueReadyLocked(t)
		return
	}
	t.state = delayed
	t.retry.at = time.Now().Add(delay + time.Duration(rand.IntN(25))*time.Millisecond)
	heap.Push(&s.retry, t)
}

// Give one in-flight waiter an early turn. Never bypass backoff for
// cache, memory or disk pressure, or the separate oversized drain rule.
func (s *Scheduler) promoteInflightLocked(hint InflightHint) bool {
	if s.closed || (!hint.CheckBytes && !hint.CheckGPU) {
		return false
	}
	var best *task
	// Bound lock time by sampling the heap array. Its first 128 positions
	// need not contain the 128 earliest retry deadlines.
	const maxCandidates = 128
	candidates := s.retry.tasks[:min(maxCandidates, s.retry.Len())]
	if t := s.exclusive; t != nil && t.state == delayed {
		candidates = []*task{t}
	}
	for _, t := range candidates {
		if t.retry.inflight == nil || !t.retry.inflight.CanRetryAfter(hint) {
			continue
		}
		if best == nil || t.priority > best.priority ||
			(t.priority == best.priority && t.sequence < best.sequence) {
			best = t
		}
	}
	if best == nil {
		return false
	}
	heap.Remove(&s.retry, best.index)
	best.retry.promotedBy = hint
	s.enqueueReadyLocked(best)
	return true
}

func (s *Scheduler) retryInflightLocked(released InflightHint) {
	if s.promoteInflightLocked(released) {
		changed := released.LimitBytes != 0 && released.LimitBytes != s.claimedBytes.LimitBytes
		if released.CheckBytes && (changed || !s.claimedBytes.CheckBytes || released.UsedBytes < s.claimedBytes.UsedBytes) {
			s.claimedBytes = released
		}
		// With no ready tasks the dispatcher is not listening for pool capacity.
		s.Notify()
		return
	}
	// The refusing plan may not be in the heap yet.
	if (!s.unclaimed.CheckBytes && !s.unclaimed.CheckGPU) || released.UsedBytes < s.unclaimed.UsedBytes {
		s.unclaimed.UsedBytes = released.UsedBytes
	}
	s.unclaimed.CheckGPU = s.unclaimed.CheckGPU || released.CheckGPU
	s.unclaimed.CheckBytes = s.unclaimed.CheckBytes || released.CheckBytes
	if released.LimitBytes != 0 {
		s.unclaimed.LimitBytes = released.LimitBytes
	}
}

func (s *Scheduler) finish(t *task) {
	t.stopCancel()
	s.mu.Lock()
	// Zero-cost workers hold a slot too. Cancellation can leave an admission without a worker.
	holdsSlot := t.state == running || t.admission != nil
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
	var released InflightHint
	defer func() {
		t.metrics.endTask(t.err, cleanupErr)
		t.cancel()
		s.mu.Lock()
		if released.CheckBytes || released.CheckGPU {
			s.retryInflightLocked(released)
		}
		s.removeLocked(t)
		s.mu.Unlock()
		if holdsSlot {
			s.pool.releaseSlot()
		}
		s.drain.Done()
	}()
	if t.admission != nil {
		defer func() {
			err := invoke(t.ctx, "admission release", func() error {
				released = t.admission.Release()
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
	t.state = finished
	delete(s.tasks, t)
	if t.pending {
		s.releasePendingLocked(t)
	}
}
