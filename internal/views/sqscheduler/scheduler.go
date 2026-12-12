package sqscheduler

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SQScheduler dispatches ready Search and Query tasks on one worker. Scans,
// reductions and other stages share its execution slots.
type SQScheduler struct {
	mu            sync.Mutex
	changed       *sync.Cond
	resizeWatcher config.EventHandler
	sequence      uint64 // admission order under mu
	queue         pendingQueue
	requests      map[*stageRequest]struct{}
	releases      []func()               // detached native cleanup, drained outside mu
	handles       map[*SQHandle]struct{} // RPC ownership, from BeginSQ to Close
	started       map[*SQHandle]struct{} // dispatched, logically live handles
	slots         executionSlots
	canceled      chan *stageRequest
	expired       chan *SQHandle
	stop          chan struct{}
	closed        bool
	wg            sync.WaitGroup
	serverID      int64
	metrics       *metrics.SQSchedulerMetrics
}

// A stageRequest tracks one submitted stage or one subscriber awaiting its result.
type stageRequest struct {
	queuePosition
	ctx          context.Context
	entries      []*stageTask // in stage input order
	pending      int
	continuation bool
	maxWait      time.Duration
	enqueued     time.Time
	active       int
	done         chan struct{}
	err          error
	search       *scheduledSearch
	visit        func(context.Context, int) error
	observation  SQObservation
	release      func()
	owner        *SQHandle
	execution    *handleExecution
	stopCancel   func() bool

	completed atomic.Int64
	next      func() (*stageRequest, error)
	successor *stageRequest
	gpu       bool
	op        string
}

// A physical task claims one segment from each logical member. Each member
// keeps its own pinned inputs until its last active task returns.
type physicalTask struct {
	members []*stageTask
	ctx     context.Context
	cancel  context.CancelCauseFunc
	live    int // members still interested, under scheduler.mu
}

func NewSQScheduler(serverID int64, observers *metrics.SQSchedulerMetrics) *SQScheduler {
	return newSQScheduler(serverID, newHandlePendingQueue(), observers)
}

func newSQScheduler(serverID int64, queue pendingQueue, observers *metrics.SQSchedulerMetrics) *SQScheduler {
	s := &SQScheduler{
		queue:    queue,
		requests: make(map[*stageRequest]struct{}),
		handles:  make(map[*SQHandle]struct{}),
		started:  make(map[*SQHandle]struct{}),
		canceled: make(chan *stageRequest),
		expired:  make(chan *SQHandle),
		stop:     make(chan struct{}),
		serverID: serverID,
		metrics:  observers,
	}
	s.changed = sync.NewCond(&s.mu)
	s.resizeWatcher = config.NewHandler(fmt.Sprintf("sqscheduler.resize.%p", s), func(_ *config.Event) {
		s.mu.Lock()
		s.changed.Signal()
		s.mu.Unlock()
	})
	pt := paramtable.Get()
	pt.Watch(pt.QueryNodeCfg.MaxReadConcurrency.Key, s.resizeWatcher)
	pt.Watch(pt.QueryNodeCfg.CGOPoolSizeRatio.Key, s.resizeWatcher)
	pt.Watch(pt.QueryNodeCfg.MaxGpuReadConcurrency.Key, s.resizeWatcher)
	pt.Watch(pt.QueryViewCfg.SchedulerMaxExecutionSlots.Key, s.resizeWatcher)
	s.metrics.Live.Sources.Insert(s)
	s.wg.Add(2)
	go s.cancelLoop()
	go s.dispatchLoop()
	return s
}

// NodeID resolves the worker ID even when gRPC starts before QN registers its session.
func (s *SQScheduler) NodeID() int64 {
	if s.serverID != 0 {
		return s.serverID
	}
	return paramtable.GetNodeID()
}

func (s *SQScheduler) nodeLabel() string { return strconv.FormatInt(s.NodeID(), 10) }

func (s *SQScheduler) cancelLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stop:
			return
		case h := <-s.expired:
			s.mu.Lock()
			s.expireQueueBudget(h, time.Now())
			s.unlockAndRelease()
		case r := <-s.canceled:
			s.mu.Lock()
			s.checkExpired(r, time.Now())
			s.unlockAndRelease()
		}
	}
}

// checkExpired runs under the scheduler lock.
func (s *SQScheduler) checkExpired(r *stageRequest, now time.Time) {
	if r.err != nil {
		return
	}
	if err := context.Cause(r.ctx); err != nil {
		s.abort(r, err)
	} else if deadline, ok := r.ctx.Deadline(); ok && !now.Before(deadline) {
		s.abort(r, context.DeadlineExceeded)
	} else {
		s.expireQueueBudget(r.owner, now)
		if err := context.Cause(r.owner.ctx); err != nil {
			s.abort(r, err)
		}
	}
}

func (s *SQScheduler) expireQueueBudget(h *SQHandle, now time.Time) {
	if h.queueExpires.IsZero() || now.Before(h.queueExpires) {
		return
	}
	err := context.Cause(h.ctx)
	if err == nil {
		if deadline, ok := h.ctx.Deadline(); ok && !now.Before(deadline) {
			err = context.DeadlineExceeded
		} else {
			budgetErr := exhaustedBudget()
			err = h.Fail(budgetErr)
			// The caller can win cancellation with a different TooManyRequests error.
			if err == budgetErr {
				h.budgetExhausted = true
				s.metrics.Rejections.WithLabelValues(s.nodeLabel(), "queue_budget").Inc()
			}
		}
	}
	for _, r := range h.initialReqs {
		s.abort(r, err)
	}
}

func exhaustedBudget() error {
	return merr.Wrap(merr.ErrServiceTooManyRequests, "QueryView segment queue wait budget exhausted")
}

func queueDeadline(ctx context.Context, now time.Time) time.Time {
	cfg := &paramtable.Get().QueryNodeCfg
	ratio := cfg.MaxQueueWaitRatio.GetAsFloat()
	if ratio <= 0 {
		return time.Time{}
	}
	limit := cfg.MaxQueueWait.GetAsDurationByParse()
	if deadline, ok := ctx.Deadline(); ok {
		remaining := deadline.Sub(now)
		byDeadline := time.Duration(float64(remaining) * min(ratio, 1))
		if limit <= 0 || byDeadline < limit {
			return now.Add(byDeadline)
		}
	}
	if limit <= 0 {
		return time.Time{}
	}
	return now.Add(limit)
}

// enqueueBatchLocked atomically admits the prepared initial stages.
func (s *SQScheduler) enqueueBatchLocked(h *SQHandle, requests []*stageRequest) error {
	now := time.Now()
	err := context.Cause(h.ctx)
	if err == nil && s.closed {
		err = viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err != nil {
		for _, r := range requests {
			r.enqueued = now
			s.observeExit(r, len(r.entries), queueOutcome(err))
		}
		return h.Fail(err)
	}
	firstBatch := h.rank == 0
	if firstBatch {
		h.rank = s.sequence + 1
	}
	for _, r := range requests {
		if firstBatch && len(r.entries) > 0 {
			h.enqueued = now
		}
		s.enqueueLocked(h, r, now)
	}
	if firstBatch && !requests[0].continuation {
		h.startQueueBudget(requests, now)
	}
	s.observeDepth()
	s.changed.Signal()
	return nil
}

func (s *SQScheduler) enqueueLocked(h *SQHandle, r *stageRequest, now time.Time) {
	s.sequence++
	r.sequence, r.rank, r.owner, r.enqueued = s.sequence, h.rank, h, now
	r.done = make(chan struct{})
	s.queue.push(r)
	r.pending = len(r.entries)
	s.requests[r] = struct{}{}
	notify := func() {
		select {
		case s.canceled <- r:
		case <-s.stop:
		case <-r.done:
		}
	}
	r.stopCancel = context.AfterFunc(r.ctx, notify)
	if r.pending == 0 {
		s.finish(r)
	}
}

func (s *SQScheduler) removePending(r *stageRequest, outcome string) {
	count := 0
	for _, task := range r.entries {
		if s.queue.remove(task) {
			count++
		}
	}
	r.pending -= count
	s.observeExit(r, count, outcome)
	s.observeDepth()
}

func (s *SQScheduler) finish(r *stageRequest) {
	delete(s.requests, r)
	r.stopCancel()
	s.complete(r, context.Cause(r.owner.ctx))
	if r.release != nil {
		s.releases = append(s.releases, r.release)
	}
	s.observeCompletion(r)
	close(r.done)
}

// Commit the successor before the worker returns its slot, or publish the
// joined outcome. Logical termination may precede the last physical finish.
func (s *SQScheduler) complete(r *stageRequest, err error) {
	run := r.execution
	if run.remaining == 0 {
		return
	}
	run.observation.QueueDuration += r.observation.QueueDuration
	run.observation.ExecutionDuration += r.observation.ExecutionDuration
	if err != nil {
		now := time.Now()
		for _, e := range r.entries {
			if e.running != nil && !e.started.IsZero() {
				run.observation.ExecutionDuration += now.Sub(e.started)
			}
		}
		run.remaining = 0
		run.err = r.owner.Fail(err)
	} else if next := r.successor; next != nil {
		next.continuation, next.execution = true, run
		next.release, r.release = r.release, nil
		s.enqueueLocked(r.owner, next, time.Now())
		s.observeDepth()
		return
	} else {
		run.remaining--
		if run.remaining > 0 {
			return
		}
	}
	s.observeHandleEnd(r.owner, run.err)
	delete(s.started, r.owner)
	close(run.done)
}

// Native plans and pins may run arbitrary provider cleanup on last release.
func (s *SQScheduler) unlockAndRelease() {
	releases := s.releases
	s.releases = nil
	s.mu.Unlock()
	for _, release := range releases {
		release()
	}
}

func (s *SQScheduler) abort(r *stageRequest, err error) {
	s.failStage(r, err, queueOutcome(err))
}

func (s *SQScheduler) failStage(r *stageRequest, err error, outcome string) {
	if _, ok := s.requests[r]; !ok || r.err != nil {
		return
	}
	r.err = err
	r.owner.clearQueueBudget()
	if cause := context.Cause(r.ctx); cause != nil {
		outcome = queueOutcome(cause)
	}
	s.removePending(r, outcome)
	s.changed.Broadcast()
	s.complete(r, err)
	for _, entry := range r.entries {
		if task := entry.running; task != nil {
			task.live--
			if task.live == 0 {
				task.cancel(err)
			}
		}
	}
	if r.active == 0 {
		s.finish(r)
	}
}

// Checking a later Hybrid Search candidate can fail the shared execution of
// an earlier member, including the primary. Under s.mu, abort those pending
// stages so the dispatcher can retry with a smaller queue before charging it.
func (s *SQScheduler) abortFailedMembers(members []*stageTask) bool {
	aborted := false
	for _, entry := range members {
		r := entry.request
		if err := r.execution.err; err != nil {
			s.abort(r, err)
			aborted = true
		}
	}
	return aborted
}

func (s *SQScheduler) dispatchLoop() {
	defer s.wg.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.closed {
		if len(s.releases) > 0 {
			s.unlockAndRelease()
			s.mu.Lock()
			continue
		}
		var head *stageTask
		var reason string
		if s.slots.available(false) {
			head, reason = s.queue.peek(s.slots.gpuAvailable())
		}
		if head == nil {
			s.changed.Wait()
			continue
		}
		now := time.Now()
		r := head.request
		s.checkExpired(r, now)
		if r.err != nil {
			continue
		}
		members := []*stageTask{head}
		if r.search != nil {
			var probes int
			var nq int64
			members, probes, nq = s.queue.batch(head, paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt(), func(next *stageRequest) { s.checkExpired(next, now) })
			if s.abortFailedMembers(members) {
				continue
			}
			s.metrics.SearchGroupProbes.WithLabelValues(s.nodeLabel()).Observe(float64(probes))
			s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(members)))
			s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
		}
		ctx, cancel := context.WithCancelCause(context.WithoutCancel(r.ctx))
		task := &physicalTask{members: members, ctx: ctx, cancel: cancel, live: len(members)}
		dispatched := time.Now()
		s.queue.charge(head)
		r.owner.clearQueueBudget()
		for _, entry := range members {
			owner := entry.request.owner
			if !owner.started {
				s.started[owner] = struct{}{}
				s.observeFirstDispatch(owner, dispatched, "dispatched")
			}
			owner.endStall(dispatched)
			owner.inFlight++
			s.queue.service(owner, entry == head)
			s.queue.remove(entry)
			entry.running = task
			entry.request.active++
			entry.request.pending--
			if owner.queueTimer != nil && !entry.request.continuation {
				owner.initialPending--
				if owner.initialPending == 0 {
					owner.clearQueueBudget()
				}
			}
			s.observeExit(entry.request, 1, "dispatched")
		}
		s.observeDepth()
		s.slots.acquire(r.gpu)
		s.observeDispatch(r.gpu, reason)
		s.observeActive()
		s.wg.Add(1)
		go s.executeTask(task)
	}
}

func (s *SQScheduler) executeTask(task *physicalTask) {
	defer s.wg.Done()
	s.mu.Lock()
	start := time.Now()
	for _, e := range task.members {
		e.started = start
	}
	s.mu.Unlock()
	head := task.members[0]
	var memberErrors []error
	err := context.Cause(task.ctx)
	if err == nil {
		if len(task.members) == 1 {
			err = head.request.visit(task.ctx, head.index)
		} else {
			memberErrors, err = scanMergedSegment(task.ctx, task.members)
		}
	}
	for i, e := range task.members {
		if err == nil && (memberErrors == nil || memberErrors[i] == nil) {
			if nextErr := e.request.prepareSuccessor(); nextErr != nil {
				if memberErrors == nil {
					memberErrors = make([]error, len(task.members))
				}
				memberErrors[i] = nextErr
			}
		}
	}
	end := time.Now()
	s.mu.Lock()
	defer s.unlockAndRelease()
	for i, e := range task.members {
		memberErr := err
		if memberErrors != nil {
			memberErr = memberErrors[i]
		}
		r := e.request
		h := r.owner
		e.running = nil
		r.active--
		h.inFlight--
		r.observation.ExecutionDuration += end.Sub(start)
		if memberErr != nil && r.err == nil {
			s.failStage(r, memberErr, "sibling_failed")
		} else if r.pending == 0 && r.active == 0 {
			if r.err == nil {
				r.err = context.Cause(r.ctx)
			}
			s.finish(r)
		}
		// Account for the successor and the completed member as one transition.
		if h.inFlight == 0 && r.execution.remaining > 0 && (h.lanes[0].stages.Len() > 0 || h.lanes[1].stages.Len() > 0) {
			h.stallSince = time.Now()
		}
	}
	task.cancel(nil)
	s.observeExecution(head.request.op, start)
	s.queue.release(head.request.owner)
	s.slots.release(head.request.gpu)
	s.observeActive()
	s.changed.Broadcast()
}

func (s *SQScheduler) Close() {
	// Unregister outside the scheduler lock: a config callback can be acquiring it.
	pt := paramtable.Get()
	pt.Unwatch(pt.QueryNodeCfg.MaxReadConcurrency.Key, s.resizeWatcher)
	pt.Unwatch(pt.QueryNodeCfg.CGOPoolSizeRatio.Key, s.resizeWatcher)
	pt.Unwatch(pt.QueryNodeCfg.MaxGpuReadConcurrency.Key, s.resizeWatcher)
	pt.Unwatch(pt.QueryViewCfg.SchedulerMaxExecutionSlots.Key, s.resizeWatcher)
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stop)
		cause := viewerror.NewOnShutdownError("QueryView scheduler is closing")
		for h := range s.handles {
			h.clearQueueBudget()
			h.cancel(cause)
		}
		for r := range s.requests {
			s.abort(r, cause)
		}
		s.changed.Broadcast()
	}
	s.unlockAndRelease()
	// Coordinators own their handles until they finish using stage results.
	s.wg.Wait()
	s.metrics.Live.Sources.Remove(s)
}
