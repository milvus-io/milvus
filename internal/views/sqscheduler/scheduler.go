package sqscheduler

import (
	"context"
	"fmt"
	"strconv"
	"sync"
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
	handles       map[*SQHandle]struct{}
	slots         executionSlots
	canceled      chan *stageRequest
	expired       chan *SQHandle
	stop          chan struct{}
	closed        bool
	wg            sync.WaitGroup
	serverID      int64
	metrics       *metrics.SQSchedulerMetrics
	cpuWait       initialWaitTracker
	gpuWait       initialWaitTracker
}

// A stageRequest tracks one submitted stage or one subscriber awaiting its result.
type stageRequest struct {
	queuePosition
	initialWaitNode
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
	result       *stageRequest
	stopCancel   func() bool

	gpu bool
	op  string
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
			s.mu.Unlock()
		case r := <-s.canceled:
			s.mu.Lock()
			s.checkExpired(r, time.Now())
			s.mu.Unlock()
		}
	}
}

func (s *SQScheduler) waitTracker(gpu bool) *initialWaitTracker {
	if gpu {
		return &s.gpuWait
	}
	return &s.cpuWait
}

func (s *SQScheduler) liveInitialHeadLocked(tracker *initialWaitTracker, now time.Time) *stageRequest {
	for {
		head := tracker.headRequest()
		if head == nil {
			return nil
		}
		s.checkExpired(head, now)
		if head.err == nil && head.pending > 0 {
			return head
		}
	}
}

func (s *SQScheduler) admitInitialBatchLocked(ctx context.Context, requests []*stageRequest, now time.Time) error {
	maxWait := maxQueueWait(ctx, now)
	if maxWait <= 0 {
		return nil
	}
	var checkedCPU, checkedGPU bool
	for _, r := range requests {
		if r.continuation || len(r.entries) == 0 {
			continue
		}
		if r.gpu {
			if checkedGPU {
				continue
			}
			checkedGPU = true
		} else {
			if checkedCPU {
				continue
			}
			checkedCPU = true
		}
		tracker := s.waitTracker(r.gpu)
		head := s.liveInitialHeadLocked(tracker, now)
		if head == nil {
			continue
		}
		headWait := now.Sub(head.enqueued)
		window := queueWaitSustainWindow()
		sustained := tracker.window.sustainedWaitFor(now, headWait, window)
		if sustained > time.Duration(float64(maxWait)*queueWaitAdmitShare) {
			return refusedError(maxWait, sustained, window, headWait)
		}
	}
	return nil
}

// checkExpired runs under the scheduler lock.
func (s *SQScheduler) checkExpired(r *stageRequest, now time.Time) {
	if r.err != nil {
		return
	}
	if err := context.Cause(r.ctx); err != nil {
		s.abort(r, err, now)
	} else if deadline, ok := r.ctx.Deadline(); ok && !now.Before(deadline) {
		s.abort(r, context.DeadlineExceeded, now)
	} else {
		s.expireQueueBudget(r.owner, now)
	}
}

func (s *SQScheduler) expireQueueBudget(h *SQHandle, now time.Time) {
	if h.dispatched || h.queueExpires.IsZero() || now.Before(h.queueExpires) || !h.hasPendingInitial() {
		return
	}
	err := context.Cause(h.ctx)
	if err == nil {
		if deadline, ok := h.ctx.Deadline(); ok && !now.Before(deadline) {
			err = context.DeadlineExceeded
		} else {
			err = exhaustedBudget()
		}
	}
	for _, r := range h.initialReqs {
		s.abort(r, err, now)
	}
}

func exhaustedBudget() error {
	return merr.Wrap(merr.ErrServiceTooManyRequests, "QueryView segment queue wait budget exhausted")
}

func queueDeadline(ctx context.Context, now time.Time) time.Time {
	wait := maxQueueWait(ctx, now)
	if wait <= 0 {
		return time.Time{}
	}
	return now.Add(wait)
}

// submitBatch atomically admits stages with one enqueue timestamp. Each stage
// keeps its own tasks and can join a separate physical batch.
func (s *SQScheduler) submitBatch(h *SQHandle, requests []*stageRequest) ([]*stageRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	err := context.Cause(h.ctx)
	if err == nil {
		if deadline, ok := h.ctx.Deadline(); ok && !now.Before(deadline) {
			err = context.DeadlineExceeded
		}
	}
	if err == nil && s.closed {
		err = viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	firstBatch := h.rank == 0
	if err == nil && firstBatch && len(requests) > 0 && !requests[0].continuation {
		err = s.admitInitialBatchLocked(h.ctx, requests, now)
	}
	if err != nil {
		for _, r := range requests {
			r.enqueued = now
			s.observeExit(r, len(r.entries), queueOutcome(err))
		}
		return nil, h.Fail(err)
	}
	if firstBatch {
		h.rank = s.sequence + 1
	}
	stages := make([]*stageRequest, len(requests))
	for i, r := range requests {
		s.sequence++
		r.sequence, r.rank = s.sequence, h.rank
		r.enqueued = now
		r.owner = h
		r.result = &stageRequest{done: make(chan struct{})}
		stages[i] = r.result
		s.enqueueLocked(r)
		if !r.continuation && r.pending > 0 {
			s.waitTracker(r.gpu).push(r, now)
		}
	}
	if firstBatch && len(requests) > 0 && !requests[0].continuation {
		h.startQueueBudget(requests, now)
	}
	s.observeDepth()
	s.changed.Signal()
	return stages, nil
}

func (s *SQScheduler) enqueueLocked(r *stageRequest) {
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

func (s *SQScheduler) removePending(r *stageRequest, outcome string, now time.Time) {
	count := 0
	for _, task := range r.entries {
		if s.queue.remove(task) {
			count++
		}
	}
	r.pending -= count
	if !r.continuation && r.waitQueued {
		tracker := s.waitTracker(r.gpu)
		tracker.remove(r)
		if tracker.headRequest() == nil {
			tracker.window.record(now, 0)
		}
	}
	s.observeExit(r, count, outcome)
	s.observeDepth()
}

func (s *SQScheduler) finish(r *stageRequest) {
	if _, ok := s.requests[r]; ok {
		delete(s.requests, r)
		r.stopCancel()
		if r.release != nil {
			r.release()
		}
		r.publish()
		s.observeCompletion(r)
		close(r.done)
	}
}

func (s *SQScheduler) abort(r *stageRequest, err error, now time.Time) {
	s.failStage(r, err, queueOutcome(err), now)
}

func (s *SQScheduler) failStage(r *stageRequest, err error, outcome string, now time.Time) {
	if _, ok := s.requests[r]; !ok || r.err != nil {
		return
	}
	r.err = err
	r.owner.clearQueueBudget()
	if cause := context.Cause(r.ctx); cause != nil {
		outcome = queueOutcome(cause)
	}
	s.removePending(r, outcome, now)
	s.changed.Broadcast()
	r.publish()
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

func (s *SQScheduler) dispatchLoop() {
	defer s.wg.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.closed {
		var head *stageTask
		if s.slots.available(false) {
			head = s.queue.peek(s.slots.gpuAvailable())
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
			nq := r.search.req.GetReq().GetNq()
			minNQ := nq
			topK := r.search.req.Req.Topk
			limit := paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt()
			probes := s.queue.visitMatches(head, limit, func(candidate *stageTask) bool {
				next := candidate.request
				s.checkExpired(next, now)
				if next.err == nil && canBatch(members, next, nq, minNQ, topK) {
					members = append(members, candidate)
					n := next.search.req.Req.Nq
					nq += n
					minNQ = min(minNQ, n)
					topK = max(topK, next.search.req.Req.Topk)
				}
				return nq < int64(limit)
			})
			s.metrics.SearchGroupProbes.WithLabelValues(s.nodeLabel()).Observe(float64(probes))
			s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(members)))
			s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
		}
		ctx, cancel := context.WithCancelCause(context.WithoutCancel(r.ctx))
		task := &physicalTask{members: members, ctx: ctx, cancel: cancel, live: len(members)}
		primaryWait := now.Sub(r.enqueued)
		isInitialPrimary := !r.continuation
		primaryGPU := r.gpu
		anyInitialDispatched := isInitialPrimary
		r.owner.markDispatched()
		for _, entry := range members {
			s.queue.remove(entry)
			entry.running = task
			entry.request.active++
			entry.request.pending--
			if !entry.request.continuation {
				anyInitialDispatched = true
				if entry.request.pending == 0 {
					s.waitTracker(entry.request.gpu).remove(entry.request)
				}
			}
			owner := entry.request.owner
			if owner.queueTimer != nil && !owner.hasPendingInitial() {
				owner.clearQueueBudget()
			}
			s.observeExit(entry.request, 1, "dispatched")
		}
		if anyInitialDispatched {
			// Record only the primary initial stage's head-of-line wait so
			// NQ-batched followers jumping ahead do not reset sustained wait
			// for unrelated requests; still record an empty-queue reset if a
			// batched initial follower drained the last pending initial stage.
			tracker := s.waitTracker(primaryGPU)
			if isInitialPrimary {
				tracker.window.record(now, primaryWait)
			}
			if tracker.headRequest() == nil {
				tracker.window.record(now, 0)
			}
		}
		s.observeDepth()
		s.slots.acquire(r.gpu)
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
	end := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range task.members {
		memberErr := err
		if memberErrors != nil {
			memberErr = memberErrors[i]
		}
		r := e.request
		e.running = nil
		r.active--
		r.observation.ExecutionDuration += end.Sub(start)
		if memberErr != nil && r.err == nil {
			s.failStage(r, memberErr, "sibling_failed", end)
		} else if r.pending == 0 && r.active == 0 {
			if r.err == nil {
				r.err = context.Cause(r.ctx)
			}
			s.finish(r)
		}
	}
	task.cancel(nil)
	s.observeExecution(head.request.op, start)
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
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stop)
		cause := viewerror.NewOnShutdownError("QueryView scheduler is closing")
		for h := range s.handles {
			h.clearQueueBudget()
			h.cancel(cause)
		}
		closeNow := time.Now()
		for r := range s.requests {
			s.abort(r, cause, closeNow)
		}
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	// Coordinators own their handles until they finish using stage results.
	s.wg.Wait()
}
