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
	stop          chan struct{}
	closed        bool
	wg            sync.WaitGroup
	serverID      int64
	metrics       *metrics.SQSchedulerMetrics
}

// A stageRequest tracks one submitted stage or one subscriber awaiting its result.
type stageRequest struct {
	queuePosition
	ctx               context.Context
	entries           []*stageTask // in stage input order
	pending           int
	continuation      bool
	maxWait           time.Duration
	enqueued, expires time.Time
	active            int
	done              chan struct{}
	err               error
	search            *scheduledSearch
	visit             func(context.Context, int) error
	observation       SQObservation
	release           func()
	owner             *SQHandle
	result            *stageRequest
	stopCancel        func() bool
	timer             *time.Timer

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
		case r := <-s.canceled:
			s.mu.Lock()
			s.checkExpired(r, time.Now())
			s.mu.Unlock()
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
	} else if r.pending > 0 && !r.expires.IsZero() && !now.Before(r.expires) {
		s.abort(r, exhaustedBudget())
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

// submitBatch atomically admits stages with one enqueue timestamp. Each stage
// keeps its own tasks and can join a separate physical batch.
func (s *SQScheduler) submitBatch(h *SQHandle, requests []*stageRequest) ([]*stageRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	ctx := requests[0].ctx // The batch belongs to one operation with one context.
	err := context.Cause(ctx)
	if err == nil && s.closed {
		err = viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err != nil {
		for _, r := range requests {
			r.enqueued = now
			s.observeExit(r, len(r.entries), queueOutcome(err))
		}
		if h != nil {
			err = h.Fail(err)
		}
		return nil, err
	}
	var deadline time.Time
	if !requests[0].continuation {
		deadline = queueDeadline(ctx, now)
	}
	stages := requests
	if h != nil {
		stages = make([]*stageRequest, len(requests))
	}
	for i, r := range requests {
		s.sequence++
		r.sequence = s.sequence
		if h != nil {
			if h.rank == 0 {
				h.rank = r.sequence
			}
			r.rank = h.rank
		} else if r.rank == 0 {
			r.rank = r.sequence
		}
		r.enqueued, r.expires = now, deadline
		if h != nil {
			r.owner = h
			r.result = &stageRequest{done: make(chan struct{})}
			stages[i] = r.result
		}
		s.enqueueLocked(r)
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
	if !r.expires.IsZero() {
		r.timer = time.AfterFunc(time.Until(r.expires), notify)
	}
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
	if _, ok := s.requests[r]; ok {
		delete(s.requests, r)
		r.stopCancel()
		if r.timer != nil {
			r.timer.Stop()
		}
		if r.release != nil {
			r.release()
		}
		r.publish()
		s.observeCompletion(r)
		close(r.done)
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
	if r.ctx.Err() != nil {
		outcome = queueOutcome(r.ctx.Err())
	}
	s.removePending(r, outcome)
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
		for _, entry := range members {
			s.queue.remove(entry)
			entry.running = task
			entry.request.active++
			entry.request.pending--
			s.observeExit(entry.request, 1, "dispatched")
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
			s.failStage(r, memberErr, "sibling_failed")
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
			h.cancel(cause)
		}
		for r := range s.requests {
			s.abort(r, cause)
		}
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	// Coordinators own their handles until they finish using stage results.
	s.wg.Wait()
}
