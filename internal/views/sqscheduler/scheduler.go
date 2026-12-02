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
	group             *executionGroup
	done              chan struct{}
	err               error
	search            *scheduledSearch
	bind              func([]*stageRequest) physicalStage
	observation       SQObservation
	release           func()
	subscribers       map[*subscription]struct{}
	stopCancel        func() bool
	timer             *time.Timer

	gpu bool
	op  string
}

// A physicalStage binds the inputs and references of a frozen batch. Its optional
// preparation and indexed task visits run outside the scheduler lock.
type physicalStage struct {
	// Optional one-time preparation for a newly merged physical batch.
	prepare func(context.Context) error
	visit   func(context.Context, int) error
	release func()
}

type executionGroup struct {
	rank    uint64 // frozen priority of this physical batch
	ctx     context.Context
	cancel  context.CancelCauseFunc
	members []*stageRequest
	physicalStage
	active int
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
		s.enqueueLocked(r)
		if h != nil {
			stages[i] = s.subscribeLocked(h, r, now)
		}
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
			task.timing.exit = time.Now()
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
		s.publishAll(r, r.err)
		s.observeCompletion(r)
		close(r.done)
	}
}

func (s *SQScheduler) abort(r *stageRequest, err error) {
	if _, ok := s.requests[r]; !ok || r.err != nil {
		return
	}
	r.err = err
	outcome := queueOutcome(err)
	if r.ctx.Err() != nil {
		outcome = queueOutcome(r.ctx.Err())
	}
	s.removePending(r, outcome)
	s.changed.Broadcast()
	g := r.group
	if g == nil {
		s.finish(r)
		return
	}
	s.publishAll(r, err)
	if len(g.members) > 1 {
		// A merged stage owns the representative's inputs independently.
		now := time.Now()
		for _, entry := range r.entries {
			if !entry.timing.start.IsZero() && entry.timing.end.IsZero() {
				r.observation.ExecutionDuration += now.Sub(entry.timing.start)
			}
		}
		s.finish(r)
		for _, member := range g.members {
			if member.err == nil {
				return
			}
		}
	}
	g.cancel(err)
	if g.active == 0 {
		s.completeGroup(g)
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
		r := head.request
		now := time.Now()
		s.checkExpired(r, now)
		if r.err != nil {
			continue
		}
		g := r.group
		if g == nil {
			g = s.freeze(head, now)
		}
		for _, member := range g.members {
			if s.queue.remove(member.entries[head.index]) {
				member.entries[head.index].timing.exit = time.Now()
				member.pending--
				s.observeExit(member, 1, "dispatched")
			}
		}
		s.observeDepth()
		if g.ctx.Err() != nil {
			continue
		}
		g.active++
		s.slots.acquire(r.gpu)
		s.observeActive()
		s.wg.Add(1)
		go s.executeTask(g, head, g.prepare)
	}
}

func (s *SQScheduler) freeze(head *stageTask, now time.Time) *executionGroup {
	r := head.request
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(r.ctx))
	g := &executionGroup{ctx: ctx, cancel: cancel, members: []*stageRequest{r}}
	if r.search != nil && r.search.compat != nil {
		cfg := &paramtable.Get().QueryNodeCfg
		nq := r.search.req.GetReq().GetNq()
		minNQ := nq
		for _, entry := range s.queue.candidates(head, cfg.MaxGroupNQ.GetAsInt()) {
			next := entry.request
			s.checkExpired(next, now)
			if next.err != nil || next.group != nil || !canBatch(g.members, next, nq, minNQ) {
				continue
			}
			g.members = append(g.members, next)
			nq += next.search.req.GetReq().GetNq()
			minNQ = min(minNQ, next.search.req.GetReq().GetNq())
		}
	}
	g.rank = r.rank
	for _, member := range g.members {
		g.rank = min(g.rank, member.rank)
		member.group = g
	}
	g.physicalStage = r.bind(g.members)
	for _, member := range g.members {
		if member.rank != g.rank || g.prepare != nil {
			member.rank = g.rank
			s.queue.refresh(member)
		}
	}
	return g
}

func (s *SQScheduler) executeTask(g *executionGroup, task *stageTask, prepare func(context.Context) error) {
	defer s.wg.Done()
	s.mu.Lock()
	start := time.Now()
	for _, member := range g.members {
		member.entries[task.index].timing.start = start
	}
	s.mu.Unlock()
	err := context.Cause(g.ctx)
	if err == nil && prepare != nil {
		err = prepare(g.ctx)
		if err == nil {
			s.mu.Lock()
			g.prepare = nil
			for _, member := range g.members {
				s.queue.refresh(member)
			}
			s.changed.Broadcast()
			s.mu.Unlock()
		}
	}
	if err == nil {
		err = g.visit(g.ctx, task.index)
	}
	elapsed := time.Since(start)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, member := range g.members {
		member.entries[task.index].timing.end = start.Add(elapsed)
	}
	g.active--
	for _, r := range g.members {
		if _, live := s.requests[r]; live {
			r.observation.ExecutionDuration += elapsed
		}
	}
	if err != nil && g.ctx.Err() == nil {
		g.cancel(err)
		for _, member := range g.members {
			s.removePending(member, "sibling_failed")
			s.publishAll(member, err)
		}
	}
	s.observeExecution(task.request.op, start)
	s.slots.release(task.request.gpu)
	s.observeActive()
	if g.active == 0 {
		pending := false
		for _, r := range g.members {
			pending = pending || r.pending > 0
		}
		if !pending {
			s.completeGroup(g)
		}
	}
	s.changed.Broadcast()
}

func (s *SQScheduler) completeGroup(g *executionGroup) {
	if g.release != nil {
		g.release()
		g.release = nil
	}
	for _, r := range g.members {
		if _, live := s.requests[r]; !live {
			continue
		}
		if r.err == nil {
			r.err = context.Cause(r.ctx)
		}
		if r.err == nil {
			r.err = context.Cause(g.ctx)
		}
		s.finish(r)
	}
	g.cancel(nil)
}

func (s *SQScheduler) Close() {
	// Unregister outside the scheduler lock: a config callback can be acquiring it.
	pt := paramtable.Get()
	pt.Unwatch(pt.QueryNodeCfg.MaxReadConcurrency.Key, s.resizeWatcher)
	pt.Unwatch(pt.QueryNodeCfg.CGOPoolSizeRatio.Key, s.resizeWatcher)
	s.mu.Lock()
	var handles []*SQHandle
	if !s.closed {
		s.closed = true
		close(s.stop)
		cause := viewerror.NewOnShutdownError("QueryView scheduler is closing")
		for h := range s.handles {
			h.cancel(cause)
			handles = append(handles, h)
		}
		for r := range s.requests {
			s.abort(r, cause)
		}
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	for _, h := range handles {
		h.Close()
	}
	s.wg.Wait()
}
