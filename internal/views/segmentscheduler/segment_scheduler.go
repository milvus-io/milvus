package segmentscheduler

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SegmentSQScheduler is shared by Search and Query on one QueryNode or StreamingNode. Queue
// entries are logical segment reads; a slot runs one physical segment.
type SegmentSQScheduler struct {
	mu       sync.Mutex
	changed  *sync.Cond
	queue    pendingQueue
	requests map[*sqRequest]struct{}
	pool     segmentExecutionPool
	canceled chan *sqRequest
	stop     chan struct{}
	closed   bool
	wg       sync.WaitGroup
	serverID int64
	metrics  *metrics.SegmentSchedulerMetrics
}

type sqRequest struct {
	ctx               context.Context
	entries           []*SegmentSQTask // sorted by segment ID
	pending           int
	continuation      bool
	maxWait           time.Duration
	enqueued, expires time.Time
	group             *executionGroup
	done              chan struct{}
	err               error
	search            *scheduledSearch
	run               func(context.Context, segments.SegmentDispatch) error
	result            *internalpb.SearchResults
	gpu               bool
	op                string
}

type executionGroup struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	members   []*sqRequest
	started   []bool
	remaining sync.WaitGroup
	ready     chan struct{}
	visit     func(context.Context, int) error
}

func NewSegmentSQScheduler(serverID int64, observers *metrics.SegmentSchedulerMetrics) *SegmentSQScheduler {
	return newSegmentSQScheduler(serverID, &fifoPendingQueue{}, observers)
}

func newSegmentSQScheduler(serverID int64, queue pendingQueue, observers *metrics.SegmentSchedulerMetrics) *SegmentSQScheduler {
	s := &SegmentSQScheduler{
		queue:    queue,
		requests: make(map[*sqRequest]struct{}),
		canceled: make(chan *sqRequest),
		stop:     make(chan struct{}),
		serverID: serverID,
		metrics:  observers,
	}
	s.changed = sync.NewCond(&s.mu)
	s.wg.Add(2)
	go s.cancelLoop()
	go s.dispatchLoop()
	return s
}

// The gRPC server can start before QN has registered its session.
func (s *SegmentSQScheduler) nodeID() int64 {
	if s.serverID != 0 {
		return s.serverID
	}
	return paramtable.GetNodeID()
}

func (s *SegmentSQScheduler) nodeLabel() string { return strconv.FormatInt(s.nodeID(), 10) }

func (s *SegmentSQScheduler) cancelLoop() {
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

// All state transitions below except native execution happen with mu held.
func (s *SegmentSQScheduler) checkExpired(r *sqRequest, now time.Time) {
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

// enqueue waits through result conversion; the RPC retains its pinned owner
// until this returns. Merged execution borrows its own representative handles.
func (s *SegmentSQScheduler) enqueue(r *sqRequest) error {
	if !r.continuation {
		r.expires = queueDeadline(r.ctx, r.enqueued)
	}
	r.done = make(chan struct{})
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.observeExit(r, len(r.entries), "shutdown")
		return viewerror.NewOnShutdownError("QueryView scheduler is closing")
	}
	if err := context.Cause(r.ctx); err != nil {
		s.mu.Unlock()
		s.observeExit(r, len(r.entries), queueOutcome(r.ctx.Err()))
		return err
	}
	if r.continuation {
		s.queue.push(r.entries)
	} else if !r.expires.IsZero() && !time.Now().Before(r.expires) {
		s.mu.Unlock()
		s.observeExit(r, len(r.entries), "budget_exhausted")
		return exhaustedBudget()
	} else if err := s.queue.pushBatch(r.entries); err != nil {
		s.mu.Unlock()
		s.observeExit(r, len(r.entries), "rejected")
		return err
	}
	r.pending = len(r.entries)
	s.requests[r] = struct{}{}
	s.observeDepth()
	s.changed.Signal()
	s.mu.Unlock()
	notify := func() {
		select {
		case s.canceled <- r:
		case <-s.stop:
		case <-r.done:
		}
	}
	stop := context.AfterFunc(r.ctx, notify)
	defer stop()
	if !r.expires.IsZero() {
		timer := time.AfterFunc(time.Until(r.expires), notify)
		defer timer.Stop()
	}
	<-r.done
	return r.err
}

func (s *SegmentSQScheduler) removePending(r *sqRequest, outcome string) {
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

func (s *SegmentSQScheduler) finish(r *sqRequest) {
	if _, ok := s.requests[r]; ok {
		delete(s.requests, r)
		s.observeCompletion(r)
		close(r.done)
	}
}

func (s *SegmentSQScheduler) abort(r *sqRequest, err error) {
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
	if len(g.members) > 1 {
		s.finish(r)
		for _, member := range g.members {
			if member.err == nil {
				return
			}
		}
	}
	g.cancel(err)
	g.skipUnstarted()
}

func (g *executionGroup) skipUnstarted() {
	for i, started := range g.started {
		if !started {
			g.started[i] = true
			g.remaining.Done()
		}
	}
}

func (s *SegmentSQScheduler) dispatchLoop() {
	defer s.wg.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.closed {
		head := s.queue.peek()
		if head == nil || !s.pool.available(head.request.gpu) {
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
			now = time.Now()
		}
		for _, member := range g.members {
			s.checkExpired(member, now)
			if s.queue.remove(member.entries[head.index]) {
				member.pending--
				s.observeExit(member, 1, "dispatched")
			}
		}
		s.observeDepth()
		if g.ctx.Err() != nil {
			continue
		}
		g.started[head.index] = true
		s.pool.acquire(r.gpu)
		s.observeActive()
		go s.executeSegment(g, head)
	}
}

func (s *SegmentSQScheduler) freeze(head *SegmentSQTask, now time.Time) *executionGroup {
	r := head.request
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(r.ctx))
	if !r.continuation {
		ctx = segments.WithSegmentContinuation(ctx, func(ctx context.Context, count int, visit func(context.Context, int) error) error {
			if count == 0 {
				return nil
			}
			stage := newSQRequest(ctx, r.op+"_reduce", count)
			stage.continuation = true
			stage.gpu = r.gpu
			stage.run = func(ctx context.Context, dispatch segments.SegmentDispatch) error { return dispatch(ctx, count, visit) }
			return s.enqueue(stage)
		})
	}
	g := &executionGroup{
		ctx:     ctx,
		cancel:  cancel,
		members: []*sqRequest{r},
		ready:   make(chan struct{}),
		started: make([]bool, len(r.entries)),
	}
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
	for _, member := range g.members {
		member.group = g
	}
	var unpin []func()
	if len(g.members) > 1 {
		for _, task := range r.entries {
			unpin = append(unpin, task.borrow())
		}
	}
	g.remaining.Add(len(g.started))
	s.wg.Add(1)
	go s.runGroup(g, unpin)
	return g
}

func (s *SegmentSQScheduler) executeSegment(g *executionGroup, task *SegmentSQTask) {
	select {
	case <-g.ready:
	case <-g.ctx.Done():
	}
	start := time.Now()
	err := context.Cause(g.ctx)
	if err == nil {
		err = g.visit(g.ctx, task.index)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil && g.ctx.Err() == nil {
		g.cancel(err)
		g.skipUnstarted()
		for _, member := range g.members {
			s.removePending(member, "sibling_failed")
		}
	}
	s.observeExecution(task.request.op, start)
	s.pool.release(task.request.gpu)
	s.observeActive()
	g.remaining.Done()
	s.changed.Signal()
}

func (g *executionGroup) scan(_ context.Context, _ int, visit func(context.Context, int) error) error {
	g.visit = visit
	close(g.ready)
	g.remaining.Wait()
	return context.Cause(g.ctx)
}

func (s *SegmentSQScheduler) runGroup(g *executionGroup, unpin []func()) {
	defer s.wg.Done()
	owner := g.members[0]
	var err error
	if owner.search != nil {
		err = s.runSearch(g)
	} else {
		err = owner.run(g.ctx, g.scan)
	}
	s.mu.Lock()
	if err != nil && g.ctx.Err() == nil {
		g.cancel(err)
		g.skipUnstarted()
		for _, r := range g.members {
			s.removePending(r, "sibling_failed")
		}
	}
	s.mu.Unlock()
	g.remaining.Wait()
	for _, release := range unpin {
		release()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range g.members {
		if r.err == nil {
			r.err = context.Cause(r.ctx)
			if r.err == nil {
				r.err = context.Cause(g.ctx)
			}
			if r.err == nil {
				r.err = err
			}
		}
		s.finish(r)
	}
	g.cancel(nil)
	s.changed.Broadcast()
}

func (s *SegmentSQScheduler) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stop)
		for r := range s.requests {
			s.abort(r, viewerror.NewOnShutdownError("QueryView scheduler is closing"))
		}
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	s.wg.Wait()
}
