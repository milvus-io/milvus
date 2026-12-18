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
	mu               sync.Mutex
	changed          *sync.Cond
	resizeWatcher    config.EventHandler
	foregroundStreak int    // physical claims while background work is eligible, under mu
	sequence         uint64 // admission order under mu
	queue            pendingQueue
	handles          map[*SQHandle]struct{}
	slots            executionSlots
	foreground       admissionQueues
	background       admissionQueues
	lastCleanup      atomic.Pointer[time.Time]
	canceled         chan *SQHandle
	stop             chan struct{}
	closed           bool
	wg               sync.WaitGroup
	serverID         int64
	metrics          *metrics.SQSchedulerMetrics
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
		handles:  make(map[*SQHandle]struct{}),
		canceled: make(chan *SQHandle),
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
		case h := <-s.canceled:
			s.mu.Lock()
			h.checkExpiredLocked(time.Now())
			s.mu.Unlock()
		}
	}
}

func (h *SQHandle) checkExpiredLocked(now time.Time) {
	if err := context.Cause(h.ctx); err != nil {
		h.terminateLocked(err)
	} else if deadline, ok := h.ctx.Deadline(); ok && !now.Before(deadline) {
		h.terminateLocked(context.DeadlineExceeded)
	} else if !h.queueExpires.IsZero() && !now.Before(h.queueExpires) {
		h.terminateLocked(exhaustedBudget())
	}
}

func exhaustedBudget() error {
	return merr.Wrap(merr.ErrServiceTooManyRequests, "QueryView segment queue wait budget exhausted")
}

func queueDeadline(deadline, now time.Time) time.Time {
	cfg := &paramtable.Get().QueryNodeCfg
	ratio := cfg.MaxQueueWaitRatio.GetAsFloat()
	if ratio <= 0 {
		return time.Time{}
	}
	limit := cfg.MaxQueueWait.GetAsDurationByParse()
	if !deadline.IsZero() {
		remaining := max(deadline.Sub(now), 0)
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

func (s *SQScheduler) dispatchLoop() {
	defer s.wg.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.closed {
		var head *stageTask
		if s.slots.available(false) {
			gpu := s.slots.gpuAvailable()
			head = s.backgroundDueLocked(gpu)
			if head == nil {
				head = s.queue.peek(gpu)
			}
		}
		if head == nil {
			s.changed.Wait()
			continue
		}
		task := s.reserveLocked(head)
		if task == nil {
			continue
		}
		s.observeActive()
		s.wg.Add(1)
		go s.executeTask(task)
	}
}

// Count only successful physical reservations, including inline continuations.
// A failed or expired selection cannot spend a turn. The class gets a share
// of claims, not elapsed time: operators are non-preemptible.
func (s *SQScheduler) acquireLocked(r *stageRequest) {
	if r.owner.background || s.queue.peekBackground(true) == nil {
		s.foregroundStreak = 0
	} else if n := paramtable.Get().QueryViewCfg.BackgroundDispatchInterval.GetAsInt(); n < 2 {
		s.foregroundStreak = 0
	} else if s.queue.peekBackground(s.slots.gpuAvailable()) != nil {
		// While all pending background work is GPU-blocked, unrelated
		// CPU claims must neither advance nor erase its progress.
		s.foregroundStreak = min(s.foregroundStreak+1, n-1)
	}
	s.slots.acquire(r.gpu)
}

func (s *SQScheduler) backgroundDueLocked(gpu bool) *stageTask {
	if s.foregroundStreak == 0 {
		return nil
	}
	n := paramtable.Get().QueryViewCfg.BackgroundDispatchInterval.GetAsInt()
	if n < 2 || s.foregroundStreak < n-1 {
		return nil
	}
	return s.queue.peekBackground(gpu)
}

// Select and detach the entire NQ group in the same critical section as slot
// reservation. Poll can then scan and split without holding the queue lock.
func (s *SQScheduler) reserveLocked(head *stageTask) *physicalTask {
	now := time.Now()
	r := head.request
	r.owner.checkExpiredLocked(now)
	if !head.queued {
		return nil
	}
	members := []*stageTask{head}
	if r.search != nil {
		nq := r.search.req.GetReq().GetNq()
		minNQ := nq
		topK := r.search.req.Req.Topk
		limit := paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt()
		probes := s.queue.visitMatches(head, limit, func(candidate *stageTask) bool {
			next := candidate.request
			next.owner.checkExpiredLocked(now)
			if candidate.queued && canBatch(members, next, nq, minNQ, topK) {
				members = append(members, candidate)
				n := next.search.req.Req.Nq
				nq += n
				minNQ = min(minNQ, n)
				topK = max(topK, next.search.req.Req.Topk)
			}
			return nq < int64(limit)
		})
		// A later candidate can cancel an earlier member of the same Hybrid Search.
		for _, e := range members {
			if !e.queued {
				return nil
			}
		}
		s.metrics.SearchGroupProbes.WithLabelValues(s.nodeLabel()).Observe(float64(probes))
		s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(members)))
		s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	}
	task := &physicalTask{members: members, ctx: r.owner.ctx, live: len(members)}
	if len(members) > 1 {
		task.ctx, task.cancel = context.WithCancelCause(context.WithoutCancel(r.ctx))
	}
	s.acquireLocked(r)
	for _, entry := range members {
		s.queue.remove(entry)
		task.claim(entry)
		s.observeExit(entry.request, 1, "dispatched")
	}
	s.observeDepth()
	return task
}

func (t *physicalTask) claim(e *stageTask) {
	e.running = t
	e.started = time.Now()
	e.request.active++
	h := e.request.owner
	// An inline successor is a primary claim just like a dispatcher pick.
	// A follower keeps its budget until all initial scans have been claimed.
	if e == t.members[0] {
		h.clearQueueBudget()
	} else if h.queueTimer != nil {
		h.initialPending--
		if h.initialPending == 0 {
			h.clearQueueBudget()
		}
	}
	run := h.run
	if run.active == 0 {
		wait := e.started.Sub(run.waitingSince)
		run.observation.HandleQueueDuration += wait
		if h.admission != nil {
			h.admission.record(e.started, wait)
			h.leaveAdmission()
		}
	}
	run.active++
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
			h.terminateLocked(cause)
		}
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	// Coordinators own their handles until they finish using stage results.
	s.wg.Wait()
}
