package sqscheduler

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"

	"github.com/milvus-io/milvus/internal/proxy/faultevidence"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const narrowYieldTurns = 1

// SQScheduler dispatches ready Search and Query tasks on one worker. Scans,
// reductions and other stages share its execution slots.
type SQScheduler struct {
	mu            sync.Mutex
	changed       *sync.Cond
	unwatchResize func()
	sequence      uint64 // admission order under mu
	queue         pendingQueue
	handles       map[*SQHandle]struct{}
	slots         executionSlots

	cpuNarrowTurns, gpuNarrowTurns         int
	narrowCPUAdmission, narrowGPUAdmission admissionQueue
	wideCPUAdmission, wideGPUAdmission     admissionQueue

	lastCleanup atomic.Pointer[time.Time]
	canceled    chan *SQHandle
	stop        chan struct{}
	closed      bool
	wg          sync.WaitGroup
	serverID    int64
	metrics     *metrics.SQSchedulerMetrics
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
	pt := paramtable.Get()
	name := fmt.Sprintf("sqscheduler.resize.%p", s)
	stopSearch := pt.WatchPoolSize(&pt.QueryNodeCfg.SearchPoolSize, name, func(limit int) {
		s.mu.Lock()
		s.slots.limit = limit
		s.changed.Signal()
		s.mu.Unlock()
	})
	gpuKey := pt.QueryNodeCfg.MaxGpuReadConcurrency.Key
	gpuWatcher := config.NewHandler(name, func(_ *config.Event) {
		s.mu.Lock()
		s.changed.Signal()
		s.mu.Unlock()
	})
	pt.Watch(gpuKey, gpuWatcher)
	s.unwatchResize = func() {
		stopSearch()
		pt.Unwatch(gpuKey, gpuWatcher)
	}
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
			head = s.queue.peek(s.slots.gpuAvailable(), s.cpuNarrowTurns > 0, s.gpuNarrowTurns > 0)
		}
		if head == nil {
			s.changed.Wait()
			continue
		}
		var pause *bool
		failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
			if enabled == true {
				pause = new(bool)
			}
		})
		task := s.reserveWithPauseLocked(head, pause)
		if pause != nil && *pause {
			// Never reuse a queue entry after releasing the lock.
			s.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			s.mu.Lock()
			continue
		}
		if task == nil {
			continue
		}
		s.observeActive()
		s.wg.Add(1)
		go s.executeTask(task)
	}
}

// Select and detach the entire NQ group in the same critical section as slot
// reservation. Poll can then scan and split without holding the queue lock.
func (s *SQScheduler) reserveLocked(head *stageTask) *physicalTask {
	// Poll handoffs cannot yield while committing a previous task.
	return s.reserveWithPauseLocked(head, nil)
}

func (s *SQScheduler) reserveWithPauseLocked(head *stageTask, pause *bool) *physicalTask {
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
			failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
				if enabled == true && candidate.queued && rrGroupOf(r) != rrGroupOf(next) {
					failpoint.Return(true)
				}
			})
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
		failpoint.Inject("rrGroup", func(enabled failpoint.Value) {
			if enabled == true && pause != nil && rrPauseSelection(s, members) {
				if s.queue.len() > len(members) {
					if other := rrOtherHead(s); other != nil {
						// A nil pause prevents another yield during this handoff.
						failpoint.Return(s.reserveLocked(other))
					}
				}
				*pause = true
				failpoint.Return(nil)
			}
		})
		s.metrics.SearchGroupProbes.WithLabelValues(s.nodeLabel()).Observe(float64(probes))
		s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(members)))
		s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	}
	task := &physicalTask{members: members, ctx: r.owner.ctx, live: len(members)}
	if len(members) > 1 {
		task.ctx, task.cancel = context.WithCancelCause(context.WithoutCancel(r.ctx))
	}
	s.slots.acquire(r.gpu)
	// Account for the primary before removing a possible wide NQ follower.
	// A FIFO narrow claim leaves this resource's yield available.
	turns := &s.cpuNarrowTurns
	if r.gpu {
		turns = &s.gpuNarrowTurns
	}
	if !r.owner.narrow {
		*turns = narrowYieldTurns
	} else if *turns > 0 && s.queue.passedStartedWide(r.gpu, r.owner.rank) {
		*turns--
	}
	for _, entry := range members {
		s.queue.remove(entry)
		task.claim(entry)
		entry.request.owner.started = true
		s.observeExit(entry.request, 1, "dispatched")
	}
	s.observeDepth()
	return task
}

// Both inline Poll handoffs and dispatcher claims reach the scan callbacks.
func (r *stageRequest) traceScanStart() {
	failpoint.Inject("rrTrace", func(enabled failpoint.Value) {
		if enabled == true && r.owner.scheduler.metrics == metrics.QueryNodeSQScheduler {
			faultevidence.SearchStarted(r.ctx, r.owner.scheduler.NodeID(), "queryview")
		}
	})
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
	s.unwatchResize()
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
