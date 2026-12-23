package sqscheduler

import (
	"context"
	"time"
)

// PollResult controls only the current worker. The Future carries the RPC
// outcome, even if other workers are still draining a canceled request.
type PollResult uint8

const (
	PollStop PollResult = iota
	PollContinue
	PollRequestSchedule
)

func (s *SQScheduler) executeTask(task *physicalTask) {
	defer s.wg.Done()
	for {
		var decision PollResult
		task, decision = task.members[0].request.owner.Poll(task)
		switch decision {
		case PollStop:
			return
		case PollRequestSchedule:
			s.changed.Signal()
		case PollContinue:
			continue
		}
	}
}

// Poll executes an exclusive reservation. Concurrent calls on the same
// handle own different entries. The last visitor prepares the next stage.
func (h *SQHandle) Poll(task *physicalTask) (*physicalTask, PollResult) {
	start := time.Now()
	var memberErrors []error
	err := context.Cause(task.ctx)
	if err == nil {
		if len(task.members) == 1 {
			e := task.members[0]
			err = e.request.visit(task.ctx, e.index)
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
	return h.scheduler.commitPoll(task, start, err, memberErrors)
}

// Commit every member's transition together. Only one of them may inherit
// this slot. Recheck both limits in case capacity changed during execution.
func (s *SQScheduler) commitPoll(task *physicalTask, start time.Time, err error, memberErrors []error) (*physicalTask, PollResult) {
	elapsed := time.Since(start)
	primary := task.members[0].request
	s.observeExecution(primary.op, start)
	if task.cancel != nil {
		task.cancel(nil)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.slots.release(primary.gpu)
	// A worker can reclaim a slot for either a successor or another pending
	// segment without going through dispatchLoop. Yield on both paths. All
	// members share a class. Publish successors on a class change so the
	// dispatcher can recheck eligibility and deadlines before charging a turn.
	yieldSlot := false
	if primary.owner.background {
		head := s.queue.peek(s.slots.gpuAvailable())
		yieldSlot = head != nil && !head.request.owner.background
	} else if s.foregroundStreak > 0 {
		yieldSlot = s.backgroundDueLocked(s.slots.gpuAvailable()) != nil
	}
	var local *physicalTask
	published := false
	for i, e := range task.members {
		cause := err
		if cause == nil && memberErrors != nil {
			cause = memberErrors[i]
		}
		ready := e.request.owner.advanceLocked(e, elapsed, cause)
		if ready == nil {
			continue
		}
		// A follower can inherit the slot only when the primary has no work.
		if !yieldSlot && local == nil && s.slots.available(ready.gpu) &&
			(ready.owner == primary.owner || primary.owner.pendingLocked() == nil) {
			local = s.claimLocalLocked(ready)
		}
		if ready.first < len(ready.entries) {
			ready.enqueued = time.Now()
			s.queue.push(ready)
			published = true
		}
	}
	if published {
		s.observeDepth()
	}
	// A stage can still have unclaimed segments, or another branch may be
	// runnable. Reuse the dispatcher's claim path, including NQ matching.
	for !yieldSlot && local == nil {
		head := primary.owner.pendingLocked()
		if head == nil {
			break
		}
		// A canceled NQ member can invalidate the selection. Its entries
		// have been removed, so retry with the remaining work.
		local = s.reserveLocked(head)
	}
	// Retire the old claims after the handoff. Inline work never starts a
	// wait interval, even when the last worker switches stages.
	for _, e := range task.members {
		run := e.request.owner.run
		run.active--
		if run.active == 0 && run.remaining != 0 {
			run.waitingSince = time.Now()
		}
	}
	if local == nil {
		s.observeActive()
		s.changed.Signal()
		return nil, PollStop
	}
	if published {
		return local, PollRequestSchedule
	}
	if primary.gpu && !local.members[0].request.gpu {
		s.changed.Signal()
	}
	return local, PollContinue
}

// advanceLocked retires a single member of a possibly merged scan. Only the
// worker observing the last return may transfer this branch to the next stage.
func (h *SQHandle) advanceLocked(e *stageTask, elapsed time.Duration, err error) *stageRequest {
	r := e.request
	e.running = nil
	r.active--
	if h.run.err != nil {
		if r.active == 0 {
			h.retireLocked(r)
		}
		return nil
	}
	r.observation.ExecutionDuration += elapsed
	if err == nil {
		err = context.Cause(h.ctx)
	}
	if err != nil {
		h.terminateLocked(err)
		return nil
	}
	if r.active != 0 || r.first < len(r.entries) {
		return nil
	}

	// A merged follower may inherit the slot with other initial scans still
	// queued. Check its budget while cancellation can still retire the old
	// stage safely, before installing the unpublished successor.
	if r.successor != nil && !h.queueExpires.IsZero() {
		h.checkExpiredLocked(time.Now())
		if h.run.err != nil {
			return nil
		}
	}
	h.recordLocked(r)
	if next := r.successor; next != nil {
		next.owner, next.branch, next.release = h, r.branch, r.release
		h.stages[r.branch] = next
		return next
	}
	h.retireLocked(r)
	h.run.remaining--
	if h.run.remaining == 0 {
		h.finishLocked()
	}
	return nil
}

// Reserve before publishing so the dispatcher can never steal the local entry.
func (s *SQScheduler) claimLocalLocked(r *stageRequest) *physicalTask {
	s.acquireLocked(r)
	entry := r.entries[0]
	entry.queued = false
	r.first = 1
	task := &physicalTask{members: []*stageTask{entry}, ctx: r.owner.ctx, live: 1}
	task.claim(entry)
	s.metrics.TaskQueueWait.WithLabelValues(s.nodeLabel(), r.op, "dispatched").Observe(0)
	return task
}
