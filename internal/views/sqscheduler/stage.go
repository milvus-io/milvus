package sqscheduler

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The handle owns one current stage per branch. Workers share the stage
// barrier but each visit owns a separate input and output position.
type stageRequest struct {
	queuePosition
	owner       *SQHandle
	branch      int
	ctx         context.Context
	op          string
	gpu         bool
	search      *scheduledSearch
	entries     []*stageTask
	active      int
	visit       func(context.Context, int) error
	completed   atomic.Int64
	next        func() (*stageRequest, error)
	successor   *stageRequest
	release     func()
	enqueued    time.Time
	maxWait     time.Duration
	observation SQObservation
}

func submitExecution[T any](h *SQHandle, requests []*stageRequest, result func() T) (*Future[T], error) {
	if err := h.submit(requests); err != nil {
		return nil, err
	}
	return &Future[T]{execution: h.run, result: result}, nil
}

// Publish all branches together. Only Poll can install their successors.
func (h *SQHandle) submit(requests []*stageRequest) error {
	s := h.scheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := context.Cause(h.ctx); err != nil {
		return err
	}
	if h.run != nil || len(requests) == 0 {
		return invalidStage()
	}
	now := time.Now()
	if deadline, ok := h.ctx.Deadline(); ok && !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	expires := queueDeadline(h.admissionDeadline, now)
	// A mixed handle can start on a CPU slot even when the GPU is full.
	var admission *admissionQueue
	totalPending := 0
	for _, r := range requests {
		totalPending += len(r.entries)
		if len(r.entries) == 0 {
			continue
		}
		if !r.gpu {
			admission = &s.cpuAdmission
		} else if admission == nil {
			admission = &s.gpuAdmission
		}
	}
	if admission != nil {
		if err := admission.admit(h, now, expires); err != nil {
			return err
		}
	}
	s.sequence++
	h.rank = s.sequence
	h.initialPending = totalPending
	h.narrow = totalPending <= s.slots.capacity()
	h.started = false
	h.run = &handleExecution{done: make(chan struct{}), remaining: len(requests)}
	h.run.stopCancel = context.AfterFunc(h.ctx, h.notify)
	h.stages = make([]*stageRequest, len(requests))
	for i, r := range requests {
		r.owner, r.branch, r.enqueued = h, i, now
		if len(r.entries) == 0 {
			h.retireLocked(r)
			h.run.remaining--
			continue
		}
		h.stages[i] = r
		s.queue.push(r)
	}
	if h.run.remaining == 0 {
		h.finishLocked()
		return nil
	}
	h.run.waitingSince = now
	if !expires.IsZero() {
		h.queueExpires = expires
		h.queueTimer = time.AfterFunc(time.Until(expires), h.notify)
	}
	s.observeDepth()
	s.changed.Signal()
	return nil
}

func (r *stageRequest) then(next func() *stageRequest) {
	r.next = func() (*stageRequest, error) { return next(), nil }
}

// The last successful visitor builds successors outside scheduler.mu.
// Publication waits until all visitors have reported back under the lock.
func (r *stageRequest) prepareSuccessor() error {
	if r.next != nil && r.completed.Add(1) == int64(len(r.entries)) {
		var err error
		r.successor, err = r.next()
		return err
	}
	return nil
}

func invalidStage() error { return merr.WrapErrServiceInternalMsg("invalid query stage input") }
