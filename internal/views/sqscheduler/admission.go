package sqscheduler

import (
	"container/list"
	"context"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Only handles waiting for their first claim contribute to admission pressure.
// The dispatch heap also contains running handles with parallel work, so its
// head cannot measure this wait. All access is under scheduler.mu.
type admissionQueue struct {
	waiting list.List // *SQHandle in submission order
	samples []waitSample
	first   int
}

type waitSample struct {
	at   time.Time
	wait time.Duration
}

// Narrow requests can pass wide ones, so their first-claim waits must be
// tracked independently even when they use the same resource.
func (s *SQScheduler) admissionFor(narrow, gpuOnly bool) *admissionQueue {
	switch {
	case narrow && gpuOnly:
		return &s.narrowGPUAdmission
	case narrow:
		return &s.narrowCPUAdmission
	case gpuOnly:
		return &s.wideGPUAdmission
	default:
		return &s.wideCPUAdmission
	}
}

func sustainWindow() time.Duration {
	return max(0, paramtable.Get().QueryNodeCfg.QueueWaitSustainWindow.GetAsDurationByParse())
}

// Maintain the trailing minimum in amortized O(1). Each sample is appended
// once, and leaves either on expiry or when a newer, shorter wait replaces it.
func (q *admissionQueue) evict(now time.Time, window time.Duration) {
	cutoff := now.Add(-window)
	for q.first < len(q.samples) && !q.samples[q.first].at.After(cutoff) {
		q.first++
	}
	if q.first == len(q.samples) {
		q.samples = q.samples[:0]
		q.first = 0
	} else if q.first >= 64 && q.first*2 >= len(q.samples) {
		n := copy(q.samples, q.samples[q.first:])
		q.samples = q.samples[:n]
		q.first = 0
	}
}

func (q *admissionQueue) record(now time.Time, wait time.Duration) {
	window := sustainWindow()
	q.evict(now, window)
	if window == 0 {
		return
	}
	for len(q.samples) > q.first && q.samples[len(q.samples)-1].wait >= wait {
		q.samples = q.samples[:len(q.samples)-1]
	}
	q.samples = append(q.samples, waitSample{now, wait})
}

func (q *admissionQueue) admit(h *SQHandle, now, expires time.Time) error {
	if front := q.waiting.Front(); front == nil {
		// An idle queue starts a new burst with a zero-wait observation.
		q.record(now, 0)
	} else if !expires.IsZero() {
		window := sustainWindow()
		q.evict(now, window)
		wait := now.Sub(front.Value.(*SQHandle).run.waitingSince)
		if q.first < len(q.samples) {
			wait = min(wait, q.samples[q.first].wait)
		}
		if budget := expires.Sub(now); wait > budget/2 {
			return merr.Wrapf(merr.ErrServiceTooManyRequests,
				"QueryView sustained queue wait %s over %s exceeds half of budget %s", wait, window, budget)
		}
	}
	h.admission = q
	h.waiter = q.waiting.PushBack(h)
	return nil
}

// CleanupQueued is called when Framework RPC admission is full. Only the
// returning RPC releases its admission slot, even after early termination.
func (s *SQScheduler) CleanupQueued() {
	cfg := &paramtable.Get().QueryNodeCfg
	interval := cfg.SchedulePolicyTaskCleanupInterval.GetAsDurationByParse()
	// Keep throttled RPCs off the dispatch lock. Recheck under the lock
	// because another caller may have completed a scan in the meantime.
	recent := func(now time.Time) bool {
		last := s.lastCleanup.Load()
		return interval > 0 && last != nil && now.Sub(*last) < interval
	}
	if recent(time.Now()) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if recent(now) {
		return
	}
	s.lastCleanup.Store(&now)
	cutoff := now.Add(max(0, cfg.SchedulePolicyTaskDeadlineAdvance.GetAsDurationByParse()))
	for _, q := range []*admissionQueue{
		&s.narrowCPUAdmission, &s.narrowGPUAdmission,
		&s.wideCPUAdmission, &s.wideGPUAdmission,
	} {
		for e := q.waiting.Front(); e != nil; {
			h := e.Value.(*SQHandle)
			e = e.Next()
			// Preserve the actual cause if a queue timer is already due.
			h.checkExpiredLocked(now)
			if h.admission == nil {
				continue
			}
			if deadline, ok := h.ctx.Deadline(); ok && !deadline.After(cutoff) {
				h.terminateLocked(context.DeadlineExceeded)
			}
		}
	}
}
