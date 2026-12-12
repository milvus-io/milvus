package sqscheduler

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *SQScheduler) observeDepth() {
	s.metrics.PendingTasks.WithLabelValues(s.nodeLabel()).Set(float64(s.queue.len()))
}

func (s *SQScheduler) observeHandles() {
	s.metrics.OpenHandles.WithLabelValues(s.nodeLabel()).Set(float64(len(s.handles)))
}

func (s *SQScheduler) observeActive() {
	s.metrics.ActiveSlots.WithLabelValues(s.nodeLabel()).Set(float64(s.slots.active))
}

func (s *SQScheduler) observeExit(r *stageRequest, count int, outcome string) {
	if count == 0 {
		return
	}
	wait := time.Since(r.enqueued)
	r.observation.QueueDuration += time.Duration(count) * wait
	if r.maxWait == 0 {
		trace.SpanFromContext(r.ctx).AddEvent("QueryView first segment queue exit", trace.WithAttributes(attribute.Float64("wait_ms", float64(wait)/float64(time.Millisecond)), attribute.String("outcome", outcome)))
	}
	r.maxWait = wait
	h := s.metrics.TaskQueueWait.WithLabelValues(s.nodeLabel(), r.op, outcome)
	for range count {
		h.Observe(float64(wait) / float64(time.Millisecond))
	}
}

func (s *SQScheduler) observeCompletion(r *stageRequest) {
	s.metrics.StageQueueWait.WithLabelValues(s.nodeLabel(), r.op).Observe(float64(r.maxWait) / float64(time.Millisecond))
}

func (s *SQScheduler) observeExecution(op string, start time.Time) {
	s.metrics.TaskExecution.WithLabelValues(s.nodeLabel(), op).Observe(float64(time.Since(start)) / float64(time.Millisecond))
}

func queueOutcome(err error) string {
	switch {
	case viewerror.AsViewError(err).IsOnShutdown():
		return "shutdown"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, merr.ErrServiceTooManyRequests):
		return "budget_exhausted"
	default:
		return "failed"
	}
}

// ObserveAdmissionRejection records the Framework's decision before an SQHandle exists.
func (s *SQScheduler) ObserveAdmissionRejection() {
	s.metrics.Rejections.WithLabelValues(s.nodeLabel(), "admission_limit").Inc()
}

func (s *SQScheduler) observeDispatch(gpu bool, reason string) {
	resource := "cpu"
	if gpu {
		resource = "gpu"
	}
	s.metrics.Dispatch.WithLabelValues(s.nodeLabel(), resource, reason).Inc()
}

func (s *SQScheduler) observeFirstDispatch(h *SQHandle, now time.Time, outcome string) {
	s.metrics.FirstDispatch.WithLabelValues(s.nodeLabel(), outcome).Observe(float64(now.Sub(h.enqueued)) / float64(time.Millisecond))
}

func (h *SQHandle) endStall(now time.Time) {
	if !h.stallSince.IsZero() {
		h.stall += now.Sub(h.stallSince)
		h.stallSince = time.Time{}
	}
}

func (s *SQScheduler) observeHandleEnd(h *SQHandle, err error) {
	if h.enqueued.IsZero() {
		return
	}
	now := time.Now()
	if h.started {
		h.endStall(now)
		s.metrics.HandleStall.WithLabelValues(s.nodeLabel()).Observe(float64(h.stall) / float64(time.Millisecond))
	} else {
		outcome := queueOutcome(err)
		// The legacy task outcome groups all TooManyRequests errors together.
		if outcome == "budget_exhausted" && !h.budgetExhausted {
			outcome = "failed"
		}
		s.observeFirstDispatch(h, now, outcome)
	}
	h.enqueued = time.Time{}
}

// SchedulerSnapshot scans started handles only at scrape time. The collector
// publishes the copied values after we release the dispatch lock.
func (s *SQScheduler) SchedulerSnapshot() metrics.SQSchedulerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := executionLimit()
	snap := metrics.SQSchedulerSnapshot{
		NodeID: s.nodeLabel(), TotalLimit: total, GPULimit: min(total, gpuLimit()), GPUActive: s.slots.gpuActive,
	}
	for i := range snap.Waiting {
		snap.Waiting[i], snap.Started[i] = s.queue.ready(i)
	}
	now := time.Now()
	for h := range s.started {
		if h.stallSince.IsZero() {
			continue
		}
		for i := range h.lanes {
			if h.lanes[i].stages.Len() > 0 {
				snap.OldestStallSeconds[i] = max(snap.OldestStallSeconds[i], now.Sub(h.stallSince).Seconds())
			}
		}
	}
	return snap
}
