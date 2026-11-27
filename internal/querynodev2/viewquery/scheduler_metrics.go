package viewquery

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *SegmentSQScheduler) observeDepth() {
	metrics.QueryNodeViewPendingSegments.WithLabelValues(s.nodeLabel()).Set(float64(s.queue.len()))
	metrics.QueryNodeViewResidentRequests.WithLabelValues(s.nodeLabel()).Set(float64(len(s.requests)))
}

func (s *SegmentSQScheduler) observeActive() {
	metrics.QueryNodeViewActiveSegments.WithLabelValues(s.nodeLabel()).Set(float64(s.pool.active))
}

func (s *SegmentSQScheduler) observeExit(r *sqRequest, count int, outcome string) {
	if count == 0 {
		return
	}
	wait := time.Since(r.enqueued)
	if r.maxWait == 0 {
		trace.SpanFromContext(r.ctx).AddEvent("QueryView first segment queue exit", trace.WithAttributes(attribute.Float64("wait_ms", float64(wait)/float64(time.Millisecond)), attribute.String("outcome", outcome)))
	}
	r.maxWait = wait
	h := metrics.QueryNodeViewSegmentQueueWait.WithLabelValues(s.nodeLabel(), r.op, outcome)
	for range count {
		h.Observe(float64(wait) / float64(time.Millisecond))
	}
}

func (s *SegmentSQScheduler) observeCompletion(r *sqRequest) {
	metrics.QueryNodeViewResidentRequests.WithLabelValues(s.nodeLabel()).Set(float64(len(s.requests)))
	metrics.QueryNodeViewRequestQueueWait.WithLabelValues(s.nodeLabel(), r.op).Observe(float64(r.maxWait) / float64(time.Millisecond))
}

func (s *SegmentSQScheduler) observeExecution(op string, start time.Time) {
	metrics.QueryNodeViewSegmentExecution.WithLabelValues(s.nodeLabel(), op).Observe(float64(time.Since(start)) / float64(time.Millisecond))
}

func queueOutcome(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, merr.ErrServiceTooManyRequests):
		return "budget_exhausted"
	default:
		return "shutdown"
	}
}
