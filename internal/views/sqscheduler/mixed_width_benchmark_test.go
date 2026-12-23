package sqscheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// BenchmarkSQSchedulerMixedWidth measures how long a one-segment search
// waits for its first claim after both occupied slots become available.
// The wide search has two running scans and a variable number still queued.
// No-op callbacks isolate scheduler work from vector search and NQ merging.
func BenchmarkSQSchedulerMixedWidth(b *testing.B) {
	setExecutionSlots(b, "2")
	for _, tc := range []struct{ name, users string }{{"default", ""}, {"background", "batch"}} {
		for _, width := range []int{2, 8, 64, 512} {
			b.Run(fmt.Sprintf("%s/segments=%d", tc.name, width), func(b *testing.B) {
				temporaryConfig(b, &paramtable.Get().QueryViewCfg.BackgroundSearchUsers, tc.users)
				s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
				defer s.Close()
				var delay time.Duration
				var ahead int64
				for b.Loop() {
					wait, claims := mixedWidthRound(b, s, width)
					delay += wait
					ahead += int64(claims)
				}
				b.ReportMetric(float64(delay)/float64(b.N), "ns/first-claim")
				b.ReportMetric(float64(ahead)/float64(b.N), "scans/ahead")
			})
		}
	}
}

func mixedWidthRound(b *testing.B, s *SQScheduler, width int) (time.Duration, int) {
	begin := func(user string) *SQHandle {
		out, err := s.BeginSQ(b.Context(), SQInput[SQMeta]{Payload: SQMeta{Operation: "search", Username: user}})
		if err != nil {
			b.Fatal(err)
		}
		return out.Payload
	}
	wide := begin("batch")
	defer wide.Close()
	small := begin("interactive")
	defer small.Close()

	ready, release := make(chan struct{}, 2), make(chan struct{})
	scans := newStageRequest(wide.ctx, "search", width)
	scans.visit = func(ctx context.Context, i int) error {
		if i < 2 {
			ready <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		return nil
	}
	if err := wide.submit([]*stageRequest{scans}); err != nil {
		b.Fatal(err)
	}
	receive(b, ready)
	receive(b, ready)
	single := newStageRequest(small.ctx, "search", 1)
	single.visit = func(context.Context, int) error { return nil }
	if err := small.submit([]*stageRequest{single}); err != nil {
		b.Fatal(err)
	}
	start := time.Now()
	close(release)
	receive(b, small.run.done)
	receive(b, wide.run.done)
	if small.run.err != nil || wide.run.err != nil {
		b.Fatalf("small search: %v, wide search: %v", small.run.err, wide.run.err)
	}
	// Use actual claim times under scheduler.mu, not goroutine wakeup order.
	first := single.entries[0].started
	ahead := 0
	for _, e := range scans.entries[2:] {
		if e.started.Before(first) {
			ahead++
		}
	}
	return first.Sub(start), ahead
}
