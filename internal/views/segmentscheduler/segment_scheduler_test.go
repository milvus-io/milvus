package segmentscheduler

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func temporaryConfig(t *testing.T, item *paramtable.ParamItem, value string) {
	t.Helper()
	old := item.SwapTempValue(value)
	t.Cleanup(func() { item.SwapTempValue(old) })
}

func launchRead(s *SegmentSQScheduler, r *sqRequest) <-chan error {
	result := make(chan error, 1)
	go func() { result <- s.enqueue(r) }()
	return result
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for scheduler")
	}
	var v T
	return v
}

func awaitDepth(t *testing.T, s *SegmentSQScheduler, depth int) {
	t.Helper()
	require.Eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.queue.len() == depth }, 5*time.Second, time.Millisecond)
}

func blockingRead(ctx context.Context, op string, n int, entered chan<- int, release <-chan struct{}) *sqRequest {
	r := newSQRequest(ctx, op, n)
	r.run = func(ctx context.Context, dispatch segments.SegmentDispatch) error {
		return dispatch(ctx, n, func(ctx context.Context, i int) error {
			entered <- i
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
	}
	return r
}

func TestSegmentSQSharedPoolAndFIFO(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "2")
	temporaryConfig(t, &cfg.MaxUnsolvedQueueSize, "10")
	s := NewSegmentSQScheduler(701, metrics.QueryNodeSegmentScheduler)
	defer s.Close()
	release := make(chan struct{})
	wideStarted, smallStarted := make(chan int, 6), make(chan int, 1)
	wide := launchRead(s, blockingRead(t.Context(), "search", 5, wideStarted, release))
	initial := []int{receive(t, wideStarted), receive(t, wideStarted)}
	require.ElementsMatch(t, []int{0, 1}, initial)
	small := launchRead(s, blockingRead(t.Context(), "query", 1, smallStarted, release))
	awaitDepth(t, s, 4)
	for _, want := range []int{2, 3, 4} {
		release <- struct{}{}
		require.Equal(t, want, receive(t, wideStarted))
	}
	select {
	case <-smallStarted:
		t.Fatal("Query started while both slots were occupied")
	default:
	}
	release <- struct{}{}
	require.Zero(t, receive(t, smallStarted))
	close(release)
	require.NoError(t, receive(t, wide))
	require.NoError(t, receive(t, small))
}

func TestSegmentSQQueueExitsWhilePoolIsFull(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "1")
	temporaryConfig(t, &cfg.MaxUnsolvedQueueSize, "1")
	s := NewSegmentSQScheduler(702, metrics.QueryNodeSegmentScheduler)
	defer s.Close()
	release := make(chan struct{})
	started := make(chan int, 4)
	blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
	receive(t, started)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	queued := launchRead(s, blockingRead(ctx, "search", 3, started, release))
	awaitDepth(t, s, 3)
	require.ErrorIs(t, s.enqueue(blockingRead(t.Context(), "query", 2, started, release)), merr.ErrServiceTooManyRequests)
	cancel()
	require.ErrorIs(t, receive(t, queued), context.Canceled)
	awaitDepth(t, s, 0)
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.5")
	temporaryConfig(t, &cfg.MaxQueueWait, "25ms")
	require.ErrorIs(t, s.enqueue(blockingRead(t.Context(), "query", 3, started, release)), merr.ErrServiceTooManyRequests)
	awaitDepth(t, s, 0)
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0")
	expiring, stop := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer stop()
	require.ErrorIs(t, s.enqueue(blockingRead(expiring, "query", 2, started, release)), context.DeadlineExceeded)
	s.Close()
	require.True(t, viewerror.AsViewError(receive(t, blocker)).IsOnShutdown())
	require.True(t, viewerror.AsViewError(s.enqueue(newSQRequest(t.Context(), "query", 1))).IsOnShutdown())
}

func TestSegmentSQPartialExpiryAndFirstCause(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "50ms")
	s := NewSegmentSQScheduler(703, metrics.QueryNodeSegmentScheduler)
	defer s.Close()
	started := make(chan int, 2)
	r := launchRead(s, blockingRead(t.Context(), "search", 2, started, make(chan struct{})))
	receive(t, started)
	require.ErrorIs(t, receive(t, r), merr.ErrServiceTooManyRequests)
	cause := viewerror.NewViewInvalidated("replaced pinned view")
	for _, prepare := range []bool{true, false} {
		r := newSQRequest(t.Context(), "query", 3)
		r.run = func(ctx context.Context, dispatch segments.SegmentDispatch) error {
			if prepare {
				return cause
			}
			return dispatch(ctx, 3, func(context.Context, int) error { return cause })
		}
		require.Same(t, cause, s.enqueue(r))
	}
}

func TestSegmentSQBudgetAndGpuSlots(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.5")
	temporaryConfig(t, &cfg.MaxQueueWait, "0s")
	now := time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
	defer cancel()
	require.Equal(t, now.Add(500*time.Millisecond), queueDeadline(ctx, now))
	require.True(t, queueDeadline(context.Background(), now).IsZero())
	temporaryConfig(t, &cfg.MaxGpuReadConcurrency, "1")
	temporaryConfig(t, &cfg.MaxReadConcurrency, "2")
	var pool segmentExecutionPool
	pool.acquire(true)
	require.False(t, pool.available(true))
	require.True(t, pool.available(false))
	pool.release(true)
	require.True(t, pool.available(true))
}

func TestSegmentSQContinuationUsesSharedFIFO(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "1")
	temporaryConfig(t, &cfg.MaxUnsolvedQueueSize, "1")
	s := NewSegmentSQScheduler(704, metrics.QueryNodeSegmentScheduler)
	defer s.Close()
	scanned := make(chan struct{})
	nextStage := make(chan struct{})
	r := newSQRequest(t.Context(), "query", 1)
	post := make(chan int, 2)
	r.run = func(ctx context.Context, dispatch segments.SegmentDispatch) error {
		if err := dispatch(ctx, 1, func(context.Context, int) error { return nil }); err != nil {
			return err
		}
		close(scanned)
		<-nextStage
		return segments.SegmentContinuation(ctx)(ctx, 2, func(_ context.Context, i int) error { post <- i; return nil })
	}
	a := launchRead(s, r)
	receive(t, scanned)
	started := make(chan int, 2)
	release := make(chan struct{})
	b := launchRead(s, blockingRead(t.Context(), "search", 2, started, release))
	receive(t, started)
	close(nextStage)
	awaitDepth(t, s, 3)
	close(release)
	require.NoError(t, receive(t, b))
	require.NoError(t, receive(t, a))
	require.Equal(t, 0, receive(t, post))
	require.Equal(t, 1, receive(t, post))
}

// Only the test policy changes the primary selection order. Capacity,
// cleanup and physical execution still belong to the same scheduler.
type newestFirstQueue struct{ fifoPendingQueue }

func (q *newestFirstQueue) peek() *SegmentSQTask {
	if e := q.order.Back(); e != nil {
		return e.Value.(*SegmentSQTask)
	}
	return nil
}

func TestSegmentSQReplaceQueuePolicy(t *testing.T) {
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxReadConcurrency, "1")
	for _, test := range []struct {
		name   string
		policy pendingQueue
		want   []string
	}{
		{"fifo", &fifoPendingQueue{}, []string{"A0", "A1", "A2", "B0"}},
		{"newest first", &newestFirstQueue{}, []string{"B0", "A2", "A1", "A0"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newSegmentSQScheduler(0, test.policy, metrics.QueryNodeSegmentScheduler)
			defer s.Close()
			started := make(chan int, 1)
			release := make(chan struct{})
			blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
			receive(t, started)
			order := make(chan string, 4)
			newRead := func(name string, n int) *sqRequest {
				r := newSQRequest(t.Context(), "query", n)
				r.run = func(ctx context.Context, d segments.SegmentDispatch) error {
					return d(ctx, n, func(_ context.Context, i int) error { order <- name + strconv.Itoa(i); return nil })
				}
				return r
			}
			a := launchRead(s, newRead("A", 3))
			awaitDepth(t, s, 3)
			b := launchRead(s, newRead("B", 1))
			awaitDepth(t, s, 4)
			close(release)
			for _, want := range test.want {
				require.Equal(t, want, receive(t, order))
			}
			for _, read := range []<-chan error{blocker, a, b} {
				require.NoError(t, receive(t, read))
			}
		})
	}
}

func TestSegmentSQReportsQueueAndExecutionSeparately(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	s := NewSegmentSQScheduler(706, metrics.QueryNodeSegmentScheduler)
	defer s.Close()
	wait := metrics.QueryNodeSegmentScheduler.SegmentQueueWait.WithLabelValues("706", "search", "dispatched").(prometheus.Metric)
	execution := metrics.QueryNodeSegmentScheduler.SegmentExecution.WithLabelValues("706", "search").(prometheus.Metric)
	count := func(m prometheus.Metric) uint64 {
		var point dto.Metric
		require.NoError(t, m.Write(&point))
		return point.GetHistogram().GetSampleCount()
	}
	beforeWait, beforeExecution := count(wait), count(execution)
	release := make(chan struct{})
	close(release)
	require.NoError(t, s.enqueue(blockingRead(t.Context(), "search", 3, make(chan int, 3), release)))
	require.Equal(t, beforeWait+3, count(wait))
	require.Equal(t, beforeExecution+3, count(execution))
	for _, gauge := range []*prometheus.GaugeVec{metrics.QueryNodeSegmentScheduler.PendingSegments, metrics.QueryNodeSegmentScheduler.ActiveSegments, metrics.QueryNodeSegmentScheduler.ResidentRequests} {
		var point dto.Metric
		require.NoError(t, gauge.WithLabelValues("706").Write(&point))
		require.Zero(t, point.GetGauge().GetValue())
	}
	families, err := registry.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families)
}
