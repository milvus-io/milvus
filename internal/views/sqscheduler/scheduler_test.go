package sqscheduler

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func temporaryConfig(t *testing.T, item *paramtable.ParamItem, value string) {
	t.Helper()
	old := item.SwapTempValue(value)
	t.Cleanup(func() { item.SwapTempValue(old) })
}

func setExecutionSlots(t *testing.T, slots string) {
	t.Helper()
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.CGOPoolSizeRatio, "1")
	temporaryConfig(t, &cfg.MaxReadConcurrency, slots)
}

func launchRead(s *SQScheduler, r *stageRequest) <-chan error {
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

func awaitDepth(t *testing.T, s *SQScheduler, depth int) {
	t.Helper()
	require.Eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.queue.len() == depth }, 5*time.Second, time.Millisecond)
}

func blockingRead(ctx context.Context, op string, n int, entered chan<- int, release <-chan struct{}) *stageRequest {
	r := newStageRequest(ctx, op, n)
	r.visit = func(ctx context.Context, i int) error {
		entered <- i
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}

	return r
}

func TestSQSchedulerExecutionCapacity(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxReadConcurrency, "3")
	for _, tc := range []struct {
		ratio string
		slots int
	}{{"2", 6}, {"1.25", 4}, {"0", 1}} {
		t.Run(tc.ratio, func(t *testing.T) {
			temporaryConfig(t, &cfg.CGOPoolSizeRatio, tc.ratio)
			pool := executionSlots{active: tc.slots - 1}
			require.True(t, pool.available(false))
			pool.acquire(false)
			require.False(t, pool.available(false))
		})
	}
}

func TestSQSchedulerResizeWhileRunning(t *testing.T) {
	pt := paramtable.Get()
	key := pt.QueryNodeCfg.CGOPoolSizeRatio.Key
	readKey := pt.QueryNodeCfg.MaxReadConcurrency.Key
	require.NoError(t, pt.Save(readKey, "0.0001"))
	require.NoError(t, pt.Save(key, "1"))
	t.Cleanup(func() {
		require.NoError(t, pt.Reset(key))
		require.NoError(t, pt.Reset(readKey))
	})
	s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer s.Close()
	// Two roles in a standalone process can be created before either has a node ID.
	other := NewSQScheduler(0, metrics.StreamingNodeSQScheduler)
	other.Close()

	release := make(chan struct{}, 4)
	started := make(chan int, 4)
	work := launchRead(s, blockingRead(t.Context(), "query", 4, started, release))
	require.Equal(t, 0, receive(t, started))
	awaitDepth(t, s, 3)
	ratio := strconv.FormatFloat(2.5/float64(hardware.GetCPUNum()), 'g', -1, 64)
	require.NoError(t, pt.Save(readKey, ratio))
	require.Equal(t, 1, receive(t, started)) // No completion or new submission to wake dispatch.

	require.NoError(t, pt.Save(key, "0.0001"))
	release <- struct{}{}
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.slots.active == 1 && s.queue.len() == 2
	}, time.Second, time.Millisecond)
	for _, next := range []int{2, 3} {
		release <- struct{}{}
		require.Equal(t, next, receive(t, started))
	}
	release <- struct{}{}
	require.NoError(t, receive(t, work))
}

func TestSQSchedulerSharedPoolAndFIFO(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "2")
	temporaryConfig(t, &cfg.MaxUnsolvedQueueSize, "10")
	s := NewSQScheduler(701, metrics.QueryNodeSQScheduler)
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

func TestSQSchedulerQueueExitsWhilePoolIsFull(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxUnsolvedQueueSize, "1")
	s := NewSQScheduler(702, metrics.QueryNodeSQScheduler)
	defer s.Close()
	release := make(chan struct{})
	started := make(chan int, 4)
	blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
	receive(t, started)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	queued := launchRead(s, blockingRead(ctx, "search", 3, started, release))
	awaitDepth(t, s, 3)
	other := launchRead(s, blockingRead(ctx, "query", 2, started, release))
	awaitDepth(t, s, 5)
	cancel()
	require.ErrorIs(t, receive(t, other), context.Canceled)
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
	require.True(t, viewerror.AsViewError(s.enqueue(newStageRequest(t.Context(), "query", 1))).IsOnShutdown())
}

func TestSQSchedulerPartialExpiryAndFirstCause(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "50ms")
	s := NewSQScheduler(703, metrics.QueryNodeSQScheduler)
	defer s.Close()
	h, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer h.Payload.Close()
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	started := make(chan int, 16)
	wide := blockingRead(h.Payload.ctx, "search", 16, started, release)
	sibling := blockingRead(h.Payload.ctx, "search", 2, make(chan int, 2), closedGate())
	err = h.Payload.submit([]*stageRequest{wide, sibling})
	require.NoError(t, err)
	require.Zero(t, receive(t, started))

	// The later handle expires while the wide primary still owns the slot.
	queued := blockingRead(t.Context(), "query", 1, make(chan int, 1), closedGate())
	require.ErrorIs(t, s.enqueue(queued), merr.ErrServiceTooManyRequests)
	unblock()
	receive(t, h.Payload.run.done)
	require.NoError(t, h.Payload.run.err)
	require.Len(t, started, 15)
	cause := viewerror.NewViewInvalidated("replaced pinned view")
	r2 := newStageRequest(t.Context(), "query", 3)
	r2.visit = func(context.Context, int) error { return cause }
	require.Same(t, cause, s.enqueue(r2))
}

func TestSQSchedulerQueueOutcome(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	s := NewSQScheduler(721, metrics.QueryNodeSQScheduler)
	defer s.Close()
	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	block := launchRead(s, blockingRead(t.Context(), "query", 1, entered, gate))
	receive(t, entered)

	for _, tc := range []struct {
		outcome string
		cause   error
	}{
		{"budget_exhausted", nil},
		{"shutdown", viewerror.NewOnShutdownError("worker stopped")},
		{"canceled", context.Canceled},
		{"deadline", context.DeadlineExceeded},
		{"failed", viewerror.NewViewInvalidated("view replaced")},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			wait := "1h"
			if tc.cause == nil {
				wait = "50ms"
			}
			temporaryConfig(t, &cfg.MaxQueueWait, wait)
			count := func() uint64 {
				var sample dto.Metric
				hist := s.metrics.TaskQueueWait.WithLabelValues(s.nodeLabel(), "search", tc.outcome)
				require.NoError(t, hist.(prometheus.Metric).Write(&sample))
				return sample.GetHistogram().GetSampleCount()
			}
			before := count()
			begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
			require.NoError(t, err)
			h := begin.Payload
			defer h.Close()
			// The first stage finishes at admission. The two queued siblings
			// must both receive the handle's expiry notification and cause.
			err = h.submit([]*stageRequest{
				newStageRequest(h.ctx, "search", 0),
				newStageRequest(h.ctx, "search", 1),
				newStageRequest(h.ctx, "search", 2),
			})
			require.NoError(t, err)

			want := tc.cause
			if want == nil {
				want = merr.ErrServiceTooManyRequests
			} else {
				h.Fail(want)
			}
			receive(t, h.run.done)
			require.ErrorIs(t, h.run.err, want)
			require.Equal(t, before+3, count())
		})
	}
	s.Close()
	require.True(t, viewerror.AsViewError(receive(t, block)).IsOnShutdown())
}

func TestSQSchedulerBudgetAndGpuSlots(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.5")
	temporaryConfig(t, &cfg.MaxQueueWait, "0s")
	now := time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(time.Second))
	defer cancel()
	require.Equal(t, now.Add(500*time.Millisecond), queueDeadline(ctx, now))
	require.True(t, queueDeadline(context.Background(), now).IsZero())
	temporaryConfig(t, &cfg.MaxGpuReadConcurrency, "1")
	setExecutionSlots(t, "2")
	var pool executionSlots
	pool.acquire(true)
	require.False(t, pool.available(true))
	require.True(t, pool.available(false))
	pool.release(true)
	require.True(t, pool.available(true))
}

func TestSQSchedulerHandleDispatch(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(704, metrics.QueryNodeSQScheduler)
	defer s.Close()
	begin := func() *SQHandle {
		h, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
		require.NoError(t, err)
		return h.Payload
	}
	b, a := begin(), begin()
	defer b.Close()
	defer a.Close()
	// A is the first handle to submit work, although B began first.
	started, release := make(chan int, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	first := blockingRead(a.ctx, "search", 1, started, release)
	fetchStarted := make(chan int, 2)
	fetch := blockingRead(a.ctx, "fetch_fields", 2, fetchStarted, closedGate())
	first.then(func() *stageRequest { return fetch })
	require.NoError(t, a.submit([]*stageRequest{first}))
	receive(t, started)
	wide := blockingRead(b.ctx, "query", 2, make(chan int, 2), closedGate())
	require.NoError(t, b.submit([]*stageRequest{wide}))
	require.Less(t, a.rank, b.rank)
	unblock()
	receive(t, b.run.done)
	require.Len(t, fetchStarted, 2)
	require.Equal(t, 0, <-fetchStarted)
	require.Equal(t, 1, <-fetchStarted)
	receive(t, a.run.done)
	require.Same(t, a, fetch.owner)
}

func closedGate() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// Substitute stage selection while retaining segment order inside each stage.
type newestFirstQueue struct{ *handlePendingQueue }

func (q *newestFirstQueue) push(r *stageRequest) {
	r.owner.rank = ^r.owner.rank
	q.handlePendingQueue.push(r)
}

func TestSQSchedulerReplaceQueuePolicy(t *testing.T) {
	setExecutionSlots(t, "1")
	for _, test := range []struct {
		name   string
		policy pendingQueue
		want   []string
	}{
		{"handle FIFO", newHandlePendingQueue(), []string{"A0", "A1", "A2", "B0"}},
		{"newest first", &newestFirstQueue{newHandlePendingQueue()}, []string{"B0", "A0", "A1", "A2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newSQScheduler(0, test.policy, metrics.QueryNodeSQScheduler)
			defer s.Close()
			started := make(chan int, 1)
			release := make(chan struct{})
			blocker := launchRead(s, blockingRead(t.Context(), "query", 1, started, release))
			receive(t, started)
			order := make(chan string, 4)
			newRead := func(name string, n int) *stageRequest {
				r := newStageRequest(t.Context(), "query", n)
				r.visit = func(ctx context.Context, i int) error { order <- name + strconv.Itoa(i); return nil }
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

func TestSQSchedulerReportsQueueAndExecutionSeparately(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics.RegisterQueryNode(registry)
	s := NewSQScheduler(706, metrics.QueryNodeSQScheduler)
	defer s.Close()
	wait := metrics.QueryNodeSQScheduler.TaskQueueWait.WithLabelValues("706", "search", "dispatched").(prometheus.Metric)
	execution := metrics.QueryNodeSQScheduler.TaskExecution.WithLabelValues("706", "search").(prometheus.Metric)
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
	for _, gauge := range []*prometheus.GaugeVec{metrics.QueryNodeSQScheduler.PendingTasks, metrics.QueryNodeSQScheduler.ActiveSlots, metrics.QueryNodeSQScheduler.OpenHandles} {
		var point dto.Metric
		require.NoError(t, gauge.WithLabelValues("706").Write(&point))
		require.Zero(t, point.GetGauge().GetValue())
	}
	families, err := registry.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families)
}

func TestStageObservationAndHandleClose(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(710, metrics.QueryNodeSQScheduler)
	defer s.Close()
	begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{Payload: SQMeta{Operation: "query"}})
	require.NoError(t, err)
	require.Zero(t, begin.Observation)
	h := begin.Payload
	defer h.Close()
	entered := make(chan int, 1)
	gate := make(chan struct{})
	blocker := launchRead(s, blockingRead(t.Context(), "query", 1, entered, gate))
	receive(t, entered)
	r := blockingRead(h.ctx, "fetch_fields", 3, make(chan int, 3), closedGate())
	f, err := submitExecution(h, []*stageRequest{r}, func() int { return 0 })
	require.NoError(t, err)
	awaitDepth(t, s, 3)
	h.Close()
	out, err := f.Await()
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, out.Observation.QueueDuration)
	require.Zero(t, out.Observation.ExecutionDuration)
	awaitDepth(t, s, 0)
	close(gate)
	require.NoError(t, receive(t, blocker))
	next, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer next.Payload.Close()
	r = blockingRead(next.Payload.ctx, "query_reduce", 2, make(chan int, 2), closedGate())
	finished, err := submitExecution(next.Payload, []*stageRequest{r}, func() int { return 17 })
	require.NoError(t, err)
	out2, err := finished.Await()
	require.NoError(t, err)
	require.Equal(t, 17, out2.Payload)
	require.Positive(t, out2.Observation.ExecutionDuration)
	again, err := finished.Await()
	require.NoError(t, err)
	require.Equal(t, out2, again)
	next.Payload.Close()
	s.Close()
	_, err = s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func (s *SQScheduler) enqueue(r *stageRequest) error {
	begin, err := s.BeginSQ(r.ctx, SQInput[SQMeta]{})
	if err != nil {
		return err
	}
	h := begin.Payload
	defer h.Close()
	r.ctx = h.ctx
	if err := h.submit([]*stageRequest{r}); err != nil {
		return err
	}
	<-h.run.done
	return h.run.err
}

func TestClosedSQHandleRejectsUnacceptedStages(t *testing.T) {
	s := NewSQScheduler(713, metrics.QueryNodeSQScheduler)
	defer s.Close()
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := viewerror.NewViewInvalidated("read invalidated")
	cancel(cause)
	_, err := s.BeginSQ(ctx, SQInput[SQMeta]{})
	require.Same(t, cause, err)
	handle, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	h := handle.Payload
	_, err = h.SubmitQuerySegments(SQInput[QuerySegmentsInput]{})
	require.ErrorContains(t, err, "invalid query stage input")
	firstCause := err
	_, err = h.SubmitSearches([]SearchSegmentsInput{{}}, false)
	require.ErrorContains(t, err, "invalid query stage input")
	h.Close()
	_, err = h.SubmitQuerySegments(SQInput[QuerySegmentsInput]{})
	require.Same(t, firstCause, err)
}

func TestSQSchedulerFullGPUStillDispatchesCPU(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	key := cfg.MaxGpuReadConcurrency.Key
	pt := paramtable.Get()
	require.NoError(t, pt.Save(key, "1"))
	t.Cleanup(func() { require.NoError(t, pt.Reset(key)) })
	setExecutionSlots(t, "2")
	s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer s.Close()
	started := make(chan int, 2)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	gpu := blockingRead(t.Context(), "search", 2, started, release)
	gpu.gpu = true
	done := launchRead(s, gpu)
	require.Zero(t, receive(t, started))
	cpu := blockingRead(t.Context(), "query", 1, make(chan int, 1), closedGate())
	require.NoError(t, receive(t, launchRead(s, cpu)))
	require.Empty(t, started)
	require.NoError(t, pt.Save(key, "2"))
	require.Equal(t, 1, receive(t, started))
	unblock()
	require.NoError(t, receive(t, done))
}

func TestSQShutdownWaitsForHandleOwner(t *testing.T) {
	s := NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	h := begin.Payload
	defer h.Close()
	released := make(chan struct{})
	r := blockingRead(h.ctx, "query", 1, make(chan int, 1), closedGate())
	r.release = func() { close(released) }
	require.NoError(t, h.submit([]*stageRequest{r}))
	receive(t, h.run.done)
	stopped := make(chan struct{})
	go func() { s.Close(); close(stopped) }()
	receive(t, h.Context().Done())
	require.True(t, viewerror.AsViewError(context.Cause(h.Context())).IsOnShutdown())
	select {
	case <-stopped:
		t.Fatal("scheduler stopped while the RPC owned the handle")
	case <-released:
		t.Fatal("scheduler released an RPC-owned resource")
	case <-time.After(50 * time.Millisecond):
	}
	h.Close()
	receive(t, released)
	receive(t, stopped)
}
