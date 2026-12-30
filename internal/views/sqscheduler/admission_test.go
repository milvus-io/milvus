package sqscheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSQAdmissionWindow(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")
	start := time.Now()
	var q admissionQueue
	head := &SQHandle{run: &handleExecution{waitingSince: start}}
	require.NoError(t, q.admit(head, start, time.Time{}))
	try := func(age, budget time.Duration) error {
		h := &SQHandle{}
		now := start.Add(age)
		err := q.admit(h, now, now.Add(budget))
		if err == nil {
			h.leaveAdmission()
		}
		return err
	}
	// The empty-queue sample protects a short burst. At 100 ms that sample
	// expires, leaving only the head when dispatch has stalled.
	require.NoError(t, try(90*time.Millisecond, 100*time.Millisecond))
	require.NoError(t, try(100*time.Millisecond, 200*time.Millisecond))
	require.ErrorIs(t, try(100*time.Millisecond, 199*time.Millisecond), merr.ErrServiceTooManyRequests)
	q.record(start.Add(110*time.Millisecond), 75*time.Millisecond)
	q.record(start.Add(120*time.Millisecond), 12*time.Millisecond)
	q.record(start.Add(130*time.Millisecond), 60*time.Millisecond)
	require.NoError(t, try(219*time.Millisecond, 100*time.Millisecond))
	require.ErrorIs(t, try(220*time.Millisecond, 100*time.Millisecond), merr.ErrServiceTooManyRequests)
	// A new head limits the estimate even with a high historical minimum.
	head.run.waitingSince = start.Add(215 * time.Millisecond)
	require.NoError(t, try(225*time.Millisecond, 50*time.Millisecond))
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")
	require.ErrorIs(t, try(250*time.Millisecond, 60*time.Millisecond), merr.ErrServiceTooManyRequests)
	head.leaveAdmission()
	require.NoError(t, try(time.Second, time.Millisecond))
	require.Empty(t, q.samples)
}

func TestSQAdmissionWindowTracksMinimum(t *testing.T) {
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.QueueWaitSustainWindow, "100ms")
	var q admissionQueue
	now := time.Now()
	for i := range 500 {
		q.record(now.Add(time.Duration(i)*time.Millisecond), time.Duration(i)*time.Microsecond)
		require.Equal(t, time.Duration(max(0, i-99))*time.Microsecond, q.samples[q.first].wait)
	}
}

func TestSQAdmissionRejectsBeforePublishing(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1s")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")
	s := NewSQScheduler(747, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy, head, refused := newPollHandle(t, s), newPollHandle(t, s), newPollHandle(t, s)
	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "search", 1, entered, gate)}))
	receive(t, entered)
	queued := blockingRead(head.ctx, "search", 2, make(chan int, 2), closedGate())
	require.NoError(t, head.submit([]*stageRequest{queued}))
	s.mu.Lock()
	head.run.waitingSince = time.Now().Add(-600 * time.Millisecond)
	s.mu.Unlock()
	rejected := blockingRead(refused.ctx, "query", 8, make(chan int, 8), closedGate())
	require.ErrorIs(t, refused.submit([]*stageRequest{rejected}), merr.ErrServiceTooManyRequests)
	require.Nil(t, refused.run)
	require.Nil(t, rejected.owner)
	require.Nil(t, refused.queueTimer)
	awaitDepth(t, s, 2)
	// An unrelated resource class has no backlog of its own.
	gpu := newPollHandle(t, s)
	r := blockingRead(gpu.ctx, "search", 1, make(chan int, 1), closedGate())
	r.gpu = true
	require.NoError(t, gpu.submit([]*stageRequest{r}))
	gpu.Close()
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0")
	require.NoError(t, refused.submit([]*stageRequest{rejected}))
	awaitDepth(t, s, 10)
	refused.Close()
	head.Close()
	awaitDepth(t, s, 0)
}

// A holds the only slot and has more scans queued. B is the first wide
// handle still waiting for a claim.
func wideAdmissionBacklog(t *testing.T) (*SQScheduler, *dispatchSteps, *SQHandle) {
	t.Helper()
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1m")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "10s")
	s := NewSQScheduler(756, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	d := newDispatchSteps(t)
	a, b := newPollHandle(t, s), newPollHandle(t, s)
	require.NoError(t, a.submit([]*stageRequest{d.stage(a, "A", 8)}))
	require.Equal(t, "A", receive(t, d.started))
	require.NoError(t, b.submit([]*stageRequest{d.stage(b, "B", 2)}))
	return s, d, b
}

// Age the head and its queue's burst samples past the sustain window without
// sleeping. B has waited beyond half its budget but has not expired.
func ageWideAdmissionHead(b *SQHandle) {
	b.scheduler.mu.Lock()
	defer b.scheduler.mu.Unlock()
	b.run.waitingSince = time.Now().Add(-40 * time.Second)
	for i := range b.admission.samples {
		b.admission.samples[i].at = b.run.waitingSince
	}
}

func TestSQAdmissionNarrowYieldsDoNotMaskWideBacklog(t *testing.T) {
	s, d, b := wideAdmissionBacklog(t)
	for i := range 3 {
		n := newPollHandle(t, s)
		require.NoError(t, n.submit([]*stageRequest{d.stage(n, "N", 1)}))
		if i == 0 {
			// Admit the first narrow request before the stall, then record
			// actual fast claims after the old burst samples have aged out.
			ageWideAdmissionHead(b)
		}
		d.next(t, "N")
		d.next(t, "A")
		receive(t, n.run.done)
		require.NoError(t, n.run.err)
		require.Less(t, n.run.observation.HandleQueueDuration, 30*time.Second)
	}
	w := newPollHandle(t, s)
	r := d.stage(w, "W", 2)
	require.ErrorIs(t, w.submit([]*stageRequest{r}), merr.ErrServiceTooManyRequests)
	require.Nil(t, w.run)
	require.Nil(t, r.owner)
}

func TestSQAdmissionLoneNarrowBehindStalledWideHead(t *testing.T) {
	s, d, b := wideAdmissionBacklog(t)
	ageWideAdmissionHead(b)
	n := newPollHandle(t, s)
	require.NoError(t, n.submit([]*stageRequest{d.stage(n, "N", 1)}))
	d.next(t, "N")
	d.next(t, "A")
	receive(t, n.run.done)
	require.NoError(t, n.run.err)
}

func TestSQCleanupQueuedOnlyBeforeFirstClaim(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1m")
	temporaryConfig(t, &cfg.SchedulePolicyTaskDeadlineAdvance, "1m")
	temporaryConfig(t, &cfg.SchedulePolicyTaskCleanupInterval, "1m")
	s := NewSQScheduler(748, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	begin := func(d time.Duration) *SQHandle {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		t.Cleanup(cancel)
		h, err := s.BeginSQ(ctx, SQInput[SQMeta]{})
		require.NoError(t, err)
		t.Cleanup(h.Payload.Close)
		return h.Payload
	}
	active, soon, later, gpu := begin(30*time.Second), begin(30*time.Second), begin(5*time.Minute), begin(30*time.Second)
	wideCPU, wideGPU := begin(30*time.Second), begin(30*time.Second)
	expired := begin(30 * time.Second)
	gate, entered := make(chan struct{}), make(chan int, 2)
	defer close(gate)
	require.NoError(t, active.submit([]*stageRequest{blockingRead(active.ctx, "search", 2, entered, gate)}))
	receive(t, entered)
	for _, tc := range []struct {
		h     *SQHandle
		width int
		gpu   bool
		queue *admissionQueue
	}{
		{expired, 1, false, &s.narrowCPUAdmission},
		{soon, 1, false, &s.narrowCPUAdmission},
		{later, 1, false, &s.narrowCPUAdmission},
		{gpu, 1, true, &s.narrowGPUAdmission},
		{wideCPU, 2, false, &s.wideCPUAdmission},
		{wideGPU, 2, true, &s.wideGPUAdmission},
	} {
		r := blockingRead(tc.h.ctx, "search", tc.width, make(chan int, tc.width), closedGate())
		r.gpu = tc.gpu
		// An empty CPU branch cannot make a GPU-only handle CPU-eligible.
		empty := newStageRequest(tc.h.ctx, "search", 0)
		require.NoError(t, tc.h.submit([]*stageRequest{r, empty}))
		s.mu.Lock()
		admission := tc.h.admission
		s.mu.Unlock()
		require.Same(t, tc.queue, admission)
	}
	// Cleanup wins the lock before the timer callback, with both limits due.
	s.mu.Lock()
	expired.queueExpires = time.Now()
	s.mu.Unlock()
	s.CleanupQueued()
	receive(t, expired.run.done)
	require.ErrorIs(t, expired.run.err, merr.ErrServiceTooManyRequests)
	for _, h := range []*SQHandle{soon, gpu, wideCPU, wideGPU} {
		receive(t, h.run.done)
		require.ErrorIs(t, h.run.err, context.DeadlineExceeded)
		require.Positive(t, h.run.observation.HandleQueueDuration)
	}
	awaitDepth(t, s, 2)
	temporaryConfig(t, &cfg.SchedulePolicyTaskDeadlineAdvance, "10m")
	// A throttled cleanup must return even while dispatch holds the lock.
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		done := make(chan struct{})
		go func() {
			s.CleanupQueued()
			close(done)
		}()
		receive(t, done)
	}()
	require.NoError(t, later.ctx.Err())
	temporaryConfig(t, &cfg.SchedulePolicyTaskCleanupInterval, "0")
	s.CleanupQueued()
	receive(t, later.run.done)
	require.ErrorIs(t, later.run.err, context.DeadlineExceeded)
	require.NoError(t, active.ctx.Err())
	awaitDepth(t, s, 1)
}
