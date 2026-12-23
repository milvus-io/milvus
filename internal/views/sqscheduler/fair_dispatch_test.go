package sqscheduler

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Pause each visit so arrivals can be placed exactly between two claims.
type dispatchSteps struct {
	started chan string
	resume  chan struct{}
}

func newDispatchSteps(t *testing.T) *dispatchSteps {
	d := &dispatchSteps{started: make(chan string, 1), resume: make(chan struct{})}
	t.Cleanup(func() { close(d.resume) })
	return d
}

func (d *dispatchSteps) stage(h *SQHandle, label string, width int) *stageRequest {
	r := newStageRequest(h.ctx, "search", width)
	r.visit = func(ctx context.Context, _ int) error {
		select {
		case d.started <- label:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		select {
		case <-d.resume:
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	return r
}

func (d *dispatchSteps) next(t *testing.T, want string) {
	t.Helper()
	d.resume <- struct{}{}
	require.Equal(t, want, receive(t, d.started))
}

func TestSQDispatchClassFixedAtSubmission(t *testing.T) {
	setExecutionSlots(t, "2")
	q := newHandlePendingQueue()
	s := newSQScheduler(755, q, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy, fits, wide := newPollHandle(t, s), newPollHandle(t, s), newPollHandle(t, s)
	entered, gate := make(chan int, 2), make(chan struct{})
	require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "query", 2, entered, gate)}))
	receive(t, entered)
	receive(t, entered)

	// Count all branches, including those after the first CPU branch.
	mixed := func(h *SQHandle, gpuWidth int) {
		cpu := blockingRead(h.ctx, "search", 1, make(chan int, 1), closedGate())
		gpu := blockingRead(h.ctx, "search", gpuWidth, make(chan int, gpuWidth), closedGate())
		gpu.gpu = true
		require.NoError(t, h.submit([]*stageRequest{cpu, gpu}))
	}
	mixed(fits, 1)
	mixed(wide, 2)
	// Shrink execution capacity live and confirm queued handles stay in their original heaps.
	s.mu.Lock()
	s.slots.limit = 1
	s.mu.Unlock()
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		require.Equal(t, 1, s.slots.capacity())
		require.True(t, fits.narrow)
		require.False(t, wide.narrow)
		require.Same(t, &s.narrowCPUAdmission, fits.admission)
		require.Same(t, &s.wideCPUAdmission, wide.admission)
		require.Same(t, fits, q.narrowCPU.Peek().owner)
		require.Same(t, fits, q.narrowGPU.Peek().owner)
		require.Same(t, wide, q.wideCPU.Peek().owner)
		require.Same(t, wide, q.wideGPU.Peek().owner)
	}()
	close(gate)
	for _, h := range []*SQHandle{busy, fits, wide} {
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
	require.True(t, fits.narrow)
	require.False(t, wide.narrow)
}

func TestSQDispatchAfterInlineChain(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(750, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	d := newDispatchSteps(t)
	a, b, c := newPollHandle(t, s), newPollHandle(t, s), newPollHandle(t, s)
	require.NoError(t, a.submit([]*stageRequest{d.stage(a, "A", 5)}))
	require.Equal(t, "A", receive(t, d.started))
	scan := d.stage(b, "scan", 1)
	scan.successor = d.stage(b, "reduce", 1)
	scan.successor.successor = d.stage(b, "fetch", 1)
	require.NoError(t, b.submit([]*stageRequest{scan}))
	for _, want := range []string{"scan", "reduce", "fetch"} {
		d.next(t, want)
		s.mu.Lock()
		turns := s.narrowTurns
		s.mu.Unlock()
		require.Zero(t, turns, "an inline successor cannot refresh the yield budget")
	}
	d.next(t, "A")
	receive(t, b.run.done)
	require.NoError(t, b.run.err)
	// The next queued claim by A allows C to pass its remaining scans.
	require.NoError(t, c.submit([]*stageRequest{d.stage(c, "C", 1)}))
	d.next(t, "C")
	for range 3 {
		d.next(t, "A")
	}
	d.resume <- struct{}{}
	for _, h := range []*SQHandle{a, c} {
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
}

func TestSQDispatchNarrowFlood(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(751, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	d := newDispatchSteps(t)
	a := newPollHandle(t, s)
	const width, backlog = 12, 3
	require.NoError(t, a.submit([]*stageRequest{d.stage(a, "wide", width)}))
	require.Equal(t, "wide", receive(t, d.started))
	var arrivals []*SQHandle
	add := func() {
		h := newPollHandle(t, s)
		require.NoError(t, h.submit([]*stageRequest{d.stage(h, "narrow", 1)}))
		arrivals = append(arrivals, h)
	}
	for range backlog {
		add()
	}
	for range width - 1 {
		// Keep a backlog throughout. A gets every second queued claim.
		d.next(t, "narrow")
		add()
		d.next(t, "wide")
	}
	d.resume <- struct{}{}
	receive(t, a.run.done)
	require.NoError(t, a.run.err)
	for range backlog {
		require.Equal(t, "narrow", receive(t, d.started))
		d.resume <- struct{}{}
	}
	for _, h := range arrivals {
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
	awaitDepth(t, s, 0)
}

func TestSQDispatchWideFIFO(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	s := NewSQScheduler(752, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	d := newDispatchSteps(t)
	const width = 4
	names := []string{"A", "B", "C"}
	var handles []*SQHandle
	for _, name := range names {
		h := newPollHandle(t, s)
		handles = append(handles, h)
		require.NoError(t, h.submit([]*stageRequest{d.stage(h, name, width)}))
	}

	// With one slot and no merging, completion takes 4, 8 and 12 visits.
	// Later wide handles must retain their original first-claim budgets.
	for i, h := range handles {
		require.Equal(t, names[i], receive(t, d.started))
		require.False(t, h.narrow)
		for range width - 1 {
			d.next(t, names[i])
		}
		func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			require.True(t, h.started)
			require.Nil(t, h.queueTimer)
			require.Zero(t, h.initialPending)
			for _, waiting := range handles[i+1:] {
				require.False(t, waiting.started)
				require.NotNil(t, waiting.queueTimer)
				require.False(t, waiting.queueExpires.IsZero())
				require.Equal(t, width, waiting.initialPending)
				require.NotNil(t, waiting.admission)
			}
		}()
		d.resume <- struct{}{}
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
}

func TestSQDispatchGPUAfterCPUService(t *testing.T) {
	setExecutionSlots(t, "2")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency, "1")
	for _, tc := range []struct {
		name         string
		consumeYield bool
		want         []string
	}{
		{"wide CPU leaves a yield", false, []string{"new", "old", "old", "old"}},
		{"narrow CPU spends the yield", true, []string{"old", "new", "old", "old"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSQScheduler(753, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			d := newDispatchSteps(t)
			old, fresh := newPollHandle(t, s), newPollHandle(t, s)
			long := d.stage(old, "old", 4)
			long.gpu = true
			require.NoError(t, old.submit([]*stageRequest{long}))
			require.Equal(t, "old", receive(t, d.started))
			// CPU and GPU share a single allowance, even while the GPU is full.
			require.NoError(t, s.enqueue(blockingRead(t.Context(), "query", 64, make(chan int, 64), closedGate())))
			if tc.consumeYield {
				require.NoError(t, s.enqueue(blockingRead(t.Context(), "query", 1, make(chan int, 1), closedGate())))
			}
			short := d.stage(fresh, "new", 1)
			short.gpu = true
			require.NoError(t, fresh.submit([]*stageRequest{short}))
			for _, name := range tc.want {
				d.next(t, name)
			}
			d.resume <- struct{}{}
			for _, h := range []*SQHandle{old, fresh} {
				receive(t, h.run.done)
				require.NoError(t, h.run.err)
			}
		})
	}
}

func TestSQDispatchCannotPreemptLongTask(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "25ms")
	s := NewSQScheduler(754, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy, queued := newPollHandle(t, s), newPollHandle(t, s)
	started, gate := make(chan int, 1), make(chan struct{})
	require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "query", 1, started, gate)}))
	receive(t, started)
	require.NoError(t, queued.submit([]*stageRequest{blockingRead(queued.ctx, "search", 1, started, gate)}))
	receive(t, queued.run.done)
	require.ErrorIs(t, queued.run.err, merr.ErrServiceTooManyRequests)
	require.False(t, queued.started)
	require.Empty(t, started)
	s.mu.Lock()
	turns, slots := s.narrowTurns, s.slots.active
	s.mu.Unlock()
	require.Zero(t, turns)
	require.Equal(t, 1, slots)
	close(gate)
	receive(t, busy.run.done)
	require.NoError(t, busy.run.err)
}
