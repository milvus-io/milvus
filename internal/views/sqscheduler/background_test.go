package sqscheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func backgroundTestHandle(t *testing.T, s *SQScheduler, operation, user string) *SQHandle {
	t.Helper()
	out, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{Payload: SQMeta{Operation: operation, Username: user}})
	require.NoError(t, err)
	t.Cleanup(out.Payload.Close)
	return out.Payload
}

// Release just one of the two slots. The other scan stays blocked until
// after we observe who got the slot, so completion timing cannot pick a winner.
func TestSQBackgroundNextSlot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		users string
		want  string
	}{
		{"default", "", "wide"},
		{"classified", "archive, batch", "interactive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setExecutionSlots(t, "2")
			temporaryConfig(t, &paramtable.Get().QueryViewCfg.BackgroundSearchUsers, tc.users)
			s := NewSQScheduler(850, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			wide := backgroundTestHandle(t, s, "search", "batch")
			small := backgroundTestHandle(t, s, "search", "online")
			entered := make(chan string, 6)
			gate := make(chan struct{}, 1)
			drain := sync.OnceFunc(func() { close(gate) })
			defer drain()
			stage := func(h *SQHandle, name string, n int) *stageRequest {
				r := newStageRequest(h.ctx, "search", n)
				r.visit = func(ctx context.Context, i int) error {
					entered <- name
					select {
					case <-gate:
						return nil
					case <-ctx.Done():
						return context.Cause(ctx)
					}
				}
				return r
			}
			require.NoError(t, wide.submit([]*stageRequest{stage(wide, "wide", 5)}))
			for range 2 {
				require.Equal(t, "wide", receive(t, entered))
			}
			require.NoError(t, small.submit([]*stageRequest{stage(small, "interactive", 1)}))
			awaitDepth(t, s, 4)
			gate <- struct{}{}
			require.Equal(t, tc.want, receive(t, entered))
			drain()
			for _, h := range []*SQHandle{wide, small} {
				receive(t, h.run.done)
				require.NoError(t, h.run.err)
			}
			require.Len(t, entered, 3)
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Zero(t, s.slots.active)
			require.Zero(t, s.queue.len())
		})
	}
}

func TestSQBackgroundSuccessorYields(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryViewCfg.BackgroundSearchUsers, "batch")
	s := NewSQScheduler(851, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	bg := backgroundTestHandle(t, s, "search", "batch")
	fg := backgroundTestHandle(t, s, "query", "batch")
	require.True(t, bg.background)
	require.False(t, fg.background)
	require.False(t, backgroundTestHandle(t, s, "search", "").background)
	gate, entered := make(chan struct{}, 1), make(chan int, 1)
	defer close(gate)
	scan := blockingRead(bg.ctx, "search", 1, entered, gate)
	order := make(chan string, 2)
	next := func(h *SQHandle, name string) *stageRequest {
		r := newStageRequest(h.ctx, name, 1)
		r.visit = func(context.Context, int) error { order <- name; return nil }
		return r
	}
	scan.then(func() *stageRequest { return next(bg, "search_reduce") })
	require.NoError(t, bg.submit([]*stageRequest{scan}))
	receive(t, entered)
	require.NoError(t, fg.submit([]*stageRequest{next(fg, "query")}))
	gate <- struct{}{}
	require.Equal(t, "query", receive(t, order))
	require.Equal(t, "search_reduce", receive(t, order))
	for _, h := range []*SQHandle{fg, bg} {
		receive(t, h.run.done)
		require.NoError(t, h.run.err)
	}
}

func TestSQBackgroundResourceEligibility(t *testing.T) {
	q := newHandlePendingQueue()
	push := func(rank uint64, background, gpu bool) *stageTask {
		r := newStageRequest(t.Context(), "search", 1)
		r.owner = &SQHandle{rank: rank, background: background}
		r.gpu = gpu
		q.push(r)
		return r.entries[0]
	}
	old := push(1, true, false)
	gpu := push(2, false, true)
	cpu := push(3, false, false)
	require.Same(t, gpu, q.peek(true))
	require.Same(t, cpu, q.peek(false))
	require.True(t, q.remove(cpu))
	require.Same(t, old, q.peek(false))
	require.Same(t, gpu, q.peek(true))
}

// Cancellation publishes the logical failure immediately. Until the
// non-interruptible visit returns, its slot and read must stay reserved.
func TestSQBackgroundCancelDrainsBeforeReuse(t *testing.T) {
	setExecutionSlots(t, "1")
	temporaryConfig(t, &paramtable.Get().QueryViewCfg.BackgroundSearchUsers, "batch")
	s := NewSQScheduler(852, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	bg := backgroundTestHandle(t, s, "search", "batch")
	fg := backgroundTestHandle(t, s, "search", "interactive")
	started, gate, released := make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
	defer close(gate)
	scan := newStageRequest(bg.ctx, "search", 2)
	scan.visit = func(context.Context, int) error {
		close(started)
		<-gate
		return nil
	}
	scan.release = func() { close(released) }
	require.NoError(t, bg.submit([]*stageRequest{scan}))
	receive(t, started)
	entered := make(chan int, 1)
	require.NoError(t, fg.submit([]*stageRequest{blockingRead(fg.ctx, "search", 1, entered, closedGate())}))
	bg.Fail(context.Canceled)
	receive(t, bg.run.done)
	require.ErrorIs(t, bg.run.err, context.Canceled)
	bg.Close()
	s.mu.Lock()
	active, queued := s.slots.active, s.queue.len()
	s.mu.Unlock()
	require.Equal(t, 1, active)
	require.Equal(t, 1, queued)
	select {
	case <-released:
		t.Fatal("pinned read released before visit returned")
	default:
	}
	gate <- struct{}{}
	receive(t, released)
	receive(t, entered)
	receive(t, fg.run.done)
	require.NoError(t, fg.run.err)
}

func TestSQBackgroundWaitDoesNotRejectForeground(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "1")
	temporaryConfig(t, &cfg.MaxQueueWait, "1s")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")
	users := &paramtable.Get().QueryViewCfg.BackgroundSearchUsers
	temporaryConfig(t, users, "batch")
	s := NewSQScheduler(853, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy := newPollHandle(t, s)
	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "query", 1, entered, gate)}))
	receive(t, entered)
	bg := backgroundTestHandle(t, s, "search", "batch")
	require.NoError(t, bg.submit([]*stageRequest{blockingRead(bg.ctx, "search", 1, entered, closedGate())}))
	s.mu.Lock()
	bg.run.waitingSince = time.Now().Add(-700 * time.Millisecond)
	s.mu.Unlock()
	// Refresh class mapping while the original handle is still queued.
	temporaryConfig(t, users, "other")
	fg := backgroundTestHandle(t, s, "search", "batch")
	require.True(t, bg.background)
	require.False(t, fg.background)
	require.NoError(t, fg.submit([]*stageRequest{blockingRead(fg.ctx, "search", 1, entered, closedGate())}))
	bg.Close()
	receive(t, bg.run.done)
	require.ErrorIs(t, bg.run.err, context.Canceled)
	awaitDepth(t, s, 1)
}
