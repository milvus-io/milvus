package sqscheduler

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type trackedQueue struct {
	*handlePendingQueue
	pushes     []string
	first      []int
	dispatches int
}

func (q *trackedQueue) peek(gpuAvailable, allowCPUNarrowYield, allowGPUNarrowYield bool) *stageTask {
	head := q.handlePendingQueue.peek(gpuAvailable, allowCPUNarrowYield, allowGPUNarrowYield)
	if head != nil {
		q.dispatches++
	}
	return head
}

func (q *trackedQueue) push(r *stageRequest) {
	q.pushes = append(q.pushes, r.op)
	q.first = append(q.first, r.first)
	q.handlePendingQueue.push(r)
}

func newPollHandle(t *testing.T, s *SQScheduler) *SQHandle {
	t.Helper()
	begin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	t.Cleanup(begin.Payload.Close)
	return begin.Payload
}

func TestSQPollKeepsPendingWork(t *testing.T) {
	for _, slots := range []int{1, 4} {
		t.Run(strconv.Itoa(slots), func(t *testing.T) {
			setExecutionSlots(t, strconv.Itoa(slots))
			q := &trackedQueue{handlePendingQueue: newHandlePendingQueue()}
			s := newSQScheduler(744, q, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			h := newPollHandle(t, s)
			const width = 32
			entered, gate := make(chan int, 2*width), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			a := blockingRead(h.ctx, "search", width, entered, gate)
			b := blockingRead(h.ctx, "search", width, entered, gate)
			require.NoError(t, h.submit([]*stageRequest{a, b}))
			for range slots {
				receive(t, entered)
			}
			s.mu.Lock()
			wait := h.run.observation.HandleQueueDuration
			lanes, pending := q.wideCPU.Len(), q.len()
			s.mu.Unlock()
			require.Equal(t, 1, lanes)
			require.Equal(t, 2*width-slots, pending)
			release()
			receive(t, h.run.done)
			require.NoError(t, h.run.err)
			require.Equal(t, wait, h.run.observation.HandleQueueDuration)
			require.Greater(t, h.run.observation.QueueDuration, wait)
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, 2*width, q.dispatches)
			require.Equal(t, narrowYieldTurns, s.cpuNarrowTurns)
			require.Equal(t, []string{"search", "search"}, q.pushes)
			require.Zero(t, q.wideCPU.Len())
			require.Zero(t, q.len())
			require.Zero(t, h.run.active)
			for _, r := range []*stageRequest{a, b} {
				for _, e := range r.entries {
					require.False(t, e.started.IsZero())
				}
			}
		})
	}
}

func TestSQPollCanceledBeforeFirstClaim(t *testing.T) {
	setExecutionSlots(t, "1")
	s := NewSQScheduler(745, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy, h := newPollHandle(t, s), newPollHandle(t, s)
	entered, gate := make(chan int, 1), make(chan struct{})
	defer close(gate)
	require.NoError(t, busy.submit([]*stageRequest{blockingRead(busy.ctx, "query", 1, entered, gate)}))
	receive(t, entered)
	require.NoError(t, h.submit([]*stageRequest{blockingRead(h.ctx, "query", 2, entered, gate)}))
	h.Fail(context.Canceled)
	receive(t, h.run.done)
	require.ErrorIs(t, h.run.err, context.Canceled)
	require.Positive(t, h.run.observation.HandleQueueDuration)
	require.Zero(t, h.run.observation.ExecutionDuration)
}

func TestSQPollSerialAndParallelSuccessors(t *testing.T) {
	setExecutionSlots(t, "2")
	q := &trackedQueue{handlePendingQueue: newHandlePendingQueue()}
	s := newSQScheduler(735, q, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	h := newPollHandle(t, s)
	entered, gate := make(chan int, 3), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	scan := blockingRead(h.ctx, "search", 2, make(chan int, 2), closedGate())
	reduce := blockingRead(h.ctx, "search_reduce", 1, make(chan int, 1), closedGate())
	fetch := blockingRead(h.ctx, "fetch_fields", 3, entered, gate)
	var prepared atomic.Int32
	scan.then(func() *stageRequest { prepared.Add(1); return reduce })
	reduce.then(func() *stageRequest { return fetch })
	require.NoError(t, h.submit([]*stageRequest{scan}))
	require.Error(t, h.submit([]*stageRequest{scan}))
	require.ElementsMatch(t, []int{0, 1}, []int{receive(t, entered), receive(t, entered)})
	awaitDepth(t, s, 1)
	require.EqualValues(t, 1, prepared.Load())
	require.Equal(t, []string{"search", "fetch_fields"}, q.pushes)
	require.Equal(t, []int{0, 1}, q.first)
	release()
	receive(t, h.run.done)
	require.NoError(t, h.run.err)
	require.Equal(t, 2, receive(t, entered))
	awaitDepth(t, s, 0)
}

func TestSQPollGPUHandoff(t *testing.T) {
	setExecutionSlots(t, "2")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency, "1")
	q := &trackedQueue{handlePendingQueue: newHandlePendingQueue()}
	s := newSQScheduler(736, q, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	busy, h := newPollHandle(t, s), newPollHandle(t, s)
	entered, gate := make(chan int, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	blocker := blockingRead(busy.ctx, "search", 1, entered, gate)
	blocker.gpu = true
	require.NoError(t, busy.submit([]*stageRequest{blocker}))
	receive(t, entered)
	ready := make(chan int, 1)
	selectStage := blockingRead(h.ctx, "refine_selection", 1, ready, closedGate())
	gpu := blockingRead(h.ctx, "local_refine", 2, make(chan int, 2), closedGate())
	gpu.gpu = true
	reduce := blockingRead(h.ctx, "search_reduce", 1, entered, closedGate())
	selectStage.successor = gpu
	gpu.successor = reduce
	require.NoError(t, h.submit([]*stageRequest{selectStage}))
	receive(t, ready)
	awaitDepth(t, s, 2)
	s.mu.Lock()
	slots := s.slots
	firstWait, waitingSince := h.run.observation.HandleQueueDuration, h.run.waitingSince
	active := h.run.active
	s.mu.Unlock()
	require.Zero(t, active)
	require.True(t, waitingSince.After(selectStage.entries[0].started))
	require.Equal(t, 1, slots.active)
	require.Equal(t, 1, slots.gpuActive)
	release()
	receive(t, h.run.done)
	require.NoError(t, h.run.err)
	require.Equal(t, firstWait+gpu.entries[0].started.Sub(waitingSince), h.run.observation.HandleQueueDuration)
	require.Equal(t, []string{"search", "refine_selection", "local_refine"}, q.pushes)
	require.Equal(t, 4, q.dispatches) // Both refine tasks compete, reduction is inline.
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Zero(t, s.slots.active)
	require.Zero(t, s.slots.gpuActive)
}

func TestSQPollCancellationDuringTransition(t *testing.T) {
	s := NewSQScheduler(737, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	h := newPollHandle(t, s)
	preparing, gate, drained := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	scan := blockingRead(h.ctx, "search", 1, make(chan int, 1), closedGate())
	scan.release = func() { close(drained) }
	scan.then(func() *stageRequest {
		close(preparing)
		<-gate
		return newStageRequest(h.ctx, "search_reduce", 1)
	})
	require.NoError(t, h.submit([]*stageRequest{scan}))
	receive(t, preparing)
	cause := viewerror.NewViewInvalidated("retired during transition")
	h.Fail(cause)
	receive(t, h.run.done)
	require.Same(t, cause, h.run.err)
	h.Close()
	select {
	case <-drained:
		t.Fatal("released a branch still preparing its successor")
	default:
	}
	release()
	receive(t, drained)
	awaitDepth(t, s, 0)
}

func TestSQPollEmptyAndFailedTransition(t *testing.T) {
	s := NewSQScheduler(738, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	h := newPollHandle(t, s)
	require.Error(t, h.submit(nil))
	require.NoError(t, h.submit([]*stageRequest{newStageRequest(h.ctx, "search", 0)}))
	receive(t, h.run.done)
	require.NoError(t, h.run.err)
	failed := newPollHandle(t, s)
	cause := viewerror.NewViewInvalidated("transition failed")
	r := blockingRead(failed.ctx, "search", 1, make(chan int, 1), closedGate())
	r.next = func() (*stageRequest, error) { return nil, cause }
	require.NoError(t, failed.submit([]*stageRequest{r}))
	receive(t, failed.run.done)
	require.Same(t, cause, failed.run.err)
	require.Same(t, cause, failed.submit([]*stageRequest{r}))
}

func TestSQPollGPUReleaseWakesDispatcher(t *testing.T) {
	setExecutionSlots(t, "2")
	temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency, "1")
	s := NewSQScheduler(742, metrics.QueryNodeSQScheduler)
	t.Cleanup(s.Close)
	a, b := newPollHandle(t, s), newPollHandle(t, s)
	entered, gate := make(chan int, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()
	reducing, drain := make(chan int, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(drain) })
	defer release()
	first := blockingRead(a.ctx, "search", 1, entered, gate)
	first.gpu = true
	first.successor = blockingRead(a.ctx, "search_reduce", 1, reducing, drain)
	require.NoError(t, a.submit([]*stageRequest{first}))
	receive(t, entered)
	second := blockingRead(b.ctx, "search", 1, entered, closedGate())
	second.gpu = true
	require.NoError(t, b.submit([]*stageRequest{second}))
	awaitDepth(t, s, 1)
	unblock()
	receive(t, reducing)
	// The second GPU scan must run while the first handle is still reducing.
	receive(t, entered)
	receive(t, b.run.done)
	require.NoError(t, b.run.err)
	release()
	receive(t, a.run.done)
	require.NoError(t, a.run.err)
}

func TestSQPollShutdownDuringFanout(t *testing.T) {
	for _, slots := range []string{"1", "4"} {
		t.Run(slots, func(t *testing.T) {
			setExecutionSlots(t, slots)
			temporaryConfig(t, &paramtable.Get().QueryNodeCfg.MaxQueueWaitRatio, "0")
			s := NewSQScheduler(743, metrics.QueryNodeSQScheduler)
			t.Cleanup(s.Close)
			entered, drain := make(chan int, 16), make(chan struct{})
			var owners sync.WaitGroup
			for range 12 {
				h := newPollHandle(t, s)
				scan := blockingRead(h.ctx, "search", 1, make(chan int, 1), closedGate())
				scan.successor = blockingRead(h.ctx, "fetch_fields", 16, entered, drain)
				require.NoError(t, h.submit([]*stageRequest{scan}))
				owners.Go(func() { <-h.run.done; h.Close() })
			}
			receive(t, entered)
			stopped := make(chan struct{})
			go func() { s.Close(); close(stopped) }()
			receive(t, stopped)
			owners.Wait()
			require.Zero(t, s.queue.len())
			require.Zero(t, s.slots.active)
			require.Zero(t, s.slots.gpuActive)
			require.Empty(t, s.handles)
		})
	}
}
