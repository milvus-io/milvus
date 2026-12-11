// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqscheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueueWaitWindow(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")

	t0 := time.Unix(1000, 0)
	var w queueWaitWindow

	// Empty window falls back to headWait.
	require.Equal(t, 120*time.Millisecond, w.sustainedWaitFor(t0, 120*time.Millisecond, 100*time.Millisecond))
	require.Equal(t, time.Duration(0), w.sustainedWaitFor(t0, -5*time.Millisecond, 100*time.Millisecond))

	// Monotonic deque tracks minimum inside (now - window, now].
	w.record(t0, 50*time.Millisecond)
	w.record(t0.Add(20*time.Millisecond), 20*time.Millisecond)
	w.record(t0.Add(40*time.Millisecond), 80*time.Millisecond)
	require.Equal(t, 20*time.Millisecond, w.sustainedWaitFor(t0.Add(60*time.Millisecond), 150*time.Millisecond, 100*time.Millisecond))

	// At t0+120ms, cutoff = t0+20ms; (t0+20ms, 20ms) is evicted, leaving (t0+40ms, 80ms).
	require.Equal(t, 80*time.Millisecond, w.sustainedWaitFor(t0.Add(120*time.Millisecond), 150*time.Millisecond, 100*time.Millisecond))

	// At t0+140ms, cutoff = t0+40ms; all samples evicted, falling back to headWait.
	require.Equal(t, 150*time.Millisecond, w.sustainedWaitFor(t0.Add(140*time.Millisecond), 150*time.Millisecond, 100*time.Millisecond))

	// Zero sustain window immediately ignores all prior samples.
	w.record(t0.Add(145*time.Millisecond), 5*time.Millisecond)
	require.Equal(t, 150*time.Millisecond, w.sustainedWaitFor(t0.Add(150*time.Millisecond), 150*time.Millisecond, 0))
}

func TestQueueWaitSustainWindowConfig(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	t.Cleanup(func() { paramtable.Get().Reset(cfg.QueueWaitSustainWindow.Key) })

	require.Equal(t, 100*time.Millisecond, queueWaitSustainWindow())

	require.NoError(t, paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "150"))
	require.Equal(t, 150*time.Millisecond, queueWaitSustainWindow())

	require.NoError(t, paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "20ms"))
	require.Equal(t, 20*time.Millisecond, queueWaitSustainWindow())

	require.NoError(t, paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "0"))
	require.Equal(t, time.Duration(0), queueWaitSustainWindow())

	require.NoError(t, paramtable.Get().Save(cfg.QueueWaitSustainWindow.Key, "-50ms"))
	require.Equal(t, time.Duration(0), queueWaitSustainWindow())
}

func TestSQSchedulerSustainedAdmissionBurstVsStandingQueue(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "200ms")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")

	s := NewSQScheduler(731, metrics.QueryNodeSQScheduler)
	defer s.Close()

	// Hold the sole execution slot with an already-dispatched task.
	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	blocker := launchRead(s, blockingRead(t.Context(), "search", 1, entered, gate))
	receive(t, entered)

	// Queue one initial task whose wait exceeds the 100ms sustain window.
	// Using a long timeout keeps the head alive during the admission probes.
	headCtx, headCancel := context.WithTimeout(t.Context(), time.Hour)
	defer headCancel()
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	headBegin, err := s.BeginSQ(headCtx, SQInput[SQMeta]{})
	require.NoError(t, err)
	defer headBegin.Payload.Close()
	headReq := blockingRead(headBegin.Payload.ctx, "query", 1, make(chan int, 1), closedGate())
	_, err = s.submitBatch(headBegin.Payload, []*stageRequest{headReq})
	require.NoError(t, err)

	// Restore the 200ms cap (admission threshold = 0.5 * 200ms = 100ms).
	temporaryConfig(t, &cfg.MaxQueueWait, "200ms")

	// Simulate the head having waited 140ms while a recent fast primary
	// dispatch 40ms ago waited only 20ms (transient burst still draining).
	s.mu.Lock()
	now := time.Now()
	headReq.enqueued = now.Add(-140 * time.Millisecond)
	s.cpuWait.window = queueWaitWindow{}
	s.cpuWait.window.record(now.Add(-40*time.Millisecond), 20*time.Millisecond)
	err = s.admitInitialBatchLocked(t.Context(), []*stageRequest{newStageRequest(t.Context(), "query", 1)}, now)
	s.mu.Unlock()
	require.NoError(t, err, "transient burst with a recent low-wait dispatch must stay open")

	// With queueWaitSustainWindow=0 (kill-switch), the same state refuses by headWait alone.
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")
	s.mu.Lock()
	err = s.admitInitialBatchLocked(t.Context(), []*stageRequest{newStageRequest(t.Context(), "query", 1)}, now)
	s.mu.Unlock()
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")

	// Once the low-wait sample ages past the 100ms window and waits stay above
	// 0.5*maxWait (100ms), admission refuses immediately with detailed context.
	s.mu.Lock()
	s.cpuWait.window = queueWaitWindow{}
	s.cpuWait.window.record(now.Add(-120*time.Millisecond), 20*time.Millisecond)
	s.cpuWait.window.record(now.Add(-30*time.Millisecond), 120*time.Millisecond)
	s.mu.Unlock()

	refusedErr := s.enqueue(blockingRead(t.Context(), "query", 1, make(chan int, 1), closedGate()))
	require.ErrorIs(t, refusedErr, merr.ErrServiceTooManyRequests)
	require.ErrorContains(t, refusedErr, cfg.MaxQueueWaitRatio.Key)
	require.ErrorContains(t, refusedErr, cfg.MaxQueueWait.Key)
	require.ErrorContains(t, refusedErr, cfg.QueueWaitSustainWindow.Key)
	require.ErrorContains(t, refusedErr, "head task waited")

	// Canceling the only queued head clears the queue and immediately re-opens admission.
	headCancel()
	awaitDepth(t, s, 0)
	headBegin.Payload.Close()
	s.mu.Lock()
	err = s.admitInitialBatchLocked(t.Context(), []*stageRequest{newStageRequest(t.Context(), "query", 1)}, time.Now())
	s.mu.Unlock()
	require.NoError(t, err)

	s.Close()
	require.True(t, viewerrorIsShutdown(receive(t, blocker)))
}

func TestSQSchedulerContinuationDoesNotResetSustainedWait(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "1h")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")

	s := NewSQScheduler(732, metrics.QueryNodeSQScheduler)
	defer s.Close()

	// Start an existing handle whose initial scan occupies the sole slot.
	gate, entered := make(chan struct{}), make(chan int, 1)
	existingBegin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer existingBegin.Payload.Close()
	initialStages, err := s.submitBatch(existingBegin.Payload, []*stageRequest{
		blockingRead(existingBegin.Payload.ctx, "search", 1, entered, gate),
	})
	require.NoError(t, err)
	receive(t, entered)

	// Queue a waiting initial stage behind it and age it past the sustain window.
	waitingBegin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer waitingBegin.Payload.Close()
	waitingReq := blockingRead(waitingBegin.Payload.ctx, "query", 1, make(chan int, 1), closedGate())
	waitingStages, err := s.submitBatch(waitingBegin.Payload, []*stageRequest{waitingReq})
	require.NoError(t, err)

	temporaryConfig(t, &cfg.MaxQueueWait, "200ms")
	s.mu.Lock()
	now := time.Now()
	waitingReq.enqueued = now.Add(-200 * time.Millisecond)
	s.cpuWait.window = queueWaitWindow{}
	s.cpuWait.window.record(now.Add(-20*time.Millisecond), 150*time.Millisecond)
	s.mu.Unlock()

	// A continuation stage submitted on the older handle jumps to the heap top
	// (lower rank) and must be admitted without resetting or masking initial backlog.
	contRan := make(chan int, 1)
	contReq := blockingRead(existingBegin.Payload.ctx, "fetch_fields", 1, contRan, closedGate())
	contReq.continuation = true
	contStages, err := s.submitBatch(existingBegin.Payload, []*stageRequest{contReq})
	require.NoError(t, err, "continuation stages must be exempt from admission refusal")

	// While the continuation is queued at the heap top, initial admission must still refuse.
	s.mu.Lock()
	err = s.admitInitialBatchLocked(t.Context(), []*stageRequest{newStageRequest(t.Context(), "query", 1)}, time.Now())
	s.mu.Unlock()
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)

	// Drain initial and queued stages before checking that a continuation
	// dispatch never writes to cpuWait.window.
	close(gate)
	receive(t, initialStages[0].done)
	receive(t, contRan)
	receive(t, contStages[0].done)
	receive(t, waitingStages[0].done)
	awaitDepth(t, s, 0)
	s.mu.Lock()
	s.cpuWait.window = queueWaitWindow{}
	s.cpuWait.window.record(time.Now().Add(-10*time.Millisecond), 150*time.Millisecond)
	beforeSamples := append([]queueWaitSample(nil), s.cpuWait.window.samples...)
	s.mu.Unlock()

	// Submit and run another continuation on existingBegin; window must not record a 0ms sample.
	cont2 := blockingRead(existingBegin.Payload.ctx, "query_reduce", 1, make(chan int, 1), closedGate())
	cont2.continuation = true
	stages2, err := s.submitBatch(existingBegin.Payload, []*stageRequest{cont2})
	require.NoError(t, err)
	receive(t, stages2[0].done)

	s.mu.Lock()
	afterSamples := append([]queueWaitSample(nil), s.cpuWait.window.samples...)
	s.mu.Unlock()
	require.Equal(t, beforeSamples, afterSamples, "continuation dispatch must not pollute initial waitWindow")
}

func TestSQSchedulerCPUGPUIsolatedWaitWindows(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxGpuReadConcurrency, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "200ms")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "100ms")

	s := NewSQScheduler(733, metrics.QueryNodeSQScheduler)
	defer s.Close()

	now := time.Now()
	gpuHead := newStageRequest(t.Context(), "search", 1)
	gpuHead.gpu = true
	gpuHead.enqueued = now.Add(-200 * time.Millisecond)
	gpuHead.pending = 1
	gpuHead.owner = &SQHandle{ctx: t.Context()}

	gpuIncoming := newStageRequest(t.Context(), "search", 1)
	gpuIncoming.gpu = true
	cpuIncoming := newStageRequest(t.Context(), "query", 1)

	s.mu.Lock()
	s.gpuWait.push(gpuHead, now.Add(-200*time.Millisecond))
	s.gpuWait.window.record(now.Add(-10*time.Millisecond), 150*time.Millisecond)

	// GPU backlog refuses GPU initial stages, but leaves CPU initial stages open.
	gpuErr1 := s.admitInitialBatchLocked(t.Context(), []*stageRequest{gpuIncoming}, now)
	cpuErr := s.admitInitialBatchLocked(t.Context(), []*stageRequest{cpuIncoming}, now)

	// A fast CPU sample does not clear GPU sustained overload.
	s.cpuWait.window.record(now.Add(-5*time.Millisecond), 0)
	gpuErr2 := s.admitInitialBatchLocked(t.Context(), []*stageRequest{gpuIncoming}, now)
	s.mu.Unlock()

	require.ErrorIs(t, gpuErr1, merr.ErrServiceTooManyRequests)
	require.NoError(t, cpuErr)
	require.ErrorIs(t, gpuErr2, merr.ErrServiceTooManyRequests)
}

func TestSQSchedulerReQueryAndDeleteQueryExempt(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "20ms")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")

	s := NewSQScheduler(734, metrics.QueryNodeSQScheduler)
	defer s.Close()

	// Verify queueDeadline returns zero for both exempt labels.
	now := time.Now()
	for _, label := range []string{metrics.ReQueryLabel, metrics.DeleteQueryLabel} {
		ctx, cancel := context.WithTimeout(contextutil.WithQueryLabel(t.Context(), label), time.Second)
		defer cancel()
		require.True(t, queueDeadline(ctx, now).IsZero(), "label %s must be exempt from queueDeadline", label)
	}
	normalCtx, normalCancel := context.WithTimeout(contextutil.WithQueryLabel(t.Context(), metrics.QueryLabel), time.Second)
	defer normalCancel()
	require.False(t, queueDeadline(normalCtx, now).IsZero())

	// Block the sole slot and hold an aged initial stage in the queue.
	gate, entered := make(chan struct{}), make(chan int, 1)
	blocker := launchRead(s, blockingRead(t.Context(), "search", 1, entered, gate))
	receive(t, entered)

	headBegin, err := s.BeginSQ(contextutil.WithQueryLabel(t.Context(), metrics.ReQueryLabel), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer headBegin.Payload.Close()
	headReq := blockingRead(headBegin.Payload.ctx, "query", 1, make(chan int, 1), closedGate())
	_, err = s.submitBatch(headBegin.Payload, []*stageRequest{headReq})
	require.NoError(t, err)

	s.mu.Lock()
	headReq.enqueued = time.Now().Add(-time.Second)
	s.mu.Unlock()

	// Ordinary query is immediately refused on admission.
	require.ErrorIs(t, s.enqueue(blockingRead(t.Context(), "query", 1, make(chan int, 1), closedGate())), merr.ErrServiceTooManyRequests)

	// ReQuery and DeleteQuery are admitted AND survive past the 20ms maxQueueWait cap.
	var results []<-chan error
	for _, label := range []string{metrics.ReQueryLabel, metrics.DeleteQueryLabel} {
		ctx := contextutil.WithQueryLabel(t.Context(), label)
		results = append(results, launchRead(s, blockingRead(ctx, "query", 1, make(chan int, 1), closedGate())))
	}
	// Wait longer than MaxQueueWait (20ms) before unblocking; exempt tasks must not expire.
	time.Sleep(40 * time.Millisecond)

	// Exemption does not lift caller cancellation or RPC deadlines.
	canceledCtx, cancel := context.WithCancel(contextutil.WithQueryLabel(t.Context(), metrics.ReQueryLabel))
	cancel()
	require.ErrorIs(t, s.enqueue(blockingRead(canceledCtx, "query", 1, make(chan int, 1), closedGate())), context.Canceled)

	expiredCtx, stop := context.WithDeadline(contextutil.WithQueryLabel(t.Context(), metrics.ReQueryLabel), time.Now().Add(-time.Millisecond))
	defer stop()
	require.ErrorIs(t, s.enqueue(blockingRead(expiredCtx, "query", 1, make(chan int, 1), closedGate())), context.DeadlineExceeded)

	close(gate)
	require.NoError(t, receive(t, blocker))
	for _, res := range results {
		require.NoError(t, receive(t, res))
	}
}

func TestSQSchedulerExpiredHeadCleanedBeforeAdmission(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "200ms")
	temporaryConfig(t, &cfg.QueueWaitSustainWindow, "0")

	s := NewSQScheduler(735, metrics.QueryNodeSQScheduler)
	defer s.Close()

	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	blocker := launchRead(s, blockingRead(t.Context(), "search", 1, entered, gate))
	receive(t, entered)

	headBegin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	defer headBegin.Payload.Close()
	headReq := blockingRead(headBegin.Payload.ctx, "query", 1, make(chan int, 1), closedGate())
	_, err = s.submitBatch(headBegin.Payload, []*stageRequest{headReq})
	require.NoError(t, err)

	// Pretend the head's queue budget expired before cancelLoop processed it.
	s.mu.Lock()
	now := time.Now()
	headReq.enqueued = now.Add(-500 * time.Millisecond)
	headBegin.Payload.queueExpires = now.Add(-100 * time.Millisecond)
	err = s.admitInitialBatchLocked(t.Context(), []*stageRequest{newStageRequest(t.Context(), "query", 1)}, now)
	s.mu.Unlock()
	require.NoError(t, err, "an already-expired head must be pruned rather than causing a false refusal")

	headBegin.Payload.Close()
	s.Close()
	require.True(t, viewerrorIsShutdown(receive(t, blocker)))
}

func TestInitialWaitTrackerUnlink(t *testing.T) {
	var tracker initialWaitTracker
	base := time.Unix(1_700_000_000, 0)
	a := &stageRequest{}
	b := &stageRequest{}
	c := &stageRequest{}

	tracker.push(a, base)
	tracker.push(b, base.Add(time.Millisecond))
	tracker.push(c, base.Add(2*time.Millisecond))
	require.Equal(t, 3, tracker.length)
	require.Same(t, a, tracker.headRequest())

	// Remove middle element: head stays a, tail stays c, b links cleared.
	require.True(t, tracker.remove(b))
	require.False(t, tracker.remove(b))
	require.Nil(t, b.waitPrev)
	require.Nil(t, b.waitNext)
	require.False(t, b.waitQueued)
	require.Equal(t, 2, tracker.length)
	require.Same(t, a, tracker.first)
	require.Same(t, c, tracker.last)
	require.Same(t, c, a.waitNext)
	require.Same(t, a, c.waitPrev)

	// Remove tail element: head and tail both become a.
	require.True(t, tracker.remove(c))
	require.Nil(t, c.waitPrev)
	require.Nil(t, c.waitNext)
	require.Equal(t, 1, tracker.length)
	require.Same(t, a, tracker.first)
	require.Same(t, a, tracker.last)
	require.Nil(t, a.waitNext)

	// Remove head element: list becomes empty.
	require.True(t, tracker.remove(a))
	require.Equal(t, 0, tracker.length)
	require.Nil(t, tracker.headRequest())
	require.Nil(t, tracker.last)
}

func TestSQSchedulerWaitTrackerUnlinksCanceledBehindStuckHead(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	setExecutionSlots(t, "1")
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0")

	s := NewSQScheduler(736, metrics.QueryNodeSQScheduler)
	defer s.Close()

	// Occupy the sole execution slot so queued work stays pending.
	gate, entered := make(chan struct{}), make(chan int, 1)
	blocker := launchRead(s, blockingRead(t.Context(), "search", 1, entered, gate))
	receive(t, entered)

	// Pin one live initial stage at the head of the queue.
	headEntered := make(chan int, 1)
	headBegin, err := s.BeginSQ(t.Context(), SQInput[SQMeta]{})
	require.NoError(t, err)
	headReq := blockingRead(headBegin.Payload.ctx, "query", 1, headEntered, closedGate())
	headStages, err := s.submitBatch(headBegin.Payload, []*stageRequest{headReq})
	require.NoError(t, err)

	// Repeatedly submit and cancel initial stages behind the pinned head.
	const canceledRuns = 64
	for range canceledRuns {
		reqCtx, cancel := context.WithCancel(t.Context())
		begin, err := s.BeginSQ(reqCtx, SQInput[SQMeta]{})
		require.NoError(t, err)
		req := blockingRead(begin.Payload.ctx, "search", 1, make(chan int, 1), closedGate())
		stages, err := s.submitBatch(begin.Payload, []*stageRequest{req})
		require.NoError(t, err)

		cancel()
		receive(t, stages[0].done)
		begin.Payload.Close()
		require.False(t, req.waitQueued, "canceled request must be unlinked immediately")
		require.Nil(t, req.waitPrev)
		require.Nil(t, req.waitNext)
	}

	s.mu.Lock()
	require.Equal(t, 1, s.cpuWait.length, "tracker must hold only the pinned head")
	require.Same(t, headReq, s.cpuWait.first)
	require.Same(t, headReq, s.cpuWait.last)
	require.Nil(t, headReq.waitPrev)
	require.Nil(t, headReq.waitNext)
	s.mu.Unlock()

	// Unblock the slot and let the pinned head drain cleanly.
	close(gate)
	require.NoError(t, receive(t, blocker))
	receive(t, headStages[0].done)
	headBegin.Payload.Close()

	s.mu.Lock()
	require.Equal(t, 0, s.cpuWait.length)
	require.Nil(t, s.cpuWait.first)
	require.Nil(t, s.cpuWait.last)
	s.mu.Unlock()
}

func viewerrorIsShutdown(err error) bool {
	return queueOutcome(err) == "shutdown"
}
