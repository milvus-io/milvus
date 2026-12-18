// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package task

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	mock "github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestTaskMetricsTracker_MinHeapOrderAndFix(t *testing.T) {
	tracker := newTaskMetricsTracker()
	base := time.Now().Add(-10 * time.Minute)

	// Out-of-order recovery insertion: older timestamp inserted after newer ones.
	tracker.trackPending(1, taskcommon.Index, taskcommon.Init, base.Add(3*time.Minute))
	tracker.trackPending(2, taskcommon.Index, taskcommon.Init, base.Add(1*time.Minute))
	tracker.trackPending(3, taskcommon.Index, taskcommon.Init, base.Add(2*time.Minute))

	checkOldestPending := func(wantID int64, wantTime time.Time, wantCount int) {
		t.Helper()
		var pBuf [8]oldestTaskSummary
		var rBuf [8]oldestTaskSummary
		var cBuf [16]stateCountSummary
		pending, running, _ := tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
		require.Len(t, pending, 1)
		assert.Empty(t, running)
		assert.Equal(t, wantID, pending[0].oldestTaskID)
		assert.Equal(t, wantTime, pending[0].oldestTime)
		assert.Equal(t, wantCount, pending[0].count)
	}

	checkOldestPending(2, base.Add(1*time.Minute), 3)

	// heap.Fix DOWN: demote current root (task 2) with a newer timestamp.
	tracker.trackPending(2, taskcommon.Index, taskcommon.Retry, base.Add(5*time.Minute))
	checkOldestPending(3, base.Add(2*time.Minute), 3)

	// heap.Fix UP: promote non-root (task 1) with an even older timestamp.
	tracker.trackPending(1, taskcommon.Index, taskcommon.Init, base.Add(30*time.Second))
	checkOldestPending(1, base.Add(30*time.Second), 3)

	// Running heap: insert out of order, then test heap.Fix DOWN and UP on TimeStart refresh.
	tracker.trackRunning(1, taskcommon.Index, taskcommon.InProgress, base.Add(4*time.Minute))
	tracker.trackRunning(2, taskcommon.Index, taskcommon.InProgress, base.Add(2*time.Minute))
	tracker.trackRunning(3, taskcommon.Index, taskcommon.Retry, base.Add(3*time.Minute))

	checkOldestRunning := func(wantID int64, wantTime time.Time, wantCount int) {
		t.Helper()
		var pBuf [8]oldestTaskSummary
		var rBuf [8]oldestTaskSummary
		var cBuf [16]stateCountSummary
		pending, running, _ := tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
		assert.Empty(t, pending)
		require.Len(t, running, 1)
		assert.Equal(t, wantID, running[0].oldestTaskID)
		assert.Equal(t, wantTime, running[0].oldestTime)
		assert.Equal(t, wantCount, running[0].count)
	}

	checkOldestRunning(2, base.Add(2*time.Minute), 3)

	// Refresh task 2's TimeStart to a newer time (e.g. re-dispatched) -> task 3 becomes oldest.
	tracker.trackRunning(2, taskcommon.Index, taskcommon.InProgress, base.Add(6*time.Minute))
	checkOldestRunning(3, base.Add(3*time.Minute), 3)

	// Move task 1 to an older TimeStart -> task 1 becomes oldest.
	tracker.trackRunning(1, taskcommon.Index, taskcommon.InProgress, base.Add(1*time.Minute))
	checkOldestRunning(1, base.Add(1*time.Minute), 3)

	// Remove all and verify zero state drift and empty heaps.
	tracker.remove(1)
	tracker.remove(2)
	tracker.remove(3)
	// Double remove is idempotent.
	tracker.remove(1)

	var pBuf [8]oldestTaskSummary
	var rBuf [8]oldestTaskSummary
	var cBuf [16]stateCountSummary
	pending, running, counts := tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
	assert.Empty(t, pending)
	assert.Empty(t, running)
	assert.Empty(t, counts)
	assert.Empty(t, tracker.entries)
	assert.Empty(t, tracker.stateCounts)
}

func TestTaskMetricsTracker_SuspendPreservesQueueTime(t *testing.T) {
	tracker := newTaskMetricsTracker()
	t0 := time.Now().Add(-5 * time.Minute)

	tracker.trackPending(10, taskcommon.Compaction, taskcommon.Init, t0)
	tracker.suspend(10)

	var pBuf [8]oldestTaskSummary
	var rBuf [8]oldestTaskSummary
	var cBuf [16]stateCountSummary
	pending, running, counts := tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
	assert.Empty(t, pending)
	assert.Empty(t, running)
	assert.Empty(t, counts)

	// Re-queueing with zero queueTime restores original t0.
	tracker.trackPending(10, taskcommon.Compaction, taskcommon.Retry, time.Time{})
	pending, _, counts = tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
	require.Len(t, pending, 1)
	assert.Equal(t, t0, pending[0].oldestTime)
	require.Len(t, counts, 1)
	assert.Equal(t, taskcommon.Retry, counts[0].state)
	assert.Equal(t, int64(1), counts[0].count)
}

func TestTaskMetricsTracker_ConcurrentZeroDrift(t *testing.T) {
	tracker := newTaskMetricsTracker()
	const workers = 16
	const tasksPerWorker = 200

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			baseID := int64(workerID * tasksPerWorker)
			taskType := taskcommon.Index
			if workerID%2 == 1 {
				taskType = taskcommon.Compaction
			}
			for i := 0; i < tasksPerWorker; i++ {
				id := baseID + int64(i) + 1
				now := time.Now().Add(-time.Duration(i) * time.Millisecond)
				tracker.trackPending(id, taskType, taskcommon.Init, now)
				tracker.trackPending(id, taskType, taskcommon.Init, now) // idempotent duplicate
				tracker.suspend(id)
				tracker.trackPending(id, taskType, taskcommon.Retry, time.Time{})
				tracker.trackRunning(id, taskType, taskcommon.InProgress, time.Now())
				tracker.updateState(id, taskcommon.InProgress)
				tracker.trackRunning(id, taskType, taskcommon.InProgress, time.Now().Add(time.Second))
				if i%3 == 0 {
					tracker.remove(id)
				}
			}
		}(w)
	}
	// Concurrent readers taking snapshots throughout mutations.
	stopReader := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		var pBuf [16]oldestTaskSummary
		var rBuf [16]oldestTaskSummary
		var cBuf [96]stateCountSummary
		for {
			select {
			case <-stopReader:
				return
			default:
				_, _, _ = tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
			}
		}
	}()

	wg.Wait()
	close(stopReader)
	readerWG.Wait()

	// Verify exact remaining count per type.
	expectedPerWorker := 0
	for i := 0; i < tasksPerWorker; i++ {
		if i%3 != 0 {
			expectedPerWorker++
		}
	}
	var pBuf [16]oldestTaskSummary
	var rBuf [16]oldestTaskSummary
	var cBuf [96]stateCountSummary
	pending, running, counts := tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
	assert.Empty(t, pending)
	assert.Len(t, running, 2)
	totalRemaining := int64(0)
	for _, sc := range counts {
		assert.Equal(t, taskcommon.InProgress, sc.state)
		assert.Equal(t, int64(expectedPerWorker*(workers/2)), sc.count)
		totalRemaining += sc.count
	}
	assert.Equal(t, int64(expectedPerWorker*workers), totalRemaining)
	assert.Len(t, tracker.entries, int(totalRemaining))

	// Remove remaining and confirm zero drift.
	for w := 0; w < workers; w++ {
		baseID := int64(w * tasksPerWorker)
		for i := 0; i < tasksPerWorker; i++ {
			tracker.remove(baseID + int64(i) + 1)
		}
	}
	pending, running, counts = tracker.snapshot(pBuf[:0], rBuf[:0], cBuf[:0])
	assert.Empty(t, pending)
	assert.Empty(t, running)
	assert.Empty(t, counts)
	assert.Empty(t, tracker.entries)
	assert.Empty(t, tracker.stateCounts)
}

func TestGlobalScheduler_UpdateTaskTimeMetricsAndTaskVersion(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskSlowThreshold.Key, "1")
	defer pt.Reset(pt.DataCoordCfg.TaskSlowThreshold.Key)

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 10},
	}).Once()

	s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer s.Stop()

	// Enqueue a pending task and a running task.
	pendingTask := NewMockTask(t)
	var pendingState atomic.Int32
	pendingState.Store(int32(taskcommon.Init))
	var versionCalls atomic.Int32
	pendingTask.EXPECT().GetTaskID().Return(int64(101)).Maybe()
	pendingTask.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	pendingTask.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return taskcommon.State(pendingState.Load())
	}).Maybe()
	pendingTask.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
	pendingTask.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	pendingTask.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	pendingTask.EXPECT().GetTaskVersion().RunAndReturn(func() int64 {
		versionCalls.Add(1)
		return 3
	}).Maybe()
	pendingTask.EXPECT().CreateTaskOnWorker(int64(1), cluster, mock.Anything).Run(func(int64, session.Cluster, taskcommon.Resource) {
		pendingState.Store(int32(taskcommon.InProgress))
	}).Once()
	pendingTask.EXPECT().QueryTaskOnWorker(cluster).Run(func(session.Cluster) {
		pendingState.Store(int32(taskcommon.Finished))
	}).Once()
	pendingTask.EXPECT().DropTaskOnWorker(cluster).Return().Once()

	runningTask := NewMockTask(t)
	runningTask.EXPECT().GetTaskID().Return(int64(102)).Maybe()
	runningTask.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
	runningTask.EXPECT().GetTaskState().Return(taskcommon.InProgress).Maybe()
	runningTask.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	runningTask.EXPECT().QueryTaskOnWorker(cluster).Return().Maybe()

	s.Enqueue(pendingTask)
	s.Enqueue(runningTask)
	// Make both tasks appear older than TaskSlowThreshold to exercise per-type summary warn paths.
	oldTime := time.Now().Add(-5 * time.Second)
	s.metrics.trackPending(101, taskcommon.Index, taskcommon.Init, oldTime)
	s.metrics.trackRunning(102, taskcommon.Compaction, taskcommon.InProgress, oldTime)

	// Calling updateTaskTimeMetrics repeatedly must NOT repeatedly observe TaskVersion.
	s.updateTaskTimeMetrics()
	s.updateTaskTimeMetrics()
	assert.Zero(t, versionCalls.Load(), "updateTaskTimeMetrics must not repeatedly observe TaskVersion for queued backlog")

	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Index, taskcommon.Init.String())))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Compaction, taskcommon.InProgress.String())))

	// Dispatching pendingTask observes TaskVersion once on transition and updates state counts.
	s.schedule()
	assert.Equal(t, int32(1), versionCalls.Load(), "TaskVersion must be observed once on dispatch transition")

	s.updateTaskTimeMetrics()
	assert.Equal(t, float64(0), testutil.ToFloat64(metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Index, taskcommon.Init.String())))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Index, taskcommon.InProgress.String())))

	// Finishing the task on worker must NOT observe TaskVersion a second time for the same attempt.
	s.check()
	assert.Equal(t, int32(1), versionCalls.Load(), "single-attempt successful task must observe TaskVersion once, not twice")
}

func TestGlobalScheduler_LocalNeedsWorkerObservesTaskVersionOnce(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 10},
	}).Times(2)

	s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer s.Stop()

	var versionCalls atomic.Int32
	base := NewMockTask(t)
	var state atomic.Int32
	state.Store(int32(taskcommon.Init))
	base.EXPECT().GetTaskID().Return(int64(1)).Maybe()
	base.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	base.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return taskcommon.State(state.Load()) }).Maybe()
	base.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	base.EXPECT().GetTaskSlot().Return(int64(1)).Once()
	base.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Once()
	base.EXPECT().GetTaskVersion().RunAndReturn(func() int64 {
		versionCalls.Add(1)
		return 1
	}).Maybe()
	base.EXPECT().CreateTaskOnWorker(int64(1), cluster, mock.Anything).Run(func(int64, session.Cluster, taskcommon.Resource) {
		state.Store(int32(taskcommon.InProgress))
	}).Once()

	reclassified := &coordinatorTestTask{
		MockTask: base,
		state:    &state,
	}
	reclassified.complete = func(context.Context) {
		reclassified.needsWorker = true
	}

	s.Enqueue(reclassified)

	// Round 1: local attempt returns LocalNeedsWorker without executing -> no TaskVersion observation yet.
	s.schedule()
	s.localWG.Wait()
	assert.Zero(t, versionCalls.Load(), "LocalNeedsWorker reclassification must not observe TaskVersion")
	require.Equal(t, []int64{1}, s.pendingTasks.TaskIDs())

	// Round 2: worker dispatch executes the task -> TaskVersion observed exactly once.
	s.schedule()
	assert.Equal(t, int32(1), versionCalls.Load(), "worker dispatch after LocalNeedsWorker must observe TaskVersion exactly once")
	assert.True(t, s.runningTasks.Contain(1))
}

func TestGlobalScheduler_LocalReadyBidirectionalDynamicFlip(t *testing.T) {
	t.Run("true to false re-verification evicts from localReady", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Once()
		s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer s.Stop()

		head := NewMockTask(t)
		head.EXPECT().GetTaskID().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		head.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		head.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		head.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()

		var completed atomic.Bool
		var canLocal atomic.Bool
		canLocal.Store(true)
		flippable := newDynamicCoordinatorTestTask(t, 2, &canLocal, func(_ context.Context, state *atomic.Int32) {
			completed.Store(true)
			state.Store(int32(taskcommon.Finished))
		})

		s.Enqueue(head)
		s.Enqueue(flippable)
		s.localReadyMu.Lock()
		_, inReady := s.localReady[2]
		s.localReadyMu.Unlock()
		require.True(t, inReady, "task initially CanCompleteOnCoordinator=true must enter localReady")

		// Flip true -> false before schedule runs.
		canLocal.Store(false)
		s.schedule()
		s.localWG.Wait()

		assert.False(t, completed.Load(), "task flipped to false must not complete locally")
		assert.NotNil(t, s.pendingTasks.Get(2), "task must remain in pendingTasks for worker dispatch")
		s.localReadyMu.Lock()
		_, inReady = s.localReady[2]
		s.localReadyMu.Unlock()
		assert.False(t, inReady, "evicted task must be removed from localReady")
	})

	t.Run("false to true detected across multi-round bounded fallback cursor", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer s.Stop()
		s.localScanInterval = time.Hour

		head := NewMockTask(t)
		head.EXPECT().GetTaskID().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		head.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		head.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		head.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		s.Enqueue(head)

		// Enqueue > localFallbackScanBudget filler tasks to verify multi-round cursor progress.
		const fillerCount = localFallbackScanBudget + 50
		for id := int64(2); id <= fillerCount+1; id++ {
			filler := NewMockTask(t)
			filler.EXPECT().GetTaskID().Return(id).Maybe()
			filler.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
			filler.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
			filler.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
			s.Enqueue(filler)
		}

		var completed atomic.Bool
		var canLocal atomic.Bool
		canLocal.Store(false)
		targetID := int64(fillerCount + 2)
		target := newDynamicCoordinatorTestTask(t, targetID, &canLocal, func(_ context.Context, state *atomic.Int32) {
			completed.Store(true)
			state.Store(int32(taskcommon.Finished))
		})
		s.Enqueue(target)

		// Initially not in localReady and interval not elapsed; blocked schedule does not complete it.
		s.schedule()
		s.localWG.Wait()
		assert.False(t, completed.Load())

		// Flip false -> true and expire localScanInterval so the bounded fallback cursor sweeps.
		canLocal.Store(true)
		s.lastLocalScan = time.Now().Add(-2 * time.Hour)
		// At most 2 rounds of budget=512 cover 563 tasks.
		for round := 0; round < 3 && !completed.Load(); round++ {
			s.schedule()
			s.localWG.Wait()
		}
		assert.True(t, completed.Load(), "bounded fallback cursor must discover false->true flip across rounds")
		assert.Nil(t, s.pendingTasks.Get(targetID))
	})

	t.Run("backed-off localReady tasks do not starve healthy local task", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "60")
		defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer s.Stop()
		s.localScanInterval = time.Hour

		head := NewMockTask(t)
		head.EXPECT().GetTaskID().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		head.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		head.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		head.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		s.Enqueue(head)

		// Seed 1,000 backed-off localReady tasks (> localReadyScanCap=512).
		const backoffCount = 1000
		notBefore := time.Now().Add(time.Minute)
		var canTrue atomic.Bool
		canTrue.Store(true)
		for id := int64(2); id <= backoffCount+1; id++ {
			bt := newDynamicCoordinatorTestTask(t, id, &canTrue, func(context.Context, *atomic.Int32) {
				t.Errorf("backed-off task %d must not execute before notBefore", id)
			})
			s.backoffs.Insert(id, &taskBackoff{failures: 1, notBefore: notBefore})
			s.Enqueue(bt)
		}

		var healthyDone atomic.Bool
		healthyID := int64(backoffCount + 2)
		healthy := newDynamicCoordinatorTestTask(t, healthyID, &canTrue, func(_ context.Context, state *atomic.Int32) {
			healthyDone.Store(true)
			state.Store(int32(taskcommon.Finished))
		})
		s.Enqueue(healthy)

		// Single schedule round must skip all 1,000 backed-off entries without
		// consuming localReadyScanCap and immediately complete the healthy task.
		s.schedule()
		s.localWG.Wait()
		assert.True(t, healthyDone.Load(), "healthy localReady task must not be starved by backed-off entries")
		assert.Nil(t, s.pendingTasks.Get(healthyID))
	})

	t.Run("false to true detected via scan interval expiry", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer s.Stop()
		s.localScanInterval = 10 * time.Millisecond

		head := NewMockTask(t)
		head.EXPECT().GetTaskID().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		head.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		head.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		head.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		s.Enqueue(head)

		var completed atomic.Bool
		var canLocal atomic.Bool
		canLocal.Store(false)
		target := newDynamicCoordinatorTestTask(t, 2, &canLocal, func(_ context.Context, state *atomic.Int32) {
			completed.Store(true)
			state.Store(int32(taskcommon.Finished))
		})
		s.Enqueue(target)

		canLocal.Store(true)
		s.lastLocalScan = time.Now().Add(-time.Second)
		s.schedule()
		s.localWG.Wait()
		assert.True(t, completed.Load(), "interval-triggered fallback scan must discover false->true flip")
	})

	t.Run("cursor wraps back to prefix when queue keeps growing during sweep", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
		s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer s.Stop()
		s.localScanInterval = time.Hour

		head := NewMockTask(t)
		head.EXPECT().GetTaskID().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		head.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		head.EXPECT().GetTaskSlot().Return(int64(1)).Maybe()
		head.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		head.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		s.Enqueue(head)

		// Place target at ID 2 so it stays in the min-heap prefix.
		var completed atomic.Bool
		var canLocal atomic.Bool
		canLocal.Store(false)
		prefixTarget := newDynamicCoordinatorTestTask(t, 2, &canLocal, func(_ context.Context, state *atomic.Int32) {
			completed.Store(true)
			state.Store(int32(taskcommon.Finished))
		})
		s.Enqueue(prefixTarget)

		nextID := int64(3)
		enqueueFillers := func(count int) {
			for i := 0; i < count; i++ {
				id := nextID
				nextID++
				filler := NewMockTask(t)
				filler.EXPECT().GetTaskID().Return(id).Maybe()
				filler.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
				filler.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
				filler.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
				s.Enqueue(filler)
			}
		}

		// Initial queue size > localFallbackScanBudget so sweep 1 spans 2 rounds.
		enqueueFillers(localFallbackScanBudget + 50)

		// Start sweep 1 while prefixTarget is still non-local; round 1 moves cursor to 512.
		s.lastLocalScan = time.Now().Add(-2 * time.Hour)
		s.schedule()
		s.localWG.Wait()
		assert.False(t, completed.Load())
		require.True(t, s.localScanInProgress)
		require.Equal(t, localFallbackScanBudget, s.localScanCursor)

		// Flip prefixTarget to local-ready after round 1 passed the prefix, while
		// growing the queue faster than the scan budget.
		canLocal.Store(true)
		enqueueFillers(localFallbackScanBudget * 2)

		// Round 2 exhausts sweep 1's remaining budget and must wrap localScanCursor back to 0
		// even though the queue grew well past cursor + budget.
		s.schedule()
		s.localWG.Wait()
		assert.False(t, s.localScanInProgress, "sweep must finish boundedly even when queue grows")
		assert.Zero(t, s.localScanCursor, "cursor must wrap to 0 when sweep budget is exhausted")

		// Even with continued queue growth, the next sweep starts at 0 and scans the prefix.
		enqueueFillers(localFallbackScanBudget)
		s.lastLocalScan = time.Now().Add(-2 * time.Hour)
		s.schedule()
		s.localWG.Wait()
		assert.True(t, completed.Load(), "wrapped sweep must revisit prefix and complete target")
		assert.Nil(t, s.pendingTasks.Get(2))
	})
}

type dynamicCoordinatorTestTask struct {
	*MockTask
	state    *atomic.Int32
	canLocal *atomic.Bool
	complete func(context.Context)
}

func (t *dynamicCoordinatorTestTask) CanCompleteOnCoordinator() bool {
	return t.canLocal.Load()
}

func (t *dynamicCoordinatorTestTask) CompleteOnCoordinator(ctx context.Context, _ session.Cluster) CoordinatorResult {
	t.complete(ctx)
	if t.GetTaskState() == taskcommon.Init {
		return LocalRetry
	}
	return LocalCompleted
}

func newDynamicCoordinatorTestTask(
	t *testing.T,
	id int64,
	canLocal *atomic.Bool,
	complete func(context.Context, *atomic.Int32),
) *dynamicCoordinatorTestTask {
	t.Helper()
	base := NewMockTask(t)
	var state atomic.Int32
	state.Store(int32(taskcommon.Init))
	base.EXPECT().GetTaskID().Return(id).Maybe()
	base.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	base.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return taskcommon.State(state.Load()) }).Maybe()
	base.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	base.EXPECT().GetTaskVersion().Return(int64(1)).Maybe()
	return &dynamicCoordinatorTestTask{
		MockTask: base,
		state:    &state,
		canLocal: canLocal,
		complete: func(ctx context.Context) { complete(ctx, &state) },
	}
}

type stressSyncTask struct {
	id        int64
	taskType  taskcommon.Type
	state     atomic.Int32
	attempts  atomic.Int32
	canLocal  bool
	queueTime atomic.Int64
}

func (t *stressSyncTask) GetTaskID() int64               { return t.id }
func (t *stressSyncTask) GetTaskType() taskcommon.Type   { return t.taskType }
func (t *stressSyncTask) GetTaskState() taskcommon.State { return taskcommon.State(t.state.Load()) }
func (t *stressSyncTask) GetTaskSlot() int64             { return 1 }
func (t *stressSyncTask) GetTaskResource() taskcommon.Resource {
	return taskcommon.Resource{CPU: 1, Memory: 1}
}

func (t *stressSyncTask) SetTaskTime(tt taskcommon.TimeType, tm time.Time) {
	if tt == taskcommon.TimeQueue {
		t.queueTime.Store(tm.UnixNano())
	}
}

func (t *stressSyncTask) GetTaskTime(taskcommon.TimeType) time.Time {
	return time.Unix(0, t.queueTime.Load())
}

func (t *stressSyncTask) GetTaskVersion() int64 { return int64(t.attempts.Load()) }

func (t *stressSyncTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {
	n := t.attempts.Add(1)
	switch n % 3 {
	case 1:
		t.state.Store(int32(taskcommon.InProgress))
	case 2:
		t.state.Store(int32(taskcommon.Init))
	default:
		t.state.Store(int32(taskcommon.Finished))
	}
}

func (t *stressSyncTask) QueryTaskOnWorker(session.Cluster) {
	n := t.attempts.Add(1)
	if n%2 == 0 {
		t.state.Store(int32(taskcommon.Finished))
	} else {
		t.state.Store(int32(taskcommon.Retry))
	}
}

func (t *stressSyncTask) DropTaskOnWorker(session.Cluster) {}

func (t *stressSyncTask) CanCompleteOnCoordinator() bool { return t.canLocal }

func (t *stressSyncTask) CompleteOnCoordinator(context.Context, session.Cluster) CoordinatorResult {
	if t.attempts.Add(1) == 1 {
		return LocalRetry
	}
	t.state.Store(int32(taskcommon.Finished))
	return LocalCompleted
}

type stressCluster struct {
	session.Cluster
}

func (c *stressCluster) QuerySlot() map[int64]*session.WorkerSlots {
	return map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 64},
	}
}

// TestGlobalScheduler_ConcurrentLifecycleNoZombies stresses concurrent schedule,
// execPool, check(syncEntries), RemoveTask, and AbortAndRemoveTask with zero
// retry backoff to verify exclusive per-task locking and publish ordering leave
// zero zombie entries in taskMetricsTracker or localReady.
func TestGlobalScheduler_ConcurrentLifecycleNoZombies(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)

	s := NewGlobalTaskScheduler(context.Background(), &stressCluster{}).(*globalTaskScheduler)
	s.queryPollInterval = 0

	const totalTasks = 400
	for id := int64(1); id <= totalTasks; id++ {
		tk := &stressSyncTask{
			id:       id,
			taskType: taskcommon.Compaction,
			canLocal: id%5 == 0,
		}
		if id%4 == 0 {
			tk.state.Store(int32(taskcommon.InProgress))
		} else {
			tk.state.Store(int32(taskcommon.Init))
		}
		s.Enqueue(tk)
	}

	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopWorkers:
				return
			default:
				s.schedule()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopWorkers:
				return
			default:
				s.check()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for id := int64(1); id <= totalTasks; id++ {
			switch id % 3 {
			case 0:
				s.RemoveTask(id)
			case 1:
				s.AbortAndRemoveTask(id)
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()

	time.Sleep(150 * time.Millisecond)
	close(stopWorkers)
	wg.Wait()
	s.Stop()

	// Remove any surviving tasks after loops stop.
	for id := int64(1); id <= totalTasks; id++ {
		s.RemoveTask(id)
	}

	s.metrics.mu.Lock()
	assert.Empty(t, s.metrics.entries, "metrics.entries must have zero zombies")
	assert.Empty(t, s.metrics.stateCounts, "metrics.stateCounts must have zero zombies")
	for taskType, h := range s.metrics.pendingHeaps {
		assert.Zero(t, h.Len(), "pendingHeap[%s] must be empty", taskType)
	}
	for taskType, h := range s.metrics.runningHeaps {
		assert.Zero(t, h.Len(), "runningHeap[%s] must be empty", taskType)
	}
	s.metrics.mu.Unlock()

	s.localReadyMu.Lock()
	assert.Empty(t, s.localReady, "localReady must have zero zombies")
	s.localReadyMu.Unlock()
	assert.Zero(t, s.pendingTasks.TaskCount())
	assert.Zero(t, s.tasks.Len())
}

func BenchmarkUpdateTaskTimeMetrics(b *testing.B) {
	s := NewGlobalTaskScheduler(context.Background(), &stressCluster{}).(*globalTaskScheduler)
	defer s.Stop()

	allStates := []taskcommon.State{
		taskcommon.None,
		taskcommon.Init,
		taskcommon.InProgress,
		taskcommon.Finished,
		taskcommon.Failed,
		taskcommon.Retry,
	}
	now := time.Now()
	var id int64 = 1
	for _, taskType := range taskcommon.TypeList {
		for _, state := range allStates {
			if state == taskcommon.InProgress {
				s.metrics.trackRunning(id, taskType, state, now)
			} else {
				s.metrics.trackPending(id, taskType, state, now)
			}
			id++
		}
	}

	b.Run("SnapshotAllTypeStates", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var (
				pendingBuf [16]oldestTaskSummary
				runningBuf [16]oldestTaskSummary
				countsBuf  [96]stateCountSummary
			)
			pending, running, counts := s.metrics.snapshot(
				pendingBuf[:0],
				runningBuf[:0],
				countsBuf[:0],
			)
			if len(pending) != len(taskcommon.TypeList) || len(running) != len(taskcommon.TypeList) || len(counts) != len(taskcommon.TypeList)*len(allStates) {
				b.Fatalf("unexpected snapshot lengths: pending=%d running=%d counts=%d", len(pending), len(running), len(counts))
			}
		}
	})

	b.Run("Full", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s.updateTaskTimeMetrics()
		}
	})
}
