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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	mock "github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func init() {
	paramtable.Init()
}

func TestGlobalScheduler_Enqueue(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster)

	task := NewMockTask(t)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	task.EXPECT().GetTaskID().Return(1)
	task.EXPECT().GetTaskState().Return(taskcommon.Init)
	task.EXPECT().GetTaskType().Return(taskcommon.Compaction)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	scheduler.Enqueue(task)
	assert.Equal(t, 1, len(scheduler.(*globalTaskScheduler).pendingTasks.TaskIDs()))
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Compaction))
	scheduler.Enqueue(task)
	assert.Equal(t, 1, len(scheduler.(*globalTaskScheduler).pendingTasks.TaskIDs()))
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Compaction))

	task = NewMockTask(t)
	task.EXPECT().GetTaskID().Return(2)
	task.EXPECT().GetTaskState().Return(taskcommon.InProgress)
	task.EXPECT().GetTaskType().Return(taskcommon.Compaction)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	scheduler.Enqueue(task)
	assert.Equal(t, 1, scheduler.(*globalTaskScheduler).runningTasks.Len())
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Compaction))
	scheduler.Enqueue(task)
	assert.Equal(t, 1, scheduler.(*globalTaskScheduler).runningTasks.Len())
}

func TestGlobalScheduler_GetPendingTaskCountIsScopedByTaskType(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster)

	enqueue := func(taskID int64, taskType taskcommon.Type) {
		task := NewMockTask(t)
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		task.EXPECT().GetTaskID().Return(taskID)
		task.EXPECT().GetTaskState().Return(taskcommon.Init)
		task.EXPECT().GetTaskType().Return(taskType)
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
		scheduler.Enqueue(task)
	}

	enqueue(1, taskcommon.Stats)
	enqueue(2, taskcommon.Compaction)
	enqueue(3, taskcommon.Index)
	enqueue(4, taskcommon.Compaction)

	// An index/compaction backlog must not consume the stats admission budget.
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Stats))
	assert.Equal(t, 2, scheduler.GetPendingTaskCount(taskcommon.Compaction))
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Index))
}

func TestGlobalScheduler_PendingIndexLifecycle(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}).Once()
	s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer s.Stop()
	task := NewMockTask(t)
	state := taskcommon.Init
	task.EXPECT().GetTaskID().Return(1)
	task.EXPECT().GetTaskType().Return(taskcommon.Index)
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return state })
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	task.EXPECT().GetTaskSlot().Return(1)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1})
	task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).Run(func(int64, session.Cluster, taskcommon.Resource) {
		assert.Equal(t, 1, s.GetPendingTaskCount(taskcommon.Index), "Pop must not release capacity")
		state = taskcommon.InProgress
	}).Once()
	task.EXPECT().QueryTaskOnWorker(cluster).Run(func(session.Cluster) {
		state = taskcommon.Init
	}).Once()
	s.Enqueue(task)
	s.Enqueue(task)
	require.Equal(t, 1, s.GetPendingTaskCount(taskcommon.Index))
	s.schedule()
	require.Zero(t, s.GetPendingTaskCount(taskcommon.Index))
	s.check()
	require.Equal(t, 1, s.GetPendingTaskCount(taskcommon.Index))
	s.RemoveTask(1)
	s.RemoveTask(1)
	require.Zero(t, s.GetPendingTaskCount(taskcommon.Index))
	state = taskcommon.InProgress
	s.Enqueue(task)
	s.RemoveTask(1)
	require.Zero(t, s.GetPendingTaskCount(taskcommon.Index))
}

func TestGlobalScheduler_GetPendingTaskCountIncludesBackoff(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "60")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)

	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster)
	globalScheduler := scheduler.(*globalTaskScheduler)

	tasks := make(map[int64]Task)
	for taskID := int64(1); taskID <= 2; taskID++ {
		task := NewMockTask(t)
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		task.EXPECT().GetTaskID().Return(taskID)
		task.EXPECT().GetTaskState().Return(taskcommon.Init)
		task.EXPECT().GetTaskType().Return(taskcommon.Stats)
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
		scheduler.Enqueue(task)
		tasks[taskID] = task
	}

	// A task waiting on its retry backoff still occupies queue depth: excluding it
	// would let a worker-side failure storm silently disable the admission gate.
	globalScheduler.recordTaskFailure(tasks[2])
	assert.Equal(t, 2, scheduler.GetPendingTaskCount(taskcommon.Stats))
}

func TestGlobalScheduler_AbortAndRemoveTask(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster)

	task := NewMockTask(t)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	task.EXPECT().GetTaskID().Return(1)
	task.EXPECT().GetTaskState().Return(taskcommon.Init)
	task.EXPECT().GetTaskType().Return(taskcommon.Compaction)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	task.EXPECT().DropTaskOnWorker(mock.Anything).Return()
	scheduler.Enqueue(task)
	assert.Equal(t, 1, len(scheduler.(*globalTaskScheduler).pendingTasks.TaskIDs()))
	scheduler.AbortAndRemoveTask(1)
	assert.Equal(t, 0, len(scheduler.(*globalTaskScheduler).pendingTasks.TaskIDs()))

	task = NewMockTask(t)
	task.EXPECT().GetTaskID().Return(2)
	task.EXPECT().GetTaskState().Return(taskcommon.InProgress)
	task.EXPECT().GetTaskType().Return(taskcommon.Compaction)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	task.EXPECT().DropTaskOnWorker(mock.Anything).Return()
	scheduler.Enqueue(task)
	assert.Equal(t, 1, scheduler.(*globalTaskScheduler).runningTasks.Len())
	scheduler.AbortAndRemoveTask(2)
	assert.Equal(t, 0, scheduler.(*globalTaskScheduler).runningTasks.Len())
}

func newFinalizeTestTask(t *testing.T, initial taskcommon.State) (*MockTask, *atomic.Int32) {
	t.Helper()
	state := &atomic.Int32{}
	state.Store(int32(initial))
	task := NewMockTask(t)
	task.EXPECT().GetTaskID().Return(int64(1))
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return taskcommon.State(state.Load())
	})
	task.EXPECT().GetTaskType().Return(taskcommon.Import)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	return task, state
}

func TestGlobalScheduler_FinalizeRemovesOwnershipBeforeCleanup(t *testing.T) {
	for _, initial := range []taskcommon.State{taskcommon.Init, taskcommon.InProgress} {
		t.Run(initial.String(), func(t *testing.T) {
			scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)
			task, state := newFinalizeTestTask(t, initial)
			scheduler.Enqueue(task)
			scheduler.backoffs.Insert(1, &taskBackoff{failures: 1})

			cleaned := false
			scheduler.Finalize(1, func() {
				assert.Nil(t, scheduler.pendingTasks.Get(1))
				assert.False(t, scheduler.runningTasks.Contain(1))
				assert.False(t, scheduler.backoffs.Contain(1))
				state.Store(int32(taskcommon.Failed))
				cleaned = true
			})
			assert.True(t, cleaned)
			// Finalize leaves worker cleanup to its caller; it must not issue a
			// separate best-effort Drop before the latest assignment is re-read.
			task.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)
		})
	}
}

func TestGlobalScheduler_FinalizeWaitsForInFlightCreate(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{10: {AvailableSlots: 1}}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	task, state := newFinalizeTestTask(t, taskcommon.Init)
	task.EXPECT().GetTaskSlot().Return(int64(1))
	createStarted := make(chan struct{})
	releaseCreate := make(chan struct{})
	task.EXPECT().CreateTaskOnWorker(int64(10), cluster, mock.Anything).Run(func(int64, session.Cluster, taskcommon.Resource) {
		close(createStarted)
		<-releaseCreate
		state.Store(int32(taskcommon.InProgress))
	}).Once()
	scheduler.Enqueue(task)
	scheduleDone := make(chan struct{})
	go func() { scheduler.schedule(); close(scheduleDone) }()
	<-createStarted

	finalizeStarted := make(chan struct{})
	finalizeDone := make(chan struct{})
	go func() {
		close(finalizeStarted)
		scheduler.Finalize(1, func() {
			assert.Equal(t, taskcommon.InProgress, task.GetTaskState())
			assert.False(t, scheduler.runningTasks.Contain(1))
			state.Store(int32(taskcommon.Failed))
		})
		close(finalizeDone)
	}()
	<-finalizeStarted
	select {
	case <-finalizeDone:
		t.Error("cleanup ran before the Create callback finished")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseCreate)
	<-scheduleDone
	<-finalizeDone
	assert.Equal(t, taskcommon.Failed, task.GetTaskState())
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalScheduler_FinalizeStopsQueuedCreate(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{10: {AvailableSlots: 1}}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	task, state := newFinalizeTestTask(t, taskcommon.Init)
	task.EXPECT().GetTaskSlot().Return(int64(1))
	callbackQueued := make(chan struct{})
	releaseCallback := make(chan struct{})
	scheduler.execPool.Release()
	scheduler.execPool = conc.NewPool[struct{}](1, conc.WithPreHandler(func() {
		close(callbackQueued)
		<-releaseCallback
	}))
	defer scheduler.execPool.Release()
	scheduler.Enqueue(task)
	scheduleDone := make(chan struct{})
	go func() { scheduler.schedule(); close(scheduleDone) }()
	<-callbackQueued

	scheduler.Finalize(1, func() { state.Store(int32(taskcommon.Failed)) })
	close(releaseCallback)
	<-scheduleDone
	task.AssertNotCalled(t, "CreateTaskOnWorker", mock.Anything, mock.Anything, mock.Anything)
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalScheduler_FinalizeStopsQueuedQuery(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement=%t", replace), func(t *testing.T) {
			scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)
			task, _ := newFinalizeTestTask(t, taskcommon.InProgress)
			callbackQueued := make(chan struct{})
			releaseCallback := make(chan struct{})
			scheduler.checkPool.Release()
			scheduler.checkPool = conc.NewPool[struct{}](1, conc.WithPreHandler(func() {
				close(callbackQueued)
				<-releaseCallback
			}))
			defer scheduler.checkPool.Release()
			scheduler.Enqueue(task)
			checkDone := make(chan struct{})
			go func() { scheduler.check(); close(checkDone) }()
			<-callbackQueued

			scheduler.Finalize(1, func() {})
			var replacement *MockTask
			if replace {
				replacement, _ = newFinalizeTestTask(t, taskcommon.InProgress)
				scheduler.Enqueue(replacement)
			}
			close(releaseCallback)
			<-checkDone
			task.AssertNotCalled(t, "QueryTaskOnWorker", mock.Anything)
			task.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)
			assert.Zero(t, scheduler.pendingTasks.TaskCount())
			if replace {
				current, ok := scheduler.runningTasks.Get(1)
				require.True(t, ok)
				assert.Same(t, replacement, current.(*scheduledTask).Task)
			} else {
				assert.Zero(t, scheduler.runningTasks.Len())
			}
		})
	}
}

func TestGlobalScheduler_FinalizeStopsNoSlotRequeue(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	task, state := newFinalizeTestTask(t, taskcommon.Init)
	calculatingSlot := make(chan struct{})
	releaseSlot := make(chan struct{})
	task.EXPECT().GetTaskSlot().RunAndReturn(func() int64 {
		close(calculatingSlot)
		<-releaseSlot
		return 1
	}).Once()
	scheduler.Enqueue(task)
	scheduleDone := make(chan struct{})
	go func() { scheduler.schedule(); close(scheduleDone) }()
	<-calculatingSlot

	finalizeStarted := make(chan struct{})
	finalizeDone := make(chan struct{})
	go func() {
		close(finalizeStarted)
		scheduler.Finalize(1, func() { state.Store(int32(taskcommon.Failed)) })
		close(finalizeDone)
	}()
	<-finalizeStarted
	// Before the fix, Finalize completes while slot calculation is outside
	// the task lock, then the no-slot branch resurrects the task. With the
	// lock, Finalize waits and removes the requeued task after this round.
	select {
	case <-finalizeDone:
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseSlot)
	<-scheduleDone
	<-finalizeDone
	assert.Nil(t, scheduler.pendingTasks.Get(1))
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalScheduler_FinalizeStopsDelayedRequeue(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	task, state := newFinalizeTestTask(t, taskcommon.Init)
	scheduler.Enqueue(task)
	scheduler.backoffs.Insert(1, &taskBackoff{notBefore: time.Now().Add(time.Hour)})

	// The second task pauses this round after task 1 has moved into delayed,
	// before the scheduler gets to its delayed-task requeue loop.
	secondTask := NewMockTask(t)
	secondTask.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	secondTask.EXPECT().GetTaskID().Return(int64(2))
	secondTask.EXPECT().GetTaskState().Return(taskcommon.Init)
	secondTask.EXPECT().GetTaskType().Return(taskcommon.Import)
	secondTask.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	secondPopped := make(chan struct{})
	releaseSecond := make(chan struct{})
	secondTask.EXPECT().GetTaskSlot().RunAndReturn(func() int64 {
		close(secondPopped)
		<-releaseSecond
		return 1
	}).Once()
	scheduler.Enqueue(secondTask)
	scheduleDone := make(chan struct{})
	go func() { scheduler.schedule(); close(scheduleDone) }()
	<-secondPopped
	scheduler.Finalize(1, func() { state.Store(int32(taskcommon.Failed)) })
	close(releaseSecond)
	<-scheduleDone
	assert.Nil(t, scheduler.pendingTasks.Get(1))
	assert.Same(t, secondTask, scheduler.pendingTasks.Get(2).(*scheduledTask).Task)
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalScheduler_FinalizeStopsSlotCalculationAfterPop(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{10: {AvailableSlots: 1}}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	state := &atomic.Int32{}
	state.Store(int32(taskcommon.Init))
	var armed atomic.Bool
	var identityReads atomic.Int32
	taskPopped := make(chan struct{})
	releasePopped := make(chan struct{})
	task := NewMockTask(t)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	task.EXPECT().GetTaskID().RunAndReturn(func() int64 {
		// Pop's first identity read removes the task from its queue map.
		// The next read happens after Pop returns, before taking its key lock.
		if armed.Load() && identityReads.Add(1) == 2 {
			close(taskPopped)
			<-releasePopped
		}
		return 1
	})
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return taskcommon.State(state.Load())
	})
	task.EXPECT().GetTaskType().Return(taskcommon.Import)
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	var slotCalculations atomic.Int32
	task.EXPECT().GetTaskSlot().RunAndReturn(func() int64 {
		// Real import slot calculation dereferences the job. GC has removed
		// it by this point, so reaching this call would panic in production.
		slotCalculations.Add(1)
		return 1
	}).Maybe()
	scheduler.Enqueue(task)
	armed.Store(true)
	scheduleDone := make(chan struct{})
	go func() { scheduler.schedule(); close(scheduleDone) }()
	<-taskPopped

	scheduler.Finalize(1, func() { state.Store(int32(taskcommon.Failed)) })
	close(releasePopped)
	<-scheduleDone
	assert.Zero(t, slotCalculations.Load())
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalScheduler_pickNode(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)

	// Tie: either node may be returned, but the most-available is always picked.
	tie := newNodeSlotHeap(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 30},
		2: {NodeID: 2, AvailableSlots: 30},
	})
	nodeID := scheduler.pickNode(tie, 1)
	assert.True(t, nodeID == int64(1) || nodeID == int64(2))

	// Least-loaded selection: node 2 has more available slots, so it wins even
	// though node 1 also fits and might be iterated first in the map.
	leastLoaded := newNodeSlotHeap(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 20},
		2: {NodeID: 2, AvailableSlots: 80},
	})
	assert.Equal(t, int64(2), scheduler.pickNode(leastLoaded, 10))

	// Route by the QuerySlot map key instead of relying on WorkerSlots.NodeID.
	keyOnly := map[int64]*session.WorkerSlots{
		10: {AvailableSlots: 20},
		20: {AvailableSlots: 80},
	}
	assert.Equal(t, int64(20), scheduler.pickNode(newNodeSlotHeap(keyOnly), 10))
	assert.Equal(t, int64(70), keyOnly[20].AvailableSlots)

	// Fallback: no node can fully satisfy the request, pick the most-available
	// node and drain its slots to 0.
	noEnough := map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 20},
		2: {NodeID: 2, AvailableSlots: 30},
	}
	noEnoughHeap := newNodeSlotHeap(noEnough)
	assert.Equal(t, int64(2), scheduler.pickNode(noEnoughHeap, 100))
	assert.Equal(t, int64(0), noEnough[2].AvailableSlots)

	// Single node: slots decrement across successive picks, then fall back.
	single := map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100},
	}
	singleHeap := newNodeSlotHeap(single)
	assert.Equal(t, int64(1), scheduler.pickNode(singleHeap, 10))
	assert.Equal(t, int64(90), single[1].AvailableSlots)
	assert.Equal(t, int64(1), scheduler.pickNode(singleHeap, 10))
	assert.Equal(t, int64(80), single[1].AvailableSlots)
	assert.Equal(t, int64(1), scheduler.pickNode(singleHeap, 100)) // 80 < 100, fallback
	assert.Equal(t, int64(0), single[1].AvailableSlots)

	// No available slots at all.
	empty := newNodeSlotHeap(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 0},
		2: {NodeID: 2, AvailableSlots: 0},
	})
	assert.Equal(t, int64(NullNodeID), scheduler.pickNode(empty, 1))

	// Zero-slot cleanup work should still be dispatched even when every node is
	// exhausted, and it should not consume any slots.
	zeroSlot := map[int64]*session.WorkerSlots{
		10: {AvailableSlots: 0},
		20: {AvailableSlots: 0},
	}
	zeroSlotHeap := newNodeSlotHeap(zeroSlot)
	nodeID = scheduler.pickNode(zeroSlotHeap, 0)
	assert.True(t, nodeID == int64(10) || nodeID == int64(20))
	assert.Equal(t, int64(0), zeroSlot[10].AvailableSlots)
	assert.Equal(t, int64(0), zeroSlot[20].AvailableSlots)
	assert.Equal(t, int64(NullNodeID), scheduler.pickNode(zeroSlotHeap, 1))

	// Empty cluster.
	assert.Equal(t, int64(NullNodeID), scheduler.pickNode(newNodeSlotHeap(nil), 1))
}

// TestGlobalScheduler_pickNode_Balancing verifies that successive picks spread
// tasks evenly across nodes (water-filling) instead of packing one node first.
func TestGlobalScheduler_pickNode_Balancing(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)

	nodes := map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100},
		2: {NodeID: 2, AvailableSlots: 100},
		3: {NodeID: 3, AvailableSlots: 100},
	}
	slotHeap := newNodeSlotHeap(nodes)

	assigned := map[int64]int{}
	// Each task needs 10 slots; 30 tasks should be spread 10 per node.
	for i := 0; i < 30; i++ {
		nodeID := scheduler.pickNode(slotHeap, 10)
		assert.NotEqual(t, int64(NullNodeID), nodeID)
		assigned[nodeID]++
	}

	for nodeID, ws := range nodes {
		assert.Equal(t, 10, assigned[nodeID], "node %d should receive an even share", nodeID)
		assert.Equal(t, int64(0), ws.AvailableSlots, "node %d should be fully drained", nodeID)
	}

	// All nodes are now empty: further picks return NullNodeID.
	assert.Equal(t, int64(NullNodeID), scheduler.pickNode(slotHeap, 1))
}

func TestGlobalScheduler_pickNode_MixedTaskSizes(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)

	nodes := map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100},
		2: {NodeID: 2, AvailableSlots: 80},
		3: {NodeID: 3, AvailableSlots: 60},
	}
	slotHeap := newNodeSlotHeap(nodes)

	assert.Equal(t, int64(1), scheduler.pickNode(slotHeap, 30))
	assert.Equal(t, int64(2), scheduler.pickNode(slotHeap, 70))
	assert.Equal(t, int64(1), scheduler.pickNode(slotHeap, 50))
	assert.Equal(t, int64(3), scheduler.pickNode(slotHeap, 90))

	assert.Equal(t, int64(20), nodes[1].AvailableSlots)
	assert.Equal(t, int64(10), nodes[2].AvailableSlots)
	assert.Equal(t, int64(0), nodes[3].AvailableSlots)
}

func TestGlobalScheduler_TestSchedule(t *testing.T) {
	newCluster := func() session.Cluster {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {
				NodeID:         1,
				AvailableSlots: 100,
			},
			2: {
				NodeID:         2,
				AvailableSlots: 100,
			},
		}).Maybe()
		return cluster
	}

	newTask := func() *MockTask {
		task := NewMockTask(t)
		task.EXPECT().GetTaskID().Return(1).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		task.EXPECT().GetTaskSlot().Return(1).Maybe()
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		return task
	}

	t.Run("task retry when CreateTaskOnWorker", func(t *testing.T) {
		scheduler := NewGlobalTaskScheduler(context.TODO(), newCluster())
		scheduler.Start()
		defer scheduler.Stop()

		task := newTask()
		var stateCounter atomic.Int32

		// Set initial state
		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			counter := stateCounter.Load()
			if counter == 0 {
				return taskcommon.Init
			}
			return taskcommon.Retry
		}).Maybe()

		task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
			stateCounter.Store(1) // Mark that CreateTaskOnWorker was called
		}).Maybe()

		scheduler.Enqueue(task)
		assert.Eventually(t, func() bool {
			s := scheduler.(*globalTaskScheduler)
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			return task.GetTaskState() == taskcommon.Retry &&
				s.runningTasks.Len() == 0 && len(s.pendingTasks.TaskIDs()) == 1
		}, 10*time.Second, 10*time.Millisecond)
	})

	t.Run("task retry when QueryTaskOnWorker", func(t *testing.T) {
		scheduler := NewGlobalTaskScheduler(context.TODO(), newCluster())
		scheduler.Start()
		defer scheduler.Stop()

		task := newTask()
		var stateCounter atomic.Int32

		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			counter := stateCounter.Load()
			switch counter {
			case 0:
				return taskcommon.Init
			case 1:
				return taskcommon.InProgress
			default:
				return taskcommon.Retry
			}
		}).Maybe()

		task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
			stateCounter.Store(1) // CreateTaskOnWorker called
		}).Maybe()

		task.EXPECT().QueryTaskOnWorker(mock.Anything).Run(func(cluster session.Cluster) {
			stateCounter.Store(2) // QueryTaskOnWorker called
		}).Maybe()

		scheduler.Enqueue(task)
		assert.Eventually(t, func() bool {
			s := scheduler.(*globalTaskScheduler)
			s.mu.RLock(1)
			defer s.mu.RUnlock(1)
			return stateCounter.Load() >= 2 && s.runningTasks.Len() == 0
		}, 10*time.Second, 10*time.Millisecond)
	})

	t.Run("zero slot task dispatched when nodes exhausted", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			10: {AvailableSlots: 0},
			20: {AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
		task := NewMockTask(t)
		task.EXPECT().GetTaskID().Return(1).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		task.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		task.EXPECT().GetTaskSlot().Return(int64(0)).Once()
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()

		var dispatched atomic.Bool
		task.EXPECT().CreateTaskOnWorker(mock.MatchedBy(func(nodeID int64) bool {
			return nodeID == 10 || nodeID == 20
		}), mock.Anything, mock.Anything).Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
			dispatched.Store(true)
		}).Once()

		scheduler.Enqueue(task)
		scheduler.schedule()

		assert.True(t, dispatched.Load())
	})

	t.Run("normal case", func(t *testing.T) {
		scheduler := NewGlobalTaskScheduler(context.TODO(), newCluster())
		scheduler.Start()
		defer scheduler.Stop()

		task := newTask()
		var stateCounter atomic.Int32

		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			counter := stateCounter.Load()
			switch counter {
			case 0:
				return taskcommon.Init
			case 1:
				return taskcommon.InProgress
			default:
				return taskcommon.Finished
			}
		}).Maybe()

		task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
			stateCounter.Store(1) // CreateTaskOnWorker called
		}).Maybe()

		task.EXPECT().QueryTaskOnWorker(mock.Anything).Run(func(cluster session.Cluster) {
			stateCounter.Store(2) // QueryTaskOnWorker called
		}).Maybe()

		task.EXPECT().DropTaskOnWorker(mock.Anything).Run(func(cluster session.Cluster) {
			stateCounter.Store(3) // DropTaskOnWorker called
		}).Maybe()

		scheduler.Enqueue(task)
		assert.Eventually(t, func() bool {
			s := scheduler.(*globalTaskScheduler)
			s.mu.RLock(task.GetTaskID())
			defer s.mu.RUnlock(task.GetTaskID())
			return task.GetTaskState() == taskcommon.Finished &&
				s.runningTasks.Len() == 0 && len(s.pendingTasks.TaskIDs()) == 0
		}, 10*time.Second, 10*time.Millisecond)
	})
}

func TestGlobalScheduler_RecordTaskFailureBackoff(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "1")
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffMaxInterval.Key, "4")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffMaxInterval.Key)

	scheduler := NewGlobalTaskScheduler(context.TODO(), nil).(*globalTaskScheduler)
	task := NewMockTask(t)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	task.EXPECT().GetTaskID().Return(7).Maybe()
	task.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	task.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()

	// exponential: 1s, 2s, 4s, then capped at the 4s max
	start := time.Now()
	scheduler.recordTaskFailure(task)
	bo, ok := scheduler.backoffs.Get(7)
	assert.True(t, ok)
	assert.Equal(t, 1, bo.failures)
	assert.InDelta(t, 1.0, bo.notBefore.Sub(start).Seconds(), 0.5)
	assert.True(t, scheduler.taskInBackoff(task))

	scheduler.recordTaskFailure(task)
	scheduler.recordTaskFailure(task)
	scheduler.recordTaskFailure(task)
	bo, _ = scheduler.backoffs.Get(7)
	assert.Equal(t, 4, bo.failures)
	assert.InDelta(t, 4.0, time.Until(bo.notBefore).Seconds(), 0.5)

	// clearing the entry ends the backoff
	scheduler.backoffs.Remove(7)
	assert.False(t, scheduler.taskInBackoff(task))

	// interval 0 disables the mechanism entirely
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	scheduler.recordTaskFailure(task)
	assert.False(t, scheduler.taskInBackoff(task))
}

func TestGlobalScheduler_FailedTaskBacksOffBeforeRedispatch(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "1")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100},
	}).Maybe()

	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster)
	scheduler.Start()
	defer scheduler.Stop()

	task := NewMockTask(t)
	task.EXPECT().GetTaskID().Return(1).Maybe()
	task.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	task.EXPECT().GetTaskSlot().Return(1).Maybe()
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	// CreateTaskOnWorker never flips the state away from Init: every dispatch fails
	task.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
	var createCalls atomic.Int32
	task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
		createCalls.Add(1)
	}).Maybe()

	scheduler.Enqueue(task)

	// the first dispatch happens promptly
	assert.Eventually(t, func() bool { return createCalls.Load() == 1 }, 2*time.Second, 10*time.Millisecond)
	// during the 1s backoff the ~100ms scheduling tick must NOT re-dispatch
	// (without backoff this would already be ~5 more dispatches)
	time.Sleep(500 * time.Millisecond)
	assert.Equal(t, int32(1), createCalls.Load())
	// after the backoff elapses it is dispatched again
	assert.Eventually(t, func() bool { return createCalls.Load() >= 2 }, 3*time.Second, 10*time.Millisecond)
}

// TestGlobalScheduler_TerminalTaskClearsBackoff guards against a backoff-entry
// leak: when CreateTaskOnWorker drives a task straight to a terminal state it
// never enters runningTasks, so check()'s cleanup never runs. schedule() must
// drop the backoff entry itself, otherwise it lives until datacoord restarts.
func TestGlobalScheduler_TerminalTaskClearsBackoff(t *testing.T) {
	cluster := &exportSchedulingCluster{}
	defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 100}}).Build().UnPatch()
	pending := &exportSchedulingTask{}
	defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(9)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.Index).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(1)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskResource).Return(taskcommon.Resource{CPU: 1, Memory: 1}).Build().UnPatch()
	state := taskcommon.Init
	defer mockey.Mock((*exportSchedulingTask).GetTaskState).To(func() taskcommon.State { return state }).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).CreateTaskOnWorker).To(func(int64, session.Cluster, taskcommon.Resource) { state = taskcommon.None }).Build().UnPatch()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(pending)
	scheduler.backoffs.Insert(9, &taskBackoff{failures: 3, notBefore: time.Now().Add(-time.Second)})
	scheduler.schedule()
	assert.Zero(t, scheduler.backoffs.Len())
	assert.Zero(t, scheduler.tasks.Len())
	assert.Zero(t, scheduler.runningTasks.Len())
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
}

type exportSchedulingTask struct{ Task }

func (*exportSchedulingTask) GetTaskResource() taskcommon.Resource {
	return taskcommon.Resource{CPU: 1, Memory: 1}
}

type exportSchedulingCluster struct{ session.Cluster }

func TestGlobalScheduler_ExportUsesAvailableSlots(t *testing.T) {
	cluster := &exportSchedulingCluster{}
	// Shared-pool managers report capacity without Export-specific capabilities.
	slots := map[int64]*session.WorkerSlots{1: {AvailableSlots: 3}}
	defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(slots).Build().UnPatch()
	pending := &exportSchedulingTask{}
	defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(99)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(2)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
	state := taskcommon.Init
	defer mockey.Mock((*exportSchedulingTask).GetTaskState).To(func() taskcommon.State { return state }).Build().UnPatch()
	var assigned int64
	defer mockey.Mock((*exportSchedulingTask).CreateTaskOnWorker).To(func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
		assigned = nodeID
		state = taskcommon.InProgress
	}).Build().UnPatch()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(pending)
	scheduler.schedule()
	assert.EqualValues(t, 1, assigned)
	assert.EqualValues(t, 1, slots[1].AvailableSlots)
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
	assert.Equal(t, 1, scheduler.runningTasks.Len())
}

// Capacity exhaustion must stop dispatch, while explicit removal works without slots.
func TestGlobalScheduler_RemoveWithoutSlots(t *testing.T) {
	cluster := &exportSchedulingCluster{}
	defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{}).Build().UnPatch()
	pending, next := &exportSchedulingTask{}, &exportSchedulingTask{}
	defer mockey.Mock((*exportSchedulingTask).GetTaskID).To(func(t *exportSchedulingTask) int64 {
		if t == pending {
			return 99
		}
		return 100
	}).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskState).Return(taskcommon.Init).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
	slot := mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(1)).Build()
	defer slot.UnPatch()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(pending)
	scheduler.Enqueue(next)
	scheduler.schedule()
	assert.Equal(t, 1, slot.Times())
	assert.Equal(t, 2, scheduler.pendingTasks.TaskCount())
	scheduler.RemoveTask(99) // A Drop call would panic: the embedded dependency is nil.
	scheduler.RemoveTask(99)
	scheduler.RemoveTask(100)
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
	assert.Zero(t, scheduler.tasks.Len())
}

func TestGlobalScheduler_RemoveDrainsCallback(t *testing.T) {
	cluster := &exportSchedulingCluster{}
	defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}).Build().UnPatch()
	pending := &exportSchedulingTask{}
	defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(99)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskState).Return(taskcommon.Init).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(1)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
	entered, release, scheduled, removed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*exportSchedulingTask).CreateTaskOnWorker).To(func(int64, session.Cluster, taskcommon.Resource) { close(entered); <-release }).Build().UnPatch()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(pending)
	go func() { scheduler.schedule(); close(scheduled) }()
	<-entered
	go func() { scheduler.RemoveTask(99); close(removed) }()
	select {
	case <-removed:
		t.Error("removal passed an active Create")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	<-scheduled
	<-removed
	assert.Zero(t, scheduler.tasks.Len())
	assert.Zero(t, scheduler.pendingTasks.TaskCount(), "failed Create must not resurrect removed work")
}

func TestGlobalScheduler_RemoveQueuedCallback(t *testing.T) {
	for _, checking := range []bool{false, true} {
		t.Run(fmt.Sprint(checking), func(t *testing.T) {
			cluster := &exportSchedulingCluster{}
			defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}).Build().UnPatch()
			pending := &exportSchedulingTask{}
			defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(99)).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
			state := taskcommon.Init
			if checking {
				state = taskcommon.InProgress
			}
			defer mockey.Mock((*exportSchedulingTask).GetTaskState).To(func() taskcommon.State { return state }).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(1)).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
			scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			pool := conc.NewPool[struct{}](1)
			defer pool.Release()
			if checking {
				scheduler.checkPool = pool
			} else {
				scheduler.execPool = pool
			}
			entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			blocker := pool.Submit(func() (struct{}, error) { close(entered); <-release; return struct{}{}, nil })
			<-entered
			scheduler.Enqueue(pending)
			go func() {
				if checking {
					scheduler.check()
				} else {
					scheduler.schedule()
				}
				close(done)
			}()
			// The pool is occupied: callbacks cannot run before removal. Re-registering
			// the SAME Task must not authorize the old callback under its new registration.
			assert.Eventually(t, func() bool { return pool.Waiting() == 1 }, time.Second, time.Millisecond)
			scheduler.RemoveTask(99)
			scheduler.Enqueue(pending)
			close(release)
			blocker.Await()
			<-done
			assert.Equal(t, 1, scheduler.tasks.Len())
			scheduler.RemoveTask(99)
		})
	}
}

func TestGlobalScheduler_RemoveDuringPop(t *testing.T) {
	cluster := &exportSchedulingCluster{}
	defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}).Build().UnPatch()
	pending := &exportSchedulingTask{}
	defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(99)).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).GetTaskState).Return(taskcommon.Init).Build().UnPatch()
	defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(pending)
	var pop func(*priorityQueuePolicy) Task
	defer mockey.Mock((*priorityQueuePolicy).Pop).Origin(&pop).To(func(q *priorityQueuePolicy) Task {
		picked := pop(q)
		if picked != nil {
			scheduler.RemoveTask(picked.GetTaskID())
		}
		return picked
	}).Build().UnPatch()
	scheduler.schedule()
	assert.Zero(t, scheduler.tasks.Len())
	assert.Zero(t, scheduler.pendingTasks.TaskCount())
}

func TestGlobalScheduler_StateChangesBeforeDispatchAndAfterQuery(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprint(running), func(t *testing.T) {
			cluster := &exportSchedulingCluster{}
			defer mockey.Mock((*exportSchedulingCluster).QuerySlot).Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}).Build().UnPatch()
			pending := &exportSchedulingTask{}
			defer mockey.Mock((*exportSchedulingTask).GetTaskID).Return(int64(99)).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).GetTaskType).Return(taskcommon.SnapshotExportCopy).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).GetTaskSlot).Return(int64(1)).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).SetTaskTime).Return().Build().UnPatch()
			state := taskcommon.Init
			if running {
				state = taskcommon.InProgress
			}
			defer mockey.Mock((*exportSchedulingTask).GetTaskState).To(func() taskcommon.State { return state }).Build().UnPatch()
			defer mockey.Mock((*exportSchedulingTask).QueryTaskOnWorker).To(func(session.Cluster) { state = taskcommon.None }).Build().UnPatch()
			scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			scheduler.Enqueue(pending)
			if running {
				scheduler.check()
			} else {
				state = taskcommon.Failed
				scheduler.schedule()
			}
			assert.Zero(t, scheduler.tasks.Len())
			assert.Zero(t, scheduler.pendingTasks.TaskCount())
			assert.Zero(t, scheduler.runningTasks.Len())
		})
	}
}

// TestGlobalScheduler_scheduleUnfitTask: a task that does not fit the cluster
// right now stops worker placement, whether the cluster is short of memory for it alone
// or has nothing free at all. Tasks behind it are not placed ahead of it, so the
// capacity that running tasks release is held for it.
func TestGlobalScheduler_scheduleUnfitTask(t *testing.T) {
	const giB = int64(1) << 30

	// newDispatchableTask returns a task that reaches InProgress once the worker
	// accepts it, a flag reporting whether it was dispatched, and a counter of
	// how often the scheduler popped it and looked at its cost - zero means the
	// scheduler did not price it.
	newDispatchableTask := func(t *testing.T, taskID int64, req taskcommon.Resource) (*MockTask, *atomic.Bool, *atomic.Int32) {
		task := NewMockTask(t)
		var (
			dispatched atomic.Bool
			examined   atomic.Int32
		)
		task.EXPECT().GetTaskID().Return(taskID).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		task.EXPECT().GetTaskSlot().RunAndReturn(func() int64 {
			examined.Add(1)
			return 1
		}).Maybe()
		task.EXPECT().GetTaskResource().Return(req).Maybe()
		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			if dispatched.Load() {
				return taskcommon.InProgress
			}
			return taskcommon.Init
		}).Maybe()
		task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).
			Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
				dispatched.Store(true)
			}).Maybe()
		return task, &dispatched, &examined
	}

	t.Run("task that does not fit keeps its place at the head", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 10, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 4 * giB},
			2: {NodeID: 2, AvailableSlots: 10, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 4 * giB},
		}).Once()
		scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)

		// The head of the queue (lowest task ID) needs 12GiB: it fits an empty
		// worker, so it is not oversized, but no worker has that much free now.
		head, headDispatched, _ := newDispatchableTask(t, 1, taskcommon.Resource{CPU: 1, Memory: 12 * giB})
		small, smallDispatched, smallExamined := newDispatchableTask(t, 2, taskcommon.Resource{CPU: 1, Memory: giB})
		scheduler.Enqueue(head)
		scheduler.Enqueue(small)
		local := newCoordinatorTestTask(t, 3, func(_ context.Context, state *atomic.Int32) {
			state.Store(int32(taskcommon.Finished))
		})
		scheduler.Enqueue(local)
		scheduler.schedule()
		scheduler.localWG.Wait()
		assert.Equal(t, taskcommon.Finished, local.GetTaskState())

		assert.False(t, headDispatched.Load(), "the task that does not fit must wait")
		assert.False(t, smallDispatched.Load(), "a smaller task must not take the memory the head waits for")
		assert.Zero(t, smallExamined.Load(), "worker pricing must stop at the head")
		assert.ElementsMatch(t, []int64{1, 2}, scheduler.pendingTasks.TaskIDs())
	})

	for _, demandGiB := range []int64{12, 80} {
		t.Run(fmt.Sprintf("head requiring %d GiB keeps priority across rounds", demandGiB), func(t *testing.T) {
			cluster := session.NewMockCluster(t)
			worker := &session.WorkerSlots{NodeID: 1, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 4 * giB}
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: worker}).Times(4)
			scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
			head, headDispatched, _ := newDispatchableTask(t, 1, taskcommon.Resource{CPU: 1, Memory: demandGiB * giB})
			scheduler.Enqueue(head)
			var followers []*atomic.Bool
			for id := int64(2); id <= 3; id++ {
				small, dispatched, examined := newDispatchableTask(t, id, taskcommon.Resource{CPU: 1, Memory: giB})
				followers = append(followers, dispatched)
				scheduler.Enqueue(small)
				scheduler.schedule()
				assert.False(t, headDispatched.Load())
				for _, follower := range followers {
					assert.False(t, follower.Load(), "new small tasks must not consume memory ahead of the waiting head")
				}
				assert.Zero(t, examined.Load())
				assert.Equal(t, int(id), scheduler.pendingTasks.TaskCount())
				worker.AvailableMemory = 8 * giB
			}
			// Free the worker without increasing its capacity. An oversized
			// head runs alone; an ordinary head consumes all available memory.
			worker.AvailableMemory = min(worker.TotalMemory, demandGiB*giB)
			worker.Idle = true
			scheduler.schedule()
			assert.True(t, headDispatched.Load(), "the waiting head gets the released capacity first")
			for _, follower := range followers {
				assert.False(t, follower.Load())
			}
			assert.ElementsMatch(t, []int64{2, 3}, scheduler.pendingTasks.TaskIDs())
			worker.AvailableMemory = 2 * giB
			worker.Idle = false
			scheduler.schedule()
			for _, follower := range followers {
				assert.True(t, follower.Load())
			}
			assert.Empty(t, scheduler.pendingTasks.TaskIDs())
		})
	}

	t.Run("exhausted cluster stops worker placement", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		// Slots to spare on both workers, and no memory at all.
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 10, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 0},
			2: {NodeID: 2, AvailableSlots: 10, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 0},
		}).Once()
		scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)

		head, headDispatched, _ := newDispatchableTask(t, 1, taskcommon.Resource{CPU: 1, Memory: 12 * giB})
		small, smallDispatched, smallExamined := newDispatchableTask(t, 2, taskcommon.Resource{CPU: 1, Memory: giB})
		scheduler.Enqueue(head)
		scheduler.Enqueue(small)

		scheduler.schedule()

		// No worker has memory: neither task is dispatched and both stay queued.
		assert.False(t, headDispatched.Load())
		assert.False(t, smallDispatched.Load())
		assert.ElementsMatch(t, []int64{1, 2}, scheduler.pendingTasks.TaskIDs())
		// The round ended at the head rather than draining the queue: the second
		// task was never even popped.
		assert.Zero(t, smallExamined.Load())
	})
}

// TestGlobalScheduler_scheduleBackoffDoesNotStopRound: tasks in failure backoff
// are set aside without limit and the round goes on. During a retry storm the
// oldest tasks are the ones failing over and over; if setting them aside could
// end the round, a healthy task queued behind them would never be reached.
func TestGlobalScheduler_scheduleBackoffDoesNotStopRound(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 1000},
	}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)

	const inBackoff = 200
	for i := 1; i <= inBackoff; i++ {
		task := NewMockTask(t)
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
		task.EXPECT().GetTaskID().Return(int64(i)).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		task.EXPECT().GetTaskState().Return(taskcommon.Init).Maybe()
		scheduler.Enqueue(task)
		scheduler.backoffs.Insert(int64(i), &taskBackoff{failures: 7, notBefore: time.Now().Add(time.Minute)})
	}

	healthy := NewMockTask(t)
	var dispatched atomic.Bool
	healthy.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1 << 30}).Maybe()
	healthy.EXPECT().GetTaskID().Return(int64(inBackoff + 1)).Maybe()
	healthy.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	healthy.EXPECT().GetTaskSlot().Return(1).Maybe()
	healthy.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	healthy.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		if dispatched.Load() {
			return taskcommon.InProgress
		}
		return taskcommon.Init
	}).Maybe()
	healthy.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).
		Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) { dispatched.Store(true) }).Maybe()
	scheduler.Enqueue(healthy)

	scheduler.schedule()

	assert.True(t, dispatched.Load(), "a healthy task behind the backoff tasks must be dispatched")
	assert.True(t, scheduler.runningTasks.Contain(inBackoff+1))
	// Every task in backoff is back in the queue: none lost, none duplicated.
	assert.Equal(t, inBackoff, scheduler.GetPendingTaskCount(taskcommon.Index))
	assert.Len(t, scheduler.pendingTasks.TaskIDs(), inBackoff)
}

// TestGlobalScheduler_scheduleBoundPrice: a family whose inputs are still
// resolving answers with an upper bound. Cacheability is internal to the task;
// the scheduler places the returned resource without waiting for exact inputs.
// See TestGlobalScheduler_scheduleRetiresTaskThatNeverPrices.
func TestGlobalScheduler_scheduleBoundPrice(t *testing.T) {
	const giB = int64(1) << 30

	newTask := func(taskID int64, res taskcommon.Resource) (*MockTask, *atomic.Bool) {
		task := NewMockTask(t)
		var dispatched atomic.Bool
		task.EXPECT().GetTaskID().Return(taskID).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		task.EXPECT().GetTaskSlot().Return(1).Maybe()
		task.EXPECT().GetTaskResource().Return(res).Maybe()
		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			if dispatched.Load() {
				return taskcommon.InProgress
			}
			return taskcommon.Init
		}).Maybe()
		task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).
			Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
				dispatched.Store(true)
			}).Maybe()
		return task, &dispatched
	}

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 16 * giB},
	}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)

	// The head of the queue carries a conservative bound. It is still placed.
	inexact, inexactDispatched := newTask(1, taskcommon.Resource{CPU: 1, Memory: 2 * giB})
	exact, exactDispatched := newTask(2, taskcommon.Resource{CPU: 1, Memory: giB})
	scheduler.Enqueue(inexact)
	scheduler.Enqueue(exact)

	scheduler.schedule()

	assert.True(t, inexactDispatched.Load(), "an inexact price is an upper bound, and must not block placement")
	assert.True(t, exactDispatched.Load(), "the task behind it must not be stalled")
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
	assert.True(t, scheduler.runningTasks.Contain(1))
	assert.True(t, scheduler.runningTasks.Contain(2))
}

// TestGlobalScheduler_scheduleRetiresTaskThatNeverPrices guards the reason the
// scheduler must not wait for an exact price.
//
// A task whose inputs are gone -- a segment dropped by compaction, by
// drop-collection or by drop-partition -- can never price itself exactly.
// This Task has no coordinator-only hook: CreateTaskOnWorker retires it
// after placement. A scheduler waiting for an exact price instead would
// re-queue it on every round for as long as datacoord runs.
func TestGlobalScheduler_scheduleRetiresTaskThatNeverPrices(t *testing.T) {
	const giB = int64(1) << 30

	task := NewMockTask(t)
	var state atomic.Value
	state.Store(taskcommon.Init)
	task.EXPECT().GetTaskID().Return(int64(1)).Maybe()
	task.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	task.EXPECT().GetTaskSlot().Return(1).Maybe()
	// The inputs are gone, so the family answers the floor and never resolves.
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 64 << 20}).Maybe()
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return state.Load().(taskcommon.State)
	}).Maybe()
	// This is what CreateTaskOnWorker does for an unhealthy segment: it marks
	// the task terminal without ever sending it to a worker.
	task.EXPECT().CreateTaskOnWorker(mock.Anything, mock.Anything, mock.Anything).
		Run(func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
			state.Store(taskcommon.None)
		}).Once()

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 100, TotalCPU: 8, AvailableCPU: 8, TotalMemory: 16 * giB, AvailableMemory: 16 * giB},
	}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	scheduler.Enqueue(task)

	scheduler.schedule()

	assert.Empty(t, scheduler.pendingTasks.TaskIDs(), "a task that can never price itself must not be re-queued forever")
	assert.False(t, scheduler.runningTasks.Contain(1), "a terminal task must not enter runningTasks")
}

// Exercise the dispatch loop with both compatibility slots and CPU exhausted.
// Only the fifth task is held back: the first four reserve all 4GiB of memory.
func TestGlobalScheduler_schedulePricedTasksUntilMemoryIsFull(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {
			NodeID: 1, AvailableSlots: 0, TotalCPU: 8, AvailableCPU: 0,
			TotalMemory: 4 * pickGiB, AvailableMemory: 4 * pickGiB,
		},
	}).Once()
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	for id := int64(1); id <= 5; id++ {
		task := NewMockTask(t)
		var dispatched atomic.Bool
		task.EXPECT().GetTaskID().Return(id).Maybe()
		task.EXPECT().GetTaskType().Return(taskcommon.Compaction).Maybe()
		task.EXPECT().GetTaskSlot().Return(int64(128)).Once()
		task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 8, Memory: pickGiB}).Once()
		task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
			if dispatched.Load() {
				return taskcommon.InProgress
			}
			return taskcommon.Init
		}).Maybe()
		task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
		if id <= 4 {
			task.EXPECT().CreateTaskOnWorker(int64(1), cluster, mock.Anything).Run(func(_ int64, _ session.Cluster, _ taskcommon.Resource) {
				dispatched.Store(true)
			}).Once()
		}
		scheduler.Enqueue(task)
	}
	scheduler.schedule()
	assert.Equal(t, 4, scheduler.runningTasks.Len())
	assert.Equal(t, []int64{5}, scheduler.pendingTasks.TaskIDs())
}

// The optional local hook must work without workers and without reading prices.
type coordinatorTestTask struct {
	*MockTask
	state       *atomic.Int32
	complete    func(context.Context)
	needsWorker bool
}

func (t *coordinatorTestTask) CanCompleteOnCoordinator() bool { return !t.needsWorker }
func (t *coordinatorTestTask) CompleteOnCoordinator(ctx context.Context, _ session.Cluster) CoordinatorResult {
	t.complete(ctx)
	if t.needsWorker {
		return LocalNeedsWorker
	}
	if t.GetTaskState() == taskcommon.Init {
		return LocalRetry
	}
	return LocalCompleted
}

func newCoordinatorTestTask(t *testing.T, id int64, complete func(context.Context, *atomic.Int32)) *coordinatorTestTask {
	base := NewMockTask(t)
	var state atomic.Int32
	state.Store(int32(taskcommon.Init))
	base.EXPECT().GetTaskID().Return(id).Maybe()
	base.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	base.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return taskcommon.State(state.Load()) }).Maybe()
	base.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	return &coordinatorTestTask{MockTask: base, state: &state, complete: func(ctx context.Context) { complete(ctx, &state) }}
}

func TestGlobalScheduler_CoordinatorCompletionWithoutWorkers(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Times(2)
	scheduler := NewGlobalTaskScheduler(context.TODO(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	attempts := 0
	local := newCoordinatorTestTask(t, 1, func(ctx context.Context, state *atomic.Int32) {
		_, hasDeadline := ctx.Deadline()
		assert.True(t, hasDeadline)
		attempts++
		if attempts == 2 {
			state.Store(int32(taskcommon.Finished))
		}
	})
	scheduler.Enqueue(local)
	scheduler.schedule()
	scheduler.localWG.Wait()
	assert.Equal(t, []int64{1}, scheduler.pendingTasks.TaskIDs(), "metadata failure keeps the task pending")
	assert.Equal(t, 1, attempts, "no retry loop within a round")
	assert.Equal(t, 1, scheduler.GetPendingTaskCount(taskcommon.Index))
	scheduler.backoffs.Remove(1)
	scheduler.schedule()
	scheduler.localWG.Wait()
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
	assert.False(t, scheduler.runningTasks.Contain(1))
	assert.False(t, scheduler.localTasks.Contain(1))
	assert.Equal(t, 2, attempts)
	assert.Zero(t, scheduler.GetPendingTaskCount(taskcommon.Index))
	local.AssertNotCalled(t, "GetTaskResource")
	local.AssertNotCalled(t, "CreateTaskOnWorker", mock.Anything, mock.Anything, mock.Anything)
}

func TestGlobalScheduler_LocalReclassificationDoesNotBackoff(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 10}}).Times(2)
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	local := newCoordinatorTestTask(t, 1, func(context.Context, *atomic.Int32) {})
	local.complete = func(context.Context) { local.needsWorker = true }
	resource := taskcommon.Resource{CPU: 1, Memory: 64 << 20}
	local.EXPECT().GetTaskSlot().Return(int64(1)).Once()
	local.EXPECT().GetTaskResource().Return(resource).Once()
	local.EXPECT().CreateTaskOnWorker(int64(1), cluster, resource).Run(func(int64, session.Cluster, taskcommon.Resource) {
		local.state.Store(int32(taskcommon.InProgress))
	}).Once()
	scheduler.Enqueue(local)
	scheduler.schedule()
	scheduler.localWG.Wait()
	require.Equal(t, []int64{1}, scheduler.pendingTasks.TaskIDs())
	require.False(t, scheduler.taskInBackoff(local), "needing a worker after reclassification is not a failure")
	scheduler.schedule()
	assert.True(t, scheduler.runningTasks.Contain(1))
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
}

func TestGlobalScheduler_LocalCompletionDoesNotBlockScheduling(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 10}}).Maybe()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	entered, release := make(chan struct{}), make(chan struct{})
	defer scheduler.Stop()
	defer close(release)
	local := newCoordinatorTestTask(t, 1, func(ctx context.Context, state *atomic.Int32) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		state.Store(int32(taskcommon.Finished))
	})
	scheduler.Enqueue(local)
	roundDone := make(chan struct{})
	go func() { scheduler.schedule(); close(roundDone) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("local completion was not submitted")
	}
	select {
	case <-roundDone:
	case <-time.After(time.Second):
		t.Fatal("schedule awaited local metadata completion")
	}
	// A subsequent round must also run while the first local write is blocked.
	follower := NewMockTask(t)
	var dispatched atomic.Bool
	follower.EXPECT().GetTaskID().Return(int64(2)).Maybe()
	follower.EXPECT().GetTaskType().Return(taskcommon.Index).Maybe()
	follower.EXPECT().GetTaskSlot().Return(int64(1)).Once()
	resource := taskcommon.Resource{CPU: 1, Memory: 64 << 20}
	follower.EXPECT().GetTaskResource().Return(resource).Once()
	follower.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		if dispatched.Load() {
			return taskcommon.Finished
		}
		return taskcommon.Init
	}).Maybe()
	follower.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	follower.EXPECT().CreateTaskOnWorker(int64(1), cluster, resource).Run(func(int64, session.Cluster, taskcommon.Resource) { dispatched.Store(true) }).Once()
	scheduler.Enqueue(follower)
	scheduler.schedule()
	assert.True(t, dispatched.Load())
	assert.True(t, scheduler.localTasks.Contain(1))
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
}

func TestGlobalScheduler_LocalCompletionCancellationRetries(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Once()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	entered := make(chan struct{})
	local := newCoordinatorTestTask(t, 1, func(ctx context.Context, _ *atomic.Int32) {
		close(entered)
		<-ctx.Done()
	})
	scheduler.Enqueue(local)
	scheduler.schedule()
	<-entered
	scheduler.Stop()
	assert.Equal(t, []int64{1}, scheduler.pendingTasks.TaskIDs())
	assert.False(t, scheduler.localTasks.Contain(1))
	assert.True(t, scheduler.taskInBackoff(local))
}

func TestGlobalScheduler_LocalCompletionOwnership(t *testing.T) {
	for _, remove := range []string{"finalize", "abort"} {
		t.Run(remove, func(t *testing.T) {
			scheduler := NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t)).(*globalTaskScheduler)
			defer scheduler.Stop()
			local := newCoordinatorTestTask(t, 1, func(context.Context, *atomic.Int32) {
				t.Error("a removed task must not run its queued completion")
			})
			// Placement has retained ownership; the pool callback has not run yet.
			scheduler.Enqueue(local)
			registered := scheduler.pendingTasks.Pop()
			scheduler.localTasks.Insert(1, registered)
			scheduler.Enqueue(local)
			assert.Empty(t, scheduler.pendingTasks.TaskIDs(), "an in-flight local task cannot be enqueued again")
			if remove == "finalize" {
				scheduler.Finalize(1, func() { local.state.Store(int32(taskcommon.Finished)) })
			} else {
				scheduler.AbortAndRemoveTask(1)
			}
			scheduler.completeOnCoordinator(registered, local)
			scheduler.localWG.Wait()
			assert.False(t, scheduler.localTasks.Contain(1))
			assert.Empty(t, scheduler.pendingTasks.TaskIDs())
		})
	}
}

func TestGlobalScheduler_CheckPollInterval(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t)).(*globalTaskScheduler)
	defer scheduler.Stop()
	scheduler.queryPollInterval = 40 * time.Millisecond

	task := NewMockTask(t)
	var state atomic.Int32
	state.Store(int32(taskcommon.InProgress))
	var queries atomic.Int32
	task.EXPECT().GetTaskID().Return(int64(1)).Maybe()
	task.EXPECT().GetTaskType().Return(taskcommon.SnapshotExportCopy).Maybe()
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return taskcommon.State(state.Load())
	}).Maybe()
	task.EXPECT().QueryTaskOnWorker(mock.Anything).Run(func(session.Cluster) {
		queries.Add(1)
	}).Maybe()
	task.EXPECT().DropTaskOnWorker(mock.Anything).Return().Maybe()

	scheduler.Enqueue(task)

	// First check runs immediately, then subsequent checks within the poll interval are skipped.
	scheduler.check()
	assert.Equal(t, int32(1), queries.Load())
	assert.True(t, scheduler.nextChecks.Contain(1))

	scheduler.check()
	assert.Equal(t, int32(1), queries.Load(), "in-progress task must not be re-queried before queryPollInterval")

	// Once the poll interval elapses, the next check queries again.
	assert.Eventually(t, func() bool {
		scheduler.check()
		return queries.Load() == 2
	}, time.Second, 5*time.Millisecond)

	// Transitioning to Retry clears the check throttle so a re-dispatched attempt is checked immediately.
	state.Store(int32(taskcommon.Retry))
	scheduler.nextChecks.Insert(1, time.Now().Add(-time.Millisecond))
	scheduler.check()
	assert.Equal(t, int32(3), queries.Load())
	assert.False(t, scheduler.nextChecks.Contain(1))
	assert.Zero(t, scheduler.runningTasks.Len())

	// Removing or completing a task clears its nextChecks entry.
	scheduler.RemoveTask(1)
	state.Store(int32(taskcommon.InProgress))
	scheduler.Enqueue(task)
	scheduler.check()
	assert.Equal(t, int32(4), queries.Load())
	assert.True(t, scheduler.nextChecks.Contain(1))
	state.Store(int32(taskcommon.Finished))
	scheduler.nextChecks.Insert(1, time.Now().Add(-time.Millisecond))
	scheduler.check()
	assert.Equal(t, int32(5), queries.Load())
	assert.False(t, scheduler.nextChecks.Contain(1))
	assert.Zero(t, scheduler.tasks.Len())
}

type publicationTestTask struct {
	*MockTask
	state   taskcommon.State
	queries int
	onQuery func()
	publish func()
}

func (p *publicationTestTask) QueryTaskForPublication(session.Cluster) func() {
	p.queries++
	if p.onQuery != nil {
		p.onQuery()
	}
	return p.publish
}

func newPublicationTestTask(t *testing.T, id int64) *publicationTestTask {
	t.Helper()
	p := &publicationTestTask{MockTask: NewMockTask(t), state: taskcommon.InProgress}
	p.EXPECT().GetTaskID().Return(id)
	p.EXPECT().GetTaskType().Return(taskcommon.Index)
	p.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return p.state })
	p.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	return p
}

func awaitSchedulerSignal(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not make progress")
	}
}

func checkPublicationRound(t *testing.T, check func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		check()
	}()
	awaitSchedulerSignal(t, done)
}

func TestGlobalScheduler_BlockedPublication(t *testing.T) {
	for _, slots := range []int{1, 2} {
		t.Run(fmt.Sprintf("slots=%d", slots), func(t *testing.T) {
			s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
			s.checkPool.Release()
			s.checkPool = conc.NewPool[struct{}](1)
			defer s.checkPool.Release()
			s.indexPublish.slots = make(chan struct{}, slots)
			defer s.Stop()
			entered := make(chan struct{})
			blocked, release := context.WithCancel(t.Context())
			defer release()

			first := newPublicationTestTask(t, 1)
			first.publish = func() {
				close(entered)
				<-blocked.Done()
				first.state = taskcommon.Finished
			}
			first.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
			s.Enqueue(first)
			checkPublicationRound(t, s.check)
			awaitSchedulerSignal(t, entered)

			compaction := NewMockTask(t)
			compaction.EXPECT().GetTaskID().Return(3)
			compaction.EXPECT().GetTaskType().Return(taskcommon.Compaction)
			compaction.EXPECT().GetTaskState().Return(taskcommon.InProgress)
			compaction.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
			compaction.EXPECT().QueryTaskOnWorker(s.cluster).Return().Once()
			s.Enqueue(compaction)
			var second *publicationTestTask
			if slots == 1 {
				second = newPublicationTestTask(t, 2)
				s.Enqueue(second)
			}
			// With room left the same ID must not wait behind its publication.
			// Without room even a different index must defer polling.
			checkPublicationRound(t, s.check)
			require.Equal(t, 1, first.queries)
			if second != nil {
				require.Zero(t, second.queries)
			}
			require.True(t, s.nextChecks.Contain(3))
			require.Len(t, s.indexPublish.slots, 1)
			first.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)

			release()
			s.publishWG.Wait()
			require.False(t, s.tasks.Contain(1))
			require.Empty(t, s.indexPublish.slots)
			if slots == 1 {
				s.RemoveTask(3)
				checkPublicationRound(t, s.check)
				require.Equal(t, 1, second.queries)
				require.True(t, s.nextChecks.Contain(2))
			}
		})
	}
}

func TestGlobalScheduler_PublicationFairness(t *testing.T) {
	s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
	defer s.Stop()
	s.indexPublish.slots = make(chan struct{}, 1)
	s.queryPollInterval = 0 // even a failed publication is due again next round
	var snapshot []Task
	var builds []*publicationTestTask
	for id := int64(1); id <= 4; id++ {
		p := newPublicationTestTask(t, id)
		// The first two builds repeatedly fail to persist. Only the third
		// publishes successfully. The fourth retires during the poll.
		p.publish = func() {}
		if id == 3 {
			p.publish = func() { p.state = taskcommon.Finished }
			p.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		}
		s.Enqueue(p)
		if id == 4 {
			p.publish = nil
			p.state = taskcommon.None
		}
		registered, _ := s.runningTasks.Get(id)
		snapshot = append(snapshot, registered)
		builds = append(builds, p)
	}
	for _, build := range builds {
		// Hold the sole slot until the scheduler has chosen its resume point.
		func() {
			blocked, release := context.WithCancel(t.Context())
			defer release()
			if publish := build.publish; publish != nil {
				build.publish = func() {
					<-blocked.Done()
					publish()
				}
			}
			checkPublicationRound(t, func() { s.checkTasks(snapshot) })
		}()
		s.publishWG.Wait()
		require.Equal(t, 1, build.queries)
	}
	require.True(t, s.runningTasks.Contain(1))
	require.True(t, s.runningTasks.Contain(2))
	require.False(t, s.tasks.Contain(3))
	require.False(t, s.tasks.Contain(4))
}

func TestGlobalScheduler_PublicationLifecycle(t *testing.T) {
	for _, action := range []string{"abort", "remove", "finalize", "stop"} {
		t.Run(action, func(t *testing.T) {
			s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
			defer s.Stop()
			entered, finished := make(chan struct{}), make(chan struct{})
			blocked, release := context.WithCancel(t.Context())
			defer release()
			p := newPublicationTestTask(t, 1)
			p.publish = func() {
				close(entered)
				<-blocked.Done()
				close(finished) // failed publication leaves the task running
			}
			s.Enqueue(p)
			old, _ := s.runningTasks.Get(1)
			checkPublicationRound(t, s.check)
			awaitSchedulerSignal(t, entered)
			if s.mu.TryLock(1) {
				s.mu.Unlock(1)
				t.Fatal("removal must serialize with publication")
			}
			if action == "abort" {
				p.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
			}
			started, done := make(chan struct{}), make(chan struct{})
			go func() {
				close(started)
				switch action {
				case "abort":
					s.AbortAndRemoveTask(1)
				case "remove":
					s.RemoveTask(1)
				case "finalize":
					s.Finalize(1, func() { assert.False(t, s.tasks.Contain(1)) })
				case "stop":
					s.Stop()
				}
				select {
				case <-finished:
				default:
					t.Error("lifecycle operation returned before publication")
				}
				close(done)
			}()
			awaitSchedulerSignal(t, started)
			if action == "stop" {
				awaitSchedulerSignal(t, s.ctx.Done())
			}
			release()
			awaitSchedulerSignal(t, done)
			s.publishWG.Wait()
			require.Empty(t, s.indexPublish.slots)
			if action == "stop" {
				require.True(t, s.runningTasks.Contain(1))
				require.True(t, s.nextChecks.Contain(1))
				return
			}
			require.False(t, s.nextChecks.Contain(1))
			// The same object under a fresh registration cannot authorize an
			// earlier snapshot, even after the old publisher has released its lock.
			s.Enqueue(p)
			s.checkTasks([]Task{old})
			require.Equal(t, 1, p.queries)
			require.True(t, s.runningTasks.Contain(1))
		})
	}
}

func TestGlobalScheduler_StopJoinsInFlightQueryBeforePublication(t *testing.T) {
	t.Run("shared concurrency bound", func(t *testing.T) {
		s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()
		require.Equal(t, schedulerConcurrency, s.execPool.Cap())
		require.Equal(t, schedulerConcurrency, s.checkPool.Cap())
		require.Equal(t, schedulerConcurrency, cap(s.indexPublish.slots))
		require.Nil(t, s.indexPublish.sem)
		manifestConc := max(1, paramtable.Get().DataCoordCfg.ManifestCommitConcurrency.GetAsInt())
		require.Equal(t, min(schedulerConcurrency, max(64, manifestConc*2)), cap(s.statsPublish.slots))
		require.Equal(t, max(1, manifestConc/2), cap(s.statsPublish.sem))
	})

	for _, tc := range []struct {
		name      string
		useTicker bool
		returnPub bool
	}{
		{name: "direct check returning publish", useTicker: false, returnPub: true},
		{name: "started ticker returning publish", useTicker: true, returnPub: true},
		{name: "direct check returning nil", useTicker: false, returnPub: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.useTicker {
				pt := paramtable.Get()
				pt.Save(pt.DataCoordCfg.TaskScheduleInterval.Key, "5")
				defer pt.Reset(pt.DataCoordCfg.TaskScheduleInterval.Key)
			}

			s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
			defer s.Stop()

			inQuery := make(chan struct{})
			releaseQuery := make(chan struct{})
			var queryOnce sync.Once
			var published atomic.Bool

			p := newPublicationTestTask(t, 1)
			p.onQuery = func() {
				queryOnce.Do(func() {
					close(inQuery)
					<-releaseQuery
					if !tc.returnPub {
						p.state = taskcommon.Finished
					}
				})
			}
			if tc.returnPub {
				p.publish = func() {
					published.Store(true)
					p.state = taskcommon.Finished
				}
			} else {
				p.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
			}

			s.Enqueue(p)

			checkDone := make(chan struct{})
			if tc.useTicker {
				s.Start()
				close(checkDone)
			} else {
				go func() {
					defer close(checkDone)
					s.check()
				}()
			}

			// Worker has passed the pre-RPC ctx check and is now blocked inside QueryIndex.
			awaitSchedulerSignal(t, inQuery)

			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				s.Stop()
			}()

			// Wait until Stop() has canceled ctx and entered its shutdown sequence.
			awaitSchedulerSignal(t, s.ctx.Done())

			// Stop() must not return while the checkPool worker is still in QueryTaskForPublication.
			select {
			case <-stopDone:
				t.Fatal("Stop returned while QueryTaskForPublication was still in flight")
			case <-time.After(20 * time.Millisecond):
			}

			// Release the in-flight query: async publication must not start after
			// Stop, while a nil-callback synchronous terminal completion must still
			// finish worker cleanup before Stop returns.
			close(releaseQuery)
			awaitSchedulerSignal(t, stopDone)
			awaitSchedulerSignal(t, checkDone)

			require.False(t, published.Load(), "publication must not start after Stop cancels scheduler")
			if tc.returnPub {
				p.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)
			} else {
				require.False(t, s.tasks.Contain(1))
			}
			require.Empty(t, s.indexPublish.slots)
			require.True(t, s.mu.TryLock(1), "per-task lock must be released after aborted publication")
			s.mu.Unlock(1)
		})
	}
}

func TestGlobalScheduler_PublicationRetryToInProgressReservesIndexSlot(t *testing.T) {
	s, limit := admissionScheduler(t)
	defer s.Stop()
	s.queryPollInterval = 0
	limit(1)

	recovered := newPublicationTestTask(t, 1)
	recovered.state = taskcommon.Retry
	recovered.publish = func() {
		// Transient publication failure keeps the worker result by flipping Retry to InProgress.
		recovered.state = taskcommon.InProgress
	}
	s.Enqueue(recovered)
	require.False(t, s.indexSlots.blocked(), "recovered Retry does not hold an index slot before transitioning to InProgress")

	// First async publication fails transiently and moves the task to InProgress: must reserve a slot.
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.Equal(t, 1, recovered.queries)
	require.True(t, s.runningTasks.Contain(1))
	require.True(t, s.indexSlots.blocked(), "Retry->InProgress transition must count toward maxInProgressIndexTasks")

	next := newBuild(2)
	s.Enqueue(next)
	s.schedule()
	require.Zero(t, next.creates, "new index build must stay blocked while recovered task holds the sole slot")
	require.NotNil(t, s.pendingTasks.Get(2))

	// A repeated transient InProgress round keeps the reservation idempotent.
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.Equal(t, 2, recovered.queries)
	require.True(t, s.indexSlots.blocked())
	s.schedule()
	require.Zero(t, next.creates)

	// Once publication reaches a terminal state, finishCheck drops the worker task and releases the slot.
	recovered.publish = func() {
		recovered.state = taskcommon.Finished
	}
	recovered.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.Equal(t, 3, recovered.queries)
	require.False(t, s.tasks.Contain(1))
	require.False(t, s.indexSlots.blocked())

	// The queued index build is now admitted.
	s.schedule()
	require.Equal(t, 1, next.creates)
	require.True(t, s.indexSlots.blocked())
}

func TestGlobalScheduler_StopDrainsSynchronousTerminalCleanup(t *testing.T) {
	for _, finalState := range []taskcommon.State{taskcommon.Finished, taskcommon.Failed, taskcommon.Init} {
		t.Run(finalState.String(), func(t *testing.T) {
			s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
			defer s.Stop()

			var state atomic.Int32
			state.Store(int32(taskcommon.InProgress))
			savedTerminal := make(chan struct{})
			releaseQuery := make(chan struct{})
			var releaseOnce sync.Once
			unblockQuery := func() { releaseOnce.Do(func() { close(releaseQuery) }) }
			// LIFO: unblock the in-flight query before defer s.Stop() drains checkWG.
			defer unblockQuery()
			dropped := make(chan struct{})
			var dropCalls atomic.Int32

			syncTask := NewMockTask(t)
			syncTask.EXPECT().GetTaskID().Return(1)
			syncTask.EXPECT().GetTaskType().Return(taskcommon.Analyze)
			syncTask.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
				return taskcommon.State(state.Load())
			})
			syncTask.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
			syncTask.EXPECT().QueryTaskOnWorker(s.cluster).Run(func(session.Cluster) {
				state.Store(int32(finalState))
				close(savedTerminal)
				<-releaseQuery
			}).Once()
			if finalState == taskcommon.Finished || finalState == taskcommon.Failed {
				syncTask.EXPECT().DropTaskOnWorker(s.cluster).Run(func(session.Cluster) {
					dropCalls.Add(1)
					close(dropped)
				}).Once()
			}

			s.Enqueue(syncTask)
			checkDone := make(chan struct{})
			go func() {
				defer close(checkDone)
				s.check()
			}()

			// Query has persisted finalState and is blocked before returning.
			awaitSchedulerSignal(t, savedTerminal)

			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				s.Stop()
			}()
			awaitSchedulerSignal(t, s.ctx.Done())

			select {
			case <-stopDone:
				t.Fatal("Stop returned before admitted synchronous query finished")
			case <-time.After(20 * time.Millisecond):
			}

			unblockQuery()
			awaitSchedulerSignal(t, stopDone)
			if finalState == taskcommon.Finished || finalState == taskcommon.Failed {
				require.EqualValues(t, 1, dropCalls.Load(), "Stop must not return before synchronous terminal worker drop completes")
				select {
				case <-dropped:
				default:
					t.Fatal("Stop returned before synchronous terminal worker drop completed")
				}
				require.False(t, s.tasks.Contain(1))
			} else {
				syncTask.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)
				require.Zero(t, s.pendingTasks.TaskCount(), "shutdown must not requeue task into pendingTasks")
			}
			awaitSchedulerSignal(t, checkDone)
		})
	}
}

func TestGlobalScheduler_StopOrdersCancelWithPublicationAdmission(t *testing.T) {
	t.Run("cancel waits for stopMu write lock", func(t *testing.T) {
		s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()

		// Hold the admission read lock to simulate an in-flight startPublication
		// between checking stopped/ctx and spawning publishWG.Go.
		s.stopMu.RLock()
		var unlockOnce sync.Once
		unlock := func() { unlockOnce.Do(s.stopMu.RUnlock) }
		// LIFO: release RLock before defer s.Stop() tries to acquire Lock.
		defer unlock()

		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			s.Stop()
		}()

		// sync.RWMutex.TryRLock returns false once Stop() is queued for the write lock.
		require.Eventually(t, func() bool {
			if s.stopMu.TryRLock() {
				s.stopMu.RUnlock()
				return false
			}
			return true
		}, 5*time.Second, time.Millisecond, "Stop did not contend for stopMu write lock")

		require.NoError(t, s.ctx.Err(), "Stop canceled scheduler context before acquiring stopMu write lock")
		select {
		case <-s.ctx.Done():
			t.Fatal("Stop canceled scheduler context before acquiring stopMu write lock")
		default:
		}

		unlock()
		awaitSchedulerSignal(t, s.ctx.Done())
		awaitSchedulerSignal(t, stopDone)

		p := newBuild(1)
		var published atomic.Bool
		require.False(t, s.startPublication(p, &s.indexPublish, func() { published.Store(true) }, func() {}))
		require.False(t, published.Load())
	})

	t.Run("concurrent startPublication and Stop", func(t *testing.T) {
		for range 64 {
			s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
			p := newPublicationTestTask(t, 1)
			s.Enqueue(p)

			start := make(chan struct{})
			var published atomic.Bool
			var released atomic.Bool
			var admitted atomic.Bool

			admitDone := make(chan struct{})
			go func() {
				defer close(admitDone)
				<-start
				if s.startPublication(p, &s.indexPublish, func() {
					published.Store(true)
				}, func() {
					released.Store(true)
				}) {
					admitted.Store(true)
				}
			}()

			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				<-start
				s.Stop()
			}()

			close(start)
			awaitSchedulerSignal(t, stopDone)
			awaitSchedulerSignal(t, admitDone)

			if admitted.Load() {
				require.True(t, published.Load(), "Stop must drain already-admitted publication before returning")
				require.True(t, released.Load(), "Stop must drain already-admitted release before returning")
			} else {
				require.False(t, published.Load(), "rejected publication must not run")
				require.False(t, released.Load())
			}
		}
	})
}

func TestGlobalScheduler_PublicationRetryOvercommitDrainsBeforeAdmitting(t *testing.T) {
	s, limit := admissionScheduler(t)
	defer s.Stop()
	s.queryPollInterval = 0
	limit(1)

	enteredPublish := make(chan struct{})
	releasePublish := make(chan struct{})
	var releaseOnce sync.Once
	unblockPublish := func() { releaseOnce.Do(func() { close(releasePublish) }) }
	// LIFO: unblock the paused publication before defer s.Stop() drains publishWG.
	defer unblockPublish()
	var publishOnce sync.Once

	recovered := newPublicationTestTask(t, 1)
	recovered.state = taskcommon.Retry
	recovered.publish = func() {
		publishOnce.Do(func() {
			// Flip Retry -> InProgress on transient failure, then pause before
			// finishCheck runs its late indexSlots reservation.
			recovered.state = taskcommon.InProgress
			close(enteredPublish)
			<-releasePublish
		})
	}
	s.Enqueue(recovered)
	require.False(t, s.indexSlots.blocked())

	checkPublicationRound(t, s.check)
	awaitSchedulerSignal(t, enteredPublish)

	// Before finishCheck reserves for the recovered task, schedule() admits
	// another build into the single available slot.
	second := newBuild(2)
	s.Enqueue(second)
	s.schedule()
	require.Equal(t, 1, second.creates)
	require.True(t, s.indexSlots.blocked())

	// Release finishCheck: recovered unconditionally reserves its slot,
	// producing a temporary overcommit of two tracked IDs under cap=1.
	unblockPublish()
	s.publishWG.Wait()
	s.indexSlots.mu.Lock()
	activeCount := len(s.indexSlots.active)
	s.indexSlots.mu.Unlock()
	require.Equal(t, 2, activeCount)
	require.True(t, s.indexSlots.blocked())

	// A third build must stay blocked while overcommitted (2 >= 1).
	third := newBuild(3)
	s.Enqueue(third)
	s.schedule()
	require.Zero(t, third.creates)

	// Completing the recovered build drops the count from 2 to 1; dispatch must
	// remain blocked because active count still equals the cap.
	recovered.publish = func() {
		recovered.state = taskcommon.Finished
	}
	recovered.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
	second.query = func() taskcommon.State { return taskcommon.InProgress }
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.False(t, s.tasks.Contain(1))
	s.indexSlots.mu.Lock()
	activeCount = len(s.indexSlots.active)
	s.indexSlots.mu.Unlock()
	require.Equal(t, 1, activeCount)
	require.True(t, s.indexSlots.blocked())
	s.schedule()
	require.Zero(t, third.creates)

	// Completing the second build drops the count to 0 (< 1), unblocking third.
	second.query = func() taskcommon.State { return taskcommon.Finished }
	checkPublicationRound(t, s.check)
	require.False(t, s.tasks.Contain(2))
	require.False(t, s.indexSlots.blocked())
	s.schedule()
	require.Equal(t, 1, third.creates)
	require.True(t, s.indexSlots.blocked())
}
