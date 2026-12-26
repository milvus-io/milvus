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
	taskPopped := make(chan struct{})
	releasePopped := make(chan struct{})
	task := NewMockTask(t)
	task.EXPECT().GetTaskResource().Return(taskcommon.Resource{CPU: 1, Memory: 1}).Maybe()
	task.EXPECT().GetTaskID().Return(int64(1)).Maybe()
	task.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State {
		return taskcommon.State(state.Load())
	}).Maybe()
	task.EXPECT().GetTaskType().Return(taskcommon.Import).Maybe()
	task.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return().Maybe()
	var slotCalculations atomic.Int32
	task.EXPECT().GetTaskSlot().RunAndReturn(func() int64 {
		// Real import slot calculation dereferences the job. GC has removed
		// it by this point, so reaching this call would panic in production.
		slotCalculations.Add(1)
		return 1
	}).Maybe()
	scheduler.Enqueue(task)
	var origPop func(*priorityQueuePolicy) Task
	defer mockey.Mock((*priorityQueuePolicy).Pop).Origin(&origPop).To(func(q *priorityQueuePolicy) Task {
		picked := origPop(q)
		if picked != nil && armed.CompareAndSwap(true, false) {
			close(taskPopped)
			<-releasePopped
		}
		return picked
	}).Build().UnPatch()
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
	scheduler.backoffs.Remove(1)
	scheduler.schedule()
	scheduler.localWG.Wait()
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
	assert.False(t, scheduler.runningTasks.Contain(1))
	assert.False(t, scheduler.localTasks.Contain(1))
	assert.Equal(t, 2, attempts)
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

type cancelableTestTask struct {
	id         int64
	taskType   taskcommon.Type
	slot       int64
	state      atomic.Int32
	canceled   atomic.Bool
	onCreate   func(nodeID int64, cluster session.Cluster, resource taskcommon.Resource)
	onQuery    func(cluster session.Cluster)
	onDrop     func(cluster session.Cluster)
	createNode atomic.Int64
}

func newCancelableTestTask(id int64, initial taskcommon.State) *cancelableTestTask {
	tk := &cancelableTestTask{
		id:       id,
		taskType: taskcommon.Compaction,
		slot:     1,
	}
	tk.state.Store(int32(initial))
	tk.createNode.Store(-999)
	return tk
}

func (t *cancelableTestTask) GetTaskID() int64                           { return t.id }
func (t *cancelableTestTask) GetTaskType() taskcommon.Type               { return t.taskType }
func (t *cancelableTestTask) GetTaskState() taskcommon.State             { return taskcommon.State(t.state.Load()) }
func (t *cancelableTestTask) GetTaskSlot() int64                         { return t.slot }
func (t *cancelableTestTask) GetTaskResource() taskcommon.Resource       { return taskcommon.Resource{} }
func (t *cancelableTestTask) GetTaskVersion() int64                      { return 1 }
func (t *cancelableTestTask) SetTaskTime(taskcommon.TimeType, time.Time) {}
func (t *cancelableTestTask) GetTaskTime(taskcommon.TimeType) time.Time  { return time.Time{} }
func (t *cancelableTestTask) Cancel()                                    { t.canceled.Store(true) }
func (t *cancelableTestTask) IsCanceled() bool                           { return t.canceled.Load() }

func (t *cancelableTestTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	t.createNode.Store(nodeID)
	if t.onCreate != nil {
		t.onCreate(nodeID, cluster, resource)
	}
}

func (t *cancelableTestTask) QueryTaskOnWorker(cluster session.Cluster) {
	if t.onQuery != nil {
		t.onQuery(cluster)
	}
}

func (t *cancelableTestTask) DropTaskOnWorker(cluster session.Cluster) {
	if t.onDrop != nil {
		t.onDrop(cluster)
	}
}

func TestGlobalScheduler_TryRemovePendingTask(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()

	// 1. Unknown/already-exited task returns true.
	require.True(t, scheduler.TryRemovePendingTask(999))

	// 2. Pending Init task is removed non-blockingly without worker RPC.
	pending := newCancelableTestTask(1, taskcommon.Init)
	scheduler.Enqueue(pending)
	scheduler.backoffs.Insert(1, &taskBackoff{failures: 1, notBefore: time.Now().Add(time.Minute)})
	scheduler.nextChecks.Insert(1, time.Now().Add(time.Minute))
	require.True(t, scheduler.HasTask(1))

	require.True(t, scheduler.TryRemovePendingTask(1))
	require.False(t, scheduler.HasTask(1))
	require.Zero(t, scheduler.pendingTasks.TaskCount())
	require.Zero(t, scheduler.tasks.Len())
	require.Zero(t, scheduler.backoffs.Len())
	require.Zero(t, scheduler.nextChecks.Len())

	// 3. Running task is NOT removed.
	running := newCancelableTestTask(2, taskcommon.InProgress)
	scheduler.Enqueue(running)
	require.False(t, scheduler.TryRemovePendingTask(2))
	require.True(t, scheduler.HasTask(2))
	require.True(t, scheduler.runningTasks.Contain(2))

	// 4. Local task is NOT removed.
	local := newCancelableTestTask(3, taskcommon.Init)
	scheduler.Enqueue(local)
	popped := scheduler.pendingTasks.Pop()
	scheduler.localTasks.Insert(3, popped)
	require.False(t, scheduler.TryRemovePendingTask(3))
	require.True(t, scheduler.HasTask(3))

	// 5. In-flight callback holding s.mu.RLock returns false immediately (non-blocking).
	inFlight := newCancelableTestTask(4, taskcommon.Init)
	scheduler.Enqueue(inFlight)
	scheduler.mu.RLock(4)
	require.False(t, scheduler.TryRemovePendingTask(4))
	scheduler.mu.RUnlock(4)
	require.True(t, scheduler.TryRemovePendingTask(4))
	require.False(t, scheduler.HasTask(4))
}

func TestGlobalScheduler_HasTaskWaitsForCallbackExit(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()

	dropEntered := make(chan struct{})
	dropRelease := make(chan struct{})
	running := newCancelableTestTask(10, taskcommon.InProgress)
	running.onQuery = func(session.Cluster) {
		running.state.Store(int32(taskcommon.Failed))
	}
	running.onDrop = func(session.Cluster) {
		close(dropEntered)
		<-dropRelease
	}

	scheduler.Enqueue(running)

	checkDone := make(chan struct{})
	go func() {
		defer close(checkDone)
		scheduler.check()
	}()

	<-dropEntered
	require.True(t, scheduler.HasTask(10), "HasTask must return true while DropTaskOnWorker is in flight")
	close(dropRelease)
	<-checkDone
	require.False(t, scheduler.HasTask(10), "HasTask must return false after check callback fully exits")

	// Even after removeTask clears s.tasks, if a callback still holds s.mu.RLock,
	// HasTask MUST return true until s.mu.RUnlock releases the callback.
	afterRemove := newCancelableTestTask(11, taskcommon.InProgress)
	scheduler.Enqueue(afterRemove)
	scheduler.mu.RLock(11)
	scheduler.removeTask(11)
	require.False(t, scheduler.tasks.Contain(11))
	require.True(t, scheduler.HasTask(11), "HasTask must return true while callback still holds s.mu after removeTask")
	scheduler.mu.RUnlock(11)
	require.False(t, scheduler.HasTask(11))
}

func TestGlobalScheduler_CanceledPendingTaskBypassesFullSlots(t *testing.T) {
	t.Run("canceled task at head retires with zero slots", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		tk := newCancelableTestTask(20, taskcommon.Init)
		tk.Cancel()
		tk.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			tk.state.Store(int32(taskcommon.Failed))
		}
		scheduler.Enqueue(tk)
		scheduler.schedule()

		require.Equal(t, int64(NullNodeID), tk.createNode.Load())
		require.False(t, scheduler.HasTask(20))
		require.Zero(t, scheduler.pendingTasks.TaskCount())
	})

	t.Run("canceled task behind blocked head retires via completeLocalTasksBehind", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		head := newCancelableTestTask(21, taskcommon.Init)
		behind := newCancelableTestTask(22, taskcommon.Init)
		behind.Cancel()
		retired := make(chan struct{})
		behind.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			behind.state.Store(int32(taskcommon.Failed))
			close(retired)
		}

		scheduler.Enqueue(head)
		scheduler.Enqueue(behind)
		scheduler.schedule()

		select {
		case <-retired:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for canceled task behind blocked head to retire")
		}
		scheduler.localWG.Wait()

		require.Equal(t, int64(NullNodeID), behind.createNode.Load())
		require.False(t, scheduler.HasTask(22))
		require.True(t, scheduler.HasTask(21), "non-canceled head task must remain queued")
		require.Equal(t, 1, scheduler.pendingTasks.TaskCount())
	})
}

func TestGlobalScheduler_TryRemoveAndHasTaskConcurrentRace(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 4},
	}).Maybe()

	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()

	const numTasks = 64
	tasks := make([]*cancelableTestTask, numTasks)
	for i := 0; i < numTasks; i++ {
		tk := newCancelableTestTask(int64(i+1), taskcommon.Init)
		tk.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			if tk.IsCanceled() {
				tk.state.Store(int32(taskcommon.Failed))
				return
			}
			tk.state.Store(int32(taskcommon.InProgress))
		}
		tk.onQuery = func(session.Cluster) {
			if tk.IsCanceled() {
				tk.state.Store(int32(taskcommon.Failed))
			} else {
				tk.state.Store(int32(taskcommon.Finished))
			}
		}
		tasks[i] = tk
	}

	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for _, tk := range tasks {
			scheduler.Enqueue(tk)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			scheduler.schedule()
			scheduler.check()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < numTasks; i++ {
			tasks[i].Cancel()
			_ = scheduler.TryRemovePendingTask(int64(i + 1))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < numTasks*2; i++ {
			_ = scheduler.HasTask(int64(i%numTasks + 1))
			_ = scheduler.GetPendingTaskCount(taskcommon.Compaction)
		}
	}()
	wg.Wait()
	scheduler.localWG.Wait()
}

type dropConfirmableTestTask struct {
	*cancelableTestTask
	onDropWithErr func(session.Cluster) error
}

func (d *dropConfirmableTestTask) DropTaskOnWorkerWithError(cluster session.Cluster) error {
	if d.onDropWithErr != nil {
		return d.onDropWithErr(cluster)
	}
	return nil
}

func TestGlobalScheduler_DropConfirmableRetriesUntilSuccessAndSkipsReQuery(t *testing.T) {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
	defer pt.Reset(pt.DataCoordCfg.TaskRetryBackoffInterval.Key)

	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	scheduler.queryPollInterval = 0

	var queryCalls, dropCalls atomic.Int32
	base := newCancelableTestTask(301, taskcommon.InProgress)
	base.onQuery = func(session.Cluster) {
		queryCalls.Add(1)
		base.state.Store(int32(taskcommon.Failed))
	}
	tk := &dropConfirmableTestTask{
		cancelableTestTask: base,
		onDropWithErr: func(session.Cluster) error {
			if dropCalls.Add(1) == 1 {
				return context.DeadlineExceeded
			}
			return nil
		},
	}

	scheduler.Enqueue(tk)

	// Tick 1: Query transitions to Failed, first Drop fails -> MUST stay tracked in runningTasks.
	scheduler.check()
	require.Equal(t, int32(1), queryCalls.Load())
	require.Equal(t, int32(1), dropCalls.Load())
	require.True(t, scheduler.HasTask(301), "task must stay tracked when DropTaskOnWorkerWithError fails")
	require.True(t, scheduler.runningTasks.Contain(301))

	// Tick 2: Task is already Failed -> MUST skip QueryTaskOnWorker and retry only Drop!
	scheduler.check()
	require.Equal(t, int32(1), queryCalls.Load(), "must NOT re-run QueryTaskOnWorker while retrying failed Drop")
	require.Equal(t, int32(2), dropCalls.Load())
	require.False(t, scheduler.HasTask(301), "task must be removed once DropTaskOnWorkerWithError succeeds")
	require.Zero(t, scheduler.tasks.Len())
	require.Zero(t, scheduler.runningTasks.Len())
	require.Zero(t, scheduler.backoffs.Len())
	require.Zero(t, scheduler.nextChecks.Len())
}

func TestGlobalScheduler_CanceledRetryTaskRoutesToRunningForDrop(t *testing.T) {
	t.Run("zero slots at head moves canceled Retry task to runningTasks without slots", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()
		scheduler.queryPollInterval = 0

		var dropCalls atomic.Int32
		base := newCancelableTestTask(401, taskcommon.Init)
		base.onQuery = func(session.Cluster) {
			base.state.Store(int32(taskcommon.Failed))
		}
		tk := &dropConfirmableTestTask{
			cancelableTestTask: base,
			onDropWithErr: func(session.Cluster) error {
				dropCalls.Add(1)
				return nil
			},
		}

		scheduler.Enqueue(tk)
		// Simulate timeout -> Retry pushed back to pendingTasks with backoff, then Cancel arrives.
		base.state.Store(int32(taskcommon.Retry))
		scheduler.backoffs.Insert(401, &taskBackoff{failures: 1, notBefore: time.Now().Add(time.Minute)})
		tk.Cancel()

		scheduler.schedule()
		require.True(t, scheduler.runningTasks.Contain(401), "canceled Retry task must move to runningTasks even with 0 slots")
		require.Zero(t, scheduler.pendingTasks.TaskCount())

		scheduler.check()
		require.Equal(t, int32(1), dropCalls.Load())
		require.False(t, scheduler.HasTask(401))
	})

	t.Run("zero slots behind blocked head moves canceled Retry task to runningTasks", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()
		scheduler.queryPollInterval = 0

		head := newCancelableTestTask(402, taskcommon.Init)
		var dropCalls atomic.Int32
		base := newCancelableTestTask(403, taskcommon.Init)
		base.onQuery = func(session.Cluster) {
			base.state.Store(int32(taskcommon.Failed))
		}
		behind := &dropConfirmableTestTask{
			cancelableTestTask: base,
			onDropWithErr: func(session.Cluster) error {
				dropCalls.Add(1)
				return nil
			},
		}

		scheduler.Enqueue(head)
		scheduler.Enqueue(behind)
		base.state.Store(int32(taskcommon.Retry))
		behind.Cancel()

		scheduler.schedule()
		require.True(t, scheduler.runningTasks.Contain(403))
		require.Equal(t, 1, scheduler.pendingTasks.TaskCount())

		scheduler.check()
		require.Equal(t, int32(1), dropCalls.Load())
		require.False(t, scheduler.HasTask(403))
		require.True(t, scheduler.HasTask(402))
	})

	t.Run("available slots dispatch path routes canceled Retry task to runningTasks", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 4},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()
		scheduler.queryPollInterval = 0

		var dropCalls atomic.Int32
		base := newCancelableTestTask(404, taskcommon.Init)
		base.onQuery = func(session.Cluster) {
			base.state.Store(int32(taskcommon.Failed))
		}
		tk := &dropConfirmableTestTask{
			cancelableTestTask: base,
			onDropWithErr: func(session.Cluster) error {
				dropCalls.Add(1)
				return nil
			},
		}

		scheduler.Enqueue(tk)
		base.state.Store(int32(taskcommon.Retry))
		tk.Cancel()

		scheduler.schedule()
		require.True(t, scheduler.runningTasks.Contain(404))
		scheduler.check()
		require.Equal(t, int32(1), dropCalls.Load())
		require.False(t, scheduler.HasTask(404))
	})

	t.Run("non-canceled DropConfirmable Retry task in execPool routes to runningTasks for Drop", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 4},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()
		scheduler.queryPollInterval = 0

		var dropCalls atomic.Int32
		base := newCancelableTestTask(405, taskcommon.Init)
		base.onQuery = func(session.Cluster) {
			// Simulate Inspector detaching/canceling or worker moving to terminal failed.
			base.state.Store(int32(taskcommon.Failed))
		}
		tk := &dropConfirmableTestTask{
			cancelableTestTask: base,
			onDropWithErr: func(session.Cluster) error {
				dropCalls.Add(1)
				return nil
			},
		}

		scheduler.Enqueue(tk)
		// Task is NOT canceled when schedule() pops it with available slots in taskcommon.Retry.
		base.state.Store(int32(taskcommon.Retry))
		require.False(t, tk.IsCanceled())

		scheduler.schedule()
		require.True(t, scheduler.HasTask(405), "non-canceled DropConfirmable Retry task must NOT be silently dropped")
		require.True(t, scheduler.runningTasks.Contain(405))

		scheduler.check()
		require.Equal(t, int32(1), dropCalls.Load())
		require.False(t, scheduler.HasTask(405))
	})
}

type pendingDropSafetyTask struct {
	*dropConfirmableTestTask
	pendingDrop atomic.Bool
}

func (p *pendingDropSafetyTask) HasPendingWorkerDrop() bool {
	return p.pendingDrop.Load()
}

func TestGlobalScheduler_FinishCreateSafetyValveRoutesPendingDropToRunning(t *testing.T) {
	for _, terminalState := range []taskcommon.State{taskcommon.Failed, taskcommon.Finished} {
		t.Run(terminalState.String(), func(t *testing.T) {
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
				1: {NodeID: 1, AvailableSlots: 4},
			}).Once()

			scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
			defer scheduler.Stop()
			scheduler.queryPollInterval = 0

			var queryCalls, dropCalls atomic.Int32
			base := newCancelableTestTask(406, taskcommon.Init)
			tk := &pendingDropSafetyTask{
				dropConfirmableTestTask: &dropConfirmableTestTask{
					cancelableTestTask: base,
				},
			}
			tk.pendingDrop.Store(true)
			base.onCreate = func(int64, session.Cluster, taskcommon.Resource) {
				// CreateTaskOnWorker reaches terminal state while still retaining an un-dropped worker node.
				base.state.Store(int32(terminalState))
			}
			base.onQuery = func(session.Cluster) {
				queryCalls.Add(1)
			}
			tk.onDropWithErr = func(session.Cluster) error {
				dropCalls.Add(1)
				tk.pendingDrop.Store(false)
				return nil
			}

			scheduler.Enqueue(tk)
			scheduler.schedule()

			require.True(t, scheduler.HasTask(406), "finishCreate safety valve must keep %s task tracked when HasPendingWorkerDrop is true", terminalState)
			require.True(t, scheduler.runningTasks.Contain(406))

			scheduler.check()
			require.Zero(t, queryCalls.Load(), "already-terminal DropConfirmable task must skip QueryTaskOnWorker")
			require.Equal(t, int32(1), dropCalls.Load())
			require.False(t, scheduler.HasTask(406))
		})
	}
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
			s.publishSlots = make(chan struct{}, slots)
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
			require.Len(t, s.publishSlots, 1)
			first.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)

			release()
			s.publishWG.Wait()
			require.False(t, s.tasks.Contain(1))
			require.Empty(t, s.publishSlots)
			if slots == 1 {
				s.RemoveTask(3)
				checkPublicationRound(t, s.check)
				require.Equal(t, 1, second.queries)
				require.True(t, s.nextChecks.Contain(2))
			}
		})
	}
}

func TestGlobalScheduler_TerminalTasksBehindZeroSlotHeadNeverStarve(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
		1: {NodeID: 1, AvailableSlots: 0},
	}).Once()

	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	scheduler.queryPollInterval = 0

	// Head task A (lower ID) is blocked on zero worker slots.
	head := newCancelableTestTask(501, taskcommon.Init)

	// Behind task B (no pending worker drop) became Failed without Cancel().
	behindNoDrop := &pendingDropSafetyTask{
		dropConfirmableTestTask: &dropConfirmableTestTask{
			cancelableTestTask: newCancelableTestTask(502, taskcommon.Init),
		},
	}

	// Behind task C (has pending worker drop) became Finished without Cancel().
	var dropCalls atomic.Int32
	behindWithDrop := &pendingDropSafetyTask{
		dropConfirmableTestTask: &dropConfirmableTestTask{
			cancelableTestTask: newCancelableTestTask(503, taskcommon.Init),
			onDropWithErr: func(session.Cluster) error {
				dropCalls.Add(1)
				return nil
			},
		},
	}
	behindWithDrop.pendingDrop.Store(true)

	scheduler.Enqueue(head)
	scheduler.Enqueue(behindNoDrop)
	scheduler.Enqueue(behindWithDrop)

	behindNoDrop.state.Store(int32(taskcommon.Failed))
	behindWithDrop.state.Store(int32(taskcommon.Finished))

	scheduler.schedule()

	require.True(t, scheduler.HasTask(501), "head task A remains queued behind 0 slots")
	require.Equal(t, 1, scheduler.pendingTasks.TaskCount())
	require.False(t, scheduler.HasTask(502), "terminal task B without pending drop must be unregistered immediately")
	require.True(t, scheduler.runningTasks.Contain(503), "terminal task C with pending drop must move to runningTasks")

	scheduler.check()
	require.Equal(t, int32(1), dropCalls.Load())
	require.False(t, scheduler.HasTask(503))
}

func TestGlobalScheduler_CancelTaskBeforeEnqueue(t *testing.T) {
	t.Run("Init task pre-canceled before Enqueue never dispatches even with free slots", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 8},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		// Cancel arrives BEFORE Enqueue (mirrors compactionInspector.LoadMeta -> analyzeInspector.Start).
		scheduler.CancelTask(601)

		var dispatchedNode atomic.Int64
		tk := newCancelableTestTask(601, taskcommon.Init)
		tk.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			dispatchedNode.Store(nodeID)
			require.True(t, tk.IsCanceled())
			tk.state.Store(int32(taskcommon.Failed))
		}

		scheduler.Enqueue(tk)
		require.True(t, tk.IsCanceled(), "Enqueue must immediately apply pending CancelTask")

		scheduler.schedule()
		require.Equal(t, int64(NullNodeID), dispatchedNode.Load(), "pre-canceled Init task must retire via NullNodeID without worker dispatch")
		require.False(t, scheduler.HasTask(601))
	})

	t.Run("InProgress task pre-canceled before Enqueue enters runningTasks already canceled", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()
		scheduler.queryPollInterval = 0

		scheduler.CancelTask(602)

		var sawCanceledOnFirstQuery atomic.Bool
		tk := newCancelableTestTask(602, taskcommon.InProgress)
		tk.onQuery = func(session.Cluster) {
			sawCanceledOnFirstQuery.Store(tk.IsCanceled())
			tk.state.Store(int32(taskcommon.Failed))
		}

		scheduler.Enqueue(tk)
		require.True(t, tk.IsCanceled())
		require.True(t, scheduler.runningTasks.Contain(602))

		scheduler.check()
		require.True(t, sawCanceledOnFirstQuery.Load())
		require.False(t, scheduler.HasTask(602))
	})

	t.Run("ClearPendingCancel drops unused pre-cancel entry", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		scheduler.CancelTask(603)
		scheduler.ClearPendingCancel(603)

		tk := newCancelableTestTask(603, taskcommon.Init)
		scheduler.Enqueue(tk)
		require.False(t, tk.IsCanceled())
	})
}

func TestGlobalScheduler_TryRemovePendingTask_PreservesPendingWorkerDrop(t *testing.T) {
	cluster := session.NewMockCluster(t)
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()

	tk := &pendingDropSafetyTask{
		dropConfirmableTestTask: &dropConfirmableTestTask{
			cancelableTestTask: newCancelableTestTask(610, taskcommon.Init),
		},
	}
	tk.pendingDrop.Store(true)

	scheduler.Enqueue(tk)
	require.False(t, scheduler.TryRemovePendingTask(610), "TryRemovePendingTask must return false while HasPendingWorkerDrop is true")
	require.True(t, scheduler.HasTask(610))

	tk.pendingDrop.Store(false)
	require.True(t, scheduler.TryRemovePendingTask(610), "TryRemovePendingTask must succeed once pending worker drop is cleared")
	require.False(t, scheduler.HasTask(610))
}

type prevWorkerVerifierTestTask struct {
	*cancelableTestTask
	hasPrev  atomic.Bool
	onVerify func(session.Cluster) bool
}

func (p *prevWorkerVerifierTestTask) HasPrevWorkerToVerify() bool {
	return p.hasPrev.Load()
}

func (p *prevWorkerVerifierTestTask) VerifyPrevWorker(cluster session.Cluster) bool {
	if p.onVerify != nil {
		return p.onVerify(cluster)
	}
	return false
}

func TestGlobalScheduler_PrevWorkerVerifier_BypassesSlotAllocation(t *testing.T) {
	t.Run("zero-slot cluster adopts pipelining+prevNodeID at head and behind blocked head", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 0},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		// Head task 701: has prev worker to verify -> adopted into runningTasks despite 0 slots!
		headVerify := &prevWorkerVerifierTestTask{
			cancelableTestTask: newCancelableTestTask(701, taskcommon.Init),
		}
		headVerify.hasPrev.Store(true)
		headVerify.onVerify = func(session.Cluster) bool {
			headVerify.hasPrev.Store(false)
			headVerify.state.Store(int32(taskcommon.InProgress))
			return true
		}

		// Task 702: normal fresh task -> blocks on 0 slots.
		blocked := newCancelableTestTask(702, taskcommon.Init)

		// Task 703 behind blocked 702: has prev worker to verify -> adopted via completeLocalTasksBehind!
		behindVerify := &prevWorkerVerifierTestTask{
			cancelableTestTask: newCancelableTestTask(703, taskcommon.Init),
		}
		behindVerify.hasPrev.Store(true)
		behindAdopted := make(chan struct{})
		behindVerify.onVerify = func(session.Cluster) bool {
			behindVerify.hasPrev.Store(false)
			behindVerify.state.Store(int32(taskcommon.InProgress))
			close(behindAdopted)
			return true
		}

		scheduler.Enqueue(headVerify)
		scheduler.Enqueue(blocked)
		scheduler.Enqueue(behindVerify)

		scheduler.schedule()
		select {
		case <-behindAdopted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for behind prev-worker verification")
		}
		scheduler.localWG.Wait()

		require.True(t, scheduler.runningTasks.Contain(701), "head pipelining+prevNodeID must be adopted even with 0 slots")
		require.True(t, scheduler.runningTasks.Contain(703), "behind pipelining+prevNodeID must be adopted even behind 0-slot head")
		require.True(t, scheduler.HasTask(702), "fresh task 702 remains queued")
		require.Equal(t, 1, scheduler.pendingTasks.TaskCount())
	})

	t.Run("available-slot cluster adopts prev worker without charging nodePicker slots", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		// Exactly 1 real slot available on node 1.
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 1},
		}).Once()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		// Task 711 (lower ID): pipelining+prevNodeID -> MUST NOT consume node 1's single slot!
		adopted := &prevWorkerVerifierTestTask{
			cancelableTestTask: newCancelableTestTask(711, taskcommon.Init),
		}
		adopted.hasPrev.Store(true)
		adopted.onVerify = func(session.Cluster) bool {
			adopted.hasPrev.Store(false)
			adopted.state.Store(int32(taskcommon.InProgress))
			return true
		}

		// Task 712 (higher ID): fresh Init task requiring 1 slot -> MUST get node 1's slot in the SAME round!
		fresh := newCancelableTestTask(712, taskcommon.Init)
		fresh.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			fresh.state.Store(int32(taskcommon.InProgress))
		}

		scheduler.Enqueue(adopted)
		scheduler.Enqueue(fresh)
		scheduler.schedule()

		require.True(t, scheduler.runningTasks.Contain(711), "prev worker task must be adopted into runningTasks")
		require.Equal(t, int64(-999), adopted.createNode.Load(), "adopted task must not invoke CreateTaskOnWorker")
		require.True(t, scheduler.runningTasks.Contain(712), "fresh task must receive the uncharged real slot in the same round")
		require.Equal(t, int64(1), fresh.createNode.Load())
	})

	t.Run("cleared prev worker requeues without failure backoff and dispatches next round", func(t *testing.T) {
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: 2},
		}).Twice()

		scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
		defer scheduler.Stop()

		tk := &prevWorkerVerifierTestTask{
			cancelableTestTask: newCancelableTestTask(721, taskcommon.Init),
		}
		tk.hasPrev.Store(true)
		tk.onVerify = func(session.Cluster) bool {
			// Prev worker confirmed absent/dropped and NodeID cleared -> ready for fresh slot!
			tk.hasPrev.Store(false)
			return false
		}
		tk.onCreate = func(nodeID int64, _ session.Cluster, _ taskcommon.Resource) {
			tk.state.Store(int32(taskcommon.InProgress))
		}

		scheduler.Enqueue(tk)
		// Round 1: verifies and clears prev worker without backoff.
		scheduler.schedule()
		require.False(t, scheduler.taskInBackoff(tk), "clean prev worker clearance must not apply failure backoff")
		require.Equal(t, 1, scheduler.pendingTasks.TaskCount())

		// Round 2: immediately allocates fresh slot and dispatches.
		scheduler.schedule()
		require.True(t, scheduler.runningTasks.Contain(721))
		require.Equal(t, int64(1), tk.createNode.Load())
	})
}

func TestGlobalScheduler_CanceledRetryFromFinishCreate_PreservesBackoff(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Once()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	scheduler.queryPollInterval = 0

	tk := newCancelableTestTask(730, taskcommon.Init)
	tk.Cancel()
	var queryCalls atomic.Int32
	tk.onCreate = func(int64, session.Cluster, taskcommon.Resource) {
		tk.state.Store(int32(taskcommon.Retry))
	}
	tk.onQuery = func(session.Cluster) {
		queryCalls.Add(1)
		tk.state.Store(int32(taskcommon.Failed))
	}

	scheduler.Enqueue(tk)
	// schedule() retires canceled Init tasks via CreateTaskOnWorker(NullNodeID)
	// -> finishCreate(); when CreateTaskOnWorker returns Retry, finishCreate must
	// route it to runningTasks AND record backoff + future nextChecks instead
	// of clearing them.
	scheduler.schedule()

	require.True(t, scheduler.runningTasks.Contain(730))
	require.True(t, scheduler.backoffs.Contain(730), "canceled Retry from finishCreate must record backoff")
	nextCheck, ok := scheduler.nextChecks.Get(730)
	require.True(t, ok, "canceled Retry from finishCreate must schedule nextChecks in the future")
	require.True(t, nextCheck.After(time.Now()), "nextChecks must be in the future")

	// Immediate check() must respect nextChecks backoff and skip polling!
	scheduler.check()
	require.Zero(t, queryCalls.Load(), "immediate check() must skip polling while nextChecks backoff is active")

	// Once nextChecks expires, check() polls and converges cleanly.
	scheduler.nextChecks.Insert(730, time.Now().Add(-time.Millisecond))
	scheduler.check()
	require.Equal(t, int32(1), queryCalls.Load())
	require.False(t, scheduler.HasTask(730))
}

func TestGlobalScheduler_PublicationFairness(t *testing.T) {
	s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
	defer s.Stop()
	s.publishSlots = make(chan struct{}, 1)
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
			require.Empty(t, s.publishSlots)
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
		require.Equal(t, schedulerConcurrency, cap(s.publishSlots))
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
			require.Empty(t, s.publishSlots)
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
		require.False(t, s.startPublication(p, func() { published.Store(true) }, func() {}))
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
				if s.startPublication(p, func() {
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
