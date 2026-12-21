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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func TestProcessingSegmentMoveSurvivesSourceNodeDown(t *testing.T) {
	// Node 12 = live dst RW worker, Node 1 = stopping src RO worker, Node 14 = delegator.
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 100
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newTestSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Simulate handleNodeDown(1) followed by ReplicaObserver removing empty RO node 1.
	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.NoError(t, scheduler.meta.RemoveNode(scheduler.ctx, membershipCollectionID, membershipReplicaID, 1))

	// In-flight Move must NOT be canceled when only its source node went down.
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Dispatch while Grow(12) is still running must keep the task alive.
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.Equal(t, 0, moveTask.Step())

	// Once Grow(12) completes and lands in dist, Dispatch advances past the dead source Reduce
	// without needing rpcReturned or an executor on node 1, completing the task cleanly.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(membershipCollectionID, 1, segID, 12, 2, membershipChannel))
	scheduler.Dispatch(12)

	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
	require.Zero(t, scheduler.tasks.Len())
	require.Zero(t, scheduler.segmentTasks.Len())
	require.Zero(t, scheduler.processQueue.LenByNode(12))
	require.Empty(t, scheduler.segmentTaskDelta.records)
}

func TestWaitingSegmentMoveCanceledOnSourceNodeDown(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 101
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	moveTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	require.NoError(t, scheduler.Add(moveTask))
	require.True(t, scheduler.isCurrent(moveTask, taskWaiting))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)

	// A Move still in waitQueue (Grow never started) should be canceled so SegmentChecker can replan.
	requireReplicaUpdateTaskRetired(t, scheduler, moveTask)
}

func TestProcessingSegmentMoveCanceledOnDstOrLeaderDown(t *testing.T) {
	t.Run("dst_down", func(t *testing.T) {
		replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
		scheduler := newChannelMembershipScheduler(t, replica)
		scheduler.nodeMgr.Stopping(1)

		const segID int64 = 102
		scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
		scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))
		moveTask := newTestSegmentTask(t, replica,
			NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
			NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
		)
		moveTask.SetShardLeaderID(14)
		require.NoError(t, scheduler.Add(moveTask))
		scheduler.tryPromoteAll()
		require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

		scheduler.nodeMgr.Remove(12)
		scheduler.distMgr.SegmentDistManager.Update(12)
		scheduler.RemoveByNode(12)
		requireReplicaUpdateTaskRetired(t, scheduler, moveTask)
	})

	t.Run("shard_leader_is_dead_source", func(t *testing.T) {
		replica := membershipReplica([]int64{12}, []int64{1}, []int64{1}, nil)
		scheduler := newChannelMembershipScheduler(t, replica)
		scheduler.nodeMgr.Stopping(1)

		const segID int64 = 103
		scheduler.distMgr.ChannelDistManager.Update(1, membershipChannelOn(1, 1))
		scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))
		moveTask := newTestSegmentTask(t, replica,
			NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
			NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
		)
		moveTask.SetShardLeaderID(1)
		require.NoError(t, scheduler.Add(moveTask))
		scheduler.tryPromoteAll()
		require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

		scheduler.nodeMgr.Remove(1)
		scheduler.distMgr.SegmentDistManager.Update(1)
		scheduler.RemoveByNode(1)
		requireReplicaUpdateTaskRetired(t, scheduler, moveTask)
	})
}

func TestProcessingChannelMoveStillCanceledOnSourceNodeDown(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{12}, []int64{1})
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	scheduler.distMgr.ChannelDistManager.Update(1, membershipChannelOn(1, 1))
	moveTask := newTestChannelTask(t, replica,
		NewChannelAction(12, ActionTypeGrow, membershipChannel),
		NewChannelAction(1, ActionTypeReduce, membershipChannel),
	)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.ChannelDistManager.Update(1)
	scheduler.RemoveByNode(1)
	requireReplicaUpdateTaskRetired(t, scheduler, moveTask)
}

func TestProcessingSegmentMoveNotPreemptedByGrowAfterSourceNodeDown(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 104
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newTestSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Source node dies and its dist is cleared; Move stays alive in taskProcessing.
	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Next SegmentChecker tick submits a TaskPriorityNormal Grow for the same segment.
	// preAdd must reject it instead of preempting the in-flight Move.
	growTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	growTask.SetPriority(TaskPriorityNormal)
	require.Error(t, scheduler.Add(growTask))
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Once Grow(12) completes, the preserved Move finishes cleanly.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(membershipCollectionID, 1, segID, 12, 2, membershipChannel))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
}

func TestProcessingSegmentMoveStillPreemptedByReduceAfterSourceNodeDown(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 105
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	moveTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// A TaskPriorityNormal Reduce (e.g., segment no longer in target) must still preempt the Move.
	reduceTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	reduceTask.SetPriority(TaskPriorityNormal)
	require.NoError(t, scheduler.Add(reduceTask))
	require.Equal(t, TaskStatusCanceled, moveTask.Status())
	require.True(t, scheduler.isCurrent(reduceTask, taskWaiting))
}

func TestShardLeaderIDConcurrentReadWriteWithRemoveByNode(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 106
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	moveTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	moveTask.SetShardLeaderID(14)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			moveTask.SetShardLeaderID(14)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			scheduler.RemoveByNode(1)
		}
	}()
	wg.Wait()

	require.Equal(t, int64(14), moveTask.ShardLeaderID())
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))
}

func TestProcessingSegmentMoveSurvivesDispatchBeforeDistCleared(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 107
	scheduler.distMgr.ChannelDistManager.Update(14, membershipChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newTestSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Production crash window: SessionDelEvent removes node 1 from nodeMgr BEFORE
	// handleNodeDown finishes dh.stop() and clears SegmentDistManager.
	scheduler.nodeMgr.Remove(1)
	scheduler.RemoveExecutor(1)

	// Periodic Dispatch(dst) during this window must NOT cancel the in-flight Move.
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	// Even if Grow completes before source dist is cleared, Reduce does not advance prematurely
	// and does not dispatch to the removed executor.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(membershipCollectionID, 1, segID, 12, 2, membershipChannel))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.Equal(t, 1, moveTask.Step())

	// Once handleNodeDown clears source dist and runs RemoveByNode, the next Dispatch completes the Move.
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
}

func TestProcessingSegmentMoveCanceledWhenShardLeaderUnset(t *testing.T) {
	replica := membershipReplica([]int64{12}, []int64{1}, []int64{1}, nil)
	scheduler := newChannelMembershipScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 108
	scheduler.distMgr.ChannelDistManager.Update(1, membershipChannelOn(1, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(membershipCollectionID, 1, segID, 1, 1, membershipChannel))

	// ShardLeaderID remains -1 (executor has not started LoadSegments yet).
	moveTask := newTestSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, membershipChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, membershipChannel, segID, querypb.DataScope_Historical, 50),
	)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.isCurrent(moveTask, taskProcessing))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	requireReplicaUpdateTaskRetired(t, scheduler, moveTask)
}
