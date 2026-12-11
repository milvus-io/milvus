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
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

const (
	moveSourceDownCollectionID int64 = 1000
	moveSourceDownReplicaID    int64 = 871
	moveSourceDownChannel            = "move-source-down-channel"
)

func newMoveSourceDownScheduler(t *testing.T, replica *meta.Replica) *taskScheduler {
	t.Helper()
	paramtable.Init()
	ctx := context.Background()
	nodes := session.NewNodeManager()
	for _, id := range []int64{1, 12, 14} {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
	}
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().SaveCollection(mock.Anything, mock.Anything).Return(nil).Maybe()
	m := meta.NewMeta(func() (int64, error) { return 1, nil }, catalog, nodes)
	require.NoError(t, m.Put(ctx, replica))
	cluster := session.NewMockCluster(t)
	scheduler := NewScheduler(ctx, m, meta.NewDistributionManager(nodes), nil, nil, cluster, nodes)
	t.Cleanup(scheduler.Stop)
	return scheduler
}

func moveSourceDownReplica(rw, ro, sqrw, sqro []int64) *meta.Replica {
	return meta.NewReplica(&querypb.Replica{
		ID:            moveSourceDownReplicaID,
		CollectionID:  moveSourceDownCollectionID,
		ResourceGroup: meta.DefaultResourceGroupName,
		Nodes:         rw,
		RoNodes:       ro,
		RwSqNodes:     sqrw,
		RoSqNodes:     sqro,
	})
}

func moveSourceDownChannelOn(node, version int64) *meta.DmChannel {
	return &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{CollectionID: moveSourceDownCollectionID, ChannelName: moveSourceDownChannel},
		Node:         node,
		Version:      version,
		View: &meta.LeaderView{
			ID:           node,
			CollectionID: moveSourceDownCollectionID,
			Channel:      moveSourceDownChannel,
			Status:       &querypb.LeaderViewStatus{Serviceable: true},
		},
	}
}

func newMoveSourceDownSegmentTask(t *testing.T, replica *meta.Replica, actions ...Action) *SegmentTask {
	t.Helper()
	task, err := NewSegmentTask(context.Background(), time.Minute, WrapIDSource(1), moveSourceDownCollectionID,
		replica, commonpb.LoadPriority_LOW, actions...)
	require.NoError(t, err)
	t.Cleanup(func() { task.Cancel(nil) })
	return task
}

func newMoveSourceDownChannelTask(t *testing.T, replica *meta.Replica, actions ...Action) *ChannelTask {
	t.Helper()
	task, err := NewChannelTask(context.Background(), time.Minute, WrapIDSource(1), moveSourceDownCollectionID, replica, actions...)
	require.NoError(t, err)
	t.Cleanup(func() { task.Cancel(nil) })
	return task
}

func requireMoveSourceDownTaskRetired(t *testing.T, scheduler *taskScheduler, task Task) {
	t.Helper()
	require.Equal(t, TaskStatusCanceled, task.Status())
	require.Error(t, task.Err())
	require.ErrorIs(t, task.Context().Err(), context.Canceled)
	require.Zero(t, scheduler.tasks.Len())
	require.Zero(t, scheduler.waitQueue.Len())
	for _, node := range []int64{1, 12, 14} {
		require.Zero(t, scheduler.processQueue.LenByNode(node))
		require.Zero(t, scheduler.GetChannelTaskDelta(node, moveSourceDownCollectionID))
	}
	require.Zero(t, scheduler.segmentTasks.Len())
	require.Zero(t, scheduler.channelTasks.Len())
	require.Empty(t, scheduler.segmentTaskDelta.records)
	require.Zero(t, scheduler.channelTaskDelta.taskIDRecords.Len())
}

func TestProcessingSegmentMoveSurvivesSourceNodeDown(t *testing.T) {
	// Node 12 = live dst RW worker, Node 1 = stopping src RO worker, Node 14 = delegator.
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 100
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newMoveSourceDownSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Simulate handleNodeDown(1) followed by ReplicaObserver removing empty RO node 1.
	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.NoError(t, scheduler.meta.RemoveNode(scheduler.ctx, moveSourceDownCollectionID, moveSourceDownReplicaID, 1))

	// In-flight Move must NOT be canceled when only its source node went down.
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Dispatch while Grow(12) is still running must keep the task alive.
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.Equal(t, 0, moveTask.Step())

	// Once Grow(12) completes and lands in dist, Dispatch advances past the dead source Reduce
	// without needing rpcReturned or an executor on node 1, completing the task cleanly.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 12, 2, moveSourceDownChannel))
	scheduler.Dispatch(12)

	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
	require.Zero(t, scheduler.tasks.Len())
	require.Zero(t, scheduler.segmentTasks.Len())
	require.Zero(t, scheduler.processQueue.LenByNode(12))
	require.Empty(t, scheduler.segmentTaskDelta.records)
}

func TestWaitingSegmentMoveCanceledOnSourceNodeDown(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 101
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	moveTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	require.NoError(t, scheduler.Add(moveTask))
	require.False(t, scheduler.processQueue.Contains(moveTask))
	require.Equal(t, 1, scheduler.waitQueue.Len())

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)

	// A Move still in waitQueue (Grow never started) should be canceled so SegmentChecker can replan.
	requireMoveSourceDownTaskRetired(t, scheduler, moveTask)
}

func TestProcessingSegmentMoveCanceledOnDstOrLeaderDown(t *testing.T) {
	t.Run("dst_down", func(t *testing.T) {
		replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
		scheduler := newMoveSourceDownScheduler(t, replica)
		scheduler.nodeMgr.Stopping(1)

		const segID int64 = 102
		scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
		scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))
		moveTask := newMoveSourceDownSegmentTask(t, replica,
			NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
			NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		)
		moveTask.SetShardLeaderID(14)
		require.NoError(t, scheduler.Add(moveTask))
		scheduler.tryPromoteAll()
		require.True(t, scheduler.processQueue.Contains(moveTask))

		scheduler.nodeMgr.Remove(12)
		scheduler.distMgr.SegmentDistManager.Update(12)
		scheduler.RemoveByNode(12)
		requireMoveSourceDownTaskRetired(t, scheduler, moveTask)
	})

	t.Run("shard_leader_is_dead_source", func(t *testing.T) {
		replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{1}, nil)
		scheduler := newMoveSourceDownScheduler(t, replica)
		scheduler.nodeMgr.Stopping(1)

		const segID int64 = 103
		scheduler.distMgr.ChannelDistManager.Update(1, moveSourceDownChannelOn(1, 1))
		scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))
		moveTask := newMoveSourceDownSegmentTask(t, replica,
			NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
			NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		)
		moveTask.SetShardLeaderID(1)
		require.NoError(t, scheduler.Add(moveTask))
		scheduler.tryPromoteAll()
		require.True(t, scheduler.processQueue.Contains(moveTask))

		scheduler.nodeMgr.Remove(1)
		scheduler.distMgr.SegmentDistManager.Update(1)
		scheduler.RemoveByNode(1)
		requireMoveSourceDownTaskRetired(t, scheduler, moveTask)
	})
}

func TestProcessingChannelMoveStillCanceledOnSourceNodeDown(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{12}, []int64{1})
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	scheduler.distMgr.ChannelDistManager.Update(1, moveSourceDownChannelOn(1, 1))
	moveTask := newMoveSourceDownChannelTask(t, replica,
		NewChannelAction(12, ActionTypeGrow, moveSourceDownChannel),
		NewChannelAction(1, ActionTypeReduce, moveSourceDownChannel),
	)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.ChannelDistManager.Update(1)
	scheduler.RemoveByNode(1)
	requireMoveSourceDownTaskRetired(t, scheduler, moveTask)
}

func TestProcessingSegmentMoveNotPreemptedByGrowAfterSourceNodeDown(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 104
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newMoveSourceDownSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Source node dies and its dist is cleared; Move stays alive in processQueue.
	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Next SegmentChecker tick submits a TaskPriorityNormal Grow for the same segment.
	// preAdd must reject it instead of preempting the in-flight Move.
	growTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	growTask.SetPriority(TaskPriorityNormal)
	require.Error(t, scheduler.Add(growTask))
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Once Grow(12) completes, the preserved Move finishes cleanly.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 12, 2, moveSourceDownChannel))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
}

func TestProcessingSegmentMoveStillPreemptedByReduceAfterSourceNodeDown(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 105
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	moveTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// A TaskPriorityNormal Reduce (e.g., segment no longer in target) must still preempt the Move.
	reduceTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	reduceTask.SetPriority(TaskPriorityNormal)
	require.NoError(t, scheduler.Add(reduceTask))
	require.Equal(t, TaskStatusCanceled, moveTask.Status())
	require.Equal(t, 1, scheduler.waitQueue.Len())
	require.False(t, scheduler.processQueue.Contains(moveTask))
}

func TestShardLeaderIDConcurrentReadWriteWithRemoveByNode(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 106
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	moveTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	moveTask.SetShardLeaderID(14)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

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
	require.True(t, scheduler.processQueue.Contains(moveTask))
}

func TestProcessingSegmentMoveSurvivesDispatchBeforeDistCleared(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{14}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 107
	scheduler.distMgr.ChannelDistManager.Update(14, moveSourceDownChannelOn(14, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	growAction := NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	reduceAction := NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50)
	moveTask := newMoveSourceDownSegmentTask(t, replica, growAction, reduceAction)
	moveTask.SetPriority(TaskPriorityLow)
	moveTask.SetShardLeaderID(14)

	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Production crash window: SessionDelEvent removes node 1 from nodeMgr BEFORE
	// handleNodeDown finishes dh.stop() and clears SegmentDistManager.
	scheduler.nodeMgr.Remove(1)
	scheduler.RemoveExecutor(1)

	// Periodic Dispatch(dst) during this window must NOT cancel the in-flight Move.
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.NoError(t, moveTask.Context().Err())
	require.True(t, scheduler.processQueue.Contains(moveTask))

	// Even if Grow completes before source dist is cleared, Reduce does not advance prematurely
	// and does not dispatch to the removed executor.
	growAction.rpcReturned.Store(true)
	scheduler.distMgr.SegmentDistManager.Update(12, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 12, 2, moveSourceDownChannel))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusStarted, moveTask.Status())
	require.Equal(t, 1, moveTask.Step())

	// Once handleNodeDown clears source dist and runs RemoveByNode, the next Dispatch completes the Move.
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	require.True(t, scheduler.processQueue.Contains(moveTask))
	scheduler.Dispatch(12)
	require.Equal(t, TaskStatusSucceeded, moveTask.Status())
}

func TestProcessingSegmentMoveCanceledWhenShardLeaderUnset(t *testing.T) {
	replica := moveSourceDownReplica([]int64{12}, []int64{1}, []int64{1}, nil)
	scheduler := newMoveSourceDownScheduler(t, replica)
	scheduler.nodeMgr.Stopping(1)

	const segID int64 = 108
	scheduler.distMgr.ChannelDistManager.Update(1, moveSourceDownChannelOn(1, 1))
	scheduler.distMgr.SegmentDistManager.Update(1, utils.CreateTestSegment(moveSourceDownCollectionID, 1, segID, 1, 1, moveSourceDownChannel))

	// ShardLeaderID remains -1 (executor has not started LoadSegments yet).
	moveTask := newMoveSourceDownSegmentTask(t, replica,
		NewSegmentActionWithScope(12, ActionTypeGrow, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
		NewSegmentActionWithScope(1, ActionTypeReduce, moveSourceDownChannel, segID, querypb.DataScope_Historical, 50),
	)
	require.NoError(t, scheduler.Add(moveTask))
	scheduler.tryPromoteAll()
	require.True(t, scheduler.processQueue.Contains(moveTask))

	scheduler.nodeMgr.Remove(1)
	scheduler.distMgr.SegmentDistManager.Update(1)
	scheduler.RemoveByNode(1)
	requireMoveSourceDownTaskRetired(t, scheduler, moveTask)
}
