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
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
)

func initTestFailedLoadCache(t *testing.T) {
	t.Helper()
	old := meta.GlobalFailedLoadCache
	meta.GlobalFailedLoadCache = meta.NewFailedLoadCache()
	t.Cleanup(func() { meta.GlobalFailedLoadCache = old })
}

func newTimeoutBackoffScheduler(t *testing.T, replicaNodes ...[]int64) (*taskScheduler, []*meta.Replica) {
	t.Helper()
	initTestFailedLoadCache(t)
	ctx := context.Background()
	nodeMgr := session.NewNodeManager()
	for _, nodes := range replicaNodes {
		for _, n := range nodes {
			nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: n}))
		}
	}
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()
	metadata := meta.NewMeta(nil, catalog, nodeMgr)
	replicas := make([]*meta.Replica, 0, len(replicaNodes))
	for i, nodes := range replicaNodes {
		replica := utils.CreateTestReplica(int64(871+i), 1000, nodes)
		require.NoError(t, metadata.Put(ctx, replica))
		replicas = append(replicas, replica)
	}
	dist := meta.NewDistributionManager(nodeMgr)
	cluster := session.NewMockCluster(t)
	scheduler := NewScheduler(ctx, metadata, dist, nil, nil, cluster, nodeMgr)
	t.Cleanup(scheduler.Stop)
	return scheduler, replicas
}

func TestDeadlineExceededClassification(t *testing.T) {
	require.False(t, deadlineExceeded(nil))
	require.False(t, deadlineExceeded(context.Canceled))
	require.False(t, deadlineExceeded(merr.Error(merr.Status(context.Canceled))))
	require.False(t, deadlineExceeded(merr.WrapErrSegmentRequestResourceFailed("Memory")))
	require.False(t, deadlineExceeded(status.Error(codes.Unavailable, "unavailable")))

	// Direct and wrapped context.DeadlineExceeded.
	require.True(t, deadlineExceeded(context.DeadlineExceeded))
	require.True(t, deadlineExceeded(fmt.Errorf("rpc failed: %w", context.DeadlineExceeded)))
	require.True(t, deadlineExceeded(merr.CheckRPCCall(nil, context.DeadlineExceeded)))

	// Milvus wire Status returned by QueryNode when ctx.Err() == context.DeadlineExceeded.
	wireStatus := merr.Status(context.DeadlineExceeded)
	require.Equal(t, merr.TimeoutCode, wireStatus.GetCode())
	require.True(t, deadlineExceeded(merr.Error(wireStatus)))
	require.True(t, deadlineExceeded(merr.CheckRPCCall(wireStatus, nil)))
	require.True(t, deadlineExceeded(merr.Wrap(merr.Error(wireStatus), "watch channel failed")))

	// Raw and merr-wrapped gRPC codes.DeadlineExceeded.
	grpcErr := status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	require.True(t, deadlineExceeded(grpcErr))
	require.True(t, deadlineExceeded(merr.Wrap(grpcErr, "failed to subscribe channel")))
	require.True(t, deadlineExceeded(merr.CheckRPCCall(nil, grpcErr)))
}

func TestTimeoutLadderTTLAndRules(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	ladder := newTimeoutLadder()
	ladder.now = func() time.Time { return now }

	const key = "871/ch-0"
	base := 2 * time.Minute
	retry := 10 * time.Minute

	require.Equal(t, base, ladder.timeout(key, base, retry))
	require.Equal(t, time.Duration(0), ladder.timeout(key, 0, retry), "disabled base timeout stays 0")

	// Deadline failure escalates to max(base, retry).
	ladder.recordTimeout(key)
	require.Equal(t, retry, ladder.timeout(key, base, retry))
	require.Equal(t, 15*time.Minute, ladder.timeout(key, 15*time.Minute, retry), "never shrinks below base")
	require.Equal(t, base, ladder.timeout(key, base, 0), "retry=0 disables escalation")

	// Just before TTL: still escalated.
	now = now.Add(timeoutBackoffTTL)
	require.Equal(t, retry, ladder.timeout(key, base, retry))

	// Past TTL: expires and reverts to base.
	now = now.Add(time.Second)
	require.Equal(t, base, ladder.timeout(key, base, retry))

	// Clear immediately resets back to base.
	ladder.recordTimeout(key)
	require.Equal(t, retry, ladder.timeout(key, base, retry))
	ladder.clear(key)
	require.Equal(t, base, ladder.timeout(key, base, retry))
}

func TestSchedulerChannelTimeoutLadderLifecycle(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.ChannelTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	scheduler, replicas := newTimeoutBackoffScheduler(t, []int64{7, 8}, []int64{9})
	replicaA, replicaB := replicas[0], replicas[1]
	base := 2 * time.Minute
	retry := 10 * time.Minute

	newWatchTask := func(replica *meta.Replica, node int64) *ChannelTask {
		ct, err := NewChannelTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
			replica, NewChannelAction(node, ActionTypeGrow, "ch-1"))
		require.NoError(t, err)
		t.Cleanup(func() { ct.Cancel(nil) })
		return ct
	}

	// Attempt 1 on replica A / node 7 uses base timeout.
	t1 := newWatchTask(replicaA, 7)
	require.NoError(t, scheduler.Add(t1))
	require.Equal(t, base, t1.Timeout())

	// Simulate QueryNode returning merr.Status(context.DeadlineExceeded).
	t1.Fail(merr.Error(merr.Status(context.DeadlineExceeded)))
	scheduler.remove(t1)

	// Attempt 2 on replica A escalates even when retried on a different node (node 8);
	// replica B is unaffected.
	t2 := newWatchTask(replicaA, 8)
	require.NoError(t, scheduler.Add(t2))
	require.Equal(t, retry, t2.Timeout())

	// A non-deadline failure leaves replica A escalated.
	t2.Fail(merr.WrapErrServiceUnavailable("transient"))
	scheduler.remove(t2)

	tOtherReplica := newWatchTask(replicaB, 9)
	require.NoError(t, scheduler.Add(tOtherReplica))
	require.Equal(t, base, tOtherReplica.Timeout())
	tOtherReplica.SetStatus(TaskStatusSucceeded)
	scheduler.remove(tOtherReplica)

	// Replica B succeeding must not clear replica A's escalation.
	t3 := newWatchTask(replicaA, 7)
	require.NoError(t, scheduler.Add(t3))
	require.Equal(t, retry, t3.Timeout())

	// Success on replica A immediately resets replica A back to base timeout.
	t3.SetStatus(TaskStatusSucceeded)
	scheduler.remove(t3)

	t4 := newWatchTask(replicaA, 7)
	require.NoError(t, scheduler.Add(t4))
	require.Equal(t, base, t4.Timeout())
	t4.Fail(status.Error(codes.DeadlineExceeded, "watch timed out"))
	scheduler.remove(t4)

	// Escalated move task: grow step gets retry timeout, reduce step stays on base timeout,
	// and a failure on step 1 (Reduce) still clears the escalation because step 0 (Grow) succeeded.
	scheduler.distMgr.ChannelDistManager.Update(8, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: replicaA.GetCollectionID(),
			ChannelName:  "ch-1",
		},
		Node: 8,
	})
	moveTask, err := NewChannelTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA,
		NewChannelAction(7, ActionTypeGrow, "ch-1"),
		NewChannelAction(8, ActionTypeReduce, "ch-1"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { moveTask.Cancel(nil) })
	require.NoError(t, scheduler.Add(moveTask))
	require.Equal(t, retry, moveTask.Timeout())

	moveTask.ActivateDeadline(0)
	d0, ok := moveTask.Context().Deadline()
	require.True(t, ok)
	require.Greater(t, time.Until(d0), base+time.Minute, "grow step should use escalated retry timeout")

	moveTask.StepUp() // step 0 (Grow) completed; now on step 1 (Reduce)
	moveTask.ActivateDeadline(1)
	d1, ok := moveTask.Context().Deadline()
	require.True(t, ok)
	require.LessOrEqual(t, time.Until(d1), base+time.Second, "reduce step must keep base timeout")

	moveTask.Fail(status.Error(codes.DeadlineExceeded, "reduce timed out"))
	scheduler.remove(moveTask)

	scheduler.distMgr.ChannelDistManager.Update(8)
	tAfterMoveReduceFail := newWatchTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tAfterMoveReduceFail))
	require.Equal(t, base, tAfterMoveReduceFail.Timeout(), "completed grow step must clear escalation even if reduce failed")

	// Move task dropped while still Started during its Reduce step (e.g. RemoveByNode
	// when the source node goes offline) must also clear prior escalation because
	// step 0 (Grow) already completed.
	tAfterMoveReduceFail.Fail(status.Error(codes.DeadlineExceeded, "watch timed out"))
	scheduler.remove(tAfterMoveReduceFail)
	scheduler.distMgr.ChannelDistManager.Update(8, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: replicaA.GetCollectionID(),
			ChannelName:  "ch-1",
		},
		Node: 8,
	})
	moveDroppedOnReduce, err := NewChannelTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA,
		NewChannelAction(7, ActionTypeGrow, "ch-1"),
		NewChannelAction(8, ActionTypeReduce, "ch-1"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { moveDroppedOnReduce.Cancel(nil) })
	require.NoError(t, scheduler.Add(moveDroppedOnReduce))
	require.Equal(t, retry, moveDroppedOnReduce.Timeout())
	moveDroppedOnReduce.StepUp() // step 0 (Grow) completed; still Started on step 1 (Reduce)
	scheduler.remove(moveDroppedOnReduce)
	require.Equal(t, TaskStatusCanceled, moveDroppedOnReduce.Status())

	scheduler.distMgr.ChannelDistManager.Update(8)
	tAfterReduceRemove := newWatchTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tAfterReduceRemove))
	require.Equal(t, base, tAfterReduceRemove.Timeout(), "removing a Started Move task on Reduce step must clear escalation")
	scheduler.remove(tAfterReduceRemove)
}

func TestSchedulerSegmentTimeoutLadderAndMoveActions(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.SegmentTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	const segID int64 = 4242
	scheduler, replicas := newTimeoutBackoffScheduler(t, []int64{7, 8}, []int64{9})
	replicaA, replicaB := replicas[0], replicas[1]
	scheduler.distMgr.ChannelDistManager.Update(7, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: replicaA.GetCollectionID(),
			ChannelName:  "ch-1",
		},
		Node: 7,
		View: &meta.LeaderView{
			ID:           7,
			CollectionID: replicaA.GetCollectionID(),
			Channel:      "ch-1",
			Segments: map[int64]*querypb.SegmentDist{
				segID: {NodeID: 8},
			},
		},
	})
	scheduler.distMgr.SegmentDistManager.Update(8, &meta.Segment{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  replicaA.GetCollectionID(),
			InsertChannel: "ch-1",
		},
		Node: 8,
	})
	base := 5 * time.Minute
	retry := 10 * time.Minute

	newGrowTask := func(replica *meta.Replica, node int64) *SegmentTask {
		st, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
			replica, 0, NewSegmentAction(node, ActionTypeGrow, "ch-1", segID))
		require.NoError(t, err)
		t.Cleanup(func() { st.Cancel(nil) })
		return st
	}

	// Move task whose step 0 (Grow) succeeded and step 1 (Reduce) timed out
	// must NOT escalate the segment load timeout.
	moveReduceTimeout, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA, 0,
		NewSegmentAction(7, ActionTypeGrow, "ch-1", segID),
		NewSegmentAction(8, ActionTypeReduce, "ch-1", segID),
	)
	require.NoError(t, err)
	t.Cleanup(func() { moveReduceTimeout.Cancel(nil) })
	require.NoError(t, scheduler.Add(moveReduceTimeout))
	moveReduceTimeout.StepUp() // step 0 (Grow) done; now at step 1 (Reduce)
	moveReduceTimeout.Fail(status.Error(codes.DeadlineExceeded, "reduce timed out"))
	scheduler.remove(moveReduceTimeout)

	tAfterReduce := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tAfterReduce))
	require.Equal(t, base, tAfterReduce.Timeout(), "reduce step timeout must not escalate load timeout")

	// Cancel on step 0 with wrapped gRPC DeadlineExceeded escalates next attempt
	// on replica A (even on another node) without affecting replica B.
	tAfterReduce.Cancel(merr.Wrap(status.Error(codes.DeadlineExceeded, "deadline exceeded"), "load segment"))
	scheduler.remove(tAfterReduce)

	tReplicaBFirst := newGrowTask(replicaB, 9)
	require.NoError(t, scheduler.Add(tReplicaBFirst))
	require.Equal(t, base, tReplicaBFirst.Timeout(), "replica A timeout must not escalate replica B")
	tReplicaBFirst.Fail(status.Error(codes.DeadlineExceeded, "replica B timed out"))
	scheduler.remove(tReplicaBFirst)

	// Replica A retries on node 8 and gets escalated timeout.
	tEscalated := newGrowTask(replicaA, 8)
	require.NoError(t, scheduler.Add(tEscalated))
	require.Equal(t, retry, tEscalated.Timeout())

	// A task dropped while still Started (e.g., RemoveByNode / Stop) must not clear or corrupt state.
	scheduler.remove(tEscalated)
	tStillEscalated := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tStillEscalated))
	require.Equal(t, retry, tStillEscalated.Timeout())

	// Pure reduce task succeeding must NOT clear the load timeout escalation.
	scheduler.remove(tStillEscalated)
	reduceOnly, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA, 0, NewSegmentAction(7, ActionTypeReduce, "ch-1", segID))
	require.NoError(t, err)
	t.Cleanup(func() { reduceOnly.Cancel(nil) })
	require.NoError(t, scheduler.Add(reduceOnly))
	require.Equal(t, base, reduceOnly.Timeout(), "reduce-only task should not be escalated")
	reduceOnly.SetStatus(TaskStatusSucceeded)
	scheduler.remove(reduceOnly)

	tAfterPureReduce := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tAfterPureReduce))
	require.Equal(t, retry, tAfterPureReduce.Timeout(), "reduce-only success must not reset load timeout")

	// Reopen/grow success resets replica A, leaving replica B still escalated.
	tAfterPureReduce.SetStatus(TaskStatusSucceeded)
	scheduler.remove(tAfterPureReduce)

	tResetA := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tResetA))
	require.Equal(t, base, tResetA.Timeout())
	scheduler.remove(tResetA)

	tReplicaBRetry := newGrowTask(replicaB, 9)
	require.NoError(t, scheduler.Add(tReplicaBRetry))
	require.Equal(t, retry, tReplicaBRetry.Timeout(), "replica A success must not clear replica B escalation")
	tReplicaBRetry.SetStatus(TaskStatusSucceeded)
	scheduler.remove(tReplicaBRetry)

	// Escalated segment Move task: Grow step uses retry timeout, Reduce step keeps base timeout,
	// and a Reduce failure clears the prior escalation because Grow already succeeded.
	tTimeoutAgain := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tTimeoutAgain))
	tTimeoutAgain.Fail(status.Error(codes.DeadlineExceeded, "grow timed out"))
	scheduler.remove(tTimeoutAgain)

	escalatedMove, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA, 0,
		NewSegmentAction(7, ActionTypeGrow, "ch-1", segID),
		NewSegmentAction(8, ActionTypeReduce, "ch-1", segID),
	)
	require.NoError(t, err)
	t.Cleanup(func() { escalatedMove.Cancel(nil) })
	require.NoError(t, scheduler.Add(escalatedMove))
	require.Equal(t, retry, escalatedMove.Timeout())

	escalatedMove.ActivateDeadline(0)
	d0, ok := escalatedMove.Context().Deadline()
	require.True(t, ok)
	require.Greater(t, time.Until(d0), base+time.Minute, "grow step should use escalated retry timeout")

	escalatedMove.StepUp()
	escalatedMove.ActivateDeadline(1)
	d1, ok := escalatedMove.Context().Deadline()
	require.True(t, ok)
	require.LessOrEqual(t, time.Until(d1), base+time.Second, "reduce step must keep base timeout")

	escalatedMove.Cancel(merr.WrapErrServiceUnavailable("reduce canceled"))
	scheduler.remove(escalatedMove)

	tClearedAfterMove := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tClearedAfterMove))
	require.Equal(t, base, tClearedAfterMove.Timeout(), "completed grow step must clear escalation even if reduce failed")
	scheduler.remove(tClearedAfterMove)

	// StepUp after Fail must be a no-op so a concurrent preProcess on a failed
	// single-step Reopen/Update/StatsUpdate task cannot advance step to 1 and
	// falsely clear the timeout escalation.
	reopenTask, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replicaA.GetCollectionID(),
		replicaA, 0, NewSegmentAction(7, ActionTypeReopen, "ch-1", segID))
	require.NoError(t, err)
	t.Cleanup(func() { reopenTask.Cancel(nil) })
	require.NoError(t, scheduler.Add(reopenTask))
	reopenTask.Fail(status.Error(codes.DeadlineExceeded, "reopen timed out"))
	require.Equal(t, 0, reopenTask.StepUp(), "StepUp on a failed task must not advance step")
	require.Equal(t, 0, reopenTask.Step())
	scheduler.remove(reopenTask)

	tAfterReopenTimeout := newGrowTask(replicaA, 7)
	require.NoError(t, scheduler.Add(tAfterReopenTimeout))
	require.Equal(t, retry, tAfterReopenTimeout.Timeout(), "failed reopen must escalate and not be cleared by late StepUp")
	scheduler.remove(tAfterReopenTimeout)
}

func TestSchedulerEscalatesWhenStepContextDeadlineFired(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.ChannelTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	scheduler, replicas := newTimeoutBackoffScheduler(t, []int64{9})
	replica := replicas[0]

	// Tiny timeout so step context genuinely expires with context.DeadlineExceeded.
	ct, err := NewChannelTask(context.Background(), 5*time.Millisecond, WrapIDSource(1), replica.GetCollectionID(),
		replica, NewChannelAction(9, ActionTypeGrow, "ch-ctx-deadline"))
	require.NoError(t, err)
	t.Cleanup(func() { ct.Cancel(nil) })

	require.NoError(t, scheduler.Add(ct))
	ct.ActivateDeadline(0)
	<-ct.Context().Done()
	require.ErrorIs(t, ct.Context().Err(), context.DeadlineExceeded)

	// Even if the RPC layer surfaced context.Canceled after the local deadline fired,
	// taskTimedOut sees ct.Context().Err() == context.DeadlineExceeded and escalates.
	ct.Fail(merr.Error(merr.Status(context.Canceled)))
	scheduler.remove(ct)

	ctRetry, err := NewChannelTask(context.Background(), 2*time.Minute, WrapIDSource(1), replica.GetCollectionID(),
		replica, NewChannelAction(9, ActionTypeGrow, "ch-ctx-deadline"))
	require.NoError(t, err)
	t.Cleanup(func() { ctRetry.Cancel(nil) })
	require.NoError(t, scheduler.Add(ctRetry))
	require.Equal(t, 10*time.Minute, ctRetry.Timeout())
	scheduler.remove(ctRetry)
}
