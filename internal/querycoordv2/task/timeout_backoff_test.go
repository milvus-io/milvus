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

func newTimeoutBackoffScheduler(t *testing.T, nodes []int64) (*taskScheduler, *meta.Replica) {
	t.Helper()
	ctx := context.Background()
	nodeMgr := session.NewNodeManager()
	for _, n := range nodes {
		nodeMgr.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: n}))
	}
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().SaveReplica(mock.Anything, mock.Anything).Return(nil).Maybe()
	metadata := meta.NewMeta(nil, catalog, nodeMgr)
	replica := utils.CreateTestReplica(871, 1000, nodes)
	require.NoError(t, metadata.Put(ctx, replica))
	dist := meta.NewDistributionManager(nodeMgr)
	cluster := session.NewMockCluster(t)
	scheduler := NewScheduler(ctx, metadata, dist, nil, nil, cluster, nodeMgr)
	t.Cleanup(scheduler.Stop)
	return scheduler, replica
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

	const key = "ch-0/30"
	base := 2 * time.Minute
	retry := 10 * time.Minute

	require.Equal(t, base, ladder.timeout(key, base, retry))
	require.Equal(t, time.Duration(0), ladder.timeout(key, 0, retry), "disabled base timeout stays 0")

	// Non-deadline failure does not escalate.
	ladder.note(key, TaskStatusFailed, false)
	require.Equal(t, base, ladder.timeout(key, base, retry))

	// Deadline failure escalates to max(base, retry).
	ladder.note(key, TaskStatusFailed, true)
	require.Equal(t, retry, ladder.timeout(key, base, retry))
	require.Equal(t, 15*time.Minute, ladder.timeout(key, 15*time.Minute, retry), "never shrinks below base")
	require.Equal(t, base, ladder.timeout(key, base, 0), "retry=0 disables escalation")

	// Non-deadline failure while escalated keeps escalation intact.
	ladder.note(key, TaskStatusFailed, false)
	require.Equal(t, retry, ladder.timeout(key, base, retry))

	// Just before TTL: still escalated.
	now = now.Add(timeoutBackoffTTL)
	require.Equal(t, retry, ladder.timeout(key, base, retry))

	// Past TTL: expires and reverts to base.
	now = now.Add(time.Second)
	require.Equal(t, base, ladder.timeout(key, base, retry))

	// Cancel on deadline also escalates; success immediately resets.
	ladder.note(key, TaskStatusCanceled, true)
	require.Equal(t, retry, ladder.timeout(key, base, retry))
	ladder.note(key, TaskStatusSucceeded, false)
	require.Equal(t, base, ladder.timeout(key, base, retry))
}

func TestSchedulerChannelTimeoutLadderLifecycle(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.ChannelTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	scheduler, replica := newTimeoutBackoffScheduler(t, []int64{7, 8})
	base := 2 * time.Minute
	retry := 10 * time.Minute

	newWatchTask := func(node int64) *ChannelTask {
		ct, err := NewChannelTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
			replica, NewChannelAction(node, ActionTypeGrow, "ch-1"))
		require.NoError(t, err)
		t.Cleanup(func() { ct.Cancel(nil) })
		return ct
	}

	// Attempt 1 on node 7 uses base timeout.
	t1 := newWatchTask(7)
	require.NoError(t, scheduler.Add(t1))
	require.Equal(t, base, t1.Timeout())

	// Simulate QueryNode returning merr.Status(context.DeadlineExceeded).
	t1.Fail(merr.Error(merr.Status(context.DeadlineExceeded)))
	scheduler.remove(t1)

	// Attempt 2 on node 7 escalates to ChannelTaskRetryTimeout; node 8 is unaffected.
	t2 := newWatchTask(7)
	require.NoError(t, scheduler.Add(t2))
	require.Equal(t, retry, t2.Timeout())

	// A non-deadline failure leaves node 7 escalated.
	t2.Fail(merr.WrapErrServiceUnavailable("transient"))
	scheduler.remove(t2)

	tOther := newWatchTask(8)
	require.NoError(t, scheduler.Add(tOther))
	require.Equal(t, base, tOther.Timeout())
	scheduler.remove(tOther)

	t3 := newWatchTask(7)
	require.NoError(t, scheduler.Add(t3))
	require.Equal(t, retry, t3.Timeout())

	// Success immediately resets node 7 back to base timeout.
	t3.SetStatus(TaskStatusSucceeded)
	scheduler.remove(t3)

	t4 := newWatchTask(7)
	require.NoError(t, scheduler.Add(t4))
	require.Equal(t, base, t4.Timeout())
	scheduler.remove(t4)
}

func TestSchedulerSegmentTimeoutLadderAndMoveActions(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.SegmentTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	const segID int64 = 4242
	scheduler, replica := newTimeoutBackoffScheduler(t, []int64{7, 8})
	scheduler.distMgr.ChannelDistManager.Update(7, &meta.DmChannel{
		VchannelInfo: &datapb.VchannelInfo{
			CollectionID: replica.GetCollectionID(),
			ChannelName:  "ch-1",
		},
		Node: 7,
		View: &meta.LeaderView{
			ID:           7,
			CollectionID: replica.GetCollectionID(),
			Channel:      "ch-1",
			Segments: map[int64]*querypb.SegmentDist{
				segID: {NodeID: 8},
			},
		},
	})
	scheduler.distMgr.SegmentDistManager.Update(8, &meta.Segment{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  replica.GetCollectionID(),
			InsertChannel: "ch-1",
		},
		Node: 8,
	})
	base := 5 * time.Minute
	retry := 10 * time.Minute

	newGrowTask := func(node int64) *SegmentTask {
		st, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
			replica, 0, NewSegmentAction(node, ActionTypeGrow, "ch-1", segID))
		require.NoError(t, err)
		t.Cleanup(func() { st.Cancel(nil) })
		return st
	}

	// Move task whose step 0 (Grow) succeeded and step 1 (Reduce) timed out
	// must NOT escalate the segment load timeout.
	moveReduceTimeout, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
		replica, 0,
		NewSegmentAction(7, ActionTypeGrow, "ch-1", segID),
		NewSegmentAction(8, ActionTypeReduce, "ch-1", segID),
	)
	require.NoError(t, err)
	t.Cleanup(func() { moveReduceTimeout.Cancel(nil) })
	require.NoError(t, scheduler.Add(moveReduceTimeout))
	moveReduceTimeout.StepUp() // step 0 (Grow) done; now at step 1 (Reduce)
	moveReduceTimeout.Fail(status.Error(codes.DeadlineExceeded, "reduce timed out"))
	scheduler.remove(moveReduceTimeout)

	tAfterReduce := newGrowTask(7)
	require.NoError(t, scheduler.Add(tAfterReduce))
	require.Equal(t, base, tAfterReduce.Timeout(), "reduce step timeout must not escalate load timeout")

	// Cancel on step 0 with wrapped gRPC DeadlineExceeded escalates next attempt.
	tAfterReduce.Cancel(merr.Wrap(status.Error(codes.DeadlineExceeded, "deadline exceeded"), "load segment"))
	scheduler.remove(tAfterReduce)

	tEscalated := newGrowTask(8)
	require.NoError(t, scheduler.Add(tEscalated))
	require.Equal(t, retry, tEscalated.Timeout())

	// A task dropped while still Started (e.g., RemoveByNode / Stop) must not clear or corrupt state.
	scheduler.remove(tEscalated)
	tStillEscalated := newGrowTask(7)
	require.NoError(t, scheduler.Add(tStillEscalated))
	require.Equal(t, retry, tStillEscalated.Timeout())

	// Pure reduce task succeeding must NOT clear the load timeout escalation.
	scheduler.remove(tStillEscalated)
	reduceOnly, err := NewSegmentTask(context.Background(), base, WrapIDSource(1), replica.GetCollectionID(),
		replica, 0, NewSegmentAction(7, ActionTypeReduce, "ch-1", segID))
	require.NoError(t, err)
	t.Cleanup(func() { reduceOnly.Cancel(nil) })
	require.NoError(t, scheduler.Add(reduceOnly))
	require.Equal(t, base, reduceOnly.Timeout(), "reduce-only task should not be escalated")
	reduceOnly.SetStatus(TaskStatusSucceeded)
	scheduler.remove(reduceOnly)

	tAfterPureReduce := newGrowTask(7)
	require.NoError(t, scheduler.Add(tAfterPureReduce))
	require.Equal(t, retry, tAfterPureReduce.Timeout(), "reduce-only success must not reset load timeout")

	// Grow success resets the segment load timeout.
	tAfterPureReduce.SetStatus(TaskStatusSucceeded)
	scheduler.remove(tAfterPureReduce)

	tReset := newGrowTask(7)
	require.NoError(t, scheduler.Add(tReset))
	require.Equal(t, base, tReset.Timeout())
	scheduler.remove(tReset)
}

func TestSchedulerEscalatesWhenStepContextDeadlineFired(t *testing.T) {
	paramtable.Init()
	retryKey := paramtable.Get().QueryCoordCfg.ChannelTaskRetryTimeout.Key
	paramtable.Get().Save(retryKey, "600000")
	t.Cleanup(func() { paramtable.Get().Reset(retryKey) })

	scheduler, replica := newTimeoutBackoffScheduler(t, []int64{9})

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
