package broadcaster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestObserveGroupsCopiesInFirstSeenOrder(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	var writes []uint64
	saved := make(map[uint64]*streamingpb.BroadcastTask)
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, id uint64, row *streamingpb.BroadcastTask) error {
		writes = append(writes, id)
		saved[id] = proto.CloneOf(row)
		return nil
	}).Build().UnPatch()
	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	first := createNewBroadcastMsg([]string{"p_7v0", "p_7v1"}).WithBroadcastID(42)
	second := createNewBroadcastMsg([]string{"p_8v0"}).WithBroadcastID(7)
	batch := []message.ImmutableMessage{
		schemaTestAck(first, "p_7v1", 10),
		schemaTestAck(second, "p_8v0", 20),
		schemaTestAck(first, "p_7v0", 30),
		schemaTestAck(first, "p_7v1", 40),
	}
	require.NoError(t, bm.Observe(t.Context(), batch...))
	require.Equal(t, []uint64{42, 7}, writes)
	for ch, tick := range map[string]uint64{"p_7v0": 30, "p_7v1": 10} {
		idx := findIdxOfVChannel(ch, first.BroadcastHeader().VChannels)
		require.Equal(t, tick, saved[42].ObservedCheckpoints[idx].GetTimeTick())
	}
	require.EqualValues(t, 20, saved[7].ObservedCheckpoints[0].GetTimeTick())
	require.NoError(t, bm.Observe(t.Context(), batch...))
	require.Len(t, writes, 2)
}

func TestObserveRecoveryAndAck(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	var saved *streamingpb.BroadcastTask
	writes := 0
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		writes++
		if writes == 1 || writes == 4 {
			return merr.ErrServiceUnavailable
		}
		saved = proto.CloneOf(row)
		return nil
	}).Build().UnPatch()
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"p_7v0", "x_7v1", "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	copyP := schemaTestAck(msg, "p_7v0", 100)
	pIdx := findIdxOfVChannel("p_7v0", msg.BroadcastHeader().VChannels)
	controlIdx := findIdxOfVChannel("x_vcchan", msg.BroadcastHeader().VChannels)
	acked := make([]byte, 3)
	acked[pIdx] = 1
	bm := newBroadcastTaskManager(nil)
	defer func() { bm.Close() }()
	require.NoError(t, bm.Observe(t.Context(), msg.SplitIntoMutableMessage()[0].IntoImmutableMessage(copyP.MessageID())))
	require.Empty(t, bm.tasks)
	require.ErrorIs(t, bm.Observe(t.Context(), copyP), merr.ErrServiceUnavailable)
	require.NoError(t, bm.Observe(t.Context(), copyP))
	require.NoError(t, bm.Observe(t.Context(), copyP))
	require.Equal(t, 2, writes)
	task := bm.tasks[42]
	invalid := createNewBroadcastMsg([]string{"unknown"}).WithBroadcastID(42)
	require.Panics(t, func() { _ = task.observe(t.Context(), schemaTestAck(invalid, "unknown", 100)) })
	require.False(t, task.joinAckCallbackScheduled)
	require.False(t, task.allAckedClosed)
	require.Len(t, task.PendingBroadcastMessages(), 2)
	require.Len(t, saved.ObservedCheckpoints, 3)
	cp := saved.ObservedCheckpoints[pIdx]
	require.EqualValues(t, 100, cp.GetTimeTick())
	require.True(t, proto.Equal(copyP.MessageID().IntoProto(), cp.MessageId))
	require.True(t, proto.Equal(copyP.LastConfirmedMessageID().IntoProto(), cp.LastConfirmedMessageId))
	require.Nil(t, cp.AckDataVersion)
	require.Equal(t, []byte{0, 0, 0}, saved.AckedVchannelBitmap)
	require.Zero(t, saved.AckedCheckpoints[pIdx].GetTimeTick())
	bm.Close()
	require.Error(t, bm.Observe(t.Context(), copyP))

	bm = newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved})
	task = bm.tasks[42]
	require.Len(t, task.PendingBroadcastMessages(), 2)
	views := &testViewProvider{}
	require.NoError(t, bm.AttachDataViews(t.Context(), views.source()))
	require.NoError(t, bm.Observe(t.Context(), schemaTestAck(msg, "x_vcchan", 110)))
	require.False(t, task.joinAckCallbackScheduled)
	require.Empty(t, views.refreshed)
	require.ErrorIs(t, bm.Ack(t.Context(), copyP, nil), merr.ErrServiceUnavailable)
	// An observation racing an uncertain ACK must make the checkpoint durable before promotion.
	require.NoError(t, bm.Observe(t.Context(), copyP))
	require.NoError(t, bm.Ack(t.Context(), copyP, nil))
	require.Equal(t, []int64{7}, views.refreshed)
	require.NoError(t, bm.Observe(t.Context(), copyP))
	require.Equal(t, 5, writes)
	require.Equal(t, acked, saved.AckedVchannelBitmap)
	require.Zero(t, saved.ObservedCheckpoints[pIdx].GetTimeTick())
	require.EqualValues(t, 110, saved.ObservedCheckpoints[controlIdx].GetTimeTick())
	require.NotNil(t, saved.ObservedCheckpoints[controlIdx].MessageId)
	require.NotNil(t, saved.AckedCheckpoints[pIdx].GetAckDataVersion())
	require.Len(t, task.PendingBroadcastMessages(), 1)
	require.NoError(t, bm.Observe(t.Context(), schemaTestAck(msg, "x_7v1", 120)))
	require.Empty(t, task.PendingBroadcastMessages())
	require.False(t, task.joinAckCallbackScheduled)
	require.False(t, task.allAckedClosed)
}

func TestForcePromoteWaitsForObservedConfig(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	var mu sync.Mutex
	var saved *streamingpb.BroadcastTask
	waiting := make(chan struct{}, 1)
	var block func(*broadcastTask, context.Context, <-chan struct{}) (*types.BroadcastAppendResult, error)
	defer mockey.Mock((*broadcastTask).BlockUntilDone).Origin(&block).To(func(task *broadcastTask, ctx context.Context, shutdown <-chan struct{}) (*types.BroadcastAppendResult, error) {
		waiting <- struct{}{}
		return block(task, ctx, shutdown)
	}).Build().UnPatch()
	writes := 0
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		mu.Lock()
		defer mu.Unlock()
		msg := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties)
		if message.MustAsMutableAlterReplicateConfigMessageV2(msg).Header().Ignore {
			writes++
			if writes == 1 {
				return merr.ErrServiceUnavailable
			}
		}
		saved = proto.CloneOf(row)
		return nil
	}).Build().UnPatch()
	msg := createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan", "p1"}, false).WithBroadcastID(10)
	first, second := schemaTestAck(msg, "p0_vcchan", 10), schemaTestAck(msg, "p1", 20)
	bm := newBroadcastTaskManager(nil)
	require.NoError(t, bm.Ack(t.Context(), first, nil))
	require.NoError(t, bm.Observe(t.Context(), second))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	runRepair := func(manager *broadcastTaskManager) <-chan error {
		done := make(chan error, 1)
		go func() { done <- manager.ackScheduler.fixIncompleteBroadcastsForForcePromote(ctx) }()
		select {
		case <-waiting:
		case <-ctx.Done():
			t.Fatal("repair did not wait for the old configuration")
		}
		select {
		case <-done:
			t.Fatal("repair returned before old config tombstone")
		default:
		}
		return done
	}
	done := runRepair(bm)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	bm.Close()
	mu.Lock()
	row := proto.CloneOf(saved)
	mu.Unlock()
	bm = newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	defer bm.Close()
	task := bm.tasks[10]
	require.True(t, message.MustAsMutableAlterReplicateConfigMessageV2(task.BroadcastMessage()).Header().Ignore)
	require.Empty(t, task.PendingBroadcastMessages())
	registry.RegisterAlterReplicateConfigV2AckCallback(func(_ context.Context, result message.BroadcastResultAlterReplicateConfigMessageV2) error {
		if !result.Message.Header().Ignore {
			t.Error("recovered config lost Ignore")
		}
		return nil
	})
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done = runRepair(bm)
	require.Equal(t, 2, writes, "the dirty write retries once, recovery must not rewrite Ignore")
	require.NoError(t, bm.Ack(ctx, second, nil))
	require.NoError(t, <-done)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, task.State())
	require.NoError(t, bm.Observe(ctx, second))
	require.NoError(t, task.observe(ctx, second))
	require.NoError(t, task.MarkIgnore(ctx))
}

func TestLegacyAckLeavesMissingCopiesRepairable(t *testing.T) {
	paramtable.Init()
	msg := createNewBroadcastMsg([]string{"p0", "p1"}).WithBroadcastID(42)
	task := &broadcastTask{msg: msg, task: &streamingpb.BroadcastTask{Message: msg.IntoMessageProto()}}
	require.Zero(t, task.ControlChannelTimeTick(), "legacy task has no control channel")
	task.copyAndSetAckedCheckpoints(ackedMessage{msg: schemaTestAck(msg, "p1", 10)})
	require.Equal(t, []*streamingpb.AckedCheckpoint{nil, nil}, task.task.ObservedCheckpoints)
	pending := task.PendingBroadcastMessages()
	require.Len(t, pending, 1)
	require.Equal(t, "p0", pending[0].VChannel())
	invalid := createNewBroadcastMsg([]string{"p2"}).WithBroadcastID(42)
	require.Panics(t, func() { task.copyAndSetAckedCheckpoints(ackedMessage{msg: schemaTestAck(invalid, "p2", 11)}) })
}

func TestForcePromoteCannotRepairBeforeDurableIgnore(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	save := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, _ *streamingpb.BroadcastTask) error {
		cancel()
		return merr.ErrServiceUnavailable
	}).Build()
	defer save.UnPatch()
	msg := createAlterReplicateConfigBroadcastMsg([]string{"p0", "p1"}, false).WithBroadcastID(42)
	row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{0, 0})
	bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	defer bm.Close()
	require.ErrorIs(t, bm.ackScheduler.fixIncompleteBroadcastsForForcePromote(ctx), context.Canceled)
	require.Equal(t, 1, save.Times())
}

func TestForcePromotePermanentMarkIgnoreError(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan"}, false).WithBroadcastID(12)
	row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{0})
	row.Message.Properties["_v"] = message.VersionV1.String()
	bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	defer bm.Close()
	task := bm.tasks[12]
	require.Zero(t, task.ControlChannelTimeTick())
	task.mu.Lock()
	task.task.AckedCheckpoints[0] = &streamingpb.AckedCheckpoint{}
	task.mu.Unlock()
	require.Len(t, task.PendingBroadcastMessages(), 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := bm.ackScheduler.fixIncompleteBroadcastsForForcePromote(ctx)
	require.ErrorContains(t, err, "failed to parse message as AlterReplicateConfigMessage")
	require.NoError(t, ctx.Err())

	promotion := createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan"}, true).WithBroadcastID(13)
	pending := createNewWaitAckBroadcastTaskFromMessage(promotion, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, []byte{1})
	fp := newBroadcastTaskFromProto(pending, bm.metrics, bm.ackScheduler)
	bm.ackScheduler.doForcePromoteFixIncompleteBroadcasts(fp)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, fp.State(), "permanent repair failure must stop promotion")
}

func TestAckAllRetryReadsPersistedIgnore(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	save := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
	defer save.UnPatch()
	first := make(chan struct{})
	resume := make(chan struct{})
	var calls int
	registry.RegisterAlterReplicateConfigV2AckCallback(func(ctx context.Context, result message.BroadcastResultAlterReplicateConfigMessageV2) error {
		calls++
		if calls == 1 {
			if result.Message.Header().Ignore {
				t.Error("first callback should see the original configuration")
			}
			close(first)
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
			return merr.ErrServiceUnavailable
		}
		if !result.Message.Header().Ignore {
			t.Error("retry used stale configuration")
		}
		return nil
	})
	msg := createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan"}, false).WithBroadcastID(12)
	row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{1})
	bm := newBroadcastTaskManager([]*streamingpb.BroadcastTask{row})
	defer bm.Close()
	task := bm.tasks[12]
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal("AckAll did not start")
	}
	require.NoError(t, task.MarkIgnore(ctx))
	updated := task.BroadcastMessage()
	require.NoError(t, task.MarkIgnore(ctx))
	require.Same(t, updated, task.BroadcastMessage())
	require.Equal(t, 1, save.Times())
	close(resume)
	_, err := task.BlockUntilDone(ctx, nil)
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, bm.ackScheduler.callMessageAckCallbackUntilDone(ctx, task, nil), context.Canceled)
	require.Equal(t, 2, calls)
}

func TestForcePromoteCallbackLock(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"progress", "close", "cancel_on_acquire"} {
		t.Run(mode, func(t *testing.T) {
			registry.ResetRegistration()
			defer registry.ResetRegistration()
			resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
			defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build().UnPatch()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			promoted := make(chan struct{}, 1)
			registry.RegisterAlterReplicateConfigV2AckCallback(func(ctx context.Context, _ message.BroadcastResultAlterReplicateConfigMessageV2) error {
				if ctx.Err() != nil {
					t.Error("promotion callback started after cancellation")
				}
				promoted <- struct{}{}
				return nil
			})
			bm := newBroadcastTaskManager(nil)
			s := bm.ackScheduler
			closeManager := sync.OnceFunc(bm.Close)
			newTask := func(msg message.BroadcastMutableMessage) *broadcastTask {
				row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, []byte{1})
				task := newBroadcastTaskFromProto(row, bm.metrics, s)
				task.SetLogger(s.Logger())
				return task
			}
			snapshot := func(id uint64) *broadcastTask {
				return newTask(message.NewCreateSnapshotMessageBuilderV2().
					WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: int64(id)}).
					WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p0_vcchan"}).
					MustBuildBroadcast().OverwriteBroadcastHeader(id, message.NewSharedClusterResourceKey()))
			}
			holding := make(chan struct{})
			release := make(chan struct{})
			registry.RegisterCreateSnapshotV2AckCallback(func(ctx context.Context, result message.BroadcastResultCreateSnapshotMessageV2) error {
				if result.Message.Header().CollectionId == 1 {
					close(holding)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			})
			exclusive := message.NewExclusiveClusterResourceKey()
			waiting := make(chan struct{}, 1)
			var fastLock func(*resourceKeyLocker, ...message.ResourceKey) (*lockGuards, error)
			patch := mockey.Mock((*resourceKeyLocker).FastLock).Origin(&fastLock).To(func(l *resourceKeyLocker, keys ...message.ResourceKey) (*lockGuards, error) {
				g, err := fastLock(l, keys...)
				if l == s.rkLocker && len(keys) == 1 && !keys[0].Shared {
					if err != nil {
						select {
						case waiting <- struct{}{}:
						default:
						}
					} else if mode == "cancel_on_acquire" {
						s.notifier.Cancel()
					}
				}
				return g, err
			}).Build()
			defer patch.UnPatch()
			defer closeManager()
			s.AddTask(snapshot(1))
			select {
			case <-holding:
			case <-ctx.Done():
				t.Fatal("snapshot did not acquire SharedCluster")
			}
			promotion := newTask(createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan"}, true).OverwriteBroadcastHeader(2, exclusive))
			s.AddTask(promotion)
			select {
			case <-waiting:
			case <-ctx.Done():
				t.Fatal("promotion did not attempt FastLock")
			}
			other := snapshot(3)
			s.AddTask(other)
			_, err := other.BlockUntilDone(ctx, nil)
			require.NoError(t, err, "promotion must not starve another SharedCluster reader")
			require.Empty(t, promoted)
			if mode != "close" {
				close(release)
			}
			switch mode {
			case "progress":
				_, err = promotion.BlockUntilDone(ctx, nil)
				require.NoError(t, err)
				require.Len(t, promoted, 1)
			case "cancel_on_acquire":
				select {
				case <-s.notifier.Context().Done():
				case <-ctx.Done():
					t.Fatal("promotion did not acquire the released keys")
				}
			}
			closeManager()
			if mode != "progress" {
				require.Empty(t, promoted)
			}
			g, err := s.rkLocker.FastLock(exclusive)
			require.NoError(t, err)
			g.Unlock()
		})
	}
}

func TestForcePromoteDrainsFullyObservedAlias(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build().UnPatch()
	registry.RegisterAlterAliasV2AckCallback(func(context.Context, message.BroadcastResultAlterAliasMessageV2) error {
		return nil
	})
	msg := message.NewAlterAliasMessageBuilderV2().
		WithHeader(&message.AlterAliasMessageHeader{}).WithBody(&message.AlterAliasMessageBody{}).
		WithBroadcast([]string{"p0_vcchan"}).MustBuildBroadcast().WithBroadcastID(12)
	copy := schemaTestAck(msg, "p0_vcchan", 10)
	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, bm.Observe(ctx, copy))
	task := bm.tasks[12]
	require.Nil(t, newPendingBroadcastTask(task))
	waiting := make(chan struct{})
	var block func(*broadcastTask, context.Context, <-chan struct{}) (*types.BroadcastAppendResult, error)
	defer mockey.Mock((*broadcastTask).BlockUntilDone).Origin(&block).To(func(bt *broadcastTask, ctx context.Context, shutdown <-chan struct{}) (*types.BroadcastAppendResult, error) {
		close(waiting)
		return block(bt, ctx, shutdown)
	}).Build().UnPatch()
	done := make(chan error, 1)
	go func() { done <- bm.ackScheduler.fixIncompleteBroadcastsForForcePromote(ctx) }()
	select {
	case <-waiting:
	case err := <-done:
		t.Fatalf("promotion returned before consuming ACK, err=%v", err)
	case <-ctx.Done():
		t.Fatal("promotion did not wait for the observed alias")
	}
	require.NoError(t, bm.Ack(ctx, copy, nil))
	require.NoError(t, <-done)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, task.State())
}
