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
	observed := make([]byte, 3)
	observed[pIdx] = 1
	bm := newBroadcastTaskManager(nil)
	defer func() { bm.Close() }()
	require.NoError(t, bm.Ack(t.Context(), msg.SplitIntoMutableMessage()[0].IntoImmutableMessage(copyP.MessageID()), types.OptBroadcastAckObserveOnly()))
	require.Empty(t, bm.tasks)
	require.ErrorIs(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()), merr.ErrServiceUnavailable)
	require.NoError(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()))
	require.NoError(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()))
	require.Equal(t, 2, writes)
	task := bm.tasks[42]
	require.Panics(t, func() { _ = task.observe(t.Context(), "unknown") })
	require.False(t, task.joinAckCallbackScheduled)
	require.False(t, task.allAckedClosed)
	require.Len(t, task.PendingBroadcastMessages(), 2)
	require.Equal(t, observed, saved.ObservedVchannelBitmap)
	require.Equal(t, []byte{0, 0, 0}, saved.AckedVchannelBitmap)
	require.Zero(t, saved.AckedCheckpoints[pIdx].GetTimeTick())
	bm.Close()
	require.Error(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()))

	bm = newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved})
	task = bm.tasks[42]
	require.Len(t, task.PendingBroadcastMessages(), 2)
	views := &testViewProvider{}
	require.NoError(t, bm.AttachDataViews(t.Context(), views.source()))
	require.NoError(t, bm.Ack(t.Context(), schemaTestAck(msg, "x_vcchan", 110), types.OptBroadcastAckObserveOnly()))
	require.False(t, task.joinAckCallbackScheduled)
	require.Empty(t, views.refreshed)
	require.ErrorIs(t, bm.Ack(t.Context(), copyP), merr.ErrServiceUnavailable)
	// An observation racing an uncertain ACK must make the checkpoint durable before promotion.
	require.NoError(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()))
	require.NoError(t, bm.Ack(t.Context(), copyP))
	require.Equal(t, []int64{7}, views.refreshed)
	require.NoError(t, bm.Ack(t.Context(), copyP, types.OptBroadcastAckObserveOnly()))
	require.Equal(t, 5, writes)
	require.Equal(t, observed, saved.AckedVchannelBitmap)
	observed[pIdx] = 0
	observed[controlIdx] = 1
	require.Equal(t, observed, saved.ObservedVchannelBitmap)
	require.NotNil(t, saved.AckedCheckpoints[pIdx].GetAckDataVersion())
	require.Len(t, task.PendingBroadcastMessages(), 1)
	require.NoError(t, bm.Ack(t.Context(), schemaTestAck(msg, "x_7v1", 120), types.OptBroadcastAckObserveOnly()))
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
	ignored := make(chan struct{}, 1)
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		mu.Lock()
		defer mu.Unlock()
		saved = proto.CloneOf(row)
		msg := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties)
		if message.MustAsMutableAlterReplicateConfigMessageV2(msg).Header().Ignore {
			select {
			case ignored <- struct{}{}:
			default:
			}
		}
		return nil
	}).Build().UnPatch()
	msg := createAlterReplicateConfigBroadcastMsg([]string{"p0_vcchan", "p1"}, false).WithBroadcastID(10)
	first, second := schemaTestAck(msg, "p0_vcchan", 10), schemaTestAck(msg, "p1", 20)
	bm := newBroadcastTaskManager(nil)
	require.NoError(t, bm.Ack(t.Context(), first))
	require.NoError(t, bm.Ack(t.Context(), second, types.OptBroadcastAckObserveOnly()))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	runRepair := func(manager *broadcastTaskManager) <-chan error {
		done := make(chan error, 1)
		go func() { done <- manager.ackScheduler.fixIncompleteBroadcastsForForcePromote(ctx) }()
		select {
		case <-ignored:
		case <-ctx.Done():
			t.Fatal("Ignore was not persisted")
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
	require.NoError(t, bm.Ack(ctx, second))
	require.NoError(t, <-done)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, task.State())
	require.NoError(t, bm.Ack(ctx, second, types.OptBroadcastAckObserveOnly()))
	require.NoError(t, task.observe(ctx, second.VChannel()))
	require.NoError(t, task.MarkIgnore(ctx))
}

func TestLegacyAckLeavesMissingCopiesRepairable(t *testing.T) {
	paramtable.Init()
	msg := createNewBroadcastMsg([]string{"p0", "p1"}).WithBroadcastID(42)
	task := &broadcastTask{msg: msg, task: &streamingpb.BroadcastTask{Message: msg.IntoMessageProto()}}
	task.copyAndSetAckedCheckpoints(schemaTestAck(msg, "p1", 10))
	require.Empty(t, task.task.ObservedVchannelBitmap)
	pending := task.PendingBroadcastMessages()
	require.Len(t, pending, 1)
	require.Equal(t, "p0", pending[0].VChannel())
	invalid := createNewBroadcastMsg([]string{"p2"}).WithBroadcastID(42)
	require.Panics(t, func() { task.copyAndSetAckedCheckpoints(schemaTestAck(invalid, "p2", 11)) })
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
