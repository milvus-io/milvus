package broadcaster

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	coordcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDDLImportKeyOwnership(t *testing.T) {
	// Import still scopes its WAL key by collection. A different DDL
	// principal must not get the first caller's job through this fallback.
	const rawKey = "same-import"
	key := message.NewExclusiveCollectionNameResourceKey("db", "coll")
	row := createImportBroadcastTaskProto(100, rawKey, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, []byte{1}, key)
	owner := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("a", 64), Digest: strings.Repeat("b", 64)}}
	row.Message.Properties[ddlProperty] = owner.Binding()
	bm := newBroadcastTaskManagerForTest(t, row)
	other := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("c", 64), Digest: strings.Repeat("d", 64)}}
	api := &broadcasterWithRK{
		broadcaster: bm, broadcastID: 101, controlChannel: "by-dev-rootcoord-dml_0_vcchan",
		guards: bm.resourceKeyLocker.Lock(key),
	}
	defer api.Close()
	result, err := api.Broadcast(ddlrequest.Attach(t.Context(), other), newImportMsgWithKey(rawKey))
	require.Nil(t, result)
	require.True(t, IsBroadcastTaskNotCreated(err))
	require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
	require.False(t, other.Registered)
}

func TestDDLTaskRecovery(t *testing.T) {
	paramtable.Init()
	resource.InitForTest()
	manager := newBroadcastTaskManager(nil)
	op := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("a", 64), Digest: strings.Repeat("b", 64)}, Prepared: []byte{1, 2, 3}}
	ctx := ddlrequest.Attach(t.Context(), op)
	msg := createNewBroadcastMsg([]string{"v1"}).WithBroadcastID(9)
	task, created := manager.getOrAddBroadcastTask(ctx, msg, 9, &lockGuards{})
	require.True(t, created)
	require.True(t, op.Registered)
	require.NotContains(t, msg.IntoMessageProto().Properties, ddlProperty)
	require.Contains(t, task.task.Message.Properties, ddlProperty)
	copies := task.PendingBroadcastMessages()
	require.Len(t, copies, 1)
	require.NotContains(t, copies[0].IntoMessageProto().Properties, ddlProperty)
	require.NotContains(t, task.GetImmutableMessageFromVChannel("v1").IntoMessageProto().Properties, ddlProperty)
	recovered := newBroadcastTaskFromProto(proto.CloneOf(task.task), manager.metrics, manager.ackScheduler)
	require.NotContains(t, recovered.PendingBroadcastMessages()[0].IntoMessageProto().Properties, ddlProperty)
	original, created := manager.getOrAddBroadcastTask(ctx, msg, 10, &lockGuards{})
	require.False(t, created)
	require.Same(t, task, original)
	defer mockey.Mock((*broadcastTaskManager).checkClusterRole).Return(nil).Build().UnPatch()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := LookupDDL(canceled, manager, op)
	require.ErrorIs(t, err, context.Canceled)
	row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, []byte{1})
	row.Message = proto.CloneOf(task.task.Message)
	manager.Close()
	_, err = LookupDDL(ctx, manager, op)
	require.True(t, streamingstatus.AsStreamingError(err).IsOnShutdown())

	catalog := coordcatalog.NewCataLog(nil)
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	defer mockey.Mock(mockey.GetMethod(catalog, "ListBroadcastTask")).Return([]*streamingpb.BroadcastTask{row}, nil).Build().UnPatch()
	bc, err := RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer bc.Close()
	retry := &ddlrequest.Operation{Identity: op.Identity}
	result, err := LookupDDL(ctx, bc, retry)
	require.NoError(t, err)
	require.Equal(t, uint64(9), result.BroadcastID)
	require.Equal(t, uint64(1), result.AppendResults["v1"].TimeTick)
	require.Equal(t, op.Prepared, retry.Prepared)
	require.NotContains(t, result.Duplicated.IntoMessageProto().Properties, ddlProperty)
	retry.Digest = strings.Repeat("c", 64)
	_, err = LookupDDL(ctx, bc, retry)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	bc.(*broadcastTaskManager).removeBroadcastTask(9)
	result, err = LookupDDL(ctx, bc, op)
	require.NoError(t, err)
	require.Nil(t, result)
	row.Message.Properties[ddlProperty] = "broken"
	_, err = RecoverBroadcaster(ctx)
	require.Error(t, err)
	_, err = LookupDDL(ctx, nil, op)
	require.Error(t, err)
}

func TestDDLIncompleteTombstone(t *testing.T) {
	paramtable.Init()
	resource.InitForTest()
	msg := createNewBroadcastMsg([]string{"v1"}).WithBroadcastID(8)
	row := createNewWaitAckBroadcastTaskFromMessage(msg, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, []byte{1})
	invalid := &commonpb.MessageID{WALName: -1}
	for _, cp := range []*streamingpb.AckedCheckpoint{nil, {TimeTick: 1, MessageId: invalid}, {TimeTick: 1, LastConfirmedMessageId: invalid}} {
		entry := proto.CloneOf(row)
		entry.AckedCheckpoints = []*streamingpb.AckedCheckpoint{cp}
		task := newBroadcastTaskFromProto(entry, newBroadcasterMetrics(), nil)
		_, err := task.BlockUntilDone(t.Context(), nil)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestDDLRetentionUnderPressure(t *testing.T) {
	coord, node := setupTombstoneGC(t)
	paramtable.Get().StreamingCfg.WALBroadcasterTombstoneMaxCount.SwapTempValue("0")
	op := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("a", 64), Digest: strings.Repeat("b", 64)}}
	row := gcTestTombstone(1, []string{"p0_vcchan"}, false)
	row.Message.Properties[ddlProperty] = op.Binding()
	require.NoError(t, coord.SaveBroadcastTask(t.Context(), 1, row))
	require.NoError(t, coord.SaveBroadcastTask(t.Context(), 2, gcTestTombstone(2, []string{"p0_vcchan"}, false)))
	saveGCCheckpoint(t, node, "p0", 101, 2)
	bc, err := RecoverBroadcaster(t.Context())
	require.NoError(t, err)
	defer bc.Close()
	bm := bc.(*broadcastTaskManager)
	scheduler := gcTestScheduler(bm, 1, 2)
	for i := range scheduler.tombstones {
		scheduler.tombstones[i].createTime = time.Now()
	}
	scheduler.triggerGCTombstone()
	require.Len(t, scheduler.tombstones, 1)
	require.EqualValues(t, 1, scheduler.tombstones[0].broadcastID)
	scheduler.tombstones[0].createTime = time.Now().Add(-ddlrequest.Retention - time.Second)
	scheduler.triggerGCTombstone()
	require.Empty(t, scheduler.tombstones)
	recovered, err := LookupDDL(t.Context(), bc, op)
	require.NoError(t, err)
	require.Nil(t, recovered)
}

func TestDDLDrainBudget(t *testing.T) {
	require.Equal(t, 500*time.Millisecond, drainBudget(5*time.Second, 3*time.Second))
	require.Equal(t, 2*time.Second, drainBudget(time.Minute, 3*time.Second))
	require.Zero(t, drainBudget(time.Second, 3*time.Second))
}

func TestDDLAdmissionCancelsChannelWait(t *testing.T) {
	admission, stop := context.WithCancel(t.Context())
	defer stop()
	manager := &broadcastTaskManager{admission: admission, stopAdmission: stop, resourceKeyLocker: newResourceKeyLocker()}
	waiting := make(chan struct{})
	defer mockey.Mock(cchannel.Get).To(func(ctx context.Context) (string, error) {
		close(waiting)
		<-ctx.Done()
		return "", ctx.Err()
	}).Build().UnPatch()
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	go func() {
		_, err := manager.WithResourceKeys(ctx)
		done <- err
	}()
	<-waiting
	require.NoError(t, manager.drain(ctx))
	select {
	case err := <-done:
		require.True(t, streamingstatus.AsStreamingError(err).IsOnShutdown())
	case <-ctx.Done():
		t.Fatal("control channel lookup outlived draining")
	}
}

func TestDDLShutdownBeforePersistence(t *testing.T) {
	catalog, _ := setupTombstoneGC(t)
	old := newBroadcastTaskManager(nil)
	// Interrupt precisely between getOrAdd and the first catalog save.
	old.broadcastScheduler.Close()
	op := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("d", 64), Digest: strings.Repeat("a", 64)}}
	api := &broadcasterWithRK{broadcaster: old, broadcastID: 17, controlChannel: "p0_vcchan", guards: &lockGuards{}}
	_, err := api.Broadcast(ddlrequest.Attach(t.Context(), op), createNewBroadcastMsg([]string{"v1"}))
	require.True(t, streamingstatus.AsStreamingError(err).IsOnShutdown())
	require.False(t, IsBroadcastTaskNotCreated(err))
	require.True(t, op.Registered)
	require.True(t, op.Interrupted)
	old.Close()
	rows, err := catalog.ListBroadcastTask(t.Context())
	require.NoError(t, err)
	require.Empty(t, rows)

	bc, err := RecoverBroadcaster(t.Context())
	require.NoError(t, err)
	defer bc.Close()
	retry := &ddlrequest.Operation{Identity: op.Identity}
	result, err := LookupDDL(t.Context(), bc, retry)
	require.NoError(t, err)
	require.Nil(t, result)
	require.False(t, retry.Registered)
}

func TestDDLRecoveryAcrossACK(t *testing.T) {
	catalog, _ := setupTombstoneGC(t)
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	var callbacks atomic.Int32
	registry.RegisterDropCollectionV1AckCallback(func(context.Context, message.BroadcastResultDropCollectionMessageV1) error {
		callbacks.Add(1)
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const id = uint64(18)
	op := &ddlrequest.Operation{Identity: ddlrequest.Identity{Key: strings.Repeat("e", 64), Digest: strings.Repeat("f", 64)}}
	var data, msg message.ImmutableMessage
	for _, copy := range gcTestMessages(id, []string{"p0_vcchan", "p1_1v0"}, false) {
		if copy.VChannel() == "p0_vcchan" {
			msg = copy
		} else {
			data = copy
		}
	}
	old := newBroadcastTaskManager(nil)
	task, created := old.getOrAddBroadcastTask(ddlrequest.Attach(ctx, op), msg.IntoBroadcastMutableMessage(), id, &lockGuards{})
	require.True(t, created)
	require.NoError(t, task.InitializeRecovery(ctx))
	// A primary persists the data channel ACK before the control channel
	// arrives. Only the missing copy may be re-appended on recovery.
	require.NoError(t, old.Ack(ctx, data, nil))
	old.Close()

	defer mockey.Mock((*pendingBroadcastTask).Execute).Return(nil).Build().UnPatch()
	saving := make(chan struct{})
	patch := mockey.Mock((*broadcastTask).MarkAckCallbackDone).To(func(_ *broadcastTask, ctx context.Context) error {
		close(saving)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	unpatch := sync.OnceFunc(func() { patch.UnPatch() })
	defer unpatch()
	bc, err := RecoverBroadcaster(ctx)
	require.NoError(t, err)
	shutdown := sync.OnceFunc(bc.Close)
	defer shutdown()
	bm := bc.(*broadcastTaskManager)
	recovered, ok := bm.getBroadcastTaskByID(id)
	require.True(t, ok)
	pending := recovered.PendingBroadcastMessages()
	require.Len(t, pending, 1)
	require.Equal(t, msg.VChannel(), pending[0].VChannel())
	started := make(chan struct{})
	announce := sync.OnceFunc(func() { close(started) })
	defer mockey.Mock((*broadcastTaskManager).checkClusterRole).To(func(*broadcastTaskManager, context.Context) error { announce(); return nil }).Build().UnPatch()
	waiting := make(chan error, 1)
	go func() {
		_, err := LookupDDL(ctx, bc, &ddlrequest.Operation{Identity: op.Identity})
		waiting <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("lookup did not find the pending operation")
	}
	// Block only the final catalog save. The callback has returned, but the
	// duplicate must not see success until TOMBSTONE becomes durable.
	require.NoError(t, bc.Ack(ctx, msg, nil))
	select {
	case <-saving:
	case <-ctx.Done():
		t.Fatal("callback did not run")
	}
	require.EqualValues(t, 1, callbacks.Load())
	select {
	case err := <-waiting:
		t.Fatalf("duplicate completed before tombstone: %v", err)
	default:
	}
	shutdown()
	unpatch()
	require.True(t, streamingstatus.AsStreamingError(<-waiting).IsOnShutdown())
	rows, err := catalog.ListBroadcastTask(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NotEqual(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, rows[0].GetState())

	// Recovery can repeat the idempotent AckAll, always on the same task.
	replacement, err := RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer replacement.Close()
	for range 2 {
		result, err := LookupDDL(ctx, replacement, &ddlrequest.Operation{Identity: op.Identity})
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, id, result.BroadcastID)
		require.Equal(t, msg.TimeTick(), result.AppendResults[msg.VChannel()].TimeTick)
		require.Equal(t, data.TimeTick(), result.AppendResults[data.VChannel()].TimeTick)
	}
	require.EqualValues(t, 2, callbacks.Load())
	rows, err = catalog.ListBroadcastTask(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, rows[0].GetState())
}
