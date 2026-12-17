package broadcaster

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPendingBroadcastLifecycle(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	ctx := t.Context()
	const truncate = message.MessageTypeTruncateCollection
	cut := func(id uint64) message.BroadcastMutableMessage {
		return message.NewTruncateCollectionMessageBuilderV2().
			WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 42}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast([]string{"shard", "other"}, message.OptBuildBroadcastAckSyncUp()).
			MustBuildBroadcast().WithBroadcastID(id)
	}
	saved := make(map[uint64]*streamingpb.BroadcastTask)
	failSave := false
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, id uint64, task *streamingpb.BroadcastTask) error {
		if failSave {
			return context.Canceled
		}
		saved[id] = proto.CloneOf(task)
		return nil
	}).Build().UnPatch()

	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	primary, created := bm.getOrAddBroadcastTask(ctx, cut(1), 1, bm.resourceKeyLocker.Lock(message.NewSharedClusterResourceKey()))
	require.True(t, created)
	require.True(t, bm.HasPendingBroadcast(42))
	require.True(t, bm.HasPendingBroadcast(42, message.MessageTypeDropCollection, truncate))
	require.False(t, bm.HasPendingBroadcast(42, message.MessageTypeDropPartition))
	require.False(t, bm.HasPendingBroadcast(43, truncate))
	require.NoError(t, primary.InitializeRecovery(ctx))
	require.NoError(t, primary.MarkAckCallbackDone(ctx))
	require.False(t, bm.HasPendingBroadcast(42, truncate))
	bm.removeBroadcastTask(1)
	// A late local ACK after GC must not recreate the guard.
	local := cut(1).SplitIntoMutableMessage()[0].WithTimeTick(10).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	require.NoError(t, bm.Ack(ctx, local))
	require.False(t, bm.HasPendingBroadcast(42))

	// Replicas can observe a second truncate before the first finishes.
	for _, id := range []uint64{2, 3} {
		require.NoError(t, bm.Ack(ctx, schemaTestAck(cut(id), "shard", id*10)))
		require.True(t, bm.HasPendingBroadcast(42, truncate))
	}
	recovered := newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved[1], saved[2], saved[3]})
	defer recovered.Close()
	require.True(t, recovered.HasPendingBroadcast(42, truncate))
	first, ok := recovered.getBroadcastTaskByID(2)
	require.True(t, ok)
	require.NoError(t, first.MarkAckCallbackDone(ctx))
	require.True(t, recovered.HasPendingBroadcast(42, truncate))
	recovered.removeBroadcastTask(1, 2)
	require.True(t, recovered.HasPendingBroadcast(42, truncate))

	last, ok := recovered.getBroadcastTaskByID(3)
	require.True(t, ok)
	failSave = true
	require.ErrorIs(t, last.MarkAckCallbackDone(ctx), context.Canceled)
	require.True(t, recovered.HasPendingBroadcast(42, truncate), "in-memory TOMBSTONE is insufficient")
	failSave = false
	require.NoError(t, last.MarkAckCallbackDone(ctx))
	require.False(t, recovered.HasPendingBroadcast(42))
	require.Empty(t, recovered.pending.collections)
	require.NoError(t, recovered.Ack(ctx, schemaTestAck(cut(3), "shard", 30)))
	require.False(t, recovered.HasPendingBroadcast(42))
}

func TestPendingCommitImportAckTimeTick(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	ctx := t.Context()
	commit := func(id uint64, jobID int64) message.BroadcastMutableMessage {
		return message.NewCommitImportMessageBuilderV2().
			WithHeader(&message.CommitImportMessageHeader{CollectionId: 42, JobId: jobID, CommitByCoordinator: true}).
			WithBody(&message.CommitImportMessageBody{}).
			WithBroadcast([]string{"v1", "v2", "p_vcchan"}, message.OptBuildBroadcastAckSyncUp()).
			MustBuildBroadcast().WithBroadcastID(id)
	}
	saved := make(map[uint64]*streamingpb.BroadcastTask)
	fail := false
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, id uint64, task *streamingpb.BroadcastTask) error {
		if fail {
			return context.Canceled
		}
		saved[id] = proto.CloneOf(task)
		return nil
	}).Build().UnPatch()

	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	msg := commit(1, 10)
	primary, created := bm.getOrAddBroadcastTask(ctx, msg, 1, bm.resourceKeyLocker.Lock(message.NewSharedClusterResourceKey()))
	require.True(t, created)
	require.NoError(t, primary.InitializeRecovery(ctx))
	idx := findIdxOfVChannel("v1", msg.BroadcastHeader().VChannels)
	ack := msg.SplitIntoMutableMessage()[idx].WithTimeTick(210).
		WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	fail = true
	require.ErrorIs(t, bm.Ack(ctx, ack), context.Canceled)
	require.Zero(t, bm.PendingCommitImportAckTimeTick(42, 10, "v1"))
	fail = false
	require.NoError(t, bm.Ack(ctx, ack))
	require.EqualValues(t, 210, bm.PendingCommitImportAckTimeTick(42, 10, "v1"))
	require.Zero(t, bm.PendingCommitImportAckTimeTick(42, 10, "v2"))

	// Standby ACKs create their own tasks, even before a local ImportJob exists.
	require.NoError(t, bm.Ack(ctx, schemaTestAck(commit(2, 10), "v1", 200)))
	require.NoError(t, bm.Ack(ctx, schemaTestAck(commit(3, 10), "v1", 230)))
	require.NoError(t, bm.Ack(ctx, schemaTestAck(commit(4, 11), "v1", 90)))
	require.EqualValues(t, 200, bm.PendingCommitImportAckTimeTick(42, 10, "v1"))
	require.EqualValues(t, 90, bm.PendingCommitImportAckTimeTick(42, 11, "v1"))
	require.Zero(t, bm.PendingCommitImportAckTimeTick(43, 10, "v1"))
	require.NoError(t, primary.MarkAckCallbackDone(ctx))

	recovered := newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved[1], saved[2], saved[3], saved[4]})
	defer recovered.Close()
	require.EqualValues(t, 200, recovered.PendingCommitImportAckTimeTick(42, 10, "v1"))
	earlier, ok := recovered.getBroadcastTaskByID(2)
	require.True(t, ok)
	fail = true
	require.ErrorIs(t, earlier.MarkAckCallbackDone(ctx), context.Canceled)
	require.EqualValues(t, 200, recovered.PendingCommitImportAckTimeTick(42, 10, "v1"))
	fail = false
	require.NoError(t, earlier.MarkAckCallbackDone(ctx))
	require.EqualValues(t, 230, recovered.PendingCommitImportAckTimeTick(42, 10, "v1"))
	later, ok := recovered.getBroadcastTaskByID(3)
	require.True(t, ok)
	require.NoError(t, later.MarkAckCallbackDone(ctx))
	require.Zero(t, recovered.PendingCommitImportAckTimeTick(42, 10, "v1"))
	require.EqualValues(t, 90, recovered.PendingCommitImportAckTimeTick(42, 11, "v1"))
	recovered.removeBroadcastTask(4)
	require.Zero(t, recovered.PendingCommitImportAckTimeTick(42, 11, "v1"))
}

func TestPendingCommitImportQueryDuringSave(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{CollectionId: 42, JobId: 10}).
		WithBody(&message.CommitImportMessageBody{}).
		WithBroadcast([]string{"v1", "v2", "p_vcchan"}).MustBuildBroadcast().WithBroadcastID(5)
	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	saving, release := make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(context.Context, uint64, *streamingpb.BroadcastTask) error {
		close(saving)
		<-release
		return nil
	}).Build().UnPatch()
	done := make(chan error, 1)
	go func() { done <- bm.Ack(t.Context(), schemaTestAck(msg, "v1", 200)) }()
	<-saving
	// SaveBroadcastTask holds the task lock. Block the manager lock too.
	bm.mu.Lock()
	tick := make(chan uint64, 1)
	go func() { tick <- bm.PendingCommitImportAckTimeTick(42, 10, "v1") }()
	select {
	case got := <-tick:
		assert.Zero(t, got)
	case <-time.After(5 * time.Second):
		t.Error("pending query blocked behind task or manager lock")
	}
	bm.mu.Unlock()
	close(release)
	require.NoError(t, <-done)
	require.EqualValues(t, 200, bm.PendingCommitImportAckTimeTick(42, 10, "v1"))
}

func TestPendingSnapshotUntilDurableTombstone(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	ctx := t.Context()
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 42, SnapshotId: 7}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"p_42v0", "p_vcchan"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(1)
	save := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
	defer save.UnPatch()
	bm := newBroadcastTaskManager(nil)
	defer bm.Close()
	task, created := bm.getOrAddBroadcastTask(ctx, msg, 1, bm.resourceKeyLocker.Lock(message.NewSharedClusterResourceKey()))
	require.True(t, created)
	require.NoError(t, task.InitializeRecovery(ctx))
	require.True(t, bm.HasPendingBroadcast(42, message.MessageTypeCreateSnapshot))
	require.False(t, bm.HasPendingBroadcast(43, message.MessageTypeCreateSnapshot))
	save.Return(context.Canceled)
	require.ErrorIs(t, task.MarkAckCallbackDone(ctx), context.Canceled)
	require.True(t, bm.HasPendingBroadcast(42, message.MessageTypeCreateSnapshot))
	save.Return(nil)
	require.NoError(t, task.MarkAckCallbackDone(ctx))
	require.False(t, bm.HasPendingBroadcast(42, message.MessageTypeCreateSnapshot))
}
