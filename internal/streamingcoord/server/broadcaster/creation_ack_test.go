package broadcaster

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestShardAckAdvancesIndependentlyOfReplicatedAckAll(t *testing.T) {
	paramtable.Init()
	const fast, slow = "fast_1v0", "slow_1v1"
	control := funcutil.GetControlChannel("replica")
	channels := []string{control, fast, slow}
	header := &message.CreateCollectionMessageHeader{CollectionId: 1}
	body := &message.CreateCollectionRequest{CollectionID: 1, VirtualChannelNames: []string{fast, slow}}
	for _, creation := range []message.BroadcastMutableMessage{
		message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 2}).WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast(),
		message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{CollectionId: 1}).WithBody(&message.CreateIndexMessageBody{}).
			WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast(),
		message.NewCreateCollectionMessageBuilderV1().WithHeader(header).WithBody(body).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast(),
		message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 1}).
			WithBody(&message.RestoreSnapshotMessageBody{CollectionHeader: header, Collection: body}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast(),
	} {
		t.Run(creation.MessageType().String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			registry.ResetRegistration()
			t.Cleanup(registry.ResetRegistration)
			resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
			var saved *streamingpb.BroadcastTask
			saving, persist := make(chan struct{}), make(chan struct{})
			defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, ctx context.Context, id uint64, task *streamingpb.BroadcastTask) error {
				if id == 10 {
					if task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
						close(saving)
						select {
						case <-persist:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					saved = proto.Clone(task).(*streamingpb.BroadcastTask)
				}
				return nil
			}).Build().UnPatch()
			entered, publish := make(chan struct{}), make(chan struct{})
			defer mockey.Mock(registry.CallMessageAckCallback).To(func(ctx context.Context, _ message.BroadcastMutableMessage, _ map[string]*message.AppendResult) error {
				close(entered)
				select {
				case <-publish:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}).Build().UnPatch()
			key := message.NewExclusiveCollectionNameResourceKey("db", "target")
			creation = creation.OverwriteBroadcastHeader(10, key)
			drop := message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 2}).
				WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().OverwriteBroadcastHeader(11, key)
			cut := message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).
				WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().OverwriteBroadcastHeader(12, key)
			early := []message.ImmutableMessage{schemaTestAck(drop, fast, 20), schemaTestAck(cut, fast, 30)}
			bm := newBroadcastTaskManager(nil)
			require.NoError(t, bm.AttachDataViews(ctx, (&testViewProvider{}).source()))
			require.NoError(t, bm.Ack(ctx, schemaTestAck(creation, fast, 10)))
			require.NoError(t, bm.Ack(ctx, early[0]))
			require.False(t, bm.HasPendingBroadcast(1, message.MessageTypeTruncateCollection))
			bm.Close()

			// Recover the earlier task with one outstanding business shard.
			next := newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved})
			defer next.Close()
			require.NoError(t, next.AttachDataViews(ctx, (&testViewProvider{}).source()))
			restored, ok := next.getBroadcastTaskByID(10)
			require.True(t, ok)
			require.NoError(t, next.Ack(ctx, early[1]))
			require.NoError(t, next.Ack(ctx, schemaTestAck(creation, control, 12)))
			require.NoError(t, next.Ack(ctx, schemaTestAck(creation, slow, 11)))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("creation callback did not start")
			}
			require.NoError(t, next.Ack(ctx, early[1]))
			close(publish)
			select {
			case <-saving:
			case <-time.After(5 * time.Second):
				t.Fatal("tombstone save did not start")
			}
			require.NoError(t, next.Ack(ctx, early[1]))
			close(persist)
			select {
			case <-restored.done:
			case <-time.After(5 * time.Second):
				t.Fatal("creation did not finish")
			}
			require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, restored.State())
			require.True(t, next.HasPendingBroadcast(1, message.MessageTypeTruncateCollection))
		})
	}
}
