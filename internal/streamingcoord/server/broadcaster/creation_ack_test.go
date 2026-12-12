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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestShardAckWaitsForReplicatedCreation(t *testing.T) {
	paramtable.Init()
	const fast, slow = "fast_1v0", "slow_1v1"
	control := funcutil.GetControlChannel("replica")
	channels := []string{control, fast, slow}
	header := &message.CreateCollectionMessageHeader{CollectionId: 1}
	body := &message.CreateCollectionRequest{CollectionID: 1, VirtualChannelNames: []string{fast, slow}}
	for _, creation := range []message.BroadcastMutableMessage{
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
			var calls []string
			registry.RegisterDropPartitionV1AckOnceCallback(func(_ context.Context, r message.AckResultDropPartitionMessageV1) error {
				calls = append(calls, r.Message.VChannel())
				return nil
			})
			registry.RegisterTruncateCollectionV2AckOnceCallback(func(_ context.Context, r message.AckResultTruncateCollectionMessageV2) error {
				calls = append(calls, r.Message.VChannel())
				return nil
			})
			key := message.NewExclusiveCollectionNameResourceKey("db", "target")
			creation = creation.OverwriteBroadcastHeader(10, key)
			drop := message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 2}).
				WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().OverwriteBroadcastHeader(11, key)
			truncate := func(id int64) message.BroadcastMutableMessage {
				return message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: id}).
					WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().OverwriteBroadcastHeader(12, key)
			}
			cut := truncate(1)
			early := []message.ImmutableMessage{schemaTestAck(drop, fast, 20), schemaTestAck(cut, fast, 30)}
			checkBlocked := func(bm *broadcastTaskManager) {
				t.Helper()
				for _, ack := range early {
					require.ErrorIs(t, bm.Ack(ctx, ack), merr.ErrServiceNotReady)
					task, ok := bm.getBroadcastTaskByID(ack.BroadcastHeader().BroadcastID)
					require.True(t, ok)
					require.Zero(t, task.task.AckedCheckpoints[1].GetTimeTick())
				}
				require.Empty(t, calls)
			}
			bm := newBroadcastTaskManager(nil)
			require.NoError(t, bm.Ack(ctx, schemaTestAck(creation, fast, 10)))
			checkBlocked(bm)
			require.NoError(t, bm.schemaTasks.checkShardCreation(schemaTestAck(truncate(2), fast, 30)))
			require.NoError(t, bm.schemaTasks.checkShardCreation(schemaTestAck(cut, fast, 9)))
			require.NoError(t, bm.schemaTasks.checkShardCreation(schemaTestAck(cut, control, 30)))
			require.NoError(t, bm.schemaTasks.checkShardCreation(schemaTestAck(cut, slow, 30)))
			legacy := message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1}).
				WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels).MustBuildBroadcast().WithBroadcastID(13)
			require.NoError(t, bm.schemaTasks.checkShardCreation(schemaTestAck(legacy, fast, 30)))
			bm.Close()

			// Lose in-memory reservations, then process the lagging channel. Even
			// a fully ACKed creation is pending until its callback has returned.
			next := newBroadcastTaskManager([]*streamingpb.BroadcastTask{saved})
			defer next.Close()
			restored, ok := next.getBroadcastTaskByID(10)
			require.True(t, ok)
			checkBlocked(next)
			require.NoError(t, next.Ack(ctx, schemaTestAck(creation, control, 12)))
			require.NoError(t, next.Ack(ctx, schemaTestAck(creation, slow, 11)))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("creation callback did not start")
			}
			checkBlocked(next)
			close(publish)
			select {
			case <-saving:
			case <-time.After(5 * time.Second):
				t.Fatal("tombstone save did not start")
			}
			checkBlocked(next)
			close(persist)
			select {
			case <-restored.done:
			case <-time.After(5 * time.Second):
				t.Fatal("creation did not finish")
			}
			// done closes under the task lock just before the index update.
			// State takes that same lock and waits for the update to finish.
			require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, restored.State())
			for _, ack := range early {
				require.NoError(t, next.Ack(ctx, ack))
				require.NoError(t, next.Ack(ctx, ack))
			}
			require.Equal(t, []string{fast, fast}, calls)
		})
	}
}
