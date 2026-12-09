package broadcaster

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func buildCreateCollectionBroadcastTask(
	broadcastID uint64,
	state streamingpb.BroadcastTaskState,
	dbID int64,
	collID int64,
	collName string,
	enableNamespace bool,
) *streamingpb.BroadcastTask {
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(&messagespb.CreateCollectionMessageHeader{
			DbId:         dbID,
			CollectionId: collID,
		}).
		WithBody(&msgpb.CreateCollectionRequest{
			CollectionName: collName,
			CollectionSchema: &schemapb.CollectionSchema{
				Name:            collName,
				EnableNamespace: enableNamespace,
			},
		}).
		WithBroadcast([]string{"p1_v0"}).
		MustBuildBroadcast().
		WithBroadcastID(broadcastID)

	return &streamingpb.BroadcastTask{
		Message:             msg.IntoMessageProto(),
		State:               state,
		AckedVchannelBitmap: []byte{0x00},
	}
}

func buildRestoreSnapshotBroadcastTask(
	broadcastID uint64,
	state streamingpb.BroadcastTaskState,
	dbID int64,
	collID int64,
	collName string,
	enableNamespace bool,
) *streamingpb.BroadcastTask {
	msg := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&messagespb.RestoreSnapshotMessageHeader{
			CollectionId: collID,
			SnapshotName: "snap_legacy",
		}).
		WithBody(&messagespb.RestoreSnapshotMessageBody{
			CollectionHeader: &messagespb.CreateCollectionMessageHeader{
				DbId:         dbID,
				CollectionId: collID,
			},
			Collection: &msgpb.CreateCollectionRequest{
				CollectionName: collName,
				CollectionSchema: &schemapb.CollectionSchema{
					Name:            collName,
					EnableNamespace: enableNamespace,
				},
			},
		}).
		WithBroadcast([]string{"p1_v0"}).
		MustBuildBroadcast().
		WithBroadcastID(broadcastID)

	return &streamingpb.BroadcastTask{
		Message:             msg.IntoMessageProto(),
		State:               state,
		AckedVchannelBitmap: []byte{0x00},
	}
}

func TestRecoverBroadcasterRejectsLegacyNamespaceTasks(t *testing.T) {
	paramtable.Init()

	t.Run("rejects pending wait_ack and replicated legacy namespace tasks", func(t *testing.T) {
		meta := mock_metastore.NewMockStreamingCoordCataLog(t)
		meta.EXPECT().ListBroadcastTask(mock.Anything).Return([]*streamingpb.BroadcastTask{
			buildCreateCollectionBroadcastTask(30, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, 2, 300, "ns_replicated", true),
			buildRestoreSnapshotBroadcastTask(20, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK, 1, 200, "ns_restore", true),
			buildCreateCollectionBroadcastTask(10, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, 1, 100, "ns_pending", true),
			buildCreateCollectionBroadcastTask(40, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, 1, 400, "normal_coll", false),
			buildCreateCollectionBroadcastTask(50, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, 1, 500, "ns_tombstone", true),
			buildRestoreSnapshotBroadcastTask(60, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE, 1, 600, "ns_done", true),
		}, nil).Once()
		resource.InitForTest(resource.OptStreamingCatalog(meta))

		bc, err := RecoverBroadcaster(context.Background())
		require.Nil(t, bc)
		require.Error(t, err)
		assert.False(t, retry.IsRecoverable(err))
		assert.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.ErrorContains(t, err, "broadcast_id=10(CreateCollectionV1,db=1/ns_pending,id=100), broadcast_id=20(RestoreSnapshotV2,db=1/ns_restore,id=200), broadcast_id=30(CreateCollectionV1,db=2/ns_replicated,id=300)")
		assert.ErrorContains(t, err, "downgrade to the previous Milvus version")
		assert.NotContains(t, err.Error(), "normal_coll")
		assert.NotContains(t, err.Error(), "ns_tombstone")
		assert.NotContains(t, err.Error(), "ns_done")
	})

	t.Run("ignores tombstone done and non-namespace tasks", func(t *testing.T) {
		tasks := []*streamingpb.BroadcastTask{
			buildCreateCollectionBroadcastTask(10, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, 1, 100, "ns_tombstone", true),
			buildRestoreSnapshotBroadcastTask(20, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE, 1, 200, "ns_done", true),
			buildCreateCollectionBroadcastTask(30, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, 1, 300, "normal_coll", false),
			buildRestoreSnapshotBroadcastTask(40, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK, 1, 400, "normal_restore", false),
		}
		err := checkLegacyNamespaceBroadcastTasks(context.Background(), tasks)
		require.NoError(t, err)
	})

	t.Run("fails closed when context is canceled after ListBroadcastTask", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		meta := mock_metastore.NewMockStreamingCoordCataLog(t)
		meta.EXPECT().ListBroadcastTask(mock.Anything).RunAndReturn(func(context.Context) ([]*streamingpb.BroadcastTask, error) {
			cancel()
			return []*streamingpb.BroadcastTask{
				buildCreateCollectionBroadcastTask(10, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, 1, 100, "ns_pending", true),
			}, nil
		}).Once()
		resource.InitForTest(resource.OptStreamingCatalog(meta))

		bc, err := RecoverBroadcaster(ctx)
		require.Nil(t, bc)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("fails closed on malformed payload", func(t *testing.T) {
		task := buildRestoreSnapshotBroadcastTask(20, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK, 1, 200, "ns_restore", true)
		task.Message.Payload = []byte("not-a-valid-protobuf")
		meta := mock_metastore.NewMockStreamingCoordCataLog(t)
		meta.EXPECT().ListBroadcastTask(mock.Anything).Return([]*streamingpb.BroadcastTask{task}, nil).Once()
		resource.InitForTest(resource.OptStreamingCatalog(meta))

		bc, err := RecoverBroadcaster(context.Background())
		require.Nil(t, bc)
		require.Error(t, err)
	})
}
