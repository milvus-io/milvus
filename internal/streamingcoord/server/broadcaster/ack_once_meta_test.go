package broadcaster

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAckOnceMetadataAtomicSaveAndUncertainResponse(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 7, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}).MustBuildBroadcast().WithBroadcastID(42)
	scheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	calls := 0
	failCallback := true
	registry.RegisterCreateSnapshotV2AckOnceMetaCallback(func(context.Context, message.AckResultCreateSnapshotMessageV2) (proto.Message, error) {
		calls++
		if failCallback {
			return nil, merr.ErrServiceUnavailable
		}
		return wrapperspb.String("frozen-recipe"), nil
	})
	ack := schemaTestAck(msg, "v1", 100)
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceUnavailable)
	require.Zero(t, task.task.AckedCheckpoints[0].GetTimeTick(), "failed callback cannot leave a persistable ACK")
	failCallback = false
	var durable *streamingpb.BroadcastTask
	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	patch := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ *schemaTestCatalog, _ context.Context, _ uint64, row *streamingpb.BroadcastTask) error {
		durable = proto.Clone(row).(*streamingpb.BroadcastTask)
		cancel()
		return context.Canceled // Save landed, response lost during shutdown.
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.ErrorIs(t, task.Ack(canceled, ack), context.Canceled)
	require.Equal(t, 2, calls)
	require.EqualValues(t, 100, durable.AckedCheckpoints[0].GetTimeTick())
	require.True(t, durable.AckedCheckpoints[0].AckOnceMeta.MessageIs(&wrapperspb.StringValue{}))
	select {
	case <-task.allAcked:
		t.Fatal("unconfirmed save released ACK barrier")
	default:
	}
	patch.UnPatch()
	success := mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).Return(nil).Build()
	defer success.UnPatch()
	require.NoError(t, task.Ack(t.Context(), ack))
	require.Equal(t, 2, calls, "retry reused the prepared recipe")
	metadata := task.AckOnceMetadata()["v1"]
	value := &wrapperspb.StringValue{}
	require.NoError(t, metadata.UnmarshalTo(value))
	require.Equal(t, "frozen-recipe", value.Value)
	metadata.Value = nil
	require.NotEmpty(t, task.AckOnceMetadata()["v1"].GetValue(), "callback receives a copy")
	recovered := newBroadcastTaskFromProto(durable, newBroadcasterMetrics(), scheduler)
	recovered.SetLogger(mlog.With())
	require.NoError(t, recovered.Ack(t.Context(), ack))
	require.Equal(t, 2, calls, "restart does not rerun a committed AckOnce")
	require.NoError(t, recovered.AckOnceMetadata()["v1"].UnmarshalTo(value))
}
