package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotAckAllDecodesTypedMetadataAndLegacyModes(t *testing.T) {
	callbacks := &Callbacks{Deps: Deps{SnapshotManager: &snapshot.Manager{}}}
	failure := false
	capture := mockey.Mock((*snapshot.Manager).CreateSnapshotFromCaptures).To(func(_ *snapshot.Manager, _ context.Context, _ int64, _ string, _ string, _ int64, _ []*msgpb.MsgPosition, _ int64, captures map[string]*datapb.SnapshotShardCapture, versions map[string]*viewpb.DataVersion) (int64, error) {
		if len(versions) > 0 {
			require.EqualValues(t, 11, versions["v1"].CompactVersion)
		}
		require.EqualValues(t, 42, captures["v1"].GetSnapshotId())
		if failure {
			return 0, merr.ErrServiceUnavailable
		}
		return 42, nil
	}).Build()
	defer capture.UnPatch()
	legacyID := mockey.Mock((*snapshot.Manager).CreateSnapshotWithID).Return(int64(42), nil).Build()
	defer legacyID.UnPatch()
	legacy := mockey.Mock((*snapshot.Manager).CreateSnapshot).Return(int64(42), nil).Build()
	defer legacy.UnPatch()
	frozen, err := anypb.New(&datapb.SnapshotShardCapture{SnapshotId: 42})
	require.NoError(t, err)
	result := func(id int64, barrier bool) message.BroadcastResultCreateSnapshotMessageV2 {
		var opts []message.OptBuildBroadcast
		if barrier {
			opts = append(opts, message.OptBuildBroadcastAckBarrier())
		}
		msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: id}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1", "p_vcchan"}, opts...).MustBuildBroadcast()
		return message.BroadcastResultCreateSnapshotMessageV2{Message: message.MustAsSpecializedBroadcastMessage[*message.CreateSnapshotMessageHeader, *message.CreateSnapshotMessageBody](msg), Results: map[string]*message.AppendResult{"v1": {MessageID: rmq.NewRmqID(2), LastConfirmedMessageID: rmq.NewRmqID(1), TimeTick: 100, AckOnceMeta: frozen}, "p_vcchan": {}}}
	}
	anchored := result(42, true)
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1", "p_vcchan"}, message.OptBuildBroadcastDataViewAnchor(1), message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	anchored.Message = message.MustAsSpecializedBroadcastMessage[*message.CreateSnapshotMessageHeader, *message.CreateSnapshotMessageBody](msg)
	require.ErrorIs(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), anchored), merr.ErrDataIntegrity)
	legacyCapture, err := anypb.New(&datapb.SnapshotShardCapture{SnapshotId: 42, MetadataPath: "snapshot-captures/42/v1/old"})
	require.NoError(t, err)
	anchored.Results["v1"].AckOnceMeta = legacyCapture
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), anchored))
	anchored.Results["v1"].AckOnceMeta = frozen
	anchored.Results["v1"].AckDataVersion = &viewpb.DataVersion{CompactVersion: 11}
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), anchored))
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), result(42, true)))
	failure = true
	require.ErrorIs(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), result(42, true)), merr.ErrServiceUnavailable)
	failure = false
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), result(42, false)))
	require.NoError(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), result(0, false)))
	bad := result(42, true)
	bad.Results["v1"].AckOnceMeta, _ = anypb.New(wrapperspb.String("future-type"))
	require.ErrorIs(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), bad), merr.ErrServiceUnimplemented)
	bad.Results["v1"].AckOnceMeta = &anypb.Any{TypeUrl: frozen.TypeUrl, Value: []byte{255}}
	require.Error(t, callbacks.CreateSnapshotV2AckCallback(t.Context(), bad))
}
