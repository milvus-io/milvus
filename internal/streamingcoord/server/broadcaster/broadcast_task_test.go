package broadcaster

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestMarkIgnoreFramedBroadcast(t *testing.T) {
	wire := message.NewAlterReplicateConfigMessageBuilderV2().
		WithHeader(&message.AlterReplicateConfigMessageHeader{}).
		WithBody(&message.AlterReplicateConfigMessageBody{}).
		WithBroadcast([]string{"v1"}).MustBuildBroadcast().IntoMessageProto()
	delete(wire.Properties, "_h")
	wire.Properties["_bf"] = "1"
	// Even when there is spare capacity the old snapshot must remain readable.
	wire.Payload = make([]byte, 4, 32)
	old := message.NewBroadcastMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	task := &broadcastTask{msg: old, task: &streamingpb.BroadcastTask{Message: wire}}
	require.NoError(t, task.MarkIgnore())
	saved := task.task.Message
	require.Equal(t, "1", saved.Properties["_bf"])
	require.NotContains(t, saved.Properties, "_h")
	recovered := message.NewBroadcastMutableMessageBeforeAppend(saved.Payload, saved.Properties)
	for _, msg := range []message.BroadcastMutableMessage{task.msg, recovered} {
		alter, err := message.AsBroadcastAlterReplicateConfigMessageV2(msg)
		require.NoError(t, err)
		require.True(t, alter.Header().GetIgnore())
	}
	require.Equal(t, make([]byte, 4), wire.Payload)
	require.False(t, message.MustAsBroadcastAlterReplicateConfigMessageV2(old).Header().GetIgnore())
}
