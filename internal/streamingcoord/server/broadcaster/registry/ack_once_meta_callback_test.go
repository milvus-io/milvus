package registry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestAckOnceMetadataRegistrationPreservesErrorOnlyCallbacks(t *testing.T) {
	ResetRegistration()
	defer ResetRegistration()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := ResolveMessageAckOnceCallback(canceled, message.MessageTypeCreateSnapshotV2)
	require.ErrorIs(t, err, context.Canceled)
	callback, err := ResolveMessageAckOnceCallback(t.Context(), message.MessageTypeInsertV1)
	require.NoError(t, err)
	require.Nil(t, callback)
	fail := true
	calls := 0
	RegisterCreateSnapshotV2AckOnceCallback(func(context.Context, message.AckResultCreateSnapshotMessageV2) error {
		calls++
		if fail {
			return merr.ErrServiceUnavailable
		}
		return nil
	})
	RegisterCreateSnapshotV2AckOnceMetaCallback(func(context.Context, message.AckResultCreateSnapshotMessageV2) (proto.Message, error) {
		t.Fatal("registration replaced existing callback")
		return nil, nil
	})
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}).MustBuildBroadcast().WithBroadcastID(1).SplitIntoMutableMessage()[0].WithTimeTick(1).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(2))
	callback, err = ResolveMessageAckOnceCallback(t.Context(), message.MessageTypeCreateSnapshotV2)
	require.NoError(t, err)
	require.ErrorIs(t, callback(t.Context(), msg), merr.ErrServiceUnavailable)
	fail = false
	require.NoError(t, CallMessageAckOnceCallbacks(t.Context(), msg))
	require.Equal(t, 2, calls)
	metaCallback, err := ResolveMessageAckOnceMetaCallback(t.Context(), message.MessageTypeCreateSnapshotV2)
	require.NoError(t, err)
	metadata, err := metaCallback(t.Context(), msg, nil)
	require.NoError(t, err)
	require.Nil(t, metadata)
	require.NoError(t, CallResolvedMessageAckOnceCallbacks(t.Context(), nil, msg))
}
