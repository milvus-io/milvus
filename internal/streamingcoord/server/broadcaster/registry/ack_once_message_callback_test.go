package registry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestAckOnceMetadata(t *testing.T) {
	resetMessageAckOnceCallbacks()
	t.Cleanup(resetMessageAckOnceCallbacks)
	ctx := t.Context()
	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(&message.TruncateCollectionMessageHeader{}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast().WithBroadcastID(9).SplitIntoMutableMessage()[0].
		WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	PrepareAckOnceForTest[*message.TruncateCollectionMessageHeader, *message.TruncateCollectionMessageBody]()
	registerMessageAckOnceMetaCallback(func(_ context.Context, result message.AckResultTruncateCollectionMessageV2) (proto.Message, error) {
		require.Equal(t, "v1", result.Message.VChannel())
		if result.AckDataVersion == nil {
			return nil, context.Canceled
		}
		return wrapperspb.Int64(result.AckDataVersion.StreamingVersion), nil
	})
	callback, err := ResolveMessageAckOnceMetaCallback(ctx, msg.MessageTypeWithVersion())
	require.NoError(t, err)
	encoded, err := callback(ctx, msg, &viewpb.DataVersion{StreamingVersion: 11})
	require.NoError(t, err)
	result := &wrapperspb.Int64Value{}
	require.NoError(t, encoded.UnmarshalTo(result))
	require.EqualValues(t, 11, result.Value)
	require.ErrorIs(t, CallMessageAckOnceCallbacks(ctx, msg), context.Canceled)
}
