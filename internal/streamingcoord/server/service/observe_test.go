package service

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	clientbroadcast "github.com/milvus-io/milvus/internal/streamingcoord/client/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	streamstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBroadcastAckObserveOnlyRPC(t *testing.T) {
	paramtable.Init()
	svc := NewBroadcastService()
	meta := catalog.NewCataLog(nil)
	resource.InitForTest(resource.OptStreamingCatalog(meta))
	defer mockey.Mock(mockey.GetMethod(meta, "ListBroadcastTask")).Return(nil, nil).Build().UnPatch()
	bm, err := broadcaster.RecoverBroadcaster(t.Context())
	require.NoError(t, err)
	defer bm.Close()
	get := mockey.Mock(broadcast.GetWithContext).Return(nil, context.Canceled).Build()
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 9}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_9v0"}).
		MustBuildBroadcast().WithBroadcastID(7).SplitIntoMutableMessage()[0].
		WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1)}).
		WithTimeTick(3).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	_, err = svc.Ack(t.Context(), &streamingpb.BroadcastAckRequest{ObserveOnly: true, Message: msg.IntoImmutableMessageProto()})
	get.UnPatch()
	require.ErrorIs(t, err, context.Canceled)
	defer mockey.Mock(broadcast.GetWithContext).Return(bm, nil).Build().UnPatch()
	legacy := mockey.Mock(mockey.GetMethod(bm, "LegacyAck")).Return(context.Canceled).Build()
	defer legacy.UnPatch()
	req := &streamingpb.BroadcastAckRequest{BroadcastId: 7, Vchannel: "p_9v0", ObserveOnly: true}
	_, err = svc.Ack(t.Context(), req)
	require.True(t, streamstatus.AsStreamingError(err).IsInvalidArgument())
	require.Zero(t, legacy.Times())
	req.ObserveOnly = false
	_, err = svc.Ack(t.Context(), req)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, legacy.Times())

	invalid := msg.IntoImmutableMessageProto()
	invalid.Id = nil
	_, err = svc.Ack(t.Context(), &streamingpb.BroadcastAckRequest{ObserveOnly: true, Message: invalid})
	require.True(t, streamstatus.AsStreamingError(err).IsInvalidArgument())
	modes := make(chan bool, 2)
	ack := mockey.Mock(mockey.GetMethod(bm, "Ack")).To(func(ctx context.Context, got message.ImmutableMessage, opts ...types.BroadcastAckOption) error {
		modes <- types.ApplyBroadcastAckOptions(opts...).ObserveOnly
		if ctx.Done() != nil || !proto.Equal(got.IntoImmutableMessageProto(), msg.IntoImmutableMessageProto()) {
			t.Error("Ack must detach cancellation and preserve the complete WAL copy")
		}
		return nil
	}).Build()
	defer ack.UnPatch()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	streamingpb.RegisterStreamingCoordBroadcastServiceServer(server, svc)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn := lazygrpc.NewConn(func(ctx context.Context) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///observe", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	})
	client := clientbroadcast.NewGRPCBroadcastService(lazygrpc.WithServiceCreator(conn, streamingpb.NewStreamingCoordBroadcastServiceClient))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.Ack(ctx, msg, types.OptBroadcastAckObserveOnly()))
	require.True(t, <-modes)
	require.NoError(t, client.Ack(ctx, msg))
	require.False(t, <-modes)
	ack.Return(status.Error(codes.Unavailable, "catalog unavailable"))
	require.Equal(t, codes.Unavailable, status.Code(client.Ack(ctx, msg, types.OptBroadcastAckObserveOnly())))
	conn.Close()
	require.ErrorIs(t, client.Ack(ctx, msg, types.OptBroadcastAckObserveOnly()), lazygrpc.ErrClosed)
}
