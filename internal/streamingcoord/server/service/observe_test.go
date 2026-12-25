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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	clientbroadcast "github.com/milvus-io/milvus/internal/streamingcoord/client/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	streamstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBroadcastObserveRPC(t *testing.T) {
	paramtable.Init()
	svc := NewBroadcastService()
	meta := catalog.NewCataLog(nil)
	resource.InitForTest(resource.OptStreamingCatalog(meta))
	defer mockey.Mock(mockey.GetMethod(meta, "ListBroadcastTask")).Return(nil, nil).Build().UnPatch()
	bm, err := broadcaster.RecoverBroadcaster(t.Context())
	require.NoError(t, err)
	defer bm.Close()
	get := mockey.Mock(broadcast.GetWithContext).Return(nil, context.Canceled).Build()
	defer get.UnPatch()
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 9}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_9v0"}).
		MustBuildBroadcast().WithBroadcastID(7).SplitIntoMutableMessage()[0].
		WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1)}).
		WithTimeTick(3).IntoImmutableMessage(walimplstest.NewTestMessageID(2))
	wire := msg.IntoImmutableMessageProto()
	resp, err := svc.Observe(t.Context(), &streamingpb.BroadcastObserveRequest{})
	require.NoError(t, err)
	require.NotNil(t, resp)
	for name, invalid := range map[string]*commonpb.ImmutableMessage{
		"nil message":              nil,
		"invalid ID":               {Id: &commonpb.MessageID{WALName: -1}},
		"missing broadcast header": {Id: wire.Id},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := svc.Observe(t.Context(), &streamingpb.BroadcastObserveRequest{Messages: []*commonpb.ImmutableMessage{wire, invalid}})
			require.True(t, streamstatus.AsStreamingError(err).IsInvalidArgument())
		})
	}
	require.Zero(t, get.Times(), "validate all messages before looking up the broadcaster")
	_, err = svc.Observe(t.Context(), &streamingpb.BroadcastObserveRequest{Messages: []*commonpb.ImmutableMessage{wire}})
	require.ErrorIs(t, err, context.Canceled)
	_, err = svc.Ack(t.Context(), &streamingpb.BroadcastAckRequest{Message: wire})
	require.ErrorIs(t, err, context.Canceled)
	get.Return(bm, nil)
	legacy := mockey.Mock(mockey.GetMethod(bm, "LegacyAck")).Return(context.Canceled).Build()
	defer legacy.UnPatch()
	_, err = svc.Ack(t.Context(), &streamingpb.BroadcastAckRequest{BroadcastId: 7, Vchannel: "p_9v0"})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, legacy.Times())

	second := message.NewImmutableMesasge(walimplstest.NewTestMessageID(3), wire.Payload, wire.Properties)
	observe := mockey.Mock(mockey.GetMethod(bm, "Observe")).To(func(ctx context.Context, got ...message.ImmutableMessage) error {
		if ctx.Done() != nil || len(got) != 2 ||
			!proto.Equal(got[0].IntoImmutableMessageProto(), wire) ||
			!proto.Equal(got[1].IntoImmutableMessageProto(), second.IntoImmutableMessageProto()) {
			t.Error("Observe must detach cancellation and preserve every WAL copy")
		}
		return nil
	}).Build()
	defer observe.UnPatch()
	ack := mockey.Mock(mockey.GetMethod(bm, "Ack")).Return(context.Canceled).Build()
	defer ack.UnPatch()
	_, err = svc.Ack(t.Context(), &streamingpb.BroadcastAckRequest{Message: wire})
	require.ErrorIs(t, err, context.Canceled)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := newObserveClient(t, svc, streamingpb.StreamingCoordBroadcastService_ServiceDesc)
	require.NoError(t, client.Observe(ctx, msg, second))
	require.Equal(t, 1, observe.Times())
	observe.Return(status.Error(codes.Unavailable, "catalog unavailable"))
	require.Equal(t, codes.Unavailable, status.Code(client.Observe(ctx, msg)))

	// An older coordinator exposes Ack but does not register Observe.
	legacyDesc := streamingpb.StreamingCoordBroadcastService_ServiceDesc
	legacyDesc.Methods = nil
	for _, method := range streamingpb.StreamingCoordBroadcastService_ServiceDesc.Methods {
		if method.MethodName != "Observe" {
			legacyDesc.Methods = append(legacyDesc.Methods, method)
		}
	}
	old := newObserveClient(t, svc, legacyDesc)
	require.Equal(t, codes.Unimplemented, status.Code(old.Observe(ctx, msg)))
	require.Equal(t, 1, ack.Times(), "Observe must not fall back to Ack")
	require.Equal(t, 1, legacy.Times(), "Observe must not fall back to LegacyAck")
}

func newObserveClient(t *testing.T, svc BroadcastService, desc grpc.ServiceDesc) *clientbroadcast.GRPCBroadcastServiceImpl {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	server.RegisterService(&desc, svc)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn := lazygrpc.NewConn(func(ctx context.Context) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///observe", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	})
	t.Cleanup(conn.Close)
	return clientbroadcast.NewGRPCBroadcastService(lazygrpc.WithServiceCreator(conn, streamingpb.NewStreamingCoordBroadcastServiceClient))
}
