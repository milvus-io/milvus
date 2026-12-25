package broadcast

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/util/streamingutil/service/mock_lazygrpc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestBroadcast(t *testing.T) {
	s := newMockServer(t, 0)
	bs := NewGRPCBroadcastService(s)
	msg := message.NewDropCollectionMessageBuilderV1().
		WithHeader(&message.DropCollectionMessageHeader{}).
		WithBody(&msgpb.DropCollectionRequest{}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast()
	_, err := bs.Broadcast(context.Background(), msg)
	assert.NoError(t, err)
	msg1 := msg.WithBroadcastID(1).SplitIntoMutableMessage()
	immutableMsg1 := msg1[0].IntoImmutableMessage(rmq.NewRmqID(1))
	err = bs.Ack(context.Background(), immutableMsg1, nil)
	assert.NoError(t, err)
}

func newMockServer(t *testing.T, sendDelay time.Duration) lazygrpc.Service[streamingpb.StreamingCoordBroadcastServiceClient] {
	s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordBroadcastServiceClient](t)
	c := mock_streamingpb.NewMockStreamingCoordBroadcastServiceClient(t)
	s.EXPECT().GetService(mock.Anything).Return(c, nil)
	c.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&streamingpb.BroadcastResponse{
		Results: map[string]*streamingpb.ProduceMessageResponseResult{
			"v1": {
				Id: walimplstest.NewTestMessageID(1).IntoProto(),
			},
		},
		BroadcastId: 1,
	}, nil).Maybe()
	c.EXPECT().Ack(mock.Anything, mock.Anything).Return(&streamingpb.BroadcastAckResponse{}, nil).Maybe()
	return s
}

func TestObserveBatch(t *testing.T) {
	conn := lazygrpc.NewConn(func(context.Context) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///observe", grpc.WithTransportCredentials(insecure.NewCredentials()))
	})
	client := NewGRPCBroadcastService(lazygrpc.WithServiceCreator(conn, streamingpb.NewStreamingCoordBroadcastServiceClient))
	first := message.NewImmutableMesasge(rmq.NewRmqID(1), []byte("one"), nil)
	second := message.NewImmutableMesasge(rmq.NewRmqID(2), []byte("two"), nil)
	rpc := mockey.Mock(mockey.GetMethod(streamingpb.NewStreamingCoordBroadcastServiceClient(nil), "Observe")).To(
		func(ctx context.Context, req *streamingpb.BroadcastObserveRequest, opts ...grpc.CallOption) (*streamingpb.BroadcastObserveResponse, error) {
			require.Len(t, req.Messages, 2)
			require.True(t, proto.Equal(first.IntoImmutableMessageProto(), req.Messages[0]))
			require.True(t, proto.Equal(second.IntoImmutableMessageProto(), req.Messages[1]))
			return &streamingpb.BroadcastObserveResponse{}, nil
		}).Build()
	defer rpc.UnPatch()
	require.NoError(t, client.Observe(t.Context(), first, second))
	require.Equal(t, 1, rpc.Times())
	conn.Close()
	require.NoError(t, client.Observe(t.Context()))
	require.ErrorIs(t, client.Observe(t.Context(), first), lazygrpc.ErrClosed)
	require.ErrorIs(t, client.Ack(t.Context(), first, nil), lazygrpc.ErrClosed)
}

func TestBroadcastAckSendsExtra(t *testing.T) {
	s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordBroadcastServiceClient](t)
	c := mock_streamingpb.NewMockStreamingCoordBroadcastServiceClient(t)
	s.EXPECT().GetService(mock.Anything).Return(c, nil)
	extra, err := anypb.New(&streamingpb.BroadcastAckResponse{})
	assert.NoError(t, err)
	c.EXPECT().Ack(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, req *streamingpb.BroadcastAckRequest, _ ...grpc.CallOption) (*streamingpb.BroadcastAckResponse, error) {
			assert.True(t, proto.Equal(extra, req.GetExtra()))
			return &streamingpb.BroadcastAckResponse{}, nil
		})
	bs := NewGRPCBroadcastService(s)
	msg := message.NewDropCollectionMessageBuilderV1().
		WithHeader(&message.DropCollectionMessageHeader{}).
		WithBody(&msgpb.DropCollectionRequest{}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast().
		WithBroadcastID(1).
		SplitIntoMutableMessage()[0].
		IntoImmutableMessage(rmq.NewRmqID(1))
	assert.NoError(t, bs.Ack(context.Background(), msg, extra))
}
