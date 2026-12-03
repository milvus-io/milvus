package replicadiscovery

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	serveradapter "github.com/milvus-io/milvus/internal/streamingnode/server/service/handler/replicadiscovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type endpoint struct {
	streamingpb.UnimplementedStreamingNodeHandlerServiceServer
	directory *snview.ReplicaDirectoryForTest
}

func (s *endpoint) SubscribeReplicas(rpc streamingpb.StreamingNodeHandlerService_SubscribeReplicasServer) error {
	stream := s.directory.AcquireStream(rpc.Context(), "p", nil)
	defer stream.Close()
	err := serveradapter.ServeStream(rpc, "p", stream)
	if err != nil {
		return status.NewGRPCStatusFromStreamingError(status.AsStreamingError(err)).Err()
	}
	return nil
}

func remoteClientForTest(t *testing.T) (streamingpb.StreamingNodeHandlerServiceClient, *snview.ReplicaDirectoryForTest) {
	t.Helper()
	d := snview.NewReplicaDirectoryForTest()
	listener := bufconn.Listen(65536)
	server := grpc.NewServer()
	streamingpb.RegisterStreamingNodeHandlerServiceServer(server, &endpoint{directory: d})
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///replicas", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close(); server.Stop(); listener.Close(); d.Close() })
	return streamingpb.NewStreamingNodeHandlerServiceClient(conn), d
}

func remoteForTest(t *testing.T) (*EventStream, *snview.ReplicaDirectoryForTest) {
	t.Helper()
	client, d := remoteClientForTest(t)
	stream, err := CreateEventStream(t.Context(), &EventStreamOptions{Assignment: &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", Term: 1}}}, client)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })
	return stream, d
}

func TestReplicaWatchRemoteInitializationWait(t *testing.T) {
	stream, d := remoteForTest(t)
	d.Set("p_1v0", 1, nil, nil, true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	sub, err := stream.Subscribe(ctx, "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err, "creation ACK must not wait for View preparation")
	other, err := stream.Subscribe(ctx, "p_2v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return other.Snapshot().Valid }, time.Second, time.Millisecond)
	require.False(t, sub.Snapshot().Valid, "creation ACK does not initialize the replica list")
	d.Set("p_1v0", 1, &qviews.QueryViewVersion{QueryVersion: 5}, nil, false)
	require.Eventually(t, func() bool { return len(sub.Snapshot().Replicas) == 1 }, time.Second, time.Millisecond)
	require.EqualValues(t, 5, sub.Snapshot().Replicas[0].MaxUpViewVersion.QueryVersion)

	d.Set("p_3v0", 1, nil, nil, true)
	failed, err := stream.Subscribe(ctx, "p_3v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	d.Set("p_3v0", 1, nil, nil, false)
	require.Eventually(t, func() bool { return failed.Snapshot().Valid }, time.Second, time.Millisecond)
	require.Empty(t, failed.Snapshot().Replicas)
}

func TestReplicaWatchRemoteFailureAndRecovery(t *testing.T) {
	stream, d := remoteForTest(t)
	d.Set("p_1v0", 1, nil, nil, true)
	sub, err := stream.Subscribe(t.Context(), "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	failed := qviews.QueryViewVersion{QueryVersion: 7}
	d.Set("p_1v0", 1, nil, &failed, false)
	require.Eventually(t, func() bool {
		s := sub.Snapshot()
		return s.Valid && len(s.Replicas) == 1 && s.Replicas[0].MaxFailedViewVersion == failed
	}, time.Second, time.Millisecond)
	require.Equal(t, qviews.QueryViewVersion{}, sub.Snapshot().Replicas[0].MaxUpViewVersion)
	up := qviews.QueryViewVersion{QueryVersion: 8}
	d.Set("p_1v0", 1, &up, &failed, false)
	require.Eventually(t, func() bool {
		s := sub.Snapshot()
		return len(s.Replicas) == 1 && s.Replicas[0].MaxUpViewVersion == up && s.Replicas[0].MaxFailedViewVersion == (qviews.QueryViewVersion{})
	}, time.Second, time.Millisecond)
	d.Set("p_1v0", 1, nil, nil, false)
	require.Eventually(t, func() bool { return len(sub.Snapshot().Replicas) == 0 }, time.Second, time.Millisecond)
}

func TestReplicaWatchReceiveProgressDuringBlockedSend(t *testing.T) {
	stream, d := remoteForTest(t)
	entered, exited := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	var original func(*EventStream, *streamingpb.ReplicaWatchRequest) error
	patch := mockey.Mock((*EventStream).send).Origin(&original).To(func(s *EventStream, req *streamingpb.ReplicaWatchRequest) error {
		err := original(s, req)
		if err == nil && req.GetCreate().GetVchannel() == "p_2v0" && once.CompareAndSwap(false, true) {
			// Hold the send lock after peer acceptance: responses may arrive before Send returns.
			s.sendMu.Lock()
			defer s.sendMu.Unlock()
			close(entered)
			defer close(exited)
			<-s.ctx.Done()
			return s.ctx.Err()
		}
		return err
	}).Build()
	defer patch.UnPatch()
	first, err := stream.Subscribe(t.Context(), "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	received := make(chan struct{}, 1)
	finished := make(chan error, 1)
	go func() {
		_, err := stream.Subscribe(t.Context(), "p_2v0", func(qviews.ReplicaSnapshot) {
			select {
			case received <- struct{}{}:
			default:
			}
		})
		finished <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("send did not block")
	}
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("receive waits for sender")
	}
	d.Set("p_1v0", 7, &qviews.QueryViewVersion{}, nil, false)
	require.Eventually(t, func() bool { return len(first.Snapshot().Replicas) == 1 }, time.Second, time.Millisecond)
	d.Close()
	select {
	case err := <-finished:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("owner loss did not release Send")
	}
	<-exited
	require.Error(t, stream.Close())
	select {
	case <-stream.received:
	default:
		t.Fatal("Close did not join receive loop")
	}
}

func TestReplicaWatchPhysicalSubscriptionLifetime(t *testing.T) {
	stream, d := remoteForTest(t)
	_, err := stream.Subscribe(t.Context(), "", func(qviews.ReplicaSnapshot) {})
	require.Error(t, err)
	first, err := stream.Subscribe(t.Context(), "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return first.Snapshot().Valid }, time.Second, time.Millisecond)
	require.NoError(t, first.Close())
	require.NoError(t, first.Close())
	second, err := stream.Subscribe(t.Context(), "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.NoError(t, err)
	require.NotEqual(t, first.(*eventSubscription).ID(), second.(*eventSubscription).ID())
	d.Set("p_1v0", 9, &qviews.QueryViewVersion{}, nil, false)
	require.Eventually(t, func() bool { return len(second.Snapshot().Replicas) == 1 }, time.Second, time.Millisecond)
	require.False(t, first.Snapshot().Valid)
	require.NoError(t, stream.Close())
	require.NoError(t, stream.Close())
	require.False(t, second.Snapshot().Valid)
	_, err = stream.Subscribe(t.Context(), "p_1v0", func(qviews.ReplicaSnapshot) {})
	require.Error(t, err)
}

func TestReplicaWatchHandshakeAndSubscriptionFailures(t *testing.T) {
	for _, scenario := range []string{"invalid-handshake", "subscription-error", "stream-closed-before-ready", "cancel-subscribe"} {
		t.Run(scenario, func(t *testing.T) {
			mockey.PatchConvey(scenario, t, func() {
				entered := make(chan struct{})
				mockey.Mock((*endpoint).SubscribeReplicas).To(func(_ *endpoint, rpc streamingpb.StreamingNodeHandlerService_SubscribeReplicasServer) error {
					if scenario == "invalid-handshake" {
						return rpc.Send(&streamingpb.ReplicaWatchResponse{Response: &streamingpb.ReplicaWatchResponse_CloseStream{CloseStream: &streamingpb.CloseReplicaWatchStreamResponse{}}})
					}
					if err := rpc.Send(&streamingpb.ReplicaWatchResponse{Response: &streamingpb.ReplicaWatchResponse_CreateStream{CreateStream: &streamingpb.CreateReplicaWatchStreamResponse{}}}); err != nil {
						return err
					}
					req, err := rpc.Recv()
					if err != nil {
						return err
					}
					close(entered)
					id := req.GetCreate().GetSubscriptionId()
					switch scenario {
					case "subscription-error":
						return rpc.Send(&streamingpb.ReplicaWatchResponse{Response: &streamingpb.ReplicaWatchResponse_SubscriptionError{SubscriptionError: &streamingpb.ReplicaWatchSubscriptionError{SubscriptionId: id, Vchannel: "p_1v0", Error: (*streamingpb.StreamingError)(status.NewOnShutdownError("owner closing"))}}})
					case "cancel-subscribe":
						req, err = rpc.Recv()
						if err != nil {
							return err
						}
						require.Equal(t, id, req.GetCloseSubscription().GetSubscriptionId())
					}
					return nil
				}).Build()
				client, _ := remoteClientForTest(t)
				stream, err := CreateEventStream(t.Context(), &EventStreamOptions{Assignment: &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", Term: 1}}}, client)
				if scenario == "invalid-handshake" {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				defer stream.Close()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if scenario == "cancel-subscribe" {
					go func() { <-entered; cancel() }()
				}
				_, err = stream.Subscribe(ctx, "p_1v0", func(qviews.ReplicaSnapshot) {})
				require.Error(t, err)
				if scenario == "cancel-subscribe" {
					require.ErrorIs(t, err, context.Canceled)
				}
				if scenario == "subscription-error" {
					require.True(t, status.AsStreamingError(err).IsOnShutdown())
				}
			})
		})
	}
}
