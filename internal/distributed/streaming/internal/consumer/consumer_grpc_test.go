package consumer_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	resumable "github.com/milvus-io/milvus/internal/distributed/streaming/internal/consumer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/consumer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/service"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type failedScanWAL struct {
	wal.WAL
	readErr error
	scanErr error
}

func (w *failedScanWAL) WALName() message.WALName { return message.WALNameTest }
func (w *failedScanWAL) Channel() types.PChannelInfo {
	return types.PChannelInfo{Name: "p", Term: 1}
}

func (w *failedScanWAL) Read(context.Context, wal.ReadOption) (wal.Scanner, error) {
	if w.readErr != nil {
		return nil, w.readErr
	}
	ch := make(chan message.ImmutableMessage)
	close(ch)
	s := &finishedScanner{ScannerHelper: helper.NewScannerHelper("failed"), ch: ch, channel: w.Channel()}
	s.Finish(w.scanErr)
	return s, nil
}

type finishedScanner struct {
	*helper.ScannerHelper
	ch      <-chan message.ImmutableMessage
	channel types.PChannelInfo
}

func (s *finishedScanner) Chan() <-chan message.ImmutableMessage { return s.ch }
func (s *finishedScanner) Channel() types.PChannelInfo           { return s.channel }

func TestResumableConsumerGRPCUnrecoverable(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	manager, err := walmanager.OpenManager()
	require.NoError(t, err)
	t.Cleanup(manager.Close)

	for _, tc := range []struct {
		name string
		wal  *failedScanWAL
	}{
		{"chunk", &failedScanWAL{scanErr: message.ErrCorruptedChunk}},
		{"frame", &failedScanWAL{scanErr: message.ErrCorruptedFrame}},
		{"creation", &failedScanWAL{readErr: status.NewUnrecoverableError("cannot open scanner")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Inject only the WAL. Both handshakes and the final status travel
			// through the production service and streaming interceptors.
			lookup := mockey.Mock(mockey.GetMethod(manager, "GetAvailableWAL")).Return(tc.wal, nil).Build()
			t.Cleanup(func() { lookup.UnPatch() })
			listener := bufconn.Listen(1 << 20)
			server := grpc.NewServer(
				grpc.UnaryInterceptor(interceptor.NewStreamingServiceUnaryServerInterceptor()),
				grpc.StreamInterceptor(interceptor.NewStreamingServiceStreamServerInterceptor()),
			)
			streamingpb.RegisterStreamingNodeHandlerServiceServer(server, service.NewHandlerService(manager))
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient("passthrough:///consume",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
				grpc.WithStreamInterceptor(interceptor.NewStreamingServiceStreamClientInterceptor()),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			client := streamingpb.NewStreamingNodeHandlerServiceClient(conn)

			attempts := 0
			var created bool
			rc := resumable.NewResumableConsumer(func(ctx context.Context, opts *handler.ConsumerOptions) (consumer.Consumer, error) {
				attempts++
				if attempts > 1 {
					return nil, handler.ErrClientClosed
				}
				c, err := consumer.CreateConsumer(ctx, &consumer.ConsumerOptions{
					Assignment: &types.PChannelInfoAssigned{Channel: tc.wal.Channel()},
					VChannel:   opts.VChannel, DeliverPolicy: opts.DeliverPolicy, MessageHandler: opts.MessageHandler,
				}, client)
				created = err == nil
				return c, err
			}, &resumable.ConsumerOptions{
				PChannel: "p", VChannel: "p_1v0", DeliverPolicy: options.DeliverPolicyAll(),
				MessageHandler: make(adaptor.ChanMessageHandler, 1),
			})
			defer rc.Close()
			select {
			case <-rc.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("consumer did not stop on unrecoverable gRPC status")
			}
			require.Equal(t, 1, attempts)
			require.Equal(t, tc.wal.readErr == nil, created)
			require.ErrorAs(t, rc.Error(), new(*status.StreamingClientStatus))
			st := status.AsStreamingError(rc.Error())
			require.True(t, st.IsUnrecoverable())
			if tc.wal.scanErr != nil {
				require.Contains(t, st.Cause, tc.wal.scanErr.Error())
			}
		})
	}
}
