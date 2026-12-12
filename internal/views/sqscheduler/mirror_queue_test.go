package sqscheduler

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMirrorQueueBudget(t *testing.T) {
	setExecutionSlots(t, "1")
	cfg := &paramtable.Get().QueryNodeCfg
	temporaryConfig(t, &cfg.MaxQueueWaitRatio, "0.15")
	temporaryConfig(t, &cfg.MaxQueueWait, "2s")
	s := NewSQScheduler(728, metrics.QueryNodeSQScheduler)
	defer s.Close()
	gate, entered := make(chan struct{}), make(chan int, 1)
	defer close(gate)
	launchRead(s, blockingRead(t.Context(), "query", 1, entered, gate))
	receive(t, entered)

	// A zero-width scan has no pending work even with an expired hint.
	expired := contextutil.WithQueryQueueDeadline(t.Context(), time.Now().Add(-time.Second))
	require.NoError(t, s.enqueue(newStageRequest(expired, "search", 0)))

	// Exercise the real transport and scheduler with the only scan slot occupied.
	queue := func(ctx context.Context) error {
		return s.enqueue(blockingRead(ctx, "search", 1, make(chan int, 1), closedGate()))
	}
	listener := bufconn.Listen(1024 * 1024)
	defer listener.Close()
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(
		interceptor.NewServiceUnaryServerInterceptor(),
		func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			return nil, queue(ctx)
		},
	))
	viewpb.RegisterViewQueryServiceServer(server, &viewpb.UnimplementedViewQueryServiceServer{})
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///mirror-queue", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	defer conn.Close()
	client := viewpb.NewViewQueryServiceClient(conn)
	for _, mode := range []string{"primary", "remote mirror", "local mirror"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			worker := ctx
			if mode != "primary" {
				worker = contextutil.WithQueryQueueDeadline(context.WithoutCancel(ctx), deadline)
			}
			start := time.Now()
			var err error
			if mode == "local mirror" {
				err = queue(worker)
			} else {
				_, err = client.SearchOnView(worker, &viewpb.SearchOnViewRequest{})
				err = viewerror.ConvertViewError("SearchOnView", err)
			}
			wait := time.Since(start)
			t.Logf("initial queue refusal after %v: %v", wait, err)
			require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
			require.NoError(t, ctx.Err())
			require.GreaterOrEqual(t, wait, 100*time.Millisecond)
			require.Less(t, wait, 750*time.Millisecond)
		})
	}
}
