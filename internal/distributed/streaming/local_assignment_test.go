package streaming

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStandbyCloseCancelsLocalAssignments(t *testing.T) {
	pending := syncutil.NewFuture[balancer.Balancer]()
	entered := make(chan struct{}, 2)
	exited := make(chan struct{}, 2)
	defer mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		entered <- struct{}{}
		defer func() { exited <- struct{}{} }()
		return pending.GetWithContext(ctx)
	}).Build().UnPatch()

	cli, _ := kvfactory.GetEtcdAndPath()
	w := newWALAccesser(cli, WithLocalAssignmentWatcher())
	resolved := make(chan error, 1)
	go func() {
		_, err := w.ResolvePChannelInfo(context.Background(), "p_1v0")
		resolved <- err
	}()

	// Both the eager handler resolver and the synchronous lookup must be
	// waiting for activation before shutdown starts.
	timeout := time.After(5 * time.Second)
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-timeout:
			t.Fatal("standby assignment discovery did not start or stop")
		}
	}
	wait(entered)
	wait(entered)
	closed := make(chan struct{})
	go func() {
		w.Close()
		close(closed)
	}()
	wait(closed)
	wait(exited)
	wait(exited)
	require.ErrorIs(t, <-resolved, context.Canceled)
}

type localBalancer struct{ balancer.Balancer }

func (*schemaEndpoint) ValidateAnalyzer(context.Context, *streamingpb.StreamingNodeValidateAnalyzerRequest) (*streamingpb.StreamingNodeValidateAnalyzerResponse, error) {
	return &streamingpb.StreamingNodeValidateAnalyzerResponse{Status: merr.Success(), ResourceIds: []int64{42}}, nil
}

func TestLocalAssignmentWithoutSessionAdvertisement(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	streamingpb.RegisterStreamingNodeHandlerServiceServer(server, &schemaEndpoint{name: "legacy"})
	go server.Serve(listener)
	defer server.Stop()

	writerReady := make(chan struct{})
	node := types.StreamingNodeInfo{ServerID: 1, Address: listener.Addr().String()}
	ch := types.PChannelInfo{Name: "p", Term: 7, WALReplicaID: 12, AccessMode: types.AccessModeRW}
	param := balancer.WatchChannelAssignmentsCallbackParam{
		Version:   typeutil.VersionInt64Pair{Global: 1, Local: 1},
		Relations: []types.PChannelInfoAssigned{{Node: node, Channel: ch}},
	}
	defer mockey.Mock((*localBalancer).GetLatestChannelAssignment).Return(&param, nil).Build().UnPatch()
	defer mockey.Mock((*localBalancer).GetAllStreamingNodes).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{
		node.ServerID: {StreamingNodeInfo: node},
	}, nil).Build().UnPatch()
	defer mockey.Mock((*localBalancer).WatchChannelAssignments).To(func(_ *localBalancer, ctx context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
		if err := cb(balancer.WatchChannelAssignmentsCallbackParam{Version: typeutil.VersionInt64Pair{Global: 1}}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-writerReady:
		}
		if err := cb(param); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}).Build().UnPatch()
	defer mockey.Mock(balance.GetWithContext).Return(&localBalancer{}, nil).Build().UnPatch()

	cli, _ := kvfactory.GetEtcdAndPath()
	w := newWALAccesser(cli, WithLocalAssignmentWatcher())
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Validation must work before the first writer has been confirmed.
	validation, err := w.AnalyzerClient().ValidateAnalyzer(ctx, &streamingpb.StreamingNodeValidateAnalyzerRequest{})
	require.NoError(t, err)
	require.Equal(t, []int64{42}, validation.GetResourceIds())

	close(writerReady)
	info, err := w.ResolvePChannelInfo(ctx, "p_1v0")
	require.NoError(t, err)
	require.Equal(t, ch, info)
	resp, err := w.handlerClient.GetCollectionSchema(ctx, &streamingpb.StreamingNodeGetCollectionSchemaRequest{
		Vchannel: "p_1v0", Selector: &streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite{CurrentWrite: true},
	})
	require.NoError(t, err)
	require.Equal(t, "legacy", resp.Schema.Name)
}
