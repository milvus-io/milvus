package syncer

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestDefaultViewSyncClientRoutesQueryNodeAndStreamingNode(t *testing.T) {
	queryClient := &fakeQueryNodeViewSyncClient{
		nodes:      map[int64]*qnmanager.NodeInfo{1: {ServerID: 1, Address: "worker"}},
		viewClient: &capturingViewSyncServiceClient{},
	}
	streamingClient := &fakeStreamingNodeViewSyncClient{
		viewClient: &capturingViewSyncServiceClient{},
	}

	workers := newSyncWorkers(t, queryClient)
	workers.BeginSessions(1, map[int64]*nodeview.Session{1: {ServerID: 1, Worker: true, Address: "worker"}})
	workers.FinishSessions()
	client := NewDefaultViewSyncClient(workers, queryClient, streamingClient)
	defer client.Close()

	assert.False(t, client.IsNodeLost(qviews.StreamingNode{PChannel: "p0"}))
	assert.False(t, client.IsNodeLost(qviews.StreamingNode{PChannel: "missing"}))
	assert.False(t, client.IsNodeLost(qviews.NewQueryNode(1)))

	stream, err := client.OpenSyncStream(t.Context(), qviews.NewQueryNode(1))
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())
	queryNodeID, ok := contextutil.GetPickServerID(queryClient.viewClient.queryCtx)
	require.True(t, ok)
	assert.Equal(t, int64(1), queryNodeID)

	_, err = client.OpenSyncStream(context.Background(), qviews.StreamingNode{PChannel: "p0"})
	require.NoError(t, err)
	assert.Equal(t, "p0", streamingClient.pchannel)
}

func TestDefaultViewSyncClientForwardsNodeChangedNotifier(t *testing.T) {
	queryClient := &fakeQueryNodeViewSyncClient{}
	workers := newSyncWorkers(t, queryClient)
	client := NewDefaultViewSyncClient(workers, queryClient, nil)
	defer client.Close()
	changes := client.NodeChanges()
	workers.BeginSessions(1, nil)
	workers.FinishSessions()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, changes.Wait(ctx))
	assert.True(t, client.IsNodeLost(qviews.NewQueryNode(1)))
	assert.False(t, client.IsNodeLost(qviews.StreamingNode{PChannel: "missing"}))
}

func TestDefaultViewSyncClientCloseDoesNotCloseManagerClients(t *testing.T) {
	queryClient := &fakeQueryNodeViewSyncClient{}
	client := NewDefaultViewSyncClient(newSyncWorkers(t, queryClient), queryClient, nil)

	client.Close()

	assert.False(t, queryClient.closed)
}

type fakeQueryNodeViewSyncClient struct {
	nodes      map[int64]*qnmanager.NodeInfo
	viewClient *capturingViewSyncServiceClient
	closed     bool
}

func (c *fakeQueryNodeViewSyncClient) RegisterNodeChangedNotifier(notifier func()) {
	panic("ViewSync must only listen to QC publications")
}

func (c *fakeQueryNodeViewSyncClient) GetAllQueryNodes(ctx context.Context) (map[int64]*qnmanager.NodeInfo, error) {
	return c.nodes, nil
}

func (c *fakeQueryNodeViewSyncClient) CreateViewSyncClient(ctx context.Context, queryNodeID int64) (viewpb.ViewSyncServiceClient, error) {
	return &routedTestViewSyncServiceClient{serverID: queryNodeID, client: c.viewClient}, nil
}

func (c *fakeQueryNodeViewSyncClient) Close() {
	c.closed = true
}

type fakeStreamingNodeViewSyncClient struct {
	viewClient *capturingViewSyncServiceClient
	pchannel   string
}

func (c *fakeStreamingNodeViewSyncClient) SyncQueryView(ctx context.Context, pchannel string) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	c.pchannel = pchannel
	return c.viewClient.SyncQueryView(ctx)
}

type routedTestViewSyncServiceClient struct {
	serverID int64
	client   *capturingViewSyncServiceClient
}

func (c *routedTestViewSyncServiceClient) SyncQueryView(ctx context.Context, opts ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	return c.client.SyncQueryView(contextutil.WithPickServerID(ctx, c.serverID), opts...)
}

type capturingViewSyncServiceClient struct {
	queryCtx context.Context
	dataCtx  context.Context
}

func (c *capturingViewSyncServiceClient) SyncQueryView(ctx context.Context, opts ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	c.queryCtx = ctx
	return newMockStream(ctx), nil
}

func (c *fakeQueryNodeViewSyncClient) RegisterQueryNodeListener(_ context.Context, listener func(int64, *qnmanager.NodeInfo)) (func(), error) {
	for id, node := range c.nodes {
		listener(id, node)
	}
	return func() {}, nil
}

func TestWorkerSyncDiscoveryErrorKeepsPending(t *testing.T) {
	manager := &fakeQueryNodeViewSyncClient{}
	defer mockey.Mock((*fakeQueryNodeViewSyncClient).GetAllQueryNodes).Return(nil, context.DeadlineExceeded).Build().UnPatch()
	defer mockey.Mock((*fakeQueryNodeViewSyncClient).CreateViewSyncClient).Return(nil, context.DeadlineExceeded).Build().UnPatch()
	client := NewDefaultViewSyncClient(newSyncWorkers(t, manager), manager, nil)
	s := NewReliableSyncer(client, nil, nil).(*reliableSyncer)
	defer s.Close()
	sv := newTestSyncView(1, 1, nil, nil)
	closed, drained := s.syncViewsToNode(t.Context(), sv.View.WorkNode().Key(), []SyncView{sv})
	require.False(t, closed)
	require.Empty(t, drained, "temporary discovery errors cannot discard pending views")
}

type syncGroups struct{}

func (*syncGroups) RegisterResourceGroupListener(func(map[string][]int64, map[int64]bool)) func() {
	panic("patch with mockey")
}

func newSyncWorkers(t *testing.T, nodes *fakeQueryNodeViewSyncClient) *nodeview.QueryNodePublisher {
	t.Helper()
	defer mockey.Mock((*syncGroups).RegisterResourceGroupListener).Return(func() {}).Build().UnPatch()
	workers, err := nodeview.NewQueryNodePublisher(t.Context(), nodes, &syncGroups{})
	require.NoError(t, err)
	t.Cleanup(workers.Close)
	return workers
}
