package handler

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/assignment"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	serviceresolver "github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testTarget(source *types.PChannelInfoAssigned) *queryclient.WALTarget {
	return &queryclient.WALTarget{StreamingNode: qviews.StreamingNode{PChannel: "p0"}, Source: source}
}

func testSN(owner *handlerClientImpl) *queryclient.SNClient {
	return queryclient.NewSNClient(owner.QueryViewClient(), nil)
}

func TestHandlerClientGetQueryPlanRoutesByShardPChannel(t *testing.T) {
	shardID := qviews.ShardID{
		ReplicaID: 1,
		VChannel:  funcutil.GetVirtualChannel("p0", 100, 0),
	}
	planReq := &viewpb.GetQueryPlanRequest{Vchannel: shardID.VChannel}
	planResp := &viewpb.GetQueryPlanResponse{Groups: []*viewpb.QueryPlanGroup{{Routes: []*viewpb.ReplicaRoute{{ReplicaId: shardID.ReplicaID}}}}}
	queryPlanService := &fakeQueryPlanServiceClient{
		getQueryPlan: func(ctx context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(101), serverID)
			pchannel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, types.PChannelInfo{
				Name:       "p0",
				Term:       1,
				AccessMode: types.AccessModeRW,
			}, pchannel)
			require.Same(t, planReq, req)
			return planResp, nil
		},
	}
	client := newTestHandlerClient(queryPlanService, nil, nil)

	resp, err := client.QueryViewClient().GetQueryPlan(context.Background(), *client.watcher.Get(t.Context(), "p0"), planReq)

	require.NoError(t, err)
	require.Same(t, planResp, resp)
}

func TestQueryPlanExecutionKeepsMVCCSourceAcrossAssignmentChange(t *testing.T) {
	shard := qviews.ShardID{VChannel: "p0_100v0"}
	source := types.PChannelInfoAssigned{
		Channel: types.PChannelInfo{Name: "p0", Term: 7, AccessMode: types.AccessModeRW, WALReplicaID: 5},
		Node:    types.StreamingNodeInfo{ServerID: 101},
	}
	planService := &fakeQueryPlanServiceClient{
		getQueryPlan: func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			return &viewpb.GetQueryPlanResponse{}, nil
		},
	}
	viewService := &fakeViewQueryServiceClient{
		searchOnView: func(ctx context.Context, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			if serverID == 102 {
				return nil, viewerror.NewNotPrimaryError("replacement is not ready")
			}
			require.EqualValues(t, 101, serverID)
			channel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 5, channel.WALReplicaID)
			require.Zero(t, channel.Term)
			require.True(t, contextutil.IsFailFastPick(ctx))
			return nil, viewerror.NewViewInvalidated("replica retired")
		},
	}
	client := newTestHandlerClient(planService, viewService, nil)
	client.watcher = fakeAssignmentWatcher{assignment: &source}
	var selected *types.PChannelInfoAssigned
	_, selected, err := testSN(client).GetQueryPlan(t.Context(), shard.VChannel,
		&viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}}, queryclient.PlanOptions{})
	require.NoError(t, err)
	require.Equal(t, source.Node, selected.Node)
	require.Equal(t, types.AccessModeRW, selected.Channel.AccessMode)
	require.Equal(t, source.Channel.Term, selected.Channel.Term)
	ctx := t.Context()
	_, err = testSN(client).SearchOnView(ctx, testTarget(selected), &viewpb.SearchOnViewRequest{})
	require.Equal(t, "replica retired", viewerror.AsViewError(err).Cause)
	source.Node.ServerID = 102
	source.Channel.WALReplicaID = 6
	_, err = testSN(client).SearchOnView(ctx, testTarget(selected), &viewpb.SearchOnViewRequest{})
	require.Equal(t, "WAL replica removed after query planning", viewerror.AsViewError(err).Cause)
}

func TestReadHitsOnViewRequiresOriginalWorker(t *testing.T) {
	original := types.PChannelInfoAssigned{
		Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 5},
		Node:    types.StreamingNodeInfo{ServerID: 101},
	}
	current := original
	client := newTestHandlerClient(nil, &fakeViewQueryServiceClient{}, nil)
	client.watcher = fakeAssignmentWatcher{assignment: &current}
	checkInvalid := func(source *types.PChannelInfoAssigned) {
		t.Helper()
		result, err := testSN(client).ReadHitsOnView(t.Context(), testTarget(source), &viewpb.ReadHitsOnViewRequest{})
		require.Nil(t, result)
		require.Error(t, err)
		require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	}
	checkInvalid(nil)

	current.Node.ServerID++
	checkInvalid(&original)
	current = original
	current.Channel.WALReplicaID++
	checkInvalid(&original)
}

func TestReadHitsOnViewRoutesToActualExecutingWALReplica(t *testing.T) {
	routes := queryTestRoutes()
	var executedNode int64
	var readNode int64
	var readChannel types.PChannelInfo
	svc := &fakeViewQueryServiceClient{
		searchOnView: func(ctx context.Context, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			id, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			if id == routes[0].Node.ServerID {
				return nil, viewerror.NewNotPrimaryError("writer unavailable for search")
			}
			executedNode = id
			return &viewpb.SearchOnViewResponse{}, nil
		},
		readHitsOnView: func(ctx context.Context, _ *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
			id, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.True(t, contextutil.IsFailFastPick(ctx))
			ch, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			readNode = id
			readChannel = ch
			return &viewpb.ReadHitsOnViewResponse{}, nil
		},
	}
	owner := newTestHandlerClient(nil, svc, nil)
	owner.watcher = fakeAssignmentWatcher{assignment: &routes[0], replicas: routes}
	client := testSN(owner)

	target := testTarget(&routes[0])
	_, err := client.SearchOnView(t.Context(), target, &viewpb.SearchOnViewRequest{})
	executed := target.Executed
	require.NoError(t, err)
	require.NotNil(t, executed)
	require.Equal(t, executedNode, executed.Node.ServerID)
	require.NotEqual(t, routes[0].Node.ServerID, executed.Node.ServerID)
	require.Zero(t, executed.Channel.Term)

	readCtx := t.Context()
	_, err = client.ReadHitsOnView(readCtx, testTarget(executed), &viewpb.ReadHitsOnViewRequest{})
	require.NoError(t, err)
	require.Equal(t, executed.Node.ServerID, readNode)
	require.Equal(t, executed.Channel, readChannel)

	_, err = client.ReadHitsOnView(readCtx, &queryclient.WALTarget{StreamingNode: qviews.StreamingNode{PChannel: "p1"}, Source: executed}, &viewpb.ReadHitsOnViewRequest{})
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())

	canceled, cancel := context.WithCancel(readCtx)
	cancel()
	_, err = client.ReadHitsOnView(canceled, testTarget(executed), &viewpb.ReadHitsOnViewRequest{})
	require.ErrorIs(t, err, context.Canceled)

	owner.lifetime.SetState(typeutil.LifetimeStateStopped)
	_, err = client.ReadHitsOnView(readCtx, testTarget(executed), &viewpb.ReadHitsOnViewRequest{})
	require.ErrorIs(t, err, ErrClientClosed)
}

func TestHandlerClientViewQueryRoutesByStreamingWorkNode(t *testing.T) {
	searchReq := &viewpb.SearchOnViewRequest{}
	searchResp := &viewpb.SearchOnViewResponse{}
	viewQueryService := &fakeViewQueryServiceClient{
		searchOnView: func(ctx context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(101), serverID)
			pchannel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, types.PChannelInfo{
				Name:       "p0",
				Term:       1,
				AccessMode: types.AccessModeRW,
			}, pchannel)
			require.Same(t, searchReq, req)
			return searchResp, nil
		},
	}
	client := newTestHandlerClient(nil, viewQueryService, nil)

	resp, err := client.QueryViewClient().SearchOnView(context.Background(), *client.watcher.Get(t.Context(), "p0"), searchReq)

	require.NoError(t, err)
	require.Same(t, searchResp, resp)
}

func TestHandlerClientSearchOnViewStreamRoutesByStreamingWorkNode(t *testing.T) {
	searchReq := &viewpb.SearchOnViewRequest{}
	clientStream := &fakeSearchOnViewClientStream{}
	viewQueryService := &fakeViewQueryServiceClient{
		searchOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(101), serverID)
			pchannel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, types.PChannelInfo{
				Name:       "p0",
				Term:       1,
				AccessMode: types.AccessModeRW,
			}, pchannel)
			clientStream.ctx = ctx
			return clientStream, nil
		},
	}
	client := newTestHandlerClient(nil, viewQueryService, nil)

	stream, err := client.QueryViewClient().SearchOnViewStream(context.Background(), *client.watcher.Get(t.Context(), "p0"), searchReq)

	require.NoError(t, err)
	require.Same(t, searchReq, clientStream.sent.GetRequest())
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, clientStream.closeCalls)
}

func TestHandlerClientQueryOnViewStreamRoutesByStreamingWorkNode(t *testing.T) {
	queryReq := &viewpb.QueryOnViewRequest{}
	clientStream := &fakeQueryOnViewClientStream{}
	viewQueryService := &fakeViewQueryServiceClient{
		queryOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(101), serverID)
			pchannel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, types.PChannelInfo{
				Name:       "p0",
				Term:       1,
				AccessMode: types.AccessModeRW,
			}, pchannel)
			clientStream.ctx = ctx
			return clientStream, nil
		},
	}
	client := newTestHandlerClient(nil, viewQueryService, nil)

	stream, err := client.QueryViewClient().QueryOnViewStream(context.Background(), *client.watcher.Get(t.Context(), "p0"), queryReq)

	require.NoError(t, err)
	require.Same(t, queryReq, clientStream.sent.GetRequest())
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, clientStream.closeCalls)
}

func TestHandlerClientPreservesViewQueryRPCError(t *testing.T) {
	viewErr := viewerror.NewViewNotFound("missing view")
	viewQueryService := &fakeViewQueryServiceClient{
		searchOnView: func(context.Context, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
			return nil, viewerror.ConvertViewError(viewpb.ViewQueryService_SearchOnView_FullMethodName, viewerror.NewGRPCStatusFromViewError(viewErr).Err())
		},
	}
	client := newTestHandlerClient(nil, viewQueryService, nil)

	_, err := client.QueryViewClient().SearchOnView(context.Background(), *client.watcher.Get(t.Context(), "p0"), &viewpb.SearchOnViewRequest{})

	require.Error(t, err)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
}

func TestHandlerClientViewSyncRoutesByPChannelAssignment(t *testing.T) {
	mockey.PatchConvey("view sync uses its current pchannel assignment", t, func() {
		service := &syncViewRPC{}
		mockey.Mock((*syncViewRPC).SyncQueryView).To(func(_ *syncViewRPC, ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
			serverID, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, int64(101), serverID)
			pchannel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, types.PChannelInfo{Name: "p0", Term: 1, AccessMode: types.AccessModeRW}, pchannel)
			return &syncViewStream{}, nil
		}).Build()
		client := newTestHandlerClient(nil, nil, service)
		_, err := client.QueryViewSyncClient().SyncQueryView(t.Context(), "p0")
		require.NoError(t, err)
	})
}

func newTestHandlerClient(queryPlanService viewpb.QueryPlanServiceClient, viewQueryService viewpb.ViewQueryServiceClient, viewSyncService viewpb.ViewSyncServiceClient) *handlerClientImpl {
	client := &handlerClientImpl{
		lifetime: typeutil.NewLifetime(),
		watcher: fakeAssignmentWatcher{
			assignment: &types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: "p0", Term: 1, AccessMode: types.AccessModeRW},
				Node:    types.StreamingNodeInfo{ServerID: 101, Address: "localhost"},
			},
		},
	}
	client.queryViewClient = &queryViewClient{
		owner:            client,
		queryPlanService: fakeLazyService[viewpb.QueryPlanServiceClient]{service: queryPlanService},
		viewQueryService: fakeLazyService[viewpb.ViewQueryServiceClient]{service: viewQueryService},
	}
	client.queryViewSyncClient = &queryViewSyncClient{
		owner:           client,
		viewSyncService: fakeLazyService[viewpb.ViewSyncServiceClient]{service: viewSyncService},
	}
	return client
}

type fakeAssignmentWatcher struct {
	replicas   []types.PChannelInfoAssigned
	assignment *types.PChannelInfoAssigned
}

func (w fakeAssignmentWatcher) Get(context.Context, string) *types.PChannelInfoAssigned {
	return w.assignment
}

func (w fakeAssignmentWatcher) Replicas(string) ([]types.PChannelInfoAssigned, <-chan struct{}) {
	if w.replicas != nil {
		return append([]types.PChannelInfoAssigned(nil), w.replicas...), nil
	}
	if w.assignment == nil {
		return nil, nil
	}
	return []types.PChannelInfoAssigned{*w.assignment}, nil
}

func (w fakeAssignmentWatcher) Watch(context.Context, string, *types.PChannelInfoAssigned) error {
	return context.Canceled
}

func (w fakeAssignmentWatcher) Close() {}

type fakeLazyService[T any] struct {
	service T
}

func (s fakeLazyService[T]) GetConn(context.Context) (*grpc.ClientConn, error) {
	return nil, nil
}

func (s fakeLazyService[T]) GetService(context.Context) (T, error) {
	return s.service, nil
}

func (s fakeLazyService[T]) Close() {}

type fakeQueryPlanServiceClient struct {
	getQueryPlan     func(context.Context, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
	getMVCCTimestamp func(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error)
}

func (c *fakeQueryPlanServiceClient) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest, _ ...grpc.CallOption) (*viewpb.GetQueryPlanResponse, error) {
	return c.getQueryPlan(ctx, req)
}

func (c *fakeQueryPlanServiceClient) GetMVCCTimestamp(ctx context.Context, req *viewpb.GetMVCCTimestampRequest, _ ...grpc.CallOption) (*viewpb.GetMVCCTimestampResponse, error) {
	return c.getMVCCTimestamp(ctx, req)
}

type fakeViewQueryServiceClient struct {
	viewpb.ViewQueryServiceClient // Retain the unused Requery RPC contract.
	readHitsOnView                func(context.Context, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
	searchOnView                  func(context.Context, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	searchOnViewStream            func(context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error)
	queryOnView                   func(context.Context, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	queryOnViewStream             func(context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error)
}

func (c *fakeViewQueryServiceClient) ReadHitsOnView(ctx context.Context, req *viewpb.ReadHitsOnViewRequest, _ ...grpc.CallOption) (*viewpb.ReadHitsOnViewResponse, error) {
	return c.readHitsOnView(ctx, req)
}

func (c *fakeViewQueryServiceClient) SearchOnView(ctx context.Context, req *viewpb.SearchOnViewRequest, _ ...grpc.CallOption) (*viewpb.SearchOnViewResponse, error) {
	return c.searchOnView(ctx, req)
}

func (c *fakeViewQueryServiceClient) SearchOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
	return c.searchOnViewStream(ctx)
}

func (c *fakeViewQueryServiceClient) QueryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest, _ ...grpc.CallOption) (*viewpb.QueryOnViewResponse, error) {
	return c.queryOnView(ctx, req)
}

func (c *fakeViewQueryServiceClient) QueryOnViewStream(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
	return c.queryOnViewStream(ctx)
}

type fakeSearchOnViewClientStream struct {
	ctx        context.Context
	sent       *viewpb.SearchOnViewStreamRequest
	closeCalls int
}

func (s *fakeSearchOnViewClientStream) Send(request *viewpb.SearchOnViewStreamRequest) error {
	s.sent = request
	return nil
}

func (*fakeSearchOnViewClientStream) Recv() (*viewpb.SearchOnViewStreamResponse, error) {
	return nil, io.EOF
}

func (*fakeSearchOnViewClientStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (*fakeSearchOnViewClientStream) Trailer() metadata.MD {
	return nil
}

func (s *fakeSearchOnViewClientStream) CloseSend() error {
	s.closeCalls++
	return nil
}

func (s *fakeSearchOnViewClientStream) Context() context.Context {
	return s.ctx
}

func (*fakeSearchOnViewClientStream) SendMsg(interface{}) error {
	return nil
}

func (*fakeSearchOnViewClientStream) RecvMsg(interface{}) error {
	return io.EOF
}

type fakeQueryOnViewClientStream struct {
	ctx        context.Context
	sent       *viewpb.QueryOnViewStreamRequest
	closeCalls int
}

func (s *fakeQueryOnViewClientStream) Send(request *viewpb.QueryOnViewStreamRequest) error {
	s.sent = request
	return nil
}

func (*fakeQueryOnViewClientStream) Recv() (*viewpb.QueryOnViewStreamResponse, error) {
	return nil, io.EOF
}

func (*fakeQueryOnViewClientStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (*fakeQueryOnViewClientStream) Trailer() metadata.MD {
	return nil
}

func (s *fakeQueryOnViewClientStream) CloseSend() error {
	s.closeCalls++
	return nil
}

func (s *fakeQueryOnViewClientStream) Context() context.Context {
	return s.ctx
}

func (*fakeQueryOnViewClientStream) SendMsg(interface{}) error {
	return nil
}

func (*fakeQueryOnViewClientStream) RecvMsg(interface{}) error {
	return io.EOF
}

type fakeViewSyncServiceClient struct {
	syncQueryView func(context.Context) (viewpb.ViewSyncService_SyncQueryViewClient, error)
}

func (c *fakeViewSyncServiceClient) SyncQueryView(ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	return c.syncQueryView(ctx)
}

type noopViewSyncClientStream struct {
	ctx context.Context
}

func (s *noopViewSyncClientStream) Send(*viewpb.SyncRequest) error {
	return nil
}

func (s *noopViewSyncClientStream) Recv() (*viewpb.SyncResponse, error) {
	return nil, io.EOF
}

func (s *noopViewSyncClientStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (s *noopViewSyncClientStream) Trailer() metadata.MD {
	return nil
}

func (s *noopViewSyncClientStream) CloseSend() error {
	return nil
}

func (s *noopViewSyncClientStream) Context() context.Context {
	return s.ctx
}

func (s *noopViewSyncClientStream) SendMsg(interface{}) error {
	return nil
}

func (s *noopViewSyncClientStream) RecvMsg(interface{}) error {
	return io.EOF
}

func decodeOutgoingQueryViewPChannel(ctx context.Context) (types.PChannelInfo, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	return worknodehandler.DecodeQueryViewPChannelFromIncomingContext(metadata.NewIncomingContext(ctx, md))
}

func queryTestRoutes() []types.PChannelInfoAssigned {
	return []types.PChannelInfoAssigned{
		{Node: types.StreamingNodeInfo{ServerID: 1}, Channel: types.PChannelInfo{Name: "p0", Term: 9, AccessMode: types.AccessModeRW, WALReplicaID: 11}},
		{Node: types.StreamingNodeInfo{ServerID: 2}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 12}},
		{Node: types.StreamingNodeInfo{ServerID: 3}, Channel: types.PChannelInfo{Name: "p0", AccessMode: types.AccessModeRO, WALReplicaID: 13}},
	}
}

func TestQueryWALReplicaRouting(t *testing.T) {
	routes := queryTestRoutes()
	svc := &fakeQueryPlanServiceClient{}
	execution := &fakeViewQueryServiceClient{}
	owner := newTestHandlerClient(svc, execution, nil)
	owner.watcher = fakeAssignmentWatcher{assignment: &routes[0], replicas: routes}
	client := testSN(owner)
	ctx := t.Context()
	shard := qviews.ShardID{VChannel: "p0_100v0"}
	calls := map[int64]int{}
	inspect := func(ctx context.Context, strong bool) {
		id, ok := contextutil.GetPickServerID(ctx)
		require.True(t, ok)
		route, err := decodeOutgoingQueryViewPChannel(ctx)
		require.NoError(t, err)
		require.Equal(t, id+10, route.WALReplicaID)
		if strong {
			require.EqualValues(t, 1, id)
			require.EqualValues(t, 9, route.Term)
		} else {
			require.True(t, contextutil.IsFailFastPick(ctx))
			require.Zero(t, route.Term)
			calls[id]++
		}
	}
	svc.getMVCCTimestamp = func(ctx context.Context, _ *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
		inspect(ctx, true)
		return &viewpb.GetMVCCTimestampResponse{}, nil
	}
	svc.getQueryPlan = func(ctx context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		level, ok := req.GetMvcc().(*viewpb.GetQueryPlanRequest_ConsistencyLevel)
		inspect(ctx, ok && level.ConsistencyLevel == commonpb.ConsistencyLevel_Strong)
		return &viewpb.GetQueryPlanResponse{}, nil
	}
	_, err := client.GetMVCCTimestamp(ctx, shard, &viewpb.GetMVCCTimestampRequest{})
	require.NoError(t, err)
	req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
	plan := func(prev *types.PChannelInfoAssigned) *types.PChannelInfoAssigned {
		var selected *types.PChannelInfoAssigned
		_, selected, err := client.GetQueryPlan(ctx, shard.VChannel, req, queryclient.PlanOptions{PreviousReplica: prev})
		require.NoError(t, err)
		return selected
	}
	writer := plan(nil)
	require.EqualValues(t, 9, writer.Channel.Term)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	for range 30 {
		plan(nil)
	}
	require.Equal(t, map[int64]int{1: 10, 2: 10, 3: 10}, calls)
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 50}
	require.NotEqualValues(t, 1, plan(writer).Node.ServerID)
	clear(calls)
	owner.availability = balancer.NewNodeAvailability()
	unavailable := []int64{1}
	defer mockey.Mock((*balancer.NodeAvailability).Snapshot).To(func(*balancer.NodeAvailability) ([]int64, <-chan struct{}) { return unavailable, nil }).Build().UnPatch()
	req.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{}}
	var reader *types.PChannelInfoAssigned
	for range 8 {
		reader = plan(nil)
	}
	require.Equal(t, map[int64]int{2: 4, 3: 4}, calls)
	unavailable = []int64{1, 2, 3}
	clear(calls)
	for range 3 {
		plan(nil)
	}
	require.Equal(t, map[int64]int{1: 1, 2: 1, 3: 1}, calls)
	execution.searchOnView = func(ctx context.Context, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		inspect(ctx, false)
		return &viewpb.SearchOnViewResponse{}, nil
	}
	run := func(source *types.PChannelInfoAssigned) error {
		_, err := client.SearchOnView(ctx, testTarget(source), &viewpb.SearchOnViewRequest{})
		return err
	}
	clear(calls)
	require.True(t, viewerror.AsViewError(run(reader)).IsOnShutdown())
	unavailable = nil
	require.NoError(t, run(reader))
	routes[0].Channel.AccessMode = types.AccessModeRO
	routes[0].Channel.Term = 0
	promoted := &routes[reader.Node.ServerID-1]
	promoted.Channel.AccessMode = types.AccessModeRW
	promoted.Channel.Term = 10
	require.NoError(t, run(reader))
	require.NoError(t, run(writer))
	require.Equal(t, map[int64]int{1: 1, 2: 1, 3: 1}, calls)
	promoted.Channel.WALReplicaID++
	require.NoError(t, run(reader))
	foreign := *writer
	foreign.Channel.Name = "p1"
	require.ErrorContains(t, run(&foreign), "another WAL channel")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = client.GetQueryPlan(canceled, shard.VChannel, req, queryclient.PlanOptions{})
	require.ErrorIs(t, err, context.Canceled)
	owner.lifetime.SetState(typeutil.LifetimeStateStopped)
	require.ErrorIs(t, run(writer), ErrClientClosed)
	_, _, err = client.GetQueryPlan(ctx, shard.VChannel, req, queryclient.PlanOptions{})
	require.ErrorIs(t, err, ErrClientClosed)
}

func TestQueryWALReplicaFailover(t *testing.T) {
	overload := viewerror.ConvertViewError("plan", viewerror.NewGRPCStatusFromError(merr.ErrServiceTooManyRequests).Err())
	lagging := viewerror.ConvertViewError("GetQueryPlan", viewerror.NewGRPCStatusFromError(viewerror.NewNotPrimaryError("query replica is still recovering")).Err())
	for _, tc := range []struct {
		name     string
		failures []error
		report   bool
		want     error
	}{
		{"RO wait budget without hedging", []error{lagging, lagging}, false, nil},
		{"RO retired", []error{viewerror.NewNotPrimaryError("removed"), viewerror.NewOnShutdownError("closing")}, false, nil},
		{"RO unavailable", []error{status.Error(codes.Unavailable, "gone"), picker.ErrSubConnNotExist}, false, nil},
		{"RO overloaded", []error{overload}, false, nil},
		{"overloaded after transport failure", []error{picker.ErrSubConnNotReady, merr.ErrServiceTooManyRequests}, false, nil},
		{"writer fenced", []error{picker.ErrSubConnNotReady, viewerror.NewOnShutdownError("closing"), viewerror.NewNotPrimaryError("moved")}, true, context.Canceled},
		{"invalid", []error{context.DeadlineExceeded}, false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.want == context.Canceled {
					time.AfterFunc(time.Millisecond, cancel)
				}
				routes := queryTestRoutes()
				svc := &fakeQueryPlanServiceClient{}
				owner := newTestHandlerClient(svc, nil, nil)
				owner.watcher = fakeAssignmentWatcher{assignment: &routes[0], replicas: routes}
				owner.rebalanceTrigger = &analyzerTrigger{}
				reports := mockey.Mock((*analyzerTrigger).ReportAssignmentError).To(func(_ *analyzerTrigger, _ context.Context, ch types.PChannelInfo, _ error) error {
					require.Equal(t, routes[0].Channel, ch)
					return nil
				}).Build()
				defer reports.UnPatch()

				var ids []int64
				svc.getQueryPlan = func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id, _ := contextutil.GetPickServerID(ctx)
					channel, err := decodeOutgoingQueryViewPChannel(ctx)
					require.NoError(t, err)
					require.Equal(t, id+10, channel.WALReplicaID)
					require.Zero(t, channel.Term)
					ids = append(ids, id)
					if len(ids) <= len(tc.failures) {
						return nil, tc.failures[len(ids)-1]
					}
					return &viewpb.GetQueryPlanResponse{}, nil
				}
				req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}}
				_, selected, err := testSN(owner).GetQueryPlan(ctx, "p0_100v0", req, queryclient.PlanOptions{PreviousReplica: &routes[0]})
				require.ErrorIs(t, err, tc.want)
				if tc.report {
					require.Equal(t, 1, reports.Times())
				} else {
					require.Zero(t, reports.Times())
				}
				if tc.want == nil {
					require.EqualValues(t, ids[len(ids)-1], selected.Node.ServerID)
				} else {
					require.Nil(t, selected)
				}
				want := []int64{2, 3, 1}
				if tc.want != nil {
					want = want[:len(tc.failures)]
				} else {
					want = want[:len(tc.failures)+1]
				}
				require.Equal(t, want, ids)
			})
		})
	}
}

func TestQueryWALReplicaViewNotFound(t *testing.T) {
	testQueryWALReplicaMiss(t, viewerror.NewViewNotFound("follower behind"), viewerror.NewViewNotFound("writer unloaded"))
}

func TestQueryWALReplicaAllCandidatesExcluded(t *testing.T) {
	testQueryWALReplicaMiss(t, viewerror.NewAllCandidatesExcluded(), viewerror.NewAllCandidatesExcluded())
}

func testQueryWALReplicaMiss(t *testing.T, followerMiss, writerMiss *viewerror.ViewError) {
	t.Helper()
	for _, tc := range []struct {
		name             string
		roOnly, failFast bool
		writerErr, want  error
	}{
		{name: "writer serves"},
		{name: "writer confirms miss", writerErr: writerMiss, want: writerMiss},
		{name: "follower only", roOnly: true, want: followerMiss},
		{name: "follower only fail fast", roOnly: true, failFast: true, want: followerMiss},
		// Cancellation interrupts the wait unless an RO exclusion takes precedence.
		{name: "writer unavailable waits", writerErr: status.Error(codes.Unavailable, "down"), want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.want == context.Canceled {
					time.AfterFunc(time.Millisecond, cancel)
				}
				routes := queryTestRoutes()
				ordered := routes[:2]
				if tc.roOnly {
					ordered = ordered[1:]
				}
				var ids []int64
				svc := &fakeQueryPlanServiceClient{getQueryPlan: func(ctx context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					require.Equal(t, []int64{1}, req.GetRoutingConstraints().GetExcludedReplicaIds())
					id, _ := contextutil.GetPickServerID(ctx)
					ids = append(ids, id)
					if id == 2 {
						return nil, followerMiss
					}
					if tc.writerErr != nil {
						return nil, tc.writerErr
					}
					return &viewpb.GetQueryPlanResponse{}, nil
				}}
				owner := newTestHandlerClient(svc, nil, nil)
				owner.watcher = fakeAssignmentWatcher{replicas: ordered}
				resp, _, err := testSN(owner).GetQueryPlan(ctx, "p0_100v0", &viewpb.GetQueryPlanRequest{
					Mvcc:               &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 10},
					RoutingConstraints: &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1}},
				}, queryclient.PlanOptions{PreviousReplica: &routes[0], FailFast: tc.failFast})
				if tc.want == context.Canceled && followerMiss.IsAllCandidatesExcluded() {
					tc.want = followerMiss
				}
				if tc.want == nil {
					require.NoError(t, err)
				} else {
					require.Same(t, tc.want, err)
				}
				require.Equal(t, tc.want == nil, resp != nil)
				require.Equal(t, []int64{2, 1}[:len(ordered)], ids)
			})
		})
	}
}

func TestExcludedWALReplicaDoesNotWait(t *testing.T) {
	routes := queryTestRoutes()
	svc := &fakeQueryPlanServiceClient{}
	owner := newTestHandlerClient(svc, nil, nil)
	client := testSN(owner)
	ctx := t.Context()
	opts := queryclient.PlanOptions{ExcludedReplica: &routes[0]}
	req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 123}}
	var ids []int64
	last := viewerror.NewNotPrimaryError("retired")
	svc.getQueryPlan = func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		id, _ := contextutil.GetPickServerID(ctx)
		ids = append(ids, id)
		if id == 2 {
			return nil, picker.ErrSubConnNotReady
		}
		return nil, last
	}
	owner.watcher = fakeAssignmentWatcher{replicas: routes[:1]}
	_, _, err := client.GetQueryPlan(ctx, "p0_100v0", req, opts)
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	require.Empty(t, ids)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	_, _, err = client.GetQueryPlan(ctx, "p0_100v0", req, opts)
	require.ErrorIs(t, err, last)
	require.Equal(t, []int64{2, 3}, ids)
}

func TestQueryWALReplicaNoAttemptBeforeServiceReady(t *testing.T) {
	conn := lazygrpc.NewConn(func(ctx context.Context) (*grpc.ClientConn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	conn.Close()
	client := newTestHandlerClient(nil, nil, nil).QueryViewClient().(*queryViewClient)
	client.queryPlanService = lazygrpc.WithServiceCreator(conn, viewpb.NewQueryPlanServiceClient)

	ctx := t.Context()
	for _, level := range []commonpb.ConsistencyLevel{commonpb.ConsistencyLevel_Strong, commonpb.ConsistencyLevel_Bounded} {
		req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: level}}
		_, err := client.GetQueryPlan(ctx, queryTestRoutes()[0], req)
		require.Error(t, err)
	}
}

func TestFailFastQueryPlanWithoutExcludedWAL(t *testing.T) {
	routes := queryTestRoutes()
	failures := []error{status.Error(codes.Unavailable, "gone"), viewerror.NewNotPrimaryError("lag"), viewerror.NewOnShutdownError("closing")}
	var ids []int64
	owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		id, _ := contextutil.GetPickServerID(ctx)
		ids = append(ids, id)
		return nil, failures[id-1]
	}}, nil, nil)
	ctx := t.Context()
	req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 123}}
	owner.watcher = fakeAssignmentWatcher{}
	resp, _, err := testSN(owner).GetQueryPlan(ctx, "p0_100v0", req, queryclient.PlanOptions{FailFast: true})
	require.Nil(t, resp)
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	require.Empty(t, ids)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	_, _, err = testSN(owner).GetQueryPlan(ctx, "p0_100v0", req, queryclient.PlanOptions{FailFast: true})
	require.ErrorIs(t, err, failures[2])
	require.Equal(t, []int64{1, 2, 3}, ids)
}

type queryRouteResolver struct{ serviceresolver.Resolver }

func (*queryRouteResolver) Watch(context.Context, func(discoverer.VersionedState) error) error {
	panic("unpatched")
}

func TestQueryPlanWakesOnRouteUpdate(t *testing.T) {
	for _, scenario := range []string{"move during RPC", "add RO during backoff", "RO excluded and writer unavailable", "backoff expires", "picker ready", "watcher closed"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var publish func(discoverer.VersionedState) error
				defer mockey.Mock((*queryRouteResolver).Watch).To(func(ctx context.Context, cb func(discoverer.VersionedState) error) error {
					publish = cb
					<-ctx.Done()
					return ctx.Err()
				}).Build().UnPatch()
				w := assignment.NewWatcher(&queryRouteResolver{})
				defer w.Close()
				synctest.Wait()
				update := func(routes ...types.PChannelInfoAssigned) {
					var state discoverer.VersionedState
					for _, r := range routes {
						node := types.StreamingNodeAssignment{NodeInfo: r.Node}
						if r.Channel.AccessMode == types.AccessModeRW {
							node.Channels = map[string]types.PChannelInfo{"p0": r.Channel}
						} else {
							node.ReadOnlyChannels = map[string]types.PChannelInfo{"p0": r.Channel}
						}
						state.State.Addresses = append(state.State.Addresses, resolver.Address{BalancerAttributes: attributes.WithChannelAssignmentInfo(new(attributes.Attributes), &node)})
					}
					assert.NoError(t, publish(state))
				}
				routes := queryTestRoutes()
				update(routes[0])
				start := time.Now()
				var ids []int64
				owner := newTestHandlerClient(&fakeQueryPlanServiceClient{getQueryPlan: func(ctx context.Context, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					id, _ := contextutil.GetPickServerID(ctx)
					ids = append(ids, id)
					if scenario == "RO excluded and writer unavailable" && len(ids) == 1 {
						return nil, viewerror.NewAllCandidatesExcluded()
					}
					if id == 2 || ((scenario == "backoff expires" || scenario == "picker ready") && len(ids) == 2) {
						return &viewpb.GetQueryPlanResponse{}, nil
					}
					if scenario == "move during RPC" {
						next := routes[1]
						next.Channel.Term, next.Channel.AccessMode = 10, types.AccessModeRW
						update(next)
					}
					return nil, status.Error(codes.Unavailable, "offline")
				}}, nil, nil)
				owner.watcher = w
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				var opts queryclient.PlanOptions
				switch scenario {
				case "RO excluded and writer unavailable":
					update(routes[0], routes[1])
					opts.PreviousReplica = &routes[0]

				case "picker ready":
					owner.availability = balancer.NewNodeAvailability()
					changed := make(chan struct{})
					defer mockey.Mock((*balancer.NodeAvailability).Snapshot).To(func(*balancer.NodeAvailability) ([]int64, <-chan struct{}) {
						select {
						case <-changed:
							return nil, nil
						default:
							return []int64{1}, changed
						}
					}).Build().UnPatch()
					time.AfterFunc(time.Millisecond, func() { close(changed) })
				case "add RO during backoff":
					time.AfterFunc(time.Millisecond, func() { update(routes[0], routes[1]) })
				case "watcher closed":
					time.AfterFunc(time.Millisecond, w.Close)
				}
				_, _, err := testSN(owner).GetQueryPlan(ctx, "p0_100v0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 123}}, opts)
				if scenario == "RO excluded and writer unavailable" {
					require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
					require.Equal(t, []int64{2, 1}, ids)
					require.Zero(t, time.Since(start))
					return
				}
				if scenario == "watcher closed" {
					// The closed watcher no longer supplies a route or a wakeup.
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, time.Second, time.Since(start))
					require.Equal(t, []int64{1}, ids)
					return
				}
				require.NoError(t, err)
				switch scenario {
				case "picker ready":
					require.Equal(t, []int64{1, 1}, ids)
					require.Equal(t, time.Millisecond, time.Since(start))
				case "backoff expires":
					require.Equal(t, []int64{1, 1}, ids)
					require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
				default:
					require.Equal(t, int64(2), ids[len(ids)-1])
					require.LessOrEqual(t, time.Since(start), time.Millisecond)
				}
			})
		})
	}
}

func TestReplicaBoundPhaseTwoCallOptions(t *testing.T) {
	mockey.PatchConvey("replica-bound RPCs disable transport retries", t, func() {
		svc := &fakeViewQueryServiceClient{}
		owner := newTestHandlerClient(nil, svc, nil)
		routes := queryTestRoutes()
		owner.watcher = fakeAssignmentWatcher{assignment: &routes[0], replicas: routes}
		route := routes[1]
		ctx := t.Context()
		var attempts []int64
		check := func(ctx context.Context, opts []grpc.CallOption) {
			require.True(t, contextutil.IsFailFastPick(ctx))
			id, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			attempts = append(attempts, id)
			channel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, id+10, channel.WALReplicaID)
			require.Zero(t, channel.Term)
			require.Equal(t, []grpc.CallOption{grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0)}, opts)
		}
		failure := viewerror.NewOnShutdownError("closed WAL")
		mockey.Mock((*fakeViewQueryServiceClient).SearchOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, _ *viewpb.SearchOnViewRequest, opts ...grpc.CallOption) (*viewpb.SearchOnViewResponse, error) {
			check(ctx, opts)
			return nil, failure
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, _ *viewpb.QueryOnViewRequest, opts ...grpc.CallOption) (*viewpb.QueryOnViewResponse, error) {
			check(ctx, opts)
			return nil, failure
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).SearchOnViewStream).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, opts ...grpc.CallOption) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
			check(ctx, opts)
			return nil, failure
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnViewStream).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, opts ...grpc.CallOption) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
			check(ctx, opts)
			return nil, failure
		}).Build()
		client := testSN(owner)
		_, err := client.SearchOnView(ctx, testTarget(&route), &viewpb.SearchOnViewRequest{})
		require.Same(t, failure, err)
		_, err = client.QueryOnView(ctx, testTarget(&route), &viewpb.QueryOnViewRequest{})
		require.Same(t, failure, err)
		_, err = client.SearchOnViewStream(ctx, testTarget(&route), &viewpb.SearchOnViewRequest{})
		require.Same(t, failure, err)
		_, err = client.QueryOnViewStream(ctx, testTarget(&route), &viewpb.QueryOnViewRequest{})
		require.Same(t, failure, err)
		require.Equal(t, []int64{1, 2, 3, 2, 3, 1, 3, 2, 1, 1, 2, 3}, attempts)
	})
}

func TestStrongFailFastQueryPlan(t *testing.T) {
	mockey.PatchConvey("use current writer exactly once", t, func() {
		svc := &fakeQueryPlanServiceClient{}
		owner := newTestHandlerClient(svc, nil, nil)
		owner.rebalanceTrigger = &analyzerTrigger{}
		reports := mockey.Mock((*analyzerTrigger).ReportAssignmentError).Return(nil).Build()
		route := queryTestRoutes()[0]
		req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
		ctx := t.Context()

		failure := viewerror.NewNotPrimaryError("writer moved")
		call := mockey.Mock((*fakeQueryPlanServiceClient).GetQueryPlan).To(func(_ *fakeQueryPlanServiceClient, ctx context.Context, _ *viewpb.GetQueryPlanRequest, opts ...grpc.CallOption) (*viewpb.GetQueryPlanResponse, error) {
			id, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, route.Node.ServerID, id)
			require.True(t, contextutil.IsFailFastPick(ctx))
			channel, err := decodeOutgoingQueryViewPChannel(ctx)
			require.NoError(t, err)
			require.Equal(t, route.Channel.Term, channel.Term)
			require.Equal(t, route.Channel.Name, channel.Name)
			require.Equal(t, []grpc.CallOption{grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0)}, opts)
			return nil, failure
		}).Build()
		owner.watcher = fakeAssignmentWatcher{}
		_, _, err := testSN(owner).GetQueryPlan(ctx, "p0_100v0", req, queryclient.PlanOptions{FailFast: true})
		require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
		require.Zero(t, call.Times())

		owner.watcher = fakeAssignmentWatcher{assignment: &route}
		_, _, err = testSN(owner).GetQueryPlan(ctx, "p0_100v0", req, queryclient.PlanOptions{FailFast: true})
		require.Same(t, failure, err)

		require.Equal(t, 1, call.Times())
		require.Equal(t, 1, reports.Times())
	})
}

func TestWALWorkerStreamCommit(t *testing.T) {
	down := status.Error(codes.Unavailable, "lost")
	lag := viewerror.NewNotPrimaryError("lag")
	for _, tc := range []struct {
		name             string
		open, send, recv error
	}{
		{"open", down, nil, nil},
		{"send", nil, down, nil},
		{"send EOF with server error", nil, io.EOF, lag},
		{"lag", nil, nil, lag},
		{"unavailable", nil, nil, down},
		{"busy", nil, nil, merr.ErrServiceTooManyRequests},
		{"empty", nil, nil, io.EOF},
		{"clean send EOF", nil, io.EOF, io.EOF},
		{"after first chunk", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := queryTestRoutes()
			var attempts []int64
			first := &fakeSearchOnViewClientStream{}
			winner := &fakeSearchOnViewClientStream{}
			svc := &fakeViewQueryServiceClient{searchOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_SearchOnViewStreamClient, error) {
				id, _ := contextutil.GetPickServerID(ctx)
				attempts = append(attempts, id)
				if len(attempts) == 1 {
					first.ctx = ctx
					if tc.open != nil {
						return nil, tc.open
					}
					return first, nil
				}
				require.ErrorIs(t, first.ctx.Err(), context.Canceled)
				if tc.open == nil {
					require.Equal(t, 1, first.closeCalls)
				}
				winner.ctx = ctx
				return winner, nil
			}}
			req := &viewpb.SearchOnViewRequest{}
			defer mockey.Mock((*fakeSearchOnViewClientStream).Send).To(func(s *fakeSearchOnViewClientStream, r *viewpb.SearchOnViewStreamRequest) error {
				require.Same(t, req, r.GetRequest())
				if s == first {
					return tc.send
				}
				return nil
			}).Build().UnPatch()
			chunk := &internalpb.SearchResults{NumQueries: 7}
			delivered := false
			defer mockey.Mock((*fakeSearchOnViewClientStream).Recv).To(func(s *fakeSearchOnViewClientStream) (*viewpb.SearchOnViewStreamResponse, error) {
				if s == first && tc.recv != nil {
					return nil, tc.recv
				}
				if delivered {
					return nil, down
				}
				delivered = true
				return &viewpb.SearchOnViewStreamResponse{Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk}}, nil
			}).Build().UnPatch()
			owner := newTestHandlerClient(nil, svc, nil)
			owner.watcher = fakeAssignmentWatcher{replicas: routes}
			ctx := t.Context()
			stream, err := testSN(owner).SearchOnViewStream(ctx, testTarget(&routes[2]), req)
			require.NoError(t, err)
			defer stream.Close()
			got, err := stream.Recv()
			if tc.recv == io.EOF {
				require.ErrorIs(t, err, io.EOF)
				require.Equal(t, []int64{1}, attempts)
				return
			}
			require.NoError(t, err)
			require.Same(t, chunk, got)
			_, err = stream.Recv()
			require.ErrorIs(t, err, down)
			if tc.open == nil && tc.send == nil && tc.recv == nil {
				require.Equal(t, []int64{1}, attempts)
			} else {
				require.Equal(t, []int64{1, 3}, attempts)
			}
		})
	}
}

func TestQueryWALStreamOverload(t *testing.T) {
	routes := queryTestRoutes()
	var attempts []*fakeQueryOnViewClientStream
	svc := &fakeViewQueryServiceClient{queryOnViewStream: func(ctx context.Context) (viewpb.ViewQueryService_QueryOnViewStreamClient, error) {
		stream := &fakeQueryOnViewClientStream{ctx: ctx}
		attempts = append(attempts, stream)
		return stream, nil
	}}
	chunk := &internalpb.RetrieveResults{}
	defer mockey.Mock((*fakeQueryOnViewClientStream).Recv).To(func(*fakeQueryOnViewClientStream) (*viewpb.QueryOnViewStreamResponse, error) {
		if len(attempts) <= 4 {
			return nil, merr.ErrServiceTooManyRequests
		}
		return &viewpb.QueryOnViewStreamResponse{Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk}}, nil
	}).Build().UnPatch()
	owner := newTestHandlerClient(nil, svc, nil)
	owner.watcher = fakeAssignmentWatcher{replicas: routes}
	ctx := t.Context()
	client := testSN(owner)
	open := func() error {
		stream, err := client.QueryOnViewStream(ctx, testTarget(&routes[0]), &viewpb.QueryOnViewRequest{})
		if err != nil {
			return err
		}
		defer stream.Close()
		got, err := stream.Recv()
		require.Same(t, chunk, got)
		return err
	}
	require.True(t, errors.Is(open(), merr.ErrServiceTooManyRequests))
	require.Len(t, attempts, 3)
	require.NoError(t, open())
	require.Len(t, attempts, 5)
	for _, attempt := range attempts {
		require.Equal(t, 1, attempt.closeCalls)
		require.ErrorIs(t, attempt.ctx.Err(), context.Canceled)
	}
}

func TestPlanHedgeRPCOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner := newTestHandlerClient(&fakeQueryPlanServiceClient{}, nil, nil)
		owner.watcher = fakeAssignmentWatcher{replicas: queryTestRoutes()[:2]}
		client := queryclient.NewSNClient(owner.QueryViewClient(), func() queryclient.SelectionConfig {
			return queryclient.SelectionConfig{HedgeEnabled: true, HedgeMinDelay: time.Millisecond}
		})
		m := mockey.Mock((*fakeQueryPlanServiceClient).GetQueryPlan).To(func(_ *fakeQueryPlanServiceClient, ctx context.Context, _ *viewpb.GetQueryPlanRequest, opts ...grpc.CallOption) (*viewpb.GetQueryPlanResponse, error) {
			assert.Equal(t, []grpc.CallOption{grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0)}, opts)
			id, _ := contextutil.GetPickServerID(ctx)
			if id == 1 {
				time.Sleep(2 * time.Millisecond)
			}
			return nil, merr.ErrServiceTooManyRequests
		}).Build()
		defer m.UnPatch()
		_, _, err := client.GetQueryPlan(t.Context(), "p0", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 2}}, queryclient.PlanOptions{})
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		require.Equal(t, 2, m.Times())
	})
}
