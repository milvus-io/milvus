package handler

import (
	"context"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryViewClient exposes WAL discovery and one RPC per explicit route.
// Snapshots are caller-owned. Revision changes include RO membership.
type QueryViewClient interface {
	SnapshotWALReplicas(ctx context.Context, pchannel string) ([]types.PChannelInfoAssigned, uint64)
	GetAllWALReplicas(ctx context.Context, pchannel string) []types.PChannelInfoAssigned
	HasWALReplica(ctx context.Context, pchannel string, nodeID, replicaID int64) bool
	WatchWALRevision(ctx context.Context, revision uint64) error
	UnavailableNodes() ([]int64, <-chan struct{})
	ReportAssignmentError(ctx context.Context, pchannel types.PChannelInfo, err error) error
	GetQueryPlan(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
	GetMVCCTimestamp(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error)
	SearchOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	SearchOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	QueryOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	QueryOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
	ReadHitsOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
}

type queryViewClient struct {
	owner            *handlerClientImpl
	queryPlanService lazygrpc.Service[viewpb.QueryPlanServiceClient]
	viewQueryService lazygrpc.Service[viewpb.ViewQueryServiceClient]
}

func newQueryViewClient(owner *handlerClientImpl, conn lazygrpc.Conn) QueryViewClient {
	client := &queryViewClient{
		owner:            owner,
		queryPlanService: lazygrpc.WithServiceCreator(conn, viewpb.NewQueryPlanServiceClient),
		viewQueryService: lazygrpc.WithServiceCreator(conn, viewpb.NewViewQueryServiceClient),
	}
	return client
}

func (hc *handlerClientImpl) QueryViewClient() QueryViewClient {
	return hc.queryViewClient
}

func (qvc *queryViewClient) SnapshotWALReplicas(ctx context.Context, channel string) ([]types.PChannelInfoAssigned, uint64) {
	return qvc.owner.watcher.SnapshotReplicas(ctx, channel)
}

func (qvc *queryViewClient) GetAllWALReplicas(ctx context.Context, channel string) []types.PChannelInfoAssigned {
	return qvc.owner.watcher.GetAllReplicas(ctx, channel)
}

func (qvc *queryViewClient) HasWALReplica(ctx context.Context, channel string, nodeID, replicaID int64) bool {
	return qvc.owner.watcher.HasReplica(ctx, channel, nodeID, replicaID)
}

func (qvc *queryViewClient) WatchWALRevision(ctx context.Context, revision uint64) error {
	return qvc.owner.watcher.WatchRevision(ctx, revision)
}

func (qvc *queryViewClient) UnavailableNodes() ([]int64, <-chan struct{}) {
	if qvc.owner.availability == nil {
		return nil, nil
	}
	return qvc.owner.availability.Snapshot()
}

func (qvc *queryViewClient) ReportAssignmentError(ctx context.Context, ch types.PChannelInfo, err error) error {
	return qvc.owner.rebalanceTrigger.ReportAssignmentError(ctx, ch, err)
}

// Strong sampling and GetMVCCTimestamp must carry the advertised writer term.
// Replica reads are bound by WALReplicaID, including reads from a former writer.
func readChannel(channel types.PChannelInfo) types.PChannelInfo {
	if channel.WALReplicaID != 0 {
		channel.Term = 0
	}
	return channel
}

func singleRPC[C, T any](ctx context.Context, qvc *queryViewClient, route types.PChannelInfoAssigned, service lazygrpc.Service[C], call func(context.Context, C, ...grpc.CallOption) (T, error)) (T, error) {
	var zero T
	if !qvc.owner.lifetime.Add(typeutil.LifetimeStateWorking) {
		return zero, ErrClientClosed
	}
	defer qvc.owner.lifetime.Done()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	client, err := service.GetService(ctx)
	if err != nil {
		return zero, err
	}
	ctx = contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
	ctx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(ctx, route.Channel)
	return call(ctx, client, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
}

func (qvc *queryViewClient) GetQueryPlan(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	level, samples := req.GetMvcc().(*viewpb.GetQueryPlanRequest_ConsistencyLevel)
	if !samples || level.ConsistencyLevel != commonpb.ConsistencyLevel_Strong {
		route.Channel = readChannel(route.Channel)
	}
	return singleRPC(ctx, qvc, route, qvc.queryPlanService, func(ctx context.Context, client viewpb.QueryPlanServiceClient, opts ...grpc.CallOption) (*viewpb.GetQueryPlanResponse, error) {
		return client.GetQueryPlan(ctx, req, opts...)
	})
}

func (qvc *queryViewClient) GetMVCCTimestamp(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return singleRPC(ctx, qvc, route, qvc.queryPlanService, func(ctx context.Context, client viewpb.QueryPlanServiceClient, opts ...grpc.CallOption) (*viewpb.GetMVCCTimestampResponse, error) {
		return client.GetMVCCTimestamp(ctx, req, opts...)
	})
}

func (qvc *queryViewClient) SearchOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	route.Channel = readChannel(route.Channel)
	return singleRPC(ctx, qvc, route, qvc.viewQueryService, func(ctx context.Context, client viewpb.ViewQueryServiceClient, opts ...grpc.CallOption) (*viewpb.SearchOnViewResponse, error) {
		return client.SearchOnView(ctx, req, opts...)
	})
}

func (qvc *queryViewClient) SearchOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	route.Channel = readChannel(route.Channel)
	return singleRPC(ctx, qvc, route, qvc.viewQueryService, func(ctx context.Context, client viewpb.ViewQueryServiceClient, opts ...grpc.CallOption) (searchreducestream.ReduceStream, error) {
		return reduce.NewSearchGRPCReduceStream(ctx, client, req, opts...)
	})
}

func (qvc *queryViewClient) QueryOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	route.Channel = readChannel(route.Channel)
	return singleRPC(ctx, qvc, route, qvc.viewQueryService, func(ctx context.Context, client viewpb.ViewQueryServiceClient, opts ...grpc.CallOption) (*viewpb.QueryOnViewResponse, error) {
		return client.QueryOnView(ctx, req, opts...)
	})
}

func (qvc *queryViewClient) QueryOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	route.Channel = readChannel(route.Channel)
	return singleRPC(ctx, qvc, route, qvc.viewQueryService, func(ctx context.Context, client viewpb.ViewQueryServiceClient, opts ...grpc.CallOption) (queryreducestream.ReduceStream, error) {
		return reduce.NewQueryGRPCReduceStream(ctx, client, req, opts...)
	})
}

func (qvc *queryViewClient) ReadHitsOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	route.Channel = readChannel(route.Channel)
	return singleRPC(ctx, qvc, route, qvc.viewQueryService, func(ctx context.Context, client viewpb.ViewQueryServiceClient, opts ...grpc.CallOption) (*viewpb.ReadHitsOnViewResponse, error) {
		return client.ReadHitsOnView(ctx, req, opts...)
	})
}
