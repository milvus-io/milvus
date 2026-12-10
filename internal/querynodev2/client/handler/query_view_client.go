package handler

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryViewClient is the QueryView domain client under the QueryNode handler client.
type QueryViewClient interface {
	ReadSearchHits(context.Context, int64, *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error)
	ReleaseSearchHits(context.Context, int64, *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error)
	StatisticsOnView(ctx context.Context, nodeID int64, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error)

	SearchOnView(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	SearchOnViewStream(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	QueryOnView(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	QueryOnViewStream(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
}

type queryViewClient struct {
	owner   *clientImpl
	service lazygrpc.Service[viewpb.ViewQueryServiceClient]
}

func newQueryViewClient(owner *clientImpl, conn lazygrpc.Conn) *queryViewClient {
	return &queryViewClient{
		owner:   owner,
		service: lazygrpc.WithServiceCreator(conn, viewpb.NewViewQueryServiceClient),
	}
}

func (qvc *queryViewClient) SearchOnView(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (*viewpb.SearchOnViewResponse, error) {
		return client.SearchOnView(ctx, req)
	})
}

func (qvc *queryViewClient) SearchOnViewStream(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (searchreducestream.ReduceStream, error) {
		return reduce.NewSearchGRPCReduceStream(ctx, client, req)
	})
}

func (qvc *queryViewClient) QueryOnView(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (*viewpb.QueryOnViewResponse, error) {
		return client.QueryOnView(ctx, req)
	})
}

func (qvc *queryViewClient) QueryOnViewStream(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (queryreducestream.ReduceStream, error) {
		return reduce.NewQueryGRPCReduceStream(ctx, client, req)
	})
}

func executeViewQueryRPC[T any](
	ctx context.Context,
	qvc *queryViewClient,
	nodeID int64,
	call func(context.Context, viewpb.ViewQueryServiceClient) (T, error),
) (T, error) {
	if !qvc.owner.lifetime.Add(typeutil.LifetimeStateWorking) {
		var zero T
		return zero, viewerror.NewOnShutdownError("querynode client is closing")
	}
	defer qvc.owner.lifetime.Done()
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}

	client, err := qvc.service.GetService(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	var changed <-chan struct{}
	if qvc.owner.sessionChanges != nil {
		changed = qvc.owner.sessionChanges.Changed()
	}
	resp, err := call(contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, nodeID)), client)
	if picker.IsErrSubConnNoExist(err) {
		err = &viewerror.NodeSessionUnavailable{Cause: err, Changed: changed}
	}
	return resp, err
}

func (qvc *queryViewClient) close() {
	qvc.service.Close()
}

func (qvc *queryViewClient) StatisticsOnView(ctx context.Context, nodeID int64, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (*viewpb.StatisticsOnViewResponse, error) {
		return client.StatisticsOnView(ctx, req)
	})
}

func (qvc *queryViewClient) ReadSearchHits(ctx context.Context, nodeID int64, req *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (*internalpb.RetrieveResults, error) {
		return client.ReadSearchHits(ctx, req)
	})
}

func (qvc *queryViewClient) ReleaseSearchHits(ctx context.Context, nodeID int64, req *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient) (*commonpb.Status, error) {
		return client.ReleaseSearchHits(ctx, req)
	})
}
