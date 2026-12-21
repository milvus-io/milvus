package handler

import (
	"context"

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
	UnavailableNodes() ([]int64, <-chan struct{})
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
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, _ <-chan struct{}) (*viewpb.SearchOnViewResponse, error) {
		return client.SearchOnView(ctx, req)
	})
}

func (qvc *queryViewClient) SearchOnViewStream(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, changed <-chan struct{}) (searchreducestream.ReduceStream, error) {
		stream, err := reduce.NewSearchGRPCReduceStream(ctx, client, req)
		if err != nil {
			return nil, err
		}
		return &sessionStream[*internalpb.SearchResults]{stream, qvc, nodeID, changed}, nil
	})
}

func (qvc *queryViewClient) QueryOnView(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, _ <-chan struct{}) (*viewpb.QueryOnViewResponse, error) {
		return client.QueryOnView(ctx, req)
	})
}

func (qvc *queryViewClient) QueryOnViewStream(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, changed <-chan struct{}) (queryreducestream.ReduceStream, error) {
		stream, err := reduce.NewQueryGRPCReduceStream(ctx, client, req)
		if err != nil {
			return nil, err
		}
		return &sessionStream[*internalpb.RetrieveResults]{stream, qvc, nodeID, changed}, nil
	})
}

func executeViewQueryRPC[T any](
	ctx context.Context,
	qvc *queryViewClient,
	nodeID int64,
	call func(context.Context, viewpb.ViewQueryServiceClient, <-chan struct{}) (T, error),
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
	_, changed := qvc.UnavailableNodes()
	resp, err := call(contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, nodeID)), client, changed)
	return resp, qvc.wrapNodeSessionUnavailable(err, nodeID, changed)
}

type sessionStream[T any] struct {
	reduce.ReduceStream[T]
	client  *queryViewClient
	nodeID  int64
	changed <-chan struct{}
}

func (s *sessionStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	return chunk, s.client.wrapNodeSessionUnavailable(err, s.nodeID, s.changed)
}

func (qvc *queryViewClient) wrapNodeSessionUnavailable(err error, nodeID int64, changed <-chan struct{}) error {
	// A replacement process can reuse the old session's address before the
	// resolver observes its removal. Retrying that NodeID cannot reach the old
	// incarnation; replan as for a missing session and retain the revision
	// captured before dispatch so a racing resolver update is not lost.
	if err != nil && (picker.IsErrSubConnNoExist(err) || viewerror.AsViewError(err).IsNotPrimary()) {
		gone := qvc.owner.sessionChanges != nil && qvc.owner.sessionChanges.Gone(nodeID)
		err = &viewerror.NodeSessionUnavailable{Cause: err, Changed: changed, Gone: gone}
	}
	return err
}

func (qvc *queryViewClient) UnavailableNodes() ([]int64, <-chan struct{}) {
	return qvc.owner.availability.Snapshot()
}

func (qvc *queryViewClient) close() {
	qvc.service.Close()
}

func (qvc *queryViewClient) StatisticsOnView(ctx context.Context, nodeID int64, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, _ <-chan struct{}) (*viewpb.StatisticsOnViewResponse, error) {
		return client.StatisticsOnView(ctx, req)
	})
}
