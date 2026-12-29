package handler

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	ReadHitsOnView(context.Context, int64, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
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
		return zero, &viewerror.LocalClientError{Cause: viewerror.NewOnShutdownError("querynode client is closing")}
	}
	defer qvc.owner.lifetime.Done()
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}

	client, err := qvc.service.GetService(ctx)
	if err != nil {
		var zero T
		return zero, &viewerror.LocalClientError{Cause: err}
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
	// The client lifetime protects setup only. Close can tear down the
	// connection while Recv is blocked.
	if err != nil && !errors.Is(err, io.EOF) {
		if !s.client.owner.lifetime.Add(typeutil.LifetimeStateWorking) {
			return chunk, &viewerror.LocalClientError{Cause: err}
		}
		s.client.owner.lifetime.Done()
	}
	return chunk, s.client.wrapNodeSessionUnavailable(err, s.nodeID, s.changed)
}

func (qvc *queryViewClient) wrapNodeSessionUnavailable(err error, nodeID int64, changed <-chan struct{}) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	ve := viewerror.AsViewError(err)
	// A process can reuse an address before discovery sees the old session
	// disappear. Only a confirmed removal justifies a shared exclusion.
	missing := picker.IsErrSubConnNoExist(err) || ve.IsNotPrimary()
	if !missing && !ve.IsOnShutdown() && status.Code(err) != codes.Unavailable {
		return err
	}
	// Picker misses belong to the dispatch revision. An in-flight failure can
	// arrive much later, after unrelated changes have closed that revision.
	if !missing {
		_, changed = qvc.UnavailableNodes()
	}
	var removal context.Context
	if qvc.owner.sessionChanges != nil {
		removal = qvc.owner.sessionChanges.removal(nodeID)
	}
	return &viewerror.NodeSessionUnavailable{
		NodeID: nodeID, Cause: err, Changed: changed, Gone: removal != nil, Removal: removal,
	}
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

func (qvc *queryViewClient) ReadHitsOnView(ctx context.Context, nodeID int64, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return executeViewQueryRPC(ctx, qvc, nodeID, func(ctx context.Context, client viewpb.ViewQueryServiceClient, _ <-chan struct{}) (*viewpb.ReadHitsOnViewResponse, error) {
		return client.ReadHitsOnView(ctx, req)
	})
}
