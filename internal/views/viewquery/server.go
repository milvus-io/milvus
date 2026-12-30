package viewquery

import (
	"context"
	"io"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Framework serves unary and streaming Phase 2 RPCs for either role.
type Framework struct {
	viewpb.UnimplementedViewQueryServiceServer
	provider   SegmentHandleProvider
	execution  nodeExecution
	activeRPCs rpcAdmission
	// Background reads can be long-lived. Bound them independently so they
	// cannot exhaust the admission slots for foreground queries.
	activePrewarms rpcAdmission
	onFull         func()
}
type nodeExecution interface {
	prewarm(context.Context, *viewpb.PrewarmOnViewRequest) error
	search(context.Context, *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error)
	query(context.Context, *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error)
	statistics(context.Context, *viewpb.StatisticsOnViewRequest) (int64, error)
}

type rpcAdmission struct{ atomic.Int64 }

func (s *Framework) enterRPC() error {
	return s.activeRPCs.enter(s.onFull)
}

// enter counts each Phase 2 RPC through its final response, including stream sends.
func (a *rpcAdmission) enter(onFull func()) error {
	limit := paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize.GetAsInt64()
	for {
		active := a.Load()
		if limit > 0 && active >= limit {
			if onFull != nil {
				onFull()
				// Cleanup wakes waiters. Only returning RPCs free capacity.
				if a.Load() < limit {
					continue
				}
			}
			return merr.WrapErrTooManyRequests(int32(limit), "QueryView RPC concurrency limit reached")
		}
		if a.CompareAndSwap(active, active+1) {
			return nil
		}
	}
}

func (s *Framework) StatisticsOnView(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	if err := s.enterRPC(); err != nil {
		return nil, err
	}
	defer s.activeRPCs.Add(-1)
	if err := validateCommonRequestShape(req.GetShardId(), req.GetVersion(), req.GetMvcc()); err != nil {
		return nil, err
	}
	rows, err := s.execution.statistics(ctx, req)
	if err != nil {
		return nil, err
	}
	return &viewpb.StatisticsOnViewResponse{RowCount: rows}, nil
}

func (s *Framework) SearchOnView(ctx context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if err := s.enterRPC(); err != nil {
		return nil, err
	}
	defer s.activeRPCs.Add(-1)
	return s.searchOnView(ctx, req)
}

func (s *Framework) searchOnView(ctx context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if err := validateSearchRequest(req); err != nil {
		return nil, err
	}
	result, err := s.execution.search(ctx, req)
	if err != nil {
		return nil, err
	}
	return &viewpb.SearchOnViewResponse{LegacyResults: result}, nil
}

func (s *Framework) SearchOnViewStream(stream viewpb.ViewQueryService_SearchOnViewStreamServer) error {
	if err := s.enterRPC(); err != nil {
		return err
	}
	defer s.activeRPCs.Add(-1)
	initial, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Error(codes.InvalidArgument, "SearchOnViewStream requires an initial request")
		}
		return err
	}
	request := initial.GetRequest()
	if request == nil {
		if initial.GetInterrupt() != nil {
			return status.Error(codes.Unimplemented, "SearchOnViewStream interrupt is not implemented")
		}
		return status.Error(codes.InvalidArgument, "SearchOnViewStream first message must contain a request")
	}
	legacyRequest := request.GetLegacyReq()
	if legacyRequest == nil ||
		legacyRequest.GetIsAdvanced() ||
		len(legacyRequest.GetSubReqs()) > 0 {
		return status.Error(codes.InvalidArgument, "SearchOnViewStream supports Plain ANN Search and Search Group By only")
	}

	response, err := s.searchOnView(stream.Context(), request)
	if err != nil {
		return err
	}
	chunkBytes := int(request.GetStreamChunkBytes())
	var sendErr error
	err = searchreducestream.SplitSearchResult(response.GetLegacyResults(), chunkBytes, func(chunk *internalpb.SearchResults) error {
		sendErr = stream.Send(&viewpb.SearchOnViewStreamResponse{
			Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk},
		})
		return sendErr
	})
	if sendErr != nil {
		return sendErr
	}
	if err != nil {
		return status.Errorf(codes.Internal, "split SearchOnView result: %v", err)
	}
	return nil
}

func (s *Framework) QueryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	if err := s.enterRPC(); err != nil {
		return nil, err
	}
	defer s.activeRPCs.Add(-1)
	return s.queryOnView(ctx, req)
}

func (s *Framework) queryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	if err := validateQueryRequest(req); err != nil {
		return nil, err
	}
	result, err := s.execution.query(ctx, req)
	if err != nil {
		return nil, err
	}
	return &viewpb.QueryOnViewResponse{LegacyResults: result}, nil
}

func subSelection(req *viewpb.SearchOnViewRequest, index int) *viewpb.SegmentSelection {
	if len(req.GetSubSelections()) != 0 {
		return req.GetSubSelections()[index]
	}
	return req.GetSegmentSelection()
}

// PrewarmOnView is a read operation: it does not publish or mutate a View.
func (s *Framework) PrewarmOnView(ctx context.Context, req *viewpb.PrewarmOnViewRequest) (*viewpb.PrewarmOnViewResponse, error) {
	if err := s.activePrewarms.enter(nil); err != nil {
		return nil, err
	}
	defer s.activePrewarms.Add(-1)
	if err := validateViewIdentity(req.GetShardId(), req.GetVersion()); err != nil {
		return nil, err
	}
	if err := s.execution.prewarm(ctx, req); err != nil {
		return nil, err
	}
	return &viewpb.PrewarmOnViewResponse{}, nil
}

var (
	workerQueryOptimize = stage.New("worker", "query_acquire", "local_optimize")
	workerQueryTotal    = stage.New("worker", "Search", "total")
	workerQueryAcquire  = stage.New("worker", "Search", "acquire_tasks")
	workerQueryExecute  = stage.New("worker", "Search", "execute_tasks")
)

func (s *Framework) QueryOnViewStream(stream viewpb.ViewQueryService_QueryOnViewStreamServer) error {
	if err := s.enterRPC(); err != nil {
		return err
	}
	defer s.activeRPCs.Add(-1)
	initial, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Error(codes.InvalidArgument, "QueryOnViewStream requires an initial request")
		}
		return err
	}
	request := initial.GetRequest()
	if request == nil {
		if initial.GetInterrupt() != nil {
			return status.Error(codes.Unimplemented, "QueryOnViewStream interrupt is not implemented")
		}
		return status.Error(codes.InvalidArgument, "QueryOnViewStream first message must contain a request")
	}
	legacyRequest := request.GetLegacyReq()
	hasAggregation := len(legacyRequest.GetGroupByFieldIds()) > 0 || len(legacyRequest.GetAggregates()) > 0
	unlimited := legacyRequest.GetLimit() == typeutil.Unlimited && len(legacyRequest.GetOrderByFields()) == 0
	if legacyRequest == nil || legacyRequest.GetIsCount() ||
		(!hasAggregation && legacyRequest.GetLimit() <= 0 && !unlimited) {
		return status.Error(codes.InvalidArgument, "unsupported QueryOnViewStream request or limit")
	}

	response, err := s.queryOnView(stream.Context(), request)
	if err != nil {
		return err
	}
	chunkBytes := int(request.GetStreamChunkBytes())
	var sendErr error
	err = queryreducestream.SplitRetrieveResult(response.GetLegacyResults(), chunkBytes, func(chunk *internalpb.RetrieveResults) error {
		sendErr = stream.Send(&viewpb.QueryOnViewStreamResponse{
			Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk},
		})
		return sendErr
	})
	if sendErr != nil {
		return sendErr
	}
	if err != nil {
		return status.Errorf(codes.Internal, "split QueryOnView result: %v", err)
	}
	return nil
}
