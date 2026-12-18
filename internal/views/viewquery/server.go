package viewquery

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Server implements ViewQueryService as a thin provider+scheduler adapter.
type Server struct {
	viewpb.UnimplementedViewQueryServiceServer
	provider  TaskProvider
	scheduler Scheduler
}

func NewServer(provider TaskProvider, scheduler Scheduler) *Server {
	return &Server{
		provider:  provider,
		scheduler: scheduler,
	}
}

func (s *Server) StatisticsOnView(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	if err := validateCommonRequestShape(req.GetShardId(), req.GetVersion(), req.GetMvcc()); err != nil {
		return nil, err
	}
	rows, err := s.provider.Statistics(ctx, req)
	if err != nil {
		return nil, err
	}
	return &viewpb.StatisticsOnViewResponse{RowCount: rows}, nil
}

func (s *Server) SearchOnView(ctx context.Context, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if err := validateSearchRequest(req); err != nil {
		return nil, err
	}
	var (
		result *internalpb.SearchResults
		err    error
	)
	if req.GetLegacyReq().GetIsAdvanced() {
		result, err = s.executeAdvancedSearch(ctx, req)
	} else {
		result, err = s.executeSearch(ctx, req, req.GetLegacyReq(), req.GetSegmentSelection(), req.GetExecutionOptions())
	}
	if err != nil {
		return nil, err
	}
	return &viewpb.SearchOnViewResponse{LegacyResults: result}, nil
}

func (s *Server) executeAdvancedSearch(ctx context.Context, req *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
	legacyReq := req.GetLegacyReq()
	if len(req.GetSubSelections()) != 0 && len(req.GetSubSelections()) != len(legacyReq.GetSubReqs()) {
		return nil, merr.WrapErrServiceInternalMsg("hybrid segment selections do not match subrequests")
	}
	if len(req.GetSubExecutionOptions()) != 0 && len(req.GetSubExecutionOptions()) != len(legacyReq.GetSubReqs()) {
		return nil, merr.WrapErrServiceInternalMsg("hybrid execution options do not match subrequests")
	}
	subRequests, err := BuildSubSearchRequests(legacyReq)
	if err != nil {
		return nil, err
	}

	results := make([]*internalpb.SearchResults, len(subRequests))
	group, groupCtx := errgroup.WithContext(ctx)
	for index := range subRequests {
		group.Go(func() error {
			if legacyReq.GetSubReqs()[index].GetSkip() {
				results[index] = emptySearchResults(subRequests[index])
				return nil
			}
			options := req.GetExecutionOptions()
			if len(req.GetSubExecutionOptions()) > 0 && req.GetSubExecutionOptions()[index] != nil {
				options = req.GetSubExecutionOptions()[index]
			}
			result, err := s.executeSearch(groupCtx, req, subRequests[index], subSelection(req, index), options)
			if err != nil {
				return err
			}
			if result == nil {
				return merr.WrapErrServiceInternalMsg("hybrid sub-search %d returned a nil result", index)
			}
			if !merr.Ok(result.GetStatus()) {
				return merr.Error(result.GetStatus())
			}
			results[index] = result
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return assembleAdvancedSearchResults(results), nil
}

func (s *Server) executeSearch(ctx context.Context, req *viewpb.SearchOnViewRequest, searchReq *internalpb.SearchRequest, selection *viewpb.SegmentSelection, options *viewpb.SearchExecutionOptions) (retResp *internalpb.SearchResults, retErr error) {
	totalTimer := workerQueryTotal.Begin()
	defer totalTimer.EndError(&retErr)
	acquireTimer := workerQueryAcquire.Begin()
	tasks, err := s.provider.AcquireSearchSegmentTasks(
		ctx,
		qviews.FromProtoShardID(req.GetShardId()),
		qviews.FromProtoQueryViewVersion(req.GetVersion()),
		req.GetMvcc(),
		searchReq,
		selection,
	)
	acquireTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer tasks.Release()
	if len(tasks.Tasks()) == 0 {
		return emptySearchResults(searchReq), nil
	}

	if options != nil {
		tasks = &SearchTasksWithOptions{SearchSegmentTasks: tasks, Options: options}
	}
	executeTimer := workerQueryExecute.Begin()
	result, err := s.scheduler.Search(ctx, tasks)
	executeTimer.End(err)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Server) SearchOnViewStream(stream viewpb.ViewQueryService_SearchOnViewStreamServer) error {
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

	gate := reduce.NewSearchStreamPullGate(stream)
	streamCtx := reduce.WithSearchStreamPullGate(stream.Context(), gate)
	if overrides := reduce.IncomingSearchStreamOverrides(stream.Context()); !overrides.Empty() {
		streamCtx = reduce.WithSearchStreamOverrides(streamCtx, overrides)
	}

	chunkBytes := int(request.GetStreamChunkBytes())
	if streamScheduler, ok := s.scheduler.(SearchStreamScheduler); ok && chunkBytes > 0 {
		if err := validateSearchRequest(request); err != nil {
			return err
		}
		var retErr error
		totalTimer := workerQueryTotal.Begin()
		defer totalTimer.EndError(&retErr)
		acquireTimer := workerQueryAcquire.Begin()
		tasks, err := s.provider.AcquireSearchSegmentTasks(
			streamCtx,
			qviews.FromProtoShardID(request.GetShardId()),
			qviews.FromProtoQueryViewVersion(request.GetVersion()),
			request.GetMvcc(),
			legacyRequest,
			request.GetSegmentSelection(),
		)
		acquireTimer.End(err)
		if err != nil {
			retErr = err
			return err
		}
		defer tasks.Release()

		if len(tasks.Tasks()) == 0 {
			retErr = sendSplitSearchChunks(stream, gate, emptySearchResults(legacyRequest), chunkBytes)
			return retErr
		}
		if request.GetExecutionOptions() != nil {
			tasks = &SearchTasksWithOptions{SearchSegmentTasks: tasks, Options: request.GetExecutionOptions()}
		}

		executeTimer := workerQueryExecute.Begin()
		rs, usedStream, err := streamScheduler.OpenSearchStream(streamCtx, tasks, chunkBytes)
		if err != nil {
			executeTimer.End(err)
			retErr = err
			return err
		}
		if usedStream {
			defer func() {
				executeTimer.End(retErr)
			}()
			// Registered after defer tasks.Release() so LIFO closes all native
			// segment iterators before tasks.Release() runs.
			defer rs.Close()
			groupSize := int64(1)
			if legacyRequest.GetGroupByFieldId() > 0 || len(legacyRequest.GetGroupByFieldIds()) > 0 {
				groupSize = max(int64(1), legacyRequest.GetGroupSize())
			}
			var emittedLastQuery int64
			for {
				if waitErr := gate.Wait(); waitErr != nil {
					if errors.Is(waitErr, io.EOF) {
						return nil
					}
					retErr = waitErr
					return waitErr
				}
				chunk, err := rs.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					retErr = err
					return err
				}
				if err := stream.Send(&viewpb.SearchOnViewStreamResponse{
					Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk},
				}); err != nil {
					retErr = err
					return err
				}
				// OrderedReduceStream yields at the final query's hit-limit
				// boundary (topK * groupSize) and leaves stopping to the caller.
				nq := chunk.GetNumQueries()
				if nq <= 0 {
					nq = legacyRequest.GetNq()
				}
				topK := chunk.GetTopK()
				if topK <= 0 {
					topK = legacyRequest.GetTopk()
				}
				if topks := chunk.GetResultData().GetTopks(); nq > 0 && topK > 0 && len(topks) == int(nq) {
					hitLimit := topK
					if groupSize > 1 {
						if hitLimit > (1<<62)/groupSize {
							hitLimit = 1 << 62
						} else {
							hitLimit *= groupSize
						}
					}
					emittedLastQuery += topks[nq-1]
					if emittedLastQuery >= hitLimit {
						return nil
					}
				}
			}
		}

		result, err := s.scheduler.Search(streamCtx, tasks)
		executeTimer.End(err)
		if err != nil {
			retErr = err
			return err
		}
		retErr = sendSplitSearchChunks(stream, gate, result, chunkBytes)
		return retErr
	}

	response, err := s.SearchOnView(streamCtx, request)
	if err != nil {
		return err
	}
	return sendSplitSearchChunks(stream, gate, response.GetLegacyResults(), chunkBytes)
}

func sendSplitSearchChunks(stream viewpb.ViewQueryService_SearchOnViewStreamServer, gate *reduce.SearchStreamPullGate, result *internalpb.SearchResults, chunkBytes int) error {
	chunks, err := searchreducestream.SplitSearchResult(result, chunkBytes)
	if err != nil {
		return status.Errorf(codes.Internal, "split SearchOnView result: %v", err)
	}
	for _, chunk := range chunks {
		if waitErr := gate.Wait(); waitErr != nil {
			if errors.Is(waitErr, io.EOF) {
				return nil
			}
			return waitErr
		}
		if err := stream.Send(&viewpb.SearchOnViewStreamResponse{
			Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) QueryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return s.queryOnView(ctx, req)
}

func (s *Server) queryOnView(ctx context.Context, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	if err := validateQueryRequest(req); err != nil {
		return nil, err
	}
	tasks, err := s.provider.AcquireQuerySegmentTasks(
		ctx,
		qviews.FromProtoShardID(req.GetShardId()),
		qviews.FromProtoQueryViewVersion(req.GetVersion()),
		req.GetMvcc(),
		req.GetLegacyReq(),
		req.GetSegmentSelection(),
	)
	if err != nil {
		return nil, err
	}
	defer tasks.Release()
	if len(tasks.Tasks()) == 0 {
		return &viewpb.QueryOnViewResponse{LegacyResults: emptyQueryResults()}, nil
	}

	result, err := s.scheduler.Query(ctx, tasks)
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

var (
	workerQueryTotal   = stage.New("worker", "Search", "total")
	workerQueryAcquire = stage.New("worker", "Search", "acquire_tasks")
	workerQueryExecute = stage.New("worker", "Search", "execute_tasks")
)

func (s *Server) QueryOnViewStream(stream viewpb.ViewQueryService_QueryOnViewStreamServer) error {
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
	chunks, err := queryreducestream.SplitRetrieveResult(response.GetLegacyResults(), chunkBytes)
	if err != nil {
		return status.Errorf(codes.Internal, "split QueryOnView result: %v", err)
	}
	for _, chunk := range chunks {
		if err := stream.Send(&viewpb.QueryOnViewStreamResponse{
			Payload: &viewpb.QueryOnViewStreamResponse_Chunk{Chunk: chunk},
		}); err != nil {
			return err
		}
	}
	return nil
}
