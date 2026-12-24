package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/reducer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// shardViewQueryClient executes two-phase queries at the shard granularity.
// It owns replica resolution, consistency routing, Phase 1 (GetQueryPlan),
// Phase 2 (SearchOnView/QueryOnView) dispatch, and shard-level retry.
//
// Search and Query use the existing batch executeShard path. SearchStreams
// opens one request-scoped per-vchannel ReduceStream per Search sub-request.
type shardViewQueryClient struct {
	queryHook          optimizers.QueryHook
	maxRetries         int
	loadChecks         *collectionLoadChecks
	replicas           *replicaRouter
	queryPlanClient    QueryPlanClient
	queryServiceClient ViewQueryServiceClient
	selectionConfig    func() ReplicaSelectionConfig
	selection          *replicaPolicy
}

// workerReduceStream retains worker identity for shard or Proxy replica reselection.
type workerReduceStream[T any] struct {
	reduce.ReduceStream[T]
	node         qviews.WorkNode
	shardID      qviews.ShardID
	onFirstChunk func(T) error // Adds attempt-local Search metadata exactly once.
}

func (s *workerReduceStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return chunk, &workNodeFailure{node: s.node, shardID: s.shardID, err: err}
	}
	if err == nil && s.onFirstChunk != nil {
		err = s.onFirstChunk(chunk)
		s.onFirstChunk = nil
	}
	return chunk, err
}

// shardReduceStream can replace a failed vchannel attempt only before returning
// its first Chunk. After that boundary, the parent must discard its own state too.
type shardReduceStream[T any] struct {
	recvMu       sync.Mutex                                                                  // Serializes receive, replacement and final cleanup.
	stream       reduce.ReduceStream[T]                                                      // Owns the current per-vchannel reducer.
	ctx          context.Context                                                             // Bounds both receiving and replanning.
	cancel       context.CancelFunc                                                          // Cancels worker RPCs and a pending replan before Close waits.
	plan         *ShardPlan                                                                  // Winning plan; callers read it only after Close.
	workerCancel context.CancelFunc                                                          // Cancels the workers for the current attempt before a retry.
	restart      func(error) (reduce.ReduceStream[T], context.CancelFunc, *ShardPlan, error) // Reopens with the same shard retry state.
	emitted      bool                                                                        // Any returned Chunk, including metadata-only, forbids local retry.
	terminal     error                                                                       // Preserves EOF or a terminal failure across later Recv calls.
	closed       bool                                                                        // Rejects receives after Close completes.
	closeOnce    sync.Once                                                                   // Runs cancellation and cleanup once.
	closeErr     error                                                                       // Retains cleanup failure for repeated Close calls.
}

func (s *shardReduceStream[T]) Recv() (T, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	var zero T
	if s.closed {
		return zero, io.ErrClosedPipe
	}
	for s.terminal == nil {
		if err := s.ctx.Err(); err != nil {
			s.terminal = err
			break
		}
		chunk, err := s.stream.Recv()
		if err == nil {
			s.emitted = true
			return chunk, nil
		}
		if errors.Is(err, io.EOF) || s.emitted || s.restart == nil || (!retryableQueryError(err) && !isOverloadErr(err)) {
			s.terminal = err
			break
		}
		if s.workerCancel != nil {
			s.workerCancel()
		}
		if closeErr := s.stream.Close(); closeErr != nil {
			mlog.Warn(s.ctx, "failed to close shard stream before retry", mlog.Err(closeErr))
			s.terminal = err
			break
		}
		next, workerCancel, plan, restartErr := s.restart(err)
		if restartErr != nil {
			s.terminal = restartErr
			break
		}
		s.stream = next
		s.workerCancel = workerCancel
		*s.plan = *plan
	}
	return zero, s.terminal
}

func (s *shardReduceStream[T]) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.recvMu.Lock()
		defer s.recvMu.Unlock()
		s.closed = true
		if s.workerCancel != nil {
			s.workerCancel()
		}
		s.closeErr = s.stream.Close()
	})
	return s.closeErr
}

func (s *shardReduceStream[T]) Interrupt() (T, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.stream.Interrupt()
}

func newShardViewQueryClient(
	maxRetries int,
	queryPlanClient QueryPlanClient,
	queryServiceClient ViewQueryServiceClient,
) *shardViewQueryClient {
	return &shardViewQueryClient{
		maxRetries:         maxRetries,
		loadChecks:         newCollectionLoadChecks(nil),
		replicas:           newReplicaRouter(queryPlanClient),
		queryPlanClient:    queryPlanClient,
		queryServiceClient: queryServiceClient,
		selection:          newReplicaPolicy(),
	}
}

// ShardSearchRequest contains the parameters for a shard-level search execution.
type ShardSearchRequest struct {
	iteratorView    *viewpb.SearchIteratorView
	TotalChannelNum int32
	VChannel        string
	Req             *internalpb.SearchRequest
	MVCC            *viewpb.QueryPlanMVCC
	BarrierMVCC     uint64
	Reducer         reducer.SearchResultReducer
	retryErrors     []error
	setupCtx        context.Context          // Cancels initial shard setup if another vchannel fails.
	registerCancel  func(context.CancelFunc) // Registers worker cancellation during initial setup only.
}

// ShardQueryRequest contains the parameters for a shard-level query (retrieve) execution.
type ShardQueryRequest struct {
	VChannel       string
	Req            *internalpb.RetrieveRequest
	Schema         *schemapb.CollectionSchema
	MVCC           *viewpb.QueryPlanMVCC
	BarrierMVCC    uint64
	Reducer        reducer.RetrieveResultReducer
	retryErrors    []error
	setupCtx       context.Context          // Cancels initial shard setup if another vchannel fails.
	registerCancel func(context.CancelFunc) // Registers worker cancellation during initial setup only.
}

// Search executes Phase 1 + Phase 2 for a single shard's search.
// Replica resolution is handled internally. Results are fed into the provided reducer.
// Returns the ShardPlan for potential requery.
func (s *shardViewQueryClient) Search(ctx context.Context, req *ShardSearchRequest) (*ShardPlan, error) {
	// A second replica cannot satisfy a pin, and racing opens would leave unused leases.
	if cfg := s.replicaSelectionConfig(); req.iteratorView == nil && (cfg.LatencyWeighted || cfg.HedgeEnabled) {
		return s.searchWithReplicaSelection(ctx, req, cfg)
	}
	return s.executeShard(ctx, req.VChannel, s.searchParams(req, false))
}

func (s *shardViewQueryClient) searchParams(req *ShardSearchRequest, adaptive bool) *shardExecParams {
	input := req.Req
	collectUsage := input.GetCollectSearchReadUsage()
	params := &shardExecParams{
		collectionID:     input.CollectionID,
		consistencyLevel: input.ConsistencyLevel,
		mvcc:             req.MVCC,
		barrierMVCC:      req.BarrierMVCC,
		iteratorView:     req.iteratorView,
		retryErrors:      req.retryErrors,
		buildPlanReq: func(targetShardID qviews.ShardID) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: input.CollectionID,
				ShardId:      targetShardID.IntoProto(),
				PartitionIds: input.PartitionIDs,
				Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{
					LegacySearchRequest: input,
				},
			}
		},
	}
	channelCount := req.TotalChannelNum
	newBranch := func(add func(qviews.ShardID, *viewpb.SearchOnViewResponse) error) *shardBranchAttempt {
		var buffer *branchResponses
		if add == nil {
			buffer = &branchResponses{}
			add = func(shard qviews.ShardID, resp *viewpb.SearchOnViewResponse) error {
				if resp.GetLegacyResults() == nil {
					return merr.WrapErrServiceInternalMsg("missing legacy search result for shard %s", shard.String())
				}
				if err := merr.Error(resp.GetLegacyResults().GetStatus()); err != nil {
					return err
				}
				buffer.mu.Lock()
				if !buffer.discarded {
					buffer.search = append(buffer.search, resp)
				}
				buffer.mu.Unlock()
				return nil
			}
		}
		var stage searchOptimization
		return &shardBranchAttempt{
			beforeDispatch: func(ctx context.Context, response *viewpb.PlannedQuery, shardID qviews.ShardID) error {
				return s.prepareSearchOptimization(ctx, response, shardID, channelCount, &stage, nil)
			},
			dispatchNode: func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
				resp, err := s.queryServiceClient.SearchOnView(ctx, node, &viewpb.SearchOnViewRequest{
					ExecutionOptions:    stage.options,
					SubExecutionOptions: stage.subOptions,
					LegacyReq:           legacySearchRequestForNode(plan, node),
					SegmentSelection:    qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
					SubSelections:       qviews.WorkNodeSelection(plan, node).GetSubSelections(),
					ShardId:             shardID.IntoProto(),
					Version:             plan.Version,
					Mvcc:                plan.GetMvcc(),
				})
				if err != nil {
					return err
				}
				if err := stage.merge(node, resp, collectUsage); err != nil {
					return err
				}
				return add(shardID, resp)
			},
			responses: buffer,
		}
	}
	params.newAttempt = func() *shardBranchAttempt { return newBranch(nil) }
	if !adaptive {
		params.commit = req.commit
		params.resetShard = req.Reducer.ResetShard
		direct := newBranch(req.Reducer.Add)
		params.beforeDispatch, params.dispatchNode = direct.beforeDispatch, direct.dispatchNode
	}
	return params
}

func (req *ShardSearchRequest) commit(result branchResult) error {
	return commitResponses(result.plan.ShardID, result.responses.search, req.Reducer.Add, req.Reducer.ResetShard)
}

// SearchStreams returns one per-vchannel ReduceStream per sub-search, or one
// stream for ordinary Search. All streams share the same optimized QueryPlan.
func (s *shardViewQueryClient) SearchStreams(
	ctx context.Context,
	req *ShardSearchRequest,
	chunkBytes int,
) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("SearchStreams requires a Search request")
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	// Copy the request without setup coordination so the retry closure cannot retain it.
	setupCtx, registerCancel := req.setupCtx, req.registerCancel
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	req = &request

	requests := []*internalpb.SearchRequest{req.Req}
	var err error
	if req.Req.GetIsAdvanced() {
		requests, err = viewquery.BuildSubSearchRequests(req.Req)
		if err != nil {
			return nil, nil, err
		}
	}
	retry := &shardRetryState{}
	open := func(planCtx context.Context, registerCancel func(context.CancelFunc)) ([]searchreducestream.ReduceStream, []context.CancelFunc, *ShardPlan, error) {
		children := make([][]searchreducestream.ReduceStream, len(requests))
		var mu sync.Mutex
		var plannedRequests []*internalpb.SearchRequest
		// Holds filter-stage results and ANN options for the current shard attempt.
		var stage searchOptimization
		// Each sub-search owns its worker context; all its workers share it.
		var workerContexts []context.Context
		var workerCancels []context.CancelFunc
		// A failed worker open cancels every sub-search in this vchannel attempt.
		cancelWorkers := func() {
			for _, cancel := range workerCancels {
				cancel()
			}
		}
		plan, err := s.executeShard(planCtx, req.VChannel, &shardExecParams{
			collectionID:     req.Req.GetCollectionID(),
			consistencyLevel: req.Req.GetConsistencyLevel(),
			mvcc:             req.MVCC,
			barrierMVCC:      req.BarrierMVCC,
			iteratorView:     req.iteratorView,
			retryErrors:      req.retryErrors,
			retryState:       retry,
			cancelStreams:    cancelWorkers,
			buildPlanReq: func(shardID qviews.ShardID) *viewpb.GetQueryPlanRequest {
				return &viewpb.GetQueryPlanRequest{
					CollectionId: req.Req.GetCollectionID(), ShardId: shardID.IntoProto(), PartitionIds: req.Req.GetPartitionIDs(),
					PrimaryOnly: true,
					Request:     &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: req.Req},
				}
			},
			consumeResponse: func(response *viewpb.GetQueryPlanResponse) error {
				plannedRequests = []*internalpb.SearchRequest{response.GetPrimary().GetPlan().GetLegacySearchRequest()}
				if req.Req.GetIsAdvanced() {
					var err error
					plannedRequests, err = viewquery.BuildSubSearchRequests(response.GetPrimary().GetPlan().GetLegacySearchRequest())
					if err != nil {
						return err
					}
				}
				if len(requests) != len(plannedRequests) {
					return merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-search count")
				}
				return nil
			},
			beforeDispatch: func(planCtx context.Context, response *viewpb.PlannedQuery, shardID qviews.ShardID) error {
				if err := s.prepareSearchOptimization(planCtx, response, shardID, req.TotalChannelNum, &stage, plannedRequests); err != nil {
					return err
				}
				// Streams outlive plan setup but stay on the WAL replica that supplied this plan.
				streamCtx := contextutil.WithQueryWALReplica(ctx, contextutil.QueryWALReplica(planCtx))
				workerContexts = make([]context.Context, len(requests))
				workerCancels = make([]context.CancelFunc, len(requests))
				for i := range requests {
					workerContexts[i], workerCancels[i] = context.WithCancel(streamCtx) //nolint:gosec // G118: the shard stream owns the cancel after setup; failures cancel it earlier.
					if registerCancel != nil {
						registerCancel(workerCancels[i])
					}
				}
				return nil
			},
			dispatchNode: func(_ context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
				selection := qviews.WorkNodeSelection(plan, node)
				for index, plannedRequest := range plannedRequests {
					if req.Req.GetIsAdvanced() && plan.GetLegacySearchRequest().GetSubReqs()[index].GetSkip() {
						continue
					}
					segmentSelection := selection.GetSegmentSelection()
					if req.Req.GetIsAdvanced() && len(selection.GetSubSelections()) > 0 {
						if len(selection.GetSubSelections()) != len(requests) {
							return merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-selection count")
						}
						segmentSelection = selection.GetSubSelections()[index]
					}
					subStage := &stage.stages[index]
					workerRequest := proto.Clone(plannedRequest).(*internalpb.SearchRequest)
					workerRequest.MvccTimestamp = legacyMVCCForNode(plan.GetMvcc(), node)
					stream, err := s.queryServiceClient.SearchOnViewStream(workerContexts[index], node, &viewpb.SearchOnViewRequest{
						LegacyReq: workerRequest, SegmentSelection: segmentSelection, ShardId: shardID.IntoProto(),
						Version: plan.Version, Mvcc: plan.GetMvcc(), StreamChunkBytes: int64(chunkBytes), ExecutionOptions: subStage.options,
					})
					if err != nil {
						return err
					}
					if stream == nil {
						return merr.WrapErrServiceInternalMsg("SearchOnViewStream returned a nil stream for work node %s", node.String())
					}
					mu.Lock()
					child := &workerReduceStream[*internalpb.SearchResults]{
						ReduceStream: stream, node: node, shardID: shardID,
					}
					if subStage.filters != nil || subStage.isTopkReduce || subStage.isRecallEvaluation {
						// Include tuning flags even when no filter round ran.
						child.onFirstChunk = func(chunk *internalpb.SearchResults) error {
							subStage.mergeFeatures(node, &viewpb.SearchOnViewResponse{LegacyResults: chunk})
							if plannedRequest.GetCollectSearchReadUsage() {
								return subStage.mergeReadUsage(node, chunk)
							}
							return nil
						}
					}
					children[index] = append(children[index], child)
					mu.Unlock()
				}
				return nil
			},
			resetShard: func(qviews.ShardID) {
				for index, streams := range children {
					for _, stream := range streams {
						stream.Close()
					}
					children[index] = nil
				}
			},
		})
		streams := make([]searchreducestream.ReduceStream, 0, len(requests))
		for index, request := range requests {
			var reducedStream searchreducestream.ReduceStream
			if err == nil {
				reducedStream, err = searchreducestream.NewShardReduceStream(request, children[index], chunkBytes)
			}
			if err != nil {
				cancelWorkers()
				for _, childStreams := range children {
					for _, childStream := range childStreams {
						if closeErr := childStream.Close(); closeErr != nil {
							mlog.Warn(ctx, "failed to close Search child stream after setup failure", mlog.Err(closeErr))
						}
					}
				}
				for _, stream := range streams {
					if closeErr := stream.Close(); closeErr != nil {
						mlog.Warn(ctx, "failed to close Search shard stream after setup failure", mlog.Err(closeErr))
					}
				}
				return nil, nil, nil, err
			}
			streams = append(streams, reducedStream)
			children[index] = nil // Ownership transferred; avoid closing workers twice if a later constructor fails.
		}

		return streams, workerCancels, plan, nil
	}
	// Only initial setup uses setupCtx; receive-time retries use the shard context.
	planCtx := setupCtx
	if planCtx == nil {
		planCtx = ctx
	}
	if req.Req.GetIsAdvanced() {
		streams, cancels, plan, err := open(planCtx, registerCancel)
		if err != nil {
			return nil, nil, err
		}
		for i := range streams {
			streams[i] = &shardReduceStream[*internalpb.SearchResults]{
				stream: streams[i], ctx: ctx, cancel: cancels[i], plan: plan,
			}
		}
		return streams, plan, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	streams, workerCancels, plan, err := open(planCtx, registerCancel)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	streams[0] = &shardReduceStream[*internalpb.SearchResults]{
		stream: streams[0], ctx: ctx, cancel: cancel, workerCancel: workerCancels[0], plan: plan,
		restart: func(err error) (reduce.ReduceStream[*internalpb.SearchResults], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareStreamRetry(err); err != nil {
				return nil, nil, nil, err
			}
			next, cancels, nextPlan, err := open(ctx, nil)
			if err != nil {
				return nil, nil, nil, err
			}
			return next[0], cancels[0], nextPlan, nil
		},
	}
	return streams, plan, nil
}

// Query executes Phase 1 + Phase 2 for a single shard's query (retrieve).
// Replica resolution is handled internally. Results are fed into the provided reducer.
// Returns the ShardPlan for potential requery.
func (s *shardViewQueryClient) Query(ctx context.Context, req *ShardQueryRequest) (*ShardPlan, error) {
	if cfg := s.replicaSelectionConfig(); cfg.LatencyWeighted || cfg.HedgeEnabled {
		return s.queryWithReplicaSelection(ctx, req, cfg)
	}
	return s.executeShard(ctx, req.VChannel, s.queryParams(req, false))
}

func (s *shardViewQueryClient) queryParams(req *ShardQueryRequest, adaptive bool) *shardExecParams {
	input := req.Req
	collectUsage := input.GetCollectQueryReadUsage()
	params := &shardExecParams{
		collectionID:     input.CollectionID,
		consistencyLevel: input.ConsistencyLevel,
		mvcc:             req.MVCC,
		barrierMVCC:      req.BarrierMVCC,
		retryErrors:      req.retryErrors,
		buildPlanReq: func(targetShardID qviews.ShardID) *viewpb.GetQueryPlanRequest {
			return &viewpb.GetQueryPlanRequest{
				CollectionId: input.CollectionID,
				ShardId:      targetShardID.IntoProto(),
				PartitionIds: input.PartitionIDs,
				Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{
					LegacyRetrieveRequest: input,
				},
			}
		},
	}
	newBranch := func(add func(qviews.ShardID, *viewpb.QueryOnViewResponse) error) *shardBranchAttempt {
		var buffer *branchResponses
		if add == nil {
			buffer = &branchResponses{}
			add = func(shard qviews.ShardID, resp *viewpb.QueryOnViewResponse) error {
				if resp.GetLegacyResults() == nil {
					return merr.WrapErrServiceInternalMsg("missing legacy query result for shard %s", shard.String())
				}
				if err := merr.Error(resp.GetLegacyResults().GetStatus()); err != nil {
					return err
				}
				buffer.mu.Lock()
				if !buffer.discarded {
					buffer.query = append(buffer.query, resp)
				}
				buffer.mu.Unlock()
				return nil
			}
		}

		return &shardBranchAttempt{
			dispatchNode: func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
				resp, err := s.queryServiceClient.QueryOnView(ctx, node, &viewpb.QueryOnViewRequest{
					LegacyReq:        legacyRetrieveRequestForNode(plan, node),
					SegmentSelection: qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
					ShardId:          shardID.IntoProto(),
					Version:          plan.Version,
					Mvcc:             plan.GetMvcc(),
				})
				if err != nil {
					return err
				}

				if !collectUsage && isEmptySuccessfulQueryResponse(resp) {
					return nil
				}
				return add(shardID, resp)
			},
			responses: buffer,
		}
	}
	params.newAttempt = func() *shardBranchAttempt { return newBranch(nil) }
	if !adaptive {
		params.commit = req.commit
		params.resetShard = req.Reducer.ResetShard
		direct := newBranch(req.Reducer.Add)
		params.beforeDispatch, params.dispatchNode = direct.beforeDispatch, direct.dispatchNode
	}
	return params
}

func (req *ShardQueryRequest) commit(result branchResult) error {
	return commitResponses(result.plan.ShardID, result.responses.query, req.Reducer.Add, req.Reducer.ResetShard)
}

// QueryStream opens the SN/QN child streams for one vchannel and returns its
// request-scoped Query ReduceStream without consuming output.
func (s *shardViewQueryClient) QueryStream(
	ctx context.Context,
	req *ShardQueryRequest,
	chunkBytes int,
) (queryreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("QueryStream requires a Query request")
	}

	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	// Copy the request without setup coordination so the retry closure cannot retain it.
	setupCtx, registerCancel := req.setupCtx, req.registerCancel
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	req = &request
	ctx, cancel := context.WithCancel(ctx)
	retry := &shardRetryState{}
	open := func(planCtx context.Context, registerCancel func(context.CancelFunc)) (queryreducestream.ReduceStream, context.CancelFunc, *ShardPlan, error) {
		var children []queryreducestream.ReduceStream
		var mu sync.Mutex
		// The attempt's workers share this context, which the shard stream owns on success.
		var workerCtx context.Context
		var workerCancel context.CancelFunc
		// The context is created only after planning succeeds.
		cancelWorkers := func() {
			if workerCancel != nil {
				workerCancel()
			}
		}
		plan, err := s.executeShard(planCtx, req.VChannel, &shardExecParams{
			collectionID:     req.Req.GetCollectionID(),
			consistencyLevel: req.Req.GetConsistencyLevel(),
			mvcc:             req.MVCC,
			barrierMVCC:      req.BarrierMVCC,
			retryErrors:      req.retryErrors,
			retryState:       retry,
			cancelStreams:    cancelWorkers,
			buildPlanReq: func(shardID qviews.ShardID) *viewpb.GetQueryPlanRequest {
				return &viewpb.GetQueryPlanRequest{
					CollectionId: req.Req.GetCollectionID(), ShardId: shardID.IntoProto(), PartitionIds: req.Req.GetPartitionIDs(),
					PrimaryOnly: true,
					Request:     &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: req.Req},
				}
			},
			beforeDispatch: func(planCtx context.Context, _ *viewpb.PlannedQuery, _ qviews.ShardID) error {
				workerCtx, workerCancel = context.WithCancel(contextutil.WithQueryWALReplica(ctx, contextutil.QueryWALReplica(planCtx)))
				if registerCancel != nil {
					registerCancel(workerCancel)
				}
				return nil
			},
			dispatchNode: func(_ context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
				stream, err := s.queryServiceClient.QueryOnViewStream(workerCtx, node, &viewpb.QueryOnViewRequest{
					LegacyReq: legacyRetrieveRequestForNode(plan, node), SegmentSelection: qviews.WorkNodeSelection(plan, node).GetSegmentSelection(),
					ShardId: shardID.IntoProto(), Version: plan.Version, Mvcc: plan.GetMvcc(), StreamChunkBytes: int64(chunkBytes),
				})
				if err != nil {
					return err
				}
				if stream == nil {
					return merr.WrapErrServiceInternalMsg("QueryOnViewStream returned a nil stream for work node %s", node.String())
				}
				mu.Lock()
				children = append(children, &workerReduceStream[*internalpb.RetrieveResults]{
					ReduceStream: stream, node: node, shardID: shardID,
				})
				mu.Unlock()
				return nil
			},
			resetShard: func(qviews.ShardID) {
				for _, stream := range children {
					stream.Close()
				}
				children = nil
			},
		})
		var reducedStream queryreducestream.ReduceStream
		if err == nil {
			reducedStream, err = queryreducestream.NewShardReduceStream(ctx, req.Req, req.Schema, children, chunkBytes)
		}
		if err != nil {
			cancelWorkers()
			for _, childStream := range children {
				if closeErr := childStream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Query child stream after setup failure", mlog.Err(closeErr))
				}
			}
			return nil, nil, nil, err
		}
		return reducedStream, workerCancel, plan, nil
	}
	// Only initial setup uses setupCtx; receive-time retries use the shard context.
	planCtx := setupCtx
	if planCtx == nil {
		planCtx = ctx
	}
	stream, workerCancel, plan, err := open(planCtx, registerCancel)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return &shardReduceStream[*internalpb.RetrieveResults]{
		stream: stream, ctx: ctx, cancel: cancel, workerCancel: workerCancel, plan: plan,
		restart: func(err error) (reduce.ReduceStream[*internalpb.RetrieveResults], context.CancelFunc, *ShardPlan, error) {
			if err := retry.prepareStreamRetry(err); err != nil {
				return nil, nil, nil, err
			}
			return open(ctx, nil)
		},
	}, plan, nil
}

// ============================================================================
// Shared shard execution framework
// ============================================================================

// shardExecParams parameterizes the per-shard Phase 1 + Phase 2 execution.
// Search and Query use executeShard with these callbacks.
type shardExecParams struct {
	iteratorView     *viewpb.SearchIteratorView
	newAttempt       func() *shardBranchAttempt
	commit           func(branchResult) error // Foreground only, after selecting a buffered winner.
	tryClaimExtra    func() bool
	collectionID     int64                     // Collection used for load-state checks.
	consistencyLevel commonpb.ConsistencyLevel // Consistency requested when MVCC is not supplied.
	mvcc             *viewpb.QueryPlanMVCC     // Optional executor snapshot retained by the caller.
	barrierMVCC      uint64                    // Optional consistency barrier, exclusive with mvcc.
	retryErrors      []error                   // Worker failures from previous whole-Proxy attempts.
	retryState       *shardRetryState          // Streaming keeps setup and receive retries in one budget.
	cancelStreams    func()                    // Cancels worker opens in a failed streaming attempt.
	// buildPlanReq creates the GetQueryPlanRequest for a target shard.
	buildPlanReq func(targetShardID qviews.ShardID) *viewpb.GetQueryPlanRequest
	// consumeResponse accepts inline SN results before worker dispatch.
	consumeResponse func(*viewpb.GetQueryPlanResponse) error
	// beforeDispatch runs attempt-local preparatory execution before ANN fanout.
	beforeDispatch func(context.Context, *viewpb.PlannedQuery, qviews.ShardID) error
	// dispatchNode executes a Phase 2 RPC on a single work node.
	// Called concurrently for each work node in the plan.
	dispatchNode func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error
	// resetShard resets the reducer state for the given shard on retry.
	resetShard func(shardID qviews.ShardID)
}

// shardRetryState outlives executeShard only for request-scoped streaming retries.
type shardRetryState struct {
	// Keep the single overload failover budget across pre-output stream restarts.
	overloadExtraUsed  bool
	pendingOverload    error                   // Receive-phase refusal awaiting its one immediate alternative.
	lastReplica        int64                   // Most recent replica; the immediate overload alternative excludes its ID.
	attempt            int                     // Completed attempts, including successful stream openings.
	lastErr            error                   // Original failure returned when the budget is exhausted.
	tried              map[qviews.Replica]bool // Attempted replica versions; true requires a newer plan/session.
	deadNodes          map[int64]struct{}      // QNs excluded only for missing sessions, not raw Unavailable.
	sessionChanged     <-chan struct{}         // Wakes routing when excluded worker sessions change.
	previousReplicas   map[int64]struct{}      // Replicas to defer after earlier whole-Proxy failures.
	lastPlannedMaximum bool                    // Whether the latest plan matched candidate.MaxUpViewVersion.
}

func (r *shardRetryState) prepareStreamRetry(err error) error {
	overload := isOverloadErr(err)
	if overload {
		if r.overloadExtraUsed {
			return err
		}
		r.overloadExtraUsed = true
		r.pendingOverload = err
	}
	r.lastErr = err
	// Keep a refusal excluded across restarts. Missing sessions only block
	// the replica when the opened stream used its advertised maximum.
	if r.recordMissingNode(err) && r.lastPlannedMaximum || overload {
		for candidate := range r.tried {
			if candidate.ReplicaID == r.lastReplica {
				r.tried[candidate] = true
			}
		}
	}
	return nil
}

func (r *shardRetryState) recordMissingNode(err error) bool {
	var failed *workNodeFailure
	var sessionError *viewerror.NodeSessionUnavailable
	missingSession := errors.As(err, &sessionError)
	if errors.As(err, &failed) && (missingSession || picker.IsErrSubConnNoExist(failed.err)) {
		if node, ok := failed.node.(qviews.QueryNode); ok {
			r.deadNodes[node.ID] = struct{}{}
			if missingSession && r.sessionChanged == nil {
				r.sessionChanged = sessionError.Changed
			}
			return true
		}
	}
	return false
}

// The error returned to the caller and the evidence for excluding a replica
// are independent. A missing QN can also occur in the sibling's topology.
func (r *shardRetryState) recordBranchFailure(candidate qviews.Replica, result branchResult) {
	r.lastErr = result.err
	r.recordMissingNode(result.err)
	if result.otherFailure != nil {
		r.recordMissingNode(result.otherFailure.err)
	}
	for branch := &result; branch != nil; branch = branch.otherFailure {
		plan := branch.plan
		if plan != nil && qviews.FromProtoQueryViewVersion(plan.Version) == candidate.MaxUpViewVersion && hasDeadWorker(plan.Selections, r.deadNodes) {
			r.tried[candidate] = true
		}
	}
}

// executeShard runs Phase 1 + Phase 2 for a single shard with retry.
// Candidates come from the WAL owner directory. GetQueryPlan selects the
// exact-schema View within the explicitly selected replica.
//
// Shard-level retry handles ViewErrors (view invalidated, not found, etc.).
// Transport unavailability also restarts the shard on another candidate.
// Ordinary streams reuse this retry state before emitting their first Chunk.
// Later failures and Hybrid receive failures restart the whole Proxy attempt.
func (s *shardViewQueryClient) executeShard(
	ctx context.Context,
	vchannel string,
	params *shardExecParams,
) (*ShardPlan, error) {
	retry := params.retryState
	if retry == nil {
		retry = &shardRetryState{}
	}
	var loadCheck *collectionLoadCheck
	defer func() {
		if loadCheck != nil {
			loadCheck.release()
		}
	}()
	checkLoad := func(ctx context.Context) (time.Time, error) {
		if loadCheck == nil {
			loadCheck = s.loadChecks.acquire(params.collectionID)
		}
		return loadCheck.check(ctx)
	}
	pin := params.iteratorView
	resume := pin.GetVersion() != nil
	var route *replicaRoute
	if !resume {
		var err error
		route, err = s.replicas.route(vchannel)
		if err != nil {
			return nil, err
		}
	}
	if retry.tried == nil {
		retry.tried = make(map[qviews.Replica]bool)
		retry.deadNodes = make(map[int64]struct{})
		retry.previousReplicas = make(map[int64]struct{})
		for _, retryErr := range params.retryErrors {
			var failed *workNodeFailure
			if !errors.As(retryErr, &failed) || failed.shardID.VChannel != vchannel {
				continue
			}
			retry.previousReplicas[failed.shardID.ReplicaID] = struct{}{}
			retry.lastErr = retryErr
			retry.recordMissingNode(retryErr)
		}
	}
	overloadErr := retry.pendingOverload
	retryOverload := overloadErr != nil
	retry.pendingOverload = nil
	for ; ; retry.attempt++ {
		metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var candidate qviews.Replica
		var sessionsUpdated bool
		var err error
		if resume {
			// Retry transport failures on the same replica, even if discovery
			// now advertises a newer version. Never hedge or rotate a cursor.
			if retry.attempt >= max(1, s.maxRetries) {
				return nil, retry.lastErr
			}
			candidate = qviews.Replica{ReplicaID: pin.ReplicaId, MaxUpViewVersion: qviews.FromProtoQueryViewVersion(pin.Version)}
			clear(retry.deadNodes)
		} else if !retryOverload && s.maxRetries > 0 && retry.attempt >= s.maxRetries && !route.hasUntried(retry.tried) {
			return nil, retry.lastErr
		} else if retryOverload {
			var found bool
			candidate, found = route.alternative(retry.lastReplica, retry.tried, nil)
			if !found {
				return nil, overloadErr
			}
		} else {
			candidate, sessionsUpdated, err = route.nextReplica(ctx, retry.tried, retry.sessionChanged, checkLoad)
		}
		if sessionsUpdated {
			clear(retry.deadNodes)
			clear(retry.tried)
			clear(retry.previousReplicas)
			retry.sessionChanged = nil
			retry.attempt--
			continue
		}
		if err != nil {
			return nil, err
		}
		retry.tried[candidate] = false
		if _, failed := retry.previousReplicas[candidate.ReplicaID]; !resume && failed && route.hasUntried(retry.tried) {
			// Prefer another replica after a receive failure, without banning this one.
			retry.attempt--
			continue
		}
		retryOverload = false
		retry.lastReplica = candidate.ReplicaID
		targetShardID := qviews.ShardID{ReplicaID: candidate.ReplicaID, VChannel: vchannel}

		// Phase 1: GetQueryPlan with consistency routing.
		planReq := params.buildPlanReq(targetShardID)
		planReq.BypassHandoff = !resume && (retry.attempt > 0 || len(params.retryErrors) > 0)
		if pin != nil {
			planReq.IteratorView = pin
			planReq.PrimaryOnly = true
		}
		planTimer := clientPlan.Begin()
		response, source, err := s.executeGetQueryPlan(ctx, targetShardID, planReq, params)
		planTimer.End(err)
		if err != nil {
			if isOverloadErr(err) {
				retry.lastErr, overloadErr = err, err
				retry.tried[candidate] = true
				if !retry.overloadExtraUsed {
					retry.overloadExtraUsed, retryOverload = true, true
					continue
				}
				return nil, err
			}
			if retryableQueryError(err) {
				retry.lastErr = err
				continue
			}
			return nil, err
		}

		primary := response.GetPrimary()
		plan := primary.GetPlan()
		// Old planners may silently ignore the new field. Require an explicit
		// acknowledgement before accepting even an inline or empty response.
		if pin != nil && (primary.GetIteratorLeaseId() == "" || plan.GetVersion() == nil ||
			!proto.Equal(plan.GetShardId(), planReq.GetShardId()) || response.GetMirror() != nil ||
			(resume && (primary.IteratorLeaseId != pin.LeaseId || !proto.Equal(plan.Version, pin.Version)))) {
			return nil, merr.Wrap(merr.ErrSnapshotNotFound, "planner did not confirm search iterator view")
		}
		// Handoff (or an exact old schema) may select a version below the
		// advertised maximum. Failure of that version does not exclude the
		// maximum: retry planning within the existing budget without waiting
		// for a directory update that ending the handoff does not publish.
		plannedMaximum := qviews.FromProtoQueryViewVersion(plan.GetVersion()) == candidate.MaxUpViewVersion
		if params.newAttempt == nil || response.GetMirror().GetMode() != viewpb.MirrorExecution_RACE_FIRST_WIN {
			response.Mirror = nil
		}
		if err := qviews.RestoreQueryPlanPayloads(response, planReq); err != nil {
			return nil, err
		}
		// A newer advertised version does not certify removal of a dead QN.
		// Recheck the actual exact-schema plan before accepting inline results.
		if hasDeadWorker(plan.GetWorkNodes(), retry.deadNodes) {
			retry.tried[candidate] = retry.tried[candidate] || plannedMaximum
			continue
		}
		if params.consumeResponse != nil {
			if err := params.consumeResponse(response); err != nil {
				return nil, err
			}
		}
		result := s.executeDualPlan(ctx, source, response, retry.deadNodes, params)
		shardID := result.plan.ShardID
		err = result.err
		retry.lastPlannedMaximum = plannedMaximum
		if err != nil {
			if isOverloadErr(err) {
				retry.lastErr, overloadErr = err, err
				retry.tried[candidate] = true
				params.resetShard(shardID)
				if !retry.overloadExtraUsed {
					retry.overloadExtraUsed, retryOverload = true, true
					continue
				}
				return nil, err
			}
			if retryableQueryError(err) {
				retry.recordBranchFailure(candidate, result)
				params.resetShard(shardID)
				continue
			}
			return nil, err
		}

		retry.attempt++
		if result.responses != nil {
			if err := params.commit(result); err != nil {
				return nil, err
			}
		}
		return result.plan, nil
	}
}

func retainShardPlan(response *viewpb.PlannedQuery, shardID qviews.ShardID, workNodes []qviews.WorkNode, walReplica *types.PChannelInfoAssigned) *ShardPlan {
	plan := response.GetPlan()
	retained := &ShardPlan{
		IteratorLeaseID:  response.GetIteratorLeaseId(),
		walReplica:       walReplica,
		ShardID:          shardID,
		Version:          plan.Version,
		Mvcc:             plan.GetMvcc(),
		WorkNodes:        workNodes,
		Selections:       plan.GetWorkNodes(),
		ExecutionSummary: response.GetExecutionSummary(),
	}
	if request := plan.GetLegacyRetrieveRequest(); request != nil && agg.RequiresSelection(request.GetAggregates()) {
		retained.plannedRetrieve = request
	}
	return retained
}

// executeReplica completes one replica attempt. Only the caller decides whether
// its results are published or another replica is tried.
func (s *shardViewQueryClient) executeReplica(ctx context.Context, targetShardID qviews.ShardID, params *shardExecParams, deadNodes map[int64]struct{}, bypassHandoff bool) (branchResult, bool) {
	metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
	planReq := params.buildPlanReq(targetShardID)
	planReq.BypassHandoff = bypassHandoff
	planTimer := clientPlan.Begin()
	response, source, err := s.executeGetQueryPlan(ctx, targetShardID, planReq, params)
	planTimer.End(err)
	if err != nil {
		return branchResult{err: err}, false
	}
	primary := response.GetPrimary()
	plan := primary.GetPlan()
	if response.GetMirror().GetMode() != viewpb.MirrorExecution_RACE_FIRST_WIN {
		response.Mirror = nil
	}
	if err := qviews.RestoreQueryPlanPayloads(response, planReq); err != nil {
		return branchResult{err: err}, false
	}
	if hasDeadWorker(plan.GetWorkNodes(), deadNodes) {
		return branchResult{plan: &ShardPlan{ShardID: targetShardID, Version: plan.Version}}, true
	}
	return s.executeDualPlan(ctx, source, response, deadNodes, params), false
}

type shardBranchAttempt struct {
	beforeDispatch func(context.Context, *viewpb.PlannedQuery, qviews.ShardID) error
	dispatchNode   func(context.Context, qviews.WorkNode, *viewpb.QueryPlan, qviews.ShardID) error
	responses      *branchResponses
}

// Only branch-local data crosses the completion channel. In particular a
// background mirror cannot retain dispatch callbacks or the shared reducer.
type branchResponses struct {
	mu        sync.Mutex
	discarded bool
	search    []*viewpb.SearchOnViewResponse
	query     []*viewpb.QueryOnViewResponse
}

// Once the primary wins, the mirror can finish warming up without retaining results.
func (b *branchResponses) discard() {
	b.mu.Lock()
	b.discarded = true
	b.search, b.query = nil, nil
	b.mu.Unlock()
}

func commitResponses[T any](shard qviews.ShardID, responses []T, add func(qviews.ShardID, T) error, reset func(qviews.ShardID)) error {
	for _, response := range responses {
		if err := add(shard, response); err != nil {
			reset(shard)
			return err
		}
	}
	return nil
}

type branchResult struct {
	plan         *ShardPlan
	responses    *branchResponses
	err          error
	otherFailure *branchResult // Only set when both plans failed.
}

func hasDeadWorker(workers []*viewpb.QueryPlanWorkNode, deadNodes map[int64]struct{}) bool {
	for _, worker := range workers {
		if qn := worker.GetQueryNode(); qn != nil {
			if _, dead := deadNodes[qn.GetNodeId()]; dead {
				return true
			}
		}
	}
	return false
}

func (s *shardViewQueryClient) executeBranch(ctx context.Context, source *types.PChannelInfoAssigned, response *viewpb.PlannedQuery, attempt *shardBranchAttempt, cancelStreams func()) branchResult {
	plan := response.Plan
	shardID := qviews.FromProtoShardID(plan.ShardId)
	workNodes := workNodesFromPlan(plan)
	var err error
	if attempt.beforeDispatch != nil {
		err = attempt.beforeDispatch(ctx, response, shardID)
	}
	if err == nil {
		dispatch := attempt.dispatchNode
		var firstErr error  // Original worker failure, before sibling cancellation.
		var first sync.Once // One worker records the failure and cancels its siblings.
		if cancelStreams != nil {
			dispatch = func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error {
				err := attempt.dispatchNode(ctx, node, plan, shardID)
				if err != nil {
					// Keep the initiating error before canceling blocked siblings.
					first.Do(func() {
						firstErr = &workNodeFailure{node: node, shardID: shardID, err: err}
						cancelStreams()
					})
				}
				return err
			}
		}
		err = s.fanOutToWorkNodes(ctx, workNodes, plan, shardID, dispatch)
		if firstErr != nil {
			err = firstErr
		}
	}

	return branchResult{responses: attempt.responses, err: err, plan: retainShardPlan(response, shardID, workNodes, source)}
}

type (
	mirrorRaceKey     struct{}
	mirrorDeadlineKey struct{}
)

func (s *shardViewQueryClient) executeDualPlan(ctx context.Context, source *types.PChannelInfoAssigned, response *viewpb.GetQueryPlanResponse, deadNodes map[int64]struct{}, params *shardExecParams) (winner branchResult) {
	timer := clientFanout.Begin()
	defer func() { timer.End(winner.err) }()
	executionCtx := contextutil.WithQueryWALReplica(ctx, source)
	mirror := response.GetMirror()
	target := mirror.GetTarget()
	if mirror.GetMode() != viewpb.MirrorExecution_RACE_FIRST_WIN || target.GetPlan() == nil || params.newAttempt == nil || hasDeadWorker(target.Plan.GetWorkNodes(), deadNodes) || (params.tryClaimExtra != nil && !params.tryClaimExtra()) {
		attempt := &shardBranchAttempt{beforeDispatch: params.beforeDispatch, dispatchNode: params.dispatchNode}
		if attempt.dispatchNode == nil && params.newAttempt != nil {
			attempt = params.newAttempt()
		}
		return s.executeBranch(executionCtx, source, response.GetPrimary(), attempt, params.cancelStreams)
	}
	timeout := time.Duration(mirror.GetWarmupTimeoutMs()) * time.Millisecond
	// Both plans can borrow the same payload bytes after restoration.
	executionCtx = context.WithValue(executionCtx, mirrorRaceKey{}, true)
	aCtx, cancelA := context.WithCancel(executionCtx)
	defer cancelA()
	bCtx, cancelB := context.WithCancel(context.WithoutCancel(executionCtx))
	// A filter RPC can still be in flight when the source wins. Subsequent
	// fanouts then run as background work without the old admission budget.
	var foreground atomic.Pointer[time.Time]
	if deadline, ok := ctx.Deadline(); ok {
		foreground.Store(&deadline)
		bCtx = context.WithValue(bCtx, mirrorDeadlineKey{}, &foreground)
	}
	// Buffered results let a canceled loser exit independently after the winner returns.
	type completion struct {
		result branchResult
		mirror bool
	}
	done := make(chan completion, 2)
	a, b := params.newAttempt(), params.newAttempt()
	go func() {
		done <- completion{result: s.executeBranch(aCtx, source, response.GetPrimary(), a, nil)}
	}()
	go func() {
		done <- completion{result: s.executeBranch(bCtx, source, target, b, nil), mirror: true}
	}()
	var primary, mirrorRes branchResult
	for remaining := 2; remaining > 0; remaining-- {
		select {
		case <-ctx.Done():
			cancelB()
			return branchResult{plan: &ShardPlan{ShardID: qviews.FromProtoShardID(response.GetPrimary().GetPlan().GetShardId())}, err: ctx.Err()}
		case completed := <-done:
			if err := ctx.Err(); err != nil {
				cancelB()
				completed.result.err = err
				return completed.result
			}
			if completed.mirror {
				mirrorRes = completed.result
			} else {
				primary = completed.result
			}
			if completed.result.err != nil {
				continue
			}
			if completed.mirror {
				cancelB()
				return completed.result
			}
			b.responses.discard()
			if remaining == 2 && timeout > 0 {
				foreground.Store(nil)
				deadline := time.AfterFunc(timeout, cancelB)
				go func() {
					<-done
					deadline.Stop()
					cancelB()
				}()
			} else {
				cancelB()
			}
			return completed.result
		}
	}
	cancelB()
	if isOverloadErr(primary.err) && !isOverloadErr(mirrorRes.err) && retryableQueryError(mirrorRes.err) {
		mirrorRes.otherFailure = &primary
		return mirrorRes
	}
	primary.otherFailure = &mirrorRes
	return primary
}

// executeGetQueryPlan preserves the requested snapshot or consistency level for Phase 1.
func (s *shardViewQueryClient) executeGetQueryPlan(
	ctx context.Context,
	targetShardID qviews.ShardID,
	planReq *viewpb.GetQueryPlanRequest,
	params *shardExecParams,
) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
	if params.mvcc != nil && params.barrierMVCC != 0 {
		return nil, nil, merr.WrapErrServiceInternalMsg("query specifies both executor MVCC and BarrierMVCC")
	}
	if params.mvcc != nil {
		planReq.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: proto.Clone(params.mvcc).(*viewpb.QueryPlanMVCC)}
	} else {
		barrier := params.barrierMVCC
		if barrier == 0 && params.consistencyLevel == commonpb.ConsistencyLevel_Customized {
			barrier = max(planReq.GetLegacySearchRequest().GetGuaranteeTimestamp(), planReq.GetLegacyRetrieveRequest().GetGuaranteeTimestamp())
		}
		if barrier != 0 {
			planReq.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: barrier}
		} else {
			planReq.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: params.consistencyLevel}
		}
	}
	var source *types.PChannelInfoAssigned
	resp, err := s.queryPlanClient.GetQueryPlan(contextutil.WithQueryWALReplicaSink(ctx, &source), targetShardID, planReq)
	return resp, source, err
}

// fanOutToWorkNodes dispatches Phase 2 to all work nodes concurrently.
// Uses errgroup.WithContext for fast-fail: if any node fails, gCtx is canceled
// and in-flight RPCs on other nodes are aborted. The caller (executeShard) then
// retries the entire shard.
//
// QN connection failures return promptly for replica reselection. SN assignment
// readiness remains owned by its WAL handler.
func (s *shardViewQueryClient) fanOutToWorkNodes(
	ctx context.Context,
	workNodes []qviews.WorkNode,
	plan *viewpb.QueryPlan,
	shardID qviews.ShardID,
	dispatchNode func(ctx context.Context, node qviews.WorkNode, plan *viewpb.QueryPlan, shardID qviews.ShardID) error,
) error {
	if foreground, ok := ctx.Value(mirrorDeadlineKey{}).(*atomic.Pointer[time.Time]); ok {
		if deadline := foreground.Load(); deadline != nil {
			ctx = contextutil.WithQueryQueueDeadline(ctx, *deadline)
		}
	}
	g, gCtx := errgroup.WithContext(ctx)
	for _, node := range workNodes {
		node := node
		g.Go(func() error {
			nodeTimer := clientDispatch.Begin()
			err := dispatchNode(gCtx, node, plan, shardID)
			nodeTimer.End(err)
			if err != nil {
				return &workNodeFailure{node: node, shardID: shardID, err: err}
			}
			return nil
		})
	}
	return g.Wait()
}

func legacySearchRequestForNode(plan *viewpb.QueryPlan, node qviews.WorkNode) *internalpb.SearchRequest {
	req := proto.Clone(plan.GetLegacySearchRequest()).(*internalpb.SearchRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.GetMvcc(), node)
	return req
}

func legacyRetrieveRequestForNode(plan *viewpb.QueryPlan, node qviews.WorkNode) *internalpb.RetrieveRequest {
	req := proto.Clone(plan.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.GetMvcc(), node)
	return req
}

func legacyMVCCForNode(mvcc *viewpb.QueryPlanMVCC, node qviews.WorkNode) uint64 {
	if mvcc == nil {
		return 0
	}
	if node.NodeType() == qviews.NodeTypeStreamingNode {
		return mvcc.GetGrowingTimetick()
	}
	return mvcc.GetTransformingTimetick()
}

func isEmptySuccessfulQueryResponse(resp *viewpb.QueryOnViewResponse) bool {
	result := resp.GetLegacyResults()
	if result == nil || !merr.Ok(result.GetStatus()) {
		return false
	}
	return result.GetAllRetrieveCount() == 0 &&
		typeutil.GetSizeOfIDs(result.GetIds()) == 0 &&
		len(result.GetFieldsData()) == 0 &&
		len(result.GetComputedResults()) == 0 &&
		result.GetFeatureBits() == 0 &&
		result.GetScannedRemoteBytes() == 0 &&
		result.GetScannedTotalBytes() == 0
}

// workNodesFromPlan converts proto QueryPlanWorkNode list to domain WorkNode types.
func workNodesFromPlan(plan *viewpb.QueryPlan) []qviews.WorkNode {
	nodes := make([]qviews.WorkNode, 0, len(plan.WorkNodes))
	for _, n := range plan.WorkNodes {
		switch v := n.Node.(type) {
		case *viewpb.QueryPlanWorkNode_QueryNode:
			nodes = append(nodes, qviews.NewQueryNode(v.QueryNode.NodeId))
		case *viewpb.QueryPlanWorkNode_StreamingNode:
			nodes = append(nodes, qviews.StreamingNode{PChannel: v.StreamingNode.Pchannel})
		}
	}
	return nodes
}

// workNodeFailure retains the worker identity without masking its error code.
type workNodeFailure struct {
	node    qviews.WorkNode
	shardID qviews.ShardID
	err     error
}

func (e *workNodeFailure) Error() string { return e.err.Error() }
func (e *workNodeFailure) Unwrap() error { return e.err }
func retryableQueryError(err error) bool {
	if ve := viewerror.AsViewError(err); ve != nil && ve.IsRetryable() {
		return true
	}
	return status.Code(err) == codes.Unavailable
}

var (
	clientPlan   = stage.New("proxy", "shard_query", "get_plan")
	clientFanout = stage.New("proxy", "shard_query", "fanout")
)

var clientDispatch = stage.New("proxy", "shard_query", "node_dispatch")
