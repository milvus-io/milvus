package queryclient

import (
	"context"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/reducer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// shardViewQueryClient executes two-phase queries at the shard granularity.
// It owns consistency routing, Phase 1 (GetQueryPlan),
// Phase 2 (SearchOnView/QueryOnView) dispatch, and shard-level retry.
//
// Search and Query use the existing batch executeShard path. SearchStreams
// opens one request-scoped per-vchannel ReduceStream per Search sub-request.
type shardViewQueryClient struct {
	queryHook          optimizers.QueryHook
	maxRetries         int
	loadChecks         *collectionLoadChecks
	breaker            *QueryViewCircuitBreaker
	ctx                context.Context
	cancel             context.CancelFunc
	queryPlanClient    QueryPlanClient
	queryServiceClient ViewQueryServiceClient
}

// workerReduceStream merges attempt-local search metadata once.
type workerReduceStream[T any] struct {
	reduce.ReduceStream[T]
	onFirstChunk func(T) error // Adds attempt-local Search metadata exactly once.
}

func (s *workerReduceStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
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
			s.restart = nil // Release the request and retry state on the ownership boundary.
			return chunk, nil
		}
		if s.emitted || s.restart == nil || !canRestartStream(err) {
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
	ctx, cancel := context.WithCancel(context.Background())
	s := &shardViewQueryClient{
		maxRetries:         maxRetries,
		loadChecks:         newCollectionLoadChecks(nil),
		breaker:            NewQueryViewCircuitBreaker(QueryViewCircuitBreakerConfig{}),
		ctx:                ctx,
		cancel:             cancel,
		queryPlanClient:    queryPlanClient,
		queryServiceClient: queryServiceClient,
	}
	s.queryServiceClient = &circuitBreakingViewClient{owner: s, inner: queryServiceClient}
	return s
}

func (s *shardViewQueryClient) Close() { s.cancel() }

const shardRetryInterval = 100 * time.Millisecond

// ShardSearchRequest contains the parameters for a shard-level search execution.
type ShardSearchRequest struct {
	TotalChannelNum int32
	VChannel        string
	Req             *internalpb.SearchRequest
	MVCC            *viewpb.QueryPlanMVCC
	BarrierMVCC     uint64
	Reducer         reducer.SearchResultReducer
	wholeRetry      bool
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
	wholeRetry     bool
	setupCtx       context.Context          // Cancels initial shard setup if another vchannel fails.
	registerCancel func(context.CancelFunc) // Registers worker cancellation during initial setup only.
}

// ============================================================================
// Shared shard execution framework
// ============================================================================

// shardExecParams parameterizes the per-shard Phase 1 + Phase 2 execution.
// Search and Query use executeShard with these callbacks.
type shardExecParams struct {
	collectionID     int64                     // Collection used for load-state checks.
	consistencyLevel commonpb.ConsistencyLevel // Consistency requested when MVCC is not supplied.
	mvcc             *viewpb.QueryPlanMVCC     // Optional executor snapshot retained by the caller.
	barrierMVCC      uint64                    // Optional consistency barrier, exclusive with mvcc.
	wholeRetry       bool                      // Legacy whole-Proxy retries bypass handoff.
	retryState       *shardRetryState          // Streaming keeps setup and receive retries in one budget.

	allowMirror  bool // Only batch Search and Query can race a warmup plan.
	hybrid       bool // Hybrid sub-searches share setup and cannot restart independently.
	buildPlanReq func(string) *viewpb.GetQueryPlanRequest
	execute      func(context.Context, *plannedShard) (*ShardPlan, error)
}

// Each Phase 1 result owns its worker plan, routing observations and WAL binding.
type plannedShard struct {
	response       *viewpb.PlannedQuery
	mirror         *viewpb.MirrorExecution
	hasAlternative bool
	plan           *ShardPlan
	routing        *routingAttempt
}

func (p *plannedShard) executionContext(ctx context.Context) context.Context {
	return context.WithValue(contextutil.WithQueryWALReplica(ctx, p.plan.walReplica), routingAttemptKey{}, p.routing)
}

// This state follows one shard across stream setup and pre-output restarts.
// Hard exclusions and all counters live in the shared request context.
type shardRetryState struct {
	retry          *QueryRetryContext
	key            logicalShard
	lastReplica    int64
	hasAlternative bool
	overload       error
	replanning     bool
}

func waitForRetry(ctx context.Context, delay time.Duration, changed <-chan struct{}) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
	case <-timer.C:
	}
	return nil
}

func retryJitter() time.Duration {
	return 30*time.Millisecond + rand.N(50*time.Millisecond)
}

func (r *shardRetryState) prepareRetry(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return selectFailure(ctx, []error{err})
	}
	class := classifyQueryError(err)
	if r.overload != nil {
		// The single switch is fail-fast, including alternate admission
		// failures. A terminal or schema error still takes precedence.
		if class == queryQNOverload || retryableQueryError(err) {
			return r.overload
		}
		return err
	}
	switch class {
	case queryQNOverload:
		if !r.hasAlternative || !r.retry.consumeShard(r.key, true) {
			return err
		}
		r.overload = err
	case queryViewFailure, queryNodeFailure, queryTransient:
		if class != queryTransient && !r.hasAlternative {
			// An independent Q4 on a sibling must not delay the selected
			// Q2 retry. With no alternative there is no soft node to avoid.
			r.retry.takeTransient(r.key)
		}
		if r.retry.ShardAttempts(r.key.collectionID, r.key.vchannel) >= r.retry.maxShardAttempts {
			return err
		}
	default:
		return err
	}
	return nil
}

// Only a locally rejected plan needs an immediate retry with fresh constraints.
var errStaleRouting = viewerror.NewAllCandidatesExcluded()

// executeShard charges submitted executions, including a single overload
// switch. Waiting for routing constraints or load intent does not spend them.
func (s *shardViewQueryClient) executeShard(ctx context.Context, vchannel string, params *shardExecParams) (*ShardPlan, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := commonctx.MergeContext(s.withRetryContext(ctx), s.ctx)
	defer cancel()
	r := params.retryState
	if r == nil {
		r = &shardRetryState{}
	}
	r.retry, r.key = QueryRetryContextFromContext(ctx), logicalShard{params.collectionID, vchannel}
	if r.overload == nil && r.retry.ShardAttempts(params.collectionID, vchannel) >= r.retry.maxShardAttempts {
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	var loadCheck *collectionLoadCheck
	stalls := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		transient := r.retry.takeTransient(r.key)
		if transient != nil && len(transient.avoid) == 0 {
			// A sole QN must stay eligible. A picker change may wake this
			// short backoff even if it occurred before the RPC returned.
			if err := waitForRetry(ctx, retryJitter(), transient.changed); err != nil {
				return nil, err
			}
		}
		unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
		attemptCtx, routing := s.breaker.begin(ctx, vchannel, unavailable, changed)
		soft := false
		if transient != nil {
			for _, node := range transient.avoid {
				if !slices.Contains(routing.constraints.ExcludedQueryNodeIds, node) {
					routing.constraints.ExcludedQueryNodeIds = append(routing.constraints.ExcludedQueryNodeIds, node)
					soft = true
				}
			}
		}
		metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
		plan, err := s.executeRoutingAttempt(attemptCtx, vchannel, params, routing, r)
		if err == nil {
			return plan, nil
		}
		if plan != nil || r.overload != nil {
			if err := r.prepareRetry(ctx, err); err != nil {
				return nil, err
			}
			stalls = 0
			continue
		}
		// Phase 1 has no worker attribution. In particular, an exhausted
		// WAL group never authorizes switching a QueryView replica.
		switch classifyQueryError(err) {
		case queryExcluded:
			stalls++
			if soft {
				// The hint may be stale. Drop the one-shot avoidance without
				// entering the hard exclusion wait for a sole healthy replica.
				if err := waitForRetry(ctx, retryJitter(), changed); err != nil {
					return nil, err
				}
				continue
			}
			if err == errStaleRouting && stalls == 1 {
				continue
			}
			if waitErr := routing.waitForAdmission(ctx, err, stalls); waitErr != nil {
				return nil, waitErr
			}
		case queryViewFailure, queryNodeFailure:
			if viewerror.AsViewError(err).IsViewNotFound() {
				if loadCheck == nil {
					loadCheck = s.loadChecks.acquire(params.collectionID)
					defer loadCheck.release()
				}
				if _, loadErr := loadCheck.check(ctx); loadErr != nil {
					return nil, loadErr
				}
			} else if !r.retry.consumeShard(r.key, false) || r.retry.ShardAttempts(params.collectionID, vchannel) >= r.retry.maxShardAttempts {
				return nil, err
			}
			if err := waitForRetry(ctx, shardRetryInterval, changed); err != nil {
				return nil, err
			}
		default:
			return nil, err
		}
	}
}

func retainShardPlan(response *viewpb.PlannedQuery, shardID qviews.ShardID, workNodes []qviews.WorkNode, walReplica *types.PChannelInfoAssigned) *ShardPlan {
	plan := response.GetPlan()
	retained := &ShardPlan{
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

// A non-nil result on failure distinguishes an executed View from a Phase 1
// failure. Successful streams retain their workers until Close.
func (s *shardViewQueryClient) executeRoutingAttempt(ctx context.Context, vchannel string, params *shardExecParams, routing *routingAttempt, retry *shardRetryState) (*ShardPlan, error) {
	var exclude int64
	if retry.overload != nil {
		ctx = contextutil.WithFailFastQueryPlan(ctx)
		exclude = retry.lastReplica
	}
	bypass := retry.replanning || params.wholeRetry || routing.retry.bypassHandoff(retry.key)
	retry.replanning = true
	primary, err := s.planShard(ctx, params.buildPlanReq(vchannel), params, routing, bypass, exclude)
	if err != nil {
		return nil, err
	}
	// The overload switch reserved its execution slot before replanning.
	if retry.overload == nil && !routing.retry.consumeShard(retry.key, false) {
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	retry.lastReplica = primary.plan.ShardID.ReplicaID
	routing.collectionID, routing.hasAlternative = params.collectionID, primary.hasAlternative
	plan, err := params.execute(ctx, primary)
	if err == nil {
		plan.hasAlternative = primary.hasAlternative
	}
	retry.hasAlternative = primary.hasAlternative
	return plan, err
}

func (s *shardViewQueryClient) planShard(ctx context.Context, planReq *viewpb.GetQueryPlanRequest, params *shardExecParams, routing *routingAttempt, bypass bool, exclude int64) (*plannedShard, error) {
	vchannel := planReq.GetVchannel()
	if exclude != qviews.UnknownReplicaID {
		routing.constraints.ExcludedReplicaIds = []int64{exclude}
	}
	planReq.RoutingConstraints = routing.constraints
	planReq.BypassHandoff = bypass
	planReq.PrimaryOnly = bypass || !params.allowMirror
	planTimer := clientPlan.Begin()
	response, source, err := s.executeGetQueryPlan(ctx, vchannel, planReq, params)
	planTimer.End(err)
	if err != nil {
		return nil, err
	}
	plan := response.GetPrimary().GetPlan()
	// Defensive against a stale/local provider: never dispatch a known excluded
	// worker. SN itself filters before executing any inline growing work.
	exclusions := qviews.NewQueryRoutingExclusions(vchannel, routing.constraints)
	if exclusions.ExcludesPlan(plan) {
		return nil, viewerror.NewAllCandidatesExcluded()
	}
	// Only rebuild if observations changed while the SN was planning.
	if routing.stale() {
		unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
		_, latest := s.breaker.begin(ctx, vchannel, unavailable, changed)
		exclusions = qviews.NewQueryRoutingExclusions(vchannel, latest.constraints)
		if exclusions.ExcludesPlan(plan) {
			return nil, errStaleRouting
		}
	}
	mirror := response.GetMirror()
	if planReq.PrimaryOnly || mirror.GetMode() != viewpb.MirrorExecution_RACE_FIRST_WIN || mirror.GetTarget().GetPlan() == nil || exclusions.ExcludesPlan(mirror.Target.Plan) {
		response.Mirror = nil
	}
	if err := qviews.RestoreQueryPlanPayloads(response, planReq); err != nil {
		return nil, err
	}

	shardID := qviews.FromProtoShardID(plan.ShardId)
	return &plannedShard{
		response: response.Primary, mirror: response.Mirror, hasAlternative: response.GetRoutingHints().GetHasAlternativeReplica(),
		plan: retainShardPlan(response.Primary, shardID, workNodesFromPlan(plan), source), routing: routing,
	}, nil
}

// executeGetQueryPlan preserves the requested snapshot or consistency level for Phase 1.
func (s *shardViewQueryClient) executeGetQueryPlan(
	ctx context.Context,
	vchannel string,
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
	resp, err := s.queryPlanClient.GetQueryPlan(contextutil.WithQueryWALReplicaSink(ctx, &source), vchannel, planReq)
	return resp, source, err
}

// fanOutToWorkNodes dispatches Phase 2 to all work nodes concurrently.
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
	return fanOut(ctx, len(workNodes), func(ctx context.Context, i int) error {
		nodeTimer := clientDispatch.Begin()
		err := dispatchNode(ctx, workNodes[i], plan, shardID)
		nodeTimer.End(err)
		return err
	})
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

var (
	clientPlan   = stage.New("proxy", "shard_query", "get_plan")
	clientFanout = stage.New("proxy", "shard_query", "fanout")
)

var clientDispatch = stage.New("proxy", "shard_query", "node_dispatch")
