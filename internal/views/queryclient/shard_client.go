package queryclient

import (
	"context"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/lbstats"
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

// SelectionConfig is a snapshot shared by all attempts of a shard execution.
type SelectionConfig struct {
	LatencyWeighted bool
	Decay           time.Duration
	MinShare        float64
	HedgeEnabled    bool
	HedgeMinDelay   time.Duration
}

func (s *shardViewQueryClient) selectionConfig() SelectionConfig {
	var cfg SelectionConfig
	if s.config != nil {
		cfg = s.config()
	}
	if cfg.Decay <= 0 {
		cfg.Decay = 10 * time.Second
	}
	if math.IsNaN(cfg.MinShare) || cfg.MinShare <= 0 || cfg.MinShare >= 1 {
		cfg.MinShare = 0.001
	}
	if cfg.HedgeMinDelay <= 0 {
		cfg.HedgeMinDelay = 200 * time.Millisecond
	}
	return cfg
}

// shardViewQueryClient executes two-phase queries at the shard granularity.
// It owns consistency routing, Phase 1 (GetQueryPlan),
// Phase 2 (SearchOnView/QueryOnView) dispatch, and shard-level retry.
//
// Search and Query use the existing batch executeShard path. SearchStreams
// opens one request-scoped per-vchannel ReduceStream per Search sub-request.
type shardViewQueryClient struct {
	selector           RouteSelector
	config             func() SelectionConfig
	stats              *qnStatsStore
	retryBudget        *lbstats.RetryBudget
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
	stats := &qnStatsStore{}
	s := &shardViewQueryClient{
		selector:           latencyWeightedSelector{stats: stats},
		stats:              stats,
		retryBudget:        lbstats.NewRetryBudget(),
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
	round           *hybridReceiveRound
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
	selection        SelectionConfig
	streaming        bool
	collectionID     int64                     // Collection used for load-state checks.
	consistencyLevel commonpb.ConsistencyLevel // Consistency requested when MVCC is not supplied.
	mvcc             *viewpb.QueryPlanMVCC     // Optional executor snapshot retained by the caller.
	barrierMVCC      uint64                    // Optional consistency barrier, exclusive with mvcc.
	wholeRetry       bool                      // Legacy whole-Proxy retries bypass handoff.
	retryState       *shardRetryState          // Streaming keeps setup and receive retries in one budget.

	allowMirror  bool // Only batch Search and Query can race a warmup plan.
	round        *hybridReceiveRound
	hybrid       bool // Hybrid sub-searches share setup and cannot restart independently.
	buildPlanReq func(string) *viewpb.GetQueryPlanRequest
	execute      func(context.Context, *plannedShard) (*ShardPlan, error)
}

// Each Phase 1 result owns its worker plan, routing observations and WAL binding.
type plannedShard struct {
	response            *executionPlan
	mirror              *CandidateRoute
	warmupTimeoutMs     int64
	hasDifferentReplica bool
	plan                *ShardPlan
	routing             *routingAttempt
}

func (p *plannedShard) executionContext(ctx context.Context) context.Context {
	return context.WithValue(contextutil.WithQueryWALReplica(ctx, p.plan.walReplica), routingAttemptKey{}, p.routing)
}

// This state follows one shard across stream setup and pre-output restarts.
// Hard exclusions and all counters live in the shared request context.
type shardRetryState struct {
	retry *QueryRetryContext
	key   logicalShard

	hasDifferentReplica    bool
	overload               error
	forcedExcludeReplicaID int64
	fromOverloadSwitch     bool
	attemptStarted         time.Time
	replanning             bool
	denied                 bool
	previous               *routingAttempt
	resolved               *ResolvedPlan
	tried                  map[qviews.QueryViewKey]struct{}
	replicas               map[int64]struct{}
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

// decideRetry leaves candidate admission, waits and token consumption to the
// caller. An overload switch is always the last attempt.
func decideRetry(class queryErrorClass, switched, alternative, exhausted bool) (retry, charge bool) {
	if switched || exhausted {
		return false, false
	}
	switch class {
	case queryQNOverload:
		return alternative, alternative
	case queryNodeFailure, queryTransient:
		return true, true
	case queryViewFailure:
		return true, false
	default:
		return false, false
	}
}

func (r *shardRetryState) prepareRetry(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return selectFailure(ctx, []error{err})
	}
	class := classifyQueryError(err)
	exhausted := r.retry.ShardAttempts(r.key.collectionID, r.key.vchannel) >= r.retry.maxShardAttempts
	retry, charge := decideRetry(class, r.overload != nil, r.hasDifferentReplica, exhausted)
	if !retry {
		if r.overload != nil && (class == queryQNOverload || retryableQueryError(err)) {
			return r.overload
		}
		return err
	}
	if class == queryQNOverload {
		r.overload = err
		r.fromOverloadSwitch = true
	}
	if (class == queryNodeFailure || class == queryViewFailure) && !r.hasDifferentReplica {
		// An independent Q4 on a sibling must not delay the selected Q2 retry.
		r.retry.takeTransient(r.key)
	}
	if charge {
		r.retry.markCharge(r.key, err)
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
		params.retryState = r
	}
	r.retry, r.key = QueryRetryContextFromContext(ctx), logicalShard{params.collectionID, vchannel}
	if params.hybrid {
		if pending := r.retry.takeOverload(r.key); pending != nil {
			r.overload = pending.err
			r.forcedExcludeReplicaID = pending.replicaID
			r.fromOverloadSwitch = true
		}
	}
	if r.overload == nil && r.retry.ShardAttempts(params.collectionID, vchannel) >= r.retry.maxShardAttempts {
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	started := time.Now()
	if !params.streaming {
		params.selection = s.selectionConfig()
	}
	if r.retry.TryMarkDeposited(r.key) {
		s.retryBudget.Deposit(started)
	}
	ctx = context.WithValue(ctx, qnScopeKey{}, qnScope{params.collectionID, params.selection.Decay})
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
		r.attemptStarted = time.Now()
		plan, err := s.executeRoutingAttempt(attemptCtx, vchannel, params, routing, r)
		if err == nil {
			if !params.streaming {
				now := time.Now()
				s.stats.recordShard(params.collectionID, now, now.Sub(started), params.selection.Decay)
			}
			return plan, nil
		}
		if r.denied {
			return nil, err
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
		switch class := classifyQueryError(err); class {
		case queryExcluded:
			stalls++
			if soft {
				// A remaining route may share the transient worker. Drop the one-shot avoidance without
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
			} else {
				if !r.retry.consumeShard(r.key, false) || r.retry.ShardAttempts(params.collectionID, vchannel) >= r.retry.maxShardAttempts {
					return nil, err
				}
				if class == queryNodeFailure {
					r.retry.markCharge(r.key, err)
				}
			}
			if err := waitForRetry(ctx, shardRetryInterval, changed); err != nil {
				return nil, err
			}
		default:
			return nil, err
		}
	}
}

func (s *shardViewQueryClient) selectLocal(ctx context.Context, r *shardRetryState, routing *routingAttempt, params *shardExecParams, bypass bool) (SelectionResult, bool) {
	var failed map[int64]struct{}
	if r.previous != nil {
		r.retry.mu.Lock()
		failed, r.previous.failedWorkers = r.previous.failedWorkers, nil
		r.retry.mu.Unlock()
		r.previous = nil
	}
	return s.selector.Select(ctx, r.resolved, RouteFilter{
		selection:        params.selection,
		FailedQueryNodes: failed,
		Exclusions:       qviews.NewQueryRoutingExclusions(r.key.vchannel, routing.constraints),
		TriedRoutes:      r.tried, TriedReplicas: r.replicas,
		AllowMirror: params.allowMirror, BypassHandoff: bypass,
		RequireNewReplica: r.overload != nil,
	})
}

func (s *shardViewQueryClient) planShard(ctx context.Context, vchannel string, params *shardExecParams, routing *routingAttempt, r *shardRetryState, bypass bool) error {
	req := params.buildPlanReq(vchannel)
	req.PrimaryOnly = bypass || !params.allowMirror
	req.RoutingConstraints = routing.constraints
	if !bypass {
		req.RoutingConstraints = nil
		if len(routing.gone) > 0 {
			req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: routing.gone}
		}
	}
	timer := clientPlan.Begin()
	resp, source, err := s.executeGetQueryPlan(ctx, vchannel, req, params)
	timer.End(err)
	if err != nil {
		return err
	}
	plan, err := resolvePlan(req, resp, source)
	if err != nil {
		return err
	}
	r.resolved = plan
	r.tried = make(map[qviews.QueryViewKey]struct{})
	r.replicas = make(map[int64]struct{})
	// Preserve the failed replica across fresh plans, including RO fallback.
	if r.forcedExcludeReplicaID != 0 {
		r.replicas[r.forcedExcludeReplicaID] = struct{}{}
	}
	return nil
}

// Keep the same response across local retries and pre-output stream restarts.
// A refresh replaces both the route set and its physical WAL source.
func (s *shardViewQueryClient) executeRoutingAttempt(ctx context.Context, vchannel string, params *shardExecParams, routing *routingAttempt, r *shardRetryState) (*ShardPlan, error) {
	bypass := r.replanning || params.wholeRetry || r.retry.bypassHandoff(r.key)
	r.replanning = true
	var pick SelectionResult
	var ok bool
	if r.resolved != nil {
		pick, ok = s.selectLocal(ctx, r, routing, params, true)
		if !ok && r.overload != nil {
			return nil, r.overload
		}
	}
	if !ok {
		r.resolved = nil
		for pass := 0; pass < 2; pass++ {
			if err := s.planShard(ctx, vchannel, params, routing, r, bypass); err != nil {
				return nil, err
			}
			if routing.stale() {
				unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
				ctx, routing = s.breaker.begin(ctx, vchannel, unavailable, changed)
			}
			pick, ok = s.selectLocal(ctx, r, routing, params, bypass)
			if ok {
				break
			}
			source := r.resolved.WALReplica
			r.resolved = nil
			if pass > 0 {
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			if source != nil && source.Channel.AccessMode == types.AccessModeRO {
				ctx = contextutil.WithWriterFirstQueryPlan(ctx, source)
			} else if bypass {
				return nil, errStaleRouting
			}
			bypass = true
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	admitted, denied := r.retry.admitShard(r.key, r.overload != nil, s.retryBudget)
	if denied != nil {
		r.denied = true
		return nil, denied
	}
	if !admitted {
		if r.overload != nil {
			return nil, r.overload
		}
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	r.tried[pick.Primary.key()] = struct{}{}
	r.replicas[pick.Primary.ShardID.ReplicaID] = struct{}{}
	if pick.Mirror != nil {
		r.tried[pick.Mirror.key()] = struct{}{}
	}
	r.previous = routing
	primary := pick.Primary.prepare(routing)
	primary.mirror, primary.warmupTimeoutMs = pick.Mirror, pick.WarmupTimeoutMs
	primary.hasDifferentReplica = pick.HasDifferentReplica

	routing.collectionID, routing.hasDifferentReplica = params.collectionID, pick.HasDifferentReplica
	plan, err := params.execute(ctx, primary)
	if err == nil {
		plan.hasDifferentReplica = primary.hasDifferentReplica
	}
	r.hasDifferentReplica = primary.hasDifferentReplica
	return plan, err
}

// An empty slot explicitly disables speculative planning for statistics.
type planHedgeSlot struct {
	retry *QueryRetryContext
	key   logicalShard
}

func (s planHedgeSlot) Available() bool {
	return s.retry != nil && s.retry.CanClaimPlanHedge(s.key)
}

func (s planHedgeSlot) TryClaim() bool {
	return s.retry != nil && s.retry.TryClaimPlanHedge(s.key)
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
	var slot planHedgeSlot
	if planReq.GetStatisticsRequest() == nil {
		slot = planHedgeSlot{QueryRetryContextFromContext(ctx), logicalShard{params.collectionID, vchannel}}
	}
	ctx = contextutil.WithQueryPlanHedgeSlot(ctx, slot)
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
	plan *executionPlan,
	shardID qviews.ShardID,
	dispatchNode func(ctx context.Context, node qviews.WorkNode, plan *executionPlan, shardID qviews.ShardID) error,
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

func legacySearchRequestForNode(plan *executionPlan, node qviews.WorkNode) *internalpb.SearchRequest {
	req := proto.Clone(plan.GetLegacySearchRequest()).(*internalpb.SearchRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
	return req
}

func legacyRetrieveRequestForNode(plan *executionPlan, node qviews.WorkNode) *internalpb.RetrieveRequest {
	req := proto.Clone(plan.GetLegacyRetrieveRequest()).(*internalpb.RetrieveRequest)
	req.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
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

var (
	clientPlan   = stage.New("proxy", "shard_query", "get_plan")
	clientFanout = stage.New("proxy", "shard_query", "fanout")
)

var clientDispatch = stage.New("proxy", "shard_query", "node_dispatch")
