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
	hedging            hedgeController
	queryHook          optimizers.QueryHook
	maxRetries         int
	loadChecks         *collectionLoadChecks
	breaker            *QueryViewCircuitBreaker
	ctx                context.Context
	cancel             context.CancelFunc
	queryPlanClient    QueryPlanClient
	queryServiceClient ViewQueryServiceClient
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
			s.restart = nil // Release the request and retry state on the ownership boundary.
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
	retryErrors      []error                   // Worker failures from previous whole-Proxy attempts.
	retryState       *shardRetryState          // Streaming keeps setup and receive retries in one budget.

	allowMirror  bool   // Only batch Search and Query can race a warmup plan.
	planHedgeOp  string // Shared by batch and stream planning. Empty for statistics.
	hedgeOp      string // Empty for statistics and hybrid streams.
	buildPlanReq func(string) *viewpb.GetQueryPlanRequest
	execute      func(context.Context, *plannedShard, *hedgeRound) (*ShardPlan, error)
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

type shardRetryState struct {
	// Physical WAL and logical QueryView replicas have independent budgets.
	lastWAL           *types.PChannelInfoAssigned
	planLoserWAL      *types.PChannelInfoAssigned // Only for immediate execution failover.
	refusedWAL        *types.PChannelInfoAssigned
	planOverload      error
	planExtraUsed     bool
	hasAlternativeWAL bool

	exclusionStarted time.Time
	attempts         int
	lastErr          error
	overload         error
	refusedReplica   int64
	lastReplica      int64
	hasAlternative   bool
	extraUsed        bool
	mirrorUsed       bool
	failedNodes      map[int64]localNodeExclusion
	failedViews      map[qviews.QueryViewKey]time.Time
}

func isOverloadErr(err error) bool {
	return errors.Is(ToMilvusError(err), merr.ErrServiceTooManyRequests)
}

// An overload shares its phase's extra slot with hedging. A retryable
// failure on the alternative must not enter admission or load waits.
func (r *shardRetryState) prepareRetry(err error, selected bool) error {
	if isOverloadErr(err) {
		if selected {
			if r.extraUsed || !r.hasAlternative {
				return err
			}
			r.extraUsed = true
			r.overload = err
			r.refusedReplica = r.lastReplica
		} else {
			if r.planExtraUsed || !r.hasAlternativeWAL {
				return err
			}
			r.planExtraUsed = true
			r.planOverload = err
			r.refusedWAL = r.lastWAL
		}
	} else if !selected && r.planOverload != nil && retryableQueryError(err) {
		// Includes ALL_CANDIDATES_EXCLUDED, before the ordinary admission wait.
		return r.planOverload
	} else if r.overload != nil && retryableQueryError(err) {
		return r.overload
	}
	r.lastErr = err
	return nil
}

// Only a locally rejected plan needs an immediate retry with fresh constraints.
var errStaleRouting = viewerror.NewAllCandidatesExcluded()

// executeShard runs Phase 1 + Phase 2 for a single shard with retry.
// GetQueryPlan selects a replica and its exact-schema View on the WAL owner.
//
// Shard-level retry handles ViewErrors (view invalidated, not found, etc.).
// Transport unavailability also asks the WAL owner to replan the shard.
func (s *shardViewQueryClient) executeShard(
	ctx context.Context, vchannel string, params *shardExecParams,
) (*ShardPlan, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := commonctx.MergeContext(ctx, s.ctx)
	defer cancel()
	var loadCheck *collectionLoadCheck
	defer func() {
		if loadCheck != nil {
			loadCheck.release()
		}
	}()
	r := params.retryState
	if r == nil {
		r = &shardRetryState{}
	}
	if r.failedNodes == nil {
		r.failedNodes = make(map[int64]localNodeExclusion)
		// A whole-request stream retry retains picker misses until that
		// revision changes. Confirmed losses and View failures use the breaker.
		for _, prior := range params.retryErrors {
			var worker *workNodeFailure
			var missing *viewerror.NodeSessionUnavailable
			if errors.As(prior, &worker) && worker.shardID.VChannel == vchannel && errors.As(worker.err, &missing) && !missing.Gone && missing.Changed != nil {
				if qn, ok := worker.node.(qviews.QueryNode); ok {
					r.failedNodes[qn.ID] = localNodeExclusion{changed: missing.Changed}
				}
			}
		}
		r.failedViews = make(map[qviews.QueryViewKey]time.Time)
	}
	lastErr := r.lastErr
	immediate := isOverloadErr(lastErr)
	for ; ; r.attempts++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !immediate && s.maxRetries > 0 && r.attempts >= s.maxRetries {
			return nil, lastErr
		}
		if !immediate && lastErr != nil && !viewerror.AsViewError(lastErr).IsAllCandidatesExcluded() {
			var pickerChanged <-chan struct{}
			var missing *viewerror.NodeSessionUnavailable
			if errors.As(lastErr, &missing) && !missing.Gone {
				pickerChanged = missing.Changed
			}
			timer := time.NewTimer(shardRetryInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-pickerChanged:
				timer.Stop()
			case <-timer.C:
			}
		}
		unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
		attemptCtx, routing := s.breaker.begin(ctx, vchannel, r.failedNodes, r.failedViews, unavailable, changed)
		immediate = false
		metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
		plan, err := s.executeRoutingAttempt(attemptCtx, vchannel, params, routing, r)
		if err == nil {
			r.attempts++
			return plan, nil
		}
		if err := r.prepareRetry(err, plan != nil); err != nil {
			return nil, err
		}
		lastErr = err
		if isOverloadErr(err) {
			immediate = true
			continue
		}
		ve := viewerror.AsViewError(err)
		if ve.IsAllCandidatesExcluded() {
			if r.exclusionStarted.IsZero() {
				r.exclusionStarted = time.Now()
			}
			remainingWait := s.breaker.cfg.MaxRoutingWait - time.Since(r.exclusionStarted)
			if remainingWait <= 0 {
				return nil, err
			}
			if err == errStaleRouting {
				r.attempts--
				continue
			}
			waitCtx, waitCancel := context.WithTimeout(ctx, remainingWait)
			waitErr := routing.wait(waitCtx)
			waitCancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if waitErr != nil {
				return nil, err
			}
			r.attempts-- // Admission waits are separate from failed execution attempts.
			continue
		}
		// Only Phase 1 absence checks load intent. Phase 2 failures are
		// attributed to the executed View and replan with its exclusion.
		if ve.IsViewNotFound() && plan == nil {
			if loadCheck == nil {
				loadCheck = s.loadChecks.acquire(params.collectionID)
			}
			if _, loadErr := loadCheck.check(ctx); loadErr != nil {
				return nil, loadErr
			}
			r.attempts--
			continue
		}
		if !retryableQueryError(err) {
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
	// Consume the previous plan's loser once, even if replanning fails.
	loser := retry.planLoserWAL
	retry.planLoserWAL = nil
	var planCtx context.Context
	if retry.refusedReplica != qviews.UnknownReplicaID && retry.refusedWAL == nil && loser != nil {
		planCtx = contextutil.WithExcludedQueryWALReplica(ctx, loser)
	} else {
		planCtx = contextutil.WithPreviousQueryWALReplica(ctx, retry.lastWAL)
		planCtx = contextutil.WithExcludedQueryWALReplica(planCtx, retry.refusedWAL)
	}
	if retry.refusedReplica != qviews.UnknownReplicaID || retry.planOverload != nil {
		planCtx = contextutil.WithFailFastQueryPlan(planCtx)
	}
	bypass := retry.planOverload != nil || retry.attempts > 0 || len(params.retryErrors) > 0
	planExtraUsed := &retry.planExtraUsed
	result := s.planShardWithHedge(planCtx, vchannel, params, routing, bypass, retry.refusedReplica, planExtraUsed)
	retry.hasAlternativeWAL = result.hasAlternativeWAL
	if result.err != nil {
		if result.attemptedWAL != nil {
			retry.lastWAL = result.attemptedWAL
		}
		return nil, result.err
	}
	primary, planLoserWAL := result.plan, result.loserWAL
	retry.lastWAL = primary.plan.walReplica
	retry.planLoserWAL = planLoserWAL
	retry.refusedWAL, retry.planOverload = nil, nil
	retry.lastReplica = primary.plan.ShardID.ReplicaID
	retry.hasAlternative = primary.hasAlternative
	// A mirror occupies the speculative execution slot. It leaves sequential
	// overload failover available after both branches have finished.
	if primary.mirror != nil {
		retry.mirrorUsed = true
	}
	var hedge *hedgeRound
	if retry.hasAlternative && !retry.mirrorUsed {
		key := hedgeKey{channel: vchannel, op: params.hedgeOp, consistency: params.consistencyLevel}
		hedge = s.hedging.round(key, &retry.extraUsed)
	}
	if hedge != nil {
		// Only the replan can spend the remaining planning slot during
		// execution. raceAttempts joins it before the next retry round.
		hedge.replan = func(ctx context.Context) planResult {
			ctx, secondary := s.hedgeRouting(ctx, vchannel, primary.routing)
			ctx = contextutil.WithFailFastQueryPlan(ctx)
			if planLoserWAL != nil {
				ctx = contextutil.WithExcludedQueryWALReplica(ctx, planLoserWAL)
			} else {
				ctx = contextutil.WithPreviousQueryWALReplica(ctx, primary.plan.walReplica)
			}
			return s.planShardWithHedge(ctx, vchannel, params, secondary, true, primary.plan.ShardID.ReplicaID, planExtraUsed)
		}
	}
	return params.execute(ctx, primary, hedge)
}

func (s *shardViewQueryClient) hedgeRouting(ctx context.Context, vchannel string, routing *routingAttempt) (context.Context, *routingAttempt) {
	unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
	metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
	return s.breaker.begin(ctx, vchannel, routing.failedNodes, routing.failedViews, unavailable, changed)
}

// Planners without a physical WAL directory cannot promise a different target.
type walReplicaAvailability interface {
	HasAlternativeWALReplica(context.Context, string) bool
}

func isStrongPlanRequest(params *shardExecParams) bool {
	return params.mvcc == nil && params.barrierMVCC == 0 && params.consistencyLevel == commonpb.ConsistencyLevel_Strong
}

type planResult struct {
	plan              *plannedShard
	err               error
	notDispatched     bool
	hasAlternativeWAL bool
	attemptedWAL      *types.PChannelInfoAssigned // Source of the selected error on failure.
	loserWAL          *types.PChannelInfoAssigned // Competing WAL on success, if dispatched.
}

func (s *shardViewQueryClient) planShardWithHedge(
	ctx context.Context, vchannel string, params *shardExecParams, routing *routingAttempt,
	bypass bool, excludeReplica int64, extraUsed *bool,
) planResult {
	availability, ok := s.queryPlanClient.(walReplicaAvailability)
	hasAlternative := ok && !*extraUsed && !isStrongPlanRequest(params) && availability.HasAlternativeWALReplica(ctx, vchannel)
	var hedge *hedgeRound
	if hasAlternative {
		key := hedgeKey{channel: vchannel, op: params.planHedgeOp, consistency: params.consistencyLevel}
		hedge = s.hedging.round(key, extraUsed)
	}

	var primaryWAL, hedgeWAL atomic.Pointer[types.PChannelInfoAssigned]
	result := raceHedge(ctx, hedge, func(ctx context.Context, speculative bool) attemptResult[*plannedShard] {
		sink, route := &primaryWAL, routing
		req := params.buildPlanReq(vchannel)
		if speculative {
			excluded := primaryWAL.Load()
			// A cold connection can delay the first pick past the timer.
			// Without a target we cannot guarantee a distinct WAL.
			if excluded == nil {
				return attemptResult[*plannedShard]{err: viewerror.NewAllCandidatesExcluded(), notDispatched: true}
			}
			sink = &hedgeWAL
			ctx = contextutil.WithExcludedQueryWALReplica(ctx, excluded)
			ctx, route = s.hedgeRouting(ctx, vchannel, routing)
			// The builder borrows the caller's immutable legacy request. Give
			// the concurrent RPC its own payload as well as a fresh envelope.
			req = proto.Clone(req).(*viewpb.GetQueryPlanRequest)
		}
		ctx = contextutil.WithQueryWALReplicaAttemptSink(ctx, sink)
		plan, err := s.planShard(ctx, req, params, route, bypass || speculative, excludeReplica)
		// The WAL handler records every RPC, even one rejected remotely with
		// ALL_CANDIDATES_EXCLUDED. A local miss leaves the sink empty.
		return attemptResult[*plannedShard]{value: plan, err: err, notDispatched: ok && err != nil && sink.Load() == nil}
	})
	selected, other := primaryWAL.Load(), hedgeWAL.Load()
	if result.hedge {
		selected, other = other, selected
	}
	if result.err != nil {
		return planResult{err: result.err, attemptedWAL: selected, hasAlternativeWAL: hasAlternative, notDispatched: result.notDispatched && other == nil}
	}
	// Transport failover can move the primary onto the hedge's WAL.
	if other != nil && selected != nil && other.Node.ServerID == selected.Node.ServerID &&
		other.Channel.WALReplicaID == selected.Channel.WALReplicaID {
		other = nil
	}
	return planResult{plan: result.value, loserWAL: other, hasAlternativeWAL: hasAlternative}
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
		_, latest := s.breaker.begin(ctx, vchannel, routing.failedNodes, routing.failedViews, unavailable, changed)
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
func isQueryInputError(err error) bool {
	return merr.GetErrorType(err) == merr.InputError || merr.GetErrorType(ToMilvusError(err)) == merr.InputError
}

func retryableQueryError(err error) bool {
	if err == nil || isQueryInputError(err) {
		return false
	}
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
