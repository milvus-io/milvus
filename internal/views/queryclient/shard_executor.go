package queryclient

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/reducer"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	commonctx "github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *shardExecutor) selectionConfig() SelectionConfig { return ha.Snapshot(s.config) }

// shardExecutor executes two-phase queries at the shard granularity.
// It owns consistency routing, Phase 1 (GetQueryPlan),
// Phase 2 (SearchOnView/QueryOnView) dispatch, and shard-level retry.
//
// Search and Query use the existing batch executeShard path. SearchStreams
// opens one request-scoped per-vchannel ReduceStream per Search sub-request.
type shardExecutor struct {
	selector    routing.Selector
	config      func() SelectionConfig
	qnStats     *routing.QNStats
	retryBudget *ha.RetryBudget
	queryHook   optimizers.QueryHook
	maxRetries  int
	loadChecks  *collectionLoadChecks
	breaker     *CircuitBreaker
	ctx         context.Context
	cancel      context.CancelFunc
	wal         *wal.Router
	qn          QueryNodeTransport
	hitRoutes   *searchHitRoutes
}

func newShardExecutor(cfg Config, sn StreamingNodeTransport, qn QueryNodeTransport) *shardExecutor {
	ctx, cancel := context.WithCancel(context.Background())
	stats := routing.NewQNStats()
	breaker := cfg.CircuitBreaker
	if breaker == nil {
		breaker = routing.NewCircuitBreaker(routing.CircuitBreakerConfig{})
	}
	return &shardExecutor{
		wal: wal.NewRouter(sn, cfg.SelectionConfig), qn: qn,
		selector: routing.NewLatencyWeightedSelector(stats), qnStats: stats,
		retryBudget: ha.NewRetryBudget(), maxRetries: cfg.MaxRetries,
		queryHook: cfg.QueryHook, config: cfg.SelectionConfig,
		loadChecks: newCollectionLoadChecks(cfg.LoadInfoClient),
		breaker:    breaker, ctx: ctx, cancel: cancel,
	}
}

func (s *shardExecutor) Close() { s.cancel() }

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

// This state follows one shard across stream setup and pre-output restarts.
// Hard exclusions and all counters live in the shared request context.
type shardRetryState struct {
	retry *QueryRetryContext
	key   logicalShard

	hasDifferentReplica bool
	overload            *overloadRetry
	attemptStarted      time.Time
	replanning          bool
	denied              bool
	previous            *dispatchObservation
	resolved            *routing.ResolvedPlan
	tried               map[qviews.QueryViewKey]struct{}
	replicas            map[int64]struct{}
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
	exhausted := r.retry.exhausted(r.key)
	retry, charge := decideRetry(class, r.overload != nil, r.hasDifferentReplica, exhausted)
	if !retry {
		if r.overload != nil && (class == queryQNOverload || retryableQueryError(err)) {
			return r.overload.err
		}
		return err
	}
	if class == queryQNOverload {
		r.overload = &overloadRetry{err: err}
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
func (s *shardExecutor) executeShard(ctx context.Context, vchannel string, params *shardExecParams) (*ShardPlan, error) {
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
			r.overload = pending
		}
	}
	if r.overload == nil && r.retry.exhausted(r.key) {
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	started := time.Now()
	if !params.streaming {
		params.selection = s.selectionConfig()
	}
	if r.retry.TryMarkDeposited(r.key) {
		s.retryBudget.Deposit(started)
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
		unavailable, changed := s.qn.UnavailableNodes()
		attempt := beginRoutingAttempt(ctx, s.breaker, vchannel, unavailable, changed)
		soft := false
		if transient != nil {
			for _, node := range transient.avoid {
				if !slices.Contains(attempt.constraints.ExcludedQueryNodeIds, node) {
					attempt.constraints.ExcludedQueryNodeIds = append(attempt.constraints.ExcludedQueryNodeIds, node)
					soft = true
				}
			}
		}
		metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
		r.attemptStarted = time.Now()
		plan, err := s.executeRoutingAttempt(ctx, vchannel, params, attempt, r)
		if err == nil {
			if !params.streaming {
				now := time.Now()
				s.qnStats.RecordShard(params.collectionID, now, now.Sub(started), params.selection.Decay)
			}
			return plan, nil
		}
		if r.denied || r.retry.inCorrectnessFallback() {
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
			if waitErr := attempt.waitForAdmission(ctx, err, stalls); waitErr != nil {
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
				if !r.retry.consumeShard(r.key, false) || r.retry.exhausted(r.key) {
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

// Keep the same response across local retries and pre-output stream restarts.
// A refresh replaces both the route set and its physical WAL source.
func (s *shardExecutor) executeRoutingAttempt(ctx context.Context, vchannel string, params *shardExecParams, attempt *routingAttempt, r *shardRetryState) (*ShardPlan, error) {
	bypass := r.replanning || params.wholeRetry || r.retry.bypassHandoff(r.key)
	r.replanning = true
	var pick routing.SelectionResult
	var ok bool
	if r.resolved != nil {
		pick, ok = s.selectLocal(ctx, r, attempt, params, true)
		if !ok && r.overload != nil {
			return nil, r.overload.err
		}
	}
	if !ok {
		r.resolved = nil
		opts := wal.PlanOptions{FailFast: r.overload != nil || r.retry.inCorrectnessFallback()}
		for pass := 0; pass < 2; pass++ {
			if err := s.planShard(ctx, vchannel, params, attempt, r, bypass, opts); err != nil {
				if r.overload != nil && ctx.Err() == nil {
					return nil, r.overload.err
				}
				return nil, err
			}
			if attempt.stale() {
				unavailable, changed := s.qn.UnavailableNodes()
				attempt = beginRoutingAttempt(ctx, s.breaker, vchannel, unavailable, changed)
			}
			pick, ok = s.selectLocal(ctx, r, attempt, params, bypass)
			if ok {
				break
			}
			source := r.resolved.WALReplica
			r.resolved = nil
			if pass > 0 {
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			if source != nil && source.Channel.AccessMode == types.AccessModeRO {
				opts = wal.PlanOptions{WriterFirst: true, FailFast: true, PreviousReplica: source}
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
			return nil, r.overload.err
		}
		return nil, merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)
	}
	r.tried[pick.Primary.Key()] = struct{}{}
	r.replicas[pick.Primary.ShardID.ReplicaID] = struct{}{}
	if pick.Mirror != nil {
		r.tried[pick.Mirror.Key()] = struct{}{}
	}
	primary := prepareAttempt(pick.Primary, attempt, qnScope{params.collectionID, params.selection.Decay}, pick.HasDifferentReplica)
	r.previous = primary.opts.observation
	primary.mirror, primary.warmupTimeoutMs = pick.Mirror, pick.WarmupTimeoutMs
	plan, err := params.execute(ctx, primary)
	if err == nil {
		plan.hasDifferentReplica = primary.hasDifferentReplica
	}
	r.hasDifferentReplica = primary.hasDifferentReplica
	return plan, err
}
