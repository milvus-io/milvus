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

type shardExecMode int

const (
	execBatch shardExecMode = iota // Only batch Search and Query can race a warmup plan.
	execStatistics
	execStream
	execHybrid // Sub-searches share setup and cannot restart independently.
)

// shardExecParams is fixed for the lifetime of a shard, including stream restarts.
type shardExecParams struct {
	selection        SelectionConfig
	mode             shardExecMode
	collectionID     int64                     // Collection used for load-state checks.
	consistencyLevel commonpb.ConsistencyLevel // Consistency requested when MVCC is not supplied.
	mvcc             *viewpb.QueryPlanMVCC     // Optional executor snapshot retained by the caller.
	barrierMVCC      uint64                    // Optional consistency barrier, exclusive with mvcc.
	wholeRetry       bool                      // Legacy whole-Proxy retries bypass handoff.

	round        *hybridReceiveRound
	buildPlanReq func(string) *viewpb.GetQueryPlanRequest
}

// This state follows one shard across stream setup and pre-output restarts.
// Hard exclusions and all counters live in the shared request context.
type shardRetryState struct {
	retry *QueryRetryContext
	key   logicalShard

	hasDifferentReplica bool
	overload            *overloadRetry
	replanning          bool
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

type attemptResult[T any] struct {
	plan  *ShardPlan
	value T
	err   error
}

type shardDispatch[T any] func(context.Context, *plannedShard, time.Time) attemptResult[T]

type attemptPhase int

const (
	attemptPlanFailed attemptPhase = iota
	attemptDenied
	attemptDispatched
)

// executeShard charges submitted executions, including a single overload
// switch. Waiting for routing constraints or load intent does not spend them.
func executeShard[T any](ctx context.Context, s *shardExecutor, vchannel string, params *shardExecParams,
	r *shardRetryState, dispatch shardDispatch[T],
) attemptResult[T] {
	if err := s.ctx.Err(); err != nil {
		return attemptResult[T]{err: err}
	}
	ctx, cancel := commonctx.MergeContext(s.withRetryContext(ctx), s.ctx)
	defer cancel()
	r.retry, r.key = QueryRetryContextFromContext(ctx), logicalShard{params.collectionID, vchannel}
	if params.mode == execHybrid {
		if pending := r.retry.takeOverload(r.key); pending != nil {
			r.overload = pending
		}
	}
	if r.overload == nil && r.retry.exhausted(r.key) {
		return attemptResult[T]{err: merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", vchannel)}
	}
	started := time.Now()
	if r.retry.TryMarkDeposited(r.key) {
		s.retryBudget.Deposit(started)
	}
	var planning planRetry
	defer func() {
		if planning.loadCheck != nil {
			planning.loadCheck.release()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return attemptResult[T]{err: err}
		}
		attempt, soft, changed, err := s.routingSnapshot(ctx, r)
		if err != nil {
			return attemptResult[T]{err: err}
		}
		metrics.QueryStageItems.WithLabelValues("proxy", "shard_query", "attempt", "attempts").Inc()
		result, phase := executeRoutingAttempt(ctx, s, params, attempt, r, dispatch)
		if result.err == nil {
			if params.mode == execBatch || params.mode == execStatistics {
				now := time.Now()
				s.qnStats.RecordShard(params.collectionID, now, now.Sub(started), params.selection.Decay)
			}
			return result
		}
		if r.retry.inCorrectnessFallback() {
			return attemptResult[T]{err: result.err}
		}
		switch phase {
		case attemptDenied:
			return attemptResult[T]{err: result.err}
		case attemptPlanFailed:
			err = planning.wait(ctx, s, r, attempt, soft, changed, result.err)
		case attemptDispatched:
			planning.stalls = 0
			err = r.prepareRetry(ctx, result.err)
		}
		if err != nil {
			return attemptResult[T]{err: err}
		}
	}
}

// Planning waits have no worker attribution. Keep a single load probe across
// retries and reset consecutive stalls only after a dispatch.
type planRetry struct {
	stalls    int
	loadCheck *collectionLoadCheck
}

func (p *planRetry) wait(ctx context.Context, s *shardExecutor, r *shardRetryState, attempt *routingAttempt, soft bool, changed <-chan struct{}, err error) error {
	// An overload switch is final even when planning the alternative fails.
	if r.overload != nil {
		return r.prepareRetry(ctx, err)
	}
	switch class := classifyQueryError(err); class {
	case queryExcluded:
		p.stalls++
		if soft {
			// Drop one-shot avoidance before entering a hard exclusion wait.
			return waitForRetry(ctx, retryJitter(), changed)
		}
		if err == errStaleRouting && p.stalls == 1 {
			return nil
		}
		return attempt.waitForAdmission(ctx, err, p.stalls)
	case queryViewFailure, queryNodeFailure:
		if viewerror.AsViewError(err).IsViewNotFound() {
			if p.loadCheck == nil {
				p.loadCheck = s.loadChecks.acquire(r.key.collectionID)
			}
			if _, loadErr := p.loadCheck.check(ctx); loadErr != nil {
				return loadErr
			}
		} else {
			if !r.retry.consumeShard(r.key, false) || r.retry.exhausted(r.key) {
				return err
			}
			if class == queryNodeFailure {
				r.retry.markCharge(r.key, err)
			}
		}
		return waitForRetry(ctx, shardRetryInterval, changed)
	default:
		return err
	}
}

func (s *shardExecutor) routingSnapshot(ctx context.Context, r *shardRetryState) (*routingAttempt, bool, <-chan struct{}, error) {
	transient := r.retry.takeTransient(r.key)
	if transient != nil && len(transient.avoid) == 0 {
		// A sole QN must stay eligible. A picker change may wake this
		// short backoff even if it occurred before the RPC returned.
		if err := waitForRetry(ctx, retryJitter(), transient.changed); err != nil {
			return nil, false, nil, err
		}
	}
	unavailable, changed := s.qn.UnavailableNodes()
	attempt := beginRoutingAttempt(ctx, s.breaker, r.key.vchannel, unavailable, changed)
	soft := false
	if transient != nil {
		for _, node := range transient.avoid {
			if !slices.Contains(attempt.constraints.ExcludedQueryNodeIds, node) {
				attempt.constraints.ExcludedQueryNodeIds = append(attempt.constraints.ExcludedQueryNodeIds, node)
				soft = true
			}
		}
	}
	return attempt, soft, changed, nil
}

func executeRoutingAttempt[T any](ctx context.Context, s *shardExecutor, params *shardExecParams, attempt *routingAttempt,
	r *shardRetryState, dispatch shardDispatch[T],
) (attemptResult[T], attemptPhase) {
	started := time.Now()
	pick, attempt, err := s.selectOrPlan(ctx, params, attempt, r)
	if err != nil {
		return attemptResult[T]{err: err}, attemptPlanFailed
	}
	if err := ctx.Err(); err != nil {
		return attemptResult[T]{err: err}, attemptDenied
	}
	admitted, denied := r.retry.admitShard(r.key, r.overload != nil, s.retryBudget)
	if denied != nil {
		return attemptResult[T]{err: denied}, attemptDenied
	}
	if !admitted {
		if r.overload != nil {
			return attemptResult[T]{err: r.overload.err}, attemptDenied
		}
		return attemptResult[T]{err: merr.WrapErrServiceUnavailableMsg("query shard attempt budget exhausted for %s", r.key.vchannel)}, attemptDenied
	}
	r.tried[pick.Primary.Key()] = struct{}{}
	r.replicas[pick.Primary.ShardID.ReplicaID] = struct{}{}
	if pick.Mirror != nil {
		r.tried[pick.Mirror.Key()] = struct{}{}
	}
	primary := prepareAttempt(pick.Primary, attempt, qnScope{params.collectionID, params.selection.Decay}, pick.HasDifferentReplica)
	r.previous = primary.opts.observation
	primary.mirror, primary.warmupTimeoutMs = pick.Mirror, pick.WarmupTimeoutMs
	result := dispatch(ctx, primary, started)
	if result.err == nil {
		result.plan.hasDifferentReplica = primary.hasDifferentReplica
	}
	r.hasDifferentReplica = primary.hasDifferentReplica
	return result, attemptDispatched
}

// Keep the same response across local retries and pre-output stream restarts.
// A refresh replaces both the route set and its physical WAL source.
func (s *shardExecutor) selectOrPlan(ctx context.Context, params *shardExecParams, attempt *routingAttempt, r *shardRetryState) (routing.SelectionResult, *routingAttempt, error) {
	vchannel := r.key.vchannel
	bypass := r.replanning || params.wholeRetry || r.retry.bypassHandoff(r.key)
	r.replanning = true
	var pick routing.SelectionResult
	var ok bool
	if r.resolved != nil {
		pick, ok = s.selectLocal(ctx, r, attempt, params, true)
		if ok {
			return pick, attempt, nil
		}
		if r.overload != nil {
			return pick, attempt, r.overload.err
		}
	}
	r.resolved = nil
	opts := wal.PlanOptions{FailFast: r.overload != nil || r.retry.inCorrectnessFallback()}
	for pass := 0; ; pass++ {
		if err := s.planShard(ctx, vchannel, params, attempt, r, bypass, opts); err != nil {
			if r.overload != nil && ctx.Err() == nil {
				return pick, attempt, r.overload.err
			}
			return pick, attempt, err
		}
		if attempt.stale() {
			unavailable, changed := s.qn.UnavailableNodes()
			attempt = beginRoutingAttempt(ctx, s.breaker, vchannel, unavailable, changed)
		}
		pick, ok = s.selectLocal(ctx, r, attempt, params, bypass)
		if ok {
			return pick, attempt, nil
		}
		source := r.resolved.WALReplica
		r.resolved = nil
		if pass > 0 {
			return pick, attempt, viewerror.NewAllCandidatesExcluded()
		}
		if source != nil && source.Channel.AccessMode == types.AccessModeRO {
			opts = wal.PlanOptions{WriterFirst: true, FailFast: true, PreviousReplica: source}
		} else if bypass {
			return pick, attempt, errStaleRouting
		}
		bypass = true
	}
}
