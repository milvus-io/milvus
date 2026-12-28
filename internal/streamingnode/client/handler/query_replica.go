package handler

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func readChannel(channel types.PChannelInfo) types.PChannelInfo {
	if channel.WALReplicaID != 0 {
		channel.Term = 0
	}
	return channel
}

// Only ordinary planning can try the full assignment while the picker warms up.
// The watcher returns a private, sorted slice, so filtering can reuse it.
func (qvc *queryViewClient) readyRoutes(routes []types.PChannelInfoAssigned, allowColdStart bool) ([]types.PChannelInfoAssigned, <-chan struct{}) {
	if qvc.owner.availability == nil {
		return routes, nil
	}
	unavailable, changed := qvc.owner.availability.Snapshot()
	if allowColdStart && len(routes) < 2 {
		return routes, changed
	}
	ready := routes[:0]
	for _, r := range routes {
		if !slices.Contains(unavailable, r.Node.ServerID) {
			ready = append(ready, r)
		}
	}
	if len(ready) == 0 && allowColdStart {
		return routes, changed
	}
	return ready, changed
}

func sameWALReplica(a, b types.PChannelInfoAssigned) bool {
	return a.Node.ServerID == b.Node.ServerID && a.Channel.WALReplicaID == b.Channel.WALReplicaID
}

func (qvc *queryViewClient) candidates(ctx context.Context, channel string) ([]types.PChannelInfoAssigned, uint64, <-chan struct{}) {
	excluded := contextutil.ExcludedQueryWALReplica(ctx)
	routes, revision := qvc.owner.watcher.SnapshotReplicas(ctx, channel)
	routes, changed := qvc.readyRoutes(routes, excluded == nil)
	if excluded != nil {
		routes = slices.DeleteFunc(routes, func(r types.PChannelInfoAssigned) bool { return sameWALReplica(r, *excluded) })
	}
	routes = qvc.walSelector(&qvc.rounds).Order(ctx, channel, routes)
	if prev := contextutil.PreviousQueryWALReplica(ctx); prev != nil {
		for i, r := range routes {
			if sameWALReplica(r, *prev) {
				copy(routes[i:], routes[i+1:])
				routes[len(routes)-1] = r
				break
			}
		}
	}
	if contextutil.WriterFirstQueryPlan(ctx) {
		for i, r := range routes {
			if r.Channel.AccessMode == types.AccessModeRW {
				copy(routes[1:i+1], routes[:i])
				routes[0] = r
				break
			}
		}
	}
	return routes, revision, changed
}

// A replica that answered with View or MVCC lag may serve a replan even
// when the other replicas are overloaded.
func isWALReplicaLagError(ve *viewerror.ViewError) bool {
	return ve.IsNotPrimary() || ve.IsViewNotFound() || ve.IsViewInvalidated()
}

// afterOverload charges only a pending cross-replica dispatch. If ordinary
// retries run out, a required return to the writer must still be possible.
func (qvc *queryViewClient) afterOverload(ctx context.Context, remaining []types.PChannelInfoAssigned, lagged bool) []types.PChannelInfoAssigned {
	if len(remaining) == 0 || qvc.retryBudget == nil {
		return remaining
	}
	writerFallback := lagged || contextutil.WriterFirstQueryPlan(ctx)
	if writerFallback && remaining[0].Channel.AccessMode == types.AccessModeRW {
		return remaining
	}
	if qvc.retryBudget.TryConsume(time.Now()) {
		return remaining
	}
	if writerFallback {
		for i, r := range remaining {
			if r.Channel.AccessMode == types.AccessModeRW {
				return remaining[i : i+1]
			}
		}
	}
	return nil
}

func (qvc *queryViewClient) planOnReplica(ctx context.Context, channel string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	hc := qvc.owner
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !hc.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, ErrClientClosed
	}
	defer hc.lifetime.Done()
	start := time.Now()
	if qvc.retryBudget != nil {
		qvc.retryBudget.Deposit(start)
	}
	cfg := qvc.selectionConfig()
	slot := contextutil.QueryPlanHedgeSlotFromContext(ctx)
	failFast := contextutil.ExcludedQueryWALReplica(ctx) != nil || contextutil.FailFastQueryPlan(ctx)
	routes, revision, availabilityChanged := qvc.candidates(ctx, channel)
	if len(routes) == 0 && failFast {
		return nil, viewerror.NewAllCandidatesExcluded()
	}
	client, err := qvc.queryPlanService.GetService(ctx)
	if err != nil {
		return nil, err
	}
	delay := backoff.NewExponentialBackOff()
	delay.InitialInterval = 100 * time.Millisecond
	delay.MaxInterval = 10 * time.Second
	delay.MaxElapsedTime = 0
	delay.Reset()
	rpc := planRPC{qvc, client, channel, req, cfg}
	canHedge := !failFast && cfg.HedgeEnabled && req.GetStatisticsRequest() == nil
	for {
		round := planRoundState{shouldWait: len(routes) == 0}
		raceFirst := canHedge && len(routes) >= 2 && (slot == nil || slot.Available())
		for len(routes) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var results []planAttemptResult
			if raceFirst {
				raceFirst = false
				results = rpc.race(ctx, routes, slot)
				// After a fast failure a new watch round can still hedge.
				// A dual failure consumes the slot even for a direct caller.
				canHedge = len(results) == 1
			} else {
				results = []planAttemptResult{rpc.call(ctx, routes[0], nil)}
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if winner := results[0]; winner.err == nil {
				contextutil.RecordQueryWALReplica(ctx, &winner.target)
				if qvc.stats != nil {
					now := time.Now()
					qvc.stats.recordPlan(channel, now, now.Sub(start), cfg.Decay)
				}
				return winner.resp, nil
			}
			overload := false
			for i, res := range results {
				terminal, busy := round.fold(ctx, hc, delay.InitialInterval, routes[i], res.err)
				if terminal != nil {
					return nil, terminal
				}
				overload = overload || busy
			}
			routes = routes[len(results):]
			if overload {
				routes = qvc.afterOverload(ctx, routes, round.lagErr != nil)
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if round.overload != nil {
			if round.lagErr != nil {
				return nil, round.lagErr
			}
			return nil, contextutil.MarkWALGroupOverload(round.overload)
		}
		if failFast || !round.shouldWait {
			return nil, round.lastErr
		}
		// Include updates that landed while the previous RPC was in flight.
		waitCtx, cancel := context.WithTimeoutCause(ctx, delay.NextBackOff(), errWaitNextBackoff)
		var err error
		if availabilityChanged == nil {
			err = hc.watcher.WatchRevision(waitCtx, revision)
		} else {
			done := make(chan error, 1)
			go func() { done <- hc.watcher.WatchRevision(waitCtx, revision) }()
			select {
			case err = <-done:
			case <-availabilityChanged:
				cancel()
				<-done
				err = ctx.Err()
			}
		}
		cancel()
		if err != nil && !errors.Is(context.Cause(waitCtx), errWaitNextBackoff) {
			return nil, err
		}
		routes, revision, availabilityChanged = qvc.candidates(ctx, channel)
	}
}

type planRoundState struct {
	lastErr, overload, lagErr error
	shouldWait                bool
}

// Fold failures in candidate order, using the assignment's original writer term.
func (r *planRoundState) fold(ctx context.Context, hc *handlerClientImpl, reportTimeout time.Duration, route types.PChannelInfoAssigned, err error) (terminalErr error, overloaded bool) {
	if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
		r.overload = err
		return nil, true
	}
	r.lastErr = err
	ve := viewerror.AsViewError(err)
	if isWALReplicaLagError(ve) {
		r.lagErr = err
	}
	if route.Channel.AccessMode == types.AccessModeRO && (ve.IsViewNotFound() || ve.IsAllCandidatesExcluded()) {
		return nil, false
	}
	r.shouldWait = true
	if isPermanentFailureUntilNewAssignment(err) {
		if route.Channel.AccessMode == types.AccessModeRW {
			reportCtx, cancel := context.WithTimeout(ctx, reportTimeout)
			reportErr := hc.rebalanceTrigger.ReportAssignmentError(reportCtx, route.Channel, err)
			cancel()
			mlog.Info(ctx, "report query writer assignment error", mlog.NamedError("assignmentError", err), mlog.Err(reportErr))
		}
		return nil, false
	}
	if !queryViewRPCNeedsWaitForReady(err) {
		return err, false
	}
	return nil, false
}

type planAttemptResult struct {
	resp   *viewpb.GetQueryPlanResponse
	target types.PChannelInfoAssigned
	err    error
	hedge  bool
}

type planRPC struct {
	qvc     *queryViewClient
	client  viewpb.QueryPlanServiceClient
	channel string
	req     *viewpb.GetQueryPlanRequest
	cfg     snSelectionConfig
}

func (p planRPC) call(ctx context.Context, route types.PChannelInfoAssigned, scored *atomic.Bool) planAttemptResult {
	target := route
	target.Channel = readChannel(route.Channel)
	rpcCtx := contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
	rpcCtx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(rpcCtx, target.Channel)
	contextutil.RecordQueryWALReplicaAttempt(ctx, &target)
	stats := p.qvc.stats
	start := time.Now()
	if stats != nil {
		end := stats.BeginNode(route.Node.ServerID, start, p.cfg.Decay)
		defer end()
	}
	resp, err := p.client.GetQueryPlan(rpcCtx, p.req, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
	if stats != nil && (scored == nil || !scored.Swap(true)) {
		stats.RecordRPC(ctx, p.channel, route, start, time.Now(), err, p.cfg.Decay)
	}
	return planAttemptResult{resp: resp, target: target, err: err}
}

func countPlanHedge(decision string) {
	metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision).Inc()
}

func (p planRPC) admitHedge(ctx context.Context, slot contextutil.QueryPlanHedgeSlot, now time.Time) bool {
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || ok && deadline.Sub(now) <= 20*time.Millisecond {
		return false
	}
	if !p.qvc.stats.AllowHedge(p.channel, now, rand.Float64()) {
		countPlanHedge("skipped_low_win_rate")
		return false
	}
	if budget := p.qvc.retryBudget; budget != nil && !budget.TryConsume(now) {
		countPlanHedge("skipped_budget")
		return false
	}
	return slot == nil || slot.TryClaim()
}

// Return a single winner or all failures in route order. Only planOnReplica
// publishes the successful WAL binding. Neither branch owns the parent's sink.
func (p planRPC) race(ctx context.Context, routes []types.PChannelInfoAssigned, slot contextutil.QueryPlanHedgeSlot) []planAttemptResult {
	// Either RPC may still be marshaling after its caller returns.
	p.req = proto.CloneOf(p.req)
	var scored atomic.Bool
	done := make(chan planAttemptResult, 2)
	launch := func(ctx context.Context, route types.PChannelInfoAssigned, hedge bool) {
		if !p.qvc.owner.lifetime.Add(typeutil.LifetimeStateWorking) {
			done <- planAttemptResult{err: ErrClientClosed, hedge: hedge}
			return
		}
		go func() {
			defer p.qvc.owner.lifetime.Done()
			var guard *atomic.Bool
			if !hedge {
				guard = &scored
			}
			res := p.call(ctx, route, guard)
			res.hedge = hedge
			done <- res
		}()
	}
	start := time.Now()
	stats := p.qvc.stats
	p99, _ := stats.P99(p.channel, start)
	timer := time.NewTimer(max(p.cfg.HedgeMinDelay, p99))
	defer timer.Stop()
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	launch(primaryCtx, routes[0], false)
	var failures [2]planAttemptResult
	sent := false
	for remaining := 1; remaining > 0; {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if len(done) == 0 && p.admitHedge(ctx, slot, time.Now()) {
				hedgeCtx, cancelHedge := context.WithCancel(ctx)
				defer cancelHedge()
				countPlanHedge("sent")
				sent = true
				remaining++
				launch(hedgeCtx, routes[1], true)
			}
		case res := <-done:
			timer.Stop()
			if !sent || ctx.Err() != nil {
				return []planAttemptResult{res}
			}
			if res.err == nil {
				now := time.Now()
				if res.hedge {
					if !scored.Swap(true) {
						stats.RecordOvertaken(ctx, routes[0].Node.ServerID, start, now, p.cfg.Decay)
					}
					countPlanHedge("won")
				}
				stats.RecordHedge(p.channel, now, res.hedge, p.cfg.Decay)
				return []planAttemptResult{res}
			}
			if res.hedge {
				failures[1] = res
			} else {
				failures[0] = res
			}
			remaining--
		}
	}
	if merr.GetErrorType(failures[0].err) != merr.InputError && merr.GetErrorType(failures[1].err) != merr.InputError {
		stats.RecordHedge(p.channel, time.Now(), false, p.cfg.Decay)
	}
	return failures[:]
}

// Phase 1 and Phase 2 use independent counters so interleaved planning and
// execution cannot bias the first choice toward a subset of ready replicas.
func rotateReadyRoutes(rounds *sync.Map, channel string, routes []types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	if len(routes) < 2 {
		return routes
	}
	counter, _ := rounds.LoadOrStore(channel, new(atomic.Uint64))
	start := int((counter.(*atomic.Uint64).Add(1) - 1) % uint64(len(routes)))
	return append(routes[start:], routes[:start]...)
}

func (qvc *queryViewClient) phase2Candidates(ctx context.Context, channel string, source *types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	routes, _ := qvc.readyRoutes(qvc.owner.watcher.GetAllReplicas(ctx, channel), false)
	routes = qvc.walSelector(&qvc.phase2Rounds).Order(ctx, channel, routes)
	if source == nil {
		return routes
	}
	// Keep the first choice and the relative order of all other replicas.
	for i := 2; i < len(routes); i++ {
		if sameWALReplica(routes[i], *source) {
			fallback := routes[i]
			copy(routes[2:i+1], routes[1:i])
			routes[1] = fallback
			break
		}
	}
	return routes
}

// walReplicaExecutor keeps failure state for one Phase 2 worker across one
// ready snapshot. The planning replica alone can invalidate the view early.
type walReplicaExecutor struct {
	source    *types.PChannelInfoAssigned
	sourceErr error
	lastErr   error
	overload  error
	lagErr    error
}

func (e *walReplicaExecutor) retry(route types.PChannelInfoAssigned, err error) bool {
	isSource := e.source != nil && sameWALReplica(route, *e.source)
	ve := viewerror.AsViewError(err)
	switch {
	case merr.GetErrorType(err) == merr.InputError || ve.IsSchemaMismatch() || (isSource && ve.IsViewInvalidated()):
		return false
	case merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests):
		e.overload = err
	case isWALReplicaLagError(ve):
		e.lagErr = err
	case ve.IsAllCandidatesExcluded() || queryViewRPCNeedsWaitForReady(err):
		// Excluded and unavailable replicas cannot relieve overload.
	default:
		return false
	}
	if isSource {
		e.sourceErr = err
	}
	e.lastErr = err
	return true
}

func (e *walReplicaExecutor) exhausted(ctx context.Context, qvc *queryViewClient, channel string) error {
	if s := e.source; s != nil && !qvc.owner.watcher.HasReplica(ctx, channel, s.Node.ServerID, s.Channel.WALReplicaID) {
		return viewerror.NewViewInvalidated("WAL replica removed after query planning")
	}
	if e.overload != nil {
		if e.lagErr != nil {
			return e.lagErr
		}
		return contextutil.MarkWALGroupOverload(e.overload)
	}
	if e.sourceErr != nil {
		return e.sourceErr
	}
	if e.lastErr == nil {
		return viewerror.NewOnShutdownError("no ready WAL replica for %s", channel)
	}
	return e.lastErr
}

// All attempts share the caller deadline without waiting for reassignment.
func executeWALReplicaRPC[T any](
	ctx context.Context,
	qvc *queryViewClient,
	pchannel types.PChannelInfo,
	call func(context.Context, viewpb.ViewQueryServiceClient, ...grpc.CallOption) (T, error),
) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	source := contextutil.QueryWALReplica(ctx)
	if source != nil && source.Channel.Name != pchannel.Name {
		return zero, viewerror.NewViewInvalidated("plan belongs to another WAL channel")
	}
	if !qvc.owner.lifetime.Add(typeutil.LifetimeStateWorking) {
		return zero, ErrClientClosed
	}
	defer qvc.owner.lifetime.Done()
	if qvc.retryBudget != nil {
		qvc.retryBudget.Deposit(time.Now())
	}
	decay := qvc.selectionConfig().Decay
	routes := qvc.phase2Candidates(ctx, pchannel.Name, source)
	executor := walReplicaExecutor{source: source}
	if len(routes) == 0 {
		return zero, executor.exhausted(ctx, qvc, pchannel.Name)
	}
	client, err := qvc.viewQueryService.GetService(ctx)
	if err != nil {
		return zero, err
	}
	for len(routes) > 0 {
		route := routes[0]
		routes = routes[1:]
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		target := route
		target.Channel = readChannel(route.Channel)
		rpcCtx := contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
		rpcCtx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(rpcCtx, target.Channel)
		resp, err := observeSNRPC(ctx, qvc.stats, pchannel.Name, route, decay, func() (T, error) {
			return call(rpcCtx, client, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
		})
		if err == nil {
			contextutil.RecordQueryWALReplica(ctx, &target)
			return resp, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if !executor.retry(route, err) {
			return zero, err
		}
		if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
			routes = qvc.afterOverload(ctx, routes, executor.lagErr != nil)
		}
	}
	return zero, executor.exhausted(ctx, qvc, pchannel.Name)
}
