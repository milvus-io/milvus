// Package wal selects WAL replicas for planning and executes StreamingNode reads.
package wal

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// HasAlternativeReplica checks non-Strong planning capacity without advancing rotation.
func (qvc *Router) HasAlternativeReplica(_ context.Context, vchannel string) bool {
	routes, _ := qvc.transport.WALReplicas(funcutil.ToPhysicalChannel(vchannel))
	ready, _ := qvc.readyRoutes(routes, false)
	return len(ready) >= 2
}

func queryViewRPCNeedsWaitForReady(err error) bool {
	if err == nil {
		return false
	}
	viewErr := viewerror.AsViewError(err)
	return viewErr.IsOnShutdown() || viewErr.IsNotPrimary() || grpcstatus.Code(err) == codes.Unavailable
}

// Router owns per-proxy WAL policy. Neither its stats nor its retry tokens
// are shared with QueryNodes, even when node IDs happen to coincide.
type Router struct {
	transport            Transport
	rounds, phase2Rounds sync.Map
	stats                *snStatsStore
	retryBudget          *ha.RetryBudget
	config               func() ha.SelectionConfig
}

func NewRouter(transport Transport, config func() ha.SelectionConfig) *Router {
	return &Router{transport: transport, config: config, stats: newSNStatsStore(), retryBudget: ha.NewRetryBudget()}
}

func (qvc *Router) selectionConfig() ha.SelectionConfig { return ha.Snapshot(qvc.config) }

func (qvc *Router) GetQueryPlan(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest, opts PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
	channel := funcutil.ToPhysicalChannel(vc)
	level, samples := req.GetMvcc().(*viewpb.GetQueryPlanRequest_ConsistencyLevel)
	if req.GetMvcc() != nil && (!samples || level.ConsistencyLevel != commonpb.ConsistencyLevel_Strong) {
		return qvc.planOnReplica(ctx, channel, req, opts)
	}
	return onWriter(ctx, qvc, channel, opts.FailFast, func(route types.PChannelInfoAssigned) (*viewpb.GetQueryPlanResponse, error) {
		return qvc.transport.GetQueryPlan(ctx, route, req)
	})
}

func (qvc *Router) GetMVCCTimestamp(ctx context.Context, shard qviews.ShardID, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	resp, _, err := onWriter(ctx, qvc, funcutil.ToPhysicalChannel(shard.VChannel), false, func(route types.PChannelInfoAssigned) (*viewpb.GetMVCCTimestampResponse, error) {
		return qvc.transport.GetMVCCTimestamp(ctx, route, req)
	})
	return resp, err
}

func assignmentFailure(err error) bool {
	return picker.IsErrSubConnNoExist(err) || viewerror.AsViewError(err).IsNotPrimary() || streamingstatus.AsStreamingError(err).IsWrongStreamingNode()
}

func (qvc *Router) reportWriter(ctx context.Context, ch types.PChannelInfo, err error) {
	reportCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	reportErr := qvc.transport.ReportAssignmentError(reportCtx, ch, err)
	mlog.Info(ctx, "report query writer assignment error", mlog.NamedError("assignmentError", err), mlog.Err(reportErr))
}

func planBackoff() *backoff.ExponentialBackOff {
	delay := backoff.NewExponentialBackOff()
	delay.InitialInterval = 100 * time.Millisecond
	delay.MaxInterval = 10 * time.Second
	delay.MaxElapsedTime = 0
	delay.Reset()
	return delay
}

func onWriter[T any](ctx context.Context, c *Router, channel string, failFast bool, call func(types.PChannelInfoAssigned) (T, error)) (T, *types.PChannelInfoAssigned, error) {
	var zero T
	delay := planBackoff()
	for {
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		routes, walChanged := c.transport.WALReplicas(channel)
		for _, route := range routes {
			if route.Channel.AccessMode != types.AccessModeRW {
				continue
			}
			resp, err := observeRPC(ctx, c.stats, channel, route, c.selectionConfig().Decay, func() (T, error) { return call(route) })
			if err == nil {
				return resp, &route, nil
			}
			if assignmentFailure(err) {
				c.reportWriter(ctx, route.Channel, err)
			} else if !queryViewRPCNeedsWaitForReady(err) {
				return zero, nil, err
			}
			if failFast {
				return zero, nil, err
			}
			break
		}
		if failFast {
			return zero, nil, viewerror.NewAllCandidatesExcluded()
		}
		if err := waitChange(ctx, walChanged, nil, delay.NextBackOff()); err != nil {
			return zero, nil, err
		}
	}
}

func waitChange(ctx context.Context, walChanged, availChanged <-chan struct{}, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-walChanged:
	case <-availChanged:
	case <-timer.C:
	}
	return ctx.Err()
}

// Only ordinary planning can try the full assignment while the picker warms up.
// The watcher returns a private, sorted slice, so filtering can reuse it.
func (qvc *Router) readyRoutes(routes []types.PChannelInfoAssigned, allowColdStart bool) ([]types.PChannelInfoAssigned, <-chan struct{}) {
	unavailable, changed := qvc.transport.UnavailableNodes()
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

func (qvc *Router) candidates(ctx context.Context, channel string, opts PlanOptions) ([]types.PChannelInfoAssigned, <-chan struct{}, <-chan struct{}) {
	excluded := opts.ExcludedReplica
	routes, walChanged := qvc.transport.WALReplicas(channel)
	routes, availChanged := qvc.readyRoutes(routes, excluded == nil)
	if excluded != nil {
		routes = slices.DeleteFunc(routes, func(r types.PChannelInfoAssigned) bool { return sameWALReplica(r, *excluded) })
	}
	routes = qvc.walSelector(&qvc.rounds).Order(ctx, channel, routes)
	if prev := opts.PreviousReplica; prev != nil {
		for i, r := range routes {
			if sameWALReplica(r, *prev) {
				copy(routes[i:], routes[i+1:])
				routes[len(routes)-1] = r
				break
			}
		}
	}
	if opts.WriterFirst {
		for i, r := range routes {
			if r.Channel.AccessMode == types.AccessModeRW {
				copy(routes[1:i+1], routes[:i])
				routes[0] = r
				break
			}
		}
	}
	return routes, walChanged, availChanged
}

// A replica that answered with View or MVCC lag may serve a replan even
// when the other replicas are overloaded.
func isWALReplicaLagError(ve *viewerror.ViewError) bool {
	return ve.IsNotPrimary() || ve.IsViewNotFound() || ve.IsViewInvalidated()
}

// afterOverload charges only a pending cross-replica dispatch. If ordinary
// retries run out, a required return to the writer must still be possible.
func (qvc *Router) afterOverload(writerFirst bool, remaining []types.PChannelInfoAssigned, lagged bool) []types.PChannelInfoAssigned {
	if len(remaining) == 0 || qvc.retryBudget == nil {
		return remaining
	}
	writerFallback := lagged || writerFirst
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

func (qvc *Router) planOnReplica(ctx context.Context, channel string, req *viewpb.GetQueryPlanRequest, opts PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	start := time.Now()
	if qvc.retryBudget != nil {
		qvc.retryBudget.Deposit(start)
	}
	cfg := qvc.selectionConfig()
	slot := opts.HedgeSlot
	failFast := opts.ExcludedReplica != nil || opts.FailFast
	routes, walChanged, availChanged := qvc.candidates(ctx, channel, opts)
	if len(routes) == 0 && failFast {
		return nil, nil, viewerror.NewAllCandidatesExcluded()
	}
	delay := planBackoff()
	rpc := planRPC{qvc, channel, req, cfg}
	canHedge := !failFast && cfg.HedgeEnabled && req.GetStatisticsRequest() == nil
	for {
		round := planRoundState{shouldWait: len(routes) == 0}
		raceFirst := canHedge && len(routes) >= 2 && (slot == nil || slot.Available())
		for len(routes) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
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
				return nil, nil, err
			}
			if winner := results[0]; winner.err == nil {
				if qvc.stats != nil {
					now := time.Now()
					qvc.stats.AddSample(channel, now, now.Sub(start), cfg.Decay)
				}
				return winner.resp, &winner.target, nil
			}
			overload := false
			for i, res := range results {
				terminal, busy := round.fold(ctx, qvc, routes[i], res.err)
				if terminal != nil {
					return nil, nil, terminal
				}
				overload = overload || busy
			}
			routes = routes[len(results):]
			if overload {
				routes = qvc.afterOverload(opts.WriterFirst, routes, round.lagErr != nil)
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := round.overloadResult(); err != nil {
			return nil, nil, err
		}
		if round.excludedErr != nil {
			return nil, nil, round.excludedErr
		}
		if failFast || !round.shouldWait {
			return nil, nil, round.lastErr
		}
		if err := waitChange(ctx, walChanged, availChanged, delay.NextBackOff()); err != nil {
			return nil, nil, err
		}
		routes, walChanged, availChanged = qvc.candidates(ctx, channel, opts)
	}
}

// Both phases fold failures in route order. Exclusion or unavailability
// cannot relieve overload, but a lagging replica may serve a new plan.
type walFailureState struct {
	lastErr, overload, lagErr error
}

func (s *walFailureState) record(err error, ve *viewerror.ViewError) (overloaded, lagged bool) {
	if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
		s.overload = err
		return true, false
	}
	s.lastErr = err
	if isWALReplicaLagError(ve) {
		s.lagErr = err
		return false, true
	}
	return false, false
}

func (s *walFailureState) overloadResult() error {
	if s.overload == nil {
		return nil
	}
	if s.lagErr != nil {
		return s.lagErr
	}
	return MarkGroupOverload(s.overload)
}

type planRoundState struct {
	walFailureState
	excludedErr error
	shouldWait  bool
}

// Fold failures in candidate order, using the assignment's original writer term.
func (r *planRoundState) fold(ctx context.Context, c *Router, route types.PChannelInfoAssigned, err error) (terminalErr error, overloaded bool) {
	ve := viewerror.AsViewError(err)
	if busy, _ := r.record(err, ve); busy {
		return nil, true
	}
	if route.Channel.AccessMode == types.AccessModeRO && (ve.IsViewNotFound() || ve.IsViewInvalidated() || ve.IsAllCandidatesExcluded()) {
		if ve.IsAllCandidatesExcluded() {
			r.excludedErr = err
		}
		return nil, false
	}
	r.shouldWait = true
	if assignmentFailure(err) {
		if route.Channel.AccessMode == types.AccessModeRW {
			c.reportWriter(ctx, route.Channel, err)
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
}

type planRPC struct {
	qvc     *Router
	channel string
	req     *viewpb.GetQueryPlanRequest
	cfg     ha.SelectionConfig
}

func (p planRPC) call(ctx context.Context, route types.PChannelInfoAssigned, scored *atomic.Bool) planAttemptResult {
	stats := p.qvc.stats
	start := time.Now()
	if stats != nil {
		end := stats.BeginNode(route.Node.ServerID, start, p.cfg.Decay)
		defer end()
	}
	resp, err := p.qvc.transport.GetQueryPlan(ctx, route, p.req)
	if stats != nil && (scored == nil || !scored.Swap(true)) {
		stats.RecordRPC(ctx, p.channel, route, start, time.Now(), err, p.cfg.Decay)
	}
	return planAttemptResult{resp: resp, target: route, err: err}
}

func (p planRPC) admitHedge(ctx context.Context, slot ha.HedgeSlot, now time.Time) bool {
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || ok && deadline.Sub(now) <= 20*time.Millisecond {
		return false
	}
	if p.qvc.stats != nil && !p.qvc.stats.AllowHedge(p.channel, now, rand.Float64()) {
		ha.CountHedge("skipped_low_win_rate")
		return false
	}
	if budget := p.qvc.retryBudget; budget != nil && !budget.TryConsume(now) {
		ha.CountHedge("skipped_budget")
		return false
	}
	return slot == nil || slot.TryClaim()
}

func (p planRPC) race(ctx context.Context, routes []types.PChannelInfoAssigned, slot ha.HedgeSlot) []planAttemptResult {
	// A canceled loser may still be marshaling after we return.
	p.req = proto.CloneOf(p.req)
	var scored atomic.Bool
	start := time.Now()
	stats := p.qvc.stats
	var p99 time.Duration
	if stats != nil {
		p99, _ = stats.P99(p.channel, start)
	}
	winner, _, errs := ha.RaceHedge(ctx, ha.Hedge[planAttemptResult]{
		Delay: max(p.cfg.HedgeMinDelay, p99),
		Admit: func(finished func() bool) bool { return !finished() && p.admitHedge(ctx, slot, time.Now()) },
		Prepare: func(branch context.Context, i int) func() (planAttemptResult, error) {
			route := routes[i]
			var guard *atomic.Bool
			if i == 0 {
				guard = &scored
			} else {
				ha.CountHedge("sent")
			}
			return func() (planAttemptResult, error) { res := p.call(branch, route, guard); return res, res.err }
		},
		Overtaken: func(now time.Time) {
			if !scored.Swap(true) {
				stats.RecordOvertaken(ctx, routes[0].Node.ServerID, start, now, p.cfg.Decay)
			}
			ha.CountHedge("won")
		},
		RecordOutcome: func(now time.Time, won bool) {
			if stats != nil {
				stats.RecordHedge(p.channel, now, won, p.cfg.Decay)
			}
		},
		CountFailures: func(errs [2]error) bool { return !ha.IsInputError(errs[0]) && !ha.IsInputError(errs[1]) },
	})
	if len(errs) == 0 {
		return []planAttemptResult{winner}
	}
	results := make([]planAttemptResult, len(errs))
	for i, err := range errs {
		results[i].err = err
	}
	return results
}
