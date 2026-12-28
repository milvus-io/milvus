package handler

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	routes = rotateReadyRoutes(&qvc.rounds, channel, routes)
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

func (qvc *queryViewClient) planOnReplica(ctx context.Context, channel string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	hc := qvc.owner
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !hc.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, ErrClientClosed
	}
	defer hc.lifetime.Done()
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
	for {
		var lastErr, overload, lagErr error
		shouldWait := len(routes) == 0
		for _, route := range routes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			target := route
			target.Channel = readChannel(route.Channel)
			rpcCtx := contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
			rpcCtx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(rpcCtx, target.Channel)
			resp, err := client.GetQueryPlan(rpcCtx, req, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
			if err == nil {
				contextutil.RecordQueryWALReplica(ctx, &target)
				return resp, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
				overload = err
				continue
			}
			lastErr = err
			ve := viewerror.AsViewError(err)
			if isWALReplicaLagError(ve) {
				lagErr = err
			}
			// A follower can lag the writer and lack an eligible, unexcluded View.
			if route.Channel.AccessMode == types.AccessModeRO && (ve.IsViewNotFound() || ve.IsAllCandidatesExcluded()) {
				continue
			}
			shouldWait = true
			if isPermanentFailureUntilNewAssignment(err) {
				if route.Channel.AccessMode == types.AccessModeRW {
					reportCtx, cancel := context.WithTimeout(ctx, delay.InitialInterval)
					reportErr := hc.rebalanceTrigger.ReportAssignmentError(reportCtx, route.Channel, err)
					cancel()
					mlog.Info(ctx, "report query writer assignment error", mlog.NamedError("assignmentError", err), mlog.Err(reportErr))
				}
				continue
			}
			if !queryViewRPCNeedsWaitForReady(err) {
				return nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if overload != nil {
			if lagErr != nil {
				return nil, lagErr
			}
			return nil, contextutil.MarkWALGroupOverload(overload)
		}
		if failFast || !shouldWait {
			return nil, lastErr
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
	routes = rotateReadyRoutes(&qvc.phase2Rounds, channel, routes)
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
	routes := qvc.phase2Candidates(ctx, pchannel.Name, source)
	executor := walReplicaExecutor{source: source}
	if len(routes) == 0 {
		return zero, executor.exhausted(ctx, qvc, pchannel.Name)
	}
	client, err := qvc.viewQueryService.GetService(ctx)
	if err != nil {
		return zero, err
	}
	for _, route := range routes {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		target := route
		target.Channel = readChannel(route.Channel)
		rpcCtx := contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
		rpcCtx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(rpcCtx, target.Channel)
		resp, err := call(rpcCtx, client, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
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
	}
	return zero, executor.exhausted(ctx, qvc, pchannel.Name)
}
