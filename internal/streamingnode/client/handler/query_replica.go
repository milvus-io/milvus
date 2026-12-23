package handler

import (
	"context"
	"slices"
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
	if len(routes) < 2 {
		return routes, revision, changed
	}
	// Rotate only the remaining ready subset so a missing node cannot bias its successor.
	counter, _ := qvc.rounds.LoadOrStore(channel, new(atomic.Uint64))
	start := int((counter.(*atomic.Uint64).Add(1) - 1) % uint64(len(routes)))
	routes = append(routes[start:], routes[:start]...)
	if prev := contextutil.PreviousQueryWALReplica(ctx); prev != nil {
		for i, r := range routes {
			if sameWALReplica(r, *prev) {
				copy(routes[i:], routes[i+1:])
				routes[len(routes)-1] = r
				break
			}
		}
	}
	return routes, revision, changed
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
		var lastErr error
		shouldWait := len(routes) == 0
		for _, route := range routes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			target := route
			target.Channel = readChannel(route.Channel)
			rpcCtx := contextutil.WithFailFastPick(contextutil.WithPickServerID(ctx, route.Node.ServerID))
			rpcCtx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(rpcCtx, target.Channel)
			contextutil.RecordQueryWALReplicaAttempt(ctx, &target)
			resp, err := client.GetQueryPlan(rpcCtx, req, grpc.WaitForReady(false), grpc.MaxRetryRPCBufferSize(0))
			if err == nil {
				contextutil.RecordQueryWALReplica(ctx, &target)
				return resp, nil
			}
			if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
				// The shard client owns the single extra planning attempt.
				return nil, err
			}
			lastErr = err
			// A follower can lag the writer and lack an eligible, unexcluded View.
			if route.Channel.AccessMode == types.AccessModeRO {
				if ve := viewerror.AsViewError(err); ve.IsViewNotFound() || ve.IsAllCandidatesExcluded() {
					continue
				}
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
