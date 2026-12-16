package handler

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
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

// The watcher returns a private, sorted slice. Rotate the ready subset only,
// so an unavailable node cannot bias its successor's share of calls.
func (qvc *queryViewClient) candidates(ctx context.Context, channel string) []types.PChannelInfoAssigned {
	routes := qvc.owner.watcher.GetAllReplicas(ctx, channel)
	if len(routes) < 2 {
		return routes
	}
	if availability := qvc.owner.availability; availability != nil {
		unavailable, _ := availability.Snapshot()
		ready := routes[:0]
		for _, r := range routes {
			if !slices.Contains(unavailable, r.Node.ServerID) {
				ready = append(ready, r)
			}
		}
		if len(ready) > 0 {
			routes = ready
		}
	}
	counter, _ := qvc.rounds.LoadOrStore(channel, new(atomic.Uint64))
	start := int((counter.(*atomic.Uint64).Add(1) - 1) % uint64(len(routes)))
	routes = append(routes[start:], routes[:start]...)
	if prev := contextutil.PreviousQueryWALReplica(ctx); prev != nil {
		for i, r := range routes {
			if prev.Node.ServerID == r.Node.ServerID && prev.Channel.WALReplicaID == r.Channel.WALReplicaID {
				copy(routes[i:], routes[i+1:])
				routes[len(routes)-1] = r
				break
			}
		}
	}
	return routes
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
		var overload error
		for _, route := range qvc.candidates(ctx, channel) {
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
			if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
				overload = err
				continue
			}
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
		if overload != nil {
			return nil, overload
		}
		if _, err := hc.waitForNextBackoff(ctx, channel, hc.watcher.Get(ctx, channel), delay.NextBackOff()); err != nil {
			return nil, err
		}
	}
}
