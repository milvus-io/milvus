package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The gRPC reduce constructors send the request and defer Send EOF to Recv
// for its authoritative status. Drain that first response before committing.
func firstWALChunk[T any](stream reduce.ReduceStream[*T], err error) (reduce.ReduceStream[*T], error) {
	if err != nil {
		return nil, err
	}
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		// grpcReduceStream remembers clean EOF.
		return stream, nil
	}
	if err != nil {
		_ = stream.Close()
		return nil, err
	}
	return &primedReduceStream[*T]{ReduceStream: stream, hasFirst: true, first: first}, nil
}

func (qvc *SNClient) ReadHitsOnView(ctx context.Context, target *WALTarget, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	// Never resolve a fresh PChannel owner for offsets from an earlier Search.
	source := target.Source
	channel := target.PChannel
	if source == nil {
		return nil, viewerror.NewViewInvalidated("missing original WAL replica for Search hit read")
	}
	if source.Channel.Name != channel {
		return nil, viewerror.NewViewInvalidated("Search hit read belongs to another WAL channel")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !qvc.transport.HasWALReplica(ctx, channel, source.Node.ServerID, source.Channel.WALReplicaID) {
		return nil, viewerror.NewViewInvalidated("WAL replica removed after Search")
	}
	return observeSNRPC(ctx, qvc.stats, channel, *source, qvc.selectionConfig().Decay, func() (*viewpb.ReadHitsOnViewResponse, error) {
		return qvc.transport.ReadHitsOnView(ctx, *source, req)
	})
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

func (qvc *SNClient) phase2Candidates(ctx context.Context, channel string, source *types.PChannelInfoAssigned) []types.PChannelInfoAssigned {
	routes, _ := qvc.readyRoutes(qvc.transport.GetAllWALReplicas(ctx, channel), false)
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

func (e *walReplicaExecutor) exhausted(ctx context.Context, qvc *SNClient, channel string) error {
	if s := e.source; s != nil && !qvc.transport.HasWALReplica(ctx, channel, s.Node.ServerID, s.Channel.WALReplicaID) {
		return viewerror.NewViewInvalidated("WAL replica removed after query planning")
	}
	if e.overload != nil {
		if e.lagErr != nil {
			return e.lagErr
		}
		return markWALGroupOverload(e.overload)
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
	qvc *SNClient,
	target *WALTarget,
	call func(types.PChannelInfoAssigned) (T, error),
) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	source := target.Source
	channel := target.PChannel
	if source != nil && source.Channel.Name != channel {
		return zero, viewerror.NewViewInvalidated("plan belongs to another WAL channel")
	}
	if qvc.retryBudget != nil {
		qvc.retryBudget.Deposit(time.Now())
	}
	decay := qvc.selectionConfig().Decay
	routes := qvc.phase2Candidates(ctx, channel, source)
	executor := walReplicaExecutor{source: source}
	for len(routes) > 0 {
		route := routes[0]
		routes = routes[1:]
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		resp, err := observeSNRPC(ctx, qvc.stats, channel, route, decay, func() (T, error) {
			return call(route)
		})
		if err == nil {
			target.Executed = &route
			return resp, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if !executor.retry(route, err) {
			return zero, err
		}
		if merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests) {
			routes = qvc.afterOverload(false, routes, executor.lagErr != nil)
		}
	}
	return zero, executor.exhausted(ctx, qvc, channel)
}

// WALTarget belongs to exactly one worker RPC. Search offsets must be read
// from Executed, which may differ from Source after WAL failover.
type WALTarget struct {
	qviews.StreamingNode
	Source, Executed *types.PChannelInfoAssigned
}

func targetNode(node qviews.WorkNode, source *types.PChannelInfoAssigned) qviews.WorkNode {
	if sn, ok := node.(qviews.StreamingNode); ok {
		return &WALTarget{StreamingNode: sn, Source: source}
	}
	return node
}

func sourceWAL(node qviews.WorkNode) *types.PChannelInfoAssigned {
	if target, ok := node.(*WALTarget); ok {
		if target.Executed != nil {
			return target.Executed
		}
		return target.Source
	}
	return nil
}

func (c *SNClient) SearchOnView(ctx context.Context, target *WALTarget, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return executeWALReplicaRPC(ctx, c, target, func(route types.PChannelInfoAssigned) (*viewpb.SearchOnViewResponse, error) {
		return c.transport.SearchOnView(ctx, route, req)
	})
}

func (c *SNClient) QueryOnView(ctx context.Context, target *WALTarget, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return executeWALReplicaRPC(ctx, c, target, func(route types.PChannelInfoAssigned) (*viewpb.QueryOnViewResponse, error) {
		return c.transport.QueryOnView(ctx, route, req)
	})
}

func (c *SNClient) SearchOnViewStream(ctx context.Context, target *WALTarget, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return executeWALReplicaRPC(ctx, c, target, func(route types.PChannelInfoAssigned) (searchreducestream.ReduceStream, error) {
		return firstWALChunk(c.transport.SearchOnViewStream(ctx, route, req))
	})
}

func (c *SNClient) QueryOnViewStream(ctx context.Context, target *WALTarget, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return executeWALReplicaRPC(ctx, c, target, func(route types.PChannelInfoAssigned) (queryreducestream.ReduceStream, error) {
		return firstWALChunk(c.transport.QueryOnViewStream(ctx, route, req))
	})
}
