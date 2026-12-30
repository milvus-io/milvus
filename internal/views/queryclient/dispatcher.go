package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// fanOutToWorkNodes dispatches Phase 2 to all work nodes concurrently.
// QN connection failures return promptly for replica reselection. SN failover stays local to the WAL group.
func (s workerDispatcher) fanOutToWorkNodes(
	ctx context.Context,
	workNodes []qviews.WorkNode,
	plan *executionPlan,
	shardID qviews.ShardID,
	dispatchNode func(ctx context.Context, node qviews.WorkNode, plan *executionPlan, shardID qviews.ShardID) error,
) error {
	if foreground := s.opts.mirrorDeadline; foreground != nil {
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

// Each branch owns its options. A stream reducer replaces only failures,
// sharing the branch gate with FilterOnly and sibling sub-searches.
type dispatchOptions struct {
	observation    *dispatchObservation
	scope          qnScope
	failures       *reducerFailures
	gate           *failureGate
	pending        *pendingQNTracker
	clonePayload   bool
	mirrorDeadline *atomic.Pointer[time.Time]
}

type workerDispatcher struct {
	owner *shardExecutor
	opts  dispatchOptions
}

func (s *shardExecutor) dispatch(opts dispatchOptions) workerDispatcher {
	return workerDispatcher{owner: s, opts: opts}
}

type gateState int

const (
	gateDeferred gateState = iota
	gateLive
	gateFrozen
)

// A branch defers observations until the foreground freezes it or hands
// a winning stream to the caller. Only live streams observe subsequent RPCs.
type failureGate struct {
	mu       sync.Mutex
	state    gateState
	buffered []*workNodeFailure
}

func (g *failureGate) record(ctx context.Context, observation *dispatchObservation, failure *workNodeFailure, b *CircuitBreaker) {
	g.mu.Lock()
	state := g.state
	if state == gateDeferred {
		g.buffered = append(g.buffered, failure)
	}
	g.mu.Unlock()
	if state == gateLive {
		failure.observe(ctx, observation, b)
	}
}

func (g *failureGate) activate(ctx context.Context, observation *dispatchObservation, b *CircuitBreaker) {
	g.replay(ctx, gateLive, observation, b)
}

func (g *failureGate) freezeAndReplay(ctx context.Context, observation *dispatchObservation, b *CircuitBreaker) {
	g.replay(ctx, gateFrozen, observation, b)
}

// The foreground supplies attribution. In particular, detached mirror RPCs
// carry no retry context, but their foreground failures belong to the primary.
func (g *failureGate) replay(ctx context.Context, state gateState, observation *dispatchObservation, b *CircuitBreaker) {
	g.mu.Lock()
	if g.state != gateDeferred {
		g.mu.Unlock()
		return
	}
	g.state = state
	buffered := g.buffered
	g.buffered = nil
	g.mu.Unlock()
	for _, failure := range buffered {
		failure.observe(ctx, observation, b)
	}
}

// A reducer reports one error after joining its children. Keep independent
// RPC failures for arbitration, separate from routing observations.
type reducerFailures struct {
	mu       sync.Mutex
	failures []*workNodeFailure
}

func (f *reducerFailures) add(failure *workNodeFailure) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, failure)
}

func (f *reducerFailures) take() []*workNodeFailure {
	f.mu.Lock()
	defer f.mu.Unlock()
	failures := f.failures
	f.failures = nil
	return failures
}

func (e *workNodeFailure) observe(ctx context.Context, observation *dispatchObservation, b *CircuitBreaker) {
	observeWorkerFailure(ctx, b, observation, e.node, qviews.QueryViewKey{ShardID: e.shardID, QueryViewVersion: e.version}, e.started, e)
}

func (c workerDispatcher) workerError(ctx context.Context, node qviews.WorkNode, collectionID int64, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, started time.Time, err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	switch classifyQueryError(err) {
	case queryCanceled, queryLocalClient:
		return err
	}
	failure := &workNodeFailure{
		node: node, collectionID: collectionID, shardID: qviews.FromProtoShardID(shard),
		version: qviews.FromProtoQueryViewVersion(version), started: started, err: err,
	}
	if qn, ok := node.(qviews.QueryNode); ok {
		failure.nodeID = qn.ID
		if a := c.opts.observation; a != nil {
			failure.collectionID = a.collectionID
		}
	} else {
		info := viewerror.RPCContextFromDetails(status.Convert(err).Details())
		failure.nodeID = info.GetStreamingNode().GetNodeId()
		if route := wal.SourceOf(node); failure.nodeID == 0 && route != nil {
			failure.nodeID = route.Node.ServerID
		}
	}
	if group := c.opts.failures; group != nil {
		group.add(failure)
	}
	if gate := c.opts.gate; gate != nil {
		gate.record(ctx, c.opts.observation, failure, c.owner.breaker)
	} else {
		failure.observe(ctx, c.opts.observation, c.owner.breaker)
	}
	return failure
}

type qnScope struct {
	collectionID int64
	decay        time.Duration
}

// Direct and retained reads can bypass executeShard. Their request carries
// the collection when available, otherwise only record global node stats.
func (c workerDispatcher) beginQN(ctx context.Context, node qviews.WorkNode, collectionID int64, started time.Time) (func(), func(error, time.Duration)) {
	qn, ok := node.(qviews.QueryNode)
	if !ok {
		return nil, nil
	}
	scope := c.opts.scope
	if scope.decay == 0 {
		scope = qnScope{collectionID, c.owner.selectionConfig().Decay}
	}
	end := c.owner.qnStats.BeginNode(qn.ID, started, scope.decay)
	return end, func(err error, elapsed time.Duration) {
		class := classifyQueryError(err)
		// Only a consuming Recv may report EOF as a successful observation.
		if errors.Is(err, io.EOF) {
			class = queryNodeFailure
		}
		now := time.Now()
		recordQN(ctx, c.owner.qnStats, routing.QNKey{CollectionID: scope.collectionID, NodeID: qn.ID}, now.Add(-elapsed), now, scope.decay, class)
	}
}

// Track only the time inside a worker call, excluding the fanout barrier.
func trackQN(tracker *pendingQNTracker, node qviews.WorkNode, started time.Time) func() bool {
	if qn, ok := node.(qviews.QueryNode); ok && tracker != nil {
		call := tracker.begin(qn.ID, started)
		return func() bool { return tracker.finish(call) }
	}
	return func() bool { return false }
}

func observeViewRPC[T any](ctx context.Context, c workerDispatcher, node qviews.WorkNode, collectionID int64, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, call func() (T, error)) (T, error) {
	started := time.Now()
	end, record := c.beginQN(ctx, node, collectionID, started)
	finish := trackQN(c.opts.pending, node, started)
	resp, err := call()
	if err == nil {
		switch result := any(resp).(type) {
		case *viewpb.SearchOnViewResponse:
			if result.GetLegacyResults() != nil {
				err = merr.Error(result.GetLegacyResults().GetStatus())
			}
		case *viewpb.QueryOnViewResponse:
			if result.GetLegacyResults() != nil {
				err = merr.Error(result.GetLegacyResults().GetStatus())
			}
		case *viewpb.ReadHitsOnViewResponse:
			if result.GetLegacyResults() != nil {
				err = merr.Error(result.GetLegacyResults().GetStatus())
			}
		}
	}
	err = c.workerError(ctx, node, collectionID, shard, version, started, err)
	if end != nil {
		if !finish() {
			record(err, time.Since(started))
		}
		end()
	}
	return resp, err
}

func (c workerDispatcher) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	routes := c.owner.hitRoutes
	if routes != nil {
		req = locationRequest(req)
	}
	result, err := observeViewRPC(ctx, c, node, req.GetLegacyReq().GetCollectionID(), req.ShardId, req.Version, func() (*viewpb.SearchOnViewResponse, error) {
		switch target := node.(type) {
		case *wal.Target:
			return c.owner.wal.SearchOnView(ctx, target, req)
		case qviews.QueryNode:
			return c.owner.qn.SearchOnView(ctx, target.ID, req)
		default:
			return nil, invalidWorkNodeError(node)
		}
	})
	if err == nil && routes != nil {
		err = routes.recorder(c.opts.observation, node, req)(result.GetLegacyResults())
	}
	return result, err
}

func (c workerDispatcher) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.GetLegacyReq().GetCollectionID(), req.ShardId, req.Version, func() (*viewpb.QueryOnViewResponse, error) {
		switch target := node.(type) {
		case *wal.Target:
			return c.owner.wal.QueryOnView(ctx, target, req)
		case qviews.QueryNode:
			return c.owner.qn.QueryOnView(ctx, target.ID, req)
		default:
			return nil, invalidWorkNodeError(node)
		}
	})
}

func (c workerDispatcher) StatisticsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, 0, req.ShardId, req.Version, func() (*viewpb.StatisticsOnViewResponse, error) {
		target, ok := node.(qviews.QueryNode)
		if !ok {
			return nil, invalidWorkNodeError(node)
		}
		return c.owner.qn.StatisticsOnView(ctx, target.ID, req)
	})
}

func (c workerDispatcher) ReadHitsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.GetCollectionId(), req.ShardId, req.Version, func() (*viewpb.ReadHitsOnViewResponse, error) {
		switch target := node.(type) {
		case *wal.Target:
			return c.owner.wal.ReadHitsOnView(ctx, target, req)
		case qviews.QueryNode:
			return c.owner.qn.ReadHitsOnView(ctx, target.ID, req)
		default:
			return nil, invalidWorkNodeError(node)
		}
	})
}

type workerChunk interface {
	GetStatus() *commonpb.Status
}

type observedViewStream[T workerChunk] struct {
	reduce.ReduceStream[T]
	observe      func(error) error
	start, first sync.Once
	track        func() func() bool
	pending      func() bool
	record       func(error, time.Duration)
	finish       func()
}

func (s *observedViewStream[T]) Recv() (T, error) {
	if s.track != nil {
		s.start.Do(func() { s.pending = s.track() })
	}
	started := time.Now()
	chunk, err := s.ReduceStream.Recv()
	elapsed := time.Since(started)
	if err == nil {
		// A failed chunk would otherwise lose its worker identity inside
		// the reducer and could be mistaken for a local reduction error.
		err = merr.Error(chunk.GetStatus())
	}
	if err != nil {
		err = s.observe(err)
	}
	if s.record != nil {
		s.first.Do(func() {
			if s.pending == nil || !s.pending() {
				s.record(err, elapsed)
			}
		})
	}
	if err != nil {
		if s.finish != nil {
			s.finish()
		}
		var zero T
		return zero, err
	}
	return chunk, nil
}

func (s *observedViewStream[T]) Close() error {
	if s.track != nil {
		s.start.Do(func() {})
		s.first.Do(func() {
			if s.pending != nil {
				s.pending()
			}
		})
	}
	if s.finish != nil {
		s.finish()
	}
	return s.ReduceStream.Close()
}

func observeViewStream[T workerChunk](ctx context.Context, c workerDispatcher, node qviews.WorkNode, collectionID int64, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, call func() (reduce.ReduceStream[T], error)) (reduce.ReduceStream[T], error) {
	started := time.Now()
	end, record := c.beginQN(ctx, node, collectionID, started)
	observe := func(err error) error { return c.workerError(ctx, node, collectionID, shard, version, started, err) }
	finish := trackQN(c.opts.pending, node, started)
	stream, err := call()
	openDuration := time.Since(started)
	overtaken := finish()
	if err != nil || stream == nil {
		if err == nil && end != nil {
			err = merr.WrapErrServiceUnavailableMsg("QueryNode returned a nil query stream")
		}
		err = observe(err)
		if end != nil {
			if !overtaken {
				record(err, time.Since(started))
			}
			end()
		}
		return stream, err
	}
	result := &observedViewStream[T]{ReduceStream: stream, observe: observe}
	if end != nil {
		release := sync.OnceFunc(end)
		stopCancel := context.AfterFunc(ctx, release)
		result.finish = func() { stopCancel(); release() }
		if c.opts.pending != nil {
			result.track = func() func() bool { return trackQN(c.opts.pending, node, time.Now()) }
		}
		result.record = func(err error, recvDuration time.Duration) {
			if overtaken {
				return
			}
			// Cancellation without consumption is not a successful sample.
			if errors.Is(err, io.EOF) {
				err = nil
			}
			if err != nil || ctx.Err() == nil {
				record(err, openDuration+recvDuration)
			}
		}
	}
	return result, nil
}

func (c workerDispatcher) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (reduce.ReduceStream[*internalpb.SearchResults], error) {
	routes := c.owner.hitRoutes
	if routes != nil {
		req = locationRequest(req)
	}
	stream, err := observeViewStream(ctx, c, node, req.GetLegacyReq().GetCollectionID(), req.ShardId, req.Version, func() (reduce.ReduceStream[*internalpb.SearchResults], error) {
		switch target := node.(type) {
		case *wal.Target:
			return c.owner.wal.SearchOnViewStream(ctx, target, req)
		case qviews.QueryNode:
			return c.owner.qn.SearchOnViewStream(ctx, target.ID, req)
		default:
			return nil, invalidWorkNodeError(node)
		}
	})
	if err == nil && routes != nil {
		stream = &locationStream{ReduceStream: stream, record: routes.recorder(c.opts.observation, node, req)}
	}
	return stream, err
}

func (c workerDispatcher) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (reduce.ReduceStream[*internalpb.RetrieveResults], error) {
	return observeViewStream(ctx, c, node, req.GetLegacyReq().GetCollectionID(), req.ShardId, req.Version, func() (reduce.ReduceStream[*internalpb.RetrieveResults], error) {
		switch target := node.(type) {
		case *wal.Target:
			return c.owner.wal.QueryOnViewStream(ctx, target, req)
		case qviews.QueryNode:
			return c.owner.qn.QueryOnViewStream(ctx, target.ID, req)
		default:
			return nil, invalidWorkNodeError(node)
		}
	})
}

func invalidWorkNodeError(node qviews.WorkNode) error {
	if node == nil {
		return viewerror.NewUnknownError("nil query view work node")
	}
	return viewerror.NewUnknownError("unknown query view work node %s", node.String())
}

// Admission refusals can trigger a replica switch without changing node health.
func recordQN(ctx context.Context, stats *routing.QNStats, k routing.QNKey, start, now time.Time, decay time.Duration, class queryErrorClass) {
	switch class {
	case queryOK:
		stats.RecordSuccess(k, start, now, decay)
	case queryNodeFailure, queryTransient:
		stats.RecordFailure(ctx, k, start, now, decay)
	}
}
