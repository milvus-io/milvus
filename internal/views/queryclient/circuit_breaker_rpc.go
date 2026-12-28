package queryclient

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Attribute worker failures before reduction, optimization or rendering.
// Retained requery also uses this wrapper but never changes its pinned plan.
type circuitBreakingViewClient struct {
	owner *shardViewQueryClient
	inner ViewQueryServiceClient
}

type workerFailuresKey struct{}

// A reducer can report just one error after joining its children. Keep all
// independent RPC failures for arbitration. Mirror warmup also uses a private
// buffer so its foreground owner controls when observations stop.
type workerFailures struct {
	mu       sync.Mutex
	deferred bool
	failures []*workNodeFailure
}

func (f *workerFailures) take() []*workNodeFailure {
	f.mu.Lock()
	defer f.mu.Unlock()
	failures := f.failures
	f.failures = nil
	return failures
}

func (e *workNodeFailure) observe(ctx context.Context, b *QueryViewCircuitBreaker) {
	b.observe(ctx, e.node, qviews.QueryViewKey{ShardID: e.shardID, QueryViewVersion: e.version}, e.started, e)
}

func (c *circuitBreakingViewClient) workerError(ctx context.Context, node qviews.WorkNode, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, started time.Time, err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	switch classifyQueryError(err) {
	case queryCanceled, queryLocalClient:
		return err
	}
	failure := &workNodeFailure{
		node: node, shardID: qviews.FromProtoShardID(shard),
		version: qviews.FromProtoQueryViewVersion(version), started: started, err: err,
	}
	if qn, ok := node.(qviews.QueryNode); ok {
		failure.nodeID = qn.ID
		var session *viewerror.NodeSessionUnavailable
		if errors.As(err, &session) {
			failure.changed = session.Changed
		}
		if a, _ := ctx.Value(routingAttemptKey{}).(*routingAttempt); a != nil {
			if failure.changed == nil {
				failure.changed = a.pickerChanged
			}
		}
	} else {
		info := viewerror.RPCContextFromDetails(status.Convert(err).Details())
		failure.nodeID = info.GetStreamingNode().GetNodeId()
		if route := contextutil.QueryWALReplica(ctx); failure.nodeID == 0 && route != nil {
			failure.nodeID = route.Node.ServerID
		}
	}
	if group, _ := ctx.Value(workerFailuresKey{}).(*workerFailures); group != nil {
		group.mu.Lock()
		group.failures = append(group.failures, failure)
		group.mu.Unlock()
		if group.deferred {
			return failure
		}
	}
	failure.observe(ctx, c.owner.breaker)
	return failure
}

func observeViewRPC[T any](ctx context.Context, c *circuitBreakingViewClient, node qviews.WorkNode, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, call func() (T, error)) (T, error) {
	started := time.Now()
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
	return resp, c.workerError(ctx, node, shard, version, started, err)
}

func (c *circuitBreakingViewClient) UnavailableQueryNodes() ([]int64, <-chan struct{}) {
	return c.inner.UnavailableQueryNodes()
}

func (c *circuitBreakingViewClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.ShardId, req.Version, func() (*viewpb.SearchOnViewResponse, error) { return c.inner.SearchOnView(ctx, node, req) })
}

func (c *circuitBreakingViewClient) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.ShardId, req.Version, func() (*viewpb.QueryOnViewResponse, error) { return c.inner.QueryOnView(ctx, node, req) })
}

func (c *circuitBreakingViewClient) StatisticsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.ShardId, req.Version, func() (*viewpb.StatisticsOnViewResponse, error) { return c.inner.StatisticsOnView(ctx, node, req) })
}

func (c *circuitBreakingViewClient) ReadHitsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return observeViewRPC(ctx, c, node, req.ShardId, req.Version, func() (*viewpb.ReadHitsOnViewResponse, error) { return c.inner.ReadHitsOnView(ctx, node, req) })
}

type workerChunk interface {
	GetStatus() *commonpb.Status
}

type observedViewStream[T workerChunk] struct {
	reduce.ReduceStream[T]
	observe func(error) error
}

func (s *observedViewStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil {
		// A failed chunk would otherwise lose its worker identity inside
		// the reducer and could be mistaken for a local reduction error.
		err = merr.Error(chunk.GetStatus())
	}
	if err != nil {
		var zero T
		return zero, s.observe(err)
	}
	return chunk, nil
}

func observeViewStream[T workerChunk](ctx context.Context, c *circuitBreakingViewClient, node qviews.WorkNode, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, call func() (reduce.ReduceStream[T], error)) (reduce.ReduceStream[T], error) {
	started := time.Now()
	observe := func(err error) error { return c.workerError(ctx, node, shard, version, started, err) }
	stream, err := call()
	if err != nil || stream == nil {
		return stream, observe(err)
	}
	return &observedViewStream[T]{ReduceStream: stream, observe: observe}, nil
}

func (c *circuitBreakingViewClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (reduce.ReduceStream[*internalpb.SearchResults], error) {
	return observeViewStream(ctx, c, node, req.ShardId, req.Version, func() (reduce.ReduceStream[*internalpb.SearchResults], error) {
		return c.inner.SearchOnViewStream(ctx, node, req)
	})
}

func (c *circuitBreakingViewClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (reduce.ReduceStream[*internalpb.RetrieveResults], error) {
	return observeViewStream(ctx, c, node, req.ShardId, req.Version, func() (reduce.ReduceStream[*internalpb.RetrieveResults], error) {
		return c.inner.QueryOnViewStream(ctx, node, req)
	})
}
