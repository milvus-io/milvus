package queryclient

import (
	"context"
	"sync"
	"testing"

	"github.com/bytedance/mockey"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// These contracts model historical post-routing fixtures. Only tests that
// assert router outcomes or inspect wal.PlanOptions patch the router itself.
type legacyPlanner interface {
	GetQueryPlan(context.Context, string, *viewpb.GetQueryPlanRequest, wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error)
}

type legacyService interface {
	// UnavailableQueryNodes snapshots the QN picker used by these RPCs. The
	// channel closes when its membership or connection readiness changes.
	UnavailableQueryNodes() ([]int64, <-chan struct{})
	SearchHitClient[qviews.WorkNode]
	StatisticsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error)

	// SearchOnView executes a vector search on the given work node.
	SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)

	// QueryOnView executes a query (retrieve by expression) on the given work node.
	QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
}

type legacyPlanClient struct {
	planWithOptions func(context.Context, string, *viewpb.GetQueryPlanRequest, wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error)
	plans           map[string]*fixturePlan
	getQueryPlan    func(context.Context, string, *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
}

func (c *legacyPlanClient) GetQueryPlan(ctx context.Context, vc string, request *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
	if c.planWithOptions != nil {
		return c.planWithOptions(ctx, vc, request, opts)
	}
	if c.getQueryPlan != nil {
		resp, err := c.getQueryPlan(ctx, vc, request)
		return resp, nil, err
	}
	return testResponse(c.plans[vc]), nil, nil
}

func (c *legacyPlanClient) GetMVCCTimestamp(context.Context, qviews.ShardID, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return &viewpb.GetMVCCTimestampResponse{}, nil
}

type legacyServiceClient struct {
	legacyService
	searchResults      map[string]*internalpb.SearchResults
	searchOnView       func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	searchOnViewStream func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	queryResults       map[string]*internalpb.RetrieveResults
	queryOnView        func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	queryOnViewStream  func(context.Context, qviews.WorkNode, *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
	queryMu            sync.Mutex
	queryCallCount     int
}

func (*legacyServiceClient) UnavailableQueryNodes() ([]int64, <-chan struct{}) { return nil, nil }
func (c *legacyServiceClient) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	if c.searchOnView != nil {
		return c.searchOnView(ctx, node, req)
	}
	return &viewpb.SearchOnViewResponse{
		LegacyResults: c.searchResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *legacyServiceClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	if c.searchOnViewStream != nil {
		return c.searchOnViewStream(ctx, node, req)
	}
	return &fakeSearchStream{
		ctx:  ctx,
		recv: []fakeSearchStreamRecv{{chunk: c.searchResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

func (c *legacyServiceClient) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	c.queryMu.Lock()
	c.queryCallCount++
	c.queryMu.Unlock()
	if c.queryOnView != nil {
		return c.queryOnView(ctx, node, req)
	}
	return &viewpb.QueryOnViewResponse{
		LegacyResults: c.queryResults[req.GetShardId().GetVchannel()],
	}, nil
}

func (c *legacyServiceClient) QueryOnViewStream(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	if c.queryOnViewStream != nil {
		return c.queryOnViewStream(ctx, node, req)
	}
	return &fakeQueryStream{
		ctx:  ctx,
		recv: []fakeQueryStreamRecv{{chunk: c.queryResults[req.GetShardId().GetVchannel()]}},
	}, nil
}

// Each discovery call returns a private slice, just like the assignment watcher.
type fakeSNTransport struct {
	StreamingNodeTransport
	planner legacyPlanner
	service legacyService
	route   *types.PChannelInfoAssigned
}

func (s *fakeSNTransport) WALReplicas(channel string) ([]types.PChannelInfoAssigned, <-chan struct{}) {
	route := types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: channel, AccessMode: types.AccessModeRW}}
	if s.route != nil {
		route = *s.route
	}
	return []types.PChannelInfoAssigned{route}, nil
}
func (*fakeSNTransport) UnavailableNodes() ([]int64, <-chan struct{}) { return nil, nil }
func (*fakeSNTransport) ReportAssignmentError(context.Context, types.PChannelInfo, error) error {
	return nil
}

func (s *fakeSNTransport) GetQueryPlan(ctx context.Context, _ types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	resp, _, err := s.planner.GetQueryPlan(ctx, req.Vchannel, req, wal.PlanOptions{})
	return resp, err
}

type fakeQNTransport struct{ service legacyService }

func (q fakeQNTransport) UnavailableNodes() ([]int64, <-chan struct{}) {
	return q.service.UnavailableQueryNodes()
}

func (q fakeQNTransport) SearchOnView(ctx context.Context, id int64, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return q.service.SearchOnView(ctx, qviews.NewQueryNode(id), req)
}

func (s *fakeSNTransport) SearchOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return s.service.SearchOnView(ctx, wal.WrapNode(qviews.StreamingNode{PChannel: route.Channel.Name}, s.route), req)
}

func (q fakeQNTransport) SearchOnViewStream(ctx context.Context, id int64, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return q.service.SearchOnViewStream(ctx, qviews.NewQueryNode(id), req)
}

func (s *fakeSNTransport) SearchOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error) {
	return s.service.SearchOnViewStream(ctx, wal.WrapNode(qviews.StreamingNode{PChannel: route.Channel.Name}, s.route), req)
}

func (q fakeQNTransport) QueryOnView(ctx context.Context, id int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return q.service.QueryOnView(ctx, qviews.NewQueryNode(id), req)
}

func (s *fakeSNTransport) QueryOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	return s.service.QueryOnView(ctx, wal.WrapNode(qviews.StreamingNode{PChannel: route.Channel.Name}, s.route), req)
}

func (q fakeQNTransport) QueryOnViewStream(ctx context.Context, id int64, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return q.service.QueryOnViewStream(ctx, qviews.NewQueryNode(id), req)
}

func (s *fakeSNTransport) QueryOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	return s.service.QueryOnViewStream(ctx, wal.WrapNode(qviews.StreamingNode{PChannel: route.Channel.Name}, s.route), req)
}

func (q fakeQNTransport) StatisticsOnView(ctx context.Context, id int64, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error) {
	return q.service.StatisticsOnView(ctx, qviews.NewQueryNode(id), req)
}

func (q fakeQNTransport) ReadHitsOnView(ctx context.Context, id int64, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return q.service.ReadHitsOnView(ctx, qviews.NewQueryNode(id), req)
}

func (s *fakeSNTransport) ReadHitsOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return s.service.ReadHitsOnView(ctx, wal.WrapNode(qviews.StreamingNode{PChannel: route.Channel.Name}, s.route), req)
}

func testSNTransport(plan legacyPlanner, service legacyService) *fakeSNTransport {
	sn := &fakeSNTransport{planner: plan, service: service}
	if p, ok := plan.(*fakeQueryPlanClient); ok {
		sn.route = p.source
	}
	return sn
}

func newTestShard(retries int, plan legacyPlanner, service legacyService) *shardExecutor {
	return newShardExecutor(Config{MaxRetries: retries}, testSNTransport(plan, service), fakeQNTransport{service})
}

func newTestLegacy(cfg Config, plan legacyPlanner, service legacyService, shards resolver.ShardResolver) *legacyClient {
	return newLegacyClient(cfg, testSNTransport(plan, service), fakeQNTransport{service}, shards)
}

func newLegacyTestClient(cfg Config, plan legacyPlanner, service legacyService, shards resolver.ShardResolver) Client {
	return New(cfg, testSNTransport(plan, service), fakeQNTransport{service}, shards)
}

// The real router consumes Unavailable while waiting for a writer. These
// tests inject the final planning outcome at the shard boundary instead.
func mockPlanResult(t *testing.T, plan legacyPlanner) {
	t.Helper()
	patch := mockey.Mock((*wal.Router).GetQueryPlan).To(func(_ *wal.Router, ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
		return plan.GetQueryPlan(ctx, vc, req, opts)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
}
