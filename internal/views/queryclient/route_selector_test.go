package queryclient

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRandomRouteSelector(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, true)
	addAlternative(resp, 1, 13)
	resp.Groups[0].Routes[2].Dispatch = &viewpb.RouteDispatch{Weight: 0.25}
	resp.Groups[0].Routes[0].Dispatch = &viewpb.RouteDispatch{Weight: 0.75}
	plan, err := resolvePlan(req, resp, nil)
	require.NoError(t, err)
	selectRoute := func(f RouteFilter) SelectionResult {
		result, ok := (RandomRouteSelector{}).Select(t.Context(), plan, f)
		require.True(t, ok)
		return result
	}
	var counts [3]int
	for range 6000 {
		result := selectRoute(RouteFilter{})
		require.True(t, result.HasDifferentReplica)
		counts[result.Primary.WorkNodes[0].(qviews.QueryNode).ID-11]++
	}
	require.InDelta(t, 3000, counts[1], 300)
	require.InDelta(t, 750, counts[2], 200)
	blocked := func(ids ...int64) *qviews.QueryRoutingExclusions {
		return qviews.NewQueryRoutingExclusions(req.Vchannel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: ids})
	}
	f := RouteFilter{BypassHandoff: true, FailedQueryNodes: map[int64]struct{}{12: {}}}
	require.Same(t, plan.Routes[2], selectRoute(f).Primary)
	f.Exclusions = blocked(12, 13)
	require.Same(t, plan.Routes[0], selectRoute(f).Primary)
	f.Exclusions = blocked(12)
	f.BypassHandoff = false
	plan.Routes[0].Dispatch.Weight = 0
	plan.Routes[2].Dispatch.Weight = 0
	seen := map[*CandidateRoute]bool{}
	for range 100 {
		seen[selectRoute(f).Primary] = true
	}
	require.Len(t, seen, 2)
	f.TriedReplicas = map[int64]struct{}{1: {}}
	f.RequireNewReplica = true
	_, ok := (RandomRouteSelector{}).Select(t.Context(), plan, f)
	require.False(t, ok)
}

func TestResolveRestoresBeforeFilterAndClonesBeforeHybridTuning(t *testing.T) {
	input := hybridStreamRequest()
	input.SubReqs[0].PlaceholderGroup = []byte("input")
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, false)
	g := resp.Groups[0]
	g.DataVersion.StreamingVersion = 2
	g.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(input)}
	g.GetLegacySearchRequest().SubReqs[0].PlaceholderGroup = []byte("optimized")
	old := proto.CloneOf(g)
	old.DataVersion.StreamingVersion = 1
	old.Routes[0].WorkNodes[0].GetQueryNode().NodeId = 12
	resp.Groups = append(resp.Groups, old)
	qviews.OmitUnchangedQueryPayloads(resp, req)
	plan, err := resolvePlan(req, resp, nil)
	require.NoError(t, err)
	result, ok := (RandomRouteSelector{}).Select(t.Context(), plan, RouteFilter{Exclusions: qviews.NewQueryRoutingExclusions(req.Vchannel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}})})
	require.True(t, ok)
	route := result.Primary
	before := proto.CloneOf(route.Group.SearchReq)
	require.Equal(t, []byte("optimized"), before.SubReqs[0].PlaceholderGroup)
	client := newShardViewQueryClient(2, nil, &legacyServiceClient{})
	defer client.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			branch := route.prepare(nil)
			assert.NoError(t, client.prepareSearchOptimization(t.Context(), branch.response, route.ShardID, 1, &searchOptimization{}, nil))
			sub := branch.response.GetLegacySearchRequest().SubReqs[0]
			sub.Topk++
			sub.PlaceholderGroup[0] = 'X'
		})
	}
	wg.Wait()
	require.True(t, proto.Equal(before, route.Group.SearchReq))
	require.True(t, proto.Equal(before, plan.Groups[0].SearchReq))
}

func TestResolveRejectsBrokenRoutes(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	for _, mutate := range []func(*viewpb.QueryPlanGroup){
		func(g *viewpb.QueryPlanGroup) { g.Routes[0] = nil },
		func(g *viewpb.QueryPlanGroup) { g.Routes[0].Dispatch = &viewpb.RouteDispatch{Weight: math.NaN()} },
		func(g *viewpb.QueryPlanGroup) { g.Routes[0].Dispatch = &viewpb.RouteDispatch{Mirror: true} },
		func(g *viewpb.QueryPlanGroup) { g.Routes = append(g.Routes, g.Routes[0]) },
		func(g *viewpb.QueryPlanGroup) { g.Routes[0].WorkNodes[0] = nil },
		func(g *viewpb.QueryPlanGroup) {
			g.Routes[0].WorkNodes[0].SubSelections = []*viewpb.SegmentSelection{{}}
		},
	} {
		resp := retrySearchPlan(req.Vchannel, 1, 11, false)
		mutate(resp.Groups[0])
		_, err := resolvePlan(req, resp, nil)
		require.Error(t, err)
	}
}

func TestLocallyFilteredROPlanReplansWriterFirst(t *testing.T) {
	ro := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{AccessMode: types.AccessModeRO, WALReplicaID: 7}}
	rw := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{AccessMode: types.AccessModeRW, WALReplicaID: 8}}
	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	plans := 0
	planner := &legacyPlanClient{getQueryPlan: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		if plans == 1 {
			require.Nil(t, req.RoutingConstraints)
			contextutil.RecordQueryWALReplica(ctx, ro)
			return retrySearchPlan(vc, 1, 11, false), nil
		}
		require.Equal(t, 2, plans)
		require.True(t, req.PrimaryOnly)
		require.True(t, contextutil.WriterFirstQueryPlan(ctx))
		require.True(t, contextutil.FailFastQueryPlan(ctx))
		require.Equal(t, ro, contextutil.PreviousQueryWALReplica(ctx))
		require.Len(t, req.RoutingConstraints.ExcludedQueryViews, 1)
		contextutil.RecordQueryWALReplica(ctx, rw)
		return retrySearchPlan(vc, 2, 12, false), nil
	}}
	client := newShardViewQueryClient(1, planner, &legacyServiceClient{searchOnView: func(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		assert.Equal(t, qviews.NewQueryNode(12), node)
		assert.Same(t, rw, contextutil.QueryWALReplica(ctx))
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
	}})
	defer client.Close()
	attempt, _ := client.breaker.begin(ctx, "p_1v0", nil, nil)
	client.breaker.observe(attempt, qviews.NewQueryNode(11), breakerTestKey("p_1v0", 1, 0, 1), time.Now(), viewerror.NewViewInvalidated("retired"))
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, 2, plans)
	require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
}

func TestLocalCandidatesShareShardBudget(t *testing.T) {
	retry := NewQueryRetryContext()
	retry.maxShardAttempts = 3
	ctx := WithQueryRetryContext(t.Context(), retry)
	plans, calls := 0, 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		resp := retrySearchPlan(vc, 1, 11, true)
		addAlternative(resp, 3, 13)
		addAlternative(resp, 4, 14)
		return resp, nil
	}}
	client := newShardViewQueryClient(4, planner, &legacyServiceClient{searchOnView: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		calls++
		return nil, viewerror.NewViewInvalidated("retired")
	}})
	defer client.Close()
	_, err := client.Search(ctx, retrySearchRequest())
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	require.Equal(t, 3, calls)
	require.Equal(t, 1, plans)
	require.Equal(t, calls, retry.ShardAttempts(1, "p_1v0"))
}

func TestFirstHopSendsOnlyGoneNodes(t *testing.T) {
	retry := NewQueryRetryContext()
	retry.excludeNode(22, localNodeExclusion{until: time.Now().Add(time.Minute)})
	ctx := WithQueryRetryContext(t.Context(), retry)
	plan := &fakeQueryPlanClient{plan: newTestSearchQueryPlan(qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}, &viewpb.QueryPlanMVCC{})}
	client := newShardViewQueryClient(1, plan, &fakeViewQueryServiceClient{searchResponse: &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}})
	defer client.Close()
	client.breaker.excludeGone(t.Context(), 33, localNodeExclusion{until: time.Now().Add(time.Minute)})
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, []int64{33}, plan.planReq.GetRoutingConstraints().GetExcludedQueryNodeIds())
}

func TestFourReplicaOverloadStopsAfterOneSwitch(t *testing.T) {
	retry := NewQueryRetryContext()
	plans := 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		resp := retrySearchPlan(vc, 1, 11, true)
		addAlternative(resp, 3, 13)
		addAlternative(resp, 4, 14)
		return resp, nil
	}}
	var dispatched []int64
	client := newShardViewQueryClient(4, planner, &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		dispatched = append(dispatched, req.ShardId.ReplicaId)
		return nil, merr.ErrServiceTooManyRequests
	}})
	defer client.Close()
	_, err := client.Search(WithQueryRetryContext(t.Context(), retry), retrySearchRequest())
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	require.Equal(t, 1, plans)
	require.Len(t, dispatched, 2)
	require.NotEqual(t, dispatched[0], dispatched[1])
	require.Equal(t, 2, retry.ShardAttempts(1, "p_1v0"))
	require.Empty(t, client.breaker.nodes)
	require.Empty(t, retry.failedNodes)
}

func TestHybridMirrorWarmupKeepsIndependentRequests(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: hybridStreamRequest()}}
	resp := mirroredTestPlan(qviews.ShardID{VChannel: req.Vchannel, ReplicaID: 1}, req)
	resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(req.GetLegacySearchRequest())}
	plan, err := resolvePlan(req, resp, nil)
	require.NoError(t, err)
	pick, ok := (RandomRouteSelector{}).Select(t.Context(), plan, RouteFilter{AllowMirror: true})
	require.True(t, ok)
	require.NotNil(t, pick.Mirror)
	client := newShardViewQueryClient(1, nil, &legacyServiceClient{})
	defer client.Close()
	primary := pick.Primary.prepare(nil)
	primary.mirror, primary.warmupTimeoutMs = pick.Mirror, 5000
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	result := raceMirror(t.Context(), client.ctx, primary, func(ctx context.Context, branch *plannedShard, _ *batchResponses[int]) error {
		err := client.prepareSearchOptimization(ctx, branch.response, branch.plan.ShardID, 1, &searchOptimization{}, nil)
		branch.response.GetLegacySearchRequest().SubReqs[0].Topk = branch.response.Version.QueryVersion
		if branch == primary {
			<-started
			return err
		}
		close(started)
		select {
		case <-release:
			branch.response.GetLegacySearchRequest().SubReqs[0].Topk++
		case <-ctx.Done():
			err = ctx.Err()
		}
		finished <- err
		return err
	})
	close(release)
	require.NoError(t, <-finished)
	require.NoError(t, result.err)
	require.Same(t, primary.plan, result.plan)
	require.EqualValues(t, 1, primary.response.GetLegacySearchRequest().SubReqs[0].Topk)
	require.True(t, proto.Equal(req.GetLegacySearchRequest(), plan.Groups[0].SearchReq))
}

func TestInvalidStreamCannotDispatchLocalCandidates(t *testing.T) {
	client := newShardViewQueryClient(4, nil, &legacyServiceClient{})
	defer client.Close()
	for _, req := range []*ShardSearchRequest{nil, {Req: &internalpb.SearchRequest{IsAdvanced: true}}} {
		streams, plan, err := client.SearchStreams(t.Context(), req, 128)
		require.Error(t, err)
		require.Nil(t, streams)
		require.Nil(t, plan)
	}
}

func TestWeightedCandidatePool(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{CollectionId: 99, Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, true)
	addAlternative(resp, 1, 13)
	plan, err := resolvePlan(req, resp, nil)
	require.NoError(t, err)
	require.EqualValues(t, 99, plan.CollectionID)
	a, b, c := plan.Routes[0], plan.Routes[1], plan.Routes[2]
	f := RouteFilter{BypassHandoff: true, FailedQueryNodes: map[int64]struct{}{13: {}}, selection: SelectionConfig{LatencyWeighted: true, Decay: time.Minute}}
	// A healthy lower version cannot make a replica with a failed target disjoint.
	require.Equal(t, []int64{2}, filterCandidatePool(plan, f).ids)
	for _, s := range []RouteSelector{RandomRouteSelector{}, latencyWeightedSelector{}} {
		result, ok := s.Select(t.Context(), plan, f)
		require.True(t, ok)
		require.Same(t, b, result.Primary)
	}
	f.BypassHandoff = false
	require.Len(t, filterCandidatePool(plan, f).ids, 2)
	f.TriedReplicas = map[int64]struct{}{1: {}, 2: {}}
	require.Len(t, filterCandidatePool(plan, f).ids, 2)
	require.Same(t, c, costRoutes([]*CandidateRoute{a, c}, true)[0])
	require.Same(t, c, costRoutes([]*CandidateRoute{c, a}, true)[0])
	nodes := map[int64]nodeEstimate{
		11: {known: true, mean: time.Millisecond, inflight: 1},
		13: {penalty: 8 * time.Millisecond},
	}
	routes := []*CandidateRoute{a, c}
	require.Len(t, costRoutes(routes, false), 2)
	require.Equal(t, float64(5*time.Millisecond), replicaCost(routes, nodes, time.Millisecond))
	a.Dispatch = &viewpb.RouteDispatch{Weight: 0.75}
	c.Dispatch = &viewpb.RouteDispatch{Weight: 0.25}
	require.Equal(t, float64(3500*time.Microsecond), replicaCost(routes, nodes, time.Millisecond))
	a.Dispatch.Weight, c.Dispatch.Weight = 0, 0
	require.Equal(t, float64(5*time.Millisecond), replicaCost(routes, nodes, time.Millisecond))
	c.Dispatch.Mirror = true
	require.Same(t, a, costRoutes(routes, false)[0])
	require.Same(t, a, costRoutes([]*CandidateRoute{c, a}, false)[0])
	sn := qviews.NewStreamingNodeFromVChannel(req.Vchannel)
	require.Equal(t, float64(minNodeCost), (&CandidateRoute{WorkNodes: []qviews.WorkNode{sn}}).cost(nodes, time.Second))
	a.WorkNodes = append(a.WorkNodes, sn, qviews.NewQueryNode(13))
	require.Equal(t, float64(8*time.Millisecond), a.cost(nodes, time.Millisecond))
}

func TestWeightedReplicaShare(t *testing.T) {
	now := time.Now()
	const decay = time.Minute
	stats := &qnStatsStore{}
	selector := latencyWeightedSelector{stats}
	plan := &ResolvedPlan{CollectionID: 1}
	for id := int64(1); id <= 2; id++ {
		plan.Routes = append(plan.Routes, &CandidateRoute{ShardID: qviews.ShardID{ReplicaID: id}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(id)}})
	}
	firstShare := func(floor float64) float64 {
		f := RouteFilter{selection: SelectionConfig{LatencyWeighted: true, Decay: decay, MinShare: floor}}
		n := 0
		for range 4000 {
			res, _ := selector.Select(t.Context(), plan, f)
			if res.Primary == plan.Routes[0] {
				n++
			}
		}
		return float64(n) / 4000
	}
	require.InDelta(t, 0.5, firstShare(0), 0.06)
	stats.record(t.Context(), qnKey{1, 1}, now.Add(-time.Millisecond), now, decay, queryOK)
	// An unknown node starts at the known mean.
	require.InDelta(t, 0.5, firstShare(0), 0.06)
	stats.record(t.Context(), qnKey{1, 2}, now.Add(-time.Millisecond), now, decay, queryOK)
	stats.record(t.Context(), qnKey{1, 2}, now, now, decay, queryQNOverload)
	require.InDelta(t, 0.5, firstShare(0), 0.06)
	for range 3 {
		stats.record(t.Context(), qnKey{1, 2}, now, now, decay, queryNodeFailure)
	}
	require.Greater(t, firstShare(0), 0.97)
	require.InDelta(t, 0.8, firstShare(0.2), 0.05)
	require.InDelta(t, 0.5, firstShare(0.8), 0.06)
	stats.record(t.Context(), qnKey{2, 1}, now.Add(-time.Second), now, decay, queryOK)
	require.Equal(t, time.Millisecond, stats.estimate(qnKey{1, 1}, now, decay).mean)
	require.Greater(t, stats.estimate(qnKey{3, 1}, now, decay).mean, 400*time.Millisecond)
	plan.Routes[1].WorkNodes = []qviews.WorkNode{qviews.NewStreamingNodeFromVChannel("p_1v0"), qviews.NewQueryNode(1)}
	require.InDelta(t, 0.5, firstShare(0), 0.06)
}
