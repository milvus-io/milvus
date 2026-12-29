package routing

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRandomRouteSelector(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, true)
	addAlternative(resp, 1, 13)
	resp.Groups[0].Routes[2].Dispatch = &viewpb.RouteDispatch{Weight: 0.25}
	resp.Groups[0].Routes[0].Dispatch = &viewpb.RouteDispatch{Weight: 0.75}
	plan, err := ParsePlan(req, resp, nil)
	require.NoError(t, err)
	selectRoute := func(f RouteFilter) SelectionResult {
		result, ok := (RandomSelector{}).Select(t.Context(), plan, f)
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
	_, ok := (RandomSelector{}).Select(t.Context(), plan, f)
	require.False(t, ok)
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
		_, err := ParsePlan(req, resp, nil)
		require.Error(t, err)
	}
}

func TestWeightedCandidatePool(t *testing.T) {
	req := &viewpb.GetQueryPlanRequest{CollectionId: 99, Vchannel: "p_1v0", Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	resp := retrySearchPlan(req.Vchannel, 1, 11, true)
	addAlternative(resp, 1, 13)
	plan, err := ParsePlan(req, resp, nil)
	require.NoError(t, err)
	require.EqualValues(t, 99, plan.CollectionID)
	a, b, c := plan.Routes[0], plan.Routes[1], plan.Routes[2]
	f := RouteFilter{BypassHandoff: true, FailedQueryNodes: map[int64]struct{}{13: {}}, Selection: ha.SelectionConfig{LatencyWeighted: true, Decay: time.Minute}}
	// A healthy lower version cannot make a replica with a failed target disjoint.
	require.Equal(t, []int64{2}, filterCandidatePool(plan, f).ids)
	for _, s := range []Selector{RandomSelector{}, LatencyWeightedSelector{}} {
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
	nodes := map[int64]ha.NodeEstimate{
		11: {Known: true, Mean: time.Millisecond, Inflight: 1},
		13: {Penalty: 8 * time.Millisecond},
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
	stats := NewQNStats()
	selector := NewLatencyWeightedSelector(stats)
	plan := &ResolvedPlan{CollectionID: 1}
	for id := int64(1); id <= 2; id++ {
		plan.Routes = append(plan.Routes, &CandidateRoute{ShardID: qviews.ShardID{ReplicaID: id}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(id)}})
	}
	firstShare := func(floor float64) float64 {
		f := RouteFilter{Selection: ha.SelectionConfig{LatencyWeighted: true, Decay: decay, MinShare: floor}}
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
	stats.RecordSuccess(QNKey{1, 1}, now.Add(-time.Millisecond), now, decay)
	// An unknown node starts at the known mean.
	require.InDelta(t, 0.5, firstShare(0), 0.06)
	stats.RecordSuccess(QNKey{1, 2}, now.Add(-time.Millisecond), now, decay)

	require.InDelta(t, 0.5, firstShare(0), 0.06)
	for range 3 {
		stats.RecordFailure(t.Context(), QNKey{1, 2}, now, now, decay)
	}
	require.Greater(t, firstShare(0), 0.97)
	require.InDelta(t, 0.8, firstShare(0.2), 0.05)
	require.InDelta(t, 0.5, firstShare(0.8), 0.06)
	stats.RecordSuccess(QNKey{2, 1}, now.Add(-time.Second), now, decay)
	require.Equal(t, time.Millisecond, stats.Estimate(QNKey{1, 1}, now, decay).Mean)
	require.Greater(t, stats.Estimate(QNKey{3, 1}, now, decay).Mean, 400*time.Millisecond)
	plan.Routes[1].WorkNodes = []qviews.WorkNode{qviews.NewStreamingNodeFromVChannel("p_1v0"), qviews.NewQueryNode(1)}
	require.InDelta(t, 0.5, firstShare(0), 0.06)
}

func retrySearchPlan(_ string, replica, node int64, alternative bool) *viewpb.GetQueryPlanResponse {
	group := &viewpb.QueryPlanGroup{DataVersion: &viewpb.DataVersion{}, Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	resp := &viewpb.GetQueryPlanResponse{Groups: []*viewpb.QueryPlanGroup{group}, Mvcc: &viewpb.QueryPlanMVCC{}}
	addAlternative(resp, replica, node)
	group.Routes[0].QueryVersion = 1
	if alternative {
		addAlternative(resp, replica+1, node+1)
	}
	return resp
}

func addAlternative(resp *viewpb.GetQueryPlanResponse, id, node int64) {
	g := resp.Groups[0]
	g.Routes = append(g.Routes, &viewpb.ReplicaRoute{ReplicaId: id, QueryVersion: 2, WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node}}}}})
}
