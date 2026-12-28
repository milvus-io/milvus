package queryclient

import (
	"context"
	"math"
	"math/rand/v2"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ResolvedPlan owns one Phase 1 response. All groups and routes are immutable.
type ResolvedPlan struct {
	VChannel   string
	WALReplica *types.PChannelInfoAssigned
	MVCC       *viewpb.QueryPlanMVCC
	Groups     []*ResolvedGroup
	Routes     []*CandidateRoute
}

type ResolvedGroup struct {
	Plan               *ResolvedPlan
	DataVersion        qviews.DataVersion
	LoadInfoVersion    uint64
	SearchReq          *internalpb.SearchRequest
	RetrieveReq        *internalpb.RetrieveRequest
	StatisticsReq      *viewpb.StatisticsRequest
	InlineResponse     *viewpb.GrowingInlineResponse
	ExecutionSummary   *viewpb.ExecutionSummary
	ClientOptimizeInfo *viewpb.QueryPlanClientOptimizeInfo
}

type CandidateRoute struct {
	Group     *ResolvedGroup
	ShardID   qviews.ShardID
	Version   qviews.QueryViewVersion
	WorkNodes []qviews.WorkNode
	RawNodes  []*viewpb.QueryPlanWorkNode
	Dispatch  *viewpb.RouteDispatch
}

func (r *CandidateRoute) key() qviews.QueryViewKey {
	return qviews.QueryViewKey{ShardID: r.ShardID, QueryViewVersion: r.Version}
}

func resolvePlan(req *viewpb.GetQueryPlanRequest, resp *viewpb.GetQueryPlanResponse, source *types.PChannelInfoAssigned) (*ResolvedPlan, error) {
	if err := qviews.RestoreQueryPlanPayloads(resp, req); err != nil {
		return nil, err
	}
	plan := &ResolvedPlan{VChannel: req.Vchannel, WALReplica: source, MVCC: resp.Mvcc}
	byReplica := make(map[int64][]*CandidateRoute)
	for _, wire := range resp.Groups {
		g := &ResolvedGroup{
			Plan: plan, DataVersion: qviews.FromProtoDataVersion(wire.DataVersion), LoadInfoVersion: wire.LoadInfoVersion,
			SearchReq: wire.GetLegacySearchRequest(), RetrieveReq: wire.GetLegacyRetrieveRequest(),
			StatisticsReq: wire.GetStatisticsRequest(), InlineResponse: wire.GrowingInlineResponse,
			ExecutionSummary: wire.ExecutionSummary, ClientOptimizeInfo: wire.ClientOptimizeInfo,
		}
		plan.Groups = append(plan.Groups, g)
		for _, raw := range wire.Routes {
			if raw == nil || raw.ReplicaId == qviews.UnknownReplicaID {
				return nil, merr.WrapErrServiceInternalMsg("invalid query replica route")
			}
			if d := raw.Dispatch; d != nil && (math.IsNaN(d.Weight) || d.Weight < 0 || d.Weight > 1 || d.Mirror && d.Weight != 0) {
				return nil, merr.WrapErrServiceInternalMsg("invalid query dispatch weight")
			}
			route := &CandidateRoute{
				Group: g, ShardID: qviews.ShardID{VChannel: req.Vchannel, ReplicaID: raw.ReplicaId},
				Version:  qviews.QueryViewVersion{DataVersion: g.DataVersion, QueryVersion: raw.QueryVersion},
				RawNodes: raw.WorkNodes, Dispatch: raw.Dispatch,
			}
			for _, n := range raw.WorkNodes {
				switch {
				case n.GetQueryNode() != nil:
					route.WorkNodes = append(route.WorkNodes, qviews.NewQueryNode(n.GetQueryNode().NodeId))
				case n.GetStreamingNode() != nil && g.StatisticsReq == nil:
					route.WorkNodes = append(route.WorkNodes, qviews.StreamingNode{PChannel: n.GetStreamingNode().Pchannel})
				default:
					return nil, merr.WrapErrServiceInternalMsg("invalid query plan worker")
				}
				if len(n.SubSelections) != 0 && len(n.SubSelections) != len(g.SearchReq.GetSubReqs()) {
					return nil, merr.WrapErrServiceInternalMsg("Hybrid query plan changed the sub-selection count")
				}
			}
			plan.Routes = append(plan.Routes, route)
			byReplica[raw.ReplicaId] = append(byReplica[raw.ReplicaId], route)
		}
	}
	if len(byReplica) > 4 {
		return nil, merr.WrapErrServiceInternalMsg("too many query plan replicas")
	}
	for _, routes := range byReplica {
		if len(routes) > 2 || len(routes) == 1 && routes[0].Dispatch.GetMirror() {
			return nil, merr.WrapErrServiceInternalMsg("invalid query plan route count")
		}
		if len(routes) == 2 && (routes[0].Version == routes[1].Version || routes[0].Dispatch.GetMirror() && routes[1].Dispatch.GetMirror()) {
			return nil, merr.WrapErrServiceInternalMsg("invalid query plan route pairing")
		}
	}
	return plan, nil
}

// RouteFilter is rebuilt from the current admission snapshot before each pick.
type RouteFilter struct {
	Exclusions                                    *qviews.QueryRoutingExclusions
	TriedRoutes                                   map[qviews.QueryViewKey]struct{}
	TriedReplicas                                 map[int64]struct{}
	FailedQueryNodes                              map[int64]struct{}
	AllowMirror, BypassHandoff, RequireNewReplica bool
}

type SelectionResult struct {
	Primary, Mirror                          *CandidateRoute
	WarmupTimeoutMs                          int64
	HasDifferentReplica, HasLocalAlternative bool
}

type RouteSelector interface {
	Select(context.Context, *ResolvedPlan, RouteFilter) (SelectionResult, bool)
}

type RandomRouteSelector struct{}

func (f RouteFilter) eligible(r *CandidateRoute) bool {
	if _, ok := f.TriedRoutes[r.key()]; ok {
		return false
	}
	if _, ok := f.TriedReplicas[r.ShardID.ReplicaID]; ok && f.RequireNewReplica {
		return false
	}
	if f.Exclusions.ExcludesReplica(r.ShardID.ReplicaID) || f.Exclusions.ExcludesView(r.key()) {
		return false
	}
	for _, n := range r.WorkNodes {
		if qn, ok := n.(qviews.QueryNode); ok {
			if f.Exclusions.ExcludesNode(qn.ID) {
				return false
			}
		}
	}
	return true
}

func (r *CandidateRoute) touches(ids map[int64]struct{}) bool {
	for _, n := range r.WorkNodes {
		if qn, ok := n.(qviews.QueryNode); ok {
			if _, found := ids[qn.ID]; found {
				return true
			}
		}
	}
	return false
}

func (RandomRouteSelector) Select(ctx context.Context, plan *ResolvedPlan, f RouteFilter) (SelectionResult, bool) {
	var result SelectionResult
	live := make(map[int64][]*CandidateRoute)
	var fresh, used []int64
	for _, r := range plan.Routes {
		if !f.eligible(r) {
			continue
		}
		id := r.ShardID.ReplicaID
		if len(live[id]) == 0 {
			if _, tried := f.TriedReplicas[id]; tried {
				used = append(used, id)
			} else {
				fresh = append(fresh, id)
			}
		}
		live[id] = append(live[id], r)
	}
	if len(live) == 0 || ctx.Err() != nil {
		return result, false
	}
	pool := fresh
	if len(pool) == 0 {
		pool = used
	}
	// Avoid a failed worker when another fresh replica is independent.
	// This preference cannot eliminate the only surviving route.
	if len(f.FailedQueryNodes) > 0 && len(pool) > 1 {
		var disjoint []int64
		for _, id := range pool {
			for _, r := range live[id] {
				if !r.touches(f.FailedQueryNodes) {
					disjoint = append(disjoint, id)
					break
				}
			}
		}
		if len(disjoint) > 0 {
			pool = disjoint
		}
	}
	routes := live[pool[rand.IntN(len(pool))]]
	result.HasDifferentReplica = len(fresh) > 1
	result.Primary = pickRoute(routes, f.BypassHandoff)
	for _, r := range routes {
		if r == result.Primary {
			continue
		}
		if f.AllowMirror && !f.BypassHandoff && r.Dispatch.GetMirror() {
			result.Mirror = r
			result.WarmupTimeoutMs = r.Dispatch.WarmupTimeoutMs
		}
	}
	result.HasLocalAlternative = len(live) > 1 || len(routes) > 1 && result.Mirror == nil
	return result, true
}

func pickRoute(routes []*CandidateRoute, bypass bool) *CandidateRoute {
	if len(routes) == 1 {
		return routes[0]
	}
	a, b := routes[0], routes[1]
	if bypass {
		if b.Version.GT(a.Version) {
			return b
		}
		return a
	}
	weight := func(r *CandidateRoute) float64 {
		if r.Dispatch == nil {
			return 1
		}
		return r.Dispatch.Weight
	}
	x, y := weight(a), weight(b)
	if x+y == 0 {
		return routes[rand.IntN(len(routes))]
	}
	if rand.Float64()*(x+y) < x {
		return a
	}
	return b
}

// executionPlan owns a branch's mutable tuning state before FilterOnly or ANN.
type executionPlan struct {
	*viewpb.QueryPlanGroup
	WorkNodes []*viewpb.QueryPlanWorkNode
	Version   *viewpb.QueryViewVersion
	Mvcc      *viewpb.QueryPlanMVCC
}

func (r *CandidateRoute) prepare(routing *routingAttempt) *plannedShard {
	g := r.Group
	retained := &ShardPlan{
		ShardID: r.ShardID, Version: r.Version.IntoProto(),
		Mvcc: g.Plan.MVCC, walReplica: g.Plan.WALReplica,
		WorkNodes: r.WorkNodes, Selections: r.RawNodes, ExecutionSummary: g.ExecutionSummary,
	}
	group := &viewpb.QueryPlanGroup{ClientOptimizeInfo: proto.CloneOf(g.ClientOptimizeInfo), GrowingInlineResponse: g.InlineResponse}
	switch {
	case g.SearchReq != nil:
		group.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(g.SearchReq)}
	case g.RetrieveReq != nil:
		group.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: proto.CloneOf(g.RetrieveReq)}
		if agg.RequiresSelection(g.RetrieveReq.GetAggregates()) {
			retained.plannedRetrieve = g.RetrieveReq
		}
	default:
		group.Request = &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: proto.CloneOf(g.StatisticsReq)}
	}
	return &plannedShard{plan: retained, routing: routing, response: &executionPlan{QueryPlanGroup: group, WorkNodes: r.RawNodes, Version: retained.Version, Mvcc: retained.Mvcc}}
}
