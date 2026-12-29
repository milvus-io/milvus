package routing

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// RouteFilter is rebuilt from the current admission snapshot before each pick.
type RouteFilter struct {
	Selection                                     ha.SelectionConfig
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

type Selector interface {
	Select(context.Context, *ResolvedPlan, RouteFilter) (SelectionResult, bool)
}

type RandomSelector struct{}

func (f RouteFilter) Eligible(r *CandidateRoute) bool {
	if _, ok := f.TriedRoutes[r.Key()]; ok {
		return false
	}
	if _, ok := f.TriedReplicas[r.ShardID.ReplicaID]; ok && f.RequireNewReplica {
		return false
	}
	if f.Exclusions.ExcludesReplica(r.ShardID.ReplicaID) || f.Exclusions.ExcludesView(r.Key()) {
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

type candidatePool struct {
	ids                 []int64
	live                map[int64][]*CandidateRoute
	hasDifferentReplica bool
}

func filterCandidatePool(plan *ResolvedPlan, f RouteFilter) candidatePool {
	live := make(map[int64][]*CandidateRoute)
	var fresh, used []int64
	for _, r := range plan.Routes {
		if !f.Eligible(r) {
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
	pool := fresh
	if len(pool) == 0 {
		pool = used
	}
	// Avoid a failed worker when another fresh replica is independent.
	// This preference cannot eliminate the only surviving route.
	if len(f.FailedQueryNodes) > 0 && len(pool) > 1 {
		var disjoint []int64
		for _, id := range pool {
			routes := live[id]
			if f.BypassHandoff {
				// Only the newest eligible version can be dispatched on a retry.
				if !pickRoute(routes, true).Touches(f.FailedQueryNodes) {
					disjoint = append(disjoint, id)
				}
				continue
			}
			for _, r := range routes {
				if !r.Touches(f.FailedQueryNodes) {
					disjoint = append(disjoint, id)
					break
				}
			}
		}
		if len(disjoint) > 0 {
			pool = disjoint
		}
	}
	return candidatePool{ids: pool, live: live, hasDifferentReplica: len(fresh) > 1}
}

func (RandomSelector) Select(ctx context.Context, plan *ResolvedPlan, f RouteFilter) (SelectionResult, bool) {
	f.Selection.LatencyWeighted = false
	return (LatencyWeightedSelector{}).Select(ctx, plan, f)
}

type LatencyWeightedSelector struct{ stats *QNStats }

func NewLatencyWeightedSelector(stats *QNStats) *LatencyWeightedSelector {
	return &LatencyWeightedSelector{stats: stats}
}

func (s LatencyWeightedSelector) Select(ctx context.Context, plan *ResolvedPlan, f RouteFilter) (SelectionResult, bool) {
	pool := filterCandidatePool(plan, f)
	if len(pool.ids) == 0 || ctx.Err() != nil {
		return SelectionResult{}, false
	}
	id := pool.ids[0]
	if len(pool.ids) > 1 {
		if f.Selection.LatencyWeighted {
			id = s.pickReplica(plan.CollectionID, pool, f, time.Now())
		} else {
			id = pool.ids[rand.IntN(len(pool.ids))]
		}
	}
	routes := pool.live[id]
	result := SelectionResult{HasDifferentReplica: pool.hasDifferentReplica}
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
	result.HasLocalAlternative = len(pool.live) > 1 || len(routes) > 1 && result.Mirror == nil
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
	x, y := a.weight(), b.weight()
	if x+y == 0 {
		return routes[rand.IntN(len(routes))]
	}
	if rand.Float64()*(x+y) < x {
		return a
	}
	return b
}

func (r *CandidateRoute) weight() float64 {
	if r.Dispatch == nil {
		return 1
	}
	return r.Dispatch.Weight
}

const minNodeCost = 100 * time.Microsecond

func (r *CandidateRoute) cost(nodes map[int64]ha.NodeEstimate, fallback time.Duration) float64 {
	cost := float64(minNodeCost)
	for _, worker := range r.WorkNodes {
		if qn, ok := worker.(qviews.QueryNode); ok {
			cost = max(cost, ha.NodeCost(nodes[qn.ID], fallback, minNodeCost))
		}
	}
	return cost
}

func replicaCost(routes []*CandidateRoute, nodes map[int64]ha.NodeEstimate, fallback time.Duration) float64 {
	if len(routes) == 1 {
		return routes[0].cost(nodes, fallback)
	}
	a, b := routes[0], routes[1]
	x, y := a.weight(), b.weight()
	if x+y == 0 {
		x, y = 1, 1
	}
	return (a.cost(nodes, fallback)*x + b.cost(nodes, fallback)*y) / (x + y)
}

// Only include routes that can contribute to the replica's cost. A lone
// surviving mirror can serve as primary, as in pickRoute.
func costRoutes(routes []*CandidateRoute, bypass bool) []*CandidateRoute {
	if len(routes) == 1 {
		return routes
	}
	if bypass {
		if pickRoute(routes, true) == routes[0] {
			return routes[:1]
		}
		return routes[1:]
	}
	if routes[0].Dispatch.GetMirror() {
		return routes[1:]
	}
	if routes[1].Dispatch.GetMirror() {
		return routes[:1]
	}
	return routes
}

func (s LatencyWeightedSelector) pickReplica(collectionID int64, pool candidatePool, f RouteFilter, now time.Time) int64 {
	nodes := make(map[int64]ha.NodeEstimate)
	var total float64
	var known int
	for _, id := range pool.ids {
		routes := costRoutes(pool.live[id], f.BypassHandoff)
		for _, route := range routes {
			for _, worker := range route.WorkNodes {
				qn, ok := worker.(qviews.QueryNode)
				if !ok {
					continue
				}
				if _, found := nodes[qn.ID]; found {
					continue
				}
				est := s.stats.Estimate(QNKey{collectionID, qn.ID}, now, f.Selection.Decay)
				nodes[qn.ID] = est
				if est.Known {
					total += float64(est.Mean)
					known++
				}
			}
		}
	}
	fallback := minNodeCost
	if known > 0 {
		fallback = time.Duration(total / float64(known))
	}
	costs := make([]float64, len(pool.ids))
	for i, id := range pool.ids {
		costs[i] = replicaCost(costRoutes(pool.live[id], f.BypassHandoff), nodes, fallback)
	}
	return pool.ids[ha.PickCost(costs, func(cost float64) float64 { return cost }, f.Selection.MinShare, rand.Float64())]
}
