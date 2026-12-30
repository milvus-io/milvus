package adaptor

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const maxPlanReplicas = 4

type stagedGroup struct {
	wire    *viewpb.QueryPlanGroup
	pruning *optimizer.PlanPruningResult
	runtime *queryresource.ReadRuntime
	rows    map[int64]int64
	pairs   int
}

type stagedRoute struct {
	route     *viewpb.ReplicaRoute
	candidate candidate.Candidate
}

// A partial build has exactly one owner, including during a concurrent retirement.
type candidatePlanSet struct {
	pins map[*viewpb.ReplicaRoute]*snview.QueryViewLease
}

func (set candidatePlanSet) discard(r *viewpb.ReplicaRoute) {
	set.pins[r].Release()
	delete(set.pins, r)
}

func (set candidatePlanSet) release() {
	for _, l := range set.pins {
		l.Release()
	}
}

// Groups own the messages changed by payload omission. Large immutable fields
// can be shared until the response is marshaled.
func newPlanGroup(template *viewpb.QueryPlanGroup, dv qviews.DataVersion) *viewpb.QueryPlanGroup {
	group := &viewpb.QueryPlanGroup{DataVersion: dv.IntoProto(), LoadInfoVersion: template.LoadInfoVersion}
	switch req := template.Request.(type) {
	case *viewpb.QueryPlanGroup_LegacySearchRequest:
		search := shallowcopy.Message(req.LegacySearchRequest)
		search.SubReqs = slices.Clone(search.SubReqs)
		for i, sub := range search.SubReqs {
			if sub != nil {
				search.SubReqs[i] = shallowcopy.Message(sub)
			}
		}
		group.Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: search}
	case *viewpb.QueryPlanGroup_LegacyRetrieveRequest:
		group.Request = &viewpb.QueryPlanGroup_LegacyRetrieveRequest{LegacyRetrieveRequest: shallowcopy.Message(req.LegacyRetrieveRequest)}
	case *viewpb.QueryPlanGroup_StatisticsRequest:
		group.Request = &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: shallowcopy.Message(req.StatisticsRequest)}
	}
	return group
}

// Higher generations take priority. Use rotation order only within a generation.
func groupCandidates(snap *candidate.Snapshot) ([]qviews.DataVersion, map[qviews.DataVersion][]stagedRoute) {
	byDV := make(map[qviews.DataVersion][]stagedRoute)
	var versions []qviews.DataVersion
	for _, c := range snap.Replicas {
		for _, v := range []*qviews.QueryViewVersion{c.Target, c.HandoffSource} {
			if v == nil {
				continue
			}
			dv := v.DataVersion
			if _, ok := byDV[dv]; !ok {
				versions = append(versions, dv)
			}
			byDV[dv] = append(byDV[dv], stagedRoute{candidate: c, route: &viewpb.ReplicaRoute{ReplicaId: c.ShardID.ReplicaID, QueryVersion: v.QueryVersion}})
		}
	}
	slices.SortFunc(versions, func(a, b qviews.DataVersion) int {
		if a.GT(b) {
			return -1
		}
		if a == b {
			return 0
		}
		return 1
	})
	return versions, byDV
}

// One snapshot shares a single MVCC and optimization across all staged groups.
type candidateBuild struct {
	planner         queryPlanner
	req             *viewpb.GetQueryPlanRequest
	route           candidate.RouteRequest
	snap            *candidate.Snapshot
	set             candidatePlanSet
	mvcc            *viewpb.QueryPlanMVCC
	optimized       *viewpb.QueryPlanGroup
	skip            bool
	unavailable     error
	firstReplicaIDs map[int64]bool
}

func (p queryPlanner) buildCandidates(ctx context.Context, progressDeadline time.Time, req *viewpb.GetQueryPlanRequest, route candidate.RouteRequest, snap *candidate.Snapshot) (*viewpb.GetQueryPlanResponse, bool, error) {
	b := candidateBuild{
		planner: p, req: req, route: route, snap: snap,
		set: candidatePlanSet{pins: make(map[*viewpb.ReplicaRoute]*snview.QueryViewLease)},
	}
	defer b.set.release()
	versions, byDV := groupCandidates(snap)
	var groups []*stagedGroup
	for _, dv := range versions {
		g, rescan, err := b.stageGroup(ctx, progressDeadline, dv, byDV[dv])
		if err != nil || rescan {
			return nil, rescan, err // A retired pin or changed snapshot requires a fresh scan.
		}
		if len(g.wire.GetRoutes()) > 0 {
			groups = append(groups, g)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if snap.Changed() {
		return nil, true, nil
	}
	if len(groups) == 0 {
		if b.unavailable != nil {
			return nil, false, b.unavailable
		}
		return nil, false, viewerror.NewAllCandidatesExcluded()
	}
	groups = b.set.retainGroups(groups)
	return p.finalizeCandidates(ctx, req, route, snap, b.set, groups, b.mvcc, b.skip)
}

func (b *candidateBuild) stageGroup(ctx context.Context, progressDeadline time.Time, dv qviews.DataVersion, routes []stagedRoute) (*stagedGroup, bool, error) {
	g := &stagedGroup{rows: make(map[int64]int64)}
	newReplicaIDs := make(map[int64]bool)
	for _, item := range routes {
		id := item.route.ReplicaId
		// Once the first group has alternatives, older groups may only complete pairs.
		if !b.firstReplicaIDs[id] && len(b.firstReplicaIDs) >= 2 {
			continue
		}
		if !b.firstReplicaIDs[id] && !newReplicaIDs[id] && len(b.firstReplicaIDs)+len(newReplicaIDs) >= maxPlanReplicas {
			continue
		}
		rescan, err := b.tryRoute(ctx, progressDeadline, dv, item, g, newReplicaIDs)
		if err != nil || rescan {
			return nil, rescan, err
		}
	}
	if b.firstReplicaIDs == nil && len(newReplicaIDs) > 0 {
		b.firstReplicaIDs = newReplicaIDs
	}
	return g, false, nil
}

// Rejected routes release their pins immediately. A stale snapshot invalidates
// the whole build, including groups already staged.
func (b *candidateBuild) tryRoute(ctx context.Context, progressDeadline time.Time, dv qviews.DataVersion, item stagedRoute, g *stagedGroup, newReplicaIDs map[int64]bool) (rescan bool, err error) {
	c, r := item.candidate, item.route
	id := c.ShardID
	v := qviews.QueryViewVersion{DataVersion: dv, QueryVersion: r.QueryVersion}
	lease, err := b.planner.views.PinView(ctx, id, v, candidate.RenewOnCommit)
	if err != nil {
		if ve := viewerror.AsViewError(err); ve.IsViewInvalidated() || ve.IsViewNotFound() {
			return true, nil
		}
		return false, err
	}
	b.set.pins[r] = lease
	if b.req.CollectionId != 0 && lease.Meta.CollectionId != b.req.CollectionId {
		return false, viewerror.NewViewNotFound("query view collection mismatch, expected %d, got %d", b.req.CollectionId, lease.Meta.CollectionId)
	}
	if schema := b.route.SchemaVersion; schema != nil && *schema != lease.Meta.SchemaVersion {
		return false, viewerror.NewSchemaMismatch("requested schema %d, selected schema %d", *schema, lease.Meta.SchemaVersion)
	}
	if b.snap.Changed() {
		return true, nil
	}
	if b.mvcc == nil {
		timer := planMVCC.Begin()
		b.mvcc, err = b.planner.resolve(ctx, b.req, b.route.VChannel)
		timer.End(err)
		if err != nil {
			return false, err
		}
		if b.mvcc == nil {
			return false, viewerror.NewUnknownError("missing query MVCC")
		}
	}
	rt, err := b.planner.runtimeFor(ctx, progressDeadline, id, lease, b.mvcc)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if viewerror.AsViewError(err).IsOnShutdown() {
			return false, err
		}
		b.unavailable = err
		b.set.discard(r)
		return false, nil
	}
	if b.optimized == nil {
		b.optimized, b.skip, err = optimizeRequest(ctx, b.req, lease, rt)
		if err != nil {
			return false, err
		}
	}
	if g.wire == nil {
		g.wire = newPlanGroup(b.optimized, dv)
	}
	r.WorkNodes, err = g.project(ctx, lease, rt, b.mvcc, b.skip)
	if err != nil {
		return false, err
	}
	if b.route.Exclusions.ExcludesRoute(b.route.VChannel, dv, r) {
		b.set.discard(r)
		return false, nil
	}
	if !b.firstReplicaIDs[r.ReplicaId] {
		newReplicaIDs[r.ReplicaId] = true
	} else if v != *c.Target {
		g.pairs++
	}
	if g.runtime == nil {
		g.runtime = rt
	}
	g.wire.Routes = append(g.wire.Routes, r)
	return false, nil
}

// Groups arrive newest first. A strict improvement preserves the newest tie.
func (set candidatePlanSet) retainGroups(groups []*stagedGroup) []*stagedGroup {
	if len(groups) <= 2 {
		return groups
	}
	best := groups[1]
	for _, other := range groups[2:] {
		if other.pairs > best.pairs {
			best = other
		}
	}
	for _, other := range groups[1:] {
		if other != best {
			for _, r := range other.wire.Routes {
				set.discard(r)
			}
		}
	}
	return []*stagedGroup{groups[0], best}
}

// Only a completely built and still-current response can advance a window,
// extend leases or contribute feedback.
func (p queryPlanner) finalizeCandidates(ctx context.Context, req *viewpb.GetQueryPlanRequest, route candidate.RouteRequest, snap *candidate.Snapshot, set candidatePlanSet, groups []*stagedGroup, mvcc *viewpb.QueryPlanMVCC, skip bool) (*viewpb.GetQueryPlanResponse, bool, error) {
	response := &viewpb.GetQueryPlanResponse{Mvcc: mvcc}
	emitted := make(map[int64][]*viewpb.ReplicaRoute)
	var replicas []int64
	for _, g := range groups {
		if err := p.finishGroup(ctx, g, mvcc, set, skip); err != nil {
			return nil, false, err
		}
		response.Groups = append(response.Groups, g.wire)
		for _, r := range g.wire.Routes {
			if len(emitted[r.ReplicaId]) == 0 {
				replicas = append(replicas, r.ReplicaId)
			}
			emitted[r.ReplicaId] = append(emitted[r.ReplicaId], r)
		}
	}
	qviews.OmitUnchangedQueryPayloads(response, req)
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if snap.Changed() {
		return nil, true, nil
	}

	// Publish only after every group and the final snapshot check succeeded.
	for _, c := range snap.Replicas {
		routes := emitted[c.ShardID.ReplicaID]
		if len(routes) == 2 {
			target, source := routes[0], routes[1]
			target.Dispatch = &viewpb.RouteDispatch{Weight: c.TargetWeight}
			source.Dispatch = &viewpb.RouteDispatch{Weight: 1 - c.TargetWeight}
			if !route.TargetOnly && !route.PrimaryOnly && c.AdvanceMirror != nil && c.AdvanceMirror() {
				target.Dispatch.Mirror = true
				timeout := paramtable.Get().QueryViewCfg.MirroringLinearTimeout.GetAsDurationByParse()
				if timeout > 0 {
					target.Dispatch.WarmupTimeoutMs = max(int64(1), timeout.Milliseconds())
				}
			}
		}
		for _, r := range routes {
			set.pins[r].Renew()
		}
	}
	p.views.RecordShardAccess(qviews.ShardID{VChannel: route.VChannel, ReplicaID: replicas[rand.IntN(len(replicas))]})
	return response, false, nil
}

func (p queryPlanner) finishGroup(ctx context.Context, g *stagedGroup, mvcc *viewpb.QueryPlanMVCC, set candidatePlanSet, skip bool) error {
	if statistics := g.wire.GetStatisticsRequest(); statistics != nil {
		lease := set.pins[g.wire.Routes[0]]
		rows, err := p.views.Statistics(ctx, &viewpb.StatisticsOnViewRequest{ShardId: qviews.NewShardIDFromQVMeta(lease.Meta).IntoProto(), Version: lease.Version.IntoProto(), Mvcc: mvcc, PartitionIds: statistics.PartitionIds})
		if err != nil {
			return err
		}
		g.wire.GrowingInlineResponse = &viewpb.GrowingInlineResponse{Response: &viewpb.GrowingInlineResponse_StatisticsResponse{StatisticsResponse: &viewpb.StatisticsOnViewResponse{RowCount: rows}}}
	}
	if !skip && g.wire.GetLegacySearchRequest() != nil {
		info, err := searchOptimizationInfo(g.wire, g.pruning, g.rows, g.runtime)
		if err != nil {
			return err
		}
		g.wire.ClientOptimizeInfo = info
	}
	return nil
}
