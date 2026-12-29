// Package routing parses QueryView plans, selects routes and tracks shared exclusions.
package routing

import (
	"math"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ResolvedPlan owns one Phase 1 response. All groups and routes are immutable.
type ResolvedPlan struct {
	CollectionID int64
	VChannel     string
	WALReplica   *types.PChannelInfoAssigned
	MVCC         *viewpb.QueryPlanMVCC
	Groups       []*ResolvedGroup
	Routes       []*CandidateRoute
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

func (r *CandidateRoute) Key() qviews.QueryViewKey {
	return qviews.QueryViewKey{ShardID: r.ShardID, QueryViewVersion: r.Version}
}

func ParsePlan(req *viewpb.GetQueryPlanRequest, resp *viewpb.GetQueryPlanResponse, source *types.PChannelInfoAssigned) (*ResolvedPlan, error) {
	if err := qviews.RestoreQueryPlanPayloads(resp, req); err != nil {
		return nil, err
	}
	plan := &ResolvedPlan{CollectionID: req.CollectionId, VChannel: req.Vchannel, WALReplica: source, MVCC: resp.Mvcc}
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

func (r *CandidateRoute) Touches(ids map[int64]struct{}) bool {
	for _, n := range r.WorkNodes {
		if qn, ok := n.(qviews.QueryNode); ok {
			if _, found := ids[qn.ID]; found {
				return true
			}
		}
	}
	return false
}
