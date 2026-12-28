package qviews

import "github.com/milvus-io/milvus/pkg/v3/proto/viewpb"

// QueryRoutingExclusions is an immutable lookup for one VChannel's planning
// attempt. Versions include DataVersion; query_version alone is not an identity.
type QueryRoutingExclusions struct {
	nodes    map[int64]struct{}
	views    map[QueryViewKey]struct{}
	replicas map[int64]struct{}
}

func NewQueryRoutingExclusions(vchannel string, constraints *viewpb.QueryRoutingConstraints) *QueryRoutingExclusions {
	if len(constraints.GetExcludedQueryNodeIds()) == 0 && len(constraints.GetExcludedQueryViews()) == 0 && len(constraints.GetExcludedReplicaIds()) == 0 {
		return nil
	}
	e := &QueryRoutingExclusions{nodes: make(map[int64]struct{}), views: make(map[QueryViewKey]struct{})}
	if ids := constraints.GetExcludedReplicaIds(); len(ids) > 0 {
		e.replicas = make(map[int64]struct{}, len(ids))
		for _, id := range ids {
			e.replicas[id] = struct{}{}
		}
	}
	for _, node := range constraints.GetExcludedQueryNodeIds() {
		e.nodes[node] = struct{}{}
	}
	for _, view := range constraints.GetExcludedQueryViews() {
		if view.GetVersion() == nil {
			continue
		}
		e.views[QueryViewKey{ShardID: ShardID{VChannel: vchannel, ReplicaID: view.ReplicaId}, QueryViewVersion: FromProtoQueryViewVersion(view.Version)}] = struct{}{}
	}
	return e
}

func (e *QueryRoutingExclusions) HasExcludedNodes() bool {
	return e != nil && len(e.nodes) > 0
}

func (e *QueryRoutingExclusions) ExcludesNode(id int64) bool {
	if e == nil {
		return false
	}
	_, excluded := e.nodes[id]
	return excluded
}

func (e *QueryRoutingExclusions) ExcludesView(key QueryViewKey) bool {
	if e == nil {
		return false
	}
	_, excluded := e.views[key]
	return excluded
}

func (e *QueryRoutingExclusions) ExcludesReplica(id int64) bool {
	if e == nil {
		return false
	}
	_, excluded := e.replicas[id]
	return excluded
}

func (e *QueryRoutingExclusions) ExcludesRoute(vchannel string, dv DataVersion, route *viewpb.ReplicaRoute) bool {
	if e == nil || route == nil {
		return false
	}
	key := QueryViewKey{ShardID: ShardID{VChannel: vchannel, ReplicaID: route.ReplicaId}, QueryViewVersion: QueryViewVersion{DataVersion: dv, QueryVersion: route.QueryVersion}}
	if e.ExcludesReplica(route.ReplicaId) || e.ExcludesView(key) {
		return true
	}
	for _, node := range route.GetWorkNodes() {
		if qn := node.GetQueryNode(); qn != nil && e.ExcludesNode(qn.NodeId) {
			return true
		}
	}
	return false
}
