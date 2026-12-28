package qviews

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRoutingExclusionsPreserveExactIdentity(t *testing.T) {
	key := QueryViewKey{ShardID: ShardID{VChannel: "a", ReplicaID: 11}, QueryViewVersion: QueryViewVersion{DataVersion: DataVersion{StreamingVersion: 2, CompactVersion: 3}, QueryVersion: 4}}
	constraints := &viewpb.QueryRoutingConstraints{
		ExcludedQueryNodeIds: []int64{101},
		ExcludedQueryViews: []*viewpb.QueryViewIdentity{
			{ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto()},
			{ReplicaId: 22}, // A missing version must not exclude an entire replica.
		},
	}
	exclusions := NewQueryRoutingExclusions("a", constraints)
	plan := &viewpb.ReplicaRoute{ReplicaId: 11, QueryVersion: 4}
	dv := key.QueryViewVersion.DataVersion
	require.True(t, exclusions.ExcludesRoute("a", dv, plan))
	require.False(t, exclusions.ExcludesRoute("b", dv, plan))
	require.False(t, exclusions.ExcludesRoute("a", DataVersion{}, plan))
	plan.QueryVersion++
	require.False(t, exclusions.ExcludesRoute("a", dv, plan))
	plan.ReplicaId = 22
	plan.WorkNodes = []*viewpb.QueryPlanWorkNode{
		{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}},
		{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 102}}},
	}
	require.False(t, exclusions.ExcludesRoute("a", dv, plan))
	plan.WorkNodes[1].GetQueryNode().NodeId = 101
	require.True(t, exclusions.ExcludesRoute("a", dv, plan))
	// A request snapshot owns its lookups, independent of later caller mutation.
	constraints.ExcludedQueryNodeIds[0] = 102
	constraints.ExcludedQueryViews[0].Version.QueryVersion++
	require.True(t, exclusions.ExcludesNode(101))
	require.False(t, exclusions.ExcludesNode(102))
	require.True(t, exclusions.ExcludesView(key))
}

func TestEmptyRoutingConstraintsExcludeNothing(t *testing.T) {
	for _, constraints := range []*viewpb.QueryRoutingConstraints{nil, {}} {
		exclusions := NewQueryRoutingExclusions("a", constraints)
		require.Nil(t, exclusions)
		require.False(t, exclusions.ExcludesNode(1))
		require.False(t, exclusions.ExcludesReplica(1))
		require.False(t, exclusions.ExcludesView(QueryViewKey{}))
		require.False(t, exclusions.ExcludesRoute("a", DataVersion{}, nil))
	}
}

func TestReplicaExclusionsAreRequestLocal(t *testing.T) {
	constraints := &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1, 2, 2}}
	exclusions := NewQueryRoutingExclusions("a", constraints)
	constraints.ExcludedReplicaIds[0] = 3
	require.True(t, exclusions.ExcludesReplica(1))
	require.True(t, exclusions.ExcludesReplica(2))
	require.False(t, exclusions.ExcludesReplica(3))
	require.False(t, exclusions.ExcludesNode(1))
	require.True(t, exclusions.ExcludesRoute("a", DataVersion{}, &viewpb.ReplicaRoute{ReplicaId: 1}))
	require.False(t, NewQueryRoutingExclusions("a", constraints).ExcludesReplica(1))
}

func TestRoutingExclusionsIncompletePlans(t *testing.T) {
	e := NewQueryRoutingExclusions("a", &viewpb.QueryRoutingConstraints{
		ExcludedQueryNodeIds: []int64{7},
		ExcludedQueryViews:   []*viewpb.QueryViewIdentity{{ReplicaId: 1, Version: &viewpb.QueryViewVersion{}}},
	})
	require.False(t, e.ExcludesRoute("a", DataVersion{}, nil))
	require.Zero(t, FromProtoShardID(nil))
	require.Zero(t, FromProtoQueryViewVersion(nil))
}
