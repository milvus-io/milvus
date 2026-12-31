package optimizer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestHybridProjectionByMembership(t *testing.T) {
	first := &viewpb.QueryViewOfPartition{PartitionId: 1, SegmentIds: []int64{22, 11}}
	second := &viewpb.QueryViewOfPartition{PartitionId: 2, SegmentIds: []int64{33}}
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 10, Partitions: []*viewpb.QueryViewOfPartition{first, second}}}}
	group := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{1}}, {Skip: true}}}}}
	result, err := NewNoopGlobalOptimizer().ComputePruning(t.Context(), PruningInput{Group: group, View: view})
	require.NoError(t, err)
	n, rows := result.SegmentStats(map[int64]int64{11: 3}, 0)
	require.EqualValues(t, 2, n)
	require.Nil(t, rows)
	_, rows = result.SegmentStats(map[int64]int64{11: 3, 22: 4}, 0)
	require.Equal(t, []int64{3, 4}, rows)
	require.Empty(t, result.Selected[1])
	moved := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 12, Partitions: []*viewpb.QueryViewOfPartition{second}}, {NodeId: 13, Partitions: []*viewpb.QueryViewOfPartition{first}}}}
	workers := []*viewpb.QueryPlanWorkNode{}
	for _, node := range moved.QueryNode {
		workers = append(workers, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: node.NodeId}}})
	}
	projected := result.ProjectWorkNodes(workers, moved)
	require.Len(t, projected, 1)
	require.EqualValues(t, 13, projected[0].GetQueryNode().NodeId)
	require.Len(t, projected[0].SubSelections, 2)
	require.Equal(t, viewpb.SegmentSelection_All, projected[0].SubSelections[0].Mode)
}
