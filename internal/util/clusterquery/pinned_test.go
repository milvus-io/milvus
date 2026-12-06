// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestQueryPlanPinsClusterHead(t *testing.T) {
	binding, request, _ := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	ref := &clusteringpb.ClusterSnapshotRef{Scope: binding.Snapshot.Scope, Version: 7, Path: "R7"}
	other := proto.CloneOf(ref)
	other.Scope.PartitionId = 3
	other.Path = "failed"
	makePart := func(ref *clusteringpb.ClusterSnapshotRef, id int64) *viewpb.QueryViewOfPartition {
		return &viewpb.QueryViewOfPartition{
			PartitionId:  ref.Scope.PartitionId,
			ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref},
			SegmentIds:   []int64{id, id + 100},
			ClusterSegments: map[int64]*viewpb.ClusterSegmentBinding{
				id:       {NumRows: 50, ClusterGroupId: 29},
				id + 100: {NumRows: 50, ClusterGroupId: 17},
			},
		}
	}
	work := &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 91}}}
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: request}, WorkNodes: []*viewpb.QueryPlanWorkNode{work}}
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "ch"}, QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 91, Partitions: []*viewpb.QueryViewOfPartition{makePart(ref, 10), makePart(other, 90)}}}}
	load := func(_ context.Context, ref *clusteringpb.ClusterSnapshotRef) (*Binding, func()) {
		if ref.GetScope().GetPartitionId() == 3 {
			return nil, nil
		}
		return binding, func() {}
	}
	routed, fallback := RoutePinned(context.Background(), plan, view, load)
	require.Equal(t, 1, routed)
	require.Equal(t, 1, fallback)
	require.Len(t, work.VectorClusterHints, 2)
	require.True(t, work.VectorClusterHints[10].Queries[0].Present)
	require.Empty(t, work.VectorClusterHints[10].Queries[0].ClusterIds)
	require.Equal(t, []int64{999999}, work.VectorClusterHints[10].Queries[1].ClusterIds)
	require.Equal(t, []int64{111}, work.VectorClusterHints[110].Queries[0].ClusterIds)
	require.Empty(t, work.VectorClusterHints[110].Queries[1].ClusterIds)
	require.Nil(t, work.VectorClusterHints[90])
	moved := proto.CloneOf(view)
	p := makePart(ref, 20)
	p.SegmentIds = append(p.SegmentIds, 21) // concurrent L1 flush has no group in this view
	moved.QueryNode[0].Partitions[0] = p
	RoutePinned(context.Background(), plan, moved, load)
	require.Len(t, work.VectorClusterHints, 2)
	require.NotNil(t, work.VectorClusterHints[20])
	require.NotNil(t, work.VectorClusterHints[120])
	require.Nil(t, work.VectorClusterHints[10])
	require.Nil(t, work.VectorClusterHints[21])
	require.Equal(t, []int64{10, 110}, view.QueryNode[0].Partitions[0].SegmentIds)
	newRef := proto.CloneOf(ref)
	newRef.Version++
	newRef.Path = "R8"
	p.ClusterStats = []*clusteringpb.ClusterSnapshotRef{newRef}
	routed, fallback = RoutePinned(context.Background(), plan, moved, load)
	require.Zero(t, routed)
	require.Equal(t, 2, fallback)
	require.Empty(t, work.VectorClusterHints)
	next := proto.CloneOf(binding.Snapshot)
	next.Version = 8
	binding = &Binding{Snapshot: next, Head: binding.Head}
	RoutePinned(context.Background(), plan, moved, load)
	require.EqualValues(t, 8, work.VectorClusterHints[20].SnapshotVersion)
	work.SegmentSelection = &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{21}}
	RoutePinned(context.Background(), plan, moved, load)
	require.Empty(t, work.VectorClusterHints)

	// When a probed group (17) has 0 surviving rows, only that query falls back to ordinary search.
	work.SegmentSelection = &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{20}}
	RoutePinned(context.Background(), plan, moved, load)
	require.Len(t, work.VectorClusterHints, 1)
	require.Nil(t, work.VectorClusterHints[20].Queries[0])
	require.Equal(t, []int64{999999}, work.VectorClusterHints[20].Queries[1].ClusterIds)
}

func TestExplicitProbeCountControlsHead(t *testing.T) {
	binding, req, segments := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	req.Topk = 100
	var node planpb.PlanNode
	require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &node))
	node.GetVectorAnns().GetQueryInfo().SearchParams = `{"nprobe":1}`
	var err error
	req.SerializedExprPlan, err = proto.Marshal(&node)
	require.NoError(t, err)
	require.NotEmpty(t, Route(context.Background(), []*Binding{binding}, req, segments))
	require.EqualValues(t, 1, binding.Head.(*fakeHead).probeK)
}
