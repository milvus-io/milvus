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
	"math"
	"runtime"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

func TestRoutePinnedViewPrunesAllEmptyQueryWorkNodeAndKeepsUnclusteredAndStreaming(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
		{GroupId: 30, IsSpecialGroup: true, ContainsNull: true},
	})
	viewMCCC := map[int64]map[int32]int64{10: {1: 100}}
	emptyBitset, _ := BuildEmptyClusterBitset(topo, viewMCCC, nil)
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			return []int64{0}, []float32{0.05}, nil
		},
	}
	binding := &Binding{
		Snapshot:           snap,
		Topology:           topo,
		Head:               head,
		ViewMCCC:           viewMCCC,
		NonZeroClusters:    1,
		SegmentMCCC:        map[int64]map[int32]int64{501: {1: 100}, 502: {}},
		EmptyClusterBitset: emptyBitset,
	}

	pinned := &PinnedClusterView{
		Partitions: map[int64]*Binding{2: binding},
		Segments: map[int64]Segment{
			501: {ID: 501, Partition: 2, Group: 10, Rows: 100}, // QN 1: hit [1]
			506: {ID: 506, Partition: 2, Group: 20, Rows: 100}, // QN 1: unhit group 20 PRUNED_EMPTY -> stripped individually from QN 1 SegmentSelection!
			502: {ID: 502, Partition: 2, Group: 20, Rows: 100}, // QN 2: PRUNED_EMPTY
			503: {ID: 503, Partition: 2, Group: 30, Rows: 50},  // QN 2: special PRUNED_EMPTY (QN 2 has 0 surviving segments -> whole QN 2 omitted!)
			504: {ID: 504, Partition: 2, Group: 30, Rows: 50},  // QN 3: special PRUNED_EMPTY -> stripped individually while unclustered L1 seg 505 keeps QN 3!
		},
	}

	shardView := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId:                1,
			Vchannel:                    "v1",
			TransformStartAfterTimetick: 100,
		},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{501, 506}}}},
			{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{502, 503}}}},
			{NodeId: 3, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{504, 505}}}},
		},
	}

	req := buildTestSearchRequest(t, "L2", `{"nprobe": 1}`, 5, encodeFP32Vec(1, 0))
	qn2Worker := &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 2}}}
	plan := &viewpb.QueryPlan{
		Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 150},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p1"}}},
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
			qn2Worker,
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 3}}},
		},
		Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
	}

	routed, fallback, pruned := RoutePinnedView(context.Background(), plan, shardView, pinned)
	require.Equal(t, 1, routed)
	require.Equal(t, 0, fallback)
	require.True(t, pruned)

	// QN 2 had 0 unclustered segments and all clustered segments PRUNED_EMPTY -> pruned to None & removed from WorkNodes!
	require.Equal(t, viewpb.SegmentSelection_None, qn2Worker.GetSegmentSelection().GetMode())
	require.Len(t, plan.GetWorkNodes(), 3)
	require.NotNil(t, plan.GetWorkNodes()[0].GetStreamingNode())

	// QN 1 had mixed hit (501) + PRUNED_EMPTY (506): 506 is stripped from both SegmentSelection and VectorClusterHints!
	qn1Got := plan.GetWorkNodes()[1]
	require.EqualValues(t, 1, qn1Got.GetQueryNode().GetNodeId())
	sel1 := qviews.SegmentSelector(qn1Got.GetSegmentSelection())
	require.True(t, sel1(501))
	require.False(t, sel1(506), "all-nq PRUNED_EMPTY segment 506 must be stripped from QN 1 SegmentSelection")
	require.Len(t, qn1Got.GetVectorClusterHints(), 1)
	require.Equal(t, []int32{1}, qn1Got.GetVectorClusterHints()[501].GetQueries()[0].GetClusterIds())

	// QN 3 had PRUNED_EMPTY (504) + unclustered L1 (505): QN 3 is kept, and 504 is stripped from SegmentSelection & VectorClusterHints!
	qn3Got := plan.GetWorkNodes()[2]
	require.EqualValues(t, 3, qn3Got.GetQueryNode().GetNodeId())
	sel3 := qviews.SegmentSelector(qn3Got.GetSegmentSelection())
	require.False(t, sel3(504), "all-nq PRUNED_EMPTY segment 504 must be stripped from QN 3 SegmentSelection")
	require.True(t, sel3(505))
	require.Nil(t, qn3Got.GetVectorClusterHints())

	// Time Travel below TransformStartAfterTimetick bypasses routing completely.
	plan.Mvcc.TransformingTimetick = 50
	routed, fallback, pruned = RoutePinnedView(context.Background(), plan, shardView, pinned)
	require.Zero(t, routed)
	require.Zero(t, fallback)
	require.False(t, pruned)
	require.Nil(t, plan.GetWorkNodes()[1].GetVectorClusterHints())
}

type pointerRecordingHead struct {
	ptrs []uintptr
}

func (h *pointerRecordingHead) SearchMasked(_ context.Context, vectors []byte, nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
	if len(vectors) > 0 {
		h.ptrs = append(h.ptrs, uintptr(unsafe.Pointer(&vectors[0])))
	}
	offsets := make([]int64, nq*topk)
	dists := make([]float32, nq*topk)
	for i := range offsets {
		offsets[i] = 0
		dists[i] = 0.1
	}
	return offsets, dists, nil
}

func TestRoutePinnedViewReusesDecodedRequestAndCompactedTensorAcrossPartitions(t *testing.T) {
	const (
		numPartitions = 32
		nq            = 64
		dim           = 256 // 64 * 256 * 4 = 64 KiB query tensor
	)
	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	viewMCCC := map[int64]map[int32]int64{10: {1: 100}, 20: {1: 100}}

	head := &pointerRecordingHead{}
	partitions := make(map[int64]*Binding, numPartitions)
	segments := make(map[int64]Segment, numPartitions)
	qnPartitions := make([]*viewpb.QueryViewOfPartition, 0, numPartitions)

	for p := int64(1); p <= numPartitions; p++ {
		snap := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
			{GroupId: 10, TotalCentroids: 1},
			{GroupId: 20, TotalCentroids: 1},
		})
		snap.Scope.PartitionId = p
		snap.GetVector().Dim = dim
		segID := 1000 + p
		partitions[p] = &Binding{
			Snapshot:        snap,
			Topology:        topo,
			Head:            head,
			ViewMCCC:        viewMCCC,
			NonZeroClusters: 2,
			SegmentMCCC:     map[int64]map[int32]int64{segID: {1: 100}},
		}
		segments[segID] = Segment{ID: segID, Partition: p, Group: 10, Rows: 100}
		qnPartitions = append(qnPartitions, &viewpb.QueryViewOfPartition{
			PartitionId: p,
			SegmentIds:  []int64{segID},
		})
	}
	pinned := &PinnedClusterView{Partitions: partitions, Segments: segments}
	shardView := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1"},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: qnPartitions},
		},
	}

	vecs := make([][]byte, nq)
	vals := make([]float32, dim)
	for d := range vals {
		vals[d] = float32(d+1) * 0.01
	}
	validVec := encodeFP32Vec(vals...)
	nanVals := make([]float32, dim)
	nanVals[0] = float32(math.NaN())
	invalidVec := encodeFP32Vec(nanVals...)
	for q := 0; q < nq; q++ {
		if q == 7 {
			vecs[q] = invalidVec
		} else {
			vecs[q] = validVec
		}
	}
	req := buildTestSearchRequest(t, "L2", `{"nprobe": 1}`, 5, vecs...)
	makePlan := func() *viewpb.QueryPlan {
		return &viewpb.QueryPlan{
			WorkNodes: []*viewpb.QueryPlanWorkNode{
				{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
			},
			Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
		}
	}

	plan := makePlan()
	routed, fallback, pruned := RoutePinnedView(context.Background(), plan, shardView, pinned)
	require.Equal(t, numPartitions, routed)
	require.Zero(t, fallback)
	require.False(t, pruned)
	require.Len(t, head.ptrs, numPartitions)
	for i := 1; i < len(head.ptrs); i++ {
		require.Equal(t, head.ptrs[0], head.ptrs[i], "all partitions must share the single compacted query tensor")
	}

	// Verify total heap bytes allocated for 32 partitions stays bounded well below per-partition tensor copies
	// (32 partitions * 2 copies * 64 KiB would exceed 4 MiB; single decode + compact allocates < 512 KiB).
	head.ptrs = nil
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	plan2 := makePlan()
	routed2, _, _ := RoutePinnedView(context.Background(), plan2, shardView, pinned)
	runtime.ReadMemStats(&after)
	require.Equal(t, numPartitions, routed2)
	rawTensorBytes := uint64(nq * dim * 4)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, 12*rawTensorBytes,
		"multi-partition RoutePinnedView must not re-unmarshal PlaceholderGroup or re-copy compactTensor per partition")
}

func TestRoutePinnedViewSharesHintSlotsAcrossPartitions(t *testing.T) {
	// The second partition fits on its own, but the first has already
	// allocated one segment's worth of empty hints without spending any IDs.
	const nq = 16384
	topo, err := clusterutil.NewVectorTopology([]int64{10}, []int32{1}, nil)
	require.NoError(t, err)
	pinned := &PinnedClusterView{Partitions: map[int64]*Binding{}, Segments: map[int64]Segment{}}
	node := &viewpb.QueryViewOfQueryNode{NodeId: 1}
	view := &viewpb.QueryViewOfShard{
		Meta:      &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1"},
		QueryNode: []*viewpb.QueryViewOfQueryNode{node},
	}
	for i, n := range []int{1, maxHintSlots / nq} {
		pid := int64(i + 1)
		snap := buildVectorTestSnapshot("L2", 1, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 1}})
		snap.Scope.PartitionId = pid
		pinned.Partitions[pid] = &Binding{Snapshot: snap, Topology: topo, ViewMCCC: map[int64]map[int32]int64{}}
		part := &viewpb.QueryViewOfPartition{PartitionId: pid}
		for range n {
			id := int64(len(pinned.Segments) + 1)
			pinned.Segments[id] = Segment{ID: id, Partition: pid, Group: 10, Rows: 1}
			part.SegmentIds = append(part.SegmentIds, id)
		}
		node.Partitions = append(node.Partitions, part)
	}
	vecs := make([][]byte, nq)
	v := encodeFP32Vec(1, 0)
	for q := range vecs {
		vecs[q] = v
	}
	req := buildTestSearchRequest(t, "L2", `{"nprobe":1}`, 10, vecs...)
	worker := &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}}
	plan := &viewpb.QueryPlan{
		WorkNodes: []*viewpb.QueryPlanWorkNode{worker},
		Request:   &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
	}
	routed, fallback, pruned := RoutePinnedView(t.Context(), plan, view, pinned)
	require.Equal(t, 1, routed)
	require.Equal(t, 1, fallback)
	require.True(t, pruned)
	require.Len(t, plan.WorkNodes, 1)
	require.Empty(t, worker.GetVectorClusterHints())
	selected := qviews.SegmentSelector(worker.GetSegmentSelection())
	require.False(t, selected(1))
	for _, id := range node.Partitions[1].SegmentIds {
		require.True(t, selected(id), "unhinted segment %d must remain searchable", id)
	}
}
