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
	"encoding/binary"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeMaskedHead struct {
	lastTopK   int64
	lastBitset []byte
	lastBits   int
	fn         func(nq, topk int64, bitset []byte, numBits int) ([]int64, []float32, error)
}

func (f *fakeMaskedHead) SearchMasked(_ context.Context, _ []byte, nq, topk int64, disableBitset []byte, numBits int) ([]int64, []float32, error) {
	f.lastTopK = topk
	f.lastBitset = append([]byte(nil), disableBitset...)
	f.lastBits = numBits
	return f.fn(nq, topk, disableBitset, numBits)
}

func encodeFP32Vec(vals ...float32) []byte {
	out := make([]byte, len(vals)*4)
	for i, v := range vals {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(v))
	}
	return out
}

func buildTestSearchRequest(t *testing.T, metric, searchParams string, topk int64, vecs ...[]byte) *internalpb.SearchRequest {
	t.Helper()
	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId: 101,
				QueryInfo: &planpb.QueryInfo{
					Topk:         topk,
					MetricType:   metric,
					SearchParams: searchParams,
				},
			},
		},
	})
	require.NoError(t, err)
	phBytes, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: vecs,
		}},
	})
	require.NoError(t, err)
	return &internalpb.SearchRequest{
		CollectionID:       1,
		FieldId:            101,
		MetricType:         metric,
		Topk:               topk,
		Nq:                 int64(len(vecs)),
		SerializedExprPlan: planBytes,
		PlaceholderGroup:   phBytes,
	}
}

func buildVectorTestSnapshot(metric string, numCentroids int32, groups []*clusteringpb.GroupState) *clusteringpb.ClusterStatsSnapshot {
	return &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version:        5,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metric,
				Dim:               2,
				NumCentroids:      numCentroids,
				CentroidsFile:     "c.parquet",
				CentroidsFileSize: 256,
				HeadIndexFiles:    []string{"head/data"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW"},
			},
		},
	}
}

func TestDefaultRouteHeadTopKDeterministicNonZeroSegmentMCCCAndSpecialGroup(t *testing.T) {
	gids := make([]int64, 20)
	cids := make([]int32, 20)
	for i := 0; i < 18; i++ {
		gids[i] = 10
		cids[i] = int32(i + 1)
	}
	gids[18], cids[18] = 20, 1
	gids[19], cids[19] = 20, 2
	topo, err := clusterutil.NewVectorTopology(gids, cids, nil)
	require.NoError(t, err)

	snap := buildVectorTestSnapshot("COSINE", 20, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 18},
		{GroupId: 20, TotalCentroids: 2},
		{GroupId: 30, IsNullGroup: true},
	})

	viewCounts10 := make(map[int32]int64, 17)
	for cid := int32(2); cid <= 18; cid++ {
		viewCounts10[cid] = 100
	}
	viewMCCC := map[int64]map[int32]int64{10: viewCounts10}
	emptyBitset, unmasked := BuildEmptyClusterBitset(topo, viewMCCC, nil)
	require.Equal(t, 17, unmasked)
	require.NotZero(t, emptyBitset[0]&(1<<0))
	require.NotZero(t, emptyBitset[18>>3]&(1<<uint(18&7)))
	require.NotZero(t, emptyBitset[19>>3]&(1<<uint(19&7)))

	segMCCC := map[int64]map[int32]int64{
		1001: {15: 60, 4: 40},
		1002: {18: 100},
		1004: {},
		1005: {2: 900},
	}

	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			require.EqualValues(t, 1, nq)
			require.EqualValues(t, 16, topk)
			chosenSlots := []int64{14, 8, 3, 1, 2, 4, 5, 6, 7, 9, 10, 11, 12, 13, 15, 16}
			dists := make([]float32, 16)
			for i := range dists {
				dists[i] = 0.99 - float32(i)*0.01
			}
			return chosenSlots, dists, nil
		},
	}

	binding := &Binding{
		Snapshot:           snap,
		Topology:           topo,
		Head:               head,
		ViewMCCC:           viewMCCC,
		NonZeroClusters:    17,
		SegmentMCCC:        segMCCC,
		EmptyClusterBitset: emptyBitset,
	}

	req := buildTestSearchRequest(t, "COSINE", `{"head_topk": 16}`, 100, encodeFP32Vec(1, 0), encodeFP32Vec(0, 0))
	visible := []Segment{
		{ID: 1001, Partition: 2, Group: 10, Rows: 100},
		{ID: 1002, Partition: 2, Group: 10, Rows: 100},
		{ID: 1003, Partition: 2, Group: 30, Rows: 50},
		{ID: 1004, Partition: 2, Group: 20, Rows: 80},
		{ID: 1005, Partition: 2, Group: 10, Rows: 900},
	}

	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 5)
	require.EqualValues(t, 16, head.lastTopK)
	require.Equal(t, 20, head.lastBits)
	require.Equal(t, emptyBitset, head.lastBitset)

	require.Equal(t, []uint32{0, 1}, hints[1001].GetQueryIndices())
	require.Equal(t, []uint32{2, 0}, hints[1001].GetClusterCounts())
	require.Equal(t, []int32{15, 4}, hints[1001].GetClusterIds())
	require.Empty(t, hints[1001].GetTopks())
	require.Empty(t, hints[1001].GetSearchBudgets())

	// q0 PRUNED_EMPTY (omitted), q1 UNCONSTRAINED_FALLBACK (index=1, count=0).
	require.Equal(t, []uint32{1}, hints[1002].GetQueryIndices())
	require.Equal(t, []uint32{0}, hints[1002].GetClusterCounts())

	// Special group 30 is PRUNED_EMPTY across all queries (0 active indices).
	require.True(t, Empty(hints[1003], 2))

	require.Equal(t, []uint32{1}, hints[1004].GetQueryIndices())
	require.Equal(t, []uint32{0}, hints[1004].GetClusterCounts())

	// In default deterministic mode (single valid query), every segment with SegmentMCCC > 0
	// omits Topks and SearchBudgets (0 bytes on wire => full GlobalTopK and base search_params).
	req1 := buildTestSearchRequest(t, "COSINE", `{"head_topk": 16, "ef": 128}`, 100, encodeFP32Vec(1, 0))
	hints1 := Route(context.Background(), []*Binding{binding}, req1, visible)
	require.Equal(t, []uint32{0}, hints1[1001].GetQueryIndices())
	require.Equal(t, []uint32{2}, hints1[1001].GetClusterCounts())
	require.Equal(t, []uint32{0}, hints1[1005].GetQueryIndices())
	require.Equal(t, []uint32{1}, hints1[1005].GetClusterCounts())
	require.True(t, Empty(hints1[1002], 1))
	require.Empty(t, hints1[1001].GetTopks())
	require.Empty(t, hints1[1005].GetTopks())
	require.Empty(t, hints1[1001].GetSearchBudgets())
	require.Empty(t, hints1[1005].GetSearchBudgets())

	// Invalid head_topk values safely bypass routing.
	for _, bad := range []string{`{"head_topk": 0}`, `{"head_topk": -4}`, `{"head_topk": 1.5}`, `{"head_topk": "abc"}`} {
		_, ok := RequestProbeShape(buildTestSearchRequest(t, "COSINE", bad, 100, encodeFP32Vec(1, 0)))
		require.False(t, ok, "expected %s to bypass", bad)
	}
}

func TestDefaultRouteFallbackGroupsAndMissingSegmentMCCCFailsOpen(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20, 20}, []int32{1, 2, 1, 2}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 4, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2},
		{GroupId: 20, TotalCentroids: 2},
	})
	viewMCCC := map[int64]map[int32]int64{
		10: {1: 200},
	}
	fallbackGroups := map[int64]bool{20: true}
	emptyBitset, unmasked := BuildEmptyClusterBitset(topo, viewMCCC, fallbackGroups)
	require.Equal(t, 3, unmasked)

	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			return []int64{0, 2, 0, -1}, []float32{0.1, 0.2, 0.1, 0.0}, nil
		},
	}
	binding := &Binding{
		Snapshot:           snap,
		Topology:           topo,
		Head:               head,
		ViewMCCC:           viewMCCC,
		NonZeroClusters:    1,
		SegmentMCCC:        map[int64]map[int32]int64{101: {1: 10}, 104: {1: 190}, 102: {2: 0}},
		EmptyClusterBitset: emptyBitset,
		FallbackGroups:     fallbackGroups,
	}
	req := buildTestSearchRequest(t, "L2", `{"head_topk": 2}`, 100, encodeFP32Vec(1, 2), encodeFP32Vec(3, 4))
	visible := []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 10},
		{ID: 104, Partition: 2, Group: 10, Rows: 190},
		{ID: 102, Partition: 2, Group: 10, Rows: 50},
		{ID: 103, Partition: 2, Group: 10, Rows: 50},
		{ID: 201, Partition: 2, Group: 20, Rows: 300},
	}

	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 3, "all-nq UNCONSTRAINED_FALLBACK segments (201 in FallbackGroups, 103 missing SegmentMCCC across all hit queries) must be omitted with 0 wire bytes")
	require.Nil(t, hints[201])
	require.Nil(t, hints[103])
	require.True(t, Empty(hints[102], 2))
	// In default mode, Topks and SearchBudgets remain empty (0 bytes => full GlobalTopK).
	require.Equal(t, []uint32{0, 1}, hints[101].GetQueryIndices())
	require.Equal(t, []uint32{1, 1}, hints[101].GetClusterCounts())
	require.Empty(t, hints[101].GetTopks())
	require.Empty(t, hints[104].GetTopks())
}

func TestIsClusterSupportedVectorIndexTypeAndDefaultHeadTopK(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key)
	})

	for _, supported := range []string{
		"AUTOINDEX", "EXTERNAL_ANN", "CUSTOM_ANN_GRAPH", "CUSTOM_ANN_DISK",
		"HNSW", "hnsw", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ",
		"IVF_FLAT", "IVF_SQ8", "IVF_PQ", "IVF_RABITQ", "SCANN", "DISKANN", "AISAQ",
		"SVS_VAMANA", "GPU_CAGRA", "GPU_IVF_FLAT", "FUTURE_NEW_ANN_INDEX",
	} {
		require.True(t, IsClusterSupportedVectorIndexType(supported), "expected %s to be supported", supported)
		req := buildTestSearchRequest(t, "L2", `{"index_type":"`+supported+`","nprobe":64}`, 10, encodeFP32Vec(1, 0))
		shape, ok := RequestProbeShape(req)
		require.True(t, ok, "expected search_params index_type=%s to be supported", supported)
		require.Zero(t, shape.fixedHeadTopK)
		require.EqualValues(t, 37, shape.probeCount(5805))
		require.EqualValues(t, 12, shape.probeCount(12))
	}

	require.NoError(t, pt.Save(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key, "48"))
	shape48, ok := RequestProbeShape(buildTestSearchRequest(t, "L2", `{"ef": 128}`, 10, encodeFP32Vec(1, 0)))
	require.True(t, ok)
	require.EqualValues(t, 48, shape48.probeCount(1000))

	// Zero selects adaptive probing.
	require.NoError(t, pt.Save(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key, "0"))
	require.Zero(t, runtimeRoutingConfig().fixedHeadTopK)

	for _, blacklisted := range []string{
		"", "   ", "FLAT", "flat", "BIN_FLAT",
	} {
		require.False(t, IsClusterSupportedVectorIndexType(blacklisted), "expected %s to be blacklisted", blacklisted)
		if strings.TrimSpace(blacklisted) != "" {
			req := buildTestSearchRequest(t, "L2", `{"index_type":"`+blacklisted+`"}`, 10, encodeFP32Vec(1, 0))
			require.False(t, SupportsRequest(req), "expected blacklisted index_type=%s to bypass routing", blacklisted)
		}
	}
}

func TestRouteEnforcesMaxHintEntriesBudgetAgainstLargeNqTimesHeadTopK(t *testing.T) {
	const k = 2000
	gids := make([]int64, k)
	cids := make([]int32, k)
	counts := make(map[int32]int64, k)
	for i := 0; i < k; i++ {
		gids[i] = 10
		cids[i] = int32(i + 1)
		counts[int32(i+1)] = 10
	}
	topo, err := clusterutil.NewVectorTopology(gids, cids, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", k, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: k},
	})
	viewMCCC := map[int64]map[int32]int64{10: counts}
	emptyBitset, unmasked := BuildEmptyClusterBitset(topo, viewMCCC, nil)
	require.Equal(t, k, unmasked)

	called := false
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			called = true
			return nil, nil, nil
		},
	}
	binding := &Binding{
		Snapshot:           snap,
		Topology:           topo,
		Head:               head,
		ViewMCCC:           viewMCCC,
		NonZeroClusters:    k,
		SegmentMCCC:        map[int64]map[int32]int64{101: counts},
		EmptyClusterBitset: emptyBitset,
	}
	visible := []Segment{{ID: 101, Partition: 2, Group: 10, Rows: k * 10}}

	vecs8192 := make([][]byte, 8192)
	unitVec := encodeFP32Vec(1, 0)
	for i := range vecs8192 {
		vecs8192[i] = unitVec
	}
	req1 := buildTestSearchRequest(t, "L2", `{"head_topk": 1024}`, 10, vecs8192...)
	require.Nil(t, Route(context.Background(), []*Binding{binding}, req1, visible))
	require.False(t, called)

	smallTopo, err := clusterutil.NewVectorTopology([]int64{10, 10, 10, 10}, []int32{1, 2, 3, 4}, nil)
	require.NoError(t, err)
	smallSnap := buildVectorTestSnapshot("L2", 4, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 4}})
	smallCounts := map[int32]int64{1: 10, 2: 10, 3: 10, 4: 10}
	smallHead := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			called = true
			require.EqualValues(t, 64, nq)
			require.EqualValues(t, 4, topk)
			offsets := make([]int64, nq*topk)
			dists := make([]float32, nq*topk)
			for q := int64(0); q < nq; q++ {
				for j := int64(0); j < topk; j++ {
					offsets[q*topk+j] = j
					dists[q*topk+j] = float32(j) * 0.1
				}
			}
			return offsets, dists, nil
		},
	}
	smallBinding := &Binding{
		Snapshot:        smallSnap,
		Topology:        smallTopo,
		Head:            smallHead,
		ViewMCCC:        map[int64]map[int32]int64{10: smallCounts},
		NonZeroClusters: 4,
		SegmentMCCC:     map[int64]map[int32]int64{101: smallCounts},
	}
	req2 := buildTestSearchRequest(t, "L2", `{"head_topk": 4}`, 10, vecs8192[:64]...)
	hints2 := Route(context.Background(), []*Binding{smallBinding}, req2, visible)
	require.True(t, called)
	require.NotNil(t, hints2)
	require.Len(t, hints2[101].GetQueryIndices(), 64)
	require.Equal(t, []int32{1, 2, 3, 4}, hints2[101].GetClusterIds()[:4])
}

func TestRoute30kSegmentsTimes64NqCountsOnlyClusterListIDsAgainstMaxHintEntries(t *testing.T) {
	const (
		totalSegments = 30000
		hitSegments   = 100
		nq            = 64
	)
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20}, []int32{1, 2, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2},
		{GroupId: 20, TotalCentroids: 1},
	})
	viewMCCC := map[int64]map[int32]int64{
		10: {1: 5000, 2: 5000},
		20: {1: 100000},
	}
	segMCCC := make(map[int64]map[int32]int64, totalSegments)
	visible := make([]Segment, 0, totalSegments)
	for i := 1; i <= totalSegments; i++ {
		id := int64(i)
		if i <= hitSegments {
			segMCCC[id] = map[int32]int64{1: 50, 2: 50}
			visible = append(visible, Segment{ID: id, Partition: 2, Group: 10, Rows: 100})
		} else {
			segMCCC[id] = map[int32]int64{1: 50}
			visible = append(visible, Segment{ID: id, Partition: 2, Group: 20, Rows: 50})
		}
	}
	head := &fakeMaskedHead{
		fn: func(gotNQ, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			offsets := make([]int64, gotNQ*topk)
			dists := make([]float32, gotNQ*topk)
			for q := int64(0); q < gotNQ; q++ {
				offsets[q*topk] = 0
				offsets[q*topk+1] = 1
				dists[q*topk] = 0.1
				dists[q*topk+1] = 0.2
			}
			return offsets, dists, nil
		},
	}
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        viewMCCC,
		NonZeroClusters: 3,
		SegmentMCCC:     segMCCC,
	}
	vecs := make([][]byte, nq)
	unit := encodeFP32Vec(1, 0)
	for i := range vecs {
		vecs[i] = unit
	}
	req := buildTestSearchRequest(t, "L2", `{"head_topk": 2}`, 10, vecs...)
	budget := maxHintEntries
	hints := routeWithBudget(context.Background(), []*Binding{binding}, req, visible, &budget)
	require.Len(t, hints, totalSegments)
	// Each active hit charges 2 slot words (QueryIndices + ClusterCounts) + 2 ClusterIds = 4 words; 29,900 PRUNED_EMPTY segments charge 0.
	require.Equal(t, maxHintEntries-(hitSegments*nq*4), budget)
}

func TestLargeNq16384Times500SegmentsSparseCSRStaysCompactWithoutSlotCircuitBreaker(t *testing.T) {
	// nq = 16,384, S = 500 segments (5 hit segments per query).
	// Default mode emits 0 bytes for Topks/SearchBudgets; Hook mode emits compact varint Topks & SearchBudgets (< 4 MiB total wire).
	const (
		totalSegments = 500
		hitSegments   = 5
		nq            = 16384
	)
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20}, []int32{1, 2, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2},
		{GroupId: 20, TotalCentroids: 1},
	})
	viewMCCC := map[int64]map[int32]int64{10: {1: 1000, 2: 1000}, 20: {1: 100000}}
	segMCCC := make(map[int64]map[int32]int64, totalSegments)
	visible := make([]Segment, totalSegments)
	for i := 0; i < totalSegments; i++ {
		id := int64(i + 1)
		if i < hitSegments {
			segMCCC[id] = map[int32]int64{1: 100, 2: 100}
			visible[i] = Segment{ID: id, Partition: 2, Group: 10, Rows: 200, IndexType: "HNSW"}
		} else {
			segMCCC[id] = map[int32]int64{1: 100}
			visible[i] = Segment{ID: id, Partition: 2, Group: 20, Rows: 100, IndexType: "HNSW"}
		}
	}
	head := &fakeMaskedHead{
		fn: func(gotNQ, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			offsets := make([]int64, gotNQ*topk)
			dists := make([]float32, gotNQ*topk)
			for q := int64(0); q < gotNQ; q++ {
				offsets[q*topk] = 0
				offsets[q*topk+1] = 1
				dists[q*topk] = 0.1
				dists[q*topk+1] = 0.2
			}
			return offsets, dists, nil
		},
	}
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        viewMCCC,
		NonZeroClusters: 3,
		SegmentMCCC:     segMCCC,
	}
	vecs := make([][]byte, nq)
	unit := encodeFP32Vec(1, 0)
	for i := range vecs {
		vecs[i] = unit
	}

	// 1. Default mode: 0 bytes for Topks & SearchBudgets, pruned segments have 0 active slots.
	defaultReq := buildTestSearchRequest(t, "L2", `{"head_topk": 2}`, 10, vecs...)
	defaultHints := Route(context.Background(), []*Binding{binding}, defaultReq, visible)
	require.Len(t, defaultHints, totalSegments)
	var defaultWire int
	for id, h := range defaultHints {
		defaultWire += proto.Size(h)
		require.Empty(t, h.GetTopks())
		require.Empty(t, h.GetSearchBudgets())
		if id <= hitSegments {
			require.Len(t, h.GetQueryIndices(), nq)
		} else {
			require.True(t, Empty(h, nq))
		}
	}
	require.Less(t, defaultWire, 2<<20)

}

func TestRecallEvaluationBypassesClusterRouting(t *testing.T) {
	req := buildTestSearchRequest(t, "L2", `{}`, 10, encodeFP32Vec(0, 0))
	req.IsRecallEvaluation = true
	require.Nil(t, Route(context.Background(), nil, req, nil))
}

func TestLargeNq16384Times12000FallbackSegmentsZeroWireBytesAndMixedFallbackBudgetCap(t *testing.T) {
	const (
		fallbackSegments = 12000
		nq               = 16384
	)
	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
	})
	head := &fakeMaskedHead{
		fn: func(gotNQ, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			offsets := make([]int64, gotNQ*topk)
			dists := make([]float32, gotNQ*topk)
			for i := range offsets {
				offsets[i] = 0
				dists[i] = 0.1
			}
			return offsets, dists, nil
		},
	}

	// 1. All 12,000 segments in FallbackGroups at nq = 16,384: 0 hint entries, 0 wire bytes, 0 pruned segments!
	segsMap := make(map[int64]Segment, fallbackSegments)
	segIDs := make([]int64, 0, fallbackSegments)
	visible := make([]Segment, 0, fallbackSegments)
	for i := 1; i <= fallbackSegments; i++ {
		id := int64(i)
		s := Segment{ID: id, Partition: 2, Group: 20, Rows: 100, IndexType: "HNSW"}
		segsMap[id] = s
		segIDs = append(segIDs, id)
		visible = append(visible, s)
	}
	fbBinding := &Binding{
		Snapshot:       snap,
		Topology:       topo,
		Head:           head,
		ViewMCCC:       map[int64]map[int32]int64{},
		FallbackGroups: map[int64]bool{20: true},
	}
	vecs := make([][]byte, nq)
	unit := encodeFP32Vec(1, 0)
	for i := range vecs {
		vecs[i] = unit
	}
	req := buildTestSearchRequest(t, "L2", `{"head_topk": 1}`, 10, vecs...)
	require.Empty(t, Route(context.Background(), []*Binding{fbBinding}, req, visible),
		"12,000 FallbackGroups segments x 16,384 nq must emit 0 hints instead of dense fallback slices")

	pinned := &PinnedClusterView{Partitions: map[int64]*Binding{2: fbBinding}, Segments: segsMap}
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1"},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: segIDs}}},
		},
	}
	qPlan := &viewpb.QueryPlan{
		Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
		},
	}
	routed, fallback, pruned := RoutePinnedView(context.Background(), qPlan, view, pinned)
	require.Equal(t, 0, routed)
	require.Equal(t, 1, fallback)
	require.False(t, pruned)
	require.Len(t, qPlan.GetWorkNodes(), 1)
	require.Nil(t, qPlan.GetWorkNodes()[0].GetVectorClusterHints())

	// 2. Partial group hit on missing SegmentMCCC segment preserves group-level pruning for non-hitting queries
	// while charging slotWords against remainingBudget.
	partialBinding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		ViewMCCC:        map[int64]map[int32]int64{10: {1: 100}, 20: {1: 100}},
		NonZeroClusters: 2,
		SegmentMCCC:     map[int64]map[int32]int64{201: {1: 100}}, // Seg 103 in Group 10 is missing from SegmentMCCC
		Head: &fakeMaskedHead{
			fn: func(int64, int64, []byte, int) ([]int64, []float32, error) {
				// q0 probes Group 10 (offset 0), q1 probes Group 20 (offset 1)
				return []int64{0, 1}, []float32{0.1, 0.1}, nil
			},
		},
	}
	twoReq := buildTestSearchRequest(t, "L2", `{"head_topk": 1}`, 10, encodeFP32Vec(1, 0), encodeFP32Vec(0, 1))
	rem := maxHintEntries
	partialHints := routeWithBudget(context.Background(), []*Binding{partialBinding}, twoReq, []Segment{
		{ID: 103, Partition: 2, Group: 10, Rows: 100},
		{ID: 201, Partition: 2, Group: 20, Rows: 100},
	}, &rem)
	require.Equal(t, []uint32{0}, partialHints[103].GetQueryIndices(), "q1 missed Group 10 so q1 remains PRUNED_EMPTY on seg 103")
	require.Equal(t, []uint32{0}, partialHints[103].GetClusterCounts())
	// Budget charged: 2 words for seg 103 fallback slot + (2+1) words for seg 201 hit = 5 words.
	require.Equal(t, maxHintEntries-5, rem)

	// 3. Mixed fallback (1 valid query + 2047 NaN queries across 1500 normal segments => > 6M words > maxHintEntries)
	// trips the budget cap and falls back cleanly without unbounded allocation!
	const mixedSegs = 1500
	const mixedNQ = 2048
	mixedSegMCCC := make(map[int64]map[int32]int64, mixedSegs)
	mixedVisible := make([]Segment, 0, mixedSegs)
	for i := 1; i <= mixedSegs; i++ {
		id := int64(i)
		mixedSegMCCC[id] = map[int32]int64{1: 10}
		mixedVisible = append(mixedVisible, Segment{ID: id, Partition: 2, Group: 10, Rows: 10})
	}
	mixedBinding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        map[int64]map[int32]int64{10: {1: 15000}},
		NonZeroClusters: 1,
		SegmentMCCC:     mixedSegMCCC,
	}
	nanVec := encodeFP32Vec(float32(math.NaN()), 0)
	mixedVecs := make([][]byte, mixedNQ)
	mixedVecs[0] = unit
	for q := 1; q < mixedNQ; q++ {
		mixedVecs[q] = nanVec
	}
	mixedReq := buildTestSearchRequest(t, "L2", `{"head_topk": 1}`, 10, mixedVecs...)
	require.Nil(t, Route(context.Background(), []*Binding{mixedBinding}, mixedReq, mixedVisible),
		"mixed fallback exceeding maxHintEntries must abort scope hints cleanly and fall back to ordinary search")
}
