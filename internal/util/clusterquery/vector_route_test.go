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

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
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

func TestDefaultHeadTopK(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key)
	})

	for _, supported := range []string{
		"FLAT", "flat", "BIN_FLAT", "SVS_FLAT",
		"AUTOINDEX", "EXTERNAL_ANN", "CUSTOM_ANN_GRAPH", "CUSTOM_ANN_DISK",
		"HNSW", "hnsw", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ",
		"IVF_FLAT", "IVF_SQ8", "IVF_PQ", "IVF_RABITQ", "SCANN", "DISKANN", "AISAQ",
		"SVS_VAMANA", "GPU_CAGRA", "GPU_IVF_FLAT", "FUTURE_NEW_ANN_INDEX",
	} {
		req := buildTestSearchRequest(t, "L2", `{"index_type":"`+supported+`","nprobe":64}`, 10, encodeFP32Vec(1, 0))
		shape, ok := RequestProbeShape(req)
		require.True(t, ok, "expected search_params index_type=%s to be supported", supported)
		require.Zero(t, shape.policy.fixed)
		require.EqualValues(t, 37, shape.probeCount(5805, 0, 1))
		require.EqualValues(t, 12, shape.probeCount(12, 0, 1))
	}

	require.NoError(t, pt.Save(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key, "48"))
	shape48, ok := RequestProbeShape(buildTestSearchRequest(t, "L2", `{"ef": 128}`, 10, encodeFP32Vec(1, 0)))
	require.True(t, ok)
	require.EqualValues(t, 48, shape48.probeCount(1000, 0, 1))

	// Zero selects adaptive probing.
	require.NoError(t, pt.Save(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key, "0"))
	require.Zero(t, runtimeRoutingConfig().policy.fixed)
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

	// 2. Hook mode: per-query Topks & SearchBudgets stay < 4 MiB total wire.
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
	t.Cleanup(func() {
		pt.Reset(pt.AutoIndexConfig.Enable.Key)
		optimizers.SetActiveClusterRouteHook(nil)
	})
	optimizers.SetActiveClusterRouteHook(&testClusterHeadHook{
		testClusterRouteHook: &testClusterRouteHook{
			planSegFn: func(_ map[string]any, _ []extension.ClusterProbedCentroid, cands []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
				out := make([]extension.ClusterRoutedSegmentDecision, len(cands))
				for i, c := range cands {
					out[i] = extension.ClusterRoutedSegmentDecision{
						SegmentID:    c.SegmentID,
						SegmentTopK:  10,
						SearchBudget: 128,
					}
				}
				return out, nil
			},
		},
		planHeadFn: func(map[string]any) (int64, error) { return 2, nil },
	})
	hookReq := buildTestSearchRequest(t, "L2", `{"policy": "auto"}`, 10, vecs...)
	hookHints := Route(context.Background(), []*Binding{binding}, hookReq, visible)
	require.Len(t, hookHints, totalSegments)
	var hookWire int
	for id, h := range hookHints {
		hookWire += proto.Size(h)
		if id <= hitSegments {
			require.Len(t, h.GetTopks(), nq)
			require.Len(t, h.GetSearchBudgets(), nq)
		} else {
			require.True(t, Empty(h, nq))
		}
	}
	require.Less(t, hookWire, 4<<20)
}

type testClusterRouteHook struct {
	planSegFn func(params map[string]any, probed []extension.ClusterProbedCentroid, candidates []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error)
}

func (h *testClusterRouteHook) PlanClusterSegments(
	params map[string]any,
	probed []extension.ClusterProbedCentroid,
	candidates []extension.ClusterSegmentMCCC,
) ([]extension.ClusterRoutedSegmentDecision, error) {
	return h.planSegFn(params, probed, candidates)
}

type testClusterHeadHook struct {
	*testClusterRouteHook
	planHeadFn func(map[string]any) (int64, error)
}

func (h *testClusterHeadHook) PlanClusterHeadTopK(params map[string]any) (int64, error) {
	return h.planHeadFn(params)
}

func TestClusterRouteHookPruningSearchBudgetAndFailOpen(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	// Model a segment-only hook using the configured built-in fallback
	// (2 probes without a filter and 3 at 5% passing), plus a head hook that
	// scales with custom search_param (narrow -> 2 unfiltered / 3 filtered, wide -> 3).
	require.NoError(t, pt.Save(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key, "__head_topk = 1 + __topk / __pass_ratio / 1500"))
	t.Cleanup(func() { pt.Reset(pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key) })
	wantPassRatio := 1.0
	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
	t.Cleanup(func() {
		pt.Reset(pt.AutoIndexConfig.Enable.Key)
		optimizers.SetActiveClusterRouteHook(nil)
	})

	// Routing must pass plugin-specific parameters and per-segment IndexType through unchanged without
	// applying built-in head_topk request overrides in hook mode.
	const narrow = `{"policy":"narrow","head_topk":3}`
	const wide = `{"policy":"wide"}`
	hook := &testClusterRouteHook{
		planSegFn: func(params map[string]any, probed []extension.ClusterProbedCentroid, candidates []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
			require.Equal(t, wantPassRatio, params[extension.ClusterRoutePassRatioKey])
			require.EqualValues(t, 3, params[extension.ClusterRouteActiveCentroidsKey])
			require.EqualValues(t, 3000, params[extension.ClusterRouteTotalRowsKey])
			require.EqualValues(t, 100, params[extension.ClusterRouteGlobalTopKKey])
			require.Len(t, candidates, len(probed))
			require.EqualValues(t, len(probed), params[extension.ClusterRouteHeadTopKKey])
			idxBySeg := make(map[int64]string, len(candidates))
			for _, c := range candidates {
				idxBySeg[c.SegmentID] = c.IndexType
			}
			require.Equal(t, "HNSW", idxBySeg[101])
			require.Equal(t, "DISKANN", idxBySeg[201])
			out := []extension.ClusterRoutedSegmentDecision{
				{SegmentID: 101, SegmentTopK: 120, SearchBudget: 250},
				{SegmentID: 201, SegmentTopK: 36, SearchBudget: 96},
			}
			if params[extension.ClusterRouteSearchParamsKey] == wide {
				require.Equal(t, "EXTERNAL_ANN", idxBySeg[301])
				out[0].SearchBudget = 340
				out = append(out, extension.ClusterRoutedSegmentDecision{SegmentID: 301, SegmentTopK: 18, SearchBudget: 56})
			}
			return out, nil
		},
	}
	optimizers.SetActiveClusterRouteHook(hook)

	topo, err := clusterutil.NewVectorTopology([]int64{10, 20, 30}, []int32{1, 1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
		{GroupId: 30, TotalCentroids: 1},
	})
	viewMCCC := map[int64]map[int32]int64{10: {1: 1000}, 20: {1: 1000}, 30: {1: 1000}}
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			allOff := []int64{0, 1, 2}
			allDist := []float32{1.0, 1.1, 1.8}
			outOff := make([]int64, 0, nq*topk)
			outDist := make([]float32, 0, nq*topk)
			for q := int64(0); q < nq; q++ {
				if q%2 == 1 {
					// Second query swaps preference between seg 201 and seg 101!
					swappedOff := []int64{1, 0, 2}
					outOff = append(outOff, swappedOff[:topk]...)
				} else {
					outOff = append(outOff, allOff[:topk]...)
				}
				outDist = append(outDist, allDist[:topk]...)
			}
			return outOff, outDist, nil
		},
	}
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        viewMCCC,
		NonZeroClusters: 3,
		SegmentMCCC: map[int64]map[int32]int64{
			101: {1: 1000},
			201: {1: 1000},
			301: {1: 1000},
		},
	}
	visible := []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 1000, IndexType: "HNSW"},
		{ID: 201, Partition: 2, Group: 20, Rows: 1000, IndexType: "DISKANN"},
		{ID: 301, Partition: 2, Group: 30, Rows: 1000, IndexType: "EXTERNAL_ANN"},
	}

	narrowReq := buildTestSearchRequest(t, "L2", narrow, 100, encodeFP32Vec(1, 0))
	narrowHints := Route(context.Background(), []*Binding{binding}, narrowReq, visible)
	require.EqualValues(t, 2, head.lastTopK)
	require.Equal(t, []uint32{0}, narrowHints[101].GetQueryIndices())
	require.Equal(t, []uint32{1}, narrowHints[101].GetClusterCounts())
	require.Equal(t, []int32{100}, narrowHints[101].GetTopks())
	require.Equal(t, []int32{250}, narrowHints[101].GetSearchBudgets())
	require.Equal(t, []uint32{0}, narrowHints[201].GetQueryIndices())
	require.Equal(t, []int32{36}, narrowHints[201].GetTopks())
	require.Equal(t, []int32{96}, narrowHints[201].GetSearchBudgets())
	require.True(t, Empty(narrowHints[301], 1))

	// Only the probe budget should grow. The hook still receives topK=100.
	filtered := proto.Clone(narrowReq).(*internalpb.SearchRequest)
	plan := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(filtered.GetSerializedExprPlan(), plan))
	pred := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_LessThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 300}},
	}}}
	plan.GetVectorAnns().Predicates = pred
	filtered.SerializedExprPlan, err = proto.Marshal(plan)
	require.NoError(t, err)
	calls := 0
	binding.EstimatePassRatio = func(_ context.Context, raw string) (float64, bool) {
		got := &planpb.Expr{}
		require.NoError(t, proto.Unmarshal([]byte(raw), got))
		require.True(t, proto.Equal(pred, got))
		calls++
		return 0.05, true
	}
	wantPassRatio = 0.05
	filteredHints := Route(context.Background(), []*Binding{binding}, filtered, visible)
	require.Equal(t, 1, calls)
	require.EqualValues(t, 3, head.lastTopK)
	require.Equal(t, []int32{100}, filteredHints[101].GetTopks())
	require.EqualValues(t, 100, filtered.GetTopk())

	// A newer hook sees the validated scope inputs before SearchMasked.
	for _, tc := range []struct {
		budget int64
		err    error
		want   int64
	}{
		{2, nil, 2}, {999, nil, 3}, {0, nil, 3}, {1, errors.New("bad formula"), 3},
	} {
		optimizers.SetActiveClusterRouteHook(&testClusterHeadHook{hook, func(p map[string]any) (int64, error) {
			require.Equal(t, 0.05, p[extension.ClusterRoutePassRatioKey])
			require.Equal(t, narrow, p[extension.ClusterRouteSearchParamsKey])
			require.EqualValues(t, 1, p[extension.ClusterRouteNQKey])
			require.EqualValues(t, 100, p[extension.ClusterRouteGlobalTopKKey])
			require.EqualValues(t, 3, p[extension.ClusterRouteActiveCentroidsKey])
			require.EqualValues(t, 3000, p[extension.ClusterRouteTotalRowsKey])
			require.NotContains(t, p, extension.ClusterRouteHeadTopKKey)
			return tc.budget, tc.err
		}})
		require.NotEmpty(t, Route(context.Background(), []*Binding{binding}, filtered, visible))
		require.Equal(t, tc.want, head.lastTopK)
	}
	optimizers.SetActiveClusterRouteHook(&testClusterHeadHook{hook, func(p map[string]any) (int64, error) {
		rawSP, _ := p[extension.ClusterRouteSearchParamsKey].(string)
		pr, _ := p[extension.ClusterRoutePassRatioKey].(float64)
		if rawSP == wide || pr < 1 {
			return 3, nil
		}
		return 2, nil
	}})
	require.Equal(t, 5, calls)
	wantPassRatio = 1
	wideReq := buildTestSearchRequest(t, "L2", wide, 100, encodeFP32Vec(1, 0))
	wideHints := Route(context.Background(), []*Binding{binding}, wideReq, visible)
	require.Equal(t, 5, calls, "no predicate must skip sampling")
	require.EqualValues(t, 3, head.lastTopK)
	require.Equal(t, []uint32{0}, wideHints[301].GetQueryIndices())
	require.Equal(t, []int32{18}, wideHints[301].GetTopks())
	require.Equal(t, []int32{56}, wideHints[301].GetSearchBudgets())
	require.Greater(t, wideHints[101].GetSearchBudgets()[0], narrowHints[101].GetSearchBudgets()[0])

	// A bad estimate must fall back to the same pass ratio in both budgets.
	binding.EstimatePassRatio = func(context.Context, string) (float64, bool) {
		return math.NaN(), true
	}
	require.Equal(t, narrowHints, Route(context.Background(), []*Binding{binding}, filtered, visible))
	require.EqualValues(t, 2, head.lastTopK)

	// Multi-NQ heterogeneous per-query per-segment allocation (q0=(101:100/250, 201:1/16), q1=(101:1/16, 201:100/250))
	// preserves independent (topk, search_budget) per query on the same segment without max() inflation!
	hook.planSegFn = func(_ map[string]any, probed []extension.ClusterProbedCentroid, _ []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
		if probed[0].GroupID == 10 {
			return []extension.ClusterRoutedSegmentDecision{
				{SegmentID: 101, SegmentTopK: 100, SearchBudget: 250},
				{SegmentID: 201, SegmentTopK: 1, SearchBudget: 16},
			}, nil
		}
		return []extension.ClusterRoutedSegmentDecision{
			{SegmentID: 101, SegmentTopK: 1, SearchBudget: 16},
			{SegmentID: 201, SegmentTopK: 100, SearchBudget: 250},
		}, nil
	}
	multiReq := buildTestSearchRequest(t, "L2", narrow, 100, encodeFP32Vec(1, 0), encodeFP32Vec(0, 1))
	multiHints := Route(context.Background(), []*Binding{binding}, multiReq, visible)
	require.Equal(t, []uint32{0, 1}, multiHints[101].GetQueryIndices())
	require.Equal(t, []int32{100, 1}, multiHints[101].GetTopks())
	require.Equal(t, []int32{250, 16}, multiHints[101].GetSearchBudgets())
	require.Equal(t, []uint32{0, 1}, multiHints[201].GetQueryIndices())
	require.Equal(t, []int32{1, 100}, multiHints[201].GetTopks())
	require.Equal(t, []int32{16, 250}, multiHints[201].GetSearchBudgets())

	// Fail-Open: when PlanClusterSegments errors or returns empty decisions, fall back to deterministic keeping.
	hook.planSegFn = func(map[string]any, []extension.ClusterProbedCentroid, []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
		return nil, errors.New("hook failure")
	}
	hintsFallback := Route(context.Background(), []*Binding{binding}, wideReq, visible)
	require.Equal(t, []uint32{0}, hintsFallback[101].GetQueryIndices())
	require.Equal(t, []uint32{0}, hintsFallback[201].GetQueryIndices())
	require.Equal(t, []uint32{0}, hintsFallback[301].GetQueryIndices())
	require.Equal(t, []int32{100}, hintsFallback[301].GetTopks())
	require.Equal(t, []int32{0}, hintsFallback[301].GetSearchBudgets())
}

func TestValidateSegmentDecisions(t *testing.T) {
	matches := map[int64][]int32{1: {9, 2, 5}, 2: {4}, 3: {6}, 4: {8}}
	got := validateSegmentDecisions([]extension.ClusterRoutedSegmentDecision{
		{SegmentID: 1, ClusterIDs: []int32{5, 5, 7, 9}, SegmentTopK: 120, SearchBudget: 240},
		{SegmentID: 2, SegmentTopK: 10, SearchBudget: -1},
		{SegmentID: 3, SegmentTopK: 0},
		{SegmentID: 4, SegmentTopK: 30, SearchBudget: 64},
		{SegmentID: 5, SegmentTopK: 1},
	}, matches, 100)
	require.Len(t, got, 2)
	require.Equal(t, []int32{9, 5}, got[1].ClusterIDs)
	require.EqualValues(t, 100, got[1].SegmentTopK)
	require.EqualValues(t, 240, got[1].SearchBudget)
	require.Equal(t, []int32{8}, got[4].ClusterIDs)
	require.Equal(t, []int32{9, 2, 5}, matches[1])
}

func TestSqrtProbeCount(t *testing.T) {
	paramtable.Init()
	shape := ProbeShape{policy: runtimeRoutingConfig().policy, topk: 100}
	for _, tc := range []struct {
		k    int64
		pass float64
		want int64
	}{
		{10, 1, 37},
		{100, 1, 64},
		{10, .01, 151},
		{100, .1, 151},
		{100, 5.0 / 512, 429},
	} {
		shape.topk = tc.k
		require.Equal(t, tc.want, shape.probeCount(97229, 95115340, tc.pass))
	}
	shape.topk = 100
	for _, p := range []float64{-1, 0, 1.1, math.NaN(), math.Inf(1)} {
		require.EqualValues(t, 64, shape.probeCount(97229, 95115340, p))
	}
	require.Zero(t, shape.probeCount(0, 0, 1))
	require.EqualValues(t, 30, shape.probeCount(30, 100, 1))
	require.EqualValues(t, 1000, shape.probeCount(1000, 10000, .0001))
	require.EqualValues(t, 800, shape.probeCount(1000, 10000, .0125))
	shape.policy.fixed = 7
	require.EqualValues(t, 7, shape.probeCount(1000, 10000, .01))
}

func TestCustomHeadFormulaAndOpaqueSearchParamsPassthrough(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	policy := loadHeadPolicy("__head_topk = max(min(__topk / __pass_ratio, __total_rows) / max(1, __total_rows / __active_centroids), 0.118 * sqrt(__active_centroids) * (1 + 0.30 * log2(max(1, cap(__topk / __pass_ratio, __total_rows) / 10))))")
	require.NotNil(t, policy.formula)
	shape := ProbeShape{policy: policy}
	shape.topk = 10
	require.EqualValues(t, 38, shape.probeCount(98603, 95115340, 1))
	shape.topk = 100
	require.EqualValues(t, 74, shape.probeCount(98603, 95115340, 1))
	shape.topk = 10
	require.EqualValues(t, 74, shape.probeCount(98603, 95115340, 0.1))
	require.EqualValues(t, 25, shape.probeCount(100, 400, 0.1))
	require.EqualValues(t, 100, shape.probeCount(100, 400, 0.001))
	for _, bad := range []float64{0, -1, 2, math.NaN(), math.Inf(1)} {
		require.EqualValues(t, 38, shape.probeCount(98603, 95115340, bad))
	}

	// Unrecognized custom search_params keys are ignored in default mode and forwarded raw in hook mode.
	baseShape, ok := RequestProbeShape(buildTestSearchRequest(t, "L2", `{}`, 10, encodeFP32Vec(1, 0)))
	require.True(t, ok)
	for _, custom := range []string{`{"custom_key":5}`, `{"custom_key":0}`, `{"custom_key":"abc"}`} {
		got, ok := RequestProbeShape(buildTestSearchRequest(t, "L2", custom, 10, encodeFP32Vec(1, 0)))
		require.True(t, ok, "default mode must ignore %s", custom)
		require.Equal(t, baseShape.probeCount(97229, 95115340, 1), got.probeCount(97229, 95115340, 1))
	}

	require.NoError(t, pt.Save(pt.AutoIndexConfig.Enable.Key, "true"))
	optimizers.SetActiveClusterRouteHook(&testClusterRouteHook{})
	t.Cleanup(func() {
		pt.Reset(pt.AutoIndexConfig.Enable.Key)
		optimizers.SetActiveClusterRouteHook(nil)
	})
	hookShape, ok := RequestProbeShape(buildTestSearchRequest(t, "L2", `{"custom_key":5,"head_topk":9}`, 10, encodeFP32Vec(1, 0)))
	require.True(t, ok)
	require.Zero(t, hookShape.policy.fixed)
	require.Equal(t, `{"custom_key":5,"head_topk":9}`, hookShape.rawSearchParams)
}

func TestHeadTopKFormulaReload(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	key := pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key
	t.Cleanup(func() { pt.Reset(key); loadHeadPolicy(paramtable.DefaultClusterHeadTopK) })
	snapshot := func(value string) ProbeShape {
		t.Helper()
		require.NoError(t, pt.Save(key, value))
		req := buildTestSearchRequest(t, "L2", `{"ef":64}`, 100, encodeFP32Vec(1, 0))
		shape, ok := RequestProbeShape(req)
		require.True(t, ok)
		return shape
	}
	first := snapshot("__head_topk = sqrt(__topk / __pass_ratio) + __nq + __active_centroids / __total_rows")
	require.NotNil(t, first.policy.formula)
	require.EqualValues(t, 22, first.probeCount(1000, 10000, 0.25))
	require.EqualValues(t, 100, first.topk)
	require.Same(t, first.policy.formula, runtimeRoutingConfig().policy.formula)
	for _, bad := range []string{"__head_topk = sqrt(", "__head_topk = __unknown + 10", "__head_topk = __custom", "__ef = 10", "-1", "sqrt(-1)", "1 / 0", "NaN", "__topk > 1", "__head_topk = " + strings.Repeat("1", 4096)} {
		require.Same(t, first.policy.formula, snapshot(bad).policy.formula, bad)
	}
	second := snapshot("2 * __nq + __topk")
	require.EqualValues(t, 102, second.probeCount(1000, 10000, 0.25))
	require.EqualValues(t, 22, first.probeCount(1000, 10000, 0.25))
	badResult := snapshot("__head_topk = 1 / (1 - __pass_ratio)")
	require.EqualValues(t, 64, badResult.probeCount(97229, 95115340, 1))
	require.EqualValues(t, 2, badResult.probeCount(97229, 95115340, 0.5))
	require.EqualValues(t, 1, snapshot("__head_topk = 0.1").probeCount(10, 5000, 1))
	require.EqualValues(t, 10, snapshot("__head_topk = 5000").probeCount(10, 5000, 1))
	require.EqualValues(t, 64, snapshot("0").probeCount(97229, 95115340, 1))
	require.EqualValues(t, 64, snapshot(paramtable.DefaultClusterHeadTopK).probeCount(97229, 95115340, 1))
}

func TestRuntimeRoutingVectorSettings(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	const prefix = "dataCoord.clusterIndex.vector."
	t.Cleanup(func() {
		pt.Reset(prefix + "enableRouting")
		pt.Reset(prefix + "headTopK")
		pt.Reset(prefix + "scalarFallbackPassRatio")
	})
	require.NoError(t, pt.Save(prefix+"headTopK", "48"))
	require.NoError(t, pt.Save(prefix+"enableRouting", "false"))
	require.NoError(t, pt.Save(prefix+"scalarFallbackPassRatio", "0.05"))
	cfg := runtimeRoutingConfig()
	require.EqualValues(t, 48, cfg.policy.fixed)
	require.False(t, cfg.enableRouting)
	require.InDelta(t, 0.05, cfg.scalarFallbackPassRatio, 1e-9)
	require.NoError(t, pt.Reset(prefix+"headTopK"))
	require.NoError(t, pt.Reset(prefix+"enableRouting"))
	require.NoError(t, pt.Reset(prefix+"scalarFallbackPassRatio"))
	require.Zero(t, runtimeRoutingConfig().policy.fixed)
	require.True(t, runtimeRoutingConfig().enableRouting)
	require.InDelta(t, DefaultScalarFallbackPassRatio, runtimeRoutingConfig().scalarFallbackPassRatio, 1e-9)
}

func TestScalarFallbackPassRatioSkipsHeadSearchAndPruning(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	fallbackKey := pt.DataCoordCfg.ClusterIndexVectorScalarFallbackPassRatio.Key
	headKey := pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key
	t.Cleanup(func() {
		pt.Reset(fallbackKey)
		pt.Reset(headKey)
	})
	require.NoError(t, pt.Save(headKey, "1"))

	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
	})
	headCalls := 0
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			headCalls++
			return []int64{0}, []float32{0.5}, nil
		},
	}
	var currentRatio float64
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        map[int64]map[int32]int64{10: {1: 1000}, 20: {1: 1000}},
		NonZeroClusters: 2,
		SegmentMCCC:     map[int64]map[int32]int64{101: {1: 1000}, 201: {1: 1000}},
		EstimatePassRatio: func(context.Context, string) (float64, bool) {
			return currentRatio, true
		},
	}
	visible := []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 1000, IndexType: "HNSW"},
		{ID: 201, Partition: 2, Group: 20, Rows: 1000, IndexType: "HNSW"},
	}

	req := buildTestSearchRequest(t, "L2", `{"ef":64}`, 10, encodeFP32Vec(1, 0))
	planNode := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(req.GetSerializedExprPlan(), planNode))
	planNode.GetVectorAnns().Predicates = &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_Equal,
		Value:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 42}},
	}}}
	req.SerializedExprPlan, err = proto.Marshal(planNode)
	require.NoError(t, err)

	// 1. Default scalarFallbackPassRatio = 0.01 (1%): passRatio = 0.005 (< 1%) skips HeadIndex search and pruning!
	currentRatio = 0.005
	hintsLow := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Empty(t, hintsLow, "low pass ratio must skip head search and emit zero pruning hints")
	require.Zero(t, headCalls, "HeadIndex.SearchMasked must not be invoked when passRatio < scalarFallbackPassRatio")

	// Also verify RoutePinnedView leaves all segments and QueryWorkNodes unpruned and records fallback scope.
	pinned := &PinnedClusterView{
		Partitions: map[int64]*Binding{2: binding},
		Segments: map[int64]Segment{
			101: visible[0],
			201: visible[1],
		},
	}
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1"},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{101}}}},
			{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{201}}}},
		},
	}
	qPlan := &viewpb.QueryPlan{
		Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 2}}},
		},
	}
	routed, fallback, pruned := RoutePinnedView(context.Background(), qPlan, view, pinned)
	require.Equal(t, 0, routed)
	require.Equal(t, 1, fallback)
	require.False(t, pruned)
	require.Len(t, qPlan.GetWorkNodes(), 2, "both QueryWorkNodes must remain unpruned on low-pass-ratio fallback")
	require.Empty(t, qPlan.GetWorkNodes()[0].GetVectorClusterHints())
	require.Empty(t, qPlan.GetWorkNodes()[1].GetVectorClusterHints())
	require.Zero(t, headCalls)

	// 2. passRatio = 0.02 (>= 1%) executes HeadIndex search and prunes segment 201!
	currentRatio = 0.02
	routed, fallback, pruned = RoutePinnedView(context.Background(), qPlan, view, pinned)
	require.Equal(t, 1, routed)
	require.Equal(t, 0, fallback)
	require.True(t, pruned)
	require.Equal(t, 1, headCalls)
	require.Len(t, qPlan.GetWorkNodes(), 1)
	require.EqualValues(t, 1, qPlan.GetWorkNodes()[0].GetQueryNode().GetNodeId())

	// 3. Fallback priority check: even with explicit search_params["head_topk"], active ClusterRouteHook,
	// and a pure-NULL special group (is_null_group=true), passRatio < scalarFallbackPassRatio MUST:
	// (a) pre-empt explicit head_topk and ClusterRouteHook (zero HeadIndex / Hook calls, normal segments unpruned),
	// (b) still emit deterministic PRUNED_EMPTY for pure-NULL is_null_group segments.
	snapWithNull := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
		{GroupId: 99, IsNullGroup: true},
	})
	bindingWithNull := &Binding{
		Snapshot:          snapWithNull,
		Topology:          topo,
		Head:              head,
		ViewMCCC:          binding.ViewMCCC,
		NonZeroClusters:   2,
		SegmentMCCC:       binding.SegmentMCCC,
		EstimatePassRatio: binding.EstimatePassRatio,
	}
	autoKey := pt.AutoIndexConfig.Enable.Key
	t.Cleanup(func() {
		pt.Reset(autoKey)
		optimizers.SetActiveClusterRouteHook(nil)
	})
	require.NoError(t, pt.Save(autoKey, "true"))
	hookCalls := 0
	optimizers.SetActiveClusterRouteHook(&testClusterHeadHook{
		testClusterRouteHook: &testClusterRouteHook{
			planSegFn: func(map[string]any, []extension.ClusterProbedCentroid, []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
				hookCalls++
				return nil, nil
			},
		},
		planHeadFn: func(map[string]any) (int64, error) {
			hookCalls++
			return 2, nil
		},
	})
	reqExplicit := buildTestSearchRequest(t, "L2", `{"ef":64,"head_topk":2}`, 10, encodeFP32Vec(1, 0))
	planExplicit := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(reqExplicit.GetSerializedExprPlan(), planExplicit))
	planExplicit.GetVectorAnns().Predicates = planNode.GetVectorAnns().GetPredicates()
	reqExplicit.SerializedExprPlan, err = proto.Marshal(planExplicit)
	require.NoError(t, err)

	currentRatio = 0.005
	headCallsBefore := headCalls
	visibleWithNull := append(append([]Segment{}, visible...), Segment{
		ID: 999, Partition: 2, Group: 99, Rows: 300, IndexType: "HNSW",
	})
	hintsFallbackNull := Route(context.Background(), []*Binding{bindingWithNull}, reqExplicit, visibleWithNull)
	require.Equal(t, headCallsBefore, headCalls, "fallback must pre-empt explicit head_topk and Hook without probing HeadIndex")
	require.Zero(t, hookCalls, "fallback must pre-empt ClusterHeadHook and ClusterRouteHook")
	require.Len(t, hintsFallbackNull, 1, "only pure-NULL is_null_group segment should receive PRUNED_EMPTY during fallback")
	require.Contains(t, hintsFallbackNull, int64(999))
	require.Empty(t, hintsFallbackNull[999].GetQueryIndices(), "empty QueryIndices marks PRUNED_EMPTY")
	require.EqualValues(t, 300, hintsFallbackNull[999].GetNumRows())

	// Also verify explicit head_topk without Hook (autoIndex.enable=false) obeys the same fallback priority + null pruning.
	optimizers.SetActiveClusterRouteHook(nil)
	require.NoError(t, pt.Save(autoKey, "false"))
	hintsExplicitNoHook := Route(context.Background(), []*Binding{bindingWithNull}, reqExplicit, visibleWithNull)
	require.Equal(t, headCallsBefore, headCalls)
	require.Len(t, hintsExplicitNoHook, 1)
	require.Empty(t, hintsExplicitNoHook[999].GetQueryIndices())
	require.EqualValues(t, 300, hintsExplicitNoHook[999].GetNumRows())

	// 4. Setting scalarFallbackPassRatio = 0 disables fallback even when passRatio = 0.001.
	require.NoError(t, pt.Save(fallbackKey, "0"))
	currentRatio = 0.001
	hintsDisabled := Route(context.Background(), []*Binding{binding}, req, visible)
	require.NotEmpty(t, hintsDisabled)
	require.Equal(t, 2, headCalls)
}

func TestHeadFormulaRejectsInvalidFunctionArityAtCompileTime(t *testing.T) {
	for _, invalid := range []string{
		"sqrt(__topk, __nq)",
		"min(__nq)",
		"log2(__topk, __num_clusters)",
		"pow(__topk)",
	} {
		_, err := compileHeadFormula(invalid)
		require.Error(t, err, "formula %q with invalid function arity must be rejected at compile time", invalid)
	}
}

func TestClusterRouteHookRejectsDisjointClusterIDsAndPreservesFixedHeadTopK(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	headKey := pt.DataCoordCfg.ClusterIndexVectorHeadTopK.Key
	autoKey := pt.AutoIndexConfig.Enable.Key
	t.Cleanup(func() {
		pt.Reset(headKey)
		pt.Reset(autoKey)
		optimizers.SetActiveClusterRouteHook(nil)
	})
	require.NoError(t, pt.Save(headKey, "5"))
	require.NoError(t, pt.Save(autoKey, "true"))

	topo, err := clusterutil.NewVectorTopology([]int64{10, 20, 30}, []int32{1, 1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
		{GroupId: 30, TotalCentroids: 1},
	})
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			offs := []int64{0, 1, 2}
			dists := []float32{0.1, 0.2, 0.3}
			return offs[:topk], dists[:topk], nil
		},
	}
	binding := &Binding{
		Snapshot:         snap,
		Topology:         topo,
		Head:             head,
		ViewMCCC:         map[int64]map[int32]int64{10: {1: 50}, 20: {1: 50}, 30: {1: 50}},
		SegmentMCCC:      map[int64]map[int32]int64{101: {1: 50}, 201: {1: 50}, 301: {1: 50}},
		NonZeroClusters:  3,
		TotalVisibleRows: 150,
	}

	// Hook fails PlanClusterHeadTopK (returning error -> falls back to configured fixed headTopK=5 clamped to 3!),
	// and PlanClusterSegments returns non-empty ClusterIDs=[9999] disjoint from candidate matches.
	// validateSegmentDecisions MUST reject the disjoint entry and fall back to retaining BOTH QueryWorkNodes!
	optimizers.SetActiveClusterRouteHook(&testClusterHeadHook{
		testClusterRouteHook: &testClusterRouteHook{
			planSegFn: func(map[string]any, []extension.ClusterProbedCentroid, []extension.ClusterSegmentMCCC) ([]extension.ClusterRoutedSegmentDecision, error) {
				return []extension.ClusterRoutedSegmentDecision{{
					SegmentID:    101,
					SegmentTopK:  10,
					SearchBudget: 32,
					ClusterIDs:   []int32{9999}, // disjoint from candidate cid=1!
				}}, nil
			},
		},
		planHeadFn: func(map[string]any) (int64, error) {
			return 0, errors.New("head hook fallback")
		},
	})

	req := buildTestSearchRequest(t, "L2", `{}`, 10, encodeFP32Vec(0, 0))
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "v1"},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{101}}}},
			{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{201, 301}}}},
		},
	}
	pinned := &PinnedClusterView{
		Partitions: map[int64]*Binding{2: binding},
		Segments: map[int64]Segment{
			101: {ID: 101, Partition: 2, Group: 10, Rows: 50, IndexType: "HNSW"},
			201: {ID: 201, Partition: 2, Group: 20, Rows: 50, IndexType: "HNSW"},
			301: {ID: 301, Partition: 2, Group: 30, Rows: 50, IndexType: "HNSW"},
		},
	}
	qPlan := &viewpb.QueryPlan{
		Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req},
		WorkNodes: []*viewpb.QueryPlanWorkNode{
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}},
			{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 2}}},
		},
	}
	routed, fallback, pruned := RoutePinnedView(context.Background(), qPlan, view, pinned)
	require.EqualValues(t, 3, head.lastTopK, "fixed headTopK=5 clamped to NonZeroClusters=3 must be preserved under useHook fallback")
	require.Equal(t, 1, routed)
	require.Equal(t, 0, fallback)
	require.False(t, pruned)
	require.Len(t, qPlan.GetWorkNodes(), 2, "disjoint non-empty Hook ClusterIDs must be rejected without pruning segment 201's QueryNode")

	// Recall evaluation requests must bypass approximate cluster routing completely.
	evalReq := proto.Clone(req).(*internalpb.SearchRequest)
	evalReq.IsRecallEvaluation = true
	require.Nil(t, Route(context.Background(), []*Binding{binding}, evalReq, []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 50, IndexType: "HNSW"},
	}))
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
