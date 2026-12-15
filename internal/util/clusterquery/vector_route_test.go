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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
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

func buildTestSearchRequest(t testing.TB, metric, searchParams string, topk int64, vecs ...[]byte) *internalpb.SearchRequest {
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

func TestRouteDefaultHeadTopK16DistanceOrderSecondLevelMCCCAndSpecialGroup(t *testing.T) {
	// 20 centroids across group 10 (slots 0..17, cids 1..18), group 20 (slots 18..19, cids 1..2; 0 visible segments!),
	// plus group 30 as pure-NULL is_special_group.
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
		{GroupId: 30, IsSpecialGroup: true, ContainsNull: true},
	})

	// Make 17 centroids in group 10 non-empty so unmaskedSlots = 17 > defaultQueryHeadTopK(16),
	// while slot 0 (cid=1) in group 10 and slots 18, 19 in group 20 (0 visible segments) are empty (bit = 1).
	viewCounts10 := make(map[int32]int64, 17)
	for cid := int32(2); cid <= 18; cid++ {
		viewCounts10[cid] = 100
	}
	viewMCCC := map[int64]map[int32]int64{10: viewCounts10}
	emptyBitset, unmasked := BuildEmptyClusterBitset(topo, viewMCCC, nil)
	require.Equal(t, 17, unmasked)
	// Slot 0 (group 10 cid 1), slot 18 (group 20 cid 1), slot 19 (group 20 cid 2) must be masked (bit = 1).
	require.NotZero(t, emptyBitset[0]&(1<<0))
	require.NotZero(t, emptyBitset[18>>3]&(1<<uint(18&7)))
	require.NotZero(t, emptyBitset[19>>3]&(1<<uint(19&7)))

	// Seg 1001 & Seg 1002 are both in group 10 (which IS hit by q0's top-16):
	// - Seg 1001 holds cids {15: 60, 4: 40}
	// - Seg 1002 holds only cid {18: 100} (0 local centroid hits, but group 10 IS hit -> minimal-scope UNCONSTRAINED_FALLBACK by default!)
	// - Seg 1003 is in pure-NULL is_special_group 30
	// - Seg 1004 is in unhit group 20 -> PRUNED_EMPTY!
	segMCCC := map[int64]map[int32]int64{
		1001: {15: 60, 4: 40},
		1002: {18: 100},
		1004: {},
	}

	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			require.EqualValues(t, 1, nq) // COSINE zero query q=1 was filtered out before HeadIndex!
			require.EqualValues(t, 16, topk)
			// Return 16 hits in distance-first order starting with slot 14 (cid=15), slot 8 (cid=9), slot 3 (cid=4)...
			// Notice cid=15 > cid=9 > cid=4; Route MUST preserve [15, 4] on Seg 1001 and NEVER sort ascending!
			// Also omit slot 17 (cid=18) so Seg 1002 gets 2nd-level pruned to HINT_MODE_PRUNED_EMPTY!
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

	// q0 = valid vector (1, 0); q1 = COSINE zero vector (0, 0) -> q1 must fail open on normal segs & prune special seg!
	req := buildTestSearchRequest(t, "COSINE", "{}", 10, encodeFP32Vec(1, 0), encodeFP32Vec(0, 0))
	visible := []Segment{
		{ID: 1001, Partition: 2, Group: 10, Rows: 100},
		{ID: 1002, Partition: 2, Group: 10, Rows: 100},
		{ID: 1003, Partition: 2, Group: 30, Rows: 50},
		{ID: 1004, Partition: 2, Group: 20, Rows: 80},
	}

	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 4)
	require.EqualValues(t, 16, head.lastTopK)
	require.Equal(t, 20, head.lastBits)
	require.Equal(t, emptyBitset, head.lastBitset)

	// Seg 1001: q0 hits [15, 4] in distance-first order (NOT [4, 15]!), total_mccc = 16 * 100 = 1600, budget_k = 50, minimal_k = 20.
	// q1 (COSINE zero query) falls back to UNCONSTRAINED_FALLBACK.
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hints[1001].Queries[0].GetMode())
	require.Equal(t, []int32{15, 4}, hints[1001].Queries[0].GetClusterIds())
	require.EqualValues(t, 1600, hints[1001].Queries[0].GetTotalMccc())
	require.EqualValues(t, 50, hints[1001].Queries[0].GetBudgetK())
	require.EqualValues(t, 20, hints[1001].Queries[0].GetMinimalK())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[1001].Queries[1].GetMode())

	// Seg 1002: group 10 IS hit, 0 local hit centroids -> under default querySearchOnGroupHit=true,
	// receives UNCONSTRAINED_FALLBACK carrying MinimalK=20!
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[1002].Queries[0].GetMode())
	require.Empty(t, hints[1002].Queries[0].GetClusterIds())
	require.EqualValues(t, 20, hints[1002].Queries[0].GetMinimalK())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[1002].Queries[1].GetMode())
	require.Zero(t, hints[1002].Queries[1].GetMinimalK())

	// Seg 1003 (pure-NULL is_special_group): PRUNED_EMPTY on BOTH q0 and q1!
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hints[1003].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hints[1003].Queries[1].GetMode())

	// Seg 1004 (unhit normal group 20): PRUNED_EMPTY on q0, UNCONSTRAINED_FALLBACK on COSINE zero q1!
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hints[1004].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[1004].Queries[1].GetMode())
}

func TestRouteFallbackGroupsDisablesBudgetShrinkingAndPreservesNormalPruning(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20, 20}, []int32{1, 2, 1, 2}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 4, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2},
		{GroupId: 20, TotalCentroids: 2},
	})
	viewMCCC := map[int64]map[int32]int64{
		10: {1: 200}, // slot 0 non-empty, slot 1 empty
	}
	fallbackGroups := map[int64]bool{20: true} // group 20 had corrupt MCLV
	emptyBitset, unmasked := BuildEmptyClusterBitset(topo, viewMCCC, fallbackGroups)
	// Slot 0 (non-empty) + Slots 2, 3 (fallback group 20, NOT masked!) = 3 unmasked; only Slot 1 is masked!
	require.Equal(t, 3, unmasked)
	require.NotZero(t, emptyBitset[0]&(1<<1))
	require.Zero(t, emptyBitset[0]&(1<<2))
	require.Zero(t, emptyBitset[0]&(1<<3))

	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			// q0 hits slot 0 (group 10 cid 1) AND slot 2 (fallback group 20 cid 1).
			// q1 hits ONLY slot 0 (group 10 cid 1), NOT hitting fallback group 20.
			return []int64{0, 2, 0, -1}, []float32{0.1, 0.2, 0.1, 0.0}, nil
		},
	}
	binding := &Binding{
		Snapshot:           snap,
		Topology:           topo,
		Head:               head,
		ViewMCCC:           viewMCCC,
		NonZeroClusters:    1,
		SegmentMCCC:        map[int64]map[int32]int64{101: {1: 200}, 102: {2: 0}},
		EmptyClusterBitset: emptyBitset,
		FallbackGroups:     fallbackGroups,
	}
	req := buildTestSearchRequest(t, "L2", `{"nprobe": 2}`, 10, encodeFP32Vec(1, 2), encodeFP32Vec(3, 4))
	visible := []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 200},
		{ID: 102, Partition: 2, Group: 10, Rows: 50},
		{ID: 201, Partition: 2, Group: 20, Rows: 300},
	}

	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 3)

	// Seg 201 in FallbackGroups gets UNCONSTRAINED_FALLBACK on both q0 and q1.
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[201].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[201].Queries[1].GetMode())

	// Normal Seg 102 is in HIT group 10 with 0 local hit centroids -> minimal-scope UNCONSTRAINED_FALLBACK on both q0 and q1!
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[102].Queries[0].GetMode())
	require.EqualValues(t, 20, hints[102].Queries[0].GetMinimalK())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints[102].Queries[1].GetMode())
	require.EqualValues(t, 20, hints[102].Queries[1].GetMinimalK())

	// Normal Seg 101 gets CLUSTER_LIST [1] on both q0 and q1,
	// WITH total_mccc=0, budget_k=0, minimal_k=0 on q0 (hit fallback group 20!)
	// and total_mccc=200, budget_k=50, minimal_k=20 on q1 (did not hit fallback group 20)!
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hints[101].Queries[0].GetMode())
	require.Equal(t, []int32{1}, hints[101].Queries[0].GetClusterIds())
	require.Zero(t, hints[101].Queries[0].GetTotalMccc())
	require.Zero(t, hints[101].Queries[0].GetBudgetK())
	require.Zero(t, hints[101].Queries[0].GetMinimalK())

	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hints[101].Queries[1].GetMode())
	require.Equal(t, []int32{1}, hints[101].Queries[1].GetClusterIds())
	require.EqualValues(t, 200, hints[101].Queries[1].GetTotalMccc())
	require.EqualValues(t, 50, hints[101].Queries[1].GetBudgetK())
	require.EqualValues(t, 20, hints[101].Queries[1].GetMinimalK())
}

func TestIsClusterSupportedVectorIndexTypeWhitelistAndProbeShape(t *testing.T) {
	for _, supported := range []string{
		"HNSW", "hnsw", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ",
		"IVF_FLAT", "IVF_SQ8", "IVF_PQ", "IVF_RABITQ", "SCANN", "DISKANN", "AISAQ",
	} {
		require.True(t, IsClusterSupportedVectorIndexType(supported), "expected %s to be supported", supported)
		req := buildTestSearchRequest(t, "L2", `{"index_type":"`+supported+`","nprobe":8}`, 10, encodeFP32Vec(1, 0))
		require.True(t, SupportsRequest(req), "expected search_params index_type=%s to be supported", supported)
	}

	for _, unsupported := range []string{
		"", "FLAT", "SVS_FLAT",
		"GPU_BRUTE_FORCE", "GPU_CUVS_BRUTE_FORCE", "GPU_FAISS_FLAT",
		"GPU_IVF_FLAT", "GPU_CUVS_IVF_FLAT", "GPU_IVF_PQ", "GPU_CUVS_IVF_PQ",
		"GPU_CAGRA", "GPU_CUVS_CAGRA",
		"BIN_FLAT", "BIN_IVF_FLAT", "SPARSE_INVERTED_INDEX", "MINHASH_LSH",
	} {
		require.False(t, IsClusterSupportedVectorIndexType(unsupported), "expected %s to be unsupported", unsupported)
		if unsupported != "" {
			req := buildTestSearchRequest(t, "L2", `{"index_type":"`+unsupported+`"}`, 10, encodeFP32Vec(1, 0))
			require.False(t, SupportsRequest(req), "expected search_params index_type=%s to bypass routing", unsupported)
		}
	}
}

func TestRouteEnforcesMaxHintEntriesBudgetAgainstLargeNqTimesNprobe(t *testing.T) {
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

	// 1. nprobe = 1024 (<= 1024) with nq = 2048 -> 2048 * 1024 = 2,097,152 > maxHintEntries (1,048,576).
	// Must fail open BEFORE invoking Head.SearchMasked.
	vecs2048 := make([][]byte, 2048)
	unitVec := encodeFP32Vec(1, 0)
	for i := range vecs2048 {
		vecs2048[i] = unitVec
	}
	req1 := buildTestSearchRequest(t, "L2", `{"nprobe": 1024}`, 10, vecs2048...)
	require.Nil(t, Route(context.Background(), []*Binding{binding}, req1, visible))
	require.False(t, called, "Head.SearchMasked must not be invoked when nq * nprobe exceeds maxHintEntries")

	// 2. Large nprobe = 32768 with nq = 64 on a 4-slot partition clamps headTopK to 4 (64 * 4 = 256 <= maxHintEntries),
	//    so Head.SearchMasked succeeds with clamped topk=4 without unnecessary fallback.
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
	req2 := buildTestSearchRequest(t, "L2", `{"nprobe": 32768}`, 10, vecs2048[:64]...)
	hints2 := Route(context.Background(), []*Binding{smallBinding}, req2, visible)
	require.True(t, called, "Head.SearchMasked must run with clamped headTopK=4 when nq * headTopK is within maxHintEntries")
	require.NotNil(t, hints2)
	require.Len(t, hints2[101].GetQueries(), 64)
	require.Equal(t, []int32{1, 2, 3, 4}, hints2[101].GetQueries()[0].GetClusterIds())
}

func TestRouteSearchOnGroupHitSwitchAndMissingSegmentMCCCFragment(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	t.Cleanup(func() {
		pt.Reset(pt.KnowhereConfig.ClusterQuerySearchOnGroupHit.Key)
	})

	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20}, []int32{1, 2, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2},
		{GroupId: 20, TotalCentroids: 1},
	})
	viewMCCC := map[int64]map[int32]int64{
		10: {1: 100, 2: 100},
		20: {1: 100},
	}
	head := &fakeMaskedHead{
		fn: func(nq, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			// Only hit slot 0 (group 10, cid 1); group 20 is NOT hit.
			return []int64{0}, []float32{0.05}, nil
		},
	}
	// Seg 101: group 10, holds cid 1 (hit!)
	// Seg 102: group 10, holds cid 2 only (group 10 hit, 0 local hit centroids)
	// Seg 103: group 10, missing from SegmentMCCC (e.g., compacted fragment without MCLV)
	// Seg 201: group 20, holds cid 1 (group 20 NOT hit!)
	// Seg 202: group 20, missing from SegmentMCCC (group 20 NOT hit!)
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        viewMCCC,
		NonZeroClusters: 3,
		SegmentMCCC: map[int64]map[int32]int64{
			101: {1: 100},
			102: {2: 100},
			201: {1: 100},
		},
	}
	visible := []Segment{
		{ID: 101, Partition: 2, Group: 10, Rows: 100},
		{ID: 102, Partition: 2, Group: 10, Rows: 100},
		{ID: 103, Partition: 2, Group: 10, Rows: 50},
		{ID: 201, Partition: 2, Group: 20, Rows: 100},
		{ID: 202, Partition: 2, Group: 20, Rows: 50},
	}

	// 1. Default querySearchOnGroupHit = true:
	//    - Hit group 10: 101 -> CLUSTER_LIST [1]; 102 & 103 -> UNCONSTRAINED_FALLBACK(MinimalK=20)
	//    - Unhit group 20: 201 & 202 -> PRUNED_EMPTY!
	pt.Save(pt.KnowhereConfig.ClusterQuerySearchOnGroupHit.Key, "true")
	req := buildTestSearchRequest(t, "L2", `{"nprobe": 1}`, 10, encodeFP32Vec(1, 0))
	hintsTrue := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hintsTrue, 5)
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hintsTrue[101].Queries[0].GetMode())
	require.Equal(t, []int32{1}, hintsTrue[101].Queries[0].GetClusterIds())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hintsTrue[102].Queries[0].GetMode())
	require.EqualValues(t, 20, hintsTrue[102].Queries[0].GetMinimalK())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hintsTrue[103].Queries[0].GetMode())
	require.EqualValues(t, 20, hintsTrue[103].Queries[0].GetMinimalK())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsTrue[201].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsTrue[202].Queries[0].GetMode())

	// 2. querySearchOnGroupHit = false:
	//    - Hit group 10: 101 -> CLUSTER_LIST [1]; 102 & 103 -> PRUNED_EMPTY!
	//    - Unhit group 20: 201 & 202 -> PRUNED_EMPTY!
	pt.Save(pt.KnowhereConfig.ClusterQuerySearchOnGroupHit.Key, "false")
	reqFalse := buildTestSearchRequest(t, "L2", `{"nprobe": 1}`, 10, encodeFP32Vec(1, 0))
	hintsFalse := Route(context.Background(), []*Binding{binding}, reqFalse, visible)
	require.Len(t, hintsFalse, 5)
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hintsFalse[101].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsFalse[102].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsFalse[103].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsFalse[201].Queries[0].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hintsFalse[202].Queries[0].GetMode())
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
	req := buildTestSearchRequest(t, "L2", `{"nprobe": 2}`, 10, vecs...)
	// 30,000 * 64 = 1,920,000 query-segment slots (> 1,048,576), but actual CLUSTER_LIST cluster_ids
	// count is only 100 * 64 * 2 = 12,800 (<< 1,048,576), so Route MUST succeed without falling back!
	budget := maxHintEntries
	hints := routeWithBudget(context.Background(), []*Binding{binding}, req, visible, &budget)
	require.Len(t, hints, totalSegments)
	require.Equal(t, maxHintEntries-(hitSegments*nq*2), budget)
}

func TestRouteExceedingMaxHintSlotsFailsOpenBeforeHeadSearch(t *testing.T) {
	const (
		totalSegments = 1000
		nq            = 16384
	)
	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 1},
		{GroupId: 20, TotalCentroids: 1},
	})
	visible := make([]Segment, totalSegments)
	for i := range visible {
		visible[i] = Segment{ID: int64(i + 1), Partition: 2, Group: 10, Rows: 100}
	}
	called := false
	head := &fakeMaskedHead{
		fn: func(gotNQ, topk int64, _ []byte, _ int) ([]int64, []float32, error) {
			called = true
			return make([]int64, gotNQ*topk), make([]float32, gotNQ*topk), nil
		},
	}
	binding := &Binding{
		Snapshot:        snap,
		Topology:        topo,
		Head:            head,
		ViewMCCC:        map[int64]map[int32]int64{10: {1: 1000}, 20: {1: 1000}},
		NonZeroClusters: 2,
	}
	vecs := make([][]byte, nq)
	unit := encodeFP32Vec(1, 0)
	for i := range vecs {
		vecs[i] = unit
	}
	req := buildTestSearchRequest(t, "L2", `{"nprobe": 2}`, 10, vecs...)
	// 16,384 * 1,000 = 16,384,000 > maxHintSlots (2,097,152): must fail open before allocating hint slots or probing HeadIndex.
	require.Nil(t, Route(context.Background(), []*Binding{binding}, req, visible))
	require.False(t, called)
}
