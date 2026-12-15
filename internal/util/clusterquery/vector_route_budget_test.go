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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

func TestRouteExactHintBudget(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 20}, []int32{1, 2, 1}, nil)
	require.NoError(t, err)
	snap := buildVectorTestSnapshot("L2", 3, []*clusteringpb.GroupState{
		{GroupId: 10, TotalCentroids: 2}, {GroupId: 20, TotalCentroids: 1},
	})
	visible := []Segment{
		{ID: 1, Partition: 2, Group: 10, Rows: 2}, {ID: 2, Partition: 2, Group: 10, Rows: 1},
		{ID: 3, Partition: 2, Group: 10, Rows: 1}, {ID: 4, Partition: 2, Group: 20, Rows: 1},
	}
	calls := 0
	binding := &Binding{
		Snapshot: snap, Topology: topo,
		ViewMCCC: map[int64]map[int32]int64{10: {1: 1, 2: 3}, 20: {1: 1}}, NonZeroClusters: 3,
		SegmentMCCC: map[int64]map[int32]int64{1: {1: 1, 2: 1}, 2: {2: 1}, 3: {2: 1}, 4: {1: 1}},
		Head: &fakeMaskedHead{fn: func(nq, k int64, _ []byte, _ int) ([]int64, []float32, error) {
			calls++
			require.Equal(t, int64(2), nq)
			require.Equal(t, int64(3), k)
			return []int64{1, 0, 1, 2, 1, -1}, make([]float32, 6), nil
		}},
	}
	v := encodeFP32Vec(1, 0)
	req := buildTestSearchRequest(t, "L2", `{"nprobe":3}`, 10, v, v)
	// Six head slots fit. Both rows emit four IDs after deduplication
	// and segment filtering. Overflow must not consume the shared budget.
	budget := 7
	slots := 9
	require.Nil(t, routeWithSlotsAndBudget(t.Context(), []*Binding{binding}, req, visible, &budget, &slots))
	require.Equal(t, 7, budget)
	require.Equal(t, 1, slots)
	for _, limit := range []int{8, 9, maxHintEntries} {
		budget = limit
		got := routeWithBudget(t.Context(), []*Binding{binding}, req, visible, &budget)
		require.Len(t, got, 4)
		require.Equal(t, limit-8, budget)
		require.Equal(t, []int32{2, 1}, got[1].Queries[0].ClusterIds)
		require.Equal(t, []int32{2}, got[2].Queries[0].ClusterIds)
		require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, got[4].Queries[0].Mode)
		require.Equal(t, []int32{1}, got[4].Queries[1].ClusterIds)
		require.Equal(t, []int32{2}, got[1].Queries[1].ClusterIds)
	}
	require.Equal(t, 4, calls)
}

func TestRouteInvalidRowDoesNotChargeOrLeakHits(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 20}, []int32{1, 1}, nil)
	require.NoError(t, err)
	binding := &Binding{
		Topology: topo,
		Snapshot: buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{
			{GroupId: 10, TotalCentroids: 1}, {GroupId: 20, TotalCentroids: 1},
		}),
		Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
			return []int64{0, 1, 1, -1}, []float32{0, float32(math.NaN()), 0, 0}, nil
		}},
	}
	visible := []Segment{{ID: 1, Partition: 2, Group: 10, Rows: 1}, {ID: 2, Partition: 2, Group: 10, Rows: 1}, {ID: 3, Partition: 2, Group: 20, Rows: 1}}
	v := encodeFP32Vec(1, 0)
	req := buildTestSearchRequest(t, "L2", `{"nprobe":2}`, 10, v, v)
	for _, limit := range []int{4, maxHintEntries} {
		budget := limit
		got := routeWithBudget(t.Context(), []*Binding{binding}, req, visible, &budget)
		require.Len(t, got, 3)
		require.Equal(t, limit-1, budget)
		require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, got[1].Queries[0].Mode)
		require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, got[1].Queries[1].Mode)
		require.Equal(t, []int32{1}, got[3].Queries[1].ClusterIds)
	}
}

func TestRouteHintOwnership(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10}, []int32{1, 2}, nil)
	require.NoError(t, err)
	binding := &Binding{
		Topology: topo,
		Snapshot: buildVectorTestSnapshot("L2", 2, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 2}}),
		Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
			return []int64{0, 0, 0, 0}, make([]float32, 4), nil
		}},
	}
	visible := []Segment{{ID: 1, Partition: 2, Group: 10, Rows: 1}, {ID: 2, Partition: 2, Group: 10, Rows: 1}}
	v := encodeFP32Vec(1, 0)
	req := buildTestSearchRequest(t, "L2", `{"nprobe":2}`, 10, v, v)
	// Duplicate offsets make the exact charge fit even in the deferred path.
	for _, limit := range []int{4, maxHintEntries} {
		budget := limit
		got := routeWithBudget(t.Context(), []*Binding{binding}, req, visible, &budget)
		require.Len(t, got, 2)
		require.Equal(t, limit-4, budget)
		budget = limit
		other := routeWithBudget(t.Context(), []*Binding{binding}, req, visible, &budget)
		require.Len(t, other, 2)
		hit := got[1].Queries[0]
		require.Equal(t, []int32{1}, hit.ClusterIds)
		hit.ClusterIds[0] = 42
		hit.Mode = clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY
		for _, q := range []*clusteringpb.VectorQueryClusterHint{
			got[1].Queries[1], got[2].Queries[0], other[1].Queries[0],
		} {
			require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, q.Mode)
			require.Equal(t, []int32{1}, q.ClusterIds)
		}
	}
}

func TestRouteHintSlotsBeforeProbe(t *testing.T) {
	topo, err := clusterutil.NewVectorTopology([]int64{10}, []int32{1}, nil)
	require.NoError(t, err)
	calls := 0
	b := &Binding{
		Topology: topo,
		Snapshot: buildVectorTestSnapshot("L2", 1, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 1}}),
		Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
			calls++
			// An incomplete head response discards the already allocated hints.
			return nil, nil, nil
		}},
	}
	segs := []Segment{{ID: 1, Partition: 2, Group: 10, Rows: 1}, {ID: 2, Partition: 2, Group: 10, Rows: 1}}
	v := encodeFP32Vec(1, 0)
	req := buildTestSearchRequest(t, "L2", `{"nprobe":1}`, 10, v, v)
	decoded, ok := decodeRouteRequest(req)
	require.True(t, ok)
	slots := 4
	ids := 1
	route := func() {
		require.Empty(t, routeDecodedWithSlotsAndBudget(t.Context(), decoded, []*Binding{b}, segs, &ids, &slots))
	}
	route() // The head result cannot fit, so no hint rows should be allocated.
	require.Equal(t, 4, slots)
	require.Zero(t, calls)
	ids = maxHintEntries
	route() // Exact fit. Failed probes must not refund allocated slots.
	require.Zero(t, slots)
	require.Equal(t, 1, calls)
	route()
	require.Equal(t, 1, calls)
	require.Equal(t, maxHintEntries, ids)
	slots = 3
	route()
	require.Equal(t, 3, slots)
	require.Equal(t, 1, calls)
	b.ViewMCCC = map[int64]map[int32]int64{}
	route() // The empty-view fast path must respect the same limit.
	require.Equal(t, 3, slots)
}

func TestHintPreflightBounds(t *testing.T) {
	segs := []Segment{{ID: 1, Group: 10}, {ID: 2, Group: 10}, {ID: 3, Group: 20}}
	// At most two probes can hit the same group of two segments.
	require.False(t, needsHintPreflight(segs, nil, 3, 2, 12))
	require.True(t, needsHintPreflight(segs, nil, 3, 2, 11))
	// The local bound is min(2, 3) + 1 + 0 per active query. Zero
	// counts may overestimate hits, and absent segments add no hits.
	local := map[int64]map[int32]int64{1: {1: 1, 2: 1, 3: 1}, 2: {1: 0}}
	require.False(t, needsHintPreflight(segs, local, 3, 2, 9))
	require.True(t, needsHintPreflight(segs, local, 3, 2, 8))
	require.False(t, needsHintPreflight(segs, map[int64]map[int32]int64{}, 3, 2, 0))
	require.False(t, needsHintPreflight(segs, nil, 0, 2, 0))
	require.False(t, needsHintPreflight(segs, nil, 3, 0, 0))
	require.True(t, needsHintPreflight(segs, local, math.MaxInt, math.MaxInt, math.MaxInt))
}

func TestRouteMixedLocalMatches(t *testing.T) {
	// Cross a word boundary in the borrowed-slot bitmap. Each row mixes
	// full matches, a partial match, a missing segment and a duplicate hit.
	const nq = 65
	topo, err := clusterutil.NewVectorTopology([]int64{10, 10, 10, 10}, []int32{1, 2, 3, 4}, nil)
	require.NoError(t, err)
	vecs := make([][]byte, nq)
	var offsets []int64
	for i := range vecs {
		vecs[i] = encodeFP32Vec(1, 0)
		if i%2 == 0 {
			offsets = append(offsets, 2, 0, 1, 2)
		} else {
			offsets = append(offsets, 1, 0, 2, 1)
		}
	}
	full := map[int32]int64{1: 1, 2: 1, 3: 1, 4: 1}
	binding := &Binding{
		Topology:        topo,
		Snapshot:        buildVectorTestSnapshot("L2", 4, []*clusteringpb.GroupState{{GroupId: 10, TotalCentroids: 4}}),
		ViewMCCC:        map[int64]map[int32]int64{10: {1: 3, 2: 2, 3: 3, 4: 3}},
		NonZeroClusters: 4,
		SegmentMCCC:     map[int64]map[int32]int64{1: full, 2: {1: 1, 2: 0, 3: 1, 4: 1}, 3: full},
		Head: &fakeMaskedHead{fn: func(_, _ int64, _ []byte, _ int) ([]int64, []float32, error) {
			return offsets, make([]float32, len(offsets)), nil
		}},
	}
	visible := []Segment{
		{ID: 1, Partition: 2, Group: 10, Rows: 4}, {ID: 2, Partition: 2, Group: 10, Rows: 3},
		{ID: 3, Partition: 2, Group: 10, Rows: 4}, {ID: 4, Partition: 2, Group: 10, Rows: 1},
	}
	req := buildTestSearchRequest(t, "L2", `{"nprobe":4}`, 10, vecs...)
	const charge = nq * (3 + 2 + 3)
	budget := charge - 1
	require.Nil(t, routeWithBudget(t.Context(), []*Binding{binding}, req, visible, &budget))
	require.Equal(t, charge-1, budget)
	for _, limit := range []int{charge, 12 * nq} {
		budget = limit
		decoded, ok := decodeRouteRequest(req)
		require.True(t, ok)
		decoded.shape.searchOnGroupHit = limit == charge
		missingMode := clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY
		if decoded.shape.searchOnGroupHit {
			missingMode = clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK
		}
		got := routeDecodedWithBudget(t.Context(), decoded, []*Binding{binding}, visible, &budget)
		require.Len(t, got, len(visible))
		require.Equal(t, limit-charge, budget)
		for i := range nq {
			all, partial := []int32{3, 1, 2}, []int32{3, 1}
			if i%2 != 0 {
				all, partial = []int32{2, 1, 3}, []int32{1, 3}
			}
			require.Equal(t, all, got[1].Queries[i].ClusterIds)
			require.Equal(t, partial, got[2].Queries[i].ClusterIds)
			require.Equal(t, missingMode, got[4].Queries[i].Mode)
			got[1].Queries[i].ClusterIds[0] = 99
			got[2].Queries[i].ClusterIds[0] = 99
			require.Equal(t, all, got[3].Queries[i].ClusterIds)
		}
	}
}
