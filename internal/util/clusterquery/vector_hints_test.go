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
)

func TestVectorHintsCountCompatibleAndConcat(t *testing.T) {
	// q1=(s1: topk=100, budget=250; s2: topk=1, budget=16)
	// concatenated with q2=(s1: topk=1, budget=16; s2: topk=100, budget=250)
	// and an unhinted sub-request (nq=2) preserves every query's exact (topk, search_budget)
	// with zero max-inflation and zero FALLBACK collateral degradation!
	q1Seg1 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  10,
		FieldId:         101,
		NumRows:         500,
		Nq:              1,
		QueryIndices:    []uint32{0},
		ClusterCounts:   []uint32{2},
		ClusterIds:      []int32{9, 2},
		Topks:           []int32{100},
		SearchBudgets:   []int32{250},
	}
	q1Seg2 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  20,
		FieldId:         101,
		NumRows:         500,
		Nq:              1,
		QueryIndices:    []uint32{0},
		ClusterCounts:   []uint32{1},
		ClusterIds:      []int32{7},
		Topks:           []int32{1},
		SearchBudgets:   []int32{16},
	}
	cnt, ok := Count(q1Seg1, 1)
	require.True(t, ok)
	require.Equal(t, 2, cnt)
	require.False(t, Empty(q1Seg1, 1))

	q2Seg1 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  10,
		FieldId:         101,
		NumRows:         500,
		Nq:              1,
		QueryIndices:    []uint32{0},
		ClusterCounts:   []uint32{1},
		ClusterIds:      []int32{3},
		Topks:           []int32{1},
		SearchBudgets:   []int32{16},
	}
	q2Seg2 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  20,
		FieldId:         101,
		NumRows:         500,
		Nq:              1,
		QueryIndices:    []uint32{0},
		ClusterCounts:   []uint32{2},
		ClusterIds:      []int32{4, 8},
		Topks:           []int32{100},
		SearchBudgets:   []int32{250},
	}

	// Sub-request 4 is PRUNED_EMPTY on both segments (0 active indices).
	q4Empty1 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  10,
		FieldId:         101,
		NumRows:         500,
		Nq:              1,
	}
	require.True(t, Empty(q4Empty1, 1))

	merged := Concat([]map[int64]*clusteringpb.VectorSegmentSearchHints{
		{1: q1Seg1, 2: q1Seg2},
		{1: q2Seg1, 2: q2Seg2},
		nil, // unhinted sub-request (nq=2) -> slots 2 and 3 become UNCONSTRAINED_FALLBACK (count=0, topk=0, budget=0)
		{1: q4Empty1},
	}, []int64{1, 1, 2, 1})
	require.NotNil(t, merged)

	got1 := merged[1]
	require.EqualValues(t, 5, got1.GetNq())
	// Query 4 is PRUNED_EMPTY so it is omitted from QueryIndices!
	require.Equal(t, []uint32{0, 1, 2, 3}, got1.GetQueryIndices())
	require.Equal(t, []uint32{2, 1, 0, 0}, got1.GetClusterCounts())
	require.Equal(t, []int32{9, 2, 3}, got1.GetClusterIds())
	require.Equal(t, []int32{100, 1, 0, 0}, got1.GetTopks())
	require.Equal(t, []int32{250, 16, 0, 0}, got1.GetSearchBudgets())

	got2 := merged[2]
	require.EqualValues(t, 5, got2.GetNq())
	// Sub-request 4 had nil entry for seg 2 -> slot 4 becomes UNCONSTRAINED_FALLBACK!
	require.Equal(t, []uint32{0, 1, 2, 3, 4}, got2.GetQueryIndices())
	require.Equal(t, []uint32{1, 2, 0, 0, 0}, got2.GetClusterCounts())
	require.Equal(t, []int32{7, 4, 8}, got2.GetClusterIds())
	require.Equal(t, []int32{1, 100, 0, 0, 0}, got2.GetTopks())
	require.Equal(t, []int32{16, 250, 0, 0, 0}, got2.GetSearchBudgets())

	// Default mode (nil Topks & nil SearchBudgets) stays 0-byte nil after Concat,
	// including when merged with an omitted all-nq fallback sub-request (empty map).
	defaultMerged := Concat([]map[int64]*clusteringpb.VectorSegmentSearchHints{
		{77: {SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1, QueryIndices: []uint32{0}, ClusterCounts: []uint32{1}, ClusterIds: []int32{5}}},
		{77: {SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1}},
		{}, // omitted all-nq fallback sub-request (nq=2) -> slots 2 and 3 synthesized as ClusterCounts=0
	}, []int64{1, 1, 2})
	require.NotNil(t, defaultMerged)
	require.Equal(t, []uint32{0, 2, 3}, defaultMerged[77].GetQueryIndices())
	require.Equal(t, []uint32{1, 0, 0}, defaultMerged[77].GetClusterCounts())
	require.Equal(t, []int32{5}, defaultMerged[77].GetClusterIds())
	require.Empty(t, defaultMerged[77].GetTopks())
	require.Empty(t, defaultMerged[77].GetSearchBudgets())

	// Malformed Sparse CSR metadata is rejected cleanly.
	for _, bad := range []*clusteringpb.VectorSegmentSearchHints{
		// Non-ascending query_indices
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 3, QueryIndices: []uint32{1, 1}, ClusterCounts: []uint32{0, 0}},
		// Out-of-bounds query index >= nq
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 2, QueryIndices: []uint32{2}, ClusterCounts: []uint32{0}},
		// Mismatched cluster_ids sum
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 2, QueryIndices: []uint32{0}, ClusterCounts: []uint32{2}, ClusterIds: []int32{1}},
		// Negative topk or search_budget
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1, QueryIndices: []uint32{0}, ClusterCounts: []uint32{1}, ClusterIds: []int32{1}, Topks: []int32{-1}},
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1, QueryIndices: []uint32{0}, ClusterCounts: []uint32{1}, ClusterIds: []int32{1}, SearchBudgets: []int32{-5}},
		// Mismatched Topks / SearchBudgets length
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 2, QueryIndices: []uint32{0, 1}, ClusterCounts: []uint32{0, 0}, Topks: []int32{10}},
		// Invalid cluster ID (0 or MaxInt32)
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1, QueryIndices: []uint32{0}, ClusterCounts: []uint32{1}, ClusterIds: []int32{0}},
		{SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500, Nq: 1, QueryIndices: []uint32{0}, ClusterCounts: []uint32{1}, ClusterIds: []int32{math.MaxInt32}},
	} {
		_, ok = Count(bad, int64(bad.GetNq()))
		require.False(t, ok)
	}
}
