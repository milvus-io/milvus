// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func hints(queries ...*clusteringpb.VectorQueryClusterHint) *clusteringpb.VectorSegmentSearchHints {
	return &clusteringpb.VectorSegmentSearchHints{SnapshotVersion: 7, ClusterGroupId: 19, FieldId: 101, NumRows: 80, Queries: queries}
}

func TestThreeStatesAndMalformedHints(t *testing.T) {
	h := hints(nil, &clusteringpb.VectorQueryClusterHint{Present: true}, &clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{19, 123456789}})
	n, ok := Count(h, 3)
	require.True(t, ok)
	require.Equal(t, 2, n)
	require.False(t, Empty(h, 3))
	require.True(t, Empty(hints(&clusteringpb.VectorQueryClusterHint{Present: true}), 1))
	require.False(t, Empty(hints(nil), 1))
	for _, bad := range []*clusteringpb.VectorSegmentSearchHints{
		nil, hints(&clusteringpb.VectorQueryClusterHint{ClusterIds: []int64{19}}),
		hints(&clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{0}}),
	} {
		_, ok := Count(bad, 1)
		require.False(t, ok)
		require.False(t, Empty(bad, 1))
	}
	_, ok = Count(h, 2)
	require.False(t, ok)
}

func TestConcatPreservesMixedMissingAndEmpty(t *testing.T) {
	first := hints(&clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{17}}, &clusteringpb.VectorQueryClusterHint{Present: true})
	last := hints(&clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{29}})
	batches := []map[int64]*clusteringpb.VectorSegmentSearchHints{{11: first}, nil, {11: last}}
	merged := Concat(batches, []int64{2, 3, 1})[11]
	require.Len(t, merged.Queries, 6)
	require.Equal(t, []int64{17}, merged.Queries[0].ClusterIds)
	require.True(t, merged.Queries[1].Present)
	require.Nil(t, merged.Queries[2])
	require.Nil(t, merged.Queries[4])
	require.Equal(t, []int64{29}, merged.Queries[5].ClusterIds)
	merged.Queries[0].ClusterIds[0] = 99
	require.Equal(t, int64(17), first.Queries[0].ClusterIds[0])

	// Equivalent to dropping the middle canceled task before execution.
	surviving := Concat([]map[int64]*clusteringpb.VectorSegmentSearchHints{batches[0], batches[2]}, []int64{2, 1})[11]
	require.Len(t, surviving.Queries, 3)
	require.Equal(t, []int64{29}, surviving.Queries[2].ClusterIds)
}

func TestBindingMismatchRejectsMerge(t *testing.T) {
	original := hints(&clusteringpb.VectorQueryClusterHint{Present: true})
	for _, mutate := range []func(*clusteringpb.VectorSegmentSearchHints){
		func(h *clusteringpb.VectorSegmentSearchHints) { h.SnapshotVersion++ },
		func(h *clusteringpb.VectorSegmentSearchHints) { h.ClusterGroupId++ },
		func(h *clusteringpb.VectorSegmentSearchHints) { h.FieldId++ },
		func(h *clusteringpb.VectorSegmentSearchHints) { h.NumRows++ },
	} {
		changed := proto.Clone(original).(*clusteringpb.VectorSegmentSearchHints)
		mutate(changed)
		batches := []map[int64]*clusteringpb.VectorSegmentSearchHints{{11: original}, {11: changed}}
		require.False(t, Compatible(batches, []int64{1, 1}))
		require.Nil(t, Concat(batches, []int64{1, 1}))
	}
}
