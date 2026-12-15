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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestVectorHintsCountCompatibleAndConcat(t *testing.T) {
	h1 := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  10,
		FieldId:         101,
		NumRows:         500,
		Queries: []*clusteringpb.VectorQueryClusterHint{
			{
				Mode:       clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST,
				ClusterIds: []int32{9, 2},
				TotalMccc:  200,
				BudgetK:    50,
				MinimalK:   20,
			},
		},
	}
	cnt, ok := Count(h1, 1)
	require.True(t, ok)
	require.Equal(t, 2, cnt)
	require.False(t, Empty(h1, 1))

	// Mixed hinted + unhinted batch concatenation fills UNCONSTRAINED_FALLBACK for unhinted slots.
	merged := Concat([]map[int64]*clusteringpb.VectorSegmentSearchHints{
		{77: h1},
		nil,
		{77: {
			SnapshotVersion: 2,
			ClusterGroupId:  10,
			FieldId:         101,
			NumRows:         500,
			Queries: []*clusteringpb.VectorQueryClusterHint{
				{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY},
			},
		}},
	}, []int64{1, 2, 1})
	require.NotNil(t, merged)
	got := merged[77]
	require.Len(t, got.GetQueries(), 4)
	require.Equal(t, []int32{9, 2}, got.GetQueries()[0].GetClusterIds())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, got.GetQueries()[1].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, got.GetQueries()[2].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, got.GetQueries()[3].GetMode())

	// Malformed CLUSTER_LIST with 0 IDs or PRUNED_EMPTY with non-empty IDs is rejected.
	_, ok = Count(&clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500,
		Queries: []*clusteringpb.VectorQueryClusterHint{{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST}},
	}, 1)
	require.False(t, ok)

	_, ok = Count(&clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2, ClusterGroupId: 10, FieldId: 101, NumRows: 500,
		Queries: []*clusteringpb.VectorQueryClusterHint{{
			Mode:       clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY,
			ClusterIds: []int32{1},
		}},
	}, 1)
	require.False(t, ok)
}
