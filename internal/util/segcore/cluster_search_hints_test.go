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

package segcore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestFlattenClusterSearchHintsAndForClusterScope(t *testing.T) {
	hints := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  11,
		FieldId:         101,
		NumRows:         800,
		Queries: []*clusteringpb.VectorQueryClusterHint{
			{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, MinimalK: 20},
			{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY},
			{
				Mode:       clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST,
				ClusterIds: []int32{42, 7}, // distance-first order preserved
				TotalMccc:  1200,
				BudgetK:    50,
				MinimalK:   20,
			},
		},
	}

	flat := flattenClusterSearchHints(hints, 3)
	assert.Equal(t, int64(800), flat.rows)
	assert.Equal(t, int64(101), flat.field)
	assert.Equal(t, []byte{0, 1, 2}, flat.presence)
	assert.Equal(t, []int64{0, 0, 0, 2}, flat.boundaries)
	assert.Equal(t, []int32{42, 7}, flat.ids)
	assert.Equal(t, []int64{0, 0, 1200}, flat.totalMCCC)
	assert.Equal(t, []int64{0, 0, 50}, flat.budgetK)
	assert.Equal(t, []int32{20, 0, 20}, flat.minimalK)

	// Invalid NQ produces empty flat struct (zero-length slices => NULL pointers in cgo).
	empty := flattenClusterSearchHints(hints, 2)
	assert.Empty(t, empty.presence)
	assert.Empty(t, empty.ids)

	req := &SearchRequest{
		searchFieldID: 101,
		clusterHints:  map[int64]*clusteringpb.VectorSegmentSearchHints{501: hints},
	}
	assert.Same(t, req, req.ForClusterScope(501, 11, 800))

	// Group, row, or FLAT (groupID=0) mismatch returns a borrowed copy with nil clusterHints
	// without mutating the shared SearchRequest.
	fallback := req.ForClusterScope(501, 0, 800)
	require.NotSame(t, req, fallback)
	assert.Nil(t, fallback.clusterHints)
	assert.NotNil(t, req.clusterHints[501])

	rowMismatch := req.ForClusterScope(501, 11, 799)
	assert.Nil(t, rowMismatch.clusterHints)
}
