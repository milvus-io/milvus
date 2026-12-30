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
	// q0: UNCONSTRAINED_FALLBACK (count=0), q1: omitted PRUNED_EMPTY, q2: CLUSTER_LIST [42, 7]
	hints := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  11,
		FieldId:         101,
		NumRows:         800,
		Nq:              3,
		QueryIndices:    []uint32{0, 2},
		ClusterCounts:   []uint32{0, 2},
		ClusterIds:      []int32{42, 7}, // distance-first order preserved
		Topks:           []int32{0, 35},
		SearchBudgets:   []int32{0, 192},
	}

	flat := flattenClusterSearchHints(hints, 3)
	assert.Equal(t, int64(800), flat.rows)
	assert.Equal(t, int64(101), flat.field)
	assert.Equal(t, int64(3), flat.nq)
	assert.Equal(t, []uint32{0, 2}, flat.queryIndices)
	assert.Equal(t, []uint32{0, 2}, flat.clusterCounts)
	assert.Equal(t, []int32{42, 7}, flat.clusterIds)
	assert.Equal(t, []int32{0, 35}, flat.topks)
	assert.Equal(t, []int32{0, 192}, flat.searchBudgets)

	// Invalid NQ produces zeroed flat struct (rows == 0 => nullptr in CGo).
	empty := flattenClusterSearchHints(hints, 2)
	assert.Zero(t, empty.rows)
	assert.Zero(t, empty.nq)
	assert.Empty(t, empty.queryIndices)
	assert.Empty(t, empty.clusterIds)

	// Valid all-PRUNED_EMPTY batch retains positive rows & nq with empty active slices.
	allPruned := &clusteringpb.VectorSegmentSearchHints{
		SnapshotVersion: 2,
		ClusterGroupId:  11,
		FieldId:         101,
		NumRows:         800,
		Nq:              3,
	}
	flatPruned := flattenClusterSearchHints(allPruned, 3)
	assert.Equal(t, int64(800), flatPruned.rows)
	assert.Equal(t, int64(3), flatPruned.nq)
	assert.Empty(t, flatPruned.queryIndices)

	req := &SearchRequest{
		searchFieldID: 101,
		clusterHints:  map[int64]*clusteringpb.VectorSegmentSearchHints{501: hints},
	}
	assert.Same(t, req, req.ForClusterScope(501, 11, 800))

	fallback := req.ForClusterScope(501, 0, 800)
	require.NotSame(t, req, fallback)
	assert.Nil(t, fallback.clusterHints)
	assert.NotNil(t, req.clusterHints[501])

	rowMismatch := req.ForClusterScope(501, 11, 799)
	assert.Nil(t, rowMismatch.clusterHints)
}
