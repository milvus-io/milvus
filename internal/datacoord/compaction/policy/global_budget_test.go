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

package policy

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/stretchr/testify/require"
	"testing"
)

type budgetView struct {
	dataview.DataViewRef
	segments map[int64]dataview.SegmentStats
}

func (v budgetView) Stats(id int64) (dataview.SegmentStats, bool) {
	s, ok := v.segments[id]
	return s, ok
}

func TestShuffleRowBudgetUsesWholeVisibleScope(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64}}}
	v := budgetView{segments: map[int64]dataview.SegmentStats{1: {RowNum: 1_000_000, Size: 8_000_000}, 2: {RowNum: 9_000_000, Size: 72_000_000}}}
	for _, tc := range []struct {
		ids  []int64
		want int64
	}{
		{[]int64{1}, 400_000},      // Preferred segment floor.
		{[]int64{1, 2}, 2_500_000}, // Includes all visible L2, even if busy.
	} {
		got, err := shuffleRowBudget(v, tc.ids, schema, 4_000_000, 0, 0.8, 0.25)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	v.segments[1] = dataview.SegmentStats{RowNum: 1_000_000}
	got, err := shuffleRowBudget(v, []int64{1}, schema, 4_000_000, 400_000, 0.8, 0.25)
	require.NoError(t, err)
	require.EqualValues(t, 320_000, got)
	_, err = shuffleRowBudget(v, []int64{3}, schema, 4_000_000, 0, 0.8, 0.25)
	require.Error(t, err)
}

func TestGlobalClusterPolicyIndexFilterClusterCapAndL2MixCandidate(t *testing.T) {
	lru := newPathLRUCache[int](2)
	lru.put("a", 1)
	lru.put("b", 2)
	v, ok := lru.get("a")
	require.True(t, ok)
	require.Equal(t, 1, v)
	lru.put("c", 3) // evicts "b"
	_, ok = lru.get("b")
	require.False(t, ok)
	_, ok = lru.get("a")
	require.True(t, ok)

	require.Less(t, maxSafeClusterCount(4096, schemapb.DataType_FloatVector)*4096*4, int64(1<<30))
	require.Greater(t, maxSafeClusterCount(128, schemapb.DataType_Float16Vector), maxSafeClusterCount(128, schemapb.DataType_FloatVector))
}
