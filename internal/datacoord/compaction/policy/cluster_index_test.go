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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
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

func TestClusterPolicyLRUCacheAndClusterCap(t *testing.T) {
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

	require.EqualValues(t, 1_000_000, maxClusterCount)
}

func TestShufflePacksWholeGroupsWithL1(t *testing.T) {
	l1 := []shuffleSegment{{ID: 3, Rows: 400000}}
	groups := []shuffleGroup{
		{ID: 3, Score: .82, Segments: []shuffleSegment{{ID: 23, Rows: 200000}}},
		{ID: 1, Score: .70, Segments: []shuffleSegment{{ID: 20, Rows: 250000}, {ID: 21, Rows: 300000}}},
		{ID: 2, Score: .75, Segments: []shuffleSegment{{ID: 22, Rows: 300000}}},
	}
	got, err := selectShuffleBatch(l1, groups, 1000000, .9, 128, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 20, 21}, got.Segments)
	require.EqualValues(t, 950000, got.Rows)

	groups[1].Segments[0].Rows = 50000
	got, err = selectShuffleBatch(l1, groups, 1000000, .9, 128, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 20, 21, 23}, got.Segments)

	groups[1].Segments[1].Busy = true
	got, err = selectShuffleBatch(l1, groups, 1000000, .9, 2, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 22}, got.Segments)

	got, err = selectShuffleBatch([]shuffleSegment{{ID: 2, Rows: 1000001}}, nil, 1000000, .9, 20, nil)
	require.NoError(t, err)
	require.Empty(t, got.Segments)
	require.EqualValues(t, 1000001, got.RequiredBudget)
}

func TestShufflePrunesCompleteGroupsAtLogicalOutputLimit(t *testing.T) {
	limit := shuffleOutputLimit{Groups: 2, BytesPerSegment: 100, RowsPerSegment: 1000, MaxSegments: 4}
	l1 := []shuffleSegment{{ID: 1, Rows: 10, Bytes: 50}}
	groups := []shuffleGroup{
		{ID: 7, Score: .2, Segments: []shuffleSegment{{ID: 2, Rows: 10, Bytes: 180}, {ID: 3, Rows: 10, Bytes: 150}}},
		{ID: 8, Score: .3, Segments: []shuffleSegment{{ID: 4, Rows: 10, Bytes: 80}}},
	}
	plan, err := selectShuffleBatch(l1, groups, 1000, .9, 10, &limit)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 4}, plan.Segments)
	require.Equal(t, []int64{8}, plan.Groups)
	require.EqualValues(t, 5, plan.RequiredOutputs)
	require.EqualValues(t, 1, limit.estimate(1, 1000))

	limit.BytesPerSegment = 10000
	limit.RowsPerSegment = 10
	limit.Groups = 1
	limit.MaxSegments = 2
	plan, err = selectShuffleBatch(l1, groups, 1000, .9, 10, &limit)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 4}, plan.Segments)
}

func TestProportionalRows(t *testing.T) {
	for _, c := range []struct {
		rows  int64
		ratio float64
		want  int64
	}{
		{0, .01, 1}, {1, .01, 1}, {101, .01, 2}, {1_000_000, .01, 10_000}, {10_000_000, .25, 2_500_000}, {math.MaxInt64, 1, math.MaxInt64},
	} {
		got, err := proportionalRows(c.rows, c.ratio)
		require.NoError(t, err)
		require.Equal(t, c.want, got)
	}
	for _, ratio := range []float64{0, -1, 1.01, math.NaN(), math.Inf(1)} {
		_, err := proportionalRows(100, ratio)
		require.Error(t, err)
	}
}

func TestShufflePrioritizesMisassignedRowsAndEscapesBudgetForSoloGroup(t *testing.T) {
	// Group 10 has slightly higher score (0.75) than group 11 (0.50), but 10x more rows:
	// misassigned(10) = 1_000_000 * 0.25 = 250_000 > misassigned(11) = 10_000 * 0.50 = 5_000.
	groups := []shuffleGroup{
		{ID: 11, Score: 0.50, Segments: []shuffleSegment{{ID: 101, Rows: 10_000, Bytes: 100}}},
		{ID: 10, Score: 0.75, Segments: []shuffleSegment{{ID: 100, Rows: 1_000_000, Bytes: 1000}}},
	}
	// Budget fits only one of them (1_000_000); group 10 must win by estimated misassigned rows.
	got, err := selectShuffleBatch(nil, groups, 1_000_000, 0.90, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, got.Groups)
	require.Equal(t, []int64{100}, got.Segments)

	// Solo group budget escape valve: budget is only 500_000, so group 10 (1_000_000 rows)
	// exceeds budget, yet it still fits within output limit -> admitted solo instead of starving.
	limit := shuffleOutputLimit{Groups: 2, BytesPerSegment: 1000, RowsPerSegment: 1_000_000, MaxSegments: 16}
	solo, err := selectShuffleBatch(nil, []shuffleGroup{groups[1]}, 500_000, 0.90, 10, &limit)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, solo.Groups)
	require.Equal(t, []int64{100}, solo.Segments)

	// If even the solo group exceeds output capacity (MaxSegments), it must NOT be admitted.
	tightLimit := shuffleOutputLimit{Groups: 10, BytesPerSegment: 100, RowsPerSegment: 100_000, MaxSegments: 4}
	blocked, err := selectShuffleBatch(nil, []shuffleGroup{groups[1]}, 500_000, 0.90, 10, &tightLimit)
	require.NoError(t, err)
	require.Empty(t, blocked.Segments)
	require.Greater(t, blocked.RequiredOutputs, int64(4))
}
