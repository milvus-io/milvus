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

package clusterplan

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShufflePacksWholeGroupsWithL1(t *testing.T) {
	l1 := []Segment{{ID: 3, Rows: 400000}}
	groups := []Group{{ID: 3, Score: .82, Segments: []Segment{{ID: 23, Rows: 200000}}}, {ID: 1, Score: .70, Segments: []Segment{{ID: 20, Rows: 250000}, {ID: 21, Rows: 300000}}}, {ID: 2, Score: .75, Segments: []Segment{{ID: 22, Rows: 300000}}}}
	got, err := SelectShuffle(l1, groups, 1000000, .9, 128)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 20, 21}, got.Segments)
	require.EqualValues(t, 950000, got.Rows)
	groups[1].Segments[0].Rows = 50000
	got, err = SelectShuffle(l1, groups, 1000000, .9, 128)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 20, 21, 23}, got.Segments)
	groups[1].Segments[1].Busy = true
	got, err = SelectShuffle(l1, groups, 1000000, .9, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 22}, got.Segments)
	got, err = SelectShuffle([]Segment{{ID: 2, Rows: 1000001}}, nil, 1000000, .9, 20)
	require.NoError(t, err)
	require.Empty(t, got.Segments)
	require.EqualValues(t, 1000001, got.RequiredBudget)
}

func TestShufflePrunesCompleteGroupsAtLogicalOutputLimit(t *testing.T) {
	// Two destination groups consume two writers. The lower Score group would
	// need three more rotations; keep both of its segments together for retry.
	cap := OutputLimit{Groups: 2, BytesPerSegment: 100, RowsPerSegment: 1000, MaxSegments: 4}
	l1 := []Segment{{ID: 1, Rows: 10, Bytes: 50}}
	groups := []Group{{ID: 7, Score: .2, Segments: []Segment{{ID: 2, Rows: 10, Bytes: 180}, {ID: 3, Rows: 10, Bytes: 150}}}, {ID: 8, Score: .3, Segments: []Segment{{ID: 4, Rows: 10, Bytes: 80}}}}
	plan, err := SelectShuffleWithOutputLimit(l1, groups, 1000, .9, 10, cap)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 4}, plan.Segments)
	require.Equal(t, []int64{8}, plan.Groups)
	require.EqualValues(t, 5, plan.RequiredOutputs)
	require.EqualValues(t, 1, cap.Estimate(1, 1000))
	cap.BytesPerSegment = 10000
	cap.RowsPerSegment = 10
	cap.Groups = 1
	cap.MaxSegments = 2
	plan, err = SelectShuffleWithOutputLimit(l1, groups, 1000, .9, 10, cap)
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
		got, err := ProportionalRows(c.rows, c.ratio)
		require.NoError(t, err)
		require.Equal(t, c.want, got)
	}
	for _, ratio := range []float64{0, -1, 1.01, math.NaN(), math.Inf(1)} {
		_, err := ProportionalRows(100, ratio)
		require.Error(t, err)
	}
}
