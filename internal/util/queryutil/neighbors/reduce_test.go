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

package neighbors

import (
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAssembleWindows(t *testing.T) {
	byID := map[int64]Sides[int64]{40: {Before: []int64{10, 20}, After: []int64{90}}, 20: {Before: []int64{10}, After: []int64{40}}, 30: {}}
	ids := []int64{40, 20, 40, 99, 30}
	limits := Limits{MaxAnchors: 5, MaxPerSide: 2, MaxOccurrences: 15, MaxCandidates: 5}
	result, err := AssembleRanges(ids, byID, limits)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 20, 90, 40}, result.Rows)
	require.Equal(t, []int{0, 1}, result.Slots[0].Before)
	require.Equal(t, []int{2}, result.Slots[0].After)
	require.Equal(t, []int{0}, result.Slots[1].Before)
	require.Equal(t, []int{3}, result.Slots[1].After)
	require.Equal(t, result.Slots[0], result.Slots[2])
	result.Slots[2].Before[0] = 1
	require.Zero(t, result.Slots[0].Before[0])
	require.False(t, result.Slots[3].Found)
	require.True(t, result.Slots[4].Found)
	require.Empty(t, result.Slots[4].Before)
	require.Empty(t, result.Slots[4].After)
	limits.MaxCandidates--
	result, err = AssembleRanges(ids, byID, limits)
	require.ErrorIs(t, err, ErrLimit)
	require.Nil(t, result)
}

func TestAssembleLimits(t *testing.T) {
	l := Limits{MaxAnchors: 2, MaxPerSide: math.MaxInt, MaxOccurrences: math.MaxInt}
	require.ErrorIs(t, l.CheckRequest(1, math.MaxInt, 1), ErrLimit)
	require.ErrorIs(t, l.CheckRequest(2, math.MaxInt, 0), ErrLimit)
	require.ErrorIs(t, l.CheckRequest(1, -1, 0), ErrInvalid)
	_, err := AssembleRanges([]string{"x", "x", "x"}, nil, l)
	require.ErrorIs(t, err, ErrLimit)
}

func TestAssembleMatchesSlices(t *testing.T) {
	rows := []string{"a", "b", "c", "d", "e"}
	ids := []string{"e", "a", "c", "b", "c", "d"}
	limits := Limits{MaxAnchors: 6, MaxPerSide: 6, MaxOccurrences: 72, MaxCandidates: 20}
	for before := 0; before <= 6; before++ {
		for after := 0; after <= 6; after++ {
			byID := map[string]Sides[string]{}
			for pos, id := range rows {
				byID[id] = Sides[string]{Before: rows[max(0, pos-before):pos], After: rows[pos+1 : min(len(rows), pos+1+after)]}
			}
			got, err := AssembleRanges(ids, byID, limits)
			require.NoError(t, err)
			values := func(refs []int) []string {
				out := make([]string, len(refs))
				for i, ref := range refs {
					out[i] = got.Rows[ref]
				}
				return out
			}
			for i, id := range ids {
				pos := slices.Index(rows, id)
				require.Equal(t, rows[max(0, pos-before):pos], values(got.Slots[i].Before))
				require.Equal(t, rows[pos+1:min(len(rows), pos+1+after)], values(got.Slots[i].After))
			}
		}
	}
}
