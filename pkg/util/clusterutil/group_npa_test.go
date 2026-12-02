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

package clusterutil

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNPACountIncludesEveryNonemptySegment(t *testing.T) {
	for _, tc := range []struct{ rows, want int64 }{{0, 0}, {1, 1}, {100, 1}, {101, 2}, {9999, 100}} {
		k, err := NPASampleCount(tc.rows, .01)
		require.NoError(t, err)
		require.Equal(t, tc.want, k)
	}
	for _, r := range []float64{0, -1, 1.1, math.NaN()} {
		_, err := NPASampleCount(100, r)
		require.Error(t, err)
	}
}

func TestNPAWeightsEveryNonemptyMember(t *testing.T) {
	members := map[int64]int64{41: 100, 42: 1, 43: 0}
	counts := []SegmentNPASample{{SegmentID: 41, PhysicalRows: 100, SampleRows: 1, Hits: 1}, {SegmentID: 42, PhysicalRows: 1, SampleRows: 1, Hits: 0}}
	score, err := GroupNPAScore(members, .01, counts)
	require.NoError(t, err)
	require.Equal(t, 100./101, score)
	_, err = GroupNPAScore(members, .01, counts[:1])
	require.Error(t, err)
	_, err = GroupNPAScore(members, .01, append(counts, counts[0]))
	require.Error(t, err)
	counts[1].Hits = 2
	_, err = GroupNPAScore(members, .01, counts)
	require.Error(t, err)
	counts[1].Hits = 0
	counts[0].SampleRows = 2 // wrong sample count for rows=100, ratio=0.01 (want 1)
	_, err = GroupNPAScore(members, .01, counts)
	require.Error(t, err)
}
