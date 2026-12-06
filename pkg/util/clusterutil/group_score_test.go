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

func TestScoreSampleCountIncludesEveryNonemptySegment(t *testing.T) {
	for _, tc := range []struct{ rows, want int64 }{{0, 0}, {1, 1}, {100, 1}, {101, 2}, {9999, 100}} {
		k, err := VectorScoreSampleCount(tc.rows, .01)
		require.NoError(t, err)
		require.Equal(t, tc.want, k)
	}
	for _, r := range []float64{0, -1, 1.1, math.NaN()} {
		_, err := VectorScoreSampleCount(100, r)
		require.Error(t, err)
	}
}
