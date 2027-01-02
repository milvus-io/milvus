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

package coverage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSelect(t *testing.T) {
	files := []File{{1, 5, 50, 100}, {2, 5, 100, 200}, {3, -1, 200, 205}, {4, 5, 200, 200}, {5, 7, 0, 0}, {6, 5, 201, 210}}
	w, ok := Select(100, 200, 250, 5, -1, files)
	require.True(t, ok)
	require.Equal(t, []int64{2, 3, 4}, w.IDs)
	require.False(t, w.Contains(100))
	require.True(t, w.Contains(200))
	require.False(t, w.Contains(201))
	for _, f := range []File{{7, -1, 0, 200}, {8, 5, 200, 100}, {0, 5, 100, 200}} {
		_, ok = Select(100, 200, 250, 5, -1, append(files, f))
		require.False(t, ok)
	}
	_, ok = Select(100, 200, 199, 5, -1, files)
	require.False(t, ok)
	_, ok = Select(0, 200, 250, 5, -1, files)
	require.False(t, ok)
	w, ok = Select(200, 150, 250, 5, -1, files)
	require.True(t, ok)
	require.Empty(t, w.IDs)
}

func TestOutput(t *testing.T) {
	frozen := []uint64{100, 150}
	require.EqualValues(t, 100, Output(frozen, 0))
	require.EqualValues(t, 200, Output(frozen, 200))
	require.EqualValues(t, 100, Output(frozen, 75))
	require.Zero(t, Output([]uint64{0, 150}, 200))
	require.Zero(t, Output(nil, 200))
}
