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
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRowStatsRoundTripAndSelection(t *testing.T) {
	source := &VectorRowStats{ClusterIDs: []int64{9999, 3, 9999, 8}, Distances: []float32{0.2, 0, 3, 2}}
	data, err := source.MarshalBinary()
	require.NoError(t, err)
	restored, err := UnmarshalVectorRowStats(data, 4)
	require.NoError(t, err)
	require.Equal(t, source, restored)
	// PK-sort and deletion can both change physical positions; cluster identity
	// follows the selected original row, not the output position or key order.
	selected, err := restored.Select([]int{3, 0, 2})
	require.NoError(t, err)
	require.Equal(t, &VectorRowStats{ClusterIDs: []int64{8, 9999, 9999}, Distances: []float32{2, 0.2, 3}}, selected)
	selected.ClusterIDs[0] = 42
	require.Equal(t, int64(8), source.ClusterIDs[3])
	_, err = restored.Select([]int{4})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRowStatsCorruption(t *testing.T) {
	source := &VectorRowStats{ClusterIDs: []int64{9}, Distances: []float32{1}}
	data, err := source.MarshalBinary()
	require.NoError(t, err)
	for cut := 0; cut < len(data); cut++ {
		_, err = UnmarshalVectorRowStats(data[:cut], 1)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	_, err = UnmarshalVectorRowStats(data, 2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	damaged := append([]byte(nil), data...)
	damaged[len(damaged)-1] ^= 1
	_, err = UnmarshalVectorRowStats(damaged, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	// Even a correctly checksummed corrupt value cannot enter the row domain.
	binary.LittleEndian.PutUint32(data[len(data)-4:], math.Float32bits(float32(math.Inf(1))))
	binary.LittleEndian.PutUint32(data[16:20], crc32.Checksum(data[20:], crc32.MakeTable(crc32.Castagnoli)))
	_, err = UnmarshalVectorRowStats(data, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
