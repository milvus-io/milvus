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

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRowStatsSummaryBase64AndSelection(t *testing.T) {
	source := &VectorRowStats{ClusterIDs: []int32{9999, 3, 9999, 8}}
	b64, err := EncodeMCLVSummaryBase64(source.ClusterIDs)
	require.NoError(t, err)

	summary, err := DecodeMCLVSummaryBase64(b64, 4)
	require.NoError(t, err)
	require.Equal(t, []ClusterSummaryEntry{
		{ClusterID: 3, RowCount: 1},
		{ClusterID: 8, RowCount: 1},
		{ClusterID: 9999, RowCount: 2},
	}, summary)

	// Row count mismatch must fail.
	_, err = DecodeMCLVSummaryBase64(b64, 5)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Zero or MaxInt32 cluster_local_id must be rejected.
	_, err = EncodeMCLVSummaryBase64([]int32{0})
	require.Error(t, err)
	_, err = EncodeMCLVSummaryBase64([]int32{math.MaxInt32})
	require.Error(t, err)

	selected, err := source.Select([]int{3, 0, 2})
	require.NoError(t, err)
	require.Equal(t, &VectorRowStats{ClusterIDs: []int32{8, 9999, 9999}}, selected)
	selected.ClusterIDs[0] = 42
	require.Equal(t, int32(8), source.ClusterIDs[3])
	_, err = source.Select([]int{4})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
