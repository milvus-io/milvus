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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestVectorTopologyDisableBitset(t *testing.T) {
	topo, err := NewVectorTopology(
		[]int64{10, 10, 20, 30},
		[]int32{1, 2, 1, 1},
		[]int32{0, 5, 0, 0},
	)
	require.NoError(t, err)

	snap := &clusteringpb.ClusterStatsSnapshot{
		Groups: []*clusteringpb.GroupState{
			{GroupId: 10, DisableVersion: 0},
			{GroupId: 20, DisableVersion: 4},
			{GroupId: 30, DisableVersion: 0},
		},
	}
	bitset, writable := topo.BuildDisableBitset(snap)
	require.Equal(t, 2, writable)
	require.Len(t, bitset, 1)
	// Slot 1 (centroid dis=5) and Slot 2 (group 20 dis=4) masked -> bits 1 and 2 set -> 0b0110 == 6.
	require.Equal(t, byte(0b0110), bitset[0])
}
