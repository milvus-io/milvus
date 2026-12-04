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

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestSnapshotRestoresSplitResiduesWithPhysicalSegmentMapping(t *testing.T) {
	source := []string{"right", "sibling", "left"}
	targets := []string{"target2", "target0", "target1"}
	src := &datapb.SnapshotShardRouting{ShardModulus: 4, ChannelResidues: map[string]*datapb.Uint32List{"right": {Values: []uint32{2}}, "left": {Values: []uint32{0}}, "sibling": {Values: []uint32{1, 3}}}}
	m, err := snapshotChannelMapping(source, targets)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"left": "target0", "right": "target1", "sibling": "target2"}, m)
	got, err := remapSnapshotRouting(src, m, targets)
	require.NoError(t, err)
	require.Equal(t, src.ShardModulus, got.ShardModulus)
	for source, target := range m {
		require.True(t, proto.Equal(src.ChannelResidues[source], got.ChannelResidues[target]))
	}
	got.ChannelResidues["target0"].Values[0] = 3
	require.EqualValues(t, 0, src.ChannelResidues["left"].Values[0])
	_, err = snapshotChannelMapping(source, targets[:2])
	require.Error(t, err)
	for _, invalid := range []func(*datapb.SnapshotShardRouting){
		func(x *datapb.SnapshotShardRouting) { x.ShardModulus = 0 },
		func(x *datapb.SnapshotShardRouting) { delete(x.ChannelResidues, "left") },
		func(x *datapb.SnapshotShardRouting) { x.ChannelResidues["left"].Values = nil },
		func(x *datapb.SnapshotShardRouting) { x.ChannelResidues["left"].Values = []uint32{2} },
	} {
		bad := proto.CloneOf(src)
		invalid(bad)
		_, err = remapSnapshotRouting(bad, m, targets)
		require.Error(t, err)
	}
}
