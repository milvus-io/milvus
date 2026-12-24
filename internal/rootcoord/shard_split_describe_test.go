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

package rootcoord

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestFillSplitRoutingPreservesPublishedReadChannelsAndFullInternalShards(t *testing.T) {
	unsplit := &milvuspb.DescribeCollectionResponse{
		VirtualChannelNames:  []string{"v0"},
		PhysicalChannelNames: []string{"p0"},
		ShardsNum:            1,
	}
	fillSplitRouting(&model.Collection{VirtualChannelNames: []string{"v0"}, PhysicalChannelNames: []string{"p0"}}, unsplit)
	require.Zero(t, unsplit.GetRoutingModulus())
	require.Empty(t, unsplit.GetShardInfos())

	preparing := &model.Collection{
		CollectionID:         42,
		Name:                 "split_coll",
		Fields:               []*model.Field{{Name: "key", IsPrimaryKey: true}},
		VirtualChannelNames:  []string{"s", "u", "a", "b"},
		PhysicalChannelNames: []string{"ps", "pu", "pa", "pb"},
		ShardModulus:         4,
		ShardInfos: map[string]*model.ShardInfo{
			"s": {State: etcdpb.ShardState_ShardSplitSourcePreparing, LastTruncateTimeTick: 10},
			"u": {State: etcdpb.ShardState_ShardNormal, Residues: []uint32{3, 1}},
			"a": {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}, LastTruncateTimeTick: 10},
			"b": {State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}, LastTruncateTimeTick: 10},
		},
	}
	resp := convertModelToDesc(preparing, []string{"alias1"}, "default")
	require.Equal(t, []string{"s", "u"}, resp.GetVirtualChannelNames())
	require.Equal(t, []string{"ps", "pu"}, resp.GetPhysicalChannelNames())
	require.Equal(t, int32(2), resp.GetShardsNum())
	require.Equal(t, "hash(key)", resp.GetShardBy())
	require.Equal(t, uint64(4), resp.GetRoutingModulus())
	require.Len(t, resp.GetShardInfos(), 4)

	require.Equal(t, "s", resp.ShardInfos[0].GetVchannelName())
	require.Equal(t, schemapb.ShardState_ShardSplitting, resp.ShardInfos[0].GetState())
	require.Equal(t, uint64(10), resp.ShardInfos[0].GetLastTruncateTimeTick())
	require.Nil(t, resp.ShardInfos[0].GetHashRouting())

	require.Equal(t, "u", resp.ShardInfos[1].GetVchannelName())
	require.Equal(t, schemapb.ShardState_ShardNormal, resp.ShardInfos[1].GetState())
	require.Equal(t, []uint64{1, 3}, resp.ShardInfos[1].GetHashRouting().GetBuckets())

	require.Equal(t, "a", resp.ShardInfos[2].GetVchannelName())
	require.Equal(t, schemapb.ShardState_ShardCreating, resp.ShardInfos[2].GetState())
	require.Equal(t, []uint64{2}, resp.ShardInfos[2].GetHashRouting().GetBuckets())

	require.Equal(t, "b", resp.ShardInfos[3].GetVchannelName())
	require.Equal(t, schemapb.ShardState_ShardCreating, resp.ShardInfos[3].GetState())
	require.Equal(t, []uint64{0}, resp.ShardInfos[3].GetHashRouting().GetBuckets())

	switched := &model.Collection{
		VirtualChannelNames:  []string{"s", "u", "a", "b"},
		PhysicalChannelNames: []string{"ps", "pu", "pa", "pb"},
		ShardModulus:         4,
		ShardInfos: map[string]*model.ShardInfo{
			"s": {State: etcdpb.ShardState_ShardRetired, LastTruncateTimeTick: 10},
			"u": {Residues: []uint32{1, 3}},
			"a": {State: etcdpb.ShardState_ShardNormal, Residues: []uint32{2}},
			"b": {State: etcdpb.ShardState_ShardFenced},
		},
	}
	switchedResp := &milvuspb.DescribeCollectionResponse{}
	fillSplitRouting(switched, switchedResp)
	require.Equal(t, []string{"u", "a"}, switchedResp.GetVirtualChannelNames())
	require.Equal(t, []string{"pu", "pa"}, switchedResp.GetPhysicalChannelNames())
	require.Equal(t, schemapb.ShardState_ShardDropped, switchedResp.ShardInfos[0].GetState())
	require.Equal(t, schemapb.ShardState_ShardDropped, switchedResp.ShardInfos[3].GetState())
}
