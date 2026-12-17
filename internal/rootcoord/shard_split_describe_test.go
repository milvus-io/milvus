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

func TestDescribePreparingSplitPhysicalAndLogicalOwners(t *testing.T) {
	c := &model.Collection{VirtualChannelNames: []string{"s", "u", "a", "b"}, PhysicalChannelNames: []string{"ps", "pu", "pa", "pb"}, ShardModulus: 4, NextVChannelIndex: 4, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadShardEpoch: 1, ReadVchannels: []string{"s", "u"}}, ShardInfos: map[string]*model.ShardInfo{
		"s": {State: etcdpb.ShardState_ShardSplitSourcePreparing, LastTruncateTimeTick: 10}, "u": {Residues: []uint32{1, 3}}, "a": {State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVChannel: "s", Residues: []uint32{2}}, "b": {State: etcdpb.ShardState_ShardSplitTargetPreparing, PhysicalWriteVChannel: "s", Residues: []uint32{0}},
	}}
	result := &milvuspb.DescribeCollectionResponse{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{Name: "key", IsPrimaryKey: true}}}}
	publicSplitPlacement(c, result)
	require.Equal(t, []string{"s", "u"}, result.VirtualChannelNames)
	require.Equal(t, []string{"ps", "pu"}, result.PhysicalChannelNames)
	require.Equal(t, "hash(key)", result.ShardBy)
	require.Equal(t, uint64(4), result.RoutingModulus)
	require.Equal(t, []uint64{0, 2}, result.ShardInfos[0].GetHashRouting().Buckets)
	require.Equal(t, uint64(10), result.ShardInfos[0].LastTruncateTimeTick)
	require.Equal(t, []uint64{1, 3}, result.ShardInfos[1].GetHashRouting().Buckets)
	image := splitImage(c)
	require.Equal(t, c.VirtualChannelNames, image.VirtualChannelNames)
	require.Equal(t, "s", image.ShardInfos[2].GetPhysicalWriteVchannel())
	require.Equal(t, c.PublishedShardTopology.GetReadVchannels(), image.GetPublishedShardTopology().GetReadVchannels())
	require.Nil(t, splitImage(&model.Collection{}))
}
