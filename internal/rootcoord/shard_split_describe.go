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
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

// publicSplitPlacement describes the published physical owners. During Prepare
// both children share their source's WAL and that source still serves reads.
// Only the internal snapshot exposes the child labels used for packing.
func publicSplitPlacement(coll *model.Collection, resp *milvuspb.DescribeCollectionResponse) {
	if coll.ShardModulus == 0 {
		return
	}
	channels := coll.PublishedShardTopology.GetReadVchannels()
	resp.VirtualChannelNames = slices.Clone(channels)
	resp.PhysicalChannelNames = make([]string, len(channels))
	resp.ShardsNum = int32(len(channels))
	resp.RoutingModulus = uint64(coll.ShardModulus)
	for _, f := range resp.Schema.GetFields() {
		if f.GetIsPrimaryKey() {
			resp.ShardBy = "hash(" + f.GetName() + ")"
			break
		}
	}
	byOwner := make(map[string][]uint64, len(channels))
	physical := make(map[string]string, len(coll.VirtualChannelNames))
	for i, name := range coll.VirtualChannelNames {
		physical[name] = coll.PhysicalChannelNames[i]
		info := coll.ShardInfos[name]
		owner := name
		if info.PhysicalWriteVChannel != "" {
			owner = info.PhysicalWriteVChannel
		}
		for _, r := range info.Residues {
			byOwner[owner] = append(byOwner[owner], uint64(r))
		}
	}
	for i, name := range channels {
		resp.PhysicalChannelNames[i] = physical[name]
		buckets := byOwner[name]
		slices.Sort(buckets)
		resp.ShardInfos = append(resp.ShardInfos, &schemapb.CollectionShardInfo{VchannelName: name, LastTruncateTimeTick: coll.ShardInfos[name].LastTruncateTimeTick, Routing: &schemapb.CollectionShardInfo_HashRouting{HashRouting: &schemapb.HashRouting{Buckets: buckets}}})
	}
}

func splitImage(coll *model.Collection) *messagespb.SplitRoutingImage {
	if coll.ShardModulus == 0 {
		return nil
	}
	wire := model.MarshalCollectionModel(coll)
	return &messagespb.SplitRoutingImage{ShardModulus: wire.GetShardModulus(), NextVchannelIndex: wire.GetNextVchannelIndex(), VirtualChannelNames: wire.GetVirtualChannelNames(), PhysicalChannelNames: wire.GetPhysicalChannelNames(), ShardInfos: wire.GetShardInfos(), PublishedShardTopology: wire.GetPublishedShardTopology()}
}
