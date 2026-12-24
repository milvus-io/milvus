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
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

// fillSplitRouting projects published read shards onto VirtualChannelNames /
// PhysicalChannelNames / ShardsNum while preserving the complete per-shard
// routing table in RoutingModulus and ShardInfos for internal Proxy decoding.
// Proxy's public DescribeCollection constructs user responses explicitly without
// copying RoutingModulus, ShardBy, or ShardInfos.
func fillSplitRouting(coll *model.Collection, resp *milvuspb.DescribeCollectionResponse) {
	if coll.ShardModulus == 0 {
		return
	}
	wire := model.MarshalCollectionModel(coll)
	channels := routing.PublishedReadVChannels(wire.GetVirtualChannelNames(), wire.GetShardInfos())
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

	physical := make(map[string]string, len(coll.VirtualChannelNames))
	for i, name := range coll.VirtualChannelNames {
		if i < len(coll.PhysicalChannelNames) {
			physical[name] = coll.PhysicalChannelNames[i]
		}
	}
	for i, name := range channels {
		resp.PhysicalChannelNames[i] = physical[name]
	}

	resp.ShardInfos = make([]*schemapb.CollectionShardInfo, 0, len(coll.VirtualChannelNames))
	for _, name := range coll.VirtualChannelNames {
		info := coll.ShardInfos[name]
		state := schemapb.ShardState_ShardNormal
		var lastTruncate uint64
		var hashRouting *schemapb.CollectionShardInfo_HashRouting
		if info != nil {
			lastTruncate = info.LastTruncateTimeTick
			switch info.State {
			case etcdpb.ShardState_ShardNormal:
				state = schemapb.ShardState_ShardNormal
			case etcdpb.ShardState_ShardSplitSourcePreparing:
				state = schemapb.ShardState_ShardSplitting
			case etcdpb.ShardState_ShardSplitTargetPreparing:
				state = schemapb.ShardState_ShardCreating
			case etcdpb.ShardState_ShardFenced, etcdpb.ShardState_ShardRetired:
				state = schemapb.ShardState_ShardDropped
			}
			if len(info.Residues) > 0 {
				buckets := make([]uint64, len(info.Residues))
				for i, r := range info.Residues {
					buckets[i] = uint64(r)
				}
				slices.Sort(buckets)
				hashRouting = &schemapb.CollectionShardInfo_HashRouting{
					HashRouting: &schemapb.HashRouting{Buckets: buckets},
				}
			}
		}
		shard := &schemapb.CollectionShardInfo{
			VchannelName:         name,
			LastTruncateTimeTick: lastTruncate,
			State:                state,
		}
		if hashRouting != nil {
			shard.Routing = hashRouting
		}
		resp.ShardInfos = append(resp.ShardInfos, shard)
	}
}
