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

package routing

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// WriteRoute binds the compact, logical channel indexes used by proxy message
// packing to their physical WAL addresses. It is cached with the catalog image.
type WriteRoute struct {
	Table    *ShardRoutingTable
	Channels []string
	byName   map[string]RouteTarget
}

func NewWriteRoute(table *ShardRoutingTable) *WriteRoute {
	r := &WriteRoute{Table: table, Channels: make([]string, len(table.targets)), byName: make(map[string]RouteTarget, len(table.targets))}
	for i, t := range table.targets {
		r.Channels[i] = t.LogicalVChannel
		r.byName[t.LogicalVChannel] = t
	}
	return r
}

// Target maps a channel returned by the packer. An unsplit collection has no
// compiled split metadata and sends each group to the named WAL directly.
func (r *WriteRoute) Target(channel string) RouteTarget {
	if r == nil {
		return RouteTarget{LogicalVChannel: channel, PhysicalWriteVChannel: channel}
	}
	return r.byName[channel]
}

func (r *WriteRoute) HashIndexes(ids *schemapb.IDs, legacy []string) ([]uint32, error) {
	if r == nil {
		return typeutil.HashPK2Channels(ids, legacy)
	}
	modulus := uint32(len(r.Table.slots))
	size := typeutil.GetSizeOfIDs(ids)
	indexes := make([]uint32, size)
	switch v := ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		for i, pk := range v.IntId.Data {
			h, err := typeutil.Hash32Int64(pk)
			if err != nil {
				return nil, err
			}
			indexes[i] = uint32(r.Table.slots[h%modulus] - 1)
		}
	case *schemapb.IDs_StrId:
		for i, pk := range v.StrId.Data {
			h := typeutil.HashString2Uint32(pk)
			indexes[i] = uint32(r.Table.slots[h%modulus] - 1)
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("missing primary key column in shard routing")
	}
	return indexes, nil
}

func (r *WriteRoute) ChannelNames(legacy []string) []string {
	if r == nil {
		return legacy
	}
	return r.Channels
}
