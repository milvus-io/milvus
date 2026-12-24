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
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// WriteRoute binds the compact, logical channel indexes used by proxy message
// packing to their physical WAL addresses. It is cached with the catalog image.
type WriteRoute struct {
	Table         *ShardRoutingTable
	Channels      []string
	byName        map[string]RouteTarget
	residueCounts []uint32
}

func NewWriteRoute(table *ShardRoutingTable) *WriteRoute {
	r := &WriteRoute{
		Table:         table,
		Channels:      make([]string, len(table.targets)),
		byName:        make(map[string]RouteTarget, len(table.targets)),
		residueCounts: make([]uint32, len(table.targets)),
	}
	for i, t := range table.targets {
		r.Channels[i] = t.LogicalVChannel
		r.byName[t.LogicalVChannel] = t
	}
	for _, slot := range table.slots {
		r.residueCounts[slot-1]++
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

// TargetCount returns the number of logical writable target shards.
func (r *WriteRoute) TargetCount(legacy []string) int {
	if r == nil {
		return len(legacy)
	}
	return len(r.Channels)
}

// TargetForOffset deterministically maps a row offset to a logical target index
// in [0, TargetCount). When r != nil, mapping via uint32(offset)%ShardModulus
// preserves untouched siblings' offset sets across M -> 2M splits while grouping
// all residues owned by the same target shard into a single candidate bucket.
func (r *WriteRoute) TargetForOffset(offset int, legacyLen int) int {
	if r == nil {
		return offset % legacyLen
	}
	return int(r.Table.slots[uint32(offset)%uint32(len(r.Table.slots))] - 1)
}

// TopUpAllocationCount computes how many fresh AutoIDs to allocate for one
// stabilization round given per-target shortages, scaling each missing target by
// the inverse of its residue share ceil(short_t * M / residues_t) so skewed split
// trees (up to MaxShardModulus) neither under-allocate rare leaves nor multiply
// large-shard shortages by M.
func (r *WriteRoute) TopUpAllocationCount(shortByTarget []int) uint32 {
	if r == nil {
		var missing uint64
		for _, short := range shortByTarget {
			if short > 0 {
				missing += uint64(short)
			}
		}
		if missing == 0 {
			return 0
		}
		numTargets := uint64(len(shortByTarget))
		allocCount := missing * numTargets
		if allocCount < numTargets {
			allocCount = numTargets
		}
		if allocCount > math.MaxUint32 {
			return math.MaxUint32
		}
		return uint32(allocCount)
	}

	modulus := uint64(len(r.Table.slots))
	var allocCount uint64
	for target, short := range shortByTarget {
		if short <= 0 {
			continue
		}
		residues := uint64(r.residueCounts[target])
		need := (uint64(short)*modulus + residues - 1) / residues
		if math.MaxUint64-allocCount < need {
			return math.MaxUint32
		}
		allocCount += need
	}
	if allocCount == 0 {
		return 0
	}
	if minBatch := uint64(len(r.Channels)); allocCount < minBatch {
		allocCount = minBatch
	}
	if allocCount > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(allocCount)
}

func (r *WriteRoute) hashBuckets(ids *schemapb.IDs, legacy []string) ([]uint32, error) {
	if r == nil {
		return typeutil.HashPK2Channels(ids, legacy)
	}
	modulus := uint32(len(r.Table.slots))
	size := typeutil.GetSizeOfIDs(ids)
	buckets := make([]uint32, size)
	switch v := ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		for i, pk := range v.IntId.Data {
			h, err := typeutil.Hash32Int64(pk)
			if err != nil {
				return nil, err
			}
			buckets[i] = h % modulus
		}
	case *schemapb.IDs_StrId:
		for i, pk := range v.StrId.Data {
			h := typeutil.HashString2Uint32(pk)
			buckets[i] = h % modulus
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("missing primary key column in shard routing")
	}
	return buckets, nil
}

func (r *WriteRoute) HashIndexes(ids *schemapb.IDs, legacy []string) ([]uint32, error) {
	buckets, err := r.hashBuckets(ids, legacy)
	if err != nil || r == nil {
		return buckets, err
	}
	for i, b := range buckets {
		buckets[i] = uint32(r.Table.slots[b] - 1)
	}
	return buckets, nil
}

func (r *WriteRoute) ChannelNames(legacy []string) []string {
	if r == nil {
		return legacy
	}
	return r.Channels
}
