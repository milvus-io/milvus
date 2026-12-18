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
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const MaxShardModulus = 32768

// RouteTarget identifies both ends of a physical WAL append. During prepare
// the two children have different ordinals but share their parent's WAL.
type RouteTarget struct {
	LogicalVChannel       string
	PhysicalWriteVChannel string
	SplitTargetOrdinal    uint32
}

func (t RouteTarget) Preparing() bool { return t.LogicalVChannel != t.PhysicalWriteVChannel }

// ShardRoutingTable is immutable after compilation. The slot table stores
// index+1; zero always identifies an unassigned residue.
type ShardRoutingTable struct {
	targets []RouteTarget
	slots   []uint16
	known   map[string]struct{}
}

// Compile consumes a single catalog image. Preparing children are appended in
// the PrepareShardSplit target order, which also defines the WAL ordinal.
func Compile(channels []string, infos []*etcdpb.CollectionShardInfo, modulus uint32) (*ShardRoutingTable, error) {
	if len(channels) == 0 || (len(infos) != len(channels) && (len(infos) != 0 || modulus != 0)) {
		return nil, merr.WrapErrDataIntegrityMsg("channel list and shard metadata are inconsistent: %d channels, %d entries", len(channels), len(infos))
	}
	legacy := modulus == 0
	if legacy {
		if len(channels) > MaxShardModulus {
			return nil, merr.WrapErrDataIntegrityMsg("legacy channel count %d exceeds routing capacity", len(channels))
		}
		modulus = uint32(len(channels))
	}
	if modulus > MaxShardModulus {
		return nil, merr.WrapErrDataIntegrityMsg("invalid shard modulus %d", modulus)
	}
	t := &ShardRoutingTable{
		slots: make([]uint16, modulus),
		known: make(map[string]struct{}, len(channels)),
	}
	states := make(map[string]etcdpb.ShardState, len(channels))
	children := make(map[string]uint32)
	for i, name := range channels {
		if _, duplicate := states[name]; name == "" || duplicate {
			return nil, merr.WrapErrDataIntegrityMsg("invalid or repeated virtual channel %q", name)
		}
		t.known[name] = struct{}{}
		var info *etcdpb.CollectionShardInfo
		if len(infos) > 0 {
			info = infos[i]
			if info == nil {
				return nil, merr.WrapErrDataIntegrityMsg("missing shard metadata for %s", name)
			}
		}
		state := info.GetState()
		states[name] = state
		if legacy && (state != etcdpb.ShardState_ShardNormal || len(info.GetResidues()) != 0) {
			return nil, merr.WrapErrDataIntegrityMsg("legacy channel %s has split metadata", name)
		}
		target := RouteTarget{LogicalVChannel: name, PhysicalWriteVChannel: name}
		physical := info.GetPhysicalWriteVchannel()
		if state != etcdpb.ShardState_ShardSplitTargetPreparing && physical != "" {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected write channel on %s", name)
		}
		switch state {
		case etcdpb.ShardState_ShardNormal:
		case etcdpb.ShardState_ShardSplitTargetPreparing:
			if physical == "" || physical == name || children[physical] >= 2 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid preparing target %s for %s", name, physical)
			}
			target.PhysicalWriteVChannel = physical
			target.SplitTargetOrdinal = children[physical]
			children[physical]++
		case etcdpb.ShardState_ShardSplitSourcePreparing, etcdpb.ShardState_ShardFenced, etcdpb.ShardState_ShardRetired:
			if len(info.GetResidues()) != 0 {
				return nil, merr.WrapErrDataIntegrityMsg("inactive write channel %s owns residues", name)
			}
			continue
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unknown shard state %d for %s", state, name)
		}
		t.targets = append(t.targets, target)
		slotIndex := uint16(len(t.targets))
		if legacy {
			t.slots[i] = slotIndex
			continue
		}
		if len(info.GetResidues()) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("routable channel %s has no residues", name)
		}
		for _, r := range info.GetResidues() {
			if r >= modulus || t.slots[r] != 0 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid or overlapping residue %d on %s", r, name)
			}
			t.slots[r] = slotIndex
		}
	}
	for source, n := range children {
		if states[source] != etcdpb.ShardState_ShardSplitSourcePreparing || n != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid preparing children for %s", source)
		}
	}
	for name, state := range states {
		if state == etcdpb.ShardState_ShardSplitSourcePreparing && children[name] != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("preparing source %s has no pair of children", name)
		}
	}
	for r, n := range t.slots {
		if n == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("no write channel owns residue %d", r)
		}
	}
	return t, nil
}

func (t *ShardRoutingTable) LocateByHash(hash uint32) RouteTarget {
	return t.targets[t.slots[hash%uint32(len(t.slots))]-1]
}

// LocateByRawOffset keeps idempotent AutoID requests on the same sibling even
// if a split doubles the modulus. AutoID candidate selection hashes the real PK.
func (t *ShardRoutingTable) LocateByRawOffset(offset uint64) RouteTarget {
	return t.targets[t.slots[offset%uint64(len(t.slots))]-1]
}

// SplitResidues returns the complete next residue image in ascending order.
func (t *ShardRoutingTable) SplitResidues(source string, children [2]string) (uint32, map[string][]uint32, error) {
	if children[0] == "" || children[1] == "" || children[0] == children[1] {
		return 0, nil, merr.WrapErrServiceInternalMsg("split requires two distinct child names")
	}
	for _, target := range t.targets {
		if target.Preparing() {
			return 0, nil, merr.WrapErrServiceInternalMsg("collection already has a preparing shard split on %q", target.PhysicalWriteVChannel)
		}
	}
	assignments := make(map[string][]uint32, len(t.targets)+1)
	for r, slot := range t.slots {
		owner := t.targets[slot-1].LogicalVChannel
		assignments[owner] = append(assignments[owner], uint32(r))
	}
	owned := assignments[source]
	_, reused0 := t.known[children[0]]
	_, reused1 := t.known[children[1]]
	if len(owned) == 0 || reused0 || reused1 {
		return 0, nil, merr.WrapErrServiceInternalMsg("invalid split of %q into %q", source, children)
	}
	modulus := uint32(len(t.slots))
	if len(owned) == 1 {
		if modulus > MaxShardModulus/2 {
			return 0, nil, merr.Wrap(merr.ErrServiceResourceInsufficient, "shard modulus cannot be doubled")
		}
		for owner, slots := range assignments {
			for _, r := range slots {
				assignments[owner] = append(assignments[owner], r+modulus)
			}
		}
		modulus *= 2
		owned = assignments[source]
	}
	delete(assignments, source)
	half := len(owned) / 2
	assignments[children[0]] = owned[:half:half]
	assignments[children[1]] = owned[half:]
	return modulus, assignments, nil
}

// SplitTargets is the worker's partial routing image. Residues for another
// source shard are deliberately vacant and must never be assigned an output.
type SplitTargets struct{ slots []uint8 }

func CompileSplitTargets(modulus uint32, first, second []uint32) (*SplitTargets, error) {
	if modulus == 0 || modulus > MaxShardModulus || len(first) == 0 || len(second) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid two-target split for modulus %d", modulus)
	}
	t := &SplitTargets{slots: make([]uint8, modulus)}
	for ordinal, residues := range [2][]uint32{first, second} {
		for _, r := range residues {
			if r >= modulus || t.slots[r] != 0 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid or overlapping split residue %d", r)
			}
			t.slots[r] = uint8(ordinal + 1)
		}
	}
	return t, nil
}

func (t *SplitTargets) LocateByHash(hash uint32) (uint32, bool) {
	slot := t.slots[hash%uint32(len(t.slots))]
	if slot == 0 {
		return 0, false
	}
	return uint32(slot - 1), true
}
