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
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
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

// PublishedReadVChannels derives the active read shard list from the collection
// channel list and shard states without storing a separate read topology copy.
// Normal shards and preparing split sources serve reads; preparing targets,
// fenced sources, and retired sources are excluded.
func PublishedReadVChannels(channels []string, infos []*etcdpb.CollectionShardInfo) []string {
	if len(infos) == 0 {
		return slices.Clone(channels)
	}
	read := make([]string, 0, len(channels))
	for i, name := range channels {
		var state etcdpb.ShardState
		if i < len(infos) && infos[i] != nil {
			state = infos[i].GetState()
		}
		if state == etcdpb.ShardState_ShardNormal || state == etcdpb.ShardState_ShardSplitSourcePreparing {
			read = append(read, name)
		}
	}
	return read
}

// ActiveDDLChannels returns every collection VChannel that still participates in
// DDL broadcasts (including quiet preparation targets and fenced sources, excluding
// retired tombstones).
func ActiveDDLChannels(channels []string, infos []*etcdpb.CollectionShardInfo) []string {
	if len(infos) == 0 {
		return slices.Clone(channels)
	}
	live := make([]string, 0, len(channels))
	for i, name := range channels {
		if i < len(infos) && infos[i].GetState() == etcdpb.ShardState_ShardRetired {
			continue
		}
		live = append(live, name)
	}
	return live
}

// FlushableVChannels returns the collection VChannels that currently accept or
// hold unflushed DML data. Quiet preparing targets carry no DMLs, fenced split
// sources may still drain residual tail segments, and retired sources are tombstones.
func FlushableVChannels(channels []string, infos []*etcdpb.CollectionShardInfo) []string {
	if len(infos) == 0 {
		return slices.Clone(channels)
	}
	flushable := make([]string, 0, len(channels))
	for i, name := range channels {
		var state etcdpb.ShardState
		if i < len(infos) {
			state = infos[i].GetState()
		}
		if state == etcdpb.ShardState_ShardNormal ||
			state == etcdpb.ShardState_ShardSplitSourcePreparing ||
			state == etcdpb.ShardState_ShardFenced {
			flushable = append(flushable, name)
		}
	}
	return flushable
}

// PublishedReadShardEpoch derives the monotonic read-topology generation as the
// count of completed split cutovers (shards in Fenced or Retired state).
func PublishedReadShardEpoch(infos []*etcdpb.CollectionShardInfo) uint64 {
	var epoch uint64
	for _, info := range infos {
		switch info.GetState() {
		case etcdpb.ShardState_ShardFenced, etcdpb.ShardState_ShardRetired:
			epoch++
		}
	}
	return epoch
}

// NextVChannelIndex derives the next unused virtual channel index from the
// collection's append-only virtual channel history.
func NextVChannelIndex(channels []string) (uint32, error) {
	var first uint64
	for _, name := range channels {
		_, _, index, err := funcutil.ParseVChannel(name)
		if err != nil {
			return 0, err
		}
		first = max(first, uint64(index)+1)
	}
	if first > math.MaxUint32-2 {
		return 0, merr.WrapErrParameterInvalidMsg("split virtual channel index exhausted")
	}
	return uint32(first), nil
}

// Compile consumes a single catalog image. Each ShardSplitTargetPreparing entry
// maps its physical writes to its preparing source via SplitSourceVchannel
// (falling back to the unique ShardSplitSourcePreparing entry when omitted by
// wire projections that do not yet carry split_source_vchannel), with child
// ordinals derived from appearance order per source.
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

	preparingSources := make(map[string]uint32)
	var uniquePreparingSource string
	for i, name := range channels {
		if name == "" {
			return nil, merr.WrapErrDataIntegrityMsg("empty virtual channel at %d", i)
		}
		if len(infos) == 0 {
			continue
		}
		if infos[i] == nil {
			return nil, merr.WrapErrDataIntegrityMsg("missing shard metadata for %s", name)
		}
		if infos[i].GetState() == etcdpb.ShardState_ShardSplitSourcePreparing {
			preparingSources[name] = 0
			uniquePreparingSource = name
		}
	}

	t := &ShardRoutingTable{
		slots: make([]uint16, modulus),
		known: make(map[string]struct{}, len(channels)),
	}
	for i, name := range channels {
		if _, duplicate := t.known[name]; duplicate {
			return nil, merr.WrapErrDataIntegrityMsg("repeated virtual channel %q", name)
		}
		t.known[name] = struct{}{}
		var info *etcdpb.CollectionShardInfo
		if len(infos) > 0 {
			info = infos[i]
		}
		state := info.GetState()
		if legacy && (state != etcdpb.ShardState_ShardNormal || len(info.GetResidues()) != 0) {
			return nil, merr.WrapErrDataIntegrityMsg("legacy channel %s has split metadata", name)
		}
		target := RouteTarget{LogicalVChannel: name, PhysicalWriteVChannel: name}
		switch state {
		case etcdpb.ShardState_ShardNormal:
		case etcdpb.ShardState_ShardSplitTargetPreparing:
			src := info.GetSplitSourceVchannel()
			if src == "" {
				if len(preparingSources) != 1 {
					return nil, merr.WrapErrDataIntegrityMsg("preparing target %s missing split_source_vchannel with %d preparing sources", name, len(preparingSources))
				}
				src = uniquePreparingSource
			}
			children, ok := preparingSources[src]
			if !ok || src == name || children >= 2 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid preparing target %s for source %q", name, src)
			}
			target.PhysicalWriteVChannel = src
			target.SplitTargetOrdinal = children
			preparingSources[src] = children + 1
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
	for src, count := range preparingSources {
		if count != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("preparing source %s has %d children", src, count)
		}
	}
	for r, n := range t.slots {
		if n == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("no write channel owns residue %d", r)
		}
	}
	return t, nil
}

// ApplyPrepare deterministically computes the post-Prepare routing state from
// the current collection routing and (source, targets). If targets were already
// registered by an earlier replay of the same Prepare, changed is false.
func ApplyPrepare(
	channels, pchannels []string,
	infos []*etcdpb.CollectionShardInfo,
	modulus uint32,
	source string,
	targets [2]string,
) ([]string, []string, []*etcdpb.CollectionShardInfo, uint32, bool, error) {
	if len(channels) != len(pchannels) {
		return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("channel counts differ: %d virtual vs %d physical", len(channels), len(pchannels))
	}
	if targets[0] == "" || targets[1] == "" || targets[0] == targets[1] || targets[0] == source || targets[1] == source {
		return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("invalid split targets %v for source %q", targets, source)
	}
	has0, has1 := slices.Contains(channels, targets[0]), slices.Contains(channels, targets[1])
	if has0 || has1 {
		if !has0 || !has1 {
			return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("partial target presence in channels for split %q -> %v", source, targets)
		}
		srcIdx := slices.Index(channels, source)
		if srcIdx < 0 || len(infos) != len(channels) || infos[srcIdx].GetState() == etcdpb.ShardState_ShardNormal {
			return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("targets %v already exist while source %q is not split", targets, source)
		}
		if _, err := Compile(channels, infos, modulus); err != nil {
			return nil, nil, nil, 0, false, err
		}
		return channels, pchannels, infos, modulus, false, nil
	}
	p0, p1 := funcutil.ToPhysicalChannel(targets[0]), funcutil.ToPhysicalChannel(targets[1])
	if p0 == "" || p1 == "" || p0 == p1 {
		return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("split requires distinct target physical channels, got %q and %q", p0, p1)
	}
	if slices.Contains(pchannels, p0) || slices.Contains(pchannels, p1) {
		return nil, nil, nil, 0, false, merr.WrapErrDataIntegrityMsg("split target physical channels %q, %q must be disjoint from existing channels %v", p0, p1, pchannels)
	}
	table, err := Compile(channels, infos, modulus)
	if err != nil {
		return nil, nil, nil, 0, false, err
	}
	newModulus, owners, err := table.SplitResidues(source, targets)
	if err != nil {
		return nil, nil, nil, 0, false, err
	}
	nextChannels := append(slices.Clone(channels), targets[0], targets[1])
	nextPChannels := append(slices.Clone(pchannels), p0, p1)
	nextInfos := make([]*etcdpb.CollectionShardInfo, len(channels), len(channels)+2)
	var sourceTruncateTick uint64
	for i, name := range channels {
		var prev *etcdpb.CollectionShardInfo
		if i < len(infos) && infos[i] != nil {
			prev = infos[i]
		}
		next := &etcdpb.CollectionShardInfo{
			LastTruncateTimeTick: prev.GetLastTruncateTimeTick(),
			State:                prev.GetState(),
			Residues:             slices.Clone(owners[name]),
			SplitSourceVchannel:  prev.GetSplitSourceVchannel(),
		}
		if name == source {
			sourceTruncateTick = prev.GetLastTruncateTimeTick()
			next.State = etcdpb.ShardState_ShardSplitSourcePreparing
			next.Residues = nil
			next.SplitSourceVchannel = ""
		}
		nextInfos[i] = next
	}
	for _, target := range targets {
		nextInfos = append(nextInfos, &etcdpb.CollectionShardInfo{
			LastTruncateTimeTick: sourceTruncateTick,
			State:                etcdpb.ShardState_ShardSplitTargetPreparing,
			Residues:             slices.Clone(owners[target]),
			SplitSourceVchannel:  source,
		})
	}
	if _, err := Compile(nextChannels, nextInfos, newModulus); err != nil {
		return nil, nil, nil, 0, false, err
	}
	return nextChannels, nextPChannels, nextInfos, newModulus, true, nil
}

// ApplySwitch deterministically transitions a prepared split (source:
// SplitSourcePreparing -> Fenced; targets: SplitTargetPreparing -> Normal).
// If the switch was already applied (source is Fenced or Retired), changed is false.
func ApplySwitch(
	channels []string,
	infos []*etcdpb.CollectionShardInfo,
	modulus uint32,
	source string,
	targets [2]string,
) ([]*etcdpb.CollectionShardInfo, bool, error) {
	if len(channels) == 0 || len(infos) != len(channels) || modulus == 0 {
		return nil, false, merr.WrapErrDataIntegrityMsg("cannot switch uninitialized shard routing for %q", source)
	}
	if targets[0] == "" || targets[1] == "" || targets[0] == targets[1] || targets[0] == source || targets[1] == source {
		return nil, false, merr.WrapErrDataIntegrityMsg("invalid switch targets %v for source %q", targets, source)
	}
	srcIdx := slices.Index(channels, source)
	idx0 := slices.Index(channels, targets[0])
	idx1 := slices.Index(channels, targets[1])
	if srcIdx < 0 || idx0 < 0 || idx1 < 0 || idx0 >= idx1 {
		return nil, false, merr.WrapErrDataIntegrityMsg("missing or misordered channels for switch %q -> %v", source, targets)
	}
	srcState := infos[srcIdx].GetState()
	if srcState == etcdpb.ShardState_ShardFenced || srcState == etcdpb.ShardState_ShardRetired {
		if infos[idx0].GetState() == etcdpb.ShardState_ShardSplitTargetPreparing || infos[idx1].GetState() == etcdpb.ShardState_ShardSplitTargetPreparing {
			return nil, false, merr.WrapErrDataIntegrityMsg("inconsistent switched target states for %q -> %v", source, targets)
		}
		if _, err := Compile(channels, infos, modulus); err != nil {
			return nil, false, err
		}
		return infos, false, nil
	}
	if srcState != etcdpb.ShardState_ShardSplitSourcePreparing ||
		infos[idx0].GetState() != etcdpb.ShardState_ShardSplitTargetPreparing ||
		infos[idx1].GetState() != etcdpb.ShardState_ShardSplitTargetPreparing {
		return nil, false, merr.WrapErrDataIntegrityMsg("switch requires prepared source and targets for %q -> %v", source, targets)
	}
	nextInfos := make([]*etcdpb.CollectionShardInfo, len(infos))
	for i, info := range infos {
		nextInfos[i] = &etcdpb.CollectionShardInfo{
			LastTruncateTimeTick: info.GetLastTruncateTimeTick(),
			State:                info.GetState(),
			Residues:             slices.Clone(info.GetResidues()),
			SplitSourceVchannel:  info.GetSplitSourceVchannel(),
		}
	}
	nextInfos[srcIdx].State = etcdpb.ShardState_ShardFenced
	nextInfos[idx0].State = etcdpb.ShardState_ShardNormal
	nextInfos[idx0].SplitSourceVchannel = ""
	nextInfos[idx1].State = etcdpb.ShardState_ShardNormal
	nextInfos[idx1].SplitSourceVchannel = ""
	if _, err := Compile(channels, nextInfos, modulus); err != nil {
		return nil, false, err
	}
	return nextInfos, true, nil
}

func (t *ShardRoutingTable) LocateByHash(hash uint32) RouteTarget {
	return t.targets[t.slots[hash%uint32(len(t.slots))]-1]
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
