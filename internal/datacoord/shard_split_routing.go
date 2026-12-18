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

package datacoord

import (
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitBaseImage(c *metacache.CollectionInfo) *etcdpb.ShardRoutingImage {
	return proto.Clone(&etcdpb.ShardRoutingImage{VirtualChannelNames: c.VChannelNames, PhysicalChannelNames: c.PChannelNames, ShardInfos: c.ShardInfos, NextVchannelIndex: c.NextVChannelIndex, ShardModulus: c.ShardModulus, PublishedShardTopology: c.PublishedShardTopology}).(*etcdpb.ShardRoutingImage)
}

func nextSplitChannelIndex(c *etcdpb.ShardRoutingImage) (uint32, error) {
	first := uint64(c.GetNextVchannelIndex())
	for _, name := range c.GetVirtualChannelNames() {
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

func newSplitTask(id, collection int64, source string, targets []string, base *etcdpb.ShardRoutingImage) (*datapb.ShardSplitTaskInfo, error) {
	if len(targets) != 2 || len(base.GetVirtualChannelNames()) != len(base.GetPhysicalChannelNames()) {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has inconsistent physical channels", id)
	}
	rt, err := routing.Compile(base.GetVirtualChannelNames(), base.GetShardInfos(), base.GetShardModulus())
	if err != nil {
		return nil, err
	}
	modulus, owners, err := rt.SplitResidues(source, [2]string{targets[0], targets[1]})
	if err != nil {
		return nil, err
	}
	t := &datapb.ShardSplitTaskInfo{TaskId: id, CollectionId: collection, SourceVchannel: source, TargetVchannels: slices.Clone(targets), NewShardModulus: modulus, TargetResidues: map[string]*datapb.Uint32List{}}
	for _, target := range targets {
		t.TargetPchannels = append(t.TargetPchannels, funcutil.ToPhysicalChannel(target))
		t.TargetResidues[target] = &datapb.Uint32List{Values: owners[target]}
	}
	if t.TargetPchannels[0] == t.TargetPchannels[1] {
		return nil, merr.WrapErrServiceNotReadyMsg("split requires distinct ready target pchannels")
	}
	return t, nil
}

func splitRoutingImage(base *etcdpb.ShardRoutingImage, t *datapb.ShardSplitTaskInfo, state datapb.ShardSplitTaskState) (*etcdpb.ShardRoutingImage, error) {
	targets := t.GetTargetVchannels()
	if len(targets) != 2 {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has no target pair", t.GetTaskId())
	}
	activate := state == datapb.ShardSplitTaskState_ShardSplitSwitching
	image := proto.Clone(base).(*etcdpb.ShardRoutingImage)
	if slices.Contains(image.GetVirtualChannelNames(), targets[0]) || slices.Contains(image.GetVirtualChannelNames(), targets[1]) {
		if !activate {
			return nil, merr.WrapErrDataIntegrityMsg("split %d target channels already present in routing image", t.GetTaskId())
		}
		if len(image.ShardInfos) != len(image.VirtualChannelNames) || image.GetShardModulus() != t.GetNewShardModulus() {
			return nil, merr.WrapErrDataIntegrityMsg("split %d routing image inconsistent before activate", t.GetTaskId())
		}
		foundTargets := 0
		for i, name := range image.VirtualChannelNames {
			info := image.ShardInfos[i]
			switch {
			case name == t.GetSourceVchannel():
				info.State = etcdpb.ShardState_ShardFenced
				if t.GetSwitchTimeTick() > 0 {
					info.SwitchTimeTick = t.GetSwitchTimeTick()
				}
			case slices.Contains(targets, name):
				info.State = etcdpb.ShardState_ShardNormal
				info.PhysicalWriteVchannel = ""
				foundTargets++
			}
		}
		if foundTargets != len(targets) {
			return nil, merr.WrapErrDataIntegrityMsg("split %d missing target shard in prepared routing image", t.GetTaskId())
		}
		if image.PublishedShardTopology == nil {
			image.PublishedShardTopology = &etcdpb.PublishedShardTopology{ReadVchannels: slices.Clone(image.VirtualChannelNames)}
		}
		if slot := slices.Index(image.PublishedShardTopology.ReadVchannels, t.GetSourceVchannel()); slot >= 0 {
			image.PublishedShardTopology.ReadVchannels = slices.Replace(image.PublishedShardTopology.ReadVchannels, slot, slot+1, targets...)
			image.PublishedShardTopology.ReadShardEpoch++
		}
		_, err := routing.Compile(image.VirtualChannelNames, image.ShardInfos, image.ShardModulus)
		return image, err
	}

	first, err := nextSplitChannelIndex(base)
	if err != nil {
		return nil, err
	}
	image.NextVchannelIndex = first + 2
	table, err := routing.Compile(image.VirtualChannelNames, image.ShardInfos, image.ShardModulus)
	if err != nil {
		return nil, err
	}
	modulus, owners, err := table.SplitResidues(t.GetSourceVchannel(), [2]string{targets[0], targets[1]})
	if err != nil {
		return nil, err
	}
	image.ShardModulus = modulus
	if image.PublishedShardTopology == nil {
		image.PublishedShardTopology = &etcdpb.PublishedShardTopology{ReadVchannels: slices.Clone(image.VirtualChannelNames)}
	}
	if len(image.ShardInfos) == 0 {
		for range image.VirtualChannelNames {
			image.ShardInfos = append(image.ShardInfos, &etcdpb.CollectionShardInfo{})
		}
	}
	var sourceTruncateTick uint64
	for i, name := range image.VirtualChannelNames {
		info := image.ShardInfos[i]
		info.Residues = owners[name]
		if name == t.GetSourceVchannel() {
			sourceTruncateTick = info.GetLastTruncateTimeTick()
			info.State = etcdpb.ShardState_ShardSplitSourcePreparing
			if activate {
				info.State = etcdpb.ShardState_ShardFenced
				if t.GetSwitchTimeTick() > 0 {
					info.SwitchTimeTick = t.GetSwitchTimeTick()
				}
			}
		}
	}
	for i, name := range targets {
		info := &etcdpb.CollectionShardInfo{
			Residues:              owners[name],
			State:                 etcdpb.ShardState_ShardSplitTargetPreparing,
			PhysicalWriteVchannel: t.GetSourceVchannel(),
			LastTruncateTimeTick:  sourceTruncateTick,
		}
		if activate {
			info.State = etcdpb.ShardState_ShardNormal
			info.PhysicalWriteVchannel = ""
		}
		image.ShardInfos = append(image.ShardInfos, info)
		image.VirtualChannelNames = append(image.VirtualChannelNames, name)
		image.PhysicalChannelNames = append(image.PhysicalChannelNames, t.GetTargetPchannels()[i])
	}
	if activate {
		read := image.PublishedShardTopology.ReadVchannels
		slot := slices.Index(read, t.GetSourceVchannel())
		if slot < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("split source missing from read topology")
		}
		image.PublishedShardTopology.ReadVchannels = slices.Replace(read, slot, slot+1, targets...)
		image.PublishedShardTopology.ReadShardEpoch++
	}
	_, err = routing.Compile(image.VirtualChannelNames, image.ShardInfos, image.ShardModulus)
	return image, err
}
