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
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func splitBaseImage(c *metacache.CollectionInfo) *etcdpb.CollectionInfo {
	return proto.Clone(&etcdpb.CollectionInfo{VirtualChannelNames: c.VChannelNames, PhysicalChannelNames: c.PChannelNames, ShardInfos: c.ShardInfos, NextVchannelIndex: c.NextVChannelIndex, ShardModulus: c.ShardModulus, PublishedShardTopology: c.PublishedShardTopology}).(*etcdpb.CollectionInfo)
}

func splitWireImage(c *etcdpb.CollectionInfo) *messagespb.SplitRoutingImage {
	return &messagespb.SplitRoutingImage{VirtualChannelNames: c.GetVirtualChannelNames(), PhysicalChannelNames: c.GetPhysicalChannelNames(), ShardInfos: c.GetShardInfos(), NextVchannelIndex: c.GetNextVchannelIndex(), ShardModulus: c.GetShardModulus(), PublishedShardTopology: c.GetPublishedShardTopology()}
}

func baseFromSplitWire(c *messagespb.SplitRoutingImage) *etcdpb.CollectionInfo {
	return &etcdpb.CollectionInfo{VirtualChannelNames: c.GetVirtualChannelNames(), PhysicalChannelNames: c.GetPhysicalChannelNames(), ShardInfos: c.GetShardInfos(), NextVchannelIndex: c.GetNextVchannelIndex(), ShardModulus: c.GetShardModulus(), PublishedShardTopology: c.GetPublishedShardTopology()}
}

func nextSplitChannelIndex(c *etcdpb.CollectionInfo) (uint32, error) {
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

func newSplitTask(id, collection int64, source string, targets []string, base *etcdpb.CollectionInfo) (*datapb.ShardSplitTaskInfo, error) {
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
	t := &datapb.ShardSplitTaskInfo{TaskId: id, CollectionId: collection, SourceVchannel: source, TargetVchannels: slices.Clone(targets), NewShardModulus: modulus, BaseRoutingImage: base, TargetResidues: map[string]*datapb.Uint32List{}}
	for _, target := range targets {
		t.TargetPchannels = append(t.TargetPchannels, funcutil.ToPhysicalChannel(target))
		t.TargetResidues[target] = &datapb.Uint32List{Values: owners[target]}
	}
	if t.TargetPchannels[0] == t.TargetPchannels[1] {
		return nil, merr.WrapErrServiceNotReadyMsg("split requires distinct ready target pchannels")
	}
	return t, nil
}

func splitRoutingImage(t *datapb.ShardSplitTaskInfo, state datapb.ShardSplitTaskState) (*messagespb.SplitRoutingImage, error) {
	base := t.GetBaseRoutingImage()
	first, err := nextSplitChannelIndex(base)
	if err != nil {
		return nil, err
	}
	image := proto.Clone(splitWireImage(base)).(*messagespb.SplitRoutingImage)
	image.NextVchannelIndex = first + 2
	if state == datapb.ShardSplitTaskState_ShardSplitAborting {
		return image, nil
	}
	targets := t.GetTargetVchannels()
	if len(targets) != 2 {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has no target pair", t.GetTaskId())
	}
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
	activate := state == datapb.ShardSplitTaskState_ShardSplitActivating
	for i, name := range image.VirtualChannelNames {
		info := image.ShardInfos[i]
		info.Residues = owners[name]
		if name == t.GetSourceVchannel() {
			info.State = etcdpb.ShardState_ShardPreparingSplit
			if activate {
				info.State = etcdpb.ShardState_ShardFenced
				info.SplitTimeTick = t.GetFenceTimeTick()
			}
		}
	}
	for i, name := range targets {
		info := &etcdpb.CollectionShardInfo{Residues: owners[name], State: etcdpb.ShardState_ShardPreparingTarget, PhysicalWriteVchannel: t.GetSourceVchannel()}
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
