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

package streaming

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

type splitChannelMapper func(string) (string, error)

func (m splitChannelMapper) channels(names []string) error {
	for i, name := range names {
		mapped, err := m(name)
		if err != nil {
			return err
		}
		names[i] = mapped
	}
	return nil
}

func (m splitChannelMapper) header(source *string, targets []string) error {
	if *source == "" || len(targets) != 2 {
		return merr.WrapErrDataIntegrityMsg("invalid replicated split channels")
	}
	mapped, err := m(*source)
	if err != nil {
		return err
	}
	*source = mapped
	return m.channels(targets)
}

// Replication translates every local address, including aliases in the route
// image. Ordinals, residues and index suffixes are cluster independent.
func (m splitChannelMapper) image(im *messagespb.SplitRoutingImage) error {
	if im == nil {
		return merr.WrapErrDataIntegrityMsg("replicated split is missing a routing image")
	}
	if len(im.GetVirtualChannelNames()) != len(im.GetPhysicalChannelNames()) {
		return merr.WrapErrDataIntegrityMsg("replicated split has misaligned channel arrays")
	}
	if err := m.channels(im.VirtualChannelNames); err != nil {
		return err
	}
	if err := m.channels(im.PhysicalChannelNames); err != nil {
		return err
	}
	if err := m.channels(im.GetPublishedShardTopology().GetReadVchannels()); err != nil {
		return err
	}
	for _, info := range im.GetShardInfos() {
		if info.GetPhysicalWriteVchannel() != "" {
			physical, err := m(info.GetPhysicalWriteVchannel())
			if err != nil {
				return err
			}
			info.PhysicalWriteVchannel = physical
		}
	}
	return nil
}

func (s replicateService) overwriteSplitMessage(source *replicateutil.MilvusCluster, msg message.ReplicateMutableMessage) error {
	m := splitChannelMapper(func(name string) (string, error) { return s.getTargetVChannel(source, name) })
	switch msg.MessageType() {
	case message.MessageTypeImport:
		imp := message.MustAsMutableImportMessageV1(msg)
		h := imp.Header()
		if routing := h.GetShardRouting(); routing != nil {
			if err := m.channels(routing.LogicalVchannels); err != nil {
				return err
			}
			if err := m.channels(routing.PhysicalVchannels); err != nil {
				return err
			}
			imp.OverwriteHeader(h)
		}
	case message.MessageTypePrepareSplit:
		split := message.MustAsMutablePrepareSplitMessageV2(msg)
		h, b := split.Header(), split.MustBody()
		if err := m.header(&h.SourceVchannel, h.TargetVchannels); err != nil {
			return err
		}
		if err := m.image(b.GetRoutingPostImage()); err != nil {
			return err
		}
		if err := m.image(b.GetBaseRoutingImage()); err != nil {
			return err
		}
		h.SealedSegmentIds = nil
		split.OverwriteHeader(h)
		split.OverwriteBody(b)
	case message.MessageTypeAbortSplit:
		split := message.MustAsMutableAbortSplitMessageV2(msg)
		h, b := split.Header(), split.MustBody()
		if err := m.header(&h.SourceVchannel, h.TargetVchannels); err != nil {
			return err
		}
		if err := m.image(b.GetRoutingRollbackImage()); err != nil {
			return err
		}
		h.SealedSegmentIds = nil
		split.OverwriteHeader(h)
		split.OverwriteBody(b)
	case message.MessageTypeFenceSplit:
		split := message.MustAsMutableFenceSplitMessageV2(msg)
		h := split.Header()
		if err := m.header(&h.SourceVchannel, h.TargetVchannels); err != nil {
			return err
		}
		h.SealedSegmentIds = nil
		split.OverwriteHeader(h)
	case message.MessageTypeActivateSplit:
		split := message.MustAsMutableActivateSplitMessageV2(msg)
		h, b := split.Header(), split.MustBody()
		if err := m.header(&h.SourceVchannel, h.TargetVchannels); err != nil {
			return err
		}
		if err := m.image(b.GetRoutingPostImage()); err != nil {
			return err
		}
		// The receiving WAL obtains its own persisted fence and allocates its
		// genesis tick after it. A primary timestamp cannot certify local history.
		h.FenceTimeTick = 0
		split.OverwriteHeader(h)
		split.OverwriteBody(b)
	}
	return nil
}
