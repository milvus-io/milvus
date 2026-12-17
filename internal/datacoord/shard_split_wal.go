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
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *Server) broadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
	if err != nil {
		return err
	}
	defer bc.Close()
	current, err := s.meta.ActiveShardSplit(ctx, t.GetCollectionId())
	if err != nil || !proto.Equal(current, t) {
		return err
	}
	coll, id, src, targets := t.GetCollectionId(), t.GetTaskId(), t.GetSourceVchannel(), t.GetTargetVchannels()
	c, err := s.meta.GetCollectionOrNotFound(coll)
	if err != nil {
		return err
	}
	currentImage := splitBaseImage(c)
	image, err := splitRoutingImage(currentImage, t, t.GetState())
	if err != nil {
		return err
	}
	channels := append([]string{src}, targets...)
	var msg message.BroadcastMutableMessage
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		msg = message.NewPrepareShardSplitMessageBuilderV2().WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.PrepareShardSplitMessageBody{Schema: c.Schema, PartitionIds: c.Partitions, RoutingPostImage: image, BaseRoutingImage: currentImage, ReplicateTopologyVersion: t.GetReplicateTopologyVersion()}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	case datapb.ShardSplitTaskState_ShardSplitSwitching:
		// Broadcaster delivers Stage 1 to source S first to produce T_switch,
		// then propagates SwitchTimeTick and _btt to targets and control.
		msg = message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.SwitchShardSplitMessageBody{RoutingPostImage: image}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	default:
		return merr.WrapErrDataIntegrityMsg("unexpected broadcast state %s", t.GetState())
	}
	_, err = bc.Broadcast(ctx, msg)
	return err
}

var splitWALAppendCooldownInterval = 5 * time.Second

type splitWALAppendKey struct {
	taskID int64
	kind   string
}

func (s *Server) splitWALAppendCoolingDown(taskID int64, kind string) bool {
	if splitWALAppendCooldownInterval <= 0 {
		return false
	}
	v, ok := s.splitWALAppendCooldown.Load(splitWALAppendKey{taskID: taskID, kind: kind})
	if !ok {
		return false
	}
	return time.Since(v.(time.Time)) < splitWALAppendCooldownInterval
}

func (s *Server) recordSplitWALAppend(taskID int64, kind string) {
	s.splitWALAppendCooldown.Store(splitWALAppendKey{taskID: taskID, kind: kind}, time.Now())
}

func (s *Server) clearSplitWALAppend(taskID int64, kind string) {
	s.splitWALAppendCooldown.Delete(splitWALAppendKey{taskID: taskID, kind: kind})
}

func (s *Server) retireSplitSource(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	src := t.GetSourceVchannel()
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(src), src)
	if err != nil {
		return err
	}
	if base.GetSplit().GetSplitTaskId() == t.GetTaskId() && base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED {
		s.clearSplitWALAppend(t.GetTaskId(), "retire")
		if err := s.splitRetirePublisher(ctx, t); err != nil {
			return err
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitDone)
	}
	if s.splitWALAppendCoolingDown(t.GetTaskId(), "retire") {
		return nil
	}
	_, err = streaming.WAL().RawAppend(ctx, message.NewRetireSplitSourceMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.RetireSplitSourceMessageHeader{CollectionId: t.GetCollectionId(), SourceVchannel: src, SplitTaskId: t.GetTaskId()}).WithBody(&message.RetireSplitSourceMessageBody{}).MustBuildMutable())
	if err == nil {
		s.recordSplitWALAppend(t.GetTaskId(), "retire")
	}
	return err
}

type splitControl[H, B any] interface {
	Header() H
	Body(context.Context) (B, error)
}

func (s *Server) ObserveShardSplitAck(ctx context.Context, msg message.BasicMessage, tick uint64) error {
	switch msg := msg.(type) {
	case splitControl[*message.PrepareShardSplitMessageHeader, *message.PrepareShardSplitMessageBody]:
		h := msg.Header()
		t, err := s.meta.ActiveShardSplit(ctx, h.GetCollectionId())
		if err != nil {
			return err
		}
		if t == nil {
			// Replayed old broadcasts may arrive after terminal task cleanup.
			all, err := s.meta.ListShardSplitTasks(ctx)
			if err != nil {
				return err
			}
			for _, old := range all {
				if old.GetTaskId() == h.GetSplitTaskId() && splitTerminal(old.GetState()) {
					return nil
				}
			}
			b, err := msg.Body(ctx)
			if err != nil {
				return err
			}
			n, err := newSplitTask(h.GetSplitTaskId(), h.GetCollectionId(), h.GetSourceVchannel(), h.GetTargetVchannels(), b.GetBaseRoutingImage())
			if err != nil {
				return err
			}
			want, err := splitRoutingImage(b.GetBaseRoutingImage(), n, datapb.ShardSplitTaskState_ShardSplitPreparing)
			if err != nil {
				return err
			}
			if !proto.Equal(want, b.GetRoutingPostImage()) {
				return merr.WrapErrDataIntegrityMsg("prepare split routing image mismatch for task %d", n.TaskId)
			}
			n.State = datapb.ShardSplitTaskState_ShardSplitCompacting
			n.PrepareTimeTick = tick
			n.ReplicateTopologyVersion = b.GetReplicateTopologyVersion()
			_, revision, err := ddl.GetReplicationTopology(ctx)
			if err != nil {
				return err
			}
			n.LocalReplicationRevision = revision
			return s.meta.SaveShardSplitTask(ctx, nil, n)
		}
		if t.GetTaskId() != h.GetSplitTaskId() || t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing || t.GetCollectionDropping() {
			return nil
		}
		n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
		n.State = datapb.ShardSplitTaskState_ShardSplitCompacting
		n.PrepareTimeTick = tick
		return s.meta.SaveShardSplitTask(ctx, t, n)
	case splitControl[*message.SwitchShardSplitMessageHeader, *message.SwitchShardSplitMessageBody]:
		h := msg.Header()
		t, err := s.meta.ActiveShardSplit(ctx, h.GetCollectionId())
		if err != nil || t == nil || t.GetTaskId() != h.GetSplitTaskId() || t.GetCollectionDropping() {
			return err
		}
		if t.GetState() >= datapb.ShardSplitTaskState_ShardSplitDraining {
			return nil
		}
		// Resolve the cluster-local T_switch. Prefer source S's persisted
		// VChannelMeta.Split.SwitchTimeTick (authoritative on both primary and
		// CDC secondary), falling back to header.SwitchTimeTick.
		switchTick := h.GetSwitchTimeTick()
		if s.meta.StreamingNodeCatalog != nil {
			src := t.GetSourceVchannel()
			if base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(src), src); err == nil {
				if local := base.GetSplit(); local.GetSplitTaskId() == t.GetTaskId() && local.GetSwitchTimeTick() != 0 {
					switchTick = local.GetSwitchTimeTick()
				}
			}
		}
		if switchTick == 0 {
			return merr.WrapErrServiceNotReadyMsg("local switch timetick unavailable for split %d", t.GetTaskId())
		}
		if tick <= switchTick {
			return merr.WrapErrDataIntegrityMsg("target genesis %d does not exceed local switch %d", tick, switchTick)
		}
		return s.meta.SwitchShardSplitView(ctx, t, switchTick, tick)
	default:
		return merr.WrapErrDataIntegrityMsg("unsupported shard split acknowledgement %s", msg.MessageType())
	}
}
