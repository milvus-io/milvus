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
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *Server) dropUnbroadcastPreparingTask(ctx context.Context, t *datapb.ShardSplitTaskInfo, reason string, cause error) error {
	dropped, err := s.meta.TryDropUnbroadcastShardSplit(ctx, t)
	if err != nil {
		return err
	}
	s.clearSplitPrewarmVersion(t.GetTaskId())
	if dropped {
		s.splitMetrics.recordTaskDropped(t.GetTaskId())
	}
	s.updateShardSplitActiveMetrics()
	fields := []mlog.Field{
		mlog.FieldCollectionID(t.GetCollectionId()),
		mlog.FieldTaskID(t.GetTaskId()),
		mlog.String("reason", reason),
	}
	if cause != nil {
		fields = append(fields, mlog.Err(cause))
	}
	mlog.Warn(ctx, "dropping unbroadcast shard split task on permanent pre-broadcast error", fields...)
	return nil
}

func (s *Server) broadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
	if err != nil {
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing && errors.Is(err, merr.ErrCollectionNotFound) {
			if current, curErr := s.meta.ActiveShardSplit(ctx, t.GetCollectionId()); curErr == nil && proto.Equal(current, t) {
				return s.dropUnbroadcastPreparingTask(ctx, t, "collection not found before broadcast lock", err)
			}
		}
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
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing && errors.Is(err, merr.ErrCollectionNotFound) {
			return s.dropUnbroadcastPreparingTask(ctx, t, "collection not found", err)
		}
		return err
	}
	if t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing && !c.IsCreated() {
		return s.dropUnbroadcastPreparingTask(ctx, t, "collection is not created", nil)
	}
	unbroadcastTargets := len(targets) != 2 || (!slices.Contains(c.VChannelNames, targets[0]) && !slices.Contains(c.VChannelNames, targets[1]))
	currentImage := splitBaseImage(c)
	if _, err := splitRoutingImage(currentImage, t, t.GetState()); err != nil {
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing && unbroadcastTargets {
			return s.dropUnbroadcastPreparingTask(ctx, t, "invalid split routing image", err)
		}
		return err
	}
	channels := append([]string{src}, targets...)
	var msg message.BroadcastMutableMessage
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		if unbroadcastTargets && !splitCollectionEligible(c) {
			return s.dropUnbroadcastPreparingTask(ctx, t, "collection became ineligible before prepare broadcast", nil)
		}
		hasPKIndex, err := s.collectionHasPKIndex(ctx, coll)
		if err != nil {
			return err
		}
		if hasPKIndex {
			if unbroadcastTargets {
				return s.dropUnbroadcastPreparingTask(ctx, t, "collection acquired primary key index before prepare broadcast", nil)
			}
			return merr.WrapErrParameterInvalidMsg("collection %d has a primary key index and is ineligible for online shard split", coll)
		}
		msg = message.NewPrepareShardSplitMessageBuilderV2().WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.PrepareShardSplitMessageBody{Schema: c.Schema, PartitionIds: c.Partitions}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	case datapb.ShardSplitTaskState_ShardSplitSwitching:
		// Broadcaster delivers Stage 1 to source S first to produce T_switch,
		// then propagates SwitchTimeTick and _btt to targets and control.
		msg = message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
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
		s.clearSplitDeferredLog(t.GetCollectionId())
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
	replicated := msg.ReplicateHeader() != nil
	switch msg := msg.(type) {
	case splitControl[*message.PrepareShardSplitMessageHeader, *message.PrepareShardSplitMessageBody]:
		h := msg.Header()
		t, err := s.meta.ActiveShardSplit(ctx, h.GetCollectionId())
		if err != nil {
			return err
		}
		if t == nil {
			// Verify the collection is still live (not dropped or dropping) so
			// late/replayed PrepareShardSplit cannot resurrect a split task.
			c, err := s.meta.GetCollectionOrNotFound(h.GetCollectionId())
			if err != nil {
				if errors.Is(err, merr.ErrCollectionNotFound) {
					return nil
				}
				return err
			}
			if c.State != etcdpb.CollectionState_CollectionCreated {
				return nil
			}
			// Replayed old broadcasts may arrive after terminal task cleanup.
			old, err := s.meta.GetShardSplitTask(ctx, h.GetCollectionId(), h.GetSplitTaskId())
			if err != nil {
				return err
			}
			if old != nil && splitTerminal(old.GetState()) {
				return nil
			}
			targets := h.GetTargetVchannels()
			if len(targets) != 2 || funcutil.ToPhysicalChannel(targets[0]) == funcutil.ToPhysicalChannel(targets[1]) {
				return merr.WrapErrDataIntegrityMsg("prepare split %d has invalid target channels", h.GetSplitTaskId())
			}
			n := &datapb.ShardSplitTaskInfo{
				TaskId:          h.GetSplitTaskId(),
				CollectionId:    h.GetCollectionId(),
				SourceVchannel:  h.GetSourceVchannel(),
				TargetVchannels: slices.Clone(targets),
				State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
			}
			changed, err := s.meta.TrySaveShardSplitTask(ctx, nil, n)
			if err != nil {
				return err
			}
			s.clearSplitPrewarmVersion(n.GetTaskId())
			if changed {
				s.splitMetrics.recordTaskStarted(n.GetTaskId(), n.GetState())
			}
			s.updateShardSplitActiveMetrics()
			s.wakeSplitLoop()
			return nil
		}
		if t.GetCollectionDropping() {
			return nil
		}
		// If a prior primary created a local un-broadcast Planning/Preparing task
		// before SwitchOver and the new primary committed a PrepareShardSplit with
		// a new TaskId, supersede the orphaned local task instead of wedging.
		if t.GetTaskId() != h.GetSplitTaskId() {
			if t.GetState() != datapb.ShardSplitTaskState_ShardSplitPlanning && t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
				return nil
			}
			targets := h.GetTargetVchannels()
			if len(targets) != 2 || funcutil.ToPhysicalChannel(targets[0]) == funcutil.ToPhysicalChannel(targets[1]) {
				return merr.WrapErrDataIntegrityMsg("prepare split %d has invalid target channels", h.GetSplitTaskId())
			}
			dropped, err := s.meta.TryDropUnbroadcastShardSplit(ctx, t)
			if err != nil {
				return err
			}
			s.clearSplitPrewarmVersion(t.GetTaskId())
			if dropped {
				s.splitMetrics.recordTaskDropped(t.GetTaskId())
			}
			n := &datapb.ShardSplitTaskInfo{
				TaskId:          h.GetSplitTaskId(),
				CollectionId:    h.GetCollectionId(),
				SourceVchannel:  h.GetSourceVchannel(),
				TargetVchannels: slices.Clone(targets),
				State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
			}
			changed, err := s.meta.TrySaveShardSplitTask(ctx, nil, n)
			if err != nil {
				return err
			}
			s.clearSplitPrewarmVersion(n.GetTaskId())
			if changed {
				s.splitMetrics.recordTaskStarted(n.GetTaskId(), n.GetState())
			}
			s.updateShardSplitActiveMetrics()
			s.wakeSplitLoop()
			return nil
		}
		if t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
			return nil
		}
		n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
		n.State = datapb.ShardSplitTaskState_ShardSplitCompacting
		changed, err := s.meta.TrySaveShardSplitTask(ctx, t, n)
		if err != nil {
			return err
		}
		s.clearSplitPrewarmVersion(t.GetTaskId())
		if changed {
			s.splitMetrics.recordStateTransition(t.GetTaskId(), t.GetState(), n.GetState())
		}
		s.updateShardSplitActiveMetrics()
		s.wakeSplitLoop()
		return nil
	case splitControl[*message.SwitchShardSplitMessageHeader, *message.SwitchShardSplitMessageBody]:
		h := msg.Header()
		t, err := s.meta.ActiveShardSplit(ctx, h.GetCollectionId())
		if err != nil || t == nil || t.GetTaskId() != h.GetSplitTaskId() || t.GetCollectionDropping() {
			return err
		}
		if t.GetState() > datapb.ShardSplitTaskState_ShardSplitDraining {
			return nil
		}
		if t.GetState() == datapb.ShardSplitTaskState_ShardSplitDraining {
			switched, err := s.meta.ShardSplitViewSwitched(ctx, t)
			if err != nil || switched {
				return err
			}
		}
		// Resolve the cluster-local T_switch. Propagate catalog errors instead of
		// swallowing them, and on replicated messages strictly require the local
		// persisted SwitchTimeTick (never falling back to the primary's header tick).
		switchTick, err := s.ResolveShardSplitSwitchTimeTick(ctx, t.GetTaskId(), t.GetSourceVchannel())
		if err != nil {
			return err
		}
		if switchTick == 0 && !replicated {
			switchTick = h.GetSwitchTimeTick()
		}
		if switchTick == 0 {
			return merr.WrapErrServiceNotReadyMsg("local switch timetick unavailable for split %d", t.GetTaskId())
		}
		if tick <= switchTick {
			return merr.WrapErrDataIntegrityMsg("target genesis %d does not exceed local switch %d", tick, switchTick)
		}
		changed, err := s.meta.TrySwitchShardSplitView(ctx, t, switchTick, tick)
		if err != nil {
			return err
		}
		s.clearSplitPrewarmVersion(t.GetTaskId())
		if changed {
			s.splitMetrics.recordTaskWriteSwitchWindow(t.GetTaskId(), switchTick, tick)
			s.splitMetrics.recordStateTransition(t.GetTaskId(), t.GetState(), datapb.ShardSplitTaskState_ShardSplitDraining)
		}
		s.updateShardSplitActiveMetrics()
		s.wakeSplitLoop()
		return nil
	default:
		return merr.WrapErrDataIntegrityMsg("unsupported shard split acknowledgement %s", msg.MessageType())
	}
}

// ResolveShardSplitSwitchTimeTick loads the authoritative SwitchTimeTick
// persisted in the source shard's VChannelBase for taskID.
func (s *Server) ResolveShardSplitSwitchTimeTick(ctx context.Context, taskID int64, sourceVChannel string) (uint64, error) {
	if s.meta.StreamingNodeCatalog == nil {
		return 0, nil
	}
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(sourceVChannel), sourceVChannel)
	if err != nil {
		return 0, err
	}
	if local := base.GetSplit(); local.GetSplitTaskId() == taskID && local.GetSwitchTimeTick() != 0 {
		return local.GetSwitchTimeTick(), nil
	}
	return 0, nil
}
