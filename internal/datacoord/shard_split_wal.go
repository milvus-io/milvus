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
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

func (s *Server) preflushSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	bc, err := s.ddl.StartLocalFlushBroadcast(ctx, t.GetCollectionId())
	if err != nil {
		return err
	}
	defer bc.Close()
	round := t.GetPreflushCount() + 1
	source := t.GetSourceVchannel()
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(source), source)
	if err != nil {
		return err
	}
	if base.GetSplit().GetSplitTaskId() != t.GetTaskId() {
		return merr.WrapErrServiceNotReadyMsg("source has not recovered split %d", t.GetTaskId())
	}
	// An observed receipt precedes AckSyncUp. Join the same broadcast after
	// recovery so its sealed segment registrations and L0 materialization
	// have completed before testing DataCoord membership.
	result, err := bc.Broadcast(ctx, message.NewManualFlushMessageBuilderV2().WithUnreplicable().
		WithIdempotencyKey(message.NewSplitPreflushIdempotencyKey(t.GetTaskId(), round)).
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: t.GetCollectionId(), SplitTaskId: t.GetTaskId(), SplitPreflushRound: round}).
		WithBody(&message.ManualFlushMessageBody{}).
		WithBroadcast([]string{source}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast())
	if err != nil {
		return err
	}
	ack := result.AppendResults[source]
	if ack == nil || ack.TimeTick == 0 {
		return merr.WrapErrDataIntegrityMsg("missing source acknowledgement of split %d preflush round %d", t.GetTaskId(), round)
	}
	tick := ack.TimeTick
	if original := base.GetSplit().GetPreflush(); original.GetRound() == round {
		// A replay beyond the broadcaster's key retention can seal another
		// batch. The source owner retains the first cut for this round.
		tick = original.GetTimeTick()
	}
	next := proto.CloneOf(t)
	next.PreflushCount, next.PreflushTimeTick, next.PreflushDataviewVersion = round, tick, nil
	return s.meta.SaveShardSplitTask(ctx, t, next)
}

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
	image, err := splitRoutingImage(t, t.GetState())
	if err != nil {
		return err
	}
	coll, id, src, targets := t.GetCollectionId(), t.GetTaskId(), t.GetSourceVchannel(), t.GetTargetVchannels()
	channels := append([]string{src}, targets...)
	var msg message.BroadcastMutableMessage
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		c, err := s.meta.GetCollectionOrNotFound(coll)
		if err != nil {
			return err
		}
		currentImage := splitBaseImage(c)
		if !proto.Equal(currentImage, t.GetBaseRoutingImage()) && !proto.Equal(currentImage, image) {
			return merr.WrapErrDataIntegrityMsg("collection %d routing changed while preparing split %d", coll, id)
		}
		msg = message.NewPrepareSplitMessageBuilderV2().WithHeader(&message.PrepareSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.PrepareSplitMessageBody{Schema: c.Schema, PartitionIds: c.Partitions, RoutingPostImage: image, BaseRoutingImage: t.GetBaseRoutingImage(), ReplicateTopologyVersion: t.GetReplicateTopologyVersion()}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	case datapb.ShardSplitTaskState_ShardSplitActivating:
		msg = message.NewActivateSplitMessageBuilderV2().WithHeader(&message.ActivateSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets, FenceTimeTick: t.GetFenceTimeTick()}).
			WithBody(&message.ActivateSplitMessageBody{RoutingPostImage: image}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	case datapb.ShardSplitTaskState_ShardSplitAborting:
		msg = message.NewAbortSplitMessageBuilderV2().WithHeader(&message.AbortSplitMessageHeader{CollectionId: coll, SplitTaskId: id, SourceVchannel: src, TargetVchannels: targets}).
			WithBody(&message.AbortSplitMessageBody{RoutingRollbackImage: image}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	default:
		return merr.WrapErrDataIntegrityMsg("unexpected broadcast state %s", t.GetState())
	}
	_, err = bc.Broadcast(ctx, msg)
	return err
}

// The durable source certificate contains the first local fence, even if the
// original producer lost its acknowledgement and retried the append.
func (s *Server) observeSplitFence(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	source := t.GetSourceVchannel()
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(source), source)
	if err != nil {
		return false, err
	}
	local := base.GetSplit()
	if local.GetSplitTaskId() != t.GetTaskId() || local.GetFenceTimeTick() == 0 {
		return false, nil
	}
	n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
	n.FenceTimeTick = local.GetFenceTimeTick()
	n.State = datapb.ShardSplitTaskState_ShardSplitFencing
	return true, s.meta.SaveShardSplitTask(ctx, t, n)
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

func (s *Server) appendSplitFence(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	if ok, err := s.observeSplitFence(ctx, t); err != nil || ok {
		if ok {
			s.clearSplitWALAppend(t.GetTaskId(), "fence")
		}
		return err
	}
	if t.GetFenceAttempt() == datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued && s.splitWALAppendCoolingDown(t.GetTaskId(), "fence") {
		role, repl, err := ddl.GetReplicationRole(ctx)
		if err == nil && role == replicateutil.RolePrimary {
			v, topoErr := s.splitTopology(ctx, repl)
			expired := t.GetReplicateTopologyVersion() != 0 && time.Now().UnixMilli() >= t.GetSecondaryWaitDeadlineUnixMillis()
			if topoErr == nil && v == t.GetReplicateTopologyVersion() && !expired {
				return nil
			}
		}
	}
	// The ordinary Drop retains this collection key through its durable ACK.
	// The broadcaster also takes the shared cluster key to fence topology changes.
	guard, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
	if err != nil {
		return err
	}
	defer guard.Close()
	current, err := s.meta.ActiveShardSplit(ctx, t.GetCollectionId())
	if err != nil || !proto.Equal(t, current) {
		return err
	}
	role, repl, err := ddl.GetReplicationRole(ctx)
	if err != nil {
		return err
	}
	if role != replicateutil.RolePrimary {
		return merr.WrapErrServiceNotReadyMsg("only the current primary can issue FenceSplit")
	}
	if t.GetFenceAttempt() == datapb.ShardSplitFenceAttempt_ShardSplitFenceReconciling {
		return s.reconcileSplitFence(ctx, t, guard)
	}
	v, err := s.splitTopology(ctx, repl)
	expired := t.GetReplicateTopologyVersion() != 0 && time.Now().UnixMilli() >= t.GetSecondaryWaitDeadlineUnixMillis()
	// An expired peer deadline only ends an unconfirmed fence attempt. Local
	// preflush compaction may have exceeded it while every peer stayed ready.
	if err != nil {
		if expired {
			return s.reconcileSplitFence(ctx, t, guard)
		}
		return err
	}
	if v != t.GetReplicateTopologyVersion() || expired && t.GetFenceAttempt() == datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued {
		return s.reconcileSplitFence(ctx, t, guard)
	}
	if repl {
		ready, err := s.splitSecondaries.CheckShardSplitSecondaries(ctx, t)
		if err != nil || !ready {
			if expired {
				return s.reconcileSplitFence(ctx, t, guard)
			}
			return err
		}
	}
	if t.GetFenceAttempt() != datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued {
		armed := proto.CloneOf(t)
		armed.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued
		if err := s.meta.SaveShardSplitTask(ctx, t, armed); err != nil {
			return err
		}
		t = armed
	}
	_, err = streaming.WAL().RawAppend(ctx, message.NewFenceSplitMessageBuilderV2().WithVChannel(t.GetSourceVchannel()).
		WithHeader(&message.FenceSplitMessageHeader{CollectionId: t.GetCollectionId(), SplitTaskId: t.GetTaskId(), SourceVchannel: t.GetSourceVchannel(), TargetVchannels: t.GetTargetVchannels()}).
		WithBody(&message.FenceSplitMessageBody{}).MustBuildMutable())
	if err != nil {
		return err
	}
	s.recordSplitWALAppend(t.GetTaskId(), "fence")
	ok, err := s.observeSplitFence(ctx, t)
	if ok {
		s.clearSplitWALAppend(t.GetTaskId(), "fence")
	}
	return err
}

// reconcileSplitFence handles a lost reply or issuer restart before the first
// fence certificate. Disarm delayed appends before issuing an exclusive local
// flush. A VChannelMeta containing the materialized flush watermark also
// includes every preceding split state transition from this source WAL.
func (s *Server) reconcileSplitFence(ctx context.Context, t *datapb.ShardSplitTaskInfo, guard broadcaster.BroadcastAPI) error {
	s.clearSplitWALAppend(t.GetTaskId(), "fence")
	switch t.GetFenceAttempt() {
	case datapb.ShardSplitFenceAttempt_ShardSplitFenceNotIssued:
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitAborting)
	case datapb.ShardSplitFenceAttempt_ShardSplitFenceIssued:
		n := proto.CloneOf(t)
		n.FenceAttempt = datapb.ShardSplitFenceAttempt_ShardSplitFenceReconciling
		return s.meta.SaveShardSplitTask(ctx, t, n)
	}
	return s.probeSplitFenceBeforeAbort(ctx, t, guard)
}

// A promoted standby in SyncingSecondary may have received a replicated
// FenceSplit on its source WAL before promotion changed the topology version
// and before RecoveryStorage materialized VChannelMeta. Probe the local source
// WAL before concluding the split can abort.
func (s *Server) abortOrReconcilePromotedSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo, guard broadcaster.BroadcastAPI) error {
	if t.GetLocalReplicationRevision() == 0 {
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitAborting)
	}
	if guard == nil {
		var err error
		guard, err = s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
		if err != nil {
			return err
		}
		defer guard.Close()
		current, err := s.meta.ActiveShardSplit(ctx, t.GetCollectionId())
		if err != nil || !proto.Equal(t, current) {
			return err
		}
		role, _, err := ddl.GetReplicationRole(ctx)
		if err != nil {
			return err
		}
		if role != replicateutil.RolePrimary {
			return nil
		}
	}
	return s.probeSplitFenceBeforeAbort(ctx, t, guard)
}

// probeSplitFenceBeforeAbort appends an exclusive local ManualFlush probe on
// the source WAL and waits for VChannelMeta.TransformMaterializedTimeTick to
// reach the probe tick before deciding whether a FenceSplit occurred.
// Invariant: VChannelView.SetTransformMaterializedTimeTick caps pending-drop
// snapshots strictly below drop.timeTick (and CheckShardSplitOperation keeps
// DropPartition blocked during a split), so TransformMaterializedTimeTick can
// never advance to or past FenceProbeTimeTick while withholding a FenceSplit.
func (s *Server) probeSplitFenceBeforeAbort(ctx context.Context, t *datapb.ShardSplitTaskInfo, guard broadcaster.BroadcastAPI) error {
	source := t.GetSourceVchannel()
	if t.GetFenceProbeTimeTick() == 0 {
		probe := message.NewManualFlushMessageBuilderV2().WithUnreplicable().
			WithHeader(&message.ManualFlushMessageHeader{CollectionId: t.GetCollectionId()}).WithBody(&message.ManualFlushMessageBody{}).
			WithBroadcast([]string{source}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
		result, err := guard.Broadcast(ctx, probe)
		if err != nil {
			return err
		}
		ack := result.AppendResults[source]
		if ack == nil || ack.TimeTick == 0 {
			return merr.WrapErrDataIntegrityMsg("missing source acknowledgement of split %d recovery probe", t.GetTaskId())
		}
		n := proto.CloneOf(t)
		n.FenceProbeTimeTick = ack.TimeTick
		return s.meta.SaveShardSplitTask(ctx, t, n)
	}
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(source), source)
	if err != nil {
		return err
	}
	local := base.GetSplit()
	if local.GetSplitTaskId() != t.GetTaskId() {
		return merr.WrapErrServiceNotReadyMsg("local source has not observed split %d", t.GetTaskId())
	}
	if local.GetFenceTimeTick() != 0 {
		n := proto.CloneOf(t)
		n.FenceTimeTick = local.GetFenceTimeTick()
		n.State = datapb.ShardSplitTaskState_ShardSplitFencing
		return s.meta.SaveShardSplitTask(ctx, t, n)
	}
	if base.GetTransformMaterializedTimeTick() < t.GetFenceProbeTimeTick() {
		return nil
	}
	return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitAborting)
}

func (s *Server) retireSplitSource(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	src := t.GetSourceVchannel()
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(src), src)
	if err != nil {
		return err
	}
	if base.GetSplit().GetSplitTaskId() == t.GetTaskId() && base.GetSplit().GetState() == etcdpb.ShardState_ShardRetired {
		s.clearSplitWALAppend(t.GetTaskId(), "retire")
		if err := s.splitRetirePublisher(ctx, t); err != nil {
			return err
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitDone)
	}
	if s.splitWALAppendCoolingDown(t.GetTaskId(), "retire") {
		return nil
	}
	_, err = streaming.WAL().RawAppend(ctx, message.NewRetireSplitShardMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.RetireSplitShardMessageHeader{CollectionId: t.GetCollectionId(), SourceVchannel: src, SplitTaskId: t.GetTaskId()}).WithBody(&message.RetireSplitShardMessageBody{}).MustBuildMutable())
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
	var coll, id int64
	switch msg := msg.(type) {
	case splitControl[*message.PrepareSplitMessageHeader, *message.PrepareSplitMessageBody]:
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
			want, err := splitRoutingImage(n, datapb.ShardSplitTaskState_ShardSplitPreparing)
			if err != nil {
				return err
			}
			if !proto.Equal(want, b.GetRoutingPostImage()) {
				return merr.WrapErrDataIntegrityMsg("prepare split routing image mismatch for task %d", n.TaskId)
			}
			ref, err := s.meta.DataViewManager.Latest(ctx, h.GetCollectionId())
			if err != nil {
				return err
			}
			defer ref.Deref()
			n.SourceDataviewVersion = ref.Version()
			n.State = datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting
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
		n.State = datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting
		n.PrepareTimeTick = tick
		return s.meta.SaveShardSplitTask(ctx, t, n)
	case splitControl[*message.AbortSplitMessageHeader, *message.AbortSplitMessageBody]:
		coll, id = msg.Header().GetCollectionId(), msg.Header().GetSplitTaskId()
	case splitControl[*message.ActivateSplitMessageHeader, *message.ActivateSplitMessageBody]:
		coll, id = msg.Header().GetCollectionId(), msg.Header().GetSplitTaskId()
	default:
		return merr.WrapErrDataIntegrityMsg("unsupported shard split acknowledgement %s", msg.MessageType())
	}
	t, err := s.meta.ActiveShardSplit(ctx, coll)
	if err != nil || t == nil || t.GetTaskId() != id || t.GetCollectionDropping() {
		return err
	}
	switch msg.MessageType() {
	case message.MessageTypeAbortSplit:
		if t.GetState() != datapb.ShardSplitTaskState_ShardSplitAborting {
			if t.GetState() >= datapb.ShardSplitTaskState_ShardSplitFencing {
				return merr.WrapErrDataIntegrityMsg("received abort for fenced split %d", id)
			}
			n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
			n.State = datapb.ShardSplitTaskState_ShardSplitAborting
			if err := s.meta.SaveShardSplitTask(ctx, t, n); err != nil {
				return err
			}
			t = n
		}
		if err := s.meta.AbortShardSplit(ctx, t); err != nil {
			return err
		}
		for _, target := range t.GetTargetVchannels() {
			if err := s.splitQueryViews.ReleaseSplitShard(ctx, coll, target); err != nil {
				return err
			}
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitAborted)
	case message.MessageTypeActivateSplit:
		if t.GetState() >= datapb.ShardSplitTaskState_ShardSplitCleaning {
			return nil
		}
		if t.GetState() != datapb.ShardSplitTaskState_ShardSplitActivating || !s.splitTargetsReady(t, false) {
			return merr.WrapErrServiceNotReadyMsg("local target shards not ready for split %d", id)
		}
		if tick <= t.GetFenceTimeTick() {
			return merr.WrapErrDataIntegrityMsg("target genesis %d does not exceed local fence %d", tick, t.GetFenceTimeTick())
		}
		n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
		n.ActivateTimeTick = tick
		n.State = datapb.ShardSplitTaskState_ShardSplitCleaning
		return s.meta.SaveShardSplitTask(ctx, t, n)
	}
	return nil
}
