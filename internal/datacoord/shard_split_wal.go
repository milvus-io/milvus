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
	"strconv"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *Server) dropUnbroadcastPreparingTask(ctx context.Context, t *datapb.ShardSplitTaskInfo, reason string, cause error) error {
	if err := s.meta.DropUnbroadcastShardSplit(ctx, t); err != nil {
		return err
	}
	if reason != "" {
		fields := []mlog.Field{
			mlog.FieldCollectionID(t.GetCollectionId()),
			mlog.FieldTaskID(t.GetTaskId()),
			mlog.String("reason", reason),
		}
		if cause != nil {
			fields = append(fields, mlog.Err(cause))
		}
		mlog.Warn(ctx, "dropping unbroadcast shard split task", fields...)
	}
	return nil
}

func shouldDropUnbroadcastSplit(err error) bool {
	return errors.Is(err, merr.ErrServiceNotReady) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, merr.ErrServiceInternal) ||
		errors.Is(err, merr.ErrServiceResourceInsufficient)
}

func (s *Server) validateBroadcastSplit(ctx context.Context, c *metacache.CollectionInfo, t *datapb.ShardSplitTaskInfo, unbroadcastTargets bool) error {
	// Re-check replication role (and full admission when targets are not yet
	// published) under SharedCluster (serialized against AlterReplicateConfig).
	if unbroadcastTargets {
		if err := s.checkSplitClusterReady(ctx); err != nil {
			return err
		}
		if err := validateSplitRouting(c, t); err != nil {
			return err
		}
		return s.checkSplitCollectionReady(ctx, c)
	}
	if err := s.checkSplitReplicationRole(ctx); err != nil {
		return err
	}
	if err := validateSplitRouting(c, t); err != nil {
		return err
	}
	return s.checkSplitNoPKIndex(ctx, c.ID)
}

func (s *Server) broadcastShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo) error {
	if t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
		return merr.WrapErrDataIntegrityMsg("unexpected broadcast state %s", t.GetState())
	}
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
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
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return s.dropUnbroadcastPreparingTask(ctx, t, "collection not found", err)
		}
		return err
	}
	if !c.IsCreated() {
		return s.dropUnbroadcastPreparingTask(ctx, t, "collection is not created", nil)
	}
	unbroadcastTargets := len(targets) != 2 || (!slices.Contains(c.VChannelNames, targets[0]) && !slices.Contains(c.VChannelNames, targets[1]))
	if err := s.validateBroadcastSplit(ctx, c, t, unbroadcastTargets); err != nil {
		if unbroadcastTargets && shouldDropUnbroadcastSplit(err) {
			return s.dropUnbroadcastPreparingTask(ctx, t, "pre-broadcast split validation failed", err)
		}
		return err
	}
	channels := append([]string{src}, targets...)
	msg := message.NewPrepareShardSplitMessageBuilderV2().
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(coll, strconv.FormatInt(id, 10))).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    coll,
			SplitTaskId:     id,
			SourceVchannel:  src,
			TargetVchannels: targets,
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       c.Schema,
			PartitionIds: c.Partitions,
		}).
		WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	_, err = bc.Broadcast(ctx, msg)
	return err
}

func (s *Server) ObserveShardSplitAck(ctx context.Context, msg message.BasicMessage) error {
	prepare, err := message.AsBroadcastPrepareShardSplitMessageV2(msg)
	if err != nil {
		return merr.WrapErrDataIntegrityMsg("unsupported shard split acknowledgement %s", msg.MessageType())
	}
	h := prepare.Header()
	// Ignore ACKs for collections that are dropped or no longer Created.
	c, err := s.meta.GetCollectionOrNotFound(h.GetCollectionId())
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	if !c.IsCreated() {
		return nil
	}
	t, err := s.meta.ActiveShardSplit(ctx, h.GetCollectionId())
	if err != nil {
		return err
	}
	if t != nil && t.GetTaskId() == h.GetSplitTaskId() {
		if t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
			return nil
		}
		n := proto.CloneOf(t)
		n.State = datapb.ShardSplitTaskState_ShardSplitCompacting
		if err := s.meta.SaveShardSplitTask(ctx, t, n); err != nil {
			return err
		}
		s.wakeSplitLoop()
		return nil
	}
	if t != nil && t.GetState() != datapb.ShardSplitTaskState_ShardSplitPreparing {
		return nil
	}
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
	if t != nil {
		// Supersede an orphaned local unbroadcast Preparing task from a prior primary.
		if err := s.dropUnbroadcastPreparingTask(ctx, t, "superseded by committed PrepareShardSplit", nil); err != nil {
			return err
		}
	}
	n := &datapb.ShardSplitTaskInfo{
		TaskId:          h.GetSplitTaskId(),
		CollectionId:    h.GetCollectionId(),
		SourceVchannel:  h.GetSourceVchannel(),
		TargetVchannels: slices.Clone(targets),
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
	}
	if err := s.meta.SaveShardSplitTask(ctx, nil, n); err != nil {
		return err
	}
	s.wakeSplitLoop()
	return nil
}
