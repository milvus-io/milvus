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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ObserveShardSplitAck persists the DataCoord shard split task directly at
// ShardSplitCompacting once PrepareShardSplitMessageV2 has been acknowledged,
// recording the source WAL PrepareTimeTick captured from FastAck.
func (s *Server) ObserveShardSplitAck(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	if r.Message == nil {
		return merr.WrapErrDataIntegrityMsg("nil PrepareShardSplit acknowledgement message")
	}
	h := r.Message.Header()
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
	targets := h.GetTargetVchannels()
	if len(targets) != 2 || funcutil.ToPhysicalChannel(targets[0]) == funcutil.ToPhysicalChannel(targets[1]) {
		return merr.WrapErrDataIntegrityMsg("prepare split %d has invalid target channels", h.GetSplitTaskId())
	}

	if cur := s.meta.ActiveShardSplitBySource(h.GetCollectionId(), h.GetSourceVchannel()); cur != nil {
		if cur.GetTaskId() == h.GetSplitTaskId() {
			return nil
		}
		return merr.WrapErrDataIntegrityMsg(
			"shard (%d, %s) already has active split task %d when acknowledging %d",
			h.GetCollectionId(), h.GetSourceVchannel(), cur.GetTaskId(), h.GetSplitTaskId(),
		)
	}
	srcRes := r.Results[h.GetSourceVchannel()]
	if srcRes == nil || srcRes.TimeTick == 0 {
		return merr.WrapErrDataIntegrityMsg(
			"prepare split %d missing source vchannel %s acknowledgement timetick",
			h.GetSplitTaskId(), h.GetSourceVchannel(),
		)
	}
	old, err := s.meta.GetShardSplitTask(ctx, h.GetCollectionId(), h.GetSplitTaskId())
	if err != nil {
		return err
	}
	if old != nil {
		return s.meta.HydrateShardSplitTask(ctx, old.GetCollectionId(), old.GetTaskId())
	}

	n := &datapb.ShardSplitTaskInfo{
		TaskId:          h.GetSplitTaskId(),
		CollectionId:    h.GetCollectionId(),
		SourceVchannel:  h.GetSourceVchannel(),
		TargetVchannels: slices.Clone(targets),
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: srcRes.TimeTick,
	}
	return s.meta.SaveShardSplitTask(ctx, nil, n)
}
