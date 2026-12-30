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

package shard

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// The outer VChannel lock covers validation, sealing, append and installing the
// new split state. Sealing happens before append so the WAL record carries the
// exact sealed segment set, even on replicated replay where local IDs differ.
func (impl *shardInterceptor) handleSplit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	control := splitstate.Mutable(msg)
	current := impl.shardManager.SplitState(msg.VChannel())
	next, err := control.Next(msg.MessageType(), msg.VChannel(), msg.TimeTick(), current)
	if err != nil {
		return nil, err
	}
	if next == current {
		return appendOp(ctx, msg)
	}
	isSource := msg.VChannel() == control.GetSourceVchannel()
	creating := !isSource
	if creating {
		body := message.MustAsMutablePrepareShardSplitMessageV2(msg).MustBody()
		if body.GetSchema() == nil {
			return nil, status.NewInvalidArgument("prepare split on target %s missing schema", msg.VChannel())
		}
		if err := impl.shardManager.CheckIfCollectionCanBeCreated(control.GetCollectionId()); err != nil {
			if msg.ReplicateHeader() == nil {
				return nil, status.NewUnrecoverableError(err.Error())
			}
			creating = false
		}
	} else if err := impl.shardManager.CheckIfCollectionExists(control.GetCollectionId()); err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}
	if isSource {
		ids, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(control.GetCollectionId(), msg.TimeTick())
		if err != nil {
			return nil, err
		}
		// Regenerate local segment IDs even for CDC. IDs in the source copy
		// refer only to the originating cluster.
		slices.Sort(ids)
		m := message.MustAsMutablePrepareShardSplitMessageV2(msg)
		h := m.Header()
		h.SealedSegmentIds = ids
		m.OverwriteHeader(h)
	}
	id, err := appendOp(ctx, msg)
	if err != nil {
		return id, err
	}
	if creating {
		created := splitstate.TargetGenesis(msg.IntoImmutableMessage(id))
		impl.shardManager.CreateCollection(created)
		impl.allocFunctionRunners(control.GetCollectionId(), msg.VChannel(), impl.shardManager.GetCollectionSchemaSnapshot(control.GetCollectionId()))
	}
	impl.shardManager.SetSplitState(control.GetCollectionId(), next)
	return id, nil
}

func (impl *shardInterceptor) rewriteReplicatedSplitTarget(msg message.MutableMessage) (*message.SplitTarget, error) {
	st := message.SplitTargetOf(msg)
	if msg.ReplicateHeader() == nil || st == nil {
		return st, nil
	}
	local, err := splitstate.Target(impl.shardManager.SplitState(msg.VChannel()), msg.VChannel(), st, true)
	if err != nil {
		return nil, err
	}
	st = &message.SplitTarget{Ordinal: st.Ordinal, Vchannel: local}
	message.OverwriteSplitTarget(msg, st)
	return st, nil
}
