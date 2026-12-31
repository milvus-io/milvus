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

package splitstate

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// State pairs a VChannel's lifecycle state with its split metadata.
type State struct {
	VChannelState streamingpb.VChannelState
	Split         *streamingpb.VChannelSplitState
}

// EffectiveState maps the zero/unknown state (an unsplit channel without a
// cached entry) to VCHANNEL_STATE_NORMAL.
func (s State) EffectiveState() streamingpb.VChannelState {
	if s.VChannelState == streamingpb.VChannelState_VCHANNEL_STATE_UNKNOWN {
		return streamingpb.VChannelState_VCHANNEL_STATE_NORMAL
	}
	return s.VChannelState
}

// Equal reports whether two states represent the same lifecycle state and split
// metadata by value.
func (s State) Equal(other State) bool {
	return s.VChannelState == other.VChannelState && proto.Equal(s.Split, other.Split)
}

// PrepareControl carries the validated header fields of PrepareShardSplitMessageV2.
type PrepareControl struct {
	CollectionID         int64
	SplitTaskID          int64
	SourceVChannel       string
	Targets              []string
	ShardModulus         uint32
	FirstTargetResidues  []uint32
	SecondTargetResidues []uint32
}

func prepareFromHeader(h *message.PrepareShardSplitMessageHeader) PrepareControl {
	return PrepareControl{
		CollectionID:         h.GetCollectionId(),
		SplitTaskID:          h.GetSplitTaskId(),
		SourceVChannel:       h.GetSourceVchannel(),
		Targets:              h.GetTargetVchannels(),
		ShardModulus:         h.GetShardModulus(),
		FirstTargetResidues:  h.GetFirstTargetResidues(),
		SecondTargetResidues: h.GetSecondTargetResidues(),
	}
}

func PrepareFromMutable(msg message.MutableMessage) PrepareControl {
	return prepareFromHeader(message.MustAsMutablePrepareShardSplitMessageV2(msg).Header())
}

func PrepareFromImmutable(msg message.ImmutableMessage) PrepareControl {
	return prepareFromHeader(message.MustAsImmutablePrepareShardSplitMessageV2(msg).Header())
}

// NextPrepare computes the local PrepareShardSplit transition under the
// VChannel's exclusive lock. It is used by both append admission and
// checkpoint replay.
func (c PrepareControl) NextPrepare(local string, _ uint64, old State) (State, error) {
	source := local == c.SourceVChannel
	if c.SplitTaskID <= 0 || c.CollectionID <= 0 || c.SourceVChannel == "" ||
		len(c.Targets) != 2 || c.Targets[0] == "" || c.Targets[1] == "" ||
		c.Targets[0] == c.Targets[1] || slices.Contains(c.Targets, c.SourceVChannel) ||
		(!source && !slices.Contains(c.Targets, local)) {
		return State{}, status.NewInvalidArgument("invalid PrepareShardSplit for local shard %s", local)
	}
	if _, err := routing.CompileSplitTargets(c.ShardModulus, c.FirstTargetResidues, c.SecondTargetResidues); err != nil {
		return State{}, status.NewInvalidArgument("invalid PrepareShardSplit routing for local shard %s: %s", local, err.Error())
	}
	if old.Split != nil && old.Split.SplitTaskId == c.SplitTaskID {
		return old, nil
	}
	if old.EffectiveState() != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL {
		return State{}, status.NewUnrecoverableError("shard %s already has split task %d", local, old.Split.GetSplitTaskId())
	}
	nextState := streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING
	if source {
		nextState = streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING
	}
	return State{
		VChannelState: nextState,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:          c.SplitTaskID,
			SourceVchannel:       c.SourceVChannel,
			TargetVchannels:      slices.Clone(c.Targets),
			ShardModulus:         c.ShardModulus,
			FirstTargetResidues:  slices.Clone(c.FirstTargetResidues),
			SecondTargetResidues: slices.Clone(c.SecondTargetResidues),
		},
	}, nil
}

// Target validates and resolves the WAL envelope `_st` header to the local
// split target name. Ordinary writes and writes to untouched siblings omit `_st`.
func Target(state State, vc string, target *message.SplitTarget) (string, error) {
	effective := state.EffectiveState()
	switch effective {
	case streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
		if target != nil && uint64(target.GetOrdinal()) < uint64(len(state.Split.GetTargetVchannels())) {
			local := state.Split.TargetVchannels[target.GetOrdinal()]
			if target.GetVchannel() == local {
				return local, nil
			}
		}
		return "", status.NewRoutingStale("invalid split target for shard %s", vc)
	case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL:
		if target != nil {
			return "", status.NewRoutingStale("unexpected split target for shard %s", vc)
		}
		return "", nil
	default:
		return "", status.NewShardFenced("shard %s is %s", vc, effective)
	}
}

// ValidateAdmission enforces the shard split write-admission gate for msg.
// Ordinary collection ManualFlush remains admissible across split states so
// broadcast flushes never block on preparing targets.
func ValidateAdmission(msg message.MutableMessage, state State) error {
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		_, err := Target(state, msg.VChannel(), message.SplitTargetOf(msg))
		return err
	case message.MessageTypeUpdate:
		effective := state.EffectiveState()
		switch effective {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL:
			if message.SplitTargetOf(msg) != nil {
				return status.NewRoutingStale("unexpected split target for shard %s", msg.VChannel())
			}
			return nil
		case streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
			return status.NewRoutingStale("update is not supported while shard %s is %s", msg.VChannel(), effective)
		default:
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
		}
	case message.MessageTypeManualFlush:
		return nil
	case message.MessageTypeCreateSegment, message.MessageTypeBeginTxn, message.MessageTypeCommitTxn:
		effective := state.EffectiveState()
		switch effective {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
			return nil
		default:
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
		}
	default:
		return nil
	}
}

func TargetGenesis(msg message.ImmutableMessage) message.ImmutableCreateCollectionMessageV1 {
	prepare := message.MustAsImmutablePrepareShardSplitMessageV2(msg)
	h, body := prepare.Header(), prepare.MustBody()
	create := message.NewCreateCollectionMessageBuilderV1().WithVChannel(msg.VChannel()).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: h.CollectionId, PartitionIds: slices.Clone(body.PartitionIds)}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionID: h.CollectionId, CollectionSchema: body.Schema}).MustBuildMutable()
	return message.MustAsImmutableCreateCollectionMessageV1(create.WithTimeTick(msg.TimeTick()).WithLastConfirmed(msg.LastConfirmedMessageID()).IntoImmutableMessage(msg.MessageID()))
}
