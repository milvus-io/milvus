package splitstate

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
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

type Header interface {
	GetCollectionId() int64
	GetSplitTaskId() int64
	GetSourceVchannel() string
}

type Control struct {
	Header
	Targets                       []string
	SwitchTimeTick                uint64
	PrepareLastConfirmedMessageID *commonpb.MessageID
}

func control(h Header) Control {
	c := Control{Header: h}
	if targets, ok := h.(interface{ GetTargetVchannels() []string }); ok {
		c.Targets = targets.GetTargetVchannels()
	}
	if sw, ok := h.(interface{ GetSwitchTimeTick() uint64 }); ok {
		c.SwitchTimeTick = sw.GetSwitchTimeTick()
	}
	return c
}

func Mutable(msg message.MutableMessage) Control {
	switch msg.MessageType() {
	case message.MessageTypePrepareShardSplit:
		return control(message.MustAsMutablePrepareShardSplitMessageV2(msg).Header())
	case message.MessageTypeSwitchShardSplit:
		return control(message.MustAsMutableSwitchShardSplitMessageV2(msg).Header())
	case message.MessageTypeRetireSplitSource:
		return control(message.MustAsMutableRetireSplitSourceMessageV2(msg).Header())
	default:
		panic("expected split control message")
	}
}

func Immutable(msg message.ImmutableMessage) Control {
	switch msg.MessageType() {
	case message.MessageTypePrepareShardSplit:
		c := control(message.MustAsImmutablePrepareShardSplitMessageV2(msg).Header())
		if id := msg.LastConfirmedMessageID(); id != nil {
			c.PrepareLastConfirmedMessageID = id.IntoProto()
		}
		return c
	case message.MessageTypeSwitchShardSplit:
		return control(message.MustAsImmutableSwitchShardSplitMessageV2(msg).Header())
	case message.MessageTypeRetireSplitSource:
		return control(message.MustAsImmutableRetireSplitSourceMessageV2(msg).Header())
	default:
		panic("expected split control message")
	}
}

// Next computes a local transition under the VChannel's exclusive lock. It is
// used by both append admission and checkpoint replay. Redelivery keeps the
// first durable time tick of each phase.
func (c Control) Next(kind message.MessageType, local string, tt uint64, old State) (State, error) {
	source := local == c.GetSourceVchannel()
	if c.GetSplitTaskId() <= 0 || c.GetCollectionId() <= 0 || c.GetSourceVchannel() == "" ||
		(kind != message.MessageTypeRetireSplitSource && (len(c.Targets) != 2 || c.Targets[0] == "" || c.Targets[1] == "" ||
			c.Targets[0] == c.Targets[1] || slices.Contains(c.Targets, c.GetSourceVchannel()))) ||
		(!source && !slices.Contains(c.Targets, local)) {
		return State{}, status.NewInvalidArgument("invalid %s for local shard %s", kind, local)
	}
	state := old.EffectiveState()
	same := old.Split != nil && old.Split.SplitTaskId == c.GetSplitTaskId()
	if kind == message.MessageTypePrepareShardSplit {
		if same {
			return old, nil
		}
		if state != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL {
			return State{}, status.NewUnrecoverableError("shard %s already has split task %d", local, old.Split.GetSplitTaskId())
		}
		nextState := streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING
		split := &streamingpb.VChannelSplitState{
			SplitTaskId:     c.GetSplitTaskId(),
			SourceVchannel:  c.GetSourceVchannel(),
			TargetVchannels: slices.Clone(c.Targets),
		}
		if source {
			nextState = streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING
			split.PrepareLastConfirmedMessageId = proto.CloneOf(c.PrepareLastConfirmedMessageID)
			split.PrepareTimeTick = tt
		}
		return State{
			VChannelState: nextState,
			Split:         split,
		}, nil
	}
	if !same || old.Split.SourceVchannel != c.GetSourceVchannel() || (kind != message.MessageTypeRetireSplitSource && !slices.Equal(c.Targets, old.Split.TargetVchannels)) {
		return State{}, status.NewUnrecoverableError("split task %d does not own shard %s", c.GetSplitTaskId(), local)
	}
	nextSplit := &streamingpb.VChannelSplitState{
		SplitTaskId:                   old.Split.SplitTaskId,
		SourceVchannel:                old.Split.SourceVchannel,
		TargetVchannels:               old.Split.TargetVchannels,
		SwitchTimeTick:                old.Split.SwitchTimeTick,
		PrepareLastConfirmedMessageId: proto.CloneOf(old.Split.PrepareLastConfirmedMessageId),
		PrepareTimeTick:               old.Split.PrepareTimeTick,
	}
	switch kind {
	case message.MessageTypeSwitchShardSplit:
		if source {
			if old.Split.SwitchTimeTick != 0 {
				return old, nil
			}
			if state != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING {
				break
			}
			nextSplit.SwitchTimeTick = tt
			return State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED, Split: nextSplit}, nil
		}
		if old.Split.SwitchTimeTick != 0 {
			return old, nil
		}
		if state != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING {
			break
		}
		if c.SwitchTimeTick == 0 {
			return State{}, status.NewInvalidArgument("SwitchShardSplit on target %s missing source switch_time_tick", local)
		}
		nextSplit.SwitchTimeTick = c.SwitchTimeTick
		return State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, Split: nextSplit}, nil
	case message.MessageTypeRetireSplitSource:
		if source && old.Split.SwitchTimeTick != 0 {
			if state == streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED {
				return old, nil
			}
			if state != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED {
				break
			}
			return State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, Split: nextSplit}, nil
		}
	}
	return State{}, status.NewUnrecoverableError("invalid %s for task %d on %s in %s", kind, c.GetSplitTaskId(), local, state)
}

// Target resolves the WAL envelope `_st` header to this cluster's local target
// name. Ordinary writes and writes to untouched siblings omit `_st`.
func Target(state State, vc string, target *message.SplitTarget, replicated bool) (string, error) {
	effective := state.EffectiveState()
	switch effective {
	case streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
		if target != nil && uint64(target.GetOrdinal()) < uint64(len(state.Split.GetTargetVchannels())) {
			local := state.Split.TargetVchannels[target.GetOrdinal()]
			if replicated || target.GetVchannel() == local {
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
// broadcast flushes never block on preparing targets or fenced/retired sources.
func ValidateAdmission(msg message.MutableMessage, state State) error {
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		_, err := Target(state, msg.VChannel(), message.SplitTargetOf(msg), msg.ReplicateHeader() != nil)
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
