package splitstate

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type Header interface {
	GetCollectionId() int64
	GetSplitTaskId() int64
	GetSourceVchannel() string
}

type Control struct {
	Header
	Targets []string
}

func control(h Header) Control {
	c := Control{Header: h}
	if targets, ok := h.(interface{ GetTargetVchannels() []string }); ok {
		c.Targets = targets.GetTargetVchannels()
	}
	return c
}

func Mutable(msg message.MutableMessage) Control {
	switch msg.MessageType() {
	case message.MessageTypePrepareSplit:
		return control(message.MustAsMutablePrepareSplitMessageV2(msg).Header())
	case message.MessageTypeActivateSplit:
		return control(message.MustAsMutableActivateSplitMessageV2(msg).Header())
	case message.MessageTypeRetireSplitShard:
		return control(message.MustAsMutableRetireSplitShardMessageV2(msg).Header())
	default:
		panic("expected split control message")
	}
}

func Immutable(msg message.ImmutableMessage) Control {
	switch msg.MessageType() {
	case message.MessageTypePrepareSplit:
		return control(message.MustAsImmutablePrepareSplitMessageV2(msg).Header())
	case message.MessageTypeActivateSplit:
		return control(message.MustAsImmutableActivateSplitMessageV2(msg).Header())
	case message.MessageTypeRetireSplitShard:
		return control(message.MustAsImmutableRetireSplitShardMessageV2(msg).Header())
	default:
		panic("expected split control message")
	}
}

// Next computes a local transition under the VChannel's exclusive lock. It is
// used by both append admission and checkpoint replay. Redelivery keeps the
// first durable time tick of each phase.
func (c Control) Next(kind message.MessageType, local string, tt uint64, old *streamingpb.VChannelSplitState) (*streamingpb.VChannelSplitState, error) {
	source := local == c.GetSourceVchannel()
	if c.GetSplitTaskId() <= 0 || c.GetCollectionId() <= 0 || c.GetSourceVchannel() == "" ||
		(kind != message.MessageTypeRetireSplitShard && (len(c.Targets) != 2 || c.Targets[0] == "" || c.Targets[1] == "" ||
			c.Targets[0] == c.Targets[1] || slices.Contains(c.Targets, c.GetSourceVchannel()))) ||
		(!source && !slices.Contains(c.Targets, local)) {
		return nil, status.NewInvalidArgument("invalid %s for local shard %s", kind, local)
	}
	state := old.GetState()
	same := old != nil && old.SplitTaskId == c.GetSplitTaskId()
	if kind == message.MessageTypePrepareSplit {
		if same {
			return old, nil
		}
		if state != etcdpb.ShardState_ShardNormal {
			return nil, status.NewUnrecoverableError("shard %s already has split task %d", local, old.GetSplitTaskId())
		}
		state = etcdpb.ShardState_ShardPreparingTarget
		if source {
			state = etcdpb.ShardState_ShardPreparingSplit
		}
		return &streamingpb.VChannelSplitState{State: state, SplitTaskId: c.GetSplitTaskId(), SourceVchannel: c.GetSourceVchannel(), TargetVchannels: slices.Clone(c.Targets), PrepareTimeTick: tt}, nil
	}
	if !same || old.SourceVchannel != c.GetSourceVchannel() || (kind != message.MessageTypeRetireSplitShard && !slices.Equal(c.Targets, old.TargetVchannels)) {
		return nil, status.NewUnrecoverableError("split task %d does not own shard %s", c.GetSplitTaskId(), local)
	}
	next := &streamingpb.VChannelSplitState{
		State:            state,
		SplitTaskId:      old.SplitTaskId,
		SourceVchannel:   old.SourceVchannel,
		TargetVchannels:  old.TargetVchannels,
		PrepareTimeTick:  old.PrepareTimeTick,
		SwitchTimeTick:   old.SwitchTimeTick,
		ActivateTimeTick: old.ActivateTimeTick,
	}
	switch kind {
	case message.MessageTypeActivateSplit:
		if source {
			if old.SwitchTimeTick != 0 {
				return old, nil
			}
			if state != etcdpb.ShardState_ShardPreparingSplit {
				break
			}
			next.State = etcdpb.ShardState_ShardFenced
			next.SwitchTimeTick = tt
			next.ActivateTimeTick = tt
			return next, nil
		}
		if old.ActivateTimeTick != 0 {
			return old, nil
		}
		if state != etcdpb.ShardState_ShardPreparingTarget {
			break
		}
		next.State = etcdpb.ShardState_ShardNormal
		next.ActivateTimeTick = tt
		return next, nil
	case message.MessageTypeRetireSplitShard:
		if source && old.ActivateTimeTick != 0 {
			if state == etcdpb.ShardState_ShardRetired {
				return old, nil
			}
			next.State = etcdpb.ShardState_ShardRetired
			return next, nil
		}
	}
	return nil, status.NewUnrecoverableError("invalid %s for task %d on %s in %s", kind, c.GetSplitTaskId(), local, state)
}

// Target resolves the WAL envelope `_st` header to this cluster's local target
// name. Ordinary writes and writes to untouched siblings omit `_st`.
func Target(state *streamingpb.VChannelSplitState, vc string, target *message.SplitTargetHeader, replicated bool) (string, error) {
	switch state.GetState() {
	case etcdpb.ShardState_ShardPreparingSplit:
		if target != nil && uint64(target.GetOrdinal()) < uint64(len(state.TargetVchannels)) {
			local := state.TargetVchannels[target.GetOrdinal()]
			if replicated || target.GetVchannel() == local {
				return local, nil
			}
		}
		return "", status.NewRoutingStale("invalid split target for shard %s", vc)
	case etcdpb.ShardState_ShardNormal:
		if target != nil {
			return "", status.NewRoutingStale("unexpected split target for shard %s", vc)
		}
		return "", nil
	default:
		return "", status.NewShardFenced("shard %s is %s", vc, state.GetState())
	}
}

func TargetGenesis(msg message.ImmutableMessage) message.ImmutableCreateCollectionMessageV1 {
	prepare := message.MustAsImmutablePrepareSplitMessageV2(msg)
	h, body := prepare.Header(), prepare.MustBody()
	create := message.NewCreateCollectionMessageBuilderV1().WithVChannel(msg.VChannel()).
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: h.CollectionId, PartitionIds: slices.Clone(body.PartitionIds)}).
		WithBody(&msgpb.CreateCollectionRequest{CollectionID: h.CollectionId, CollectionSchema: body.Schema}).MustBuildMutable()
	return message.MustAsImmutableCreateCollectionMessageV1(create.WithTimeTick(msg.TimeTick()).WithLastConfirmed(msg.LastConfirmedMessageID()).IntoImmutableMessage(msg.MessageID()))
}
