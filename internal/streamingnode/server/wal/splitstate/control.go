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
	case message.MessageTypeAbortSplit:
		return control(message.MustAsMutableAbortSplitMessageV2(msg).Header())
	case message.MessageTypeFenceSplit:
		return control(message.MustAsMutableFenceSplitMessageV2(msg).Header())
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
	case message.MessageTypeAbortSplit:
		return control(message.MustAsImmutableAbortSplitMessageV2(msg).Header())
	case message.MessageTypeFenceSplit:
		return control(message.MustAsImmutableFenceSplitMessageV2(msg).Header())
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
	next := &streamingpb.VChannelSplitState{State: state, SplitTaskId: old.SplitTaskId, SourceVchannel: old.SourceVchannel, TargetVchannels: old.TargetVchannels, PrepareTimeTick: old.PrepareTimeTick, FenceTimeTick: old.FenceTimeTick, ActivateTimeTick: old.ActivateTimeTick}
	switch kind {
	case message.MessageTypeFenceSplit:
		if source && old.FenceTimeTick != 0 {
			return old, nil
		}
		if !source || state != etcdpb.ShardState_ShardPreparingSplit {
			break
		}
		next.State = etcdpb.ShardState_ShardFenced
		next.FenceTimeTick = tt
		return next, nil
	case message.MessageTypeActivateSplit:
		if old.ActivateTimeTick != 0 {
			return old, nil
		}
		if source && state != etcdpb.ShardState_ShardFenced || !source && state != etcdpb.ShardState_ShardPreparingTarget {
			break
		}
		next.ActivateTimeTick = tt
		if !source {
			next.State = etcdpb.ShardState_ShardNormal
		}
		return next, nil
	case message.MessageTypeAbortSplit:
		if old.FenceTimeTick != 0 || old.ActivateTimeTick != 0 {
			break
		}
		if state == etcdpb.ShardState_ShardNormal || state == etcdpb.ShardState_ShardRetired {
			return old, nil
		}
		if source {
			next.State = etcdpb.ShardState_ShardNormal
		} else {
			next.State = etcdpb.ShardState_ShardRetired
		}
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

// Target resolves the stable ordinal to this cluster's name. Ordinary writes
// and writes to untouched siblings have neither an ordinal nor a target.
func Target(state *streamingpb.VChannelSplitState, vc string, ordinal *uint32, tag string, replicated bool) (string, error) {
	switch state.GetState() {
	case etcdpb.ShardState_ShardPreparingSplit:
		if ordinal != nil && uint64(*ordinal) < uint64(len(state.TargetVchannels)) {
			local := state.TargetVchannels[*ordinal]
			if replicated || tag == local {
				return local, nil
			}
		}
		return "", status.NewRoutingStale("invalid split target for shard %s", vc)
	case etcdpb.ShardState_ShardNormal:
		if ordinal != nil || tag != "" {
			return "", status.NewRoutingStale("unexpected split target for shard %s", vc)
		}
		return "", nil
	default:
		return "", status.NewShardFenced("shard %s is %s", vc, state.GetState())
	}
}

func TargetGenesis(msg message.ImmutableMessage) message.ImmutableCreateCollectionMessageV1 {
	prepare := message.MustAsImmutablePrepareSplitMessageV2(msg)
	body := prepare.MustBody()
	created := message.NewCreateCollectionMessageBuilderV1().WithHeader(&message.CreateCollectionMessageHeader{
		CollectionId: prepare.Header().GetCollectionId(), PartitionIds: body.PartitionIds,
	}).WithBody(&msgpb.CreateCollectionRequest{CollectionID: prepare.Header().CollectionId, CollectionSchema: body.Schema}).
		WithVChannel(msg.VChannel()).MustBuildMutable().WithTimeTick(msg.TimeTick()).WithLastConfirmed(msg.LastConfirmedMessageID()).IntoImmutableMessage(msg.MessageID())
	return message.MustAsImmutableCreateCollectionMessageV1(created)
}

// IsRetiredSource recognizes a terminal shard, including the interval in which
// its sealed segment and historical schema references are still draining.
func IsRetiredSource(meta *streamingpb.VChannelMeta) bool {
	s := meta.GetSplit()
	return s.GetState() == etcdpb.ShardState_ShardRetired && s.GetSourceVchannel() == meta.GetVchannel() && s.GetActivateTimeTick() > 0 && s.GetFenceTimeTick() > 0
}

func IsCompactTombstone(meta *streamingpb.VChannelMeta) bool {
	return IsRetiredSource(meta) && meta.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED &&
		len(meta.GetCollectionInfo().GetSchemas()) == 0 && len(meta.GetCollectionInfo().GetPartitions()) == 0
}
