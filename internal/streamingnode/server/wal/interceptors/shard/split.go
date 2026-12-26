package shard

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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
		if msg.MessageType() == message.MessageTypeSwitchShardSplit &&
			msg.VChannel() == control.GetSourceVchannel() &&
			current.Split.GetSwitchTimeTick() != 0 {
			m := message.MustAsMutableSwitchShardSplitMessageV2(msg)
			h := m.Header()
			h.SwitchTimeTick = current.Split.GetSwitchTimeTick()
			m.OverwriteHeader(h)
		}
		return appendOp(ctx, msg)
	}
	isSource := msg.VChannel() == control.GetSourceVchannel()
	creating := msg.MessageType() == message.MessageTypePrepareShardSplit && !isSource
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
	if isSource && (msg.MessageType() == message.MessageTypePrepareShardSplit || msg.MessageType() == message.MessageTypeSwitchShardSplit) {
		ids, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(control.GetCollectionId(), msg.TimeTick())
		if err != nil {
			return nil, err
		}
		// Regenerate local segment IDs even for CDC. IDs in the source copy
		// refer only to the originating cluster.
		slices.Sort(ids)
		switch msg.MessageType() {
		case message.MessageTypePrepareShardSplit:
			m := message.MustAsMutablePrepareShardSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		case message.MessageTypeSwitchShardSplit:
			m := message.MustAsMutableSwitchShardSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			h.SwitchTimeTick = msg.TimeTick()
			m.OverwriteHeader(h)
		}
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
	if next.VChannelState == streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED {
		function.GetManager().Release(control.GetCollectionId(), WALFunctionRunnerKey(msg.VChannel()))
	}
	return id, nil
}

func (impl *shardInterceptor) resolveReplicatedSplitTarget(msg message.MutableMessage) (*message.SplitTarget, error) {
	st := message.SplitTargetOf(msg)
	if msg.ReplicateHeader() == nil || st == nil {
		return st, nil
	}
	return impl.resolveSplitTarget(msg)
}

func (impl *shardInterceptor) resolveSplitTarget(msg message.MutableMessage) (*message.SplitTarget, error) {
	st := message.SplitTargetOf(msg)
	target, err := splitstate.Target(impl.shardManager.SplitState(msg.VChannel()), msg.VChannel(), st, msg.ReplicateHeader() != nil)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, nil
	}
	if msg.ReplicateHeader() != nil {
		st = &message.SplitTarget{Ordinal: st.Ordinal, Vchannel: target}
		message.OverwriteSplitTarget(msg, st)
	}
	return st, nil
}
