package shard

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// The outer VChannel lock covers validation, sealing, append and installing the
// new write state. After an ambiguous backend append the WAL owner is canceled
// and recovery replays the durable prefix before accepting new writes.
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
	creating := msg.MessageType() == message.MessageTypePrepareSplit && !isSource
	if creating {
		body := message.MustAsMutablePrepareSplitMessageV2(msg).MustBody()
		if body.GetSchema() == nil {
			return nil, status.NewInvalidArgument("PrepareSplit target requires a collection schema")
		}
		if err := impl.shardManager.CheckIfCollectionCanBeCreated(control.GetCollectionId()); err != nil {
			return nil, status.NewUnrecoverableError("target shard already exists: %s", msg.VChannel())
		}
	} else if err := impl.shardManager.CheckIfCollectionExists(control.GetCollectionId()); err != nil {
		return nil, status.NewUnrecoverableError("split shard %s does not exist", msg.VChannel())
	}
	if isSource && (msg.MessageType() == message.MessageTypePrepareSplit || msg.MessageType() == message.MessageTypeAbortSplit || msg.MessageType() == message.MessageTypeFenceSplit) {
		ids, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(control.GetCollectionId(), msg.TimeTick())
		if err != nil {
			return nil, err
		}
		// Regenerate local segment IDs even for CDC. IDs in the source copy
		// refer only to the originating cluster.
		slices.Sort(ids)
		switch msg.MessageType() {
		case message.MessageTypePrepareSplit:
			m := message.MustAsMutablePrepareSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		case message.MessageTypeAbortSplit:
			m := message.MustAsMutableAbortSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
			m.OverwriteHeader(h)
		case message.MessageTypeFenceSplit:
			m := message.MustAsMutableFenceSplitMessageV2(msg)
			h := m.Header()
			h.SealedSegmentIds = ids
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
	if msg.MessageType() == message.MessageTypeActivateSplit && !isSource {
		next.FenceTimeTick = message.MustAsMutableActivateSplitMessageV2(msg).Header().FenceTimeTick
	}
	impl.shardManager.SetSplitState(control.GetCollectionId(), next)
	if next.GetState() == etcdpb.ShardState_ShardRetired {
		function.GetManager().Release(control.GetCollectionId(), WALFunctionRunnerKey(msg.VChannel()))
	}
	return id, nil
}
