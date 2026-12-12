package vchannel

import (
	"context"
	"maps"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

// A read replica consumes the physical WAL independently of writer recovery.
// Capture projected rows from the pinned suffix, but replay deletes from the
// original Summary plus its physical suffix, exactly once.
func replicaMaterializedInput(ctx context.Context, vc *VChannelView, tail []message.ImmutableMessage, through uint64, scope captureScope) (*boundInput, []message.ImmutableMessage, error) {
	if vc == nil || vc.meta.GetMaterializedView() == nil {
		return nil, tail, nil
	}
	meta := vc.meta
	state := meta.MaterializedView
	source, err := messageutil.MaterializedViewChannel(meta.Vchannel, state.SourceCollectionId)
	if err != nil {
		return nil, nil, err
	}
	_, schema := vc.GetSchema(0)
	in, err := materializedview.NewInput(meta.Vchannel, meta.GetCollectionInfo().GetCollectionId(), state, schema)
	if err != nil {
		return nil, nil, err
	}
	b := &boundInput{source: source, start: meta.CreateCollectionTimeTick, restoredDDLThrough: meta.CheckpointTimeTick, input: in}
	in.DurableDeleteThrough = through
	var rows []message.ImmutableMessage
	for _, msg := range tail {
		switch msg.VChannel() {
		case meta.Vchannel:
			rows = append(rows, msg)
		case source:
			if scope == captureSchema && (msg.MessageType().IsDMLMessageType() || msg.MessageType() == message.MessageTypeTxn) {
				continue
			}
			target, err := b.replicaMessage(ctx, msg)
			if err != nil {
				return nil, nil, err
			}
			if target != nil {
				rows = append(rows, target)
			}
		}
	}
	in.DurableDeleteThrough = 0
	b.deletePartitions = maps.Clone(in.Partitions)
	return b, rows, nil
}

func (b *boundInput) replicaMessage(ctx context.Context, msg message.ImmutableMessage) (message.ImmutableMessage, error) {
	if msg.TimeTick() <= b.start {
		return nil, nil
	}
	in := b.input
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete, message.MessageTypeTxn:
		derived, _, err := in.Derive(ctx, msg)
		return derived, err
	case message.MessageTypeCreatePartition:
		if msg.TimeTick() > b.restoredDDLThrough {
			create := message.MustAsImmutableCreatePartitionMessageV1(msg)
			for _, part := range create.Header().MaterializedViewPartitions {
				if part.MaterializedViewId == in.CollectionID {
					in.Partitions[create.Header().PartitionId] = part.TargetPartitionId
					return messageutil.MaterializedViewPartitionCreate(create, in.Channel, in.CollectionID, part.TargetPartitionId), nil
				}
			}
		}
	case message.MessageTypeDropPartition:
		if msg.TimeTick() > b.restoredDDLThrough {
			id := message.MustAsImmutableDropPartitionMessageV1(msg).Header().PartitionId
			if part, ok := in.Partitions[id]; ok {
				delete(in.Partitions, id)
				return messageutil.MaterializedViewPartitionDrop(msg, in.Channel, in.CollectionID, part), nil
			}
		}
	case message.MessageTypeDropMaterializedView:
		if message.MustAsImmutableDropMaterializedViewMessageV1(msg).Header().MaterializedViewId != in.CollectionID {
			return nil, nil
		}
		fallthrough
	case message.MessageTypeDropCollection:
		// A retiring read runtime can outlive the source binding.
		b.start = ^uint64(0)
		return messageutil.MaterializedViewDrop(msg, in.Channel, in.CollectionID), nil
	}
	return nil, nil
}
