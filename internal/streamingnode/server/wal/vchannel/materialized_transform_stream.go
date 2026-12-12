package vchannel

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

// Both sealed live subscriptions and growing bootstrap read the original delete
// blocks. Projection changes only the channel and inherited partition identities.
type materializedTransformStream struct {
	wal.TransformLogStream
	manager  *PChannelRecoveryManager
	snapshot *boundInput // Immutable mapping for a replica capture.
}

func (s *materializedTransformStream) Subscribe(ctx context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	m := s.manager
	var b boundInput
	if s.snapshot != nil {
		b = *s.snapshot
	} else {
		m.bindingMu.RLock()
		b = m.inputSources[opt.VChannel]
		m.bindingMu.RUnlock()
	}
	if b.input == nil || b.input.Channel != opt.VChannel {
		return s.TransformLogStream.Subscribe(ctx, opt)
	}
	target := opt.VChannel
	opt.VChannel = b.source
	start := b.start
	if opt.EndTimeTick != 0 {
		start = min(start, opt.EndTimeTick)
	}
	opt.StartAfterTimeTick = max(opt.StartAfterTimeTick, start)
	if opt.Handler != nil {
		opt.Handler = &materializedTransformHandler{TransformLogEventHandler: opt.Handler, manager: m, binding: b}
	}
	sub, err := s.TransformLogStream.Subscribe(ctx, opt)
	if err != nil {
		return nil, err
	}
	return &materializedTransformSubscription{TransformLogSubscription: sub, channel: target}, nil
}

type materializedTransformSubscription struct {
	wal.TransformLogSubscription
	channel string
}

func (s *materializedTransformSubscription) VChannel() string { return s.channel }

type materializedTransformHandler struct {
	wal.TransformLogEventHandler
	manager *PChannelRecoveryManager
	binding boundInput
}

func (h *materializedTransformHandler) Handle(event wal.TransformLogStreamEvent) {
	event.VChannel = h.binding.input.Channel
	if d := event.Entry.GetDelete(); d != nil {
		var blocks []*streamingpb.TransformDeleteBlock
		if h.manager != nil {
			h.manager.bindingMu.RLock()
		}
		for _, block := range d.Blocks {
			part := block.PartitionId
			if messageutil.PrimaryKeyCount(block.PrimaryKeys) == 0 {
				continue
			}
			if part != common.AllPartitionsID {
				target, ok := h.binding.deletePartitions[part]
				if !ok {
					continue
				}
				part = target
			}
			blocks = append(blocks, &streamingpb.TransformDeleteBlock{PartitionId: part, PrimaryKeys: block.PrimaryKeys})
		}
		if h.manager != nil {
			h.manager.bindingMu.RUnlock()
		}
		event.Entry = &streamingpb.TransformLogEntry{TimeTick: event.Entry.TimeTick, Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{Blocks: blocks}}}
	}
	h.TransformLogEventHandler.Handle(event)
}
