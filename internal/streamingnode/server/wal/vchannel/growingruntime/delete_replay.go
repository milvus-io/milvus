package growingruntime

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func drainDeleteReplay(ctx context.Context, view walview.VChannelWALView) ([]*streamingpb.TransformLogEntry, error) {
	var parentEntries []*streamingpb.TransformLogEntry
	if p := view.ParentTransformReplay; p != nil {
		if p.Stream != nil {
			defer func() { _ = p.Stream.Close() }()
		}
		if p.Stream != nil && p.EndTimeTick > p.StartAfterTimeTick {
			var err error
			parentEntries, err = drainTransformRange(ctx, p.Stream, p.VChannel, p.StartAfterTimeTick, p.EndTimeTick)
			if err != nil {
				return nil, err
			}
		}
	}
	if view.SkipTargetTransformReplay ||
		view.BaseTransformTimeTick == 0 ||
		(view.SplitSwitchTimeTick > 0 && view.BaseTransformTimeTick <= view.SplitSwitchTimeTick) {
		return parentEntries, nil
	}
	targetStart := max(view.DeleteReplayStartAfterTimeTick, view.SplitSwitchTimeTick)
	if view.SplitSwitchTimeTick > 0 && targetStart > view.BaseTransformTimeTick {
		return parentEntries, nil
	}
	targetEntries, err := drainTransformRange(ctx, view.TransformLogStream, view.VChannel, targetStart, view.BaseTransformTimeTick)
	if err != nil {
		return nil, err
	}
	if len(parentEntries) == 0 {
		return targetEntries, nil
	}
	return append(parentEntries, targetEntries...), nil
}

func drainTransformRange(
	ctx context.Context,
	stream wal.TransformLogStream,
	vchannel string,
	startAfter, endTick uint64,
) ([]*streamingpb.TransformLogEntry, error) {
	if stream == nil {
		return nil, wal.ErrTransformLogVChannelUnavailable
	}
	handler := newDeleteReplayHandler()
	subscription, err := stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           vchannel,
		StartAfterTimeTick: startAfter,
		EndTimeTick:        endTick,
		Handler:            handler,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		handler.abort()
		_ = subscription.Close()
	}()

	entries := make([]*streamingpb.TransformLogEntry, 0)
	for {
		select {
		case event, ok := <-handler.events:
			if !ok {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				return entries, stream.Error()
			}
			if event.Entry != nil && (endTick == 0 || event.Entry.GetTimeTick() <= endTick) {
				entries = append(entries, event.Entry)
			}
			if event.SyncUp != nil {
				return entries, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

type deleteReplayHandler struct {
	events  chan wal.TransformLogStreamEvent
	aborted chan struct{}

	abortOnce sync.Once
	closeOnce sync.Once
}

func newDeleteReplayHandler() *deleteReplayHandler {
	return &deleteReplayHandler{
		events:  make(chan wal.TransformLogStreamEvent, 16),
		aborted: make(chan struct{}),
	}
}

func (h *deleteReplayHandler) Handle(event wal.TransformLogStreamEvent) {
	select {
	case h.events <- event:
	case <-h.aborted:
	}
}

func (h *deleteReplayHandler) Close() {
	h.closeOnce.Do(func() {
		close(h.events)
	})
}

func (h *deleteReplayHandler) abort() {
	h.abortOnce.Do(func() {
		close(h.aborted)
	})
}
