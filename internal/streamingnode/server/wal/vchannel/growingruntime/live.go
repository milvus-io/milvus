package growingruntime

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

// ApplyLiveEvent applies an ordered event during catchup or live drain. On error,
// its owner must discard unpublished resources or panic for a serving runtime;
// the event may have already changed some of its segments.
func (r *Runtime) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	if r == nil {
		return nil
	}
	r.eventMu.Lock()
	defer r.eventMu.Unlock()
	for r.refresh != nil && r.refresh.err == nil && len(r.refresh.pending) >= 1024 {
		r.eventCond.Wait()
	}
	if stage := r.refresh; stage != nil && stage.err == nil && stage.includes(event) {
		stage.pending = append(stage.pending, event)
	}
	return r.applyEvent(ctx, event)
}

func (r *Runtime) applyEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	if event.SplitSourceDrained != nil {
		r.markSplitSourceDrained(event.SplitSourceDrained.DataVersion)
		return nil
	}
	if event.FromSplitSource {
		r.hasSplitSource.Store(true)
	}
	if event.QueryBarrier != nil {
		if event.FromSplitSource {
			r.markSplitSourceTimeTicks(event.QueryBarrier.TimeTick, event.QueryBarrier.TimeTick)
		} else {
			r.markTimeTicks(event.QueryBarrier.TimeTick, event.QueryBarrier.TimeTick)
		}
		return nil
	}
	if event.Message != nil {
		return r.applyMessage(ctx, event.Message, event.FromSplitSource)
	}
	if event.SegmentSealed != nil {
		r.markSegmentSealedWithMeta(
			event.SegmentSealed.SegmentID,
			event.SegmentSealed.SealedAtDataVersion,
			event.SegmentSealed.FlushTimeTick,
			event.SegmentSealed.FromSplitSource || event.FromSplitSource,
		)
	}
	return nil
}

func (r *Runtime) applyMessage(ctx context.Context, msg message.ImmutableMessage, fromSplitSource bool) error {
	if r == nil || msg == nil {
		return nil
	}
	timeTick := msg.TimeTick()
	var applyGrowing, applyTransform bool
	if fromSplitSource {
		applyGrowing = timeTick > r.splitSourceGrowingTimeTick.Load()
		applyTransform = messageAdvancesTransformFrontier(msg) && timeTick > r.splitSourceTransformTimeTick.Load()
	} else {
		applyGrowing = timeTick > r.growingWatermark.Current()
		applyTransform = messageAdvancesTransformFrontier(msg) && timeTick > r.transformWatermark.Current()
	}
	var err error
	if fromSplitSource {
		err = r.dispatchMessageWithSource(ctx, msg, applyGrowing, applyTransform, true)
	} else {
		err = r.dispatchMessage(ctx, msg, applyGrowing, applyTransform)
	}
	if err != nil {
		return err
	}
	var transform uint64
	if applyTransform {
		transform = timeTick
	}
	if fromSplitSource {
		r.markSplitSourceTimeTicks(timeTick, transform)
	} else {
		r.markTimeTicks(timeTick, transform)
	}
	mlog.Debug(ctx, "applied live message to growing runtime",
		mlog.FieldVChannel(msg.VChannel()),
		mlog.String("messageType", msg.MessageType().String()),
		mlog.Uint64("timeTick", timeTick),
		mlog.Bool("applyGrowing", applyGrowing),
		mlog.Bool("applyTransform", applyTransform),
		mlog.Uint64("appliedGrowingTimeTick", r.growingWatermark.Current()),
		mlog.Uint64("appliedTransformTimeTick", r.transformWatermark.Current()),
	)
	return nil
}

func messageAdvancesTransformFrontier(msg message.ImmutableMessage) bool {
	return messageutil.ClassifyTransformLogMessage(msg) != messageutil.TransformLogKindNone
}
