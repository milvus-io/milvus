package growingruntime

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/fileresource"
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
	if event.Message != nil && event.Message.MessageType() == message.MessageTypeAlterCollection {
		apply, release, err := r.PrepareSchemaChange(ctx, event)
		if err != nil {
			return err
		}
		defer release()
		return apply(ctx)
	}
	return r.applyLiveEvent(ctx, event, nil)
}

func (r *Runtime) pendingSchema(msg message.ImmutableMessage) (*schemapb.CollectionSchema, bool) {
	if msg.TimeTick() <= r.growingWatermark.Current() {
		return nil, false
	}
	altered := message.MustAsImmutableAlterCollectionMessageV2(msg)
	if !messageutil.IsSchemaChange(altered.Header()) {
		return nil, false
	}
	return altered.MustBody().GetUpdates().GetSchema(), true
}

// NeedsSchemaPreparation keeps local and already applied ALTERs on the normal path.
func (r *Runtime) NeedsSchemaPreparation(event walview.VChannelResourceEvent) bool {
	schema, change := r.pendingSchema(event.Message)
	return change && fileresource.HasRemoteTextMatch(schema)
}

// PrepareSchemaChange may wait for remote files. Only the returned apply
// function mutates the runtime, in WAL order under the owner's application lock.
func (r *Runtime) PrepareSchemaChange(ctx context.Context, event walview.VChannelResourceEvent) (apply func(context.Context) error, release func(), err error) {
	var next *preparedWriteSchema
	if schema, change := r.pendingSchema(event.Message); change {
		resources, err := prepareTextResources(ctx, schema)
		if err != nil {
			return nil, nil, err
		}
		next = &preparedWriteSchema{schema: schema, resources: resources}
	}
	apply = func(ctx context.Context) error {
		return r.applyLiveEvent(ctx, event, next)
	}
	return apply, next.release, nil
}

func (r *Runtime) applyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent, next *preparedWriteSchema) error {
	r.eventMu.Lock()
	defer r.eventMu.Unlock()
	for r.refresh != nil && r.refresh.err == nil && len(r.refresh.pending) >= 1024 {
		r.eventCond.Wait()
	}
	if stage := r.refresh; stage != nil && stage.err == nil && stage.includes(event) {
		stage.pending = append(stage.pending, event)
	}
	if event.QueryBarrier != nil {
		r.markTimeTicks(event.QueryBarrier.TimeTick, event.QueryBarrier.TimeTick)
		return nil
	}
	if event.Message != nil {
		return r.applyMessage(ctx, event.Message, next)
	}
	if event.SegmentSealed != nil {
		r.markSegmentSealed(event.SegmentSealed.SegmentID, event.SegmentSealed.SealedAtDataVersion)
	}
	return nil
}

func (r *Runtime) applyMessage(ctx context.Context, msg message.ImmutableMessage, next *preparedWriteSchema) error {
	if r == nil || msg == nil {
		return nil
	}
	timeTick := msg.TimeTick()
	applyGrowing := timeTick > r.growingWatermark.Current()
	applyTransform := messageAdvancesTransformFrontier(msg) && timeTick > r.transformWatermark.Current()
	if next != nil && applyGrowing {
		if err := r.collection.UpdateSchema(next.schema, timeTick); err != nil {
			return err
		}
		// The shared collection may already be ahead during partition replay.
		// Each replay still advances its own allocation schema and pins together.
		r.mu.Lock()
		old := r.writeResources
		r.writeSchema, r.writeResources = next.schema, next.resources
		next.resources = nil
		r.mu.Unlock()
		if old != nil {
			old.Close()
		}
	} else if err := r.dispatchMessage(ctx, msg, applyGrowing, applyTransform); err != nil {
		return err
	}
	var transform uint64
	if applyTransform {
		transform = timeTick
	}
	r.markTimeTicks(timeTick, transform)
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
