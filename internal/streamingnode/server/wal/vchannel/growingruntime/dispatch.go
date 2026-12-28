package growingruntime

import (
	"context"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (r *Runtime) addSegment(segment *growingSegment) bool {
	if r == nil || segment == nil || segment.id() == 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	if _, ok := r.segments[segment.id()]; ok {
		panic("duplicated growing segment")
	}
	r.attachSegmentLocked(segment)
	return true
}

func (r *Runtime) attachSegmentLocked(segment *growingSegment) {
	if ps, ok := r.pendingSeals[segment.id()]; ok {
		delete(r.pendingSeals, segment.id())
		if ps.fromSplitSource {
			segment.markFromSplitSource()
		}
		segment.markFlushed(ps.flushTimeTick)
		segment.markSealed(ps.sealedAt)
	}
	if segment.isFromSplitSource() {
		r.hasSplitSource.Store(true)
		if r.hasSplitSourceDrained {
			segment.markSplitSourceDrained(r.splitSourceDrainedVersion)
		}
	}
	r.segments[segment.id()] = segment
	r.segmentIDs = append(r.segmentIDs, segment.id())
	if r.hasTruncateDataVersion {
		// An attached marker may already be releasable or still waiting for
		// replay. Either one needs collection on the next growing advance.
		frontier := r.growingWatermark.Current()
		if segment.isFromSplitSource() {
			frontier = r.splitSourceGrowingTimeTick.Load()
		}
		ready, pending := segment.releaseAt(r.truncateDataVersion, frontier)
		if ready || pending {
			r.hasPendingRelease.Store(true)
		}
	}
}

func (r *Runtime) getOrCreateSegment(segmentID int64, partitionID int64) *growingSegment {
	if r == nil || segmentID == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	if segment := r.segments[segmentID]; segment != nil {
		return segment
	}
	// Only new allocations validate the message's partition scope; early seal
	// notifications are buffered in pendingSeals until CreateSegment arrives.
	if !r.partitionLoaded(partitionID) {
		return nil
	}
	segment := newGrowingSegment(r.collection, segmentID, partitionID)
	segment.encodingSchema = r.writeSchema
	if ps, ok := r.pendingSeals[segmentID]; ok {
		delete(r.pendingSeals, segmentID)
		if ps.fromSplitSource {
			segment.markFromSplitSource()
			r.hasSplitSource.Store(true)
			if r.hasSplitSourceDrained {
				segment.markSplitSourceDrained(r.splitSourceDrainedVersion)
			}
		}
		segment.markFlushed(ps.flushTimeTick)
		segment.markSealed(ps.sealedAt)
	}
	r.segments[segmentID] = segment
	r.segmentIDs = append(r.segmentIDs, segmentID)
	if r.hasTruncateDataVersion {
		frontier := r.growingWatermark.Current()
		if segment.isFromSplitSource() {
			frontier = r.splitSourceGrowingTimeTick.Load()
		}
		ready, pending := segment.releaseAt(r.truncateDataVersion, frontier)
		if ready || pending {
			r.hasPendingRelease.Store(true)
		}
	}
	return segment
}

func (r *Runtime) segmentsSnapshot() []*growingSegment {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	segments := make([]*growingSegment, 0, len(r.segments))
	for _, segment := range r.segments {
		segments = append(segments, segment)
	}
	return segments
}

func (r *Runtime) dispatchMessage(ctx context.Context, msg message.ImmutableMessage, applyGrowing, applyTransform bool) error {
	return r.dispatchMessageWithSource(ctx, msg, applyGrowing, applyTransform, false)
}

func (r *Runtime) dispatchMessageWithSource(ctx context.Context, msg message.ImmutableMessage, applyGrowing, applyTransform, fromSplitSource bool) error {
	if r == nil || msg == nil {
		return nil
	}
	switch msg.MessageType() {
	case message.MessageTypeAlterCollection:
		if !applyGrowing {
			return nil
		}
		altered := message.MustAsImmutableAlterCollectionMessageV2(msg)
		if !messageutil.IsSchemaChange(altered.Header()) {
			return nil
		}
		// WAL dispatch serializes this transition with insert conversion and write.
		// The native collection lazily reopens existing segments on the next access.
		schema := altered.MustBody().GetUpdates().GetSchema()
		if err := r.collection.UpdateSchema(schema, msg.TimeTick()); err != nil {
			return err
		}
		// UpdateSchema may be a no-op when the serving dispatcher is ahead of
		// this replay. Its own cursor must still advance at this WAL position.
		r.mu.Lock()
		r.writeSchema = schema
		r.mu.Unlock()
		return nil
	case message.MessageTypeCreateSegment:
		if !applyGrowing {
			return nil
		}
		created := message.MustAsImmutableCreateSegmentMessageV2(msg)
		segment := r.getOrCreateSegment(created.Header().GetSegmentId(), created.Header().GetPartitionId())
		if segment == nil {
			return nil
		}
		if fromSplitSource {
			segment.markFromSplitSource()
		}
		return segment.ensureCSegment(msg.TimeTick())
	case message.MessageTypeInsert:
		if !applyGrowing {
			return nil
		}
		return r.applyInsertMessageWithSource(ctx, msg, fromSplitSource)
	case message.MessageTypeUpsert, message.MessageTypeTxn:
		if applyGrowing {
			if err := r.applyInsertMessageWithSource(ctx, msg, fromSplitSource); err != nil {
				return err
			}
		}
		if applyTransform {
			return r.applyLiveDeleteMessage(ctx, msg)
		}
		return nil
	case message.MessageTypeDelete:
		if !applyTransform {
			return nil
		}
		return r.applyLiveDeleteMessage(ctx, msg)
	case message.MessageTypeFlush:
		if !applyGrowing {
			return nil
		}
		flushed := message.MustAsImmutableFlushMessageV2(msg)
		segment := r.getOrCreateSegment(flushed.Header().GetSegmentId(), flushed.Header().GetPartitionId())
		if segment == nil {
			return nil
		}
		if fromSplitSource {
			segment.markFromSplitSource()
		}
		segment.markFlushed(msg.TimeTick())
		return nil
	default:
		return nil
	}
}

func (r *Runtime) matchesInsertAssignment(assignment *messagespb.PartitionSegmentAssignment) bool {
	if assignment == nil || assignment.GetSegmentAssignment() == nil {
		// Preserve the nil-assignment error check inside applyInsertMessage.
		return true
	}
	segmentID := assignment.GetSegmentAssignment().GetSegmentId()
	if r == nil || segmentID == 0 {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return false
	}
	return r.segments[segmentID] != nil || r.partitionLoaded(assignment.GetPartitionId())
}

func (r *Runtime) applyInsertMessage(ctx context.Context, raw message.ImmutableMessage) error {
	return r.applyInsertMessageWithSource(ctx, raw, false)
}

func (r *Runtime) applyInsertMessageWithSource(ctx context.Context, raw message.ImmutableMessage, fromSplitSource bool) error {
	return walview.ForEachInsertMessageMatching(ctx, raw, r.matchesInsertAssignment, func(insert walview.SegmentInsertMessage) error {
		assignment := insert.Assignment
		if assignment == nil || assignment.GetSegmentAssignment() == nil {
			return merr.WrapErrServiceInternalMsg("growing insert message has nil segment assignment")
		}
		segmentID := assignment.GetSegmentAssignment().GetSegmentId()
		segment := r.getOrCreateSegment(segmentID, assignment.GetPartitionId())
		if segment == nil {
			return nil
		}
		if fromSplitSource {
			segment.markFromSplitSource()
		}
		return segment.applyInsert(ctx, insert)
	})
}

func (r *Runtime) applyLiveDeleteMessage(ctx context.Context, msg message.ImmutableMessage) error {
	apply := func(inner message.ImmutableMessage) error {
		type deleteEffect struct {
			partitionID int64
			keys        *schemapb.IDs
		}
		var effects []deleteEffect
		// Validation can fail after visiting effects. Borrow their keys, but
		// apply nothing from this body until all its effects are validated.
		err := messageutil.RangeDeleteEffects(ctx, inner, func(partitionID int64, keys *schemapb.IDs) {
			effects = append(effects, deleteEffect{partitionID: partitionID, keys: keys})
		})
		if err != nil {
			return err
		}
		for _, effect := range effects {
			keys := storage.ParseIDs2PrimaryKeysBatch(effect.keys)
			// Transaction bodies share the outer Commit visibility timestamp.
			timestamps := repeatedTimeTicks(msg.TimeTick(), keys.Len())
			if err := r.deleteFromSegments(ctx, effect.partitionID, keys, timestamps); err != nil {
				return err
			}
		}
		return nil
	}
	if msg.MessageType() == message.MessageTypeTxn {
		txn := message.AsImmutableTxnMessage(msg)
		if txn == nil {
			return merr.WrapErrServiceInternalMsg("invalid transaction")
		}
		return txn.RangeOver(apply)
	}
	return apply(msg)
}

func (r *Runtime) applyTransformLogEntry(ctx context.Context, entry *streamingpb.TransformLogEntry) error {
	if entry == nil || entry.GetDelete() == nil {
		return nil
	}
	for _, block := range entry.GetDelete().GetBlocks() {
		if err := r.deleteFromSegments(ctx, block.GetPartitionId(), storage.ParseIDs2PrimaryKeysBatch(block.GetPrimaryKeys()), deleteTimestampsFromTransformLogBlock(entry.GetTimeTick(), block)); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) deleteFromSegments(ctx context.Context, partitionID int64, primaryKeys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
	if primaryKeys.Len() == 0 {
		return nil
	}
	for _, segment := range r.segmentsSnapshot() {
		if partitionID != common.AllPartitionsID && segment.partitionID != partitionID {
			continue
		}
		if err := segment.applyDelete(ctx, primaryKeys, timestamps); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) markSegmentSealed(segmentID int64, sealedAt qviews.DataVersion) {
	r.markSegmentSealedWithMeta(segmentID, sealedAt, 0, false)
}

func (r *Runtime) markSegmentSealedWithMeta(segmentID int64, sealedAt qviews.DataVersion, flushTimeTick uint64, fromSplitSource bool) {
	if r == nil || segmentID == 0 {
		return
	}
	if fromSplitSource {
		r.hasSplitSource.Store(true)
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	segment := r.segments[segmentID]
	if segment == nil {
		// Buffer early seal notifications by segmentID instead of fabricating a
		// placeholder segment with partitionID 0 (which fails partitionLoaded(0)
		// when partition-scoped loads are active).
		if r.hasTruncateDataVersion && !sealedAt.GT(r.truncateDataVersion) &&
			r.pendingSealsPrunableLocked(r.growingWatermark.Current(), r.splitSourceGrowingTimeTick.Load()) {
			delete(r.pendingSeals, segmentID)
			r.mu.Unlock()
			return
		}
		if r.pendingSeals == nil {
			r.pendingSeals = make(map[int64]pendingSeal)
		}
		entry, ok := r.pendingSeals[segmentID]
		if !ok {
			entry = pendingSeal{sealedAt: sealedAt, flushTimeTick: flushTimeTick, fromSplitSource: fromSplitSource}
		} else {
			if entry.sealedAt.GT(sealedAt) {
				entry.sealedAt = sealedAt
			}
			if flushTimeTick > entry.flushTimeTick {
				entry.flushTimeTick = flushTimeTick
			}
			if fromSplitSource {
				entry.fromSplitSource = true
			}
		}
		r.pendingSeals[segmentID] = entry
		if r.hasTruncateDataVersion && !entry.sealedAt.GT(r.truncateDataVersion) {
			r.hasPendingRelease.Store(true)
		}
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	if fromSplitSource {
		segment.markFromSplitSource()
	}
	segment.markFlushed(flushTimeTick)
	segment.markSealed(sealedAt)

	r.mu.Lock()
	ready := false
	if r.hasTruncateDataVersion && r.segments[segmentID] == segment {
		// Register interest before sampling the watermark, as in Truncate.
		wasPending := r.hasPendingRelease.Swap(true)
		var pending bool
		frontier := r.growingWatermark.Current()
		if segment.isFromSplitSource() {
			frontier = r.splitSourceGrowingTimeTick.Load()
		}
		ready, pending = segment.releaseAt(r.truncateDataVersion, frontier)
		r.hasPendingRelease.Store(wasPending || pending)
		if ready {
			r.removeSegmentMetadataLocked(segmentID)
		}
	}
	r.mu.Unlock()
	if ready {
		segment.release()
	}
}

func (r *Runtime) markSplitSourceDrained(drainedAt qviews.DataVersion) {
	if r == nil {
		return
	}
	r.hasSplitSource.Store(true)
	advanceAtomicMax(&r.splitSourceTransformTimeTick, math.MaxUint64-1)
	advanceAtomicMax(&r.splitSourceGrowingTimeTick, math.MaxUint64-1)
	r.splitSourceGrowingWatermark.Advance(math.MaxUint64 - 1)

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	if !r.hasSplitSourceDrained || r.splitSourceDrainedVersion.GT(drainedAt) {
		r.splitSourceDrainedVersion = drainedAt
		r.hasSplitSourceDrained = true
	}
	effective := r.splitSourceDrainedVersion
	for _, segment := range r.segments {
		if segment.isFromSplitSource() {
			segment.markSplitSourceDrained(effective)
		}
	}
	segmentsToRelease := r.collectSegmentsToReleaseLocked()
	r.mu.Unlock()
	for _, segment := range segmentsToRelease {
		segment.release()
	}
}
