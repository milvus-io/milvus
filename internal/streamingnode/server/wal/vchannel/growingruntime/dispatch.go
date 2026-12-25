package growingruntime

import (
	"context"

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
	r.segments[segment.id()] = segment
	r.segmentIDs = append(r.segmentIDs, segment.id())
	if r.hasTruncateDataVersion {
		// An attached marker may already be releasable or still waiting for
		// replay. Either one needs collection on the next growing advance.
		ready, pending := segment.releaseAt(r.truncateDataVersion, r.growingWatermark.Current())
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
	// Seal notifications identify an existing segment without a partition ID.
	// Only new allocations need to validate the message's partition scope.
	if !r.partitionLoaded(partitionID) {
		return nil
	}
	segment := newGrowingSegment(r.collection, segmentID, partitionID)
	segment.encodingSchema = r.writeSchema
	r.segments[segmentID] = segment
	r.segmentIDs = append(r.segmentIDs, segmentID)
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
		return segment.ensureCSegment(msg.TimeTick())
	case message.MessageTypeInsert:
		if !applyGrowing {
			return nil
		}
		return r.applyInsertMessage(ctx, msg)
	case message.MessageTypeUpsert, message.MessageTypeTxn:
		if applyGrowing {
			if err := r.applyInsertMessage(ctx, msg); err != nil {
				return err
			}
		}
		if applyTransform {
			return r.applyLiveMutationMessage(ctx, msg)
		}
		return nil
	case message.MessageTypeDelete, message.MessageTypeUpdate:
		if !applyTransform {
			return nil
		}
		return r.applyLiveMutationMessage(ctx, msg)
	case message.MessageTypeFlush:
		if !applyGrowing {
			return nil
		}
		flushed := message.MustAsImmutableFlushMessageV2(msg)
		segment := r.getOrCreateSegment(flushed.Header().GetSegmentId(), flushed.Header().GetPartitionId())
		if segment == nil {
			return nil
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
		return segment.applyInsert(ctx, insert)
	})
}

func (r *Runtime) applyLiveMutationMessage(ctx context.Context, msg message.ImmutableMessage) error {
	apply := func(inner message.ImmutableMessage) error {
		type mutationEffect struct {
			partitionID int64
			deleteKeys  *schemapb.IDs
			update      *messagespb.UpdateMessageBody
		}
		var effects []mutationEffect
		// Validation can fail after visiting effects. Borrow the payloads, but
		// apply nothing from this body until all its effects are validated.
		err := messageutil.RangeMutationEffects(ctx, inner, func(partitionID int64, keys *schemapb.IDs) {
			effects = append(effects, mutationEffect{partitionID: partitionID, deleteKeys: keys})
		}, func(header *messagespb.UpdateMessageHeader, body *messagespb.UpdateMessageBody) {
			effects = append(effects, mutationEffect{partitionID: header.GetPartitionId(), update: body})
		})
		if err != nil {
			return err
		}
		// Transaction bodies share the outer Commit visibility timestamp.
		for _, effect := range effects {
			if effect.update != nil {
				if err := r.updateSegments(ctx, effect.partitionID, msg.TimeTick(), effect.update); err != nil {
					return err
				}
				continue
			}
			keys := storage.ParseIDs2PrimaryKeysBatch(effect.deleteKeys)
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
	for _, block := range entry.GetDelete().GetBlocks() {
		if err := r.deleteFromSegments(ctx, block.GetPartitionId(), storage.ParseIDs2PrimaryKeysBatch(block.GetPrimaryKeys()), deleteTimestampsFromTransformLogBlock(entry.GetTimeTick(), block)); err != nil {
			return err
		}
	}
	for _, block := range entry.GetUpdate().GetBlocks() {
		body := &messagespb.UpdateMessageBody{PrimaryKeys: block.GetPrimaryKeys(), Assignments: block.GetAssignments()}
		if err := r.updateSegments(ctx, block.GetPartitionId(), entry.GetTimeTick(), body); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) updateSegments(ctx context.Context, partitionID int64, ts uint64, body *messagespb.UpdateMessageBody) error {
	if messageutil.PrimaryKeyCount(body.GetPrimaryKeys()) == 0 || len(body.GetAssignments()) == 0 {
		return merr.WrapErrDataIntegrityMsg("growing update at TimeTick %d requires primary keys and assignments", ts)
	}
	return r.forEachSegmentInPartition(partitionID, func(segment *growingSegment) error {
		return segment.applyUpdate(ctx, ts, body)
	})
}

func (r *Runtime) deleteFromSegments(ctx context.Context, partitionID int64, primaryKeys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
	if primaryKeys.Len() == 0 {
		return nil
	}
	return r.forEachSegmentInPartition(partitionID, func(segment *growingSegment) error {
		return segment.applyDelete(ctx, primaryKeys, timestamps)
	})
}

func (r *Runtime) forEachSegmentInPartition(partitionID int64, apply func(*growingSegment) error) error {
	for _, segment := range r.segmentsSnapshot() {
		if partitionID != common.AllPartitionsID && segment.partitionID != partitionID {
			continue
		}
		if err := apply(segment); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) markSegmentSealed(segmentID int64, sealedAt qviews.DataVersion) {
	segment := r.getOrCreateSegment(segmentID, 0)
	if segment == nil {
		return
	}
	segment.markFlushed(0)
	segment.markSealed(sealedAt)

	r.mu.Lock()
	ready := false
	if r.hasTruncateDataVersion && r.segments[segmentID] == segment {
		// Register interest before sampling the watermark, as in Truncate.
		wasPending := r.hasPendingRelease.Swap(true)
		var pending bool
		ready, pending = segment.releaseAt(r.truncateDataVersion, r.growingWatermark.Current())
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
