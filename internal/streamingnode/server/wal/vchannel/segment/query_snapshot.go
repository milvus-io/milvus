package segment

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func (info *SegmentView) VisibleSnapshot(vchannel string, dataVersion qviews.DataVersion) (walview.VisibleSegment, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	if info.meta.GetVchannel() != vchannel || !info.visibleAtDataVersionLocked(dataVersion) {
		return walview.VisibleSegment{}, false
	}
	meta := proto.Clone(info.durableMeta).(*streamingpb.SegmentAssignmentMeta)
	insertMessages := info.pendingMessagesLocked()
	// Messages returns ordinary immutable references, independent of the
	// persistence handles. Keep them alive without copying their payloads.
	var schema *schemapb.CollectionSchema
	if info.schema != nil {
		schema = proto.Clone(info.schema).(*schemapb.CollectionSchema)
	}
	visible := walview.VisibleSegment{
		SegmentID:           meta.GetSegmentId(),
		PartitionID:         meta.GetPartitionId(),
		Schema:              schema,
		Assignment:          meta,
		SealedAtDataVersion: SealedDataVersion(meta),
		Data: walview.SegmentSnapshotData{
			PersistedStorage: meta.GetPersistedStorage(),
			InsertMessages:   insertMessages,
		},
	}
	return visible, true
}

func (info *SegmentView) FlushedSegmentSnapshot(vchannel string, dataVersion qviews.DataVersion) (walview.FlushedSegment, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	sealedAt := SealedDataVersion(info.meta)
	if info.meta.GetVchannel() != vchannel ||
		info.meta.GetState() != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED ||
		walview.IsGrowingAt(sealedAt, dataVersion) {
		return walview.FlushedSegment{}, false
	}
	return walview.FlushedSegment{
		SegmentID:           info.meta.GetSegmentId(),
		PartitionID:         info.meta.GetPartitionId(),
		FlushTimeTick:       info.meta.GetCheckpointTimeTick(),
		SealedAtDataVersion: *sealedAt,
	}, true
}

func (info *SegmentView) visibleAtDataVersionLocked(dataVersion qviews.DataVersion) bool {
	switch info.meta.GetState() {
	case streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING:
		return true
	case streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED:
		sealedAt := SealedDataVersion(info.meta)
		return sealedAt != nil && walview.IsGrowingAt(sealedAt, dataVersion)
	default:
		return false
	}
}

func SealedDataVersion(meta *streamingpb.SegmentAssignmentMeta) *qviews.DataVersion {
	if meta.GetSealedAtDataVersion() == nil {
		return nil
	}
	version := qviews.FromProtoDataVersion(meta.GetSealedAtDataVersion())
	return &version
}

func (info *SegmentView) SealedDataVersion(vchannel string) (qviews.DataVersion, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	if info.meta.GetVchannel() != vchannel ||
		info.meta.GetState() != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED ||
		info.meta.GetSealedAtDataVersion() == nil {
		return qviews.DataVersion{}, false
	}
	return qviews.FromProtoDataVersion(info.meta.GetSealedAtDataVersion()), true
}

// ReplicaSnapshot captures the durable base and its unpublished suffix at one
// cut. The observed checkpoint can lead that base. Replica replay decides
// visibility after applying any pending partition and schema changes.
func (info *SegmentView) ReplicaSnapshot() (*streamingpb.SegmentAssignmentMeta, []message.ImmutableMessage, uint64, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	// Terminal failure releases pending inserts. Until final commit, only
	// catalog recovery with WAL replay can reconstruct that missing suffix.
	if !info.finalCommitDone.Load() && info.unrecoverableErr() != nil {
		return nil, nil, 0, false
	}
	return proto.CloneOf(info.durableMeta), info.pendingMessagesLocked(), info.meta.GetCheckpointTimeTick(), true
}

func (info *SegmentView) pendingMessagesLocked() []message.ImmutableMessage {
	var insertMessages []message.ImmutableMessage
	for _, chunk := range info.pendingFlushChunks {
		insertMessages = append(insertMessages, chunk.Messages()...)
	}
	insertMessages = append(insertMessages, info.pending.Messages()...)
	return insertMessages
}

// ReplicaSeal reads just the publication fields without copying L1 binlogs.
func (info *SegmentView) ReplicaSeal(required int64) (walview.FlushedSegment, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	version := info.meta.GetSealedAtDataVersion()
	if version == nil || version.StreamingVersion > required {
		return walview.FlushedSegment{}, false
	}
	return walview.FlushedSegment{
		SegmentID: info.meta.SegmentId, PartitionID: info.meta.PartitionId,
		FlushTimeTick: info.meta.CheckpointTimeTick, SealedAtDataVersion: qviews.FromProtoDataVersion(version),
	}, true
}
