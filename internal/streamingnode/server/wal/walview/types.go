package walview

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// VChannelWALView is the vchannel-owned WAL input view for one query view.
type VChannelWALView struct {
	// CaptureQueryView captures a fresh snapshot and registers its consumer under
	// the VChannel owner lock. The callback must not perform I/O.
	CaptureQueryView func(*viewpb.QueryViewMeta, func(VChannelWALView)) bool
	// CaptureQueryViewWithContext lets replica snapshots observe caller cancellation.
	CaptureQueryViewWithContext func(context.Context, *viewpb.QueryViewMeta, func(VChannelWALView)) bool
	// CaptureQueryMetadata takes the same ordered snapshot without a Delete
	// replay stream for IDF bindings.
	CaptureQueryMetadata func(context.Context, *viewpb.QueryViewMeta, func(VChannelWALView)) bool
	// CaptureReadSchema resolves only the requested historical schema. It
	// makes no guarantee about segment or transform coverage.
	CaptureReadSchema func(context.Context, *viewpb.QueryViewMeta, func(VChannelWALView)) bool
	RuntimeContext    context.Context

	// WithResourceEventLock orders a barrier after all already observed WAL events.
	WithResourceEventLock func(func())
	ResourceEventBarrier  func(context.Context) error
	// PrepareQueryView checks final commits and publishes sealed notifications.
	// QueryRuntime calls it under WithResourceEventLock before its ready barrier.
	PrepareQueryView func() bool
	// RequiredStreamingVersion is the shard's required streaming version covered by this snapshot.
	RequiredStreamingVersion int64
	// SyncShardAssignments enqueues catalog-confirmed first seals after local WAL catch-up.
	SyncShardAssignments func(context.Context, int64, func(VChannelResourceEvent) bool) error
	// SyncSplitSource waits for split-source cutover and enqueues split-source
	// first seals through the requested DataVersion before the ready barrier.
	SyncSplitSource func(context.Context, qviews.DataVersion, func(VChannelResourceEvent) bool) error

	PChannel     string
	VChannel     string
	CollectionID int64

	BaseGrowingTimeTick     uint64
	BaseTransformTimeTick   uint64
	BaseSplitSourceTimeTick uint64

	LoadInfoVersion uint64
	// PartitionIDs is nil for an unrestricted legacy snapshot. A non-nil empty
	// list means load metadata was resolved and no partitions are loaded.
	PartitionIDs   []int64
	LoadFields     []*viewpb.LoadFieldConfig
	RequiredFields []*viewpb.LoadFieldConfig
	IndexInfos     []*indexpb.IndexInfo
	Schema         *schemapb.CollectionSchema
	// WriteSchema is the allocation/encoding frontier, independent of the read view.
	WriteSchema *schemapb.CollectionSchema

	SegmentSnapshot                VisibleSegmentSnapshot
	ParentTransformReplay          *ParentTransformReplay
	TransformLogStream             wal.TransformLogStream
	DeleteReplayStartAfterTimeTick uint64
	SplitSwitchTimeTick            uint64
	SkipTargetTransformReplay      bool
}

// ParentTransformReplay describes a bounded pre-switch TransformLog range on a
// split-source parent VChannel to drain before target VChannel delete replay.
type ParentTransformReplay struct {
	Stream             wal.TransformLogStream
	VChannel           string
	StartAfterTimeTick uint64
	EndTimeTick        uint64
}

// CloseTransformStreams closes any attached parent and target TransformLog streams.
func (v VChannelWALView) CloseTransformStreams() {
	if v.ParentTransformReplay != nil && v.ParentTransformReplay.Stream != nil {
		_ = v.ParentTransformReplay.Stream.Close()
	}
	if v.TransformLogStream != nil {
		_ = v.TransformLogStream.Close()
	}
}

// Capture registers a consumer against the requested snapshot, if available.
func (v VChannelWALView) Capture(ctx context.Context, meta *viewpb.QueryViewMeta, capture func(VChannelWALView)) bool {
	if v.CaptureQueryViewWithContext != nil {
		return v.CaptureQueryViewWithContext(ctx, meta, capture)
	}
	return v.CaptureQueryView != nil && v.CaptureQueryView(meta, capture)
}

// VisibleSegmentSnapshot is the historical growing-side insert state captured at a WAL observe point.
type VisibleSegmentSnapshot struct {
	CollectionID        int64
	VChannel            string
	DataVersion         qviews.DataVersion
	BaseGrowingTimeTick uint64
	Segments            []VisibleSegment
	FlushedSegments     []FlushedSegment
}

// VisibleSegment is a query-visible segment and its shallow-copied data handles.
type VisibleSegment struct {
	SegmentID   int64
	PartitionID int64

	Schema *schemapb.CollectionSchema

	Assignment          *streamingpb.SegmentAssignmentMeta
	SealedAtDataVersion *viewpb.DataVersion
	FromSplitSource     bool
	Flushed             bool
	FlushTimeTick       uint64

	Data SegmentSnapshotData
}

// SegmentSnapshotData contains persisted and in-memory insert data for a visible segment.
type SegmentSnapshotData struct {
	PersistedStorage *streamingpb.L1SegmentPersistedStorage
	InsertMessages   []message.ImmutableMessage
}

// FlushedSegment is a non-queryable segment marker kept only to make WAL replay
// idempotent for flushed segments that are already covered by QueryNode at the
// query view data version.
type FlushedSegment struct {
	SegmentID           int64
	PartitionID         int64
	FlushTimeTick       uint64
	SealedAtDataVersion qviews.DataVersion
	FromSplitSource     bool
}

// VChannelResourceEvent is the ordered live input delivered after a
// VChannelWALView capture.
type VChannelResourceEvent struct {
	Barrier              func()
	Message              message.ImmutableMessage
	SegmentSealed        *SegmentSealedEvent
	SealedVersionCovered *SealedVersionCoveredEvent
	SplitSourceCovered   *SplitSourceCoveredEvent
	QueryBarrier         *QueryBarrierEvent
	SplitSourceDrained   *SplitSourceDrainedEvent
	FromSplitSource      bool
}

// SplitSourceCoveredEvent proves that all catalog-confirmed split-source
// SegmentSealed events for this shard through DataVersion have been enqueued
// before it.
type SplitSourceCoveredEvent struct {
	DataVersion qviews.DataVersion
}

// SplitSourceDrainedEvent reports a post-drain DataVersion at or before which
// every inherited split-source growing segment has been sealed into QueryNodes.
type SplitSourceDrainedEvent struct {
	DataVersion qviews.DataVersion
}

// SegmentSealedEvent reports the DataVersion assigned when a flushed growing
// segment becomes sealed.
type SegmentSealedEvent struct {
	SegmentID           int64
	VChannel            string
	SealedAtDataVersion qviews.DataVersion
	FlushTimeTick       uint64
	FromSplitSource     bool
}

// SealedVersionCoveredEvent proves that all catalog-confirmed SegmentSealed
// events for this shard through StreamingVersion have been enqueued before it.
type SealedVersionCoveredEvent struct {
	StreamingVersion int64
}

// QueryBarrierEvent proves complete ordered application through TimeTick for
// one VChannel. It carries no data and is not a recovery/persistence frontier.
type QueryBarrierEvent struct {
	TimeTick uint64
}
