package qnview

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TransformLogBuffer gates QueryView readiness on transform-log continuity and
// segment catch-up.
type TransformLogBuffer interface {
	// Close joins the owned workers after all guards and registrations are released.
	Close()
	Bind(view *qviews.QueryViewAtQueryNode) (TransformLogGuard, error)
	RegisterSegment(ctx context.Context, vchannel string, segment TransformSegment) (TransformRegistration, error)
}

// TransformLogGuard pins a local TransformLog buffer range for one QueryView
// lifetime.
type TransformLogGuard interface {
	Prepare(ctx context.Context) (retryable bool, err error)
	WaitTransformVisible(ctx context.Context, timetick uint64) error
	Release()
}

// TransformRegistration is a live segment registration in the TransformLogBuffer.
type TransformRegistration interface {
	WaitCatchup(ctx context.Context) error
	// AppliedTimeTick returns the applied watermark (exclusive replay start),
	// or zero after terminal failure. It must be safe under the resource lock.
	AppliedTimeTick() uint64
	// OnFailure installs the owner's terminal-failure callback, including an
	// already recorded failure. The callback must only schedule reconciliation;
	// it must not wait for application or unregister the resource inline.
	OnFailure(func(error))
	WaitTransformVisible(ctx context.Context, timetick uint64) error
	Unregister()
}

// QueryViewCollectionRuntimeManager pins QueryView-scoped collection runtime before any
// physical segment load is submitted.
type QueryViewCollectionRuntimeManager interface {
	Acquire(ctx context.Context, view *qviews.QueryViewAtQueryNode) (guard CollectionRuntimeGuard, retryable bool, err error)
}

// CollectionRuntimeGuard pins the runtime until the view and any shared loads release it.
type CollectionRuntimeGuard interface {
	CollectionRuntime
	// Retain adds a pin while the caller still owns one. It must not block.
	Retain()
	Release()
}

// CollectionRuntime is the QueryView-owned collection runtime borrowed by
// segment lifecycle, scheduler, and physical loader.
type CollectionRuntime interface {
	CollectionID() int64
	DatabaseName() string
	Schema() *schemapb.CollectionSchema
	SchemaVersion() int64
	CCollection() *segcore.CCollection
	IndexInfos() []*indexpb.IndexInfo
	Collection() *segments.Collection
}

// TransformSegment consumes transform-log entries for one loaded sealed segment.
type TransformSegment interface {
	ID() int64
	VChannel() string
	PartitionID() int64
	TransformStartAfterTimeTick() uint64
	ApplyTransform(ctx context.Context, entry *streamingpb.TransformLogEntry) error
	Release(ctx context.Context) error
}

// WrappedTransformSegment decorates a TransformSegment without changing its
// physical identity.
type WrappedTransformSegment interface {
	TransformSegment
	UnwrapTransformSegment() TransformSegment
}

// UnwrapTransformSegment returns the physical segment beneath all transparent
// TransformSegment decorators.
func UnwrapTransformSegment(segment TransformSegment) TransformSegment {
	for {
		wrapped, ok := segment.(WrappedTransformSegment)
		if !ok {
			return segment
		}
		segment = wrapped.UnwrapTransformSegment()
	}
}

type QueryViewLoadMetadataProvider interface {
	GetQueryViewLoadInfo(ctx context.Context, collectionID int64, version QueryViewLoadInfoVersion) (QueryViewLoadInfo, error)
}

// QueryViewLoadInfoVersion is bound to QueryCoord's collection-level
// load-config snapshot. Segment data requirements are carried by Manifest versions.
type QueryViewLoadInfoVersion uint64

func QueryViewLoadInfoVersionFromProto(version uint64) QueryViewLoadInfoVersion {
	return QueryViewLoadInfoVersion(version)
}

type QueryViewLoadInfo struct {
	CollectionID   int64
	Version        QueryViewLoadInfoVersion
	PartitionIDs   []int64
	LoadFields     []*viewpb.LoadFieldConfig
	RequiredFields []*viewpb.LoadFieldConfig
	IndexInfos     []*indexpb.IndexInfo
}

// SegmentLoadInfoProvider resolves a complete current snapshot on demand.
// Implementations bound each RPC by a timeout and respect owner cancellation.
type SegmentLoadInfoProvider interface {
	GetQueryViewSegmentLoadInfo(ctx context.Context, collectionID, segmentID int64) (SegmentLoadInfoSnapshot, error)
}

// SegmentLoadInfoSnapshot binds the physical base and its certified replay
// cursor. The resource owner retains it across physical preparation retries.
type SegmentLoadInfoSnapshot struct {
	CollectionID    int64
	SegmentID       int64
	LoadInfo        *querypb.SegmentLoadInfo
	ManifestIndexes *querypb.QueryViewManifestIndexes
	// LiveIndexIDs comes from the same RPC as ManifestIndexes. An empty set
	// means no index is eligible for local resolution.
	LiveIndexIDs typeutil.UniqueSet
}

// LoadRequest uses the resolved load info for one attempt. A nil Base requests
// a new segment and its first read. An existing Base can have a nil Reuse.
type LoadRequest struct {
	Collection CollectionRuntime
	LoadInfo   *querypb.SegmentLoadInfo
	Base       TransformSegment
	Reuse      segments.ReadState
}

// LoadResult receives a new Base only on initial load. Execute transfers the
// successful result to the caller, which may publish or discard it after Close.
type LoadResult struct {
	Base TransformSegment
	Read segments.ReadState
}

// PhysicalSegmentLoader borrows Reuse only during PrepareLoad, which pins a private read.
// When Base is nil and Reuse is non-nil, PrepareLoad initializes a new physical
// segment with an independent delete record while sharing Reuse's immutable columns.
// The caller retains the collection, manifest and base through task cleanup.
type PhysicalSegmentLoader interface {
	PrepareLoad(context.Context, LoadRequest, *LoadResult) (scheduler.Prepared, error)
	AdoptReadState(TransformSegment, segments.ReadState) error
}
