package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// AcquireSegments describes the segment requirements of a query view.
type AcquireSegments struct {
	// Key identifies the query view that holds the segment references.
	Key qviews.QueryViewKey

	// Meta carries collection, replica, vchannel, version, and transform start
	// point for this query view.
	Meta *viewpb.QueryViewMeta

	// View carries this QueryNode's partition-to-segment assignment.
	View *viewpb.QueryViewOfQueryNode

	// OnReady is called when segments become available.
	// readySegments maps partitionID → newly loaded segment IDs.
	// May be called multiple times for incremental progress.
	// Must NOT be called synchronously during Acquire.
	OnReady func(readySegments map[int64][]int64)

	// OnUnrecoverable is called when a fatal error prevents segment loading.
	// Optional failures identify requirements that actually failed. Omitted
	// details mean unknown cause, never the complement of OnReady.
	// Must NOT be called synchronously during Acquire.
	OnUnrecoverable func(failures ...*viewpb.SegmentPerparingFailure)
}

// ReleaseSegments describes a segment release request for a query view.
type ReleaseSegments struct {
	// Key identifies the query view whose segment references are being released.
	Key qviews.QueryViewKey

	// OnDropped is called after this View's segment operations and references
	// are released and any unshared segment owners have finished destruction.
	// Shared segments may remain; this does not promise synchronous pruning of
	// their individual fields, indexes, or cached ReadStates.
	// Must NOT be called synchronously during Release.
	OnDropped func()
}

// SegmentManager manages sealed segment lifecycle on a QueryNode.
// It handles loading, reference counting, and unloading of segments
// shared across multiple query views.
//
// # Liveness Contracts
//
// Implementations MUST guarantee the following callback obligations.
// Violating these contracts causes the corresponding query views to
// stall without ever producing a response to the Coordinator.
//
//   - Acquire: for every Acquire call, the implementation MUST eventually
//     invoke at least one of OnReady or OnUnrecoverable. OnReady may be
//     called multiple times for incremental progress; OnUnrecoverable is
//     called at most once to signal a terminal failure.
//     Failure to invoke any callback leaves the view stuck in Preparing.
//
//   - Release: for every Release call, the implementation MUST eventually
//     invoke OnDropped exactly once.
//     Failure to do so leaves the view stuck in Dropping with no report.
//
// All callbacks MUST be invoked asynchronously (not during the Acquire /
// Release call itself) to avoid deadlocking the caller's mutex.
type SegmentManager interface {
	// Close drains all physical resources after the handler withdraws its views.
	Close()

	// Acquire creates a view-scoped segment reference, starts missing segment
	// loads, and reports readiness for all assigned segments.
	// References to compatible existing resources must be registered before
	// returning: ApplyViews may next release an older failed view sharing them.
	// Loading and callbacks remain asynchronous. A failure must preserve already
	// acquired resources until Release, so a replacement can take over references.
	Acquire(req AcquireSegments)

	// Release decrements reference counts for all segments held by this view.
	// Segments whose count reaches zero will be unloaded.
	Release(req ReleaseSegments)

	// SealedPKCandidates borrows the available PK statistics from the selected
	// bindings while the caller holds the corresponding Ready view lease.
	SealedPKCandidates(key qviews.QueryViewKey, partitions []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget

	// AcquireSealedSegmentHandles acquires query lifecycle refs for selected
	// sealed segments that already reached QueryView transform readiness, then
	// waits for timetick on those exact instances before returning.
	AcquireSealedSegmentHandles(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode, timetick uint64) ([]SealedSegmentHandle, error)

	// WaitTransformVisible waits until the view-scoped TransformLogBuffer can
	// serve the QueryPlan transforming timetick boundary.
	WaitTransformVisible(ctx context.Context, key qviews.QueryViewKey, timetick uint64) error
}
