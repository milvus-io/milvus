package snview

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var errROWaitTimeout = viewerror.NewNotPrimaryError("RO WAL readiness wait timed out")

func WithROWaitDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadlineCause(ctx, deadline, errROWaitTimeout)
}

// ROWaitExpired distinguishes a local readiness timeout from caller cancellation.
func ROWaitExpired(ctx context.Context) bool {
	return context.Cause(ctx) == errROWaitTimeout
}

func (h *SNQueryViewHandler) OpenScope(ctx context.Context, scope viewquery.ReadScope) (_ *viewquery.OpenedReadScope, err error) {
	return h.OpenScopeWithWaitContext(ctx, ctx, scope)
}

// OpenScopeWithWaitContext bounds only recovery and visibility. An expired wait
// still permits a prepared view whose watermarks already cover the plan.
func (h *SNQueryViewHandler) OpenScopeWithWaitContext(ctx, waitCtx context.Context, scope viewquery.ReadScope) (_ *viewquery.OpenedReadScope, err error) {
	ts := scope.MVCC.GetGrowingTimetick()
	channel := scope.ShardID.VChannel
	if scope.SkipGrowing {
		return &viewquery.OpenedReadScope{
			Release: func() {},
			Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
				return sqscheduler.NewPinnedSegments(nil, querypb.DataScope_Streaming, ts, channel, nil, nil), nil
			},
		}, nil
	}
	timer := queryLease.Begin()
	lease, err := h.acquireView(ctx, waitCtx, scope.ShardID, scope.Version, true)
	timer.End(err)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			lease.Release()
		}
	}()
	if v := scope.SchemaVersion; v != nil && *v != lease.Meta.GetSchemaVersion() {
		return nil, viewerror.NewViewInvalidated("request schema %d does not match QueryView schema %d", *v, lease.Meta.GetSchemaVersion())
	}
	runtime, err := h.queryRuntime(qviews.QueryViewKey{ShardID: scope.ShardID, QueryViewVersion: scope.Version})
	if err != nil {
		return nil, err
	}
	timer = queryVisible.Begin()
	err = runtime.WaitMVCCVisible(waitCtx, ts, scope.MVCC.GetTransformingTimetick())
	timer.End(err)
	if err != nil {
		return nil, err
	}
	partitions, err := runtime.ResolvePartitions(lease.Meta.GetLoadInfoVersion(), selectedPartitionIDs(scope.PartitionIDs))
	if err != nil {
		return nil, err
	}
	return &viewquery.OpenedReadScope{
		Release: lease.Release,
		Pin: func(ctx context.Context, _ *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
			return pinGrowing(ctx, scope, lease.Meta.GetCollectionId(), runtime, partitions)
		},
	}, nil
}

func pinGrowing(ctx context.Context, scope viewquery.ReadScope, collectionID int64, runtime QueryRuntime, partitions []int64) (*sqscheduler.PinnedSegments, error) {
	channel := scope.ShardID.VChannel
	timer := queryHandles.Begin()
	handles, err := runtime.AcquireGrowingSegmentHandles(ctx, scope.Version.DataVersion, partitions)
	timer.End(err)
	if err != nil {
		return nil, err
	}
	release := func() {
		for _, handle := range handles {
			handle.Release()
		}
	}
	var collection *segments.Collection
	selected := make([]sqscheduler.PinnedSegment, len(handles))
	for i, handle := range handles {
		if i == 0 && scope.SchemaVersion != nil {
			collection, err = segments.NewCollectionFromCCollectionForViewQuery(handle.Collection())
			if err != nil {
				release()
				return nil, err
			}
		}
		selected[i].Segment = segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{
			CollectionID:   collectionID,
			PartitionID:    handle.PartitionID(),
			VChannel:       channel,
			ReadCollection: handle.Collection(),
		}, handle.Segment())
		if fields, ok := handle.(interface{ CanReadHitField(int64) bool }); ok {
			selected[i].CanReadHitField = fields.CanReadHitField
		}
		if pinned, ok := handle.(BorrowableGrowingSegmentHandle); ok {
			selected[i].ReadIdentity = pinned.SearchIdentity()
		}
	}
	return sqscheduler.NewPinnedSegments(collection, querypb.DataScope_Streaming, scope.MVCC.GetGrowingTimetick(), channel, selected, release), nil
}

var (
	queryLease   = stage.New("streamingNode", "query_acquire", "lease")
	queryVisible = stage.New("streamingNode", "query_acquire", "visibility_wait")
	queryHandles = stage.New("streamingNode", "query_acquire", "segment_handles")
)
