package qnview

import (
	"context"

	"github.com/pingcap/failpoint"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

func (h *QNQueryViewHandler) OpenScope(ctx context.Context, scope viewquery.ReadScope) (_ *viewquery.OpenedReadScope, err error) {
	timer := queryLease.Begin()
	lease, err := h.AcquireReadyView(ctx, scope.ShardID, scope.Version)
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
	key := qviews.QueryViewKey{ShardID: scope.ShardID, QueryViewVersion: scope.Version}
	ts := scope.MVCC.GetTransformingTimetick()
	timer = queryVisible.Begin()
	err = h.segMgr.WaitTransformVisible(ctx, key, ts)
	timer.End(err)
	if err != nil {
		return nil, err
	}
	view := qviews.FilterSelectedSegments(filterQueryNodeViewByPartitions(lease.View, scope.PartitionIDs), scope.Selection)
	return &viewquery.OpenedReadScope{
		Local:   optimizer.LocalSegmentScope{Key: key, Partitions: view.GetPartitions()},
		Release: lease.Release,
		Pin: func(ctx context.Context, selection *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
			return h.pinSealed(ctx, key, qviews.FilterSelectedSegments(view, selection), ts)
		},
	}, nil
}

func (h *QNQueryViewHandler) pinSealed(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode, ts uint64) (*sqscheduler.PinnedSegments, error) {
	timer := queryHandles.Begin()
	handles, err := h.segMgr.AcquireSealedSegmentHandles(ctx, key, view, ts)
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
		read, ok := handle.Segment().(ReadableSealedSegment)
		if !ok {
			release()
			return nil, merr.WrapErrServiceInternalMsg("querynode QueryView segment %d is not readable", handle.ID())
		}
		if i == 0 {
			collection = read.Collection()
		}
		selected[i].Segment = read.QuerySegment()
		if id := SearchReadIdentity(handle); id != (SegmentReadIdentity{}) {
			selected[i].ReadIdentity = id
			failpoint.Inject("pinPKLookupRead", func(value failpoint.Value) {
				if id.read != nil {
					pklookupfixture.PinRead(ctx, value, pklookupfixture.Handle{
						Trace: trace.SpanContextFromContext(ctx).TraceID().String(),
						View:  key.String(), Timestamp: ts, Segment: handle.ID(), Manifest: id.read.manifest,
					})
				}
			})
		}
	}
	return sqscheduler.NewPinnedSegments(collection, querypb.DataScope_Historical, ts, key.ShardID.VChannel, selected, release), nil
}

var (
	queryLease   = stage.New("queryNode", "query_acquire", "lease")
	queryVisible = stage.New("queryNode", "query_acquire", "visibility_wait")
	queryHandles = stage.New("queryNode", "query_acquire", "segment_handles")
)
