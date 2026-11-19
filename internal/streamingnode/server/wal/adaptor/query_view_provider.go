package adaptor

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	_ snview.QueryViewHandlerProvider = (*walAdaptorImpl)(nil)
	_ viewquery.TaskProvider          = (*walAdaptorImpl)(nil)
	_ viewquery.SegmentHandleProvider = (*walAdaptorImpl)(nil)
	_ viewquery.TaskProvider          = (*roWALAdaptorImpl)(nil)
	_ viewquery.SegmentHandleProvider = (*roWALAdaptorImpl)(nil)
)

func (w *walAdaptorImpl) QueryViewHandler() worknodehandler.QueryViewHandler {
	if w.replicaViews != nil {
		return w.replicaViews
	}
	return w.queryViewHandler
}

func (w *walAdaptorImpl) Statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	h, err := w.queryViewTaskHandler(qviews.FromProtoShardID(req.GetShardId()))
	if err != nil {
		return 0, err
	}
	return h.Statistics(ctx, req)
}

func (w *walAdaptorImpl) AcquireSearchSegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.SearchRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.SearchSegmentTasks, error) {
	h, err := w.queryViewTaskHandler(shardID)
	if err != nil {
		return nil, err
	}
	return h.AcquireSearchSegmentTasks(ctx, shardID, version, mvcc, req, selection)
}

func (w *walAdaptorImpl) AcquireQuerySegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.RetrieveRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.QuerySegmentTasks, error) {
	h, err := w.queryViewTaskHandler(shardID)
	if err != nil {
		return nil, err
	}
	return h.AcquireQuerySegmentTasks(ctx, shardID, version, mvcc, req, selection)
}

func (w *walAdaptorImpl) queryViewTaskHandler(shardID qviews.ShardID) (*snview.SNQueryViewHandler, error) {
	if !w.IsAvailable() {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	if funcutil.ToPhysicalChannel(shardID.VChannel) != w.Channel().Name {
		return nil, viewerror.NewViewNotFound("query view shard %s is not on wal %s", shardID.String(), w.Channel().String())
	}
	if w.queryViewHandler == nil {
		return nil, viewerror.NewViewNotFound("query view handler is unavailable")
	}
	return w.queryViewHandler, nil
}

func (w *walAdaptorImpl) OpenScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	return openQueryViewScope(ctx, w.lifetime, w.availableCtx, func() (*snview.SNQueryViewHandler, error) {
		return w.queryViewTaskHandler(scope.ShardID)
	}, scope)
}

func openQueryViewScope(
	ctx context.Context,
	lifetime *typeutil.Lifetime,
	availableCtx context.Context,
	handler func() (*snview.SNQueryViewHandler, error),
	scope viewquery.ReadScope,
) (*viewquery.OpenedReadScope, error) {
	if !lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	h, err := handler()
	if err != nil {
		lifetime.Done()
		return nil, err
	}
	opened, err := whileWALAvailable(ctx, availableCtx, func(ctx context.Context) (*viewquery.OpenedReadScope, error) {
		return h.OpenScope(ctx, scope)
	})
	if err != nil {
		lifetime.Done()
		return nil, err
	}
	release, pin := opened.Release, opened.Pin
	opened.Release = func() {
		release()
		lifetime.Done()
	}
	opened.Pin = func(ctx context.Context, selection *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		return whileWALAvailable(ctx, availableCtx, func(ctx context.Context) (*sqscheduler.PinnedSegments, error) {
			return pin(ctx, selection)
		})
	}
	return opened, nil
}

// Both opening a scope and pinning its segments may wait for the retiring WAL.
func whileWALAvailable[T any](caller, available context.Context, read func(context.Context) (T, error)) (zero T, _ error) {
	if err := context.Cause(caller); err != nil {
		return zero, err
	}
	if available.Err() != nil {
		return zero, viewerror.NewOnShutdownError("query view WAL is unavailable")
	}
	ctx, cancel := contextutil.MergeContext(caller, available)
	defer cancel()
	out, err := read(ctx)
	if errors.Is(err, context.Canceled) {
		if cause := context.Cause(caller); cause != nil {
			return zero, cause
		}
		if available.Err() != nil {
			return zero, viewerror.NewOnShutdownError("query view WAL is unavailable")
		}
	}
	return out, err
}

func (w *roWALAdaptorImpl) Statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	h, err := w.queryViewTaskHandler(qviews.FromProtoShardID(req.GetShardId()))
	if err != nil {
		return 0, err
	}
	return h.Statistics(ctx, req)
}

func (w *roWALAdaptorImpl) AcquireSearchSegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.SearchRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.SearchSegmentTasks, error) {
	h, err := w.queryViewTaskHandler(shardID)
	if err != nil {
		return nil, err
	}
	return h.AcquireSearchSegmentTasks(ctx, shardID, version, mvcc, req, selection)
}

func (w *roWALAdaptorImpl) AcquireQuerySegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.RetrieveRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.QuerySegmentTasks, error) {
	h, err := w.queryViewTaskHandler(shardID)
	if err != nil {
		return nil, err
	}
	return h.AcquireQuerySegmentTasks(ctx, shardID, version, mvcc, req, selection)
}

func (w *roWALAdaptorImpl) OpenScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	return openQueryViewScope(ctx, w.lifetime, w.availableCtx, func() (*snview.SNQueryViewHandler, error) {
		return w.queryViewTaskHandler(scope.ShardID)
	}, scope)
}

func (w *roWALAdaptorImpl) queryViewTaskHandler(shardID qviews.ShardID) (*snview.SNQueryViewHandler, error) {
	if !w.IsAvailable() {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	if funcutil.ToPhysicalChannel(shardID.VChannel) != w.Channel().Name {
		return nil, viewerror.NewViewNotFound("query view shard %s is not on wal %s", shardID.String(), w.Channel().String())
	}
	if w.readViews == nil {
		return nil, viewerror.NewViewNotFound("query view handler is unavailable")
	}
	return w.readViews, nil
}
