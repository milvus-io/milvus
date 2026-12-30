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
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	_ viewquery.SegmentHandleProvider = (*roWALAdaptorImpl)(nil)
	_ snview.QueryViewHandlerProvider = (*walAdaptorImpl)(nil)
	_ viewquery.SegmentHandleProvider = (*walAdaptorImpl)(nil)
)

func (w *walAdaptorImpl) QueryViewHandler() worknodehandler.QueryViewHandler {
	if w.replicaViews != nil {
		return w.replicaViews
	}
	return w.queryViewHandler
}

func (w *walAdaptorImpl) queryViewTaskHandler(shardID qviews.ShardID) (*snview.SNQueryViewHandler, error) {
	if !w.IsAvailable() || (w.writerCtx != nil && w.writerCtx.Err() != nil) {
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
	if w.readSide != nil {
		r := w.readSide
		return r.withReadLifetime(ctx, r.availableCtx, func(scopeCtx context.Context) (*viewquery.OpenedReadScope, error) {
			return r.openViewScope(scopeCtx, scopeCtx, r.readViews, scope)
		})
	}
	h, err := w.queryViewTaskHandler(scope.ShardID)
	if err != nil {
		return nil, err
	}
	available := w.availableCtx
	if w.writerCtx != nil {
		available = w.writerCtx
	}
	return w.withReadLifetime(ctx, available, func(ctx context.Context) (*viewquery.OpenedReadScope, error) {
		return h.OpenScope(ctx, scope)
	})
}

func (w *roWALAdaptorImpl) OpenScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	return roQuery{w}.openScope(ctx, scope)
}

func (w *roWALAdaptorImpl) openViewScope(ctx, waitCtx context.Context, h *snview.SNQueryViewHandler, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	if err := w.validateViewScope(h, scope); err != nil {
		return nil, err
	}
	return h.OpenScopeWithWaitContext(ctx, waitCtx, scope)
}

func (w *roWALAdaptorImpl) validateViewScope(h *snview.SNQueryViewHandler, scope viewquery.ReadScope) error {
	if h == nil || funcutil.ToPhysicalChannel(scope.ShardID.VChannel) != w.Channel().Name {
		return viewerror.NewViewNotFound("query view shard %s is unavailable", scope.ShardID.String())
	}
	return nil
}

func (w *roWALAdaptorImpl) withReadLifetime(ctx, available context.Context, open func(context.Context) (*viewquery.OpenedReadScope, error)) (*viewquery.OpenedReadScope, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	opened, err := whileWALAvailable(ctx, available, open)
	if err != nil {
		w.lifetime.Done()
		return nil, err
	}
	release, pin := opened.Release, opened.Pin
	opened.Release = func() {
		release()
		w.lifetime.Done()
	}
	opened.Pin = func(ctx context.Context, selection *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		return whileWALAvailable(ctx, available, func(ctx context.Context) (*sqscheduler.PinnedSegments, error) {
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
