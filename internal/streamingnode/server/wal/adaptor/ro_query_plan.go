package adaptor

import (
	"context"
	"io"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ provider.QueryPlanProvider = (*roWALAdaptorImpl)(nil)

func (w *roWALAdaptorImpl) GetMVCCTimestamp(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
}

type roQuery struct{ reader *roWALAdaptorImpl }

func (w *roWALAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	return roQuery{w}.plan(ctx, req)
}

func (q roQuery) plan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	totalTimer := planTotal.Begin()
	defer totalTimer.EndError(&err)
	w := q.reader
	deadline := readWALWaitDeadline(ctx)
	target, barrier, err := q.parseQueryPlanMVCC(req)
	if err != nil {
		return nil, err
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	return whileWALAvailable(ctx, w.availableCtx, func(planCtx context.Context) (*viewpb.GetQueryPlanResponse, error) {
		if w.readQueries == nil {
			return nil, viewerror.NewViewNotFound("query view read resources are unavailable")
		}
		waitCtx, cancel := context.WithDeadlineCause(planCtx, deadline, errLocalReadWaitTimeout)
		defer cancel()
		planner := queryPlanner{
			views: w.readViews, resources: w.readQueries,
			resolve: func(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string) (*viewpb.QueryPlanMVCC, error) {
				return q.resolve(ctx, waitCtx, req, vc, target, barrier)
			},
		}
		resp, err := planner.plan(planCtx, planWait{ready: waitCtx, progress: waitCtx}, req)
		if err = q.mapPlanError(ctx, err); err != nil {
			return nil, err
		}
		return resp, nil
	})
}

func (q roQuery) openScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	w := q.reader
	deadline := readWALWaitDeadline(ctx)
	return w.withReadLifetime(ctx, w.availableCtx, func(scopeCtx context.Context) (*viewquery.OpenedReadScope, error) {
		if err := w.validateViewScope(w.readViews, scope); err != nil {
			return nil, q.mapScopeError(ctx, err)
		}
		waitCtx, cancel := context.WithDeadlineCause(scopeCtx, deadline, errLocalReadWaitTimeout)
		defer cancel()
		var opened *viewquery.OpenedReadScope
		var err error
		// A just-committed Strong plan may be ahead of the writer heartbeat.
		if floor := max(scope.MVCC.GetGrowingTimetick(), scope.MVCC.GetTransformingTimetick()); !scope.SkipGrowing && floor > 0 {
			err = q.waitThrough(waitCtx, floor)
		}
		if err == nil {
			opened, err = w.readViews.OpenScopeWithWaitContext(scopeCtx, waitCtx, scope)
		}
		if err = q.mapScopeError(ctx, readWaitError(scopeCtx, waitCtx, err)); err != nil {
			if opened != nil {
				opened.Release()
			}
			return nil, err
		}
		return opened, nil
	})
}

var errMissingBaseline = errors.New("query replica has no MVCC baseline")

func (q roQuery) mapPlanError(ctx context.Context, err error) error {
	if err == errMissingBaseline {
		err = viewerror.NewNotPrimaryError("%s", err)
	}
	return q.mapReadError(ctx, err)
}

func (q roQuery) mapScopeError(ctx context.Context, err error) error {
	if err != nil {
		ve := viewerror.AsViewError(err)
		if ve.IsViewNotFound() || ve.IsViewInvalidated() {
			err = viewerror.NewNotPrimaryError("query replica lacks serving view")
		}
	}
	return q.mapReadError(ctx, err)
}

func (q roQuery) mapReadError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if q.reader.availableCtx.Err() != nil {
		return viewerror.NewOnShutdownError("query replica WAL is unavailable")
	}
	if err == errLocalReadWaitTimeout {
		return viewerror.NewNotPrimaryError("%s", err)
	}
	return err
}

func (q roQuery) waitThrough(ctx context.Context, target uint64) error {
	err := q.reader.replicaBuffer.WaitThrough(ctx, target)
	if errors.Is(err, io.EOF) {
		return viewerror.NewOnShutdownError("query replica WAL is unavailable")
	}
	return err
}

func (q roQuery) parseQueryPlanMVCC(req *viewpb.GetQueryPlanRequest) (target, barrier uint64, err error) {
	switch source := req.GetMvcc().(type) {
	case *viewpb.GetQueryPlanRequest_QueryPlanMvcc:
		target = max(source.QueryPlanMvcc.GetGrowingTimetick(), source.QueryPlanMvcc.GetTransformingTimetick())
	case *viewpb.GetQueryPlanRequest_BarrierMvcc:
		barrier = source.BarrierMvcc
		if barrier == 0 {
			return 0, 0, viewerror.NewUnknownError("query barrier timestamp is zero")
		}
		target = barrier
	case *viewpb.GetQueryPlanRequest_ConsistencyLevel:
		switch source.ConsistencyLevel {
		case commonpb.ConsistencyLevel_Strong:
			return 0, 0, viewerror.NewNotPrimaryError("wal %s is not primary", q.reader.Channel().String())
		case commonpb.ConsistencyLevel_Bounded, commonpb.ConsistencyLevel_Session:
			target = max(req.GetLegacySearchRequest().GetGuaranteeTimestamp(), req.GetLegacyRetrieveRequest().GetGuaranteeTimestamp())
			if source.ConsistencyLevel == commonpb.ConsistencyLevel_Bounded && target == 0 {
				grace := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
				if grace <= 0 {
					return 0, 0, viewerror.NewNotPrimaryError("bounded reads require a guarantee timestamp or positive grace")
				}
				target = tsoutil.ComposeTSByTime(time.Now().Add(-grace))
			}
		case commonpb.ConsistencyLevel_Eventually, commonpb.ConsistencyLevel_Customized:
		// A nonzero Customized timestamp arrives as BarrierMvcc.
		default:
			return 0, 0, viewerror.NewUnknownError("unknown query consistency level %d", source.ConsistencyLevel)
		}
	default:
		return 0, 0, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
	return target, barrier, nil
}

func (q roQuery) resolve(ctx, waitCtx context.Context, req *viewpb.GetQueryPlanRequest, vc string, target, barrier uint64) (*viewpb.QueryPlanMVCC, error) {
	w := q.reader
	if source, physical := req.GetMvcc().(*viewpb.GetQueryPlanRequest_QueryPlanMvcc); physical {
		if err := q.waitThrough(waitCtx, target); err != nil {
			return nil, readWaitError(ctx, waitCtx, err)
		}
		return source.QueryPlanMvcc, nil
	}
	if err := w.writerClock.WaitCovered(ctx, waitCtx, w.replicaBuffer, target); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, viewerror.NewOnShutdownError("query replica WAL is unavailable")
		}
		return nil, readWaitError(ctx, waitCtx, err)
	}
	current, ok := w.replicaBuffer.QuerySnapshot(vc, barrier)
	if !ok {
		return nil, errMissingBaseline
	}
	return &viewpb.QueryPlanMVCC{GrowingTimetick: current.GrowingTimetick, TransformingTimetick: current.TransformingTimetick}, nil
}
