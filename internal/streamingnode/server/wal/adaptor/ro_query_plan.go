package adaptor

import (
	"context"
	"io"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ provider.QueryPlanProvider = (*roWALAdaptorImpl)(nil)

// Bound replica readiness waits without shortening the caller's execution deadline.
var roQueryPlanWaitBudget = time.Second

func (w *roWALAdaptorImpl) GetMVCCTimestamp(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
}

func (w *roWALAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	totalTimer := planTotal.Begin()
	defer totalTimer.EndError(&err)
	if level, ok := req.GetMvcc().(*viewpb.GetQueryPlanRequest_ConsistencyLevel); ok && level.ConsistencyLevel == commonpb.ConsistencyLevel_Strong {
		return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	return whileWALAvailable(ctx, w.availableCtx, func(ctx context.Context) (*viewpb.GetQueryPlanResponse, error) {
		if w.readQueries == nil {
			return nil, viewerror.NewViewNotFound("query view read resources are unavailable")
		}
		planner := queryPlanner{
			views: w.readViews, resources: w.readQueries, resolve: w.resolveQueryPlanMVCC,
			recoveryWaitBudget: roQueryPlanWaitBudget,
		}
		return planner.plan(ctx, req, w)
	})
}

func (w *roWALAdaptorImpl) Through() uint64 { return w.replicaBuffer.Through() }

func (w *roWALAdaptorImpl) resolveQueryPlanMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string) (*viewpb.QueryPlanMVCC, error) {
	var floor, barrier uint64
	switch source := req.GetMvcc().(type) {
	case *viewpb.GetQueryPlanRequest_QueryPlanMvcc:
		floor = max(source.QueryPlanMvcc.GetGrowingTimetick(), source.QueryPlanMvcc.GetTransformingTimetick())
	case *viewpb.GetQueryPlanRequest_BarrierMvcc:
		barrier = source.BarrierMvcc
		if barrier == 0 {
			return nil, viewerror.NewUnknownError("query barrier timestamp is zero")
		}
		floor = barrier
	case *viewpb.GetQueryPlanRequest_ConsistencyLevel:
		switch source.ConsistencyLevel {
		case commonpb.ConsistencyLevel_Strong:
			return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
		case commonpb.ConsistencyLevel_Bounded:
			if !w.canServeBounded() {
				return nil, viewerror.NewNotPrimaryError("query replica cannot serve bounded reads for %s", vc)
			}
		case commonpb.ConsistencyLevel_Session:
			floor = max(req.GetLegacySearchRequest().GetGuaranteeTimestamp(), req.GetLegacyRetrieveRequest().GetGuaranteeTimestamp())
		case commonpb.ConsistencyLevel_Eventually, commonpb.ConsistencyLevel_Customized:
			// A nonzero Customized timestamp arrives as BarrierMvcc.
		default:
			return nil, viewerror.NewUnknownError("unknown query consistency level %d", source.ConsistencyLevel)
		}
	default:
		return nil, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
	if floor > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, roQueryPlanWaitBudget)
		err := w.replicaBuffer.WaitThrough(waitCtx, floor)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, viewerror.NewNotPrimaryError("query replica has not reached %d for %s", floor, vc)
			}
			if errors.Is(err, io.EOF) {
				return nil, viewerror.NewOnShutdownError("query replica WAL is unavailable")
			}
			return nil, err
		}
	}
	if source, ok := req.GetMvcc().(*viewpb.GetQueryPlanRequest_QueryPlanMvcc); ok {
		return source.QueryPlanMvcc, nil
	}
	current, ok := w.queryMVCC.ReplicaSnapshot(vc, barrier)
	if !ok {
		return nil, viewerror.NewNotPrimaryError("query replica has no MVCC baseline for %s", vc)
	}
	return current, nil
}
