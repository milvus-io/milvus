package adaptor

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (w *walAdaptorImpl) GetLatestQueryPlanMVCC(ctx context.Context, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	callerCtx := ctx
	ctx, done, err := w.admitQuery(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	mvcc, err := w.latestQueryPlanMVCC(ctx, vchannel)
	if errors.Is(err, context.Canceled) && callerCtx.Err() == nil && ctx.Err() != nil {
		return nil, viewerror.NewOnShutdownError("query mvcc WAL is unavailable")
	}
	return mvcc, err
}

// Seal cancels waits on this writer before draining admission for handoff.
func (w *walAdaptorImpl) admitQuery(ctx context.Context) (context.Context, func(), error) {
	if !w.writeAdmission.Enter() {
		return nil, nil, viewerror.NewNotPrimaryError("WAL writer was sealed")
	}
	owner := w.writerCtx
	if owner == nil {
		owner = w.availableCtx
	}
	ctx, cancel := contextutil.MergeContext(ctx, owner)
	return ctx, func() {
		cancel()
		w.writeAdmission.Leave()
	}, nil
}

func (w *walAdaptorImpl) latestQueryPlanMVCC(ctx context.Context, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	manager := w.param.MVCCManager.QueryMVCC()
	minimum := manager.Minimum(vchannel, true)
	currentMVCC, ready := manager.Snapshot(vchannel, minimum)
	if !ready {
		resource.Resource().TimeTickInspector().TriggerSync(w.Channel(), w.readSide != nil)
		var err error
		currentMVCC, err = manager.WaitSnapshot(ctx, vchannel, minimum)
		if err != nil {
			if errors.Is(err, merr.ErrChannelNotFound) {
				return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
			}
			return nil, err
		}
	}
	if currentMVCC.GrowingTimetick == 0 && currentMVCC.TransformingTimetick == 0 {
		return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
	}
	mlog.Debug(ctx, "query view latest mvcc resolved",
		mlog.FieldVChannel(vchannel),
		mlog.Uint64("growingTimeTick", currentMVCC.GrowingTimetick),
		mlog.Uint64("transformingTimeTick", currentMVCC.TransformingTimetick),
		mlog.Uint64("minimumPrefix", minimum),
	)
	return &viewpb.QueryPlanMVCC{
		GrowingTimetick:      currentMVCC.GrowingTimetick,
		TransformingTimetick: currentMVCC.TransformingTimetick,
	}, nil
}

func (w *walAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	readyWaitDeadline := readWALWaitDeadline(ctx)
	totalTimer := planTotal.Begin()
	defer totalTimer.EndError(&err)
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, viewerror.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()

	// A pending barrier must not hold WAL shutdown waiting for progress from
	// the owner that is being fenced or replaced.
	callerCtx := ctx
	ctx, done, err := w.admitQuery(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	defer func() {
		// Retiring a WAL cancels its pending waits, not the caller's request.
		// Preserve caller cancellation; otherwise let the client replan on
		// the replacement owner through the existing shutdown retry path.
		if errors.Is(err, context.Canceled) && callerCtx.Err() == nil && ctx.Err() != nil {
			response = nil
			err = viewerror.NewOnShutdownError("query plan WAL is unavailable")
		}
	}()

	planner := queryPlanner{views: w.queryViewHandler, resolve: w.resolveQueryPlanMVCC}
	if w.readSide != nil {
		planner.resources = w.readSide.readQueries
	} else if w.viewResourceManager != nil {
		planner.resources = w.viewResourceManager
	}
	response, err = planner.plan(ctx, planWait{ready: readyWaitDeadline}, req)
	if err == errLocalReadWaitTimeout {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, viewerror.NewViewNotFound("query view is not ready")
	}
	return response, err
}

func (w *walAdaptorImpl) GetMVCCTimestamp(ctx context.Context, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	if req == nil || req.GetVchannel() == "" {
		return nil, viewerror.NewUnknownError("mvcc request misses vchannel")
	}
	if w.Channel().AccessMode != types.AccessModeRW {
		return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
	}
	mvcc, err := w.GetLatestQueryPlanMVCC(ctx, req.GetVchannel())
	if err != nil {
		return nil, err
	}
	return &viewpb.GetMVCCTimestampResponse{Mvcc: mvcc}, nil
}

func (w *walAdaptorImpl) resolveQueryPlanMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vchannel string) (*viewpb.QueryPlanMVCC, error) {
	switch mvcc := req.GetMvcc().(type) {
	case *viewpb.GetQueryPlanRequest_BarrierMvcc:
		return w.resolveBarrierMVCC(ctx, vchannel, mvcc.BarrierMvcc)
	case *viewpb.GetQueryPlanRequest_QueryPlanMvcc:
		return mvcc.QueryPlanMvcc, nil
	case *viewpb.GetQueryPlanRequest_ConsistencyLevel:
		if w.Channel().AccessMode != types.AccessModeRW {
			return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
		}
		return w.latestQueryPlanMVCC(ctx, vchannel)
	default:
		return nil, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
}

func (w *walAdaptorImpl) resolveBarrierMVCC(ctx context.Context, vchannel string, barrier uint64) (*viewpb.QueryPlanMVCC, error) {
	if w.Channel().AccessMode != types.AccessModeRW {
		return nil, viewerror.NewNotPrimaryError("query barrier requires the primary WAL")
	}
	if barrier == 0 {
		return nil, viewerror.NewUnknownError("query barrier timestamp is zero")
	}
	current, ready := w.param.MVCCManager.QueryMVCC().SnapshotAt(vchannel, barrier)
	if ready {
		if current.GrowingTimetick == 0 && current.TransformingTimetick == 0 {
			return nil, viewerror.NewViewNotFound("query mvcc for vchannel %s is unavailable", vchannel)
		}
		return &viewpb.QueryPlanMVCC{
			GrowingTimetick:      current.GrowingTimetick,
			TransformingTimetick: current.TransformingTimetick,
		}, nil
	}
	// Wait for the allocator before registering shared sync work. An
	// unallocated future timestamp must only hold this request, not the
	// PChannel's ordinary or persisted TimeTick sync. GetQueryPlan merges
	// caller and WAL-owner cancellation into ctx; keep the requested B intact.
	if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, barrier); err != nil {
		return nil, err
	}
	if err := resource.Resource().TimeTickInspector().EnsureBarrier(ctx, w.Channel(), vchannel, barrier); err != nil {
		if se := status.AsStreamingError(err); se.IsOnShutdown() || se.IsFenced() {
			return nil, viewerror.NewOnShutdownError("query barrier WAL is unavailable")
		}
		return nil, err
	}
	return &viewpb.QueryPlanMVCC{GrowingTimetick: barrier, TransformingTimetick: barrier}, nil
}
