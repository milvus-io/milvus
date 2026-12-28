package adaptor

import (
	"context"
	"io"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ provider.QueryPlanProvider = (*roWALAdaptorImpl)(nil)

// Only RW uses the zero time. A zero budget gives RO an immediate deadline.
func roWALWaitDeadline(ctx context.Context) time.Time {
	budget := roWALWaitBudget(ctx)
	return time.Now().Add(budget)
}

// Reserve at least half of the caller's remaining time for fallback and execution.
func roWALWaitBudget(ctx context.Context) time.Duration {
	cfg := paramtable.Get()
	multiplier := cfg.QueryViewCfg.ROWaitTimeTickMultiplier.GetAsFloat()
	tickInterval := cfg.ProxyCfg.TimeTickInterval.GetAsDuration(time.Millisecond)
	if multiplier <= 0 || tickInterval <= 0 {
		return 0
	}
	configured := time.Duration(multiplier * float64(tickInterval))
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0
		}
		return min(configured, remaining/2)
	}
	return configured
}

func (w *roWALAdaptorImpl) GetMVCCTimestamp(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
}

func (w *roWALAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	waitDeadline := roWALWaitDeadline(ctx)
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
		if _, _, err := w.admitQueryPlanMVCC(req, req.GetShardId().GetVchannel()); err != nil {
			return nil, err
		}
		planner := queryPlanner{
			views: w.readViews, resources: w.readQueries,
			resolve: func(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string) (*viewpb.QueryPlanMVCC, error) {
				return w.resolveQueryPlanMVCC(ctx, req, vc, waitDeadline)
			},
			roWaitDeadline: waitDeadline,
			skipFeedback:   true,
		}
		return planner.plan(ctx, req)
	})
}

func (w *roWALAdaptorImpl) Through() uint64 { return w.replicaBuffer.Through() }

func (w *roWALAdaptorImpl) parseQueryPlanMVCC(req *viewpb.GetQueryPlanRequest) (floor, barrier uint64, bounded bool, err error) {
	switch source := req.GetMvcc().(type) {
	case *viewpb.GetQueryPlanRequest_QueryPlanMvcc:
		floor = max(source.QueryPlanMvcc.GetGrowingTimetick(), source.QueryPlanMvcc.GetTransformingTimetick())
	case *viewpb.GetQueryPlanRequest_BarrierMvcc:
		barrier = source.BarrierMvcc
		if barrier == 0 {
			return 0, 0, false, viewerror.NewUnknownError("query barrier timestamp is zero")
		}
		floor = barrier
	case *viewpb.GetQueryPlanRequest_ConsistencyLevel:
		switch source.ConsistencyLevel {
		case commonpb.ConsistencyLevel_Strong:
			return 0, 0, false, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
		case commonpb.ConsistencyLevel_Bounded:
			bounded = true
		case commonpb.ConsistencyLevel_Session:
			floor = max(req.GetLegacySearchRequest().GetGuaranteeTimestamp(), req.GetLegacyRetrieveRequest().GetGuaranteeTimestamp())
		case commonpb.ConsistencyLevel_Eventually, commonpb.ConsistencyLevel_Customized:
			// A nonzero Customized timestamp arrives as BarrierMvcc.
		default:
			return 0, 0, false, viewerror.NewUnknownError("unknown query consistency level %d", source.ConsistencyLevel)
		}
	default:
		return 0, 0, false, viewerror.NewUnknownError("query plan request misses mvcc source")
	}
	return floor, barrier, bounded, nil
}

// Check before pinning a View and again at resolution because a heartbeat can
// expire during recovery. Only wait for a missing prefix the writer has persisted.
func (w *roWALAdaptorImpl) admitQueryPlanMVCC(req *viewpb.GetQueryPlanRequest, vc string) (floor, barrier uint64, err error) {
	floor, barrier, bounded, err := w.parseQueryPlanMVCC(req)
	if err != nil {
		return 0, 0, err
	}
	if bounded && !w.canServeBounded() {
		return 0, 0, viewerror.NewNotPrimaryError("query replica cannot serve bounded reads for %s", vc)
	}
	if floor > 0 && w.replicaBuffer != nil && w.replicaBuffer.Through() < floor && w.writerPersistedTimeTick() < floor {
		return 0, 0, viewerror.NewNotPrimaryError("query replica has not reached %d for %s", floor, vc)
	}
	return floor, barrier, nil
}

func (w *roWALAdaptorImpl) resolveQueryPlanMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string, waitDeadline time.Time) (*viewpb.QueryPlanMVCC, error) {
	floor, barrier, err := w.admitQueryPlanMVCC(req, vc)
	if err != nil {
		return nil, err
	}
	if floor > 0 {
		waitCtx := ctx
		if w.replicaBuffer.Through() < floor {
			var cancel context.CancelFunc
			waitCtx, cancel = snview.WithROWaitDeadline(ctx, waitDeadline)
			defer cancel()
		}
		// WaitThrough checks EOF even on the already-covered fast path.
		err := w.replicaBuffer.WaitThrough(waitCtx, floor)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) && snview.ROWaitExpired(waitCtx) {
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
