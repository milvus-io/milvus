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
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ provider.QueryPlanProvider = (*roWALAdaptorImpl)(nil)

func (w *roWALAdaptorImpl) GetMVCCTimestamp(context.Context, *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error) {
	return nil, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
}

func (w *roWALAdaptorImpl) GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (response *viewpb.GetQueryPlanResponse, err error) {
	waitDeadline := readWALWaitDeadline(ctx)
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
		target, barrier, err := w.parseQueryPlanMVCC(req)
		if err != nil {
			return nil, err
		}
		planner := queryPlanner{
			views:     w.readViews,
			resources: w.readQueries,
			resolve: func(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string) (*viewpb.QueryPlanMVCC, error) {
				return w.resolveReplicaMVCC(ctx, req, vc, target, barrier, waitDeadline)
			},
			readyWaitDeadline: waitDeadline,
			roWaitDeadline:    waitDeadline,
		}
		return planner.plan(ctx, req)
	})
}

func (w *roWALAdaptorImpl) Through() uint64 { return w.replicaBuffer.Through() }

func (w *roWALAdaptorImpl) parseQueryPlanMVCC(req *viewpb.GetQueryPlanRequest) (target, barrier uint64, err error) {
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
			return 0, 0, viewerror.NewNotPrimaryError("wal %s is not primary", w.Channel().String())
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

// Each source returns its notification under the same lock as its progress.
// No locks overlap and a change between the two snapshots wakes the next select.
// Like idle RW TimeTicks, volatile writerConfirmed updates bypass WAL fencing.
// During failover we rely on the watch switching terms or the old writer closing.
func (w *roWALAdaptorImpl) waitLogicalCovered(ctx, waitCtx context.Context, target uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		through, bufferChanged, closed := w.replicaBuffer.Progress()
		if closed || w.availableCtx.Err() != nil {
			return io.EOF
		}
		if through >= target {
			return nil
		}
		w.writerTimeTickMu.Lock()
		covered := w.writerConfirmed >= target && through >= w.writerPersisted
		if w.writerTimeTickChanged == nil {
			w.writerTimeTickChanged = make(chan struct{})
		}
		writerChanged := w.writerTimeTickChanged
		w.writerTimeTickMu.Unlock()
		if covered {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return waitCtx.Err()
		case <-w.availableCtx.Done():
			return io.EOF
		case <-bufferChanged:
		case <-writerChanged:
		}
	}
}

func (w *roWALAdaptorImpl) resolveReplicaMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string, target, barrier uint64, waitDeadline time.Time) (*viewpb.QueryPlanMVCC, error) {
	waitCtx := ctx
	if w.replicaBuffer.Through() < target {
		var cancel context.CancelFunc
		waitCtx, cancel = snview.WithROWaitDeadline(ctx, waitDeadline)
		defer cancel()
	}
	source, physical := req.GetMvcc().(*viewpb.GetQueryPlanRequest_QueryPlanMvcc)
	var err error
	if physical {
		err = w.replicaBuffer.WaitThrough(waitCtx, target)
	} else {
		err = w.waitLogicalCovered(ctx, waitCtx, target)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, io.EOF) {
			return nil, viewerror.NewOnShutdownError("query replica WAL is unavailable")
		}
		if snview.ROWaitExpired(waitCtx) {
			return nil, viewerror.NewNotPrimaryError("query replica has not reached %d for %s", target, vc)
		}
		return nil, err
	}
	if physical {
		return source.QueryPlanMvcc, nil
	}
	current, ok := w.queryMVCC.ReplicaSnapshot(vc, barrier)
	if !ok {
		return nil, viewerror.NewNotPrimaryError("query replica has no MVCC baseline for %s", vc)
	}
	return current, nil
}
