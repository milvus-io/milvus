package qvresource

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var _ qnview.PhysicalSegmentPreparer = (*queryViewPhysicalSegmentLoader)(nil)

func (l *queryViewPhysicalSegmentLoader) PrepareBase(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) (_ qnview.PreparedBaseLoad, err error) {
	real, ok := l.loader.(realQVSegmentLoader)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires a native physical loader")
	}
	if err := validatePhysicalPreparation(info, collection); err != nil {
		return nil, err
	}
	info, err = segments.PrepareSegmentLoadInfo(info, collection.Schema())
	if err != nil {
		return nil, err
	}
	started := time.Now()
	loaded, err := real.NewSegment(ctx, collection, info)
	transferred := false
	p := &preparedBaseLoad{loader: real, segment: loaded, info: info, cleanupCtx: context.WithoutCancel(ctx)}
	if err == nil {
		defer func() {
			if !transferred {
				p.Close()
			}
		}()
	}
	physicalnewsegmentStage.Observe(time.Since(started), stage.Outcome(err))
	if timing := segments.PhysicalLoadTimingFromContext(ctx); timing != nil {
		timing.NewSegment = time.Since(started)
	}
	if err != nil {
		return nil, err
	}
	local, err := asQVLocalSegment(loaded)
	if err != nil {
		return nil, err
	}
	p.collection = collection.Collection()
	if info.GetLevel() == datapb.SegmentLevel_L0 {
		seg, ok := local.segment.(*segments.LocalSegment)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("L0 preparation requires a local segment")
		}
		p.l0, err = segments.PreparePhysicalRead(ctx, real.loader, seg, nil, info, p.collection, true)
	} else {
		p.plan, err = segments.PreparePhysicalLoad(ctx, real.loader, local.segment, info)
	}
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}

func validatePhysicalPreparation(info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) error {
	if info == nil || collection == nil || collection.Collection() == nil {
		return merr.WrapErrServiceInternalMsg("query view preparation requires load info and a local collection")
	}
	return nil
}

type preparedBaseLoad struct {
	loader                        realQVSegmentLoader
	segment                       qvLoadedSegment
	info                          *querypb.SegmentLoadInfo
	plan                          *segments.PreparedPhysicalLoad
	l0                            *segments.PreparedPhysicalRead
	collection                    *segments.Collection
	cleanupCtx                    context.Context
	consumed, closed, transferred bool
}

func (p *preparedBaseLoad) Admit(ctx context.Context) (loadscheduler.Admission, bool, error) {
	if p.closed || p.consumed {
		return nil, false, merr.WrapErrServiceInternalMsg("cannot admit a closed or consumed query view base")
	}
	if p.l0 != nil {
		return p.l0.Admit(ctx)
	}
	admission, retry, err := p.plan.Admit(ctx)
	return admission, retry, err
}

func (p *preparedBaseLoad) Execute(ctx context.Context) (qnview.TransformSegment, segments.ReadState, error) {
	if p.closed || p.consumed {
		return nil, nil, merr.WrapErrServiceInternalMsg("query view base has already executed or closed")
	}
	p.consumed = true
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	timing := segments.PhysicalLoadTimingFromContext(ctx)
	loadCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	loadPK := func(lazy bool) (err error) {
		started := time.Now()
		defer func() {
			if err != nil {
				cancel(err)
			}
			duration := time.Since(started)
			physicalpkStage.Observe(duration, stage.Outcome(err))
			if timing != nil {
				timing.PKCandidate = duration
			}
		}()
		defer recoverPhysicalCompanion(loadCtx, "PK", &err)
		return p.loader.LoadPKCandidate(loadCtx, p.segment, p.info, lazy)
	}
	var read segments.ReadState
	defer func() {
		if !p.transferred && read != nil {
			if p.l0 != nil {
				p.l0.Close()
			}
			read.ReleaseReadState()
		}
	}()
	if p.l0 != nil {
		if err := loadPK(p.l0.LazyPK()); err != nil {
			return nil, nil, err
		}
		var err error
		read, err = p.l0.Execute(ctx)
		if err != nil {
			return nil, nil, err
		}
	} else {
		var group errgroup.Group
		group.Go(func() error { return loadPK(p.plan.LazyPK()) })
		// Native execution (including direct delta CGo) stays on the LoadPool's
		// locked OS thread. Only PK preparation runs in a companion goroutine.
		nativeErr := func() (err error) {
			defer recoverPhysicalCompanion(loadCtx, "segment", &err)
			return p.plan.Execute(loadCtx)
		}()
		if nativeErr != nil {
			cancel(nativeErr)
		}
		// Cancellation carries the first failure, rather than whichever sibling
		// happens to return first after seeing context.Canceled.
		_ = group.Wait()
		if err := context.Cause(loadCtx); err != nil {
			return nil, nil, err
		}
	}
	if err := p.loader.FinalizeLoad(p.segment); err != nil {
		return nil, nil, err
	}
	if p.l0 == nil {
		var err error
		read, err = p.loader.PinInitialReadState(ctx, p.segment, p.info, p.collection)
		if err != nil {
			return nil, nil, err
		}
	}
	result := newQueryViewTransformSegment(p.segment, qvSegmentVChannel(p.info), qvSegmentTransformStartAfter(p.info))
	p.transferred = true
	return result, read, nil
}

func (p *preparedBaseLoad) Close() {
	if p.closed {
		return
	}
	p.closed = true
	if p.l0 != nil {
		p.l0.Close()
	}
	if p.plan != nil {
		p.plan.Close()
	}
	if !p.transferred {
		_ = p.segment.Release(p.cleanupCtx)
	}
}

func (l *queryViewPhysicalSegmentLoader) PrepareRead(ctx context.Context, segment qnview.TransformSegment, reuse segments.ReadState, collection qnview.CollectionRuntime, snapshot qnview.SegmentLoadInfoSnapshot) (qnview.PreparedReadLoad, error) {
	real, ok := l.loader.(realQVSegmentLoader)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires a native physical loader")
	}
	if err := validatePhysicalPreparation(snapshot.LoadInfo, collection); err != nil {
		return nil, err
	}
	transform, ok := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("query view read preparation requires a query view transform segment")
	}
	local, ok := transform.QuerySegment().(*segments.LocalSegment)
	if !ok || local == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view read preparation requires a local segment")
	}
	info, err := segments.PrepareSegmentLoadInfo(snapshot.LoadInfo, collection.Schema())
	if err != nil {
		return nil, err
	}
	plan, err := segments.PreparePhysicalRead(ctx, real.loader, local, reuse, info, collection.Collection(), false)
	if err != nil {
		return nil, err
	}
	return plan, nil
}

// errgroup workers cannot be recovered by the scheduler's Execute caller.
// Convert their panics to errors so the sibling is canceled and joined before
// the scheduler closes the prepared plan and releases its reservation.
func recoverPhysicalCompanion(ctx context.Context, phase string, err *error) {
	if value := recover(); value != nil {
		*err = merr.WrapErrServiceInternalMsg("query view %s preparation panicked: %v", phase, value)
		mlog.Error(ctx, "query view physical load companion panicked", mlog.String("phase", phase), mlog.Err(*err))
	}
}
