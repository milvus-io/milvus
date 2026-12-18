package qvresource

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var _ qnview.PhysicalSegmentLoader = realQVSegmentLoader{}

// physicalLoadPlan owns a new segment until Execute transfers it to result.
// For a read on an existing base the manager retains the segment throughout.
type physicalLoadPlan struct {
	loader           realQVSegmentLoader
	newSegment       qvLoadedSegment
	info             *querypb.SegmentLoadInfo
	collection       *segments.Collection
	plan             *segments.PreparedPhysicalLoad
	readPlan         *segments.PreparedPhysicalRead
	manifest         *packed.LoadManifest
	result           *qnview.LoadResult
	cleanupCtx       context.Context
	consumed, closed bool
}

func (l realQVSegmentLoader) PrepareLoad(ctx context.Context, req qnview.LoadRequest, result *qnview.LoadResult) (loadscheduler.Prepared, error) {
	if req.LoadInfo == nil || req.Collection == nil || req.Collection.Collection() == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires load info and a local collection")
	}
	if result == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires a load result")
	}
	var existing *segments.LocalSegment
	if req.Base != nil {
		transform, ok := qnview.UnwrapTransformSegment(req.Base).(*queryViewTransformSegment)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("query view read preparation requires a query view transform segment")
		}
		existing, ok = transform.QuerySegment().(*segments.LocalSegment)
		if !ok || existing == nil {
			return nil, merr.WrapErrServiceInternalMsg("query view read preparation requires a local segment")
		}
	}
	info, err := segments.PrepareSegmentLoadInfo(req.LoadInfo, req.Collection.Schema())
	if err != nil {
		return nil, err
	}
	p := &physicalLoadPlan{
		loader: l, result: result, info: info, collection: req.Collection.Collection(),
		manifest: packed.LoadManifestFromContext(ctx, info.GetManifestPath()),
	}
	if existing != nil {
		p.readPlan, err = segments.PreparePhysicalRead(ctx, l.loader, existing, req.Reuse, info, p.collection, false)
	} else {
		err = p.prepareBase(ctx, req.Collection)
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *physicalLoadPlan) prepareBase(ctx context.Context, collection qnview.CollectionRuntime) error {
	p.cleanupCtx = context.WithoutCancel(ctx)
	started := time.Now()
	loaded, err := p.loader.NewSegment(ctx, collection, p.info)
	transferred := false
	if err == nil {
		p.newSegment = loaded
		defer func() {
			if !transferred {
				p.Close()
			}
		}()
	}
	physicalnewsegmentStage.Observe(time.Since(started), stage.Outcome(err))
	if err != nil {
		return err
	}
	local, err := asQVLocalSegment(loaded)
	if err != nil {
		return err
	}
	if p.info.GetLevel() == datapb.SegmentLevel_L0 {
		seg, ok := local.segment.(*segments.LocalSegment)
		if !ok {
			return merr.WrapErrServiceInternalMsg("L0 preparation requires a local segment")
		}
		p.readPlan, err = segments.PreparePhysicalRead(ctx, p.loader.loader, seg, nil, p.info, p.collection, true)
	} else {
		p.plan, err = segments.PreparePhysicalLoad(ctx, p.loader.loader, local.segment, p.info)
	}
	transferred = err == nil
	return err
}

func (p *physicalLoadPlan) Admit(ctx context.Context) (loadscheduler.Admission, bool, error) {
	if p.closed || p.consumed {
		return nil, false, merr.WrapErrServiceInternalMsg("cannot admit a closed or consumed query view load")
	}
	if p.readPlan != nil {
		return p.readPlan.Admit(ctx)
	}
	return p.plan.Admit(ctx)
}

func (p *physicalLoadPlan) Execute(ctx context.Context) error {
	if p.closed || p.consumed {
		return merr.WrapErrServiceInternalMsg("query view load has already executed or closed")
	}
	p.consumed = true
	if err := ctx.Err(); err != nil {
		return err
	}
	// The scheduler supplies the permit context. Reuse the manifest opened
	// during preparation for native loading, PK work and field validation.
	if p.manifest != nil {
		ctx = packed.WithLoadManifest(ctx, p.manifest)
	}
	if p.newSegment == nil {
		read, err := p.readPlan.Execute(ctx)
		if err == nil {
			*p.result = qnview.LoadResult{Read: read}
		}
		return err
	}
	return p.executeBase(ctx)
}

func (p *physicalLoadPlan) executeBase(ctx context.Context) error {
	loadCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	loadPK := func(lazy bool) (err error) {
		started := time.Now()
		defer func() {
			if err != nil {
				cancel(err)
			}
			physicalpkStage.Observe(time.Since(started), stage.Outcome(err))
		}()
		defer recoverPhysicalCompanion(loadCtx, "PK", &err)
		return p.loader.LoadPKCandidate(loadCtx, p.newSegment, p.info, lazy)
	}
	var read segments.ReadState
	defer func() {
		if p.newSegment != nil && read != nil {
			if p.readPlan != nil {
				p.readPlan.Close()
				p.readPlan = nil
			}
			read.ReleaseReadState()
		}
	}()
	if p.readPlan != nil {
		if err := loadPK(p.readPlan.LazyPK()); err != nil {
			return err
		}
		var err error
		read, err = p.readPlan.Execute(ctx)
		if err != nil {
			return err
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
			return err
		}
	}
	if err := p.loader.FinalizeLoad(p.newSegment); err != nil {
		return err
	}
	if p.readPlan == nil {
		var err error
		read, err = p.loader.PinInitialReadState(ctx, p.newSegment, p.info, p.collection)
		if err != nil {
			return err
		}
	}
	*p.result = qnview.LoadResult{
		Base: newQueryViewTransformSegment(p.newSegment, qvSegmentVChannel(p.info), qvSegmentTransformStartAfter(p.info)),
		Read: read,
	}
	p.newSegment = nil
	return nil
}

func (p *physicalLoadPlan) Close() {
	if p.closed {
		return
	}
	p.closed = true
	if p.readPlan != nil {
		p.readPlan.Close()
	}
	if p.plan != nil {
		p.plan.Close()
	}
	if p.newSegment != nil {
		_ = p.newSegment.Release(p.cleanupCtx)
	}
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
