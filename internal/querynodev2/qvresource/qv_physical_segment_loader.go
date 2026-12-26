package qvresource

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

type physicalSegmentLoader struct {
	loader         *segmentload.Loader
	segmentManager segments.SegmentManager
}

// NewPhysicalSegmentLoader prepares sealed segment loads using the node's segment manager and loader.
func NewPhysicalSegmentLoader(manager segments.SegmentManager, loader *segmentload.Loader) qnview.PhysicalSegmentLoader {
	return physicalSegmentLoader{loader: loader, segmentManager: manager}
}

func (l physicalSegmentLoader) PrepareLoad(ctx context.Context, req qnview.LoadRequest, result *qnview.LoadResult) (scheduler.Prepared, error) {
	if req.LoadInfo == nil || req.Collection == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires load info and a collection")
	}
	collection := req.Collection.Collection()
	if collection == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires a local collection")
	}
	if result == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view preparation requires a load result")
	}
	var existing *segments.LocalSegment
	if req.Base != nil {
		var err error
		existing, err = localBase(req.Base)
		if err != nil {
			return nil, err
		}
	}
	// TODO: Avoid cloning the resolved load info twice once manifest index metadata is privately owned.
	info, err := segments.PrepareSegmentLoadInfo(req.LoadInfo, req.Collection.Schema())
	if err != nil {
		return nil, err
	}
	p := &physicalLoadPlan{
		result: result, info: info,
		manifest: packed.LoadManifestFromContext(ctx, info.GetManifestPath()),
	}
	if existing != nil {
		p.plan, err = l.loader.PrepareRead(ctx, existing, req.Reuse, info, collection)
	} else {
		err = l.prepareBase(ctx, collection, req.Reuse, p)
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (l physicalSegmentLoader) prepareBase(ctx context.Context, collection *segments.Collection, reuse segments.ReadState, p *physicalLoadPlan) error {
	p.cleanupCtx = context.WithoutCancel(ctx)
	prepared := false
	defer func() {
		if !prepared {
			p.Close()
		}
	}()

	started := time.Now()
	var err error
	p.newSegment, err = segments.NewSegment(ctx, collection, l.segmentManager, segments.SegmentTypeSealed, 0, p.info)
	physicalNewSegmentStage.Observe(time.Since(started), stage.Outcome(err))
	if err != nil {
		return err
	}
	if reuse != nil {
		p.sharedColumns = true
		p.plan, err = l.loader.PrepareBaseFromRead(ctx, p.newSegment, reuse, p.info)
	} else {
		p.plan, err = l.loader.PrepareBase(ctx, p.newSegment, p.info)
	}
	prepared = err == nil
	return err
}

func localBase(segment qnview.TransformSegment) (*segments.LocalSegment, error) {
	transform, ok := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	if !ok || transform == nil || transform.segment == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view requires a local base segment")
	}
	return transform.segment, nil
}

func (physicalSegmentLoader) AdoptReadState(segment qnview.TransformSegment, read segments.ReadState) error {
	base, err := localBase(segment)
	if err != nil {
		return err
	}
	return base.AdoptReadState(read)
}

var physicalNewSegmentStage = stage.New("queryNode", "physical_load", "new_segment")
