package qvresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// physicalLoadPlan owns a new segment until Execute transfers it to result.
// For a read on an existing base the manager retains the segment throughout.
type physicalLoadPlan struct {
	newSegment    *segments.LocalSegment
	sharedColumns bool
	info          *querypb.SegmentLoadInfo
	plan          *segmentload.Plan
	manifest      *packed.LoadManifest
	result        *qnview.LoadResult
	cleanupCtx    context.Context
}

func (p *physicalLoadPlan) Admit(ctx context.Context) (scheduler.Admission, bool, error) {
	return p.plan.Admit(ctx)
}

func (p *physicalLoadPlan) Execute(ctx context.Context) error {
	// The scheduler supplies the permit context. Reuse the manifest opened
	// during preparation for native loading, PK work, field validation and final estimation.
	if p.manifest != nil {
		ctx = packed.WithLoadManifest(ctx, p.manifest)
	}
	if err := p.plan.Execute(ctx); err != nil {
		return err
	}
	var result qnview.LoadResult
	if p.newSegment != nil {
		if err := p.newSegment.FinalizeLoad(ctx); err != nil {
			return err
		}
		result.Base = newQueryViewTransformSegment(p.newSegment, p.info.GetInsertChannel(), p.info.GetTransformStartAfterTimetick())
	}
	var err error
	result.Read, err = p.plan.TakeReadState(ctx)
	if err != nil {
		return err
	}
	if p.newSegment != nil && p.sharedColumns {
		if err := p.newSegment.AdoptReadState(result.Read); err != nil {
			result.Read.ReleaseReadState()
			return err
		}
	}
	*p.result = result
	p.newSegment = nil
	return nil
}

func (p *physicalLoadPlan) Close() {
	if p.plan != nil {
		p.plan.Close()
		p.plan = nil
	}
	if p.newSegment != nil {
		segment := p.newSegment
		p.newSegment = nil
		segment.Release(p.cleanupCtx)
	}
}
