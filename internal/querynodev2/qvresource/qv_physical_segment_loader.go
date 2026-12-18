package qvresource

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (l *queryViewPhysicalSegmentLoader) LoadBase(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) (qnview.TransformSegment, segments.ReadState, error) {
	return l.loadBase(ctx, info, collection, nil)
}

func (l *queryViewPhysicalSegmentLoader) LoadFromRead(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime, columns segments.ReadState) (qnview.TransformSegment, segments.ReadState, error) {
	return l.loadBase(ctx, info, collection, columns)
}

func (l *queryViewPhysicalSegmentLoader) loadBase(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime, columns segments.ReadState) (qnview.TransformSegment, segments.ReadState, error) {
	if info == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("query view segment load info is nil")
	}
	if collection == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("query view collection runtime is nil")
	}
	info, err := segments.PrepareSegmentLoadInfo(info, collection.Schema())
	if err != nil {
		return nil, nil, err
	}

	timing := segments.PhysicalLoadTimingFromContext(ctx)
	startedAt := time.Now()
	loaded, err := l.loader.NewSegment(ctx, collection, info)
	physicalnewsegmentStage.Observe(time.Since(startedAt), stage.Outcome(err))
	if timing != nil {
		timing.NewSegment = time.Since(startedAt)
	}
	if err != nil {
		return nil, nil, err
	}
	var admission segments.LoadResourceReservation
	defer func() {
		if admission != nil {
			admission.Release()
		}
	}()
	var read segments.ReadState
	releaseOnFailure := true
	defer func() {
		if releaseOnFailure {
			if read != nil {
				read.ReleaseReadState()
			}
			_ = loaded.Release(context.Background())
		}
	}()
	// Candidate preparation depends only on load info. Run it alongside column
	// data loading so eager stats reads can overlap with segcore loading.
	loadPK := func(gctx context.Context, lazy bool) error {
		startedAt := time.Now()
		err := l.loader.LoadPKCandidate(gctx, loaded, info, lazy)
		physicalpkStage.Observe(time.Since(startedAt), stage.Outcome(err))
		if timing != nil {
			timing.PKCandidate = time.Since(startedAt)
		}
		return err
	}
	if info.GetLevel() == datapb.SegmentLevel_L0 {
		// L0 has no sealed data load. Its private read plan owns admission.
		read, err = l.loader.PrepareReadState(ctx, loaded, nil, info, collection.Collection(), func(lazy bool) error { return loadPK(ctx, lazy) })
		if err != nil {
			return nil, nil, err
		}
	} else {
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			startedAt := time.Now()
			var err error
			if columns == nil {
				startPK := func(lazy bool) {
					g.Go(func() error { return loadPK(gctx, lazy) })
				}
				admission, err = l.loader.LoadSegment(gctx, loaded, info, startPK)
			} else {
				g.Go(func() error { return loadPK(gctx, false) })
				err = l.loader.LoadReadState(loaded, columns)
			}
			physicalloadsegmentStage.Observe(time.Since(startedAt), stage.Outcome(err))
			if timing != nil {
				timing.LoadSegment = time.Since(startedAt)
			}
			if err != nil {
				return err
			}
			startedAt = time.Now()
			err = l.loader.LoadDeltaLogs(gctx, loaded, info)
			physicaldeltaStage.Observe(time.Since(startedAt), stage.Outcome(err))
			if timing != nil {
				timing.DeltaLogs = time.Since(startedAt)
			}
			return err
		})
		if err := g.Wait(); err != nil {
			return nil, nil, err
		}
	}
	if err := l.loader.FinalizeLoad(loaded); err != nil {
		return nil, nil, err
	}
	if info.GetLevel() != datapb.SegmentLevel_L0 {
		read, err = l.loader.PinInitialReadState(ctx, loaded, info, collection.Collection())
		if err != nil {
			return nil, nil, err
		}
	}
	releaseOnFailure = false
	return newQueryViewTransformSegment(loaded, qvSegmentVChannel(info), qvSegmentTransformStartAfter(info)), read, nil
}

func qvSegmentVChannel(info *querypb.SegmentLoadInfo) string {
	if info != nil && info.GetInsertChannel() != "" {
		return info.GetInsertChannel()
	}
	return ""
}

func qvSegmentTransformStartAfter(info *querypb.SegmentLoadInfo) uint64 {
	return info.GetTransformStartAfterTimetick()
}

type realQVSegmentLoader struct {
	loader         segments.Loader
	segmentManager segments.SegmentManager
}

func (l realQVSegmentLoader) NewSegment(ctx context.Context, collection qnview.CollectionRuntime, info *querypb.SegmentLoadInfo) (qvLoadedSegment, error) {
	if collection == nil {
		return nil, merr.WrapErrServiceInternalMsg("query view collection runtime is nil")
	}
	localCollection := collection.Collection()
	if localCollection == nil {
		return nil, merr.WrapErrCollectionNotFound(collection.CollectionID())
	}
	segment, err := segments.NewSegment(ctx, localCollection, l.segmentManager, segments.SegmentTypeSealed, 0, info)
	if err != nil {
		return nil, err
	}
	return &qvLocalSegment{
		segment: segment, collection: localCollection,
		collectionID: collection.CollectionID(),
	}, nil
}

func (l realQVSegmentLoader) LoadSegment(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, startPK func(lazy bool)) (segments.LoadResourceReservation, error) {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return nil, err
	}
	admission, err := l.loader.LoadSegment(ctx, local.segment, info, startPK)
	if err != nil {
		return admission, err
	}
	return admission, local.segment.(*segments.LocalSegment).ValidateQueryViewFields(local.collection)
}

func (l realQVSegmentLoader) LoadReadState(segment qvLoadedSegment, columns segments.ReadState) error {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return err
	}
	return local.segment.(*segments.LocalSegment).LoadReadState(columns)
}

func (l realQVSegmentLoader) LoadDeltaLogs(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo) error {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return err
	}
	// The shared loader handles milvus-table source deletes and skips only
	// external formats that do not carry historical deltalogs.
	return l.loader.LoadDeltaLogsWithoutResource(ctx, local.segment, info)
}

func (l realQVSegmentLoader) LoadPKCandidate(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, lazy bool) error {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return err
	}
	if local.segment.PkCandidateExist() {
		return nil
	}
	collection := local.Collection()
	if collection == nil {
		return merr.WrapErrCollectionNotFound(local.collectionID)
	}
	schema := collection.Schema()
	isMilvusTableRealPK := typeutil.NewStorageColumnResolver(schema).IsMilvusTable() && segments.HasExternalPrimaryKey(schema)
	if typeutil.IsExternalCollection(schema) && !isMilvusTableRealPK {
		local.segment.SetPKCandidate(pkoracle.NewExternalSegmentCandidate(
			info.GetSegmentID(),
			info.GetPartitionID(),
			local.segment.Type(),
		))
		return nil
	}
	if !paramtable.Get().CommonCfg.BloomFilterEnabled.GetAsBool() && !isMilvusTableRealPK {
		return nil
	}
	bfs, err := l.loader.LoadBloomFilterSetWithSchema(ctx, collection.Schema(), lazy, info)
	if err != nil {
		return err
	}
	if len(bfs) != 1 {
		return merr.WrapErrServiceInternalMsg("query view physical loader expected one bloom filter set, got %d", len(bfs))
	}
	local.segment.SetPKCandidate(bfs[0])
	return nil
}

func (l realQVSegmentLoader) FinalizeLoad(segment qvLoadedSegment) error {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return err
	}
	segments.FinalizeLoad(local.segment)
	if err := local.segment.(*segments.LocalSegment).DetachPreparingCollection(); err != nil {
		return err
	}
	local.collection = nil
	return nil
}

type qvLocalSegment struct {
	collection   *segments.Collection
	releaseOnce  sync.Once
	segment      segments.Segment
	collectionID int64
}

func (s *qvLocalSegment) ID() int64 {
	return s.segment.ID()
}

func (s *qvLocalSegment) Partition() int64 {
	return s.segment.Partition()
}

func (s *qvLocalSegment) QuerySegment() segments.Segment {
	return s.segment
}

func (s *qvLocalSegment) Collection() *segments.Collection {
	return s.collection
}

func (s *qvLocalSegment) Delete(ctx context.Context, primaryKeys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
	return s.segment.Delete(ctx, primaryKeys, timestamps)
}

func (s *qvLocalSegment) Release(ctx context.Context) error {
	s.releaseOnce.Do(func() {
		s.segment.Release(ctx)
	})
	return nil
}

func (s *qvLocalSegment) PkCandidateExist() bool {
	return s.segment.PkCandidateExist()
}

func (s *qvLocalSegment) BatchPkExist(lc *storage.BatchLocationsCache) []bool {
	return s.segment.BatchPkExist(lc)
}

func asQVLocalSegment(segment qvLoadedSegment) (*qvLocalSegment, error) {
	local, ok := segment.(*qvLocalSegment)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("expected *qvLocalSegment, got %T", segment)
	}
	return local, nil
}

// PrepareReadState stages a view's exact read schema and scope on shared columns.
func (l *queryViewPhysicalSegmentLoader) PrepareReadState(ctx context.Context, segment qnview.TransformSegment, reuse segments.ReadState, collection qnview.CollectionRuntime, snapshot qnview.SegmentLoadInfoSnapshot) (segments.ReadState, error) {
	transform := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	info, err := segments.PrepareSegmentLoadInfo(snapshot.LoadInfo, collection.Schema())
	if err != nil {
		return nil, err
	}
	return l.loader.PrepareReadState(ctx, transform.segment, reuse, info, collection.Collection(), nil)
}

func (l *queryViewPhysicalSegmentLoader) AdoptReadState(segment qnview.TransformSegment, read segments.ReadState) error {
	transform := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	return transform.QuerySegment().(*segments.LocalSegment).AdoptReadState(read)
}

var (
	physicalnewsegmentStage  = stage.New("queryNode", "physical_load", "new_segment")
	physicalloadsegmentStage = stage.New("queryNode", "physical_load", "load_segment")
	physicaldeltaStage       = stage.New("queryNode", "physical_load", "delta")
	physicalpkStage          = stage.New("queryNode", "physical_load", "pk")
)

func (l realQVSegmentLoader) PrepareReadState(ctx context.Context, segment qvLoadedSegment, reuse segments.ReadState, info *querypb.SegmentLoadInfo, collection *segments.Collection, loadPK func(lazy bool) error) (segments.ReadState, error) {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return nil, err
	}
	return l.loader.PrepareReadState(ctx, local.segment.(*segments.LocalSegment), reuse, info, collection, loadPK)
}

func (l realQVSegmentLoader) PinInitialReadState(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, collection *segments.Collection) (segments.ReadState, error) {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return nil, err
	}
	return local.segment.(*segments.LocalSegment).PinInitialReadState(ctx, info, collection)
}
