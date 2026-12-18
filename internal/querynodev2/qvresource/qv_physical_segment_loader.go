package qvresource

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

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

func (l realQVSegmentLoader) AdoptReadState(segment qnview.TransformSegment, read segments.ReadState) error {
	transform := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	return transform.QuerySegment().(*segments.LocalSegment).AdoptReadState(read)
}

var (
	physicalnewsegmentStage = stage.New("queryNode", "physical_load", "new_segment")
	physicalpkStage         = stage.New("queryNode", "physical_load", "pk")
)

func (l realQVSegmentLoader) PinInitialReadState(ctx context.Context, segment qvLoadedSegment, info *querypb.SegmentLoadInfo, collection *segments.Collection) (segments.ReadState, error) {
	local, err := asQVLocalSegment(segment)
	if err != nil {
		return nil, err
	}
	return local.segment.(*segments.LocalSegment).PinInitialReadState(ctx, info, collection)
}
