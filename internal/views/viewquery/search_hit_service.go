package viewquery

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *Framework) ReadSearchHits(ctx context.Context, req *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error) {
	if err := validateCommonRequestShape(req.GetShardId(), req.GetVersion(), req.GetMvcc()); err != nil {
		return nil, err
	}
	if len(req.Segments) == 0 || len(req.OutputFieldIds) == 0 {
		return nil, invalidRequest("empty Search hit projection or segment selection")
	}
	if err := s.enterRPC(); err != nil {
		return nil, err
	}
	defer s.activeRPCs.Add(-1)
	shard := qviews.FromProtoShardID(req.ShardId)
	store, err := s.hitStore(ctx, shard)
	if err != nil {
		return nil, err
	}
	snapshot := hitpin.Snapshot{View: qviews.QueryViewKey{ShardID: shard, QueryViewVersion: qviews.FromProtoQueryViewVersion(req.Version)}, CollectionID: req.CollectionId, SchemaVersion: req.SchemaVersion, GrowingTS: req.Mvcc.GrowingTimetick, TransformTS: req.Mvcc.TransformingTimetick}
	var result *internalpb.RetrieveResults
	err = store.Read(snapshot, req.PinToken, req.Segments, func(handles map[int64]hitpin.Handle) error {
		var collection *segments.Collection
		selected := make([]segments.Segment, 0, len(req.Segments))
		for _, group := range req.Segments {
			h, ok := handles[group.SegmentId].(*sqscheduler.PinnedHit)
			if !ok || h.Collection == nil || (collection != nil && collection != h.Collection) {
				return merr.WrapErrServiceInternalMsg("invalid pinned Search segment %d", group.SegmentId)
			}
			if scope, ok := h.Handle.(interface{ CanReadHitField(int64) bool }); ok {
				for _, id := range req.OutputFieldIds {
					if !scope.CanReadHitField(id) {
						return merr.WrapErrServiceInternalMsg("field %d outside pinned Search load scope", id)
					}
				}
			}
			collection = h.Collection
			selected = append(selected, h.Segment)
		}
		var readErr error
		result, readErr = segments.ReadSearchHitFields(ctx, req, collection, selected)
		return readErr
	})
	return result, err
}

func (s *Framework) hitStore(ctx context.Context, shard qviews.ShardID) (*hitpin.Store, error) {
	if s.pins == nil {
		return nil, invalidRequest("worker has no Search hit store")
	}
	return s.pins.SearchHitPins(ctx, shard)
}

func (s *Framework) ReleaseSearchHits(ctx context.Context, req *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error) {
	if req.GetShardId().GetVchannel() == "" || len(req.GetPinToken()) == 0 {
		return nil, invalidRequest("missing shard or Search hit pin")
	}
	shard := qviews.FromProtoShardID(req.ShardId)
	store, err := s.hitStore(ctx, shard)
	if err != nil {
		return nil, err
	}
	store.Release(shard, req.PinToken)
	return merr.Success(), nil
}
