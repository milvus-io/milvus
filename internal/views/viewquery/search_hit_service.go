package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ReadHitsOnView reopens the original QueryView. Search already evaluated
// visibility and filters. A segment's offsets are stable within this version.
func (s *Framework) ReadHitsOnView(ctx context.Context, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	if err := validateCommonRequestShape(req.GetShardId(), req.GetVersion(), req.GetMvcc()); err != nil {
		return nil, err
	}
	if len(req.Segments) == 0 || len(req.OutputFieldIds) == 0 {
		return nil, invalidRequest("empty Search hit projection or segment selection")
	}
	selection := &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include}
	for _, g := range req.Segments {
		if len(g.GetOffsets()) == 0 {
			return nil, invalidRequest("incomplete Search hit offsets")
		}
		selection.SegmentIds = append(selection.SegmentIds, g.SegmentId)
	}
	if err := s.enterRPC(); err != nil {
		return nil, err
	}
	defer s.activeRPCs.Add(-1)
	scope := readScope(req.ShardId, req.Version, req.Mvcc, nil)
	scope.SchemaVersion = &req.SchemaVersion
	scope.Selection = selection
	opened, err := s.provider.OpenScope(ctx, scope)
	if err != nil {
		return nil, err
	}
	defer opened.Release()
	reads, err := opened.Pin(ctx, selection)
	if err != nil {
		return nil, err
	}
	defer reads.Release()
	selected, err := selectSearchHits(req, reads)
	if err != nil {
		return nil, err
	}
	result, err := segments.ReadSearchHitFields(ctx, req, reads.Collection, selected)
	if err != nil {
		return nil, err
	}
	return &viewpb.ReadHitsOnViewResponse{LegacyResults: result}, nil
}

func selectSearchHits(req *viewpb.ReadHitsOnViewRequest, reads *sqscheduler.PinnedSegments) ([]segments.Segment, error) {
	// The growing provider can return a superset in a different order.
	byID := make(map[int64]sqscheduler.PinnedSegment, len(reads.Segments))
	for _, seg := range reads.Segments {
		byID[seg.Segment.ID()] = seg
	}
	selected := make([]segments.Segment, 0, len(req.Segments))
	for _, g := range req.Segments {
		seg, ok := byID[g.SegmentId]
		if !ok {
			return nil, viewerror.NewViewInvalidated("Search hit segment %d unavailable", g.SegmentId)
		}
		for _, id := range req.OutputFieldIds {
			if seg.CanReadHitField != nil && !seg.CanReadHitField(id) {
				// The proxy resolves these IDs against the Search schema before projection.
				return nil, merr.WrapErrServiceInternalMsg("field %d outside Search load scope", id)
			}
		}
		selected = append(selected, seg.Segment)
	}
	return selected, nil
}
