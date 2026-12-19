package viewquery

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Native offset reads skip MVCC checks. Authenticate only coordinates emitted
// by Search, under the local view incarnation and its exact read snapshot.
func hitSigner(key [32]byte, shard *viewpb.ShardID, version *viewpb.QueryViewVersion, mvcc *viewpb.QueryPlanMVCC, collection int64, schema int32) (hash.Hash, error) {
	if key == [32]byte{} {
		return nil, viewerror.NewViewInvalidated("missing Search hit view identity")
	}
	scope, err := proto.MarshalOptions{Deterministic: true}.Marshal(&viewpb.ReadHitsOnViewRequest{
		ShardId: shard, Version: version, Mvcc: mvcc, CollectionId: collection, SchemaVersion: schema,
	})
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key[:])
	mac.Write(scope)
	return hmac.New(sha256.New, mac.Sum(nil)), nil
}

func rowProof(mac hash.Hash, segment, offset int64) []byte {
	var row [16]byte
	binary.LittleEndian.PutUint64(row[:8], uint64(segment))
	binary.LittleEndian.PutUint64(row[8:], uint64(offset))
	mac.Reset()
	mac.Write(row[:])
	return mac.Sum(nil)[:16]
}

func signSearchHits(key [32]byte, req *viewpb.SearchOnViewRequest, loc *internalpb.SearchHitLocations) error {
	mac, err := hitSigner(key, req.ShardId, req.Version, req.Mvcc, req.LegacyReq.CollectionID, req.LegacyReq.SchemaVersion)
	if err != nil {
		return err
	}
	loc.RowProofs = make([][]byte, len(loc.SegmentIds))
	for i, id := range loc.SegmentIds {
		loc.RowProofs[i] = rowProof(mac, id, loc.SegmentOffsets[i])
	}
	return nil
}

func (s *Framework) ReadHitsOnView(ctx context.Context, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	if err := validateCommonRequestShape(req.GetShardId(), req.GetVersion(), req.GetMvcc()); err != nil {
		return nil, err
	}
	if len(req.Segments) == 0 || len(req.OutputFieldIds) == 0 {
		return nil, invalidRequest("empty Search hit projection or segment selection")
	}
	selection := &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include}
	for _, g := range req.Segments {
		if len(g.GetOffsets()) == 0 || len(g.Offsets) != len(g.RowProofs) {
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
	mac, err := hitSigner(reads.HitKey, req.ShardId, req.Version, req.Mvcc, req.CollectionId, req.SchemaVersion)
	if err != nil {
		return nil, err
	}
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
		for i, off := range g.Offsets {
			if off < 0 || !hmac.Equal(g.RowProofs[i], rowProof(mac, g.SegmentId, off)) {
				return nil, viewerror.NewViewInvalidated("Search hit does not belong to this view snapshot")
			}
		}
		for _, id := range req.OutputFieldIds {
			if seg.CanReadHitField != nil && !seg.CanReadHitField(id) {
				return nil, invalidRequest("field outside Search load scope")
			}
		}
		selected = append(selected, seg.Segment)
	}
	return selected, nil
}
