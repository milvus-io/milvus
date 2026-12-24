//go:build test && dynamic

package viewquery

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSearchHitRejectsMissingSegment(t *testing.T) {
	req := &viewpb.ReadHitsOnViewRequest{Segments: []*viewpb.SegmentHitOffsets{{SegmentId: 7, Offsets: []int64{1}}}}
	selected, err := selectSearchHits(req, &sqscheduler.PinnedSegments{})
	require.Nil(t, selected)
	require.Error(t, err)
	require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
}

func TestSearchHitProjectionFieldsAreInternal(t *testing.T) {
	coll := segments.NewCollectionWithoutSegcoreForTest(10, &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101}, {FieldID: 102}},
	}).WithLoadScope(nil, []int64{101})
	seg := segments.NewMockSegment(t)
	seg.EXPECT().ID().Return(7)
	for _, tc := range []struct {
		name    string
		fields  []int64
		canRead func(int64) bool
	}{
		{"unknown", []int64{999}, nil},
		{"duplicate", []int64{101, 101}, nil},
		{"collection load scope", []int64{102}, nil},
		{"segment load scope", []int64{101}, func(int64) bool { return false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newTestFramework(t, scopeProviderFunc(func(scope ReadScope) (*OpenedReadScope, error) {
				return &OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
					return sqscheduler.NewPinnedSegments(coll, 0, 0, scope.ShardID.VChannel, []sqscheduler.PinnedSegment{{Segment: seg, CanReadHitField: tc.canRead}}, nil), nil
				}}, nil
			}))
			req := validSearchRequest()
			result, err := server.ReadHitsOnView(t.Context(), &viewpb.ReadHitsOnViewRequest{
				ShardId: req.ShardId, Version: req.Version, Mvcc: req.Mvcc, CollectionId: coll.ID(),
				OutputFieldIds: tc.fields, Segments: []*viewpb.SegmentHitOffsets{{SegmentId: 7, Offsets: []int64{0}}},
			})
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}
