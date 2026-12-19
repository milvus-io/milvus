package queryclient

import (
	"context"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type testPhysicalReads struct {
	mu          sync.Mutex
	reads       int
	readReplica *types.PChannelInfoAssigned
}

func (c *testPhysicalReads) ReadHitsOnView(ctx context.Context, _ qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	c.readReplica = contextutil.QueryWALReplica(ctx)
	values := []int64{}
	for _, group := range req.Segments {
		for _, offset := range group.Offsets {
			values = append(values, group.SegmentId*100+offset)
		}
	}
	return &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
		Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(101, values...)},
	}}, nil
}

type hitResponseClient struct {
	response *viewpb.ReadHitsOnViewResponse
}

func (c hitResponseClient) ReadHitsOnView(context.Context, qviews.WorkNode, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return c.response, nil
}

func TestSearchHitRoutesValidateResponse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response *viewpb.ReadHitsOnViewResponse
		want     error
	}{
		{"nil response", nil, merr.ErrServiceInternal},
		{"missing results", &viewpb.ReadHitsOnViewResponse{}, merr.ErrServiceInternal},
		{"worker status", &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceRateLimit)}}, merr.ErrServiceRateLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := &searchHitRoutes{client: hitResponseClient{response: tc.response}}
			loc := &internalpb.SearchHitLocations{RowProofs: [][]byte{{1}}, SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
			record := routes.recorder(t.Context(), qviews.QueryNode{ID: 1}, &viewpb.SearchOnViewRequest{})
			require.NoError(t, record(&internalpb.SearchResults{HitLocations: loc}))
			data, err := routes.Read(t.Context(), loc, []int64{101}, nil)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, data)
		})
	}
}

func TestSearchHitRoutesReadLocationsInOrder(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	rpc := &testPhysicalReads{}
	s := &searchHitRoutes{client: rpc}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "s"}, Version: &viewpb.QueryViewVersion{}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 99}, LegacyReq: &internalpb.SearchRequest{CollectionID: 3}}
	loc := func(token string, segments, offsets []int64, node int64) *internalpb.SearchHitLocations {
		l := &internalpb.SearchHitLocations{RowProofs: make([][]byte, len(segments)), SegmentIds: segments, SegmentOffsets: offsets}
		for i := range segments {
			l.RowProofs[i] = []byte(token)
		}
		require.NoError(t, s.recorder(ctx, qviews.QueryNode{ID: node}, req)(&internalpb.SearchResults{HitLocations: l}))
		return l
	}
	a := loc("a", []int64{1, 2, 1}, []int64{7, 4, 8}, 1)

	c := loc("c", []int64{3}, []int64{1}, 2)
	fields := []int64{101}
	var rows hitlocation.Builder
	rows.Append(a, 0)
	rows.Append(a, 1)
	rows.Append(c, 0)
	rows.Append(a, 2)
	rows.Append(a, 0)
	data, err := s.Read(ctx, rows.Locations(), fields, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{107, 204, 301, 108, 107}, data[0].GetScalars().GetLongData().Data)
	require.Equal(t, 2, rpc.reads)
	limit := &paramtable.Get().QuotaConfig.MaxOutputSize
	old := limit.GetValue()
	t.Cleanup(func() { paramtable.Get().Save(limit.Key, old) })
	require.NoError(t, paramtable.Get().Save(limit.Key, "1"))
	_, err = s.Read(ctx, a, fields, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestSearchHitRPCsKeepIssuingWALReplica(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	source := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 101}}
	other := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 102}}
	rpc := &testPhysicalReads{}
	s := &searchHitRoutes{client: rpc}
	loc := &internalpb.SearchHitLocations{RowProofs: [][]byte{{1}}, SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "v"}}
	require.NoError(t, s.recorder(contextutil.WithQueryWALReplica(ctx, source), qviews.StreamingNode{PChannel: "p0"}, req)(&internalpb.SearchResults{HitLocations: loc}))
	ctx = contextutil.WithQueryWALReplica(ctx, other)
	_, err := s.Read(ctx, loc, []int64{101}, nil)
	require.NoError(t, err)
	require.Same(t, source, rpc.readReplica)
}

func TestSearchHitReadErrors(t *testing.T) {
	for _, err := range []error{viewerror.NewViewInvalidated("expired"), viewerror.NewViewNotFound("gone"), viewerror.NewOnShutdownError("stopping"), viewerror.NewNotPrimaryError("moved"), status.Error(codes.Unavailable, "disconnected")} {
		require.ErrorIs(t, hitReadError(err), merr.ErrQueryViewNotReady)
	}
	require.True(t, errors.Is(hitReadError(context.Canceled), context.Canceled))
	require.True(t, errors.Is(hitReadError(context.DeadlineExceeded), context.DeadlineExceeded))
	require.ErrorIs(t, hitReadError(merr.ErrParameterInvalid), merr.ErrParameterInvalid)
}
