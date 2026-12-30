package queryclient

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type testPhysicalReads struct {
	legacyServiceClient
	mu          sync.Mutex
	reads       int
	fetched     [][]int64
	readReplica *types.PChannelInfoAssigned
}

func (c *testPhysicalReads) ReadHitsOnView(_ context.Context, node qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	c.readReplica = wal.SourceOf(node)
	values := []int64{}
	for _, group := range req.Segments {
		for _, offset := range group.Offsets {
			values = append(values, group.SegmentId*100+offset)
		}
	}
	c.fetched = append(c.fetched, values)
	return &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
		Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(101, values...)},
	}}, nil
}

func testHitRoutes(t *testing.T, service legacyService) *searchHitRoutes {
	t.Helper()
	client := newTestShard(2, nil, service)
	t.Cleanup(client.Close)
	return &searchHitRoutes{client: client}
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
			routes := testHitRoutes(t, &fakeReadHitsViewService{resp: tc.response})
			loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
			record := routes.recorder(nil, qviews.QueryNode{ID: 1}, &viewpb.SearchOnViewRequest{})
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
	s := testHitRoutes(t, rpc)
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "s"}, Version: &viewpb.QueryViewVersion{}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 99}, LegacyReq: &internalpb.SearchRequest{CollectionID: 3}}
	loc := func(segments, offsets []int64, node int64) *internalpb.SearchHitLocations {
		l := &internalpb.SearchHitLocations{SegmentIds: segments, SegmentOffsets: offsets}
		require.NoError(t, s.recorder(&dispatchObservation{hasDifferentReplica: true}, qviews.QueryNode{ID: node}, req)(&internalpb.SearchResults{HitLocations: l}))
		return l
	}
	a := loc([]int64{1, 2, 1}, []int64{7, 7, 8}, 1)
	c := loc([]int64{3, 1}, []int64{1, 7}, 2)
	fields := []int64{101}
	var rows hitlocation.Builder
	rows.Append(a, 0)
	rows.Append(a, 1)
	rows.Append(c, 0)
	rows.Append(a, 2)
	rows.Append(c, 1)
	rows.Append(a, 0)
	data, err := s.Read(ctx, rows.Locations(), fields, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{107, 207, 301, 108, 107, 107}, data[0].GetScalars().GetLongData().Data)
	require.Equal(t, 2, rpc.reads)
	require.True(t, s.owners[0].hasDifferentReplica)
	require.EqualValues(t, 3, s.owners[0].request.CollectionId)
	// Both sources own (1, 7). Only the repeat within the first source is shared.
	require.ElementsMatch(t, [][]int64{{107, 108, 207}, {301, 107}}, rpc.fetched)
	limit := &paramtable.Get().QuotaConfig.MaxOutputSize
	old := limit.GetValue()
	t.Cleanup(func() { paramtable.Get().Save(limit.Key, old) })
	require.NoError(t, paramtable.Get().Save(limit.Key, "1"))
	_, err = s.Read(ctx, a, fields, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestSearchHitRoutesRepeatedProjection(t *testing.T) {
	paramtable.Init()
	large := strings.Repeat("x", 4096)
	text := &schemapb.FieldData{FieldId: 101, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{large, "b", "c"}}},
	}}}
	vector := &schemapb.FieldData{FieldId: 102, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
		Dim: 2, ValidData: []bool{true, false, true},
		Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
	}}}
	routes := testHitRoutes(t, &fakeReadHitsViewService{resp: &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
		Status: merr.Success(), FieldsData: []*schemapb.FieldData{vector, text},
	}}})
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7, 7, 7, 7, 7}, SegmentOffsets: []int64{5, 2, 9, 2, 5}}
	record := routes.recorder(nil, qviews.QueryNode{ID: 1}, &viewpb.SearchOnViewRequest{})
	require.NoError(t, record(&internalpb.SearchResults{HitLocations: loc}))
	fields := []int64{101, 102}
	data, err := routes.Read(t.Context(), loc, fields, nil)
	require.NoError(t, err)
	require.Equal(t, []string{large, "b", "c", "b", large}, data[0].GetScalars().GetStringData().Data)
	require.Equal(t, []bool{true, false, true, false, true}, data[1].GetVectors().ValidData)
	require.Equal(t, []float32{1, 2, 3, 4, 1, 2}, data[1].GetVectors().GetFloatVector().Data)

	// The unique rows fit, but the repeated string exceeds the output budget.
	limit := &paramtable.Get().QuotaConfig.MaxOutputSize
	old := limit.SwapTempValue("6000")
	defer limit.SwapTempValue(old)
	unique := &internalpb.SearchHitLocations{
		SegmentIds: loc.SegmentIds[:3], SegmentOffsets: loc.SegmentOffsets[:3], SourceIndices: loc.SourceIndices[:3],
	}
	_, err = routes.Read(t.Context(), unique, fields, nil)
	require.NoError(t, err)
	data, err = routes.Read(t.Context(), loc, fields, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Nil(t, data)
}

func TestSearchHitRPCsKeepIssuingWALReplica(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	source := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 101}}

	rpc := &testPhysicalReads{}
	s := testHitRoutes(t, rpc)
	s.client.wal = wal.NewRouter(&fakeSNTransport{service: rpc, route: source}, nil)
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "v"}}
	require.NoError(t, s.recorder(nil, wal.WrapNode(qviews.StreamingNode{PChannel: "p0"}, source), req)(&internalpb.SearchResults{HitLocations: loc}))

	_, err := s.Read(ctx, loc, []int64{101}, nil)
	require.NoError(t, err)
	require.Same(t, source, rpc.readReplica)
}

func TestSearchHitReadErrors(t *testing.T) {
	for _, err := range []error{
		viewerror.NewViewInvalidated("expired"),
		viewerror.NewViewNotFound("gone"),
		viewerror.NewOnShutdownError("stopping"),
		viewerror.NewNotPrimaryError("moved"),
		status.Error(codes.Unavailable, "disconnected"),
		&viewerror.NodeSessionUnavailable{NodeID: 11, Cause: picker.ErrSubConnNotExist},
	} {
		require.ErrorIs(t, hitReadError(err), merr.ErrQueryViewNotReady)
	}
	require.True(t, errors.Is(hitReadError(context.Canceled), context.Canceled))
	require.True(t, errors.Is(hitReadError(context.DeadlineExceeded), context.DeadlineExceeded))
	require.ErrorIs(t, hitReadError(merr.ErrParameterInvalid), merr.ErrParameterInvalid)
}

type fakeLocationStream struct {
	chunk *internalpb.SearchResults
}

func (s *fakeLocationStream) Recv() (*internalpb.SearchResults, error) {
	c := s.chunk
	s.chunk = nil
	return c, nil
}

func (*fakeLocationStream) Interrupt() (*internalpb.SearchResults, error) { return nil, nil }
func (*fakeLocationStream) Close() error                                  { return nil }

type recordingLocationViewClient struct {
	legacyService
	reads *testPhysicalReads
}

func (c *recordingLocationViewClient) SearchOnView(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{
		HitLocations: &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{8}},
	}}, nil
}

func (c *recordingLocationViewClient) SearchOnViewStream(ctx context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
	return &fakeLocationStream{chunk: &internalpb.SearchResults{
		HitLocations: &internalpb.SearchHitLocations{SegmentIds: []int64{9}, SegmentOffsets: []int64{4}},
	}}, nil
}

func (c *recordingLocationViewClient) UnavailableQueryNodes() ([]int64, <-chan struct{}) {
	return nil, nil
}

func (c *recordingLocationViewClient) ReadHitsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return c.reads.ReadHitsOnView(ctx, node, req)
}

func TestSearchHitLocationClientTracksExecutingWALReplica(t *testing.T) {
	paramtable.Init()
	planned := &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 1}, Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 11}}
	executed := &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 2}, Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 12}}
	reads := &testPhysicalReads{}
	inner := &recordingLocationViewClient{reads: reads}
	routes := testHitRoutes(t, inner)
	routes.client.wal = wal.NewRouter(&fakeSNTransport{service: inner, route: executed}, nil)
	routes.client.hitRoutes = routes
	client := routes.client.dispatch(dispatchOptions{})
	ctx := t.Context()
	node := wal.WrapNode(qviews.StreamingNode{PChannel: "p0"}, planned)
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "v0"}}

	resp, err := client.SearchOnView(ctx, node, req)
	require.NoError(t, err)
	_, err = routes.Read(ctx, resp.GetLegacyResults().GetHitLocations(), []int64{101}, nil)
	require.NoError(t, err)
	require.Same(t, executed, reads.readReplica)

	reads.readReplica = nil
	stream, err := client.SearchOnViewStream(ctx, node, req)
	require.NoError(t, err)
	chunk, err := stream.Recv()
	require.NoError(t, err)
	_, err = routes.Read(ctx, chunk.GetHitLocations(), []int64{101}, nil)
	require.NoError(t, err)
	require.Same(t, executed, reads.readReplica)
}

type fakeReadHitsViewService struct {
	legacyService
	changed chan struct{}
	resp    *viewpb.ReadHitsOnViewResponse
	err     error
}

func (f *fakeReadHitsViewService) UnavailableQueryNodes() ([]int64, <-chan struct{}) {
	return nil, f.changed
}

func (f *fakeReadHitsViewService) ReadHitsOnView(context.Context, qviews.WorkNode, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	return f.resp, f.err
}

func TestSearchHitRoutesCircuitBreakerAndRetryContext(t *testing.T) {
	paramtable.Init()
	shardID := &viewpb.ShardID{ReplicaId: 1, Vchannel: "v0"}
	version := &viewpb.QueryViewVersion{QueryVersion: 3}
	for _, tc := range []struct {
		name           string
		resp           *viewpb.ReadHitsOnViewResponse
		err            error
		wantErr        error
		wantAttributed bool
		wantRetained   bool
		wantViewExcl   bool
		wantNodeExcl   bool
	}{
		{
			name:           "view invalidated excludes view and marks retained",
			err:            viewerror.NewViewInvalidated("expired"),
			wantErr:        merr.ErrQueryViewNotReady,
			wantAttributed: true,
			wantRetained:   true,
			wantViewExcl:   true,
		},
		{
			name:           "gone node excludes node and marks retained",
			err:            &viewerror.NodeSessionUnavailable{NodeID: 11, Cause: picker.ErrSubConnNotExist, Gone: true},
			wantErr:        merr.ErrQueryViewNotReady,
			wantAttributed: true,
			wantRetained:   true,
			wantNodeExcl:   true,
		},
		{
			name:           "rate limit status is terminal",
			resp:           &viewpb.ReadHitsOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceRateLimit)}},
			wantErr:        merr.ErrServiceRateLimit,
			wantAttributed: true,
			wantRetained:   false,
		},
		{
			name:           "local client error is not worker attributed",
			err:            &viewerror.LocalClientError{Cause: viewerror.NewOnShutdownError("closing")},
			wantErr:        merr.ErrQueryViewNotReady,
			wantAttributed: false,
			wantRetained:   false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := make(chan struct{})
			inner := &fakeReadHitsViewService{changed: changed, resp: tc.resp, err: tc.err}
			shardClient := newTestShard(2, nil, inner)
			defer shardClient.Close()
			routes := &searchHitRoutes{client: shardClient}
			loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
			req := &viewpb.SearchOnViewRequest{ShardId: shardID, Version: version, LegacyReq: &internalpb.SearchRequest{CollectionID: 100}}
			require.NoError(t, routes.recorder(nil, qviews.QueryNode{ID: 11}, req)(&internalpb.SearchResults{HitLocations: loc}))

			r := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), r)
			_, err := routes.Read(ctx, loc, []int64{101}, nil)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantAttributed, r.WorkerAttributedFailure())
			require.Equal(t, tc.wantRetained, r.RetainedFailure())

			attempt := beginRoutingAttempt(ctx, shardClient.breaker, "v0", nil, changed)
			require.Equal(t, tc.wantViewExcl, len(attempt.constraints.GetExcludedQueryViews()) > 0)
			require.Equal(t, tc.wantNodeExcl, len(attempt.constraints.GetExcludedQueryNodeIds()) > 0)
		})
	}
}

func TestSearchHitRoutesRejectInvalidWorkerSources(t *testing.T) {
	ctx := t.Context()
	routes := &searchHitRoutes{}
	node := qviews.NewQueryNode(1)
	req := &viewpb.SearchOnViewRequest{}
	record := routes.recorder(nil, node, req)
	foreign := &internalpb.SearchHitLocations{SegmentIds: []int64{1}, SegmentOffsets: []int64{2}, SourceIndices: []uint32{7}}
	require.Error(t, record(&internalpb.SearchResults{HitLocations: foreign}))
	require.Error(t, record(&internalpb.SearchResults{SubResults: []*internalpb.SubSearchResults{{HitLocations: foreign}}}))
	require.Empty(t, routes.owners)
	for _, loc := range []*internalpb.SearchHitLocations{
		nil, foreign, {SegmentIds: []int64{1}}, {SegmentIds: []int64{1}, SegmentOffsets: []int64{2}},
	} {
		_, err := routes.Read(ctx, loc, []int64{101}, nil)
		require.Error(t, err)
	}
	_, err := routes.Read(ctx, &internalpb.SearchHitLocations{}, nil, nil)
	require.NoError(t, err)
	shard := newTestShard(2, nil, &legacyServiceClient{
		searchOnViewStream: func(context.Context, qviews.WorkNode, *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			return nil, merr.ErrServiceUnavailable
		},
	})
	defer shard.Close()
	shard.hitRoutes = routes
	_, err = shard.dispatch(dispatchOptions{}).SearchOnViewStream(ctx, node, req)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Empty(t, routes.owners)
}

func TestPinnedReadAvoidsTransientWorkerWithoutPickerRevision(t *testing.T) {
	routes := testHitRoutes(t, &fakeReadHitsViewService{err: merr.ErrServiceUnavailable})
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "v0"}, LegacyReq: &internalpb.SearchRequest{CollectionID: 3}}
	record := routes.recorder(&dispatchObservation{hasDifferentReplica: true}, qviews.QueryNode{ID: 11}, req)
	require.NoError(t, record(&internalpb.SearchResults{HitLocations: loc}))
	r := NewQueryRetryContext()
	_, err := routes.Read(WithQueryRetryContext(t.Context(), r), loc, []int64{101}, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	transient := r.takeTransient(logicalShard{3, "v0"})
	require.NotNil(t, transient)
	require.Nil(t, transient.changed)
	require.Equal(t, []int64{11}, transient.avoid)
}
