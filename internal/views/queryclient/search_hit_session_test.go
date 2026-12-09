package queryclient

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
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
	mu                          sync.Mutex
	reads, releases             int
	readReplica, releaseReplica *types.PChannelInfoAssigned
}

func (c *testPhysicalReads) ReadSearchHits(ctx context.Context, _ qviews.WorkNode, req *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error) {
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
	return &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(101, values...)}}, nil
}

func (c *testPhysicalReads) ReleaseSearchHits(ctx context.Context, _ qviews.WorkNode, _ *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releases++
	c.releaseReplica = contextutil.QueryWALReplica(ctx)
	return merr.Success(), nil
}

func TestSearchHitSessionRequiresPhysicalAgreement(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	rpc := &testPhysicalReads{}
	s := &SearchHitSession{client: rpc, owners: map[string]hitOwner{}}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "s"}, Version: &viewpb.QueryViewVersion{}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 99}, LegacyReq: &internalpb.SearchRequest{CollectionID: 3}}
	loc := func(token string, segments, offsets []int64, node int64) *internalpb.SearchHitLocations {
		l := &internalpb.SearchHitLocations{PinToken: []byte(token), SegmentIds: segments, SegmentOffsets: offsets}
		require.NoError(t, s.remember(ctx, qviews.QueryNode{ID: node}, req, &internalpb.SearchResults{HitLocations: l}))
		return l
	}
	a := loc("a", []int64{1, 2, 1}, []int64{7, 4, 8}, 1)
	b := loc("b", []int64{1}, []int64{7}, 1)
	c := loc("c", []int64{3}, []int64{1}, 2)
	fields := []int64{101}
	data, err := s.ReadFused(ctx, [][]SearchHitRef{{{a, 0}, {b, 0}}, {{a, 1}}, {{c, 0}}, {{a, 2}}, {{a, 0}}}, fields, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{107, 204, 301, 108, 107}, data[0].GetScalars().GetLongData().Data)
	require.Equal(t, 2, rpc.reads)
	for _, other := range []SearchHitRef{{a, 1}, {a, 2}, {loc("d", []int64{1}, []int64{7}, 2), 0}} {
		_, err = s.ReadFused(ctx, [][]SearchHitRef{{{b, 0}, other}}, fields, nil)
		require.Error(t, err)
		require.True(t, viewerror.AsViewError(err).IsViewInvalidated())
	}
	require.Equal(t, 2, rpc.reads)
	require.NoError(t, s.Close(ctx))
	require.NoError(t, s.Close(ctx))
	require.Equal(t, 4, rpc.releases)
}

func TestSearchHitRPCsKeepIssuingWALReplica(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	source := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 101}}
	other := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p0", WALReplicaID: 102}}
	rpc := &testPhysicalReads{}
	s := &SearchHitSession{client: rpc, owners: map[string]hitOwner{}}
	loc := &internalpb.SearchHitLocations{PinToken: []byte("token"), SegmentIds: []int64{7}, SegmentOffsets: []int64{8}}
	req := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "v"}}
	require.NoError(t, s.remember(contextutil.WithQueryWALReplica(ctx, source), qviews.StreamingNode{PChannel: "p0"}, req, &internalpb.SearchResults{HitLocations: loc}))
	ctx = contextutil.WithQueryWALReplica(ctx, other)
	_, err := s.Read(ctx, loc, []int64{101}, nil)
	require.NoError(t, err)
	require.NoError(t, s.Close(ctx))
	require.Same(t, source, rpc.readReplica)
	require.Same(t, source, rpc.releaseReplica)
}
