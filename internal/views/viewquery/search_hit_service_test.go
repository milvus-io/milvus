//go:build test && dynamic

package viewquery

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type pinnedHitProvider struct {
	fakeTaskProvider
	store hitpin.Store
}

func (p *pinnedHitProvider) SearchHitPins(context.Context, qviews.ShardID) (*hitpin.Store, error) {
	return &p.store, nil
}

type serviceHit struct{ released bool }

func (*serviceHit) ID() int64                                           { return 42 }
func (h *serviceHit) Release()                                          { h.released = true }
func (h *serviceHit) TakeHitHandles(map[int64]struct{}) []hitpin.Handle { return []hitpin.Handle{h} }

func TestReadAndReleaseSearchHitOnWorker(t *testing.T) {
	ctx := context.Background()
	provider := &pinnedHitProvider{}
	server, stop := startSearchStreamTestServer(t, &Framework{pins: provider})
	defer stop()
	handle := &serviceHit{}
	shard, version := testShardID(), testVersion()
	token, err := provider.store.Publish(ctx, hitpin.Snapshot{View: qviews.QueryViewKey{ShardID: shard, QueryViewVersion: version}, CollectionID: 7, GrowingTS: 90}, &internalpb.SearchHitLocations{SegmentIds: []int64{42}, SegmentOffsets: []int64{8}}, handle, time.Now().Add(time.Minute))
	require.NoError(t, err)
	defer provider.store.Close()
	req := &viewpb.ReadSearchHitsRequest{ShardId: shard.IntoProto(), Version: version.IntoProto(), Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 90}, CollectionId: 7, PinToken: token, OutputFieldIds: []int64{100}, Segments: []*viewpb.SegmentHitOffsets{{SegmentId: 42, Offsets: []int64{9}}}}
	_, err = server.ReadSearchHits(ctx, req)
	require.Error(t, err)
	_, err = server.ReleaseSearchHits(ctx, &viewpb.ReleaseSearchHitsRequest{ShardId: req.ShardId, PinToken: token})
	require.NoError(t, err)
	require.True(t, handle.released)
	_, err = server.ReadSearchHits(ctx, req)
	require.Error(t, err)
}
