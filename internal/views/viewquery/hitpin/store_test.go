package hitpin

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type testSegment struct {
	releases atomic.Int32
}

func (*testSegment) ID() int64  { return 7 }
func (s *testSegment) Release() { s.releases.Add(1) }
func (s *testSegment) TakeHitHandles(ids map[int64]struct{}) []Handle {
	if _, ok := ids[s.ID()]; ok {
		return []Handle{s}
	}
	return nil
}

func TestPinnedReadOutlivesRelease(t *testing.T) {
	var store Store
	var segment testSegment
	snap := Snapshot{CollectionID: 7, TransformTS: 19}
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7, 7}, SegmentOffsets: []int64{6, 4}}
	token, err := store.Publish(t.Context(), snap, loc, &segment, time.Now().Add(time.Hour))
	require.NoError(t, err)
	read := func(map[int64]Handle) error { t.Fatal("unexpected read"); return nil }
	group := &viewpb.SegmentHitOffsets{SegmentId: 7, Offsets: []int64{5}}
	require.Error(t, store.Read(snap, token, []*viewpb.SegmentHitOffsets{group}, read))
	group.Offsets = []int64{4, 6, 4}
	wrong := snap
	wrong.TransformTS++
	require.Error(t, store.Read(wrong, token, []*viewpb.SegmentHitOffsets{group}, read))
	require.NoError(t, store.Read(snap, token, []*viewpb.SegmentHitOffsets{group}, func(handles map[int64]Handle) error {
		require.Same(t, &segment, handles[7])
		store.Release(snap.View.ShardID, token)
		store.Release(snap.View.ShardID, token)
		store.Close()
		require.Error(t, store.Read(snap, token, []*viewpb.SegmentHitOffsets{group}, read))
		require.Zero(t, segment.releases.Load())
		return nil
	}))
	require.EqualValues(t, 1, segment.releases.Load())
}

func TestAbandonedPinExpires(t *testing.T) {
	var store Store
	var segment testSegment
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{0}}
	_, err := store.Publish(context.Background(), Snapshot{}, loc, &segment, time.Now().Add(100*time.Millisecond))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return segment.releases.Load() == 1 }, 3*time.Second, time.Millisecond)
	store.Close()
	_, err = store.Publish(t.Context(), Snapshot{}, loc, &segment, time.Now().Add(time.Hour))
	require.Error(t, err)
	require.EqualValues(t, 1, segment.releases.Load())
}

func TestPinsIdentifyWALOwnerIncarnation(t *testing.T) {
	var first, restarted Store
	defer first.Close()
	defer restarted.Close()
	publish := func(owner *Store) []byte {
		loc := &internalpb.SearchHitLocations{SegmentIds: []int64{7}, SegmentOffsets: []int64{4}}
		token, err := owner.Publish(t.Context(), Snapshot{}, loc, &testSegment{}, time.Now().Add(time.Hour))
		require.NoError(t, err)
		return token
	}
	a, b, c := publish(&first), publish(&first), publish(&restarted)
	require.NotEqual(t, a, b)
	require.True(t, SameIssuer(a, b))
	require.False(t, SameIssuer(a, c))
}
