//go:build test && dynamic

package qvresource

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/transformlogbuffer"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestQueryViewTransformSegment_ReleaseReleasesPhysicalSegment(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.Release(context.Background())
	require.NoError(t, err)
	assert.True(t, segment.released)
}

func TestQueryViewTransformSegment_ReleaseIsIdempotent(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	require.NoError(t, wrapped.Release(context.Background()))
	require.NoError(t, wrapped.Release(context.Background()))
	assert.Equal(t, 1, segment.releaseCount)
}

func TestQueryViewTransformSegment_AppliesDeleteForMatchingPartition(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: 101,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
				},
				{
					PartitionId: 100,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}},
				},
			},
		}},
	}))
	require.NoError(t, err)

	assert.Equal(t, []uint64{99, 99}, segment.deletedTS)
	assert.Equal(t, "v1", wrapped.VChannel())
	assert.Equal(t, uint64(50), wrapped.TransformStartAfterTimeTick())
}

func TestQueryViewTransformSegment_AppliesAllPartitionsDelete(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: common.AllPartitionsID,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{2, 3}}}},
				},
			},
		}},
	}))
	require.NoError(t, err)

	require.NotNil(t, segment.deletedPKs)
	assert.Equal(t, 2, segment.deletedPKs.Len())
	assert.Equal(t, []uint64{99, 99}, segment.deletedTS)
}

func TestQueryViewTransformSegment_FiltersDeleteByPKCandidate(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100, candidateOK: true, hits: []bool{false, true, false}}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	err := wrapped.ApplyTransform(context.Background(), qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{
					PartitionId: 100,
					PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
				},
			},
		}},
	}))
	require.NoError(t, err)

	require.NotNil(t, segment.deletedPKs)
	require.Equal(t, 1, segment.deletedPKs.Len())
	assert.Equal(t, storage.NewInt64PrimaryKey(2), segment.deletedPKs.Get(0))
	assert.Equal(t, []uint64{99}, segment.deletedTS)
}

type transformSegmentWithLazyBloom struct {
	*fakeQVSegment
	bloom         *pkoracle.BloomFilterSet
	deleteStarted chan struct{}
	finishDelete  chan struct{}
}

func (s *transformSegmentWithLazyBloom) PkCandidateExist() bool {
	return s.bloom.PkCandidateExist()
}

func (s *transformSegmentWithLazyBloom) BatchPkExist(lc *storage.BatchLocationsCache) []bool {
	return s.bloom.BatchPkExist(lc)
}

func (s *transformSegmentWithLazyBloom) Delete(ctx context.Context, pks storage.PrimaryKeys, timestamps []uint64) error {
	err := s.fakeQVSegment.Delete(ctx, pks, timestamps)
	close(s.deleteStarted)
	select {
	case <-s.finishDelete:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type transformDeleteTestStream struct {
	ctx     context.Context
	cancel  context.CancelFunc
	handler wal.TransformLogEventHandler
}

func (s *transformDeleteTestStream) AcquireStream(context.Context, string) (wal.TransformLogStream, error) {
	return s, nil
}

func (s *transformDeleteTestStream) Subscribe(_ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
	s.handler = opt.Handler
	return transformDeleteTestSubscription{channel: opt.VChannel}, nil
}

func (s *transformDeleteTestStream) Done() <-chan struct{} { return s.ctx.Done() }
func (s *transformDeleteTestStream) Error() error          { return nil }
func (s *transformDeleteTestStream) Close() error {
	s.cancel()
	return nil
}

type transformDeleteTestSubscription struct{ channel string }

func (s transformDeleteTestSubscription) ID() int64        { return 1 }
func (s transformDeleteTestSubscription) VChannel() string { return s.channel }
func (s transformDeleteTestSubscription) Close() error     { return nil }

func TestQueryViewTransformSegment_AppliesDeleteWhileBloomIsLoading(t *testing.T) {
	const channel = "v1"
	const startTick, deleteTick = 50, 99
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	stream := &transformDeleteTestStream{ctx: streamCtx, cancel: stopStream}
	buffer := transformlogbuffer.New(stream, 1)
	defer buffer.Close()
	view := qviews.NewQueryViewAtQueryNode(
		&viewpb.QueryViewMeta{Vchannel: channel, TransformStartAfterTimetick: startTick},
		&viewpb.QueryViewOfQueryNode{NodeId: 1},
	).(*qviews.QueryViewAtQueryNode)
	guard, err := buffer.Acquire(ctx, view)
	require.NoError(t, err)
	defer guard.Release()

	readStarted := make(chan struct{})
	bloom := pkoracle.NewLazyBloomFilterSet(ctx, 10, 100, func(ctx context.Context, _ func([]*storage.PkStatistics)) error {
		close(readStarted)
		<-ctx.Done()
		return ctx.Err()
	})
	segment := &transformSegmentWithLazyBloom{
		fakeQVSegment: &fakeQVSegment{id: 10, partitionID: 100},
		bloom:         bloom,
		deleteStarted: make(chan struct{}),
		finishDelete:  make(chan struct{}),
	}
	reg, err := buffer.RegisterSegment(ctx, newQueryViewTransformSegment(segment, channel, startTick))
	require.NoError(t, err)
	defer reg.Unregister()
	defer bloom.Refund()

	stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: channel, SyncUp: &wal.TransformLogSyncUp{TimeTick: startTick}})
	require.NoError(t, reg.WaitCatchup(ctx))
	entry := &streamingpb.TransformLogEntry{
		TimeTick: deleteTick,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PartitionId: 100,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42, 43}}}},
			}},
		}},
	}
	go stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: channel, Entry: entry})

	select {
	case <-readStarted:
	case <-ctx.Done():
		t.Fatal("Bloom load did not start")
	}
	select {
	case <-segment.deleteStarted:
	case <-ctx.Done():
		t.Fatal("Delete waited for the blocked Bloom load")
	}

	require.NotNil(t, segment.deletedPKs)
	require.Equal(t, 2, segment.deletedPKs.Len())
	assert.Equal(t, storage.NewInt64PrimaryKey(42), segment.deletedPKs.Get(0))
	assert.Equal(t, storage.NewInt64PrimaryKey(43), segment.deletedPKs.Get(1))
	assert.Equal(t, []uint64{deleteTick, deleteTick}, segment.deletedTS)

	waitCtx, stopWait := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stopWait()
	require.ErrorIs(t, reg.WaitTransformVisible(waitCtx, deleteTick), context.DeadlineExceeded)
	require.ErrorIs(t, guard.WaitTransformVisible(waitCtx, deleteTick), context.DeadlineExceeded)
	close(segment.finishDelete)
	require.NoError(t, reg.WaitTransformVisible(ctx, deleteTick))
	require.NoError(t, guard.WaitTransformVisible(ctx, deleteTick))
}

func TestQueryViewTransformSegment_ReturnsErrorForMalformedDeletePrimaryKeys(t *testing.T) {
	segment := &fakeQVSegment{id: 10, partitionID: 100}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)

	var err error
	require.NotPanics(t, func() {
		err = wrapped.ApplyTransform(context.Background(), qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
			TimeTick: 99,
			Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
				Blocks: []*streamingpb.TransformDeleteBlock{
					{
						PartitionId: 100,
						PrimaryKeys: &schemapb.IDs{},
					},
				},
			}},
		}))
	})
	require.Error(t, err)
	assert.Nil(t, segment.deletedPKs)
}

type recordingTransformSegment struct {
	*queryViewTransformSegment
	received *qnview.PreparedTransformEntry
}

func (s *recordingTransformSegment) ApplyTransform(ctx context.Context, entry *qnview.PreparedTransformEntry) error {
	s.received = entry
	return s.queryViewTransformSegment.ApplyTransform(ctx, entry)
}

type recordingPKSegment struct {
	*fakeQVSegment
	cache       *storage.BatchLocationsCache
	beforeCheck func()
}

func (s *recordingPKSegment) BatchPkExist(cache *storage.BatchLocationsCache) []bool {
	s.cache = cache
	if s.beforeCheck != nil {
		s.beforeCheck()
	}
	cache.Locations(uint(s.id), bloomfilter.BasicBF)
	cache.Locations(1, bloomfilter.BlockedBF)
	return s.hits
}

func TestQueryViewTransformSegment_SharedLiveAndReplayDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	parse := mockey.Mock(storage.ParseIDs2PrimaryKeysBatch).Build()
	defer parse.UnPatch()
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	stream := &transformDeleteTestStream{ctx: streamCtx, cancel: stop}
	buffer := transformlogbuffer.New(stream, 2)
	defer buffer.Close()
	view := qviews.NewQueryViewAtQueryNode(
		&viewpb.QueryViewMeta{Vchannel: "v1", TransformStartAfterTimetick: 50},
		&viewpb.QueryViewOfQueryNode{NodeId: 1},
	).(*qviews.QueryViewAtQueryNode)
	guard, err := buffer.Acquire(ctx, view)
	require.NoError(t, err)
	defer guard.Release()
	stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: "v1", SyncUp: &wal.TransformLogSyncUp{TimeTick: 50}})

	// Hold one live candidate and both replay workers at the same cache lookup.
	checking := make(chan struct{}, 3)
	resume := make(chan struct{})
	wait := func() {
		checking <- struct{}{}
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	candidate := func(id int64, hits ...bool) *recordingPKSegment {
		return &recordingPKSegment{
			fakeQVSegment: &fakeQVSegment{id: id, partitionID: 100, candidateOK: true, hits: hits},
			beforeCheck:   wait,
		}
	}
	all := candidate(1, true, true, true)
	unavailable := &recordingPKSegment{fakeQVSegment: &fakeQVSegment{id: 2, partitionID: 100}}
	partial := candidate(3, true, false, true)
	none := candidate(4, false, false, false)
	entry := &streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{
				{PartitionId: 101}, // Invalid keys must not fail unrelated partitions.
				{PartitionId: 100, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{
					StrId: &schemapb.StringArray{Data: []string{"a", "b", "c"}},
				}}},
			},
		}},
	}
	var segments []*recordingTransformSegment
	register := func(s *recordingPKSegment) qnview.TransformRegistration {
		t.Helper()
		segment := &recordingTransformSegment{queryViewTransformSegment: newQueryViewTransformSegment(s, "v1", 50)}
		segments = append(segments, segment)
		reg, err := buffer.RegisterSegment(ctx, segment)
		require.NoError(t, err)
		return reg
	}
	live := register(all)
	defer live.Unregister()
	bypass := register(unavailable)
	defer bypass.Unregister()
	require.NoError(t, live.WaitCatchup(ctx))
	require.NoError(t, bypass.WaitCatchup(ctx))
	go stream.handler.Handle(wal.TransformLogStreamEvent{VChannel: "v1", Entry: entry})
	select {
	case <-checking:
	case <-ctx.Done():
		t.Fatal("live candidate did not start")
	}
	replayPartial := register(partial)
	defer replayPartial.Unregister()
	replayNone := register(none)
	defer replayNone.Unregister()
	for range 2 {
		select {
		case <-checking:
		case <-ctx.Done():
			t.Fatal("replay workers did not overlap")
		}
	}
	close(resume)
	require.NoError(t, guard.WaitTransformVisible(ctx, 99))
	for _, reg := range []qnview.TransformRegistration{live, bypass, replayPartial, replayNone} {
		require.NoError(t, reg.WaitTransformVisible(ctx, 99))
	}
	require.NotNil(t, segments[0].received)
	for _, s := range segments[1:] {
		require.Same(t, segments[0].received, s.received)
	}
	require.Equal(t, 1, parse.Times())
	require.NotNil(t, all.cache)
	require.Same(t, all.cache, partial.cache)
	require.Same(t, all.cache, none.cache)
	require.Nil(t, unavailable.cache)
	require.Nil(t, none.deletedPKs)
	require.Nil(t, none.deletedTS)
	require.Equal(t, []uint64{99, 99, 99}, all.deletedTS)
	require.Same(t, all.deletedPKs, unavailable.deletedPKs)
	require.Equal(t, all.deletedTS, unavailable.deletedTS)
	require.NotSame(t, &all.deletedTS[0], &unavailable.deletedTS[0])
	require.Equal(t, []uint64{99, 99}, partial.deletedTS)
	require.Equal(t, 2, cap(partial.deletedTS))
	require.Equal(t, storage.NewVarCharPrimaryKey("a"), partial.deletedPKs.Get(0))
	require.Equal(t, storage.NewVarCharPrimaryKey("c"), partial.deletedPKs.Get(1))

	// Only a matching registration should observe the malformed first block.
	bad := &fakeQVSegment{id: 5, partitionID: 101}
	reg, err := buffer.RegisterSegment(ctx, newQueryViewTransformSegment(bad, "v1", 50))
	require.NoError(t, err)
	defer reg.Unregister()
	require.ErrorContains(t, reg.WaitTransformVisible(ctx, 99), "transform delete primary keys are empty")
	require.Nil(t, bad.deletedPKs)
}

func TestQueryViewTransformSegment_FilterFallback(t *testing.T) {
	segment := &fakeQVSegment{id: 1, partitionID: 100, candidateOK: true, hits: []bool{false}}
	wrapped := newQueryViewTransformSegment(segment, "v1", 50)
	require.NoError(t, wrapped.ApplyTransform(t.Context(), nil))
	require.NoError(t, wrapped.ApplyTransform(t.Context(), qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{})))
	entry := qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PartitionId: 100,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			}},
		}},
	})
	segment.err = context.Canceled
	var ctx context.Context
	require.ErrorIs(t, wrapped.ApplyTransform(ctx, entry), context.Canceled)
	block := entry.DeleteBlocks()[0]
	keys, err := block.PrimaryKeys()
	require.NoError(t, err)
	ticks := []uint64{99, 99}
	require.Same(t, keys, segment.deletedPKs)
	require.Equal(t, ticks, segment.deletedTS)

	// An unusable cache or an unknown PK representation must preserve all deletes.
	segment.hits = []bool{true, false}
	unavailable := mockey.Mock((*qnview.PreparedTransformDeleteBlock).LocationsCache).Return(nil, context.Canceled).Build()
	got, gotTicks := filterMaybeHitPrimaryKeys(segment, block, keys)
	unavailable.UnPatch()
	require.Same(t, keys, got)
	require.Equal(t, ticks, gotTicks)
	unknown := mockey.Mock((*storage.Int64PrimaryKeys).Type).Return(schemapb.DataType_None).Build()
	defer unknown.UnPatch()
	got, gotTicks = filterMaybeHitPrimaryKeys(segment, block, keys)
	require.Same(t, keys, got)
	require.Equal(t, ticks, gotTicks)
}

func TestQueryViewTransformSegment_LazyTimestamps(t *testing.T) {
	entry := qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PartitionId: 100,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
			}},
		}},
	})
	boxed := mockey.Mock((*storage.BatchLocationsCache).PKs).Build()
	defer boxed.UnPatch()
	timestamps := mockey.Mock(repeatedTimeTicks).Build()
	defer timestamps.UnPatch()
	apply := func(hits ...bool) *fakeQVSegment {
		t.Helper()
		s := &fakeQVSegment{partitionID: 100, candidateOK: hits != nil, hits: hits}
		require.NoError(t, newQueryViewTransformSegment(s, "v1", 50).ApplyTransform(t.Context(), entry))
		return s
	}

	require.Nil(t, apply(false, false, false).deletedTS)
	require.Zero(t, timestamps.Times())
	partial := apply(false, true, false)
	require.Equal(t, []uint64{99}, partial.deletedTS)
	require.Equal(t, 1, cap(partial.deletedTS))
	require.Zero(t, timestamps.Times())

	all := apply(true, true, true)
	require.Equal(t, []uint64{99, 99, 99}, all.deletedTS)
	noCandidate := apply()
	require.Equal(t, all.deletedTS, noCandidate.deletedTS)
	require.NotSame(t, &all.deletedTS[0], &noCandidate.deletedTS[0])
	require.Equal(t, 2, timestamps.Times())
	require.Zero(t, boxed.Times())
}

func TestQueryViewTransformSegment_ZeroHitAllocations(t *testing.T) {
	entry := qnview.NewPreparedTransformEntry(&streamingpb.TransformLogEntry{
		TimeTick: 99,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			}},
		}},
	})
	block := entry.DeleteBlocks()[0]
	keys, err := block.PrimaryKeys()
	require.NoError(t, err)
	segment := &recordingPKSegment{fakeQVSegment: &fakeQVSegment{id: 1, candidateOK: true, hits: []bool{false, false}}}
	empty, ticks := filterMaybeHitPrimaryKeys(segment, block, storage.NewInt64PrimaryKeys(0))
	require.Nil(t, empty)
	require.Nil(t, ticks)
	require.Nil(t, segment.cache)

	// Keep the cache and the candidate's hit mask live to isolate the filter's own allocations.
	allocs := testing.AllocsPerRun(100, func() {
		filterMaybeHitPrimaryKeys(segment, block, keys)
	})
	require.Zero(t, allocs)
}
