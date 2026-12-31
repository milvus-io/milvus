package dataview

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRecoveryBootstrapsSegmentsAndGlobalStatsTogether(t *testing.T) {
	catalog := &fakeDataViewCatalog{}
	calls := 0
	info := &viewpb.GlobalStatsInfo{Ref: &viewpb.GlobalStatsRef{
		CollectionId: 1, Vchannel: "ch-1", Field: &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: 3},
	}, Format: "map", Main: 30}
	project := func(context.Context, int64, *viewpb.DataViewOfCollection) ([]LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
		calls++
		return []LoadableSegment{segment(10, "ch-1", 100)}, []*viewpb.GlobalStatsInfo{info}, nil
	}
	manager, err := RecoverManager(t.Context(), catalog, recoverAllCollections, projectSegments(), []int64{1},
		map[int64][]string{1: {"ch-1", "ch-2"}}, WithGlobalStatsProjector(project))
	require.NoError(t, err)
	var published *api.CollectionDataView
	t.Cleanup(manager.RegisterDataViewListener(func(_ int64, view *api.CollectionDataView) { published = view }))
	require.NotNil(t, published)
	require.Equal(t, []int64{102}, published.Shard("ch-1").InitializedGlobalFields)
	require.Empty(t, published.Shard("ch-2").InitializedGlobalFields)
	require.Equal(t, 1, calls)
	require.Len(t, catalog.views, 1)
	view := catalog.views[0]
	require.Len(t, view.GlobalStatsLoadInfo, 1)
	require.True(t, proto.Equal(info, view.GlobalStatsLoadInfo[0]))
	require.Len(t, view.Shards, 2)
	for _, shard := range view.Shards {
		if shard.Vchannel == "ch-1" {
			require.Len(t, shard.Partitions, 1)
			require.Equal(t, []int64{10}, shard.Partitions[0].GetSegmentIds())
			require.Len(t, shard.GlobalStats, 1)
			require.True(t, proto.Equal(info.Ref.Field, shard.GlobalStats[0]))
		} else {
			require.Empty(t, shard.GetGlobalStats())
		}
	}
}

func TestRecomputePublishesPendingGlobalRegistration(t *testing.T) {
	manager, catalog := newTestManager()
	_, err := manager.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	var published *api.CollectionDataView
	t.Cleanup(manager.RegisterDataViewListener(func(_ int64, view *api.CollectionDataView) { published = view }))
	original := published.Shard("ch-1")
	pending := []*viewpb.GlobalStatsInfo{{
		Ref: &viewpb.GlobalStatsRef{
			CollectionId: 1, Vchannel: "ch-1", Field: &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: 1},
		},
		Format: "map", HasUnresolvedSegments: true,
	}}
	manager.globalStatsProjector = func(context.Context, int64, *viewpb.DataViewOfCollection) ([]LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
		return nil, pending, nil
	}
	before := catalog.saveCall
	for range 2 {
		_, err = manager.RecomputeNow(t.Context(), 1, projectSegments())
		require.NoError(t, err)
	}
	require.Equal(t, before+1, catalog.saveCall)
	require.Empty(t, original.InitializedGlobalFields)
	require.Equal(t, []int64{102}, published.Shard("ch-1").InitializedGlobalFields)
	require.Empty(t, published.Shard("ch-1").GlobalStats)

	pending = nil
	_, err = manager.RecomputeNow(t.Context(), 1, projectSegments())
	require.NoError(t, err)
	require.Equal(t, before+2, catalog.saveCall)
	require.Empty(t, published.Shard("ch-1").InitializedGlobalFields)
}

func TestGlobalOnlyCompactionPublishesImmutableDataView(t *testing.T) {
	manager, catalog := newTestManager()
	current := int64(1)
	manager.globalStatsProjector = func(context.Context, int64, *viewpb.DataViewOfCollection) ([]LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
		info := &viewpb.GlobalStatsInfo{Ref: &viewpb.GlobalStatsRef{
			CollectionId: 1, Vchannel: "ch-1", Field: &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: current},
		}, Format: "map", Main: current * 10}
		if current == 1 {
			info.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: []int64{99}}}
		}
		return []LoadableSegment{segment(10, "ch-1", 100)}, []*viewpb.GlobalStatsInfo{info}, nil
	}
	_, err := manager.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	_, err = manager.RecomputeNow(t.Context(), 1, projectSegments())
	require.NoError(t, err)
	old, err := manager.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer old.Deref()
	before := catalog.saveCall
	current = 3
	_, err = manager.RecomputeNow(t.Context(), 1, projectSegments())
	require.NoError(t, err)
	next, err := manager.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer next.Deref()
	require.EqualValues(t, 1, old.DataView().Shards[0].GlobalStats[0].Version)
	require.EqualValues(t, 3, next.DataView().Shards[0].GlobalStats[0].Version)
	require.EqualValues(t, 10, old.DataView().GlobalStatsLoadInfo[0].Main)
	require.EqualValues(t, 30, next.DataView().GlobalStatsLoadInfo[0].Main)
	require.Equal(t, before+1, catalog.saveCall)
	_, err = manager.RecomputeNow(t.Context(), 1, projectSegments())
	require.NoError(t, err)
	require.Equal(t, before+1, catalog.saveCall, "unchanged descriptors are a no-op")

	// Restart from the persisted snapshots while Meta has moved forward again.
	current = 4
	recovered, err := RecoverManager(t.Context(), catalog,
		func(context.Context, int64) (bool, error) { return true, nil }, projectSegments(),
		[]int64{1}, map[int64][]string{1: {"ch-1"}}, WithGlobalStatsProjector(manager.globalStatsProjector))
	require.NoError(t, err)
	pinned, err := recovered.Get(t.Context(), 1, old.Version())
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.EqualValues(t, 1, pinned.DataView().GlobalStatsLoadInfo[0].Ref.Field.Version)
	require.EqualValues(t, 10, pinned.DataView().GlobalStatsLoadInfo[0].Main)
	newest, err := recovered.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer newest.Deref()
	require.EqualValues(t, 4, newest.DataView().GlobalStatsLoadInfo[0].Ref.Field.Version)
	require.EqualValues(t, 40, newest.DataView().GlobalStatsLoadInfo[0].Main)
	require.NoError(t, recovered.GarbageCollect(t.Context(), 1, 1))
	stillPinned, err := recovered.Get(t.Context(), 1, old.Version())
	require.NoError(t, err)
	require.NotNil(t, stillPinned, "ordinary View references protect the load snapshot")
	require.Contains(t, recovered.ReferencedSegments(), int64(99), "a pinned descriptor protects its legacy files")
	ids, busy := recovered.ReferencedSegmentsNonBlocking()
	require.Empty(t, busy)
	require.Contains(t, ids, int64(99))
	require.Contains(t, recovered.ReferencedGlobalStats(), old.DataView().GlobalStatsLoadInfo[0])
	stillPinned.Deref()
	pinned.Deref()

	// Orphan GC can run while the catalog delete is in flight.
	catalog.dropHook = func() {
		require.Contains(t, recovered.ReferencedGlobalStats(), old.DataView().GlobalStatsLoadInfo[0])
	}
	catalog.dropErr = context.DeadlineExceeded
	require.ErrorIs(t, recovered.GarbageCollect(t.Context(), 1, 1), context.DeadlineExceeded)
	restored, err := recovered.Get(t.Context(), 1, old.Version())
	require.NoError(t, err)
	require.NotNil(t, restored)
	restored.Deref()
	catalog.dropHook, catalog.dropErr = nil, nil
	require.NoError(t, recovered.GarbageCollect(t.Context(), 1, 1))
	removed, err := recovered.Get(t.Context(), 1, old.Version())
	require.NoError(t, err)
	require.Nil(t, removed, "load snapshots disappear with ordinary DataView GC")
	require.NotContains(t, recovered.ReferencedSegments(), int64(99))
	ids, busy = recovered.ReferencedSegmentsNonBlocking()
	require.Empty(t, busy)
	require.NotContains(t, ids, int64(99))
	require.NotContains(t, recovered.ReferencedGlobalStats(), old.DataView().GlobalStatsLoadInfo[0])
}

func TestGlobalFlushNeverMutatesPublishedSnapshotOnSameMembership(t *testing.T) {
	manager, _ := newTestManager()
	manager.globalStatsProjector = func(context.Context, int64, *viewpb.DataViewOfCollection) ([]LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
		return nil, nil, nil
	}
	_, err := manager.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	old, err := manager.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer old.Deref()
	event := FlushDataViewEvent{CollectionID: 1}
	plain, commit, _, err := manager.PrepareFlush(t.Context(), event)
	require.NoError(t, err)
	commit()
	require.True(t, proto.Equal(old.Version(), plain.GetDataVersion()), "a registered projector does not advance a plain flush")

	event.HasGlobalStatsDelta = true
	next, _, abort, err := manager.PrepareFlush(t.Context(), event)
	require.NoError(t, err)
	defer abort()
	require.Greater(t, next.DataVersion.StreamingVersion, old.Version().StreamingVersion)
	next.Shards[0].GlobalStats = []*viewpb.FieldGlobalStatsRef{{FieldId: 102, GlobalId: 1, Version: 1}}
	require.Empty(t, old.DataView().Shards[0].GlobalStats)
}

func TestBindGlobalStatsProjectsRegisteredFields(t *testing.T) {
	info := func(id int64, ids ...int64) *viewpb.GlobalStatsInfo {
		v := &viewpb.GlobalStatsInfo{Format: "map", Ref: &viewpb.GlobalStatsRef{CollectionId: 1, Vchannel: "ch", Field: &viewpb.FieldGlobalStatsRef{FieldId: 100, GlobalId: id, Version: 1}}}
		if len(ids) > 0 {
			v.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 10, SegmentIds: ids}}
		}
		return v
	}
	view := &viewpb.DataViewOfCollection{CollectionId: 1, Shards: []*viewpb.DataViewOfShard{{Vchannel: "ch"}}}
	complete, legacy := info(1), info(2, 9)
	complete.Ref.Field.FieldId = 101
	heads := []*viewpb.GlobalStatsInfo{complete, legacy}
	BindGlobalStats(view, heads)
	require.Equal(t, []*viewpb.FieldGlobalStatsRef{legacy.Ref.Field, complete.Ref.Field}, view.Shards[0].GlobalStats)
	require.Same(t, complete, heads[0])

	pending := info(3)
	pending.HasUnresolvedSegments = true
	pending.Main = 42
	pending.Partitions = []*viewpb.GlobalStatsPartition{{PartitionId: 10, Main: 22}}
	BindGlobalStats(view, []*viewpb.GlobalStatsInfo{complete, pending})
	require.Len(t, view.GlobalStatsLoadInfo, 2)
	want := &viewpb.GlobalStatsInfo{Ref: pending.Ref, Format: "map", HasUnresolvedSegments: true}
	require.True(t, proto.Equal(want, view.GlobalStatsLoadInfo[0]))
	require.Same(t, complete, view.GlobalStatsLoadInfo[1])
	require.Equal(t, []*viewpb.FieldGlobalStatsRef{complete.Ref.Field}, view.Shards[0].GlobalStats)
	require.EqualValues(t, 42, pending.Main)

	BindGlobalStats(view, nil)
	require.Empty(t, view.GlobalStatsLoadInfo)
	require.Empty(t, view.Shards[0].GlobalStats)
}
