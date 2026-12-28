package dataview

import (
	"context"
	"maps"
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDataViewRetentionSkipsLockedCollections(t *testing.T) {
	// The first manager may initialize process-wide config watchers. Keep
	// their network I/O outside the synctest bubble even in a shuffled run.
	m := newManager(t.Context(), &fakeDataViewCatalog{}, nil)
	synctest.Test(t, func(t *testing.T) {
		for _, event := range []CreateCollectionDataViewEvent{
			{CollectionID: 1, VChannels: []string{"other_1v0"}, TransformStarts: map[string]uint64{"other_1v0": 10}},
			{CollectionID: 2, VChannels: []string{"p_2v0"}, TransformStarts: map[string]uint64{"p_2v0": 20}},
			{CollectionID: 3, VChannels: []string{"p_3v0"}, TransformStarts: map[string]uint64{"p_3v0": 30}},
		} {
			_, err := m.OnCreateCollection(t.Context(), event)
			require.NoError(t, err)
		}
		m.states[1].mu.Lock()
		m.states[2].mu.Lock()
		done := make(chan map[string]uint64, 1)
		go func() { done <- m.DataViewRetention("p") }()
		synctest.Wait()
		m.states[1].mu.Unlock()
		m.states[2].mu.Unlock()
		select {
		case result := <-done:
			require.Equal(t, map[string]uint64{"p_3v0": 30}, result)
		default:
			t.Fatal("retention RPC waited for a collection lock")
		}
		require.Equal(t, map[string]uint64{"p_2v0": 20, "p_3v0": 30}, m.DataViewRetention("p"))
	})
}

func TestDataViewRetentionOldestVersion(t *testing.T) {
	catalog := &fakeDataViewCatalog{}
	m := NewManager(catalog, nil).(*dataViewManager)
	add := func(id int64, streaming, compact, w, a uint64, channels ...string) *versionEntry {
		state := m.states[id]
		if state == nil {
			state = newCollectionState(id)
			m.states[id] = state
		}
		view := &viewpb.DataViewOfCollection{CollectionId: id, DataVersion: &viewpb.DataVersion{StreamingVersion: int64(streaming), CompactVersion: int64(compact)}}
		for _, channel := range channels {
			view.Shards = append(view.Shards, &viewpb.DataViewOfShard{Vchannel: channel, GrowingTransformStartAfterTimetick: w, CompactedTransformStartAfterTimetick: a})
		}
		entry := newVersionEntry(view)
		state.putVersionLocked(entry)
		if state.latest == nil || compareDataVersion(view.DataVersion, state.latest.view.DataVersion) > 0 {
			state.latest = entry
		}
		return entry
	}
	old := add(1, 1, 9, 50, 30, "p_1v0", "other_1v1")
	add(1, 2, 0, 100, 80, "p_1v0", "other_1v1")
	add(2, 1, 0, 70, 60, "p_2v0")
	check := func(want uint64) {
		ts, found, busy := m.MinTransformStart(1, "p_1v0")
		require.True(t, found && !busy)
		require.Equal(t, want, ts)
		require.Equal(t, map[string]uint64{"p_1v0": want, "p_2v0": 60}, m.DataViewRetention("p"))
	}
	m.states[3] = newCollectionState(3)
	check(30)
	// Live QV references preserve the old snapshot even during version GC.
	old.refs.count = 1
	require.NoError(t, m.GarbageCollect(t.Context(), 1, 1))
	check(30)
	old.refs.count = 0
	// Inspect the actual mark-before-delete window, then fail the catalog I/O.
	catalog.dropHook = func() {
		require.True(t, old.isTombstone)
		check(30)
	}
	catalog.dropErr = merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	require.Error(t, m.GarbageCollect(t.Context(), 1, 1))
	require.False(t, old.isTombstone)
	check(30)
	catalog.dropErr = nil
	require.NoError(t, m.GarbageCollect(t.Context(), 1, 1))
	check(80)
	floor := m.DataViewRetention("missing")
	require.Empty(t, floor)
	// Unknown legacy coverage pins the result to zero.
	add(4, 1, 0, 0, 80, "p_4v0")
	floor = m.DataViewRetention("p")
	require.Equal(t, map[string]uint64{"p_1v0": 80, "p_2v0": 60, "p_4v0": 0}, floor)
}

func TestDataViewRetentionFailedRecoveryBootstrap(t *testing.T) {
	catalog := &fakeDataViewCatalog{}
	m, err := RecoverManager(t.Context(), catalog, recoverAllCollections,
		func(context.Context, int64, *viewpb.DataViewOfCollection) ([]LoadableSegment, error) {
			return nil, merr.WrapErrServiceUnavailableMsg("projection unavailable")
		}, []int64{1}, map[int64][]string{1: {"p_1v0"}})
	require.NoError(t, err)
	require.Empty(t, m.DataViewRetention("p"))
	// Return known shards without inventing a frontier for the missing snapshot.
	_, err = m.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{CollectionID: 2, VChannels: []string{"p_2v0"}, TransformStarts: map[string]uint64{"p_2v0": 100}})
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"p_2v0": 100}, m.DataViewRetention("p"))
	// A successful retry installs the lower frontier and makes GC progress safe.
	_, err = m.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"p_1v0"}, TransformStarts: map[string]uint64{"p_1v0": 10}})
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"p_1v0": 10, "p_2v0": 100}, m.DataViewRetention("p"))
}

func TestRetainedVersionQueries(t *testing.T) {
	m := newManager(t.Context(), &fakeDataViewCatalog{}, nil)
	state := newCollectionState(1)
	m.states[1] = state
	add := func(v, manifest int64, w, a uint64) *versionEntry {
		view := &viewpb.DataViewOfCollection{
			CollectionId: 1, DataVersion: version(v, 0),
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel: "v", GrowingTransformStartAfterTimetick: w, CompactedTransformStartAfterTimetick: a,
				Partitions: []*viewpb.DataViewOfPartition{{
					SegmentIds: []int64{10, 100 + v}, SegmentManifestVersions: []int64{manifest, 0},
				}},
			}, {Vchannel: "empty", GrowingTransformStartAfterTimetick: 500, CompactedTransformStartAfterTimetick: 1}},
		}
		entry := newVersionEntry(view)
		state.putVersionLocked(entry)
		state.latest = entry
		return entry
	}
	latest := add(3, 3, 40, 30)
	old := add(1, 0, 20, 10)
	old.isTombstone = true
	add(2, 3, 35, 25)
	state.latest = latest
	check := func(collection, segment, want int64, found, busy bool) {
		t.Helper()
		v, ok, locked := m.MinManifestVersion(collection, segment)
		require.Equal(t, want, v)
		require.Equal(t, found, ok)
		require.Equal(t, busy, locked)
	}
	check(1, 10, 0, true, false)
	check(1, 101, 0, true, false)
	check(1, 99, 0, false, false)
	check(2, 10, 0, false, false)
	require.NotContains(t, m.ReferencedSegments(), int64(101))
	ids, busy := m.ReferencedSegmentsNonBlocking()
	require.Empty(t, busy)
	require.Contains(t, ids, int64(101))
	require.True(t, m.HasLaggingManifest(-1, func(id int64) (int64, bool) { return 3, true }))
	require.False(t, m.HasLaggingManifest(2, nil))
	require.True(t, m.HasLaggingManifest(1, func(int64) (int64, bool) { return 0, false }))
	require.NoError(t, m.GarbageCollect(t.Context(), 1, 2))
	calls := map[int64]int{}
	current := func(id int64) (int64, bool) {
		require.True(t, state.mu.TryLock())
		state.mu.Unlock()
		require.True(t, m.mu.TryLock())
		m.mu.Unlock()
		calls[id]++
		return map[int64]int64{10: 3}[id], true
	}
	require.False(t, m.HasLaggingManifest(-1, current))
	require.Equal(t, map[int64]int{10: 1, 102: 1, 103: 1}, calls)
	require.NoError(t, m.GarbageCollect(t.Context(), 1, 1))
	check(1, 10, 3, true, false)
	check(1, 103, 0, true, false)
	check(1, 102, 0, false, false)
	require.False(t, m.HasLaggingManifest(1, current))
	state.mu.Lock()
	defer state.mu.Unlock()
	check(1, 10, 0, false, true)
	require.True(t, m.RetainsBefore(1, version(1, 0)))
	require.True(t, m.HasLaggingManifest(-1, nil))
	require.True(t, m.HasLaggingManifest(1, nil))
	_, busy = m.ReferencedSegmentsNonBlocking()
	require.Contains(t, busy, int64(1))
}

func TestMinTransformStartUnavailable(t *testing.T) {
	m := newManager(t.Context(), &fakeDataViewCatalog{}, nil)
	m.states[1] = newCollectionState(1)
	for _, id := range []int64{1, 2} {
		_, ok, busy := m.MinTransformStart(id, "missing")
		require.False(t, ok || busy)
	}
	m.states[1].mu.Lock()
	defer m.states[1].mu.Unlock()
	_, ok, busy := m.MinTransformStart(1, "v")
	require.False(t, ok)
	require.True(t, busy)
}

func TestManifestIndexRetainedVersions(t *testing.T) {
	state := newCollectionState(1)
	put := func(sequence, firstID, lastID, firstVersion int64) manifestIndex {
		partition := &viewpb.DataViewOfPartition{PartitionId: 1}
		for id := firstID; id <= lastID; id++ {
			partition.SegmentIds = append(partition.SegmentIds, id)
			partition.SegmentManifestVersions = append(partition.SegmentManifestVersions, 0)
			partition.SegmentTransformStartAfterTimeticks = append(partition.SegmentTransformStartAfterTimeticks, 1)
		}
		partition.SegmentManifestVersions[0] = firstVersion
		entry := newVersionEntry(&viewpb.DataViewOfCollection{
			CollectionId: 1, DataVersion: version(sequence, 0),
			Shards: []*viewpb.DataViewOfShard{{Vchannel: "v", Partitions: []*viewpb.DataViewOfPartition{partition}}},
		})
		state.putVersionLocked(entry)
		state.latest = entry
		return entry.manifestVersions
	}
	check := func(index manifestIndex, id, want int64, present bool) {
		t.Helper()
		v, ok := index.get(id)
		require.Equal(t, present, ok)
		require.Equal(t, want, v)
		enumerated := maps.Collect(index.all())
		require.Len(t, enumerated, len(index.base)+len(index.added))
		v, ok = enumerated[id]
		require.Equal(t, present, ok)
		require.Equal(t, want, v)
	}

	check(manifestIndex{}, 1, 0, false)
	initial := put(1, 1, 16, 0)
	first := put(2, 1, 17, 0)
	second := put(3, 1, 18, 0)
	require.Equal(t, reflect.ValueOf(initial.base).Pointer(), reflect.ValueOf(second.base).Pointer())
	require.Equal(t, map[int64]int64{17: 0, 18: 0}, second.added)
	check(initial, 17, 0, false)
	check(first, 17, 0, true)
	check(first, 18, 0, false)
	check(second, 18, 0, true)

	// More than one eighth of the base starts a new base.
	rebased := put(4, 1, 19, 0)
	require.Len(t, rebased.base, 19)
	require.Empty(t, rebased.added)
	updated := put(5, 1, 19, 3)
	check(updated, 1, 3, true)
	check(rebased, 1, 0, true)
	removed := put(6, 2, 20, 0)
	check(removed, 1, 0, false)
	check(removed, 20, 0, true)
	check(updated, 1, 3, true)
}
