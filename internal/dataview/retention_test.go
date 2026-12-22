package dataview

import (
	"context"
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
		entry := &versionEntry{view: view, refs: &versionRefCounter{}}
		state.versions[protoVersionToStruct(view.DataVersion)] = entry
		if state.latest == nil || compareDataVersion(view.DataVersion, state.latest.view.DataVersion) > 0 {
			state.latest = entry
		}
		return entry
	}
	old := add(1, 1, 9, 50, 30, "p_1v0", "other_1v1")
	add(1, 2, 0, 100, 80, "p_1v0", "other_1v1")
	add(2, 1, 0, 70, 60, "p_2v0")
	check := func(want uint64) {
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

func TestSnapshotGCProtection(t *testing.T) {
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
		entry := &versionEntry{view: view, refs: &versionRefCounter{}}
		state.versions[protoVersionToStruct(view.DataVersion)] = entry
		state.latest = entry
		return entry
	}
	add(1, 1, 0, 0).isTombstone = true
	add(2, 2, 10, 20) // retained without a reader
	add(3, 3, 30, 20)
	add(4, 3, 35, 25)
	add(5, 4, 40, 30)
	var refs []DataViewRef
	for _, v := range []int64{3, 4, 5} {
		ref, err := m.Get(t.Context(), 1, version(v, 0))
		require.NoError(t, err)
		refs = append(refs, ref)
	}
	before := m.SnapshotGCProtection()
	require.Equal(t, map[int64]struct{}{10: {}, 102: {}, 103: {}, 104: {}, 105: {}}, before.Segments)
	require.Equal(t, map[int64][]int64{10: {3, 4}}, before.PinnedManifestVersions)
	require.Equal(t, map[string]uint64{"v": 10, "empty": 1}, before.MinRetainedTransformStarts)
	require.Empty(t, before.BusyCollections)
	require.True(t, before.CoversPins(1))
	require.True(t, before.CoversPins(-1))
	other, err := m.Get(t.Context(), 1, version(2, 0))
	require.NoError(t, err)
	require.False(t, before.CoversPins(1))
	require.False(t, before.CoversPins(-1))
	other.Deref()
	require.True(t, before.CoversPins(1))
	for _, ref := range refs {
		ref.Deref()
	}
	require.Empty(t, m.SnapshotGCProtection().PinnedManifestVersions)
	require.Equal(t, []int64{3, 4}, before.PinnedManifestVersions[10])
	require.NoError(t, m.GarbageCollect(t.Context(), 1, 1))
	after := m.SnapshotGCProtection()
	require.Equal(t, map[int64]struct{}{10: {}, 105: {}}, after.Segments)
	require.Equal(t, uint64(30), after.MinRetainedTransformStarts["v"])
}

func TestSnapshotGCProtectionBusyCollection(t *testing.T) {
	m := newManager(t.Context(), &fakeDataViewCatalog{}, nil)
	synctest.Test(t, func(t *testing.T) {
		for _, id := range []int64{1, 2} {
			_, err := m.OnCreateCollection(t.Context(), CreateCollectionDataViewEvent{
				CollectionID: id, VChannels: []string{"v"}, TransformStarts: map[string]uint64{"v": uint64(id)},
			})
			require.NoError(t, err)
		}
		before := m.SnapshotGCProtection()
		m.states[1].mu.Lock()
		require.False(t, before.CoversPins(1))
		done := make(chan RetainedDataViewProtection, 1)
		go func() { done <- m.SnapshotGCProtection() }()
		synctest.Wait()
		m.states[1].mu.Unlock()
		select {
		case result := <-done:
			require.Equal(t, map[int64]struct{}{1: {}}, result.BusyCollections)
			require.False(t, result.CoversPins(1))
			require.False(t, result.CoversPins(-1))
			require.True(t, result.CoversPins(2))
			require.Equal(t, uint64(2), result.MinRetainedTransformStarts["v"])
		default:
			t.Fatal("GC waited for a collection lock")
		}
		require.Empty(t, m.SnapshotGCProtection().BusyCollections)
	})
}
