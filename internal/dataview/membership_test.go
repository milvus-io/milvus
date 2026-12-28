package dataview

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestDataViewMembershipSharesOnlyCommittedPrefixes(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManager()
	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch"}})
	require.NoError(t, err)
	event := func(id int64) FlushDataViewEvent {
		return FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segmentWithManifestVersion(id, "ch", 100, 1)}}
	}
	first := event(1)
	for id := int64(2); id <= 64; id++ {
		first.Segments = append(first.Segments, segmentWithManifestVersion(id, "ch", 100, 1))
	}
	flushAndCommit(t, m, first)
	oldVersion := flushAndCommit(t, m, event(65))
	ref, err := m.Get(ctx, 1, oldVersion)
	require.NoError(t, err)
	require.NotNil(t, ref)
	original := ref.DataView()
	state := m.getState(1)
	old := state.latest.view.Shards[0].Partitions[0]

	_, _, abort, err := m.PrepareFlush(ctx, event(999))
	require.NoError(t, err)
	abort()
	prepared, commit, _, err := m.PrepareFlush(ctx, event(66))
	require.NoError(t, err)
	commit()
	current := state.latest.view.Shards[0].Partitions[0]
	require.Len(t, current.SegmentIds, 66)
	require.Same(t, &old.SegmentIds[0], &current.SegmentIds[0])
	require.Same(t, &old.SegmentManifestVersions[0], &current.SegmentManifestVersions[0])
	require.Same(t, &old.SegmentTransformStartAfterTimeticks[0], &current.SegmentTransformStartAfterTimeticks[0])
	require.Equal(t, len(old.SegmentIds), cap(old.SegmentIds))
	require.Equal(t, len(old.SegmentManifestVersions), cap(old.SegmentManifestVersions))
	require.Equal(t, len(old.SegmentTransformStartAfterTimeticks), cap(old.SegmentTransformStartAfterTimeticks))
	require.Equal(t, int64(66), current.SegmentIds[65])

	// Prepared results, including idempotent replays, belong to the caller.
	replay, commit, _, err := m.PrepareFlush(ctx, event(66))
	require.NoError(t, err)
	commit()
	change, commit, _, err := m.PublishChange(ctx, ChangeGroupDataViewEvent{CollectionID: 1, NewSegments: event(66).Segments})
	require.NoError(t, err)
	commit()
	for _, result := range []*viewpb.DataViewOfCollection{prepared, replay, change} {
		p := result.Shards[0].Partitions[0]
		p.SegmentIds[0], p.SegmentManifestVersions[0], p.SegmentTransformStartAfterTimeticks[0] = 999, 999, 999
	}
	require.Equal(t, int64(1), current.SegmentIds[0])
	require.Equal(t, int64(1), current.SegmentManifestVersions[0])
	require.Zero(t, current.SegmentTransformStartAfterTimeticks[0])

	// Replacing a revision and dropping a member must not change a pinned view.
	bump := event(1)
	bump.Segments[0].ManifestVersion = 2
	flushAndCommit(t, m, bump)
	publishAndCommit(t, m, ChangeGroupDataViewEvent{CollectionID: 1, SupersededSegmentIDs: []int64{2}})
	require.NoError(t, m.GarbageCollect(ctx, 1, 1))
	require.True(t, proto.Equal(original, ref.DataView()))
	require.NotContains(t, state.latest.view.Shards[0].Partitions[0].SegmentIds, int64(2))
	minimum, found, busy := m.MinManifestVersion(1, 1)
	require.True(t, found && !busy)
	require.Equal(t, int64(1), minimum)
	ref.Deref()
	require.NoError(t, m.GarbageCollect(ctx, 1, 1))
	minimum, found, busy = m.MinManifestVersion(1, 1)
	require.True(t, found && !busy)
	require.Equal(t, int64(2), minimum)
	_, found, busy = m.MinManifestVersion(1, 2)
	require.False(t, found || busy)
}

func TestDataViewRecoverySharesColumnsInVersionOrder(t *testing.T) {
	ctx := t.Context()
	state := newCollectionState(1)
	m, _ := newTestManager()
	makeView := func(v int64) *viewpb.DataViewOfCollection {
		view := transformTestView(v, 50)
		shard := view.Shards[0]
		shard.GrowingTransformStartAfterTimetick = 100
		shard.CompactedTransformStartAfterTimetick = 50
		p := shard.Partitions[0]
		for id := int64(11); id < 65+v; id++ {
			p.SegmentIds = append(p.SegmentIds, id)
			p.SegmentManifestVersions = append(p.SegmentManifestVersions, 1)
			p.SegmentTransformStartAfterTimeticks = append(p.SegmentTransformStartAfterTimeticks, 50)
		}
		return view
	}
	duplicate := makeView(100)
	duplicate.Shards[0].Partitions[0].SegmentManifestVersions[0] = 9
	loadRecoveredCollection(ctx, state, []*viewpb.DataViewOfCollection{makeView(100), makeView(101), makeView(99), duplicate})
	require.NoError(t, m.restoreTransformFrontiers(ctx, state))
	earlier := state.versions[protoVersionToStruct(version(100, 0))]
	left := earlier.view.Shards[0].Partitions[0]
	right := state.latest.view.Shards[0].Partitions[0]
	require.Equal(t, int64(1), left.SegmentManifestVersions[0])
	require.Same(t, &left.SegmentIds[0], &right.SegmentIds[0])
	require.Len(t, right.SegmentIds, len(left.SegmentIds)+1)
	require.True(t, proto.Equal(makeView(100), earlier.view))
	require.True(t, proto.Equal(makeView(101), state.latest.view))
}
