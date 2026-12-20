// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dataview

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// publishAndCommit runs the batch publish atomic-txn flow: PublishChange under
// the Collection lock, persists the prepared snapshot through the catalog (as
// the txn does alongside SegmentMeta + the group record), then commit() to load
// it into memory.
func publishAndCommit(t *testing.T, manager Manager, event ChangeGroupDataViewEvent) *viewpb.DataVersion {
	view, commit, abort, err := manager.PublishChange(context.Background(), event)
	require.NoError(t, err)
	require.NotNil(t, commit)
	require.NotNil(t, abort)
	if mgr, ok := manager.(*dataViewManager); ok {
		require.NoError(t, mgr.catalog.Update(context.Background(), metastore.SaveDataView(view)))
	}
	commit()
	return view.GetDataVersion()
}

func TestManagerPublishChangeAddsMembersRemovesSuperseded(t *testing.T) {
	ctx := context.Background()
	manager, catalog := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	v := flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segmentWithManifestVersion(10, "ch-1", 100, 3)}})
	requireVersion(t, v, 2, 0)

	// A batch publish adds its new member and retires the superseded parent in
	// one snapshot, advancing only compact_version.
	v = publishAndCommit(t, manager, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segmentWithManifestVersion(20, "ch-1", 100, 5)},
		SupersededSegmentIDs: []int64{10},
	})
	requireVersion(t, v, 2, 1)

	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	latest := ref.DataView()
	requireVersion(t, latest.GetDataVersion(), 2, 1)
	require.Equal(t, []int64{20}, latest.GetShards()[0].GetPartitions()[0].GetSegmentIds())
	require.Equal(t, []int64{5}, latest.GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions())
	// The superseded parent is gone from the latest snapshot.
	require.Len(t, catalog.views, 3)
}

func TestManagerPublishChangeStreamingVersionUntouched(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})
	// Streaming flush advances streaming_version; a later batch publish must
	// not race it: streaming stays put, compact advances.
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(30, "ch-1", 100)}})
	v := publishAndCommit(t, manager, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{30},
	})
	requireVersion(t, v, 3, 1)
}

func TestManagerPublishChangeIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	manager, catalog := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})

	event := ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{10},
	}
	v := publishAndCommit(t, manager, event)
	requireVersion(t, v, 2, 1)
	beforeViews := len(catalog.views)

	// An idempotent replay (e.g. the READY-replay probe after recovery) sees an
	// unchanged membership and returns the current snapshot without a new
	// version.
	v = publishAndCommit(t, manager, event)
	requireVersion(t, v, 2, 1)
	require.Equal(t, beforeViews, len(catalog.views))

	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	require.Equal(t, []int64{20}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
}

func TestManagerPublishChangeCommitLoadsMemory(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})

	view, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segmentWithManifestVersion(20, "ch-1", 100, 7)},
		SupersededSegmentIDs: []int64{10},
	})
	require.NoError(t, err)
	require.NotNil(t, view)
	commit()

	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	requireVersion(t, ref.Version(), 2, 1)
	require.Equal(t, []int64{20}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
	require.Equal(t, []int64{7}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentManifestVersions())
	require.NotNil(t, abort)
}

func TestManagerPublishChangeAbortDoesNotPublish(t *testing.T) {
	ctx := context.Background()
	manager, catalog := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})

	view, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{10},
	})
	require.NoError(t, err)
	require.NotNil(t, view)
	abort()
	// The abort releases the lock without loading anything; Latest is untouched.
	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	requireVersion(t, ref.Version(), 2, 0)
	require.Equal(t, []int64{10}, ref.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
	require.NotNil(t, commit)
	before := catalog.saveCall

	// A retry after the abort publishes a fresh version.
	_ = publishAndCommit(t, manager, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{10},
	})
	require.Equal(t, before+1, catalog.saveCall)
}

func TestManagerPublishChangeDroppedCollectionNoop(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	_, err = manager.OnDropCollection(ctx, 1)
	require.NoError(t, err)

	view, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{10},
	})
	require.NoError(t, err)
	require.Nil(t, view)
	require.NotNil(t, commit)
	require.NotNil(t, abort)
	commit()
	abort()
}

func TestManagerPublishChangeRemovesSupersededAlignedManifestVersions(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	_, err = manager.RecomputeNow(ctx, 1, projectSegments(
		segmentWithManifestVersion(10, "ch-1", 100, 3),
		segmentWithManifestVersion(11, "ch-1", 100, 4),
		segmentWithManifestVersion(12, "ch-1", 100, 5),
	))
	require.NoError(t, err)

	v := publishAndCommit(t, manager, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segmentWithManifestVersion(20, "ch-1", 100, 6)},
		SupersededSegmentIDs: []int64{11},
	})
	requireVersion(t, v, 1, 2)
	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	partition := ref.DataView().GetShards()[0].GetPartitions()[0]
	require.Equal(t, []int64{10, 12, 20}, partition.GetSegmentIds())
	require.Equal(t, []int64{3, 5, 6}, partition.GetSegmentManifestVersions())
}

func TestManagerPublishChangeRejectsConflictingLocation(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})

	_, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID: 1,
		// Same Segment ID under a conflicting channel/location.
		NewSegments: []LoadableSegment{segment(10, "ch-2", 100)},
	})
	require.Error(t, err)
	require.Nil(t, commit)
	require.Nil(t, abort)
}

func TestManagerPublishChangeRejectsInvalidRemovalID(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	_, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{-1},
	})
	require.Error(t, err)
	require.Nil(t, commit)
	require.Nil(t, abort)
}

func TestManagerPublishChangeRejectsMemberSupersededOverlap(t *testing.T) {
	ctx := context.Background()
	manager, _ := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	// A Segment in both lists would be added then silently deleted, making a
	// published member vanish; the group model guarantees disjointness, so the
	// manager rejects the caller misuse defensively.
	_, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{20},
	})
	require.Error(t, err)
	require.Nil(t, commit)
	require.Nil(t, abort)
}

func TestManagerPublishChangePublishErrorKeepsState(t *testing.T) {
	ctx := context.Background()
	manager, catalog := newTestManager()
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(10, "ch-1", 100)}})

	before := catalog.saveCall
	catalog.saveErr = errors.New("save failed")
	// The catalog failure surfaces from SaveDataView (simulated here as the
	// caller's composite txn failed); abort() releases the lock, Latest keeps
	// the old snapshot, and the version is NOT burned.
	view, commit, abort, err := manager.PublishChange(ctx, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(20, "ch-1", 100)},
		SupersededSegmentIDs: []int64{10},
	})
	require.NoError(t, err)
	require.NotNil(t, view)
	require.Error(t, catalog.SaveDataView(ctx, view))
	abort()

	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	requireVersion(t, ref.Version(), 2, 0)
	require.Equal(t, before, catalog.saveCall)
	require.NotNil(t, commit)
}

func TestHandoffMinimumAcrossPublications(t *testing.T) {
	ctx := t.Context()
	manager, _ := newTestManager()
	check := func(s, c, minS, minC int64) {
		t.Helper()
		ref, err := manager.Latest(ctx, 1)
		require.NoError(t, err)
		defer ref.Deref()
		requireVersion(t, ref.Version(), s, c)
		requireVersion(t, ref.DataView().GetMinimumHandoffDataVersion(), minS, minC)
	}
	_, err := manager.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"v1"}})
	require.NoError(t, err)
	check(1, 0, 1, 0)
	for id := int64(1); id <= 6; id++ {
		flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(id, "v1", 10)}})
	}
	check(7, 0, 1, 0)
	imp := ChangeGroupDataViewEvent{CollectionID: 1, NewSegments: []LoadableSegment{segment(7, "v1", 10)}}
	publishAndCommit(t, manager, imp)
	check(7, 1, 7, 1)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(8, "v1", 10)}})
	check(8, 0, 7, 1)
	layout := ChangeGroupDataViewEvent{CollectionID: 1, NewSegments: []LoadableSegment{segment(9, "v1", 10)}, SupersededSegmentIDs: []int64{8}, PreserveHandoffBase: true}
	publishAndCommit(t, manager, layout)
	check(8, 1, 7, 1)
	publishAndCommit(t, manager, imp) // Idempotent import replay preserves the bound.
	check(8, 1, 7, 1)
	_, err = manager.RecomputeNow(ctx, 1, projectSegments(segment(9, "v1", 10)))
	require.NoError(t, err)
	check(8, 2, 8, 2)
	_, err = manager.AdvanceSchema(ctx, 1, 2, nil)
	require.NoError(t, err)
	check(8, 3, 8, 3)
}

func TestLegacyDataViewHandoffMinimum(t *testing.T) {
	ctx := t.Context()
	catalog := &fakeDataViewCatalog{views: []*viewpb.DataViewOfCollection{{CollectionId: 1, DataVersion: version(7, 3), Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1"}}}}}
	manager, err := RecoverManager(ctx, catalog, recoverAllCollections, nil, nil, nil)
	require.NoError(t, err)
	flushAndCommit(t, manager, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(1, "v1", 10)}})
	ref, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	defer ref.Deref()
	requireVersion(t, ref.DataView().GetMinimumHandoffDataVersion(), 7, 3)
	requireVersion(t, inheritHandoffMinimumDataVersion(nil, version(1, 0)), 1, 0)
}

func TestHandoffMinimumAtFirstPublication(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManager()
	// A rejected bootstrap cannot establish a version or a handoff bound.
	bootstrap := BootstrapCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"v1"}, Segments: []LoadableSegment{{}}}
	_, err := m.OnBootstrapCollection(ctx, bootstrap)
	require.Error(t, err)
	bootstrap.Segments = nil
	m.frontierProjector = func(context.Context, int64) (map[string]uint64, error) { return nil, context.DeadlineExceeded }
	_, err = m.OnBootstrapCollection(ctx, bootstrap)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	m.frontierProjector = func(context.Context, int64) (map[string]uint64, error) { return map[string]uint64{}, nil }
	_, err = m.OnBootstrapCollection(ctx, bootstrap)
	require.Error(t, err)
	state := m.getState(1)
	require.Nil(t, m.collectionDataViewLocked(state))
	// A layout-only publication without a base starts at its own version.
	m.frontierProjector = nil
	v := publishAndCommit(t, m, ChangeGroupDataViewEvent{CollectionID: 1, NewSegments: []LoadableSegment{segment(1, "v1", 10)}, PreserveHandoffBase: true})
	requireVersion(t, v, 1, 0)
	require.Equal(t, protoVersionToStruct(v), m.collectionDataViewLocked(state).MinimumHandoffDataVersion)
	_, err = m.OnDropCollection(ctx, 1)
	require.NoError(t, err)
	require.Nil(t, m.collectionDataViewLocked(state))
	v, err = m.OnBootstrapCollection(ctx, bootstrap)
	require.NoError(t, err)
	require.Nil(t, v)
}
