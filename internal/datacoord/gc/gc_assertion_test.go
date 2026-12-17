package gc

import (
	"context"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestSnapshotFileHandoff(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	sm := dm.SnapshotMeta
	t.Cleanup(sm.Close)
	gc := NewGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
	t.Cleanup(gc.Close)
	v0 := path.Join(cm.RootPath(), "index_files/4/5/2/3/key")
	require.NoError(t, cm.Write(ctx, v0, []byte("v0")))
	prefix := path.Join(cm.RootPath(), "index_files/4") + "/"
	file := path.Join(cm.RootPath(), "index_v1/1/2/3/4/5/key")
	require.NoError(t, cm.Write(ctx, file, []byte("data")))
	release, err := sm.PinSnapshotFiles(ctx, 1)
	require.NoError(t, err)
	for _, collection := range []int64{1, -1} {
		removed, err := gc.removeIndexFile(ctx, file, collection, 4)
		require.NoError(t, err)
		require.False(t, removed)
	}
	require.False(t, sm.IsCollectionCompactionBlocked(1))
	gc.removeV0Orphan(ctx, prefix, 4, nil)
	require.FileExists(t, v0)
	require.FileExists(t, file)
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 42, CollectionId: 1}, []int64{3}, []int64{4})
	release()
	removed, err := gc.removeIndexFile(ctx, file, 1, 4)
	require.NoError(t, err)
	require.False(t, removed)
	require.ErrorIs(t, gc.removeResourcePrefix(ctx, path.Dir(file)+"/", 1, 3), merr.ErrServiceNotReady)
	gc.removeV0Orphan(ctx, prefix, 4, nil)
	require.FileExists(t, v0)
	sm.RebuildAllSegmentProtection()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	gc.removeV0Orphan(canceled, prefix, 4, nil)
	require.FileExists(t, v0)
	gc.removeV0Orphan(ctx, prefix, 4, nil)
	require.NoFileExists(t, v0)
	removed, err = gc.removeIndexFile(ctx, file, 1, 4)
	require.NoError(t, err)
	require.True(t, removed)
	require.NoFileExists(t, file)
}

func TestGCAssertionResourceFileLayouts(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	gc := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{Cli: cm}}
	for _, tc := range []struct {
		file                       string
		collection, segment, build int64
	}{
		{"insert_log/1/2/3/file", 1, 3, -1},
		{"delta_log/1/2/3/5", 1, 3, -1},
		{"stats_log/1/2/3/4/5", 1, 3, -1},
		{"bm25_stats/1/2/3/4/5", 1, 3, -1},
		{"index_v1/1/2/3/4/5/key", 1, 3, 4},
		{"text_log/4/5/1/2/3/6/key", 1, 3, 4},
		{"json_key_index_log/4/5/1/2/3/6/key", 1, 3, 4},
		{"json_stats/1/4/5/1/2/3/6/key", 1, 3, 4},
		{"index_files/4/5/2/3/key", -1, -1, 4},
		{"insert_log/1/2/3/_index/4/5/key", 1, 3, 4},
		{"unknown/path", -1, -1, -1},
		{"invalid", -1, -1, -1},
		{"insert_log/bad/2/3/file", -1, 3, -1},
		{"insert_log/1", 1, -1, -1},
	} {
		t.Run(tc.file, func(t *testing.T) {
			c, s, b := gc.resourceFileIdentity(path.Join(cm.RootPath(), tc.file))
			require.Equal(t, tc.collection, c)
			require.Equal(t, tc.segment, s)
			require.Equal(t, tc.build, b)
		})
	}
	gc.Option.IndexMeta = &index.IndexMeta{}
	patch := mockey.Mock((*index.IndexMeta).CheckCleanSegmentIndex).Return(true, &model.SegmentIndex{CollectionID: 1, SegmentID: 3}).Build()
	defer patch.UnPatch()
	c, s, b := gc.resourceFileIdentity(path.Join(cm.RootPath(), "index_files/4/5/key"))
	require.EqualValues(t, 1, c)
	require.EqualValues(t, 3, s)
	require.EqualValues(t, 4, b)
	sm := snapshot.CreateTestSnapshotMeta(t)
	defer sm.LoaderCancel()
	gc.Option.SnapshotMeta = sm
	require.False(t, gc.resourceFileProtected(-1, -1, -1))
	sm.SnapshotID2Info.Insert(42, &datapb.SnapshotInfo{Id: 42, CollectionId: 1})
	require.True(t, gc.resourceFileProtected(-1, -1, -1))
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 42, CollectionId: 1}, nil, []int64{4})
	require.True(t, gc.resourceFileProtected(1, -1, 4))
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 43, CollectionId: 1}, []int64{3}, nil)
	require.False(t, gc.resourceFileProtected(1, 3, 999), "an unreferenced index is reclaimable even when the segment data is retained")
}

func TestGCAssertionQueuedDeletionRechecksAdmission(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	file := path.Join(cm.RootPath(), "insert_log/1/2/3/4/5")
	require.NoError(t, cm.Write(ctx, file, []byte("keep")))
	pool := conc.NewPool[struct{}](1)
	defer pool.Release()
	occupied := make(chan struct{})
	pool.Submit(func() (struct{}, error) { <-occupied; return struct{}{}, nil })
	sm := snapshot.CreateTestSnapshotMeta(t)
	t.Cleanup(sm.Close)
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{
		Cli: cm, RemoveObjectPool: pool, MissingTolerance: -time.Second, SnapshotMeta: sm,
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		gc.recycleUnusedBinLogWithChecker(ctx, path.Join(cm.RootPath(), "insert_log/"), "test", func(string, string) (int64, error) { return 3, nil }, func(*storage.ChunkObjectInfo, *meta.SegmentInfo) bool { return false })
	}()
	require.Eventually(t, func() bool { return pool.Waiting() > 0 }, time.Second, 5*time.Millisecond)
	release, err := sm.PinSnapshotFiles(ctx, 1)
	require.NoError(t, err)
	close(occupied)
	<-done
	release()
	exists, err := cm.Exist(ctx, file)
	require.NoError(t, err)
	require.True(t, exists)
}

func gcLiveCollectionMeta() *meta.Meta {
	m := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "coll"}})
	m.Segments = meta.NewSegmentsInfo(m.MetaStore)
	return m
}

func TestGCRecycleLegacyManifestAfterIndexRetirement(t *testing.T) {
	for _, state := range []string{"live", "dropping", "missing"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			m, dm, err := newMemoryMetaWithSnapshot(t)
			require.NoError(t, err)
			defer dm.SnapshotMeta.Close()
			if state == "missing" {
				m.MetaStore.SetCollectionSource(meta.NewMetaWithCollections().MetaStore.CollectionSource())
			} else {
				source := gcLiveCollectionMeta()
				if state == "dropping" {
					source.GetCollection(1).State = etcdpb.CollectionState_CollectionDropping
				}
				m.MetaStore.SetCollectionSource(source.MetaStore.CollectionSource())
			}
			base := path.Join(root, "files/insert_log/1/2/3")
			manifest := packed.MarshalManifestPath(base, 1)
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 3, CollectionID: 1, PartitionID: 2, State: commonpb.SegmentState_Dropped,
				StorageVersion: storage.StorageV3, ManifestPath: manifest, ManifestHasIndex: true,
			})))
			gc := NewGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
			defer gc.Close()
			io := NewGCManifestReadIO(t)
			// A different collection has not loaded its reference index. Neither
			// the legacy base nor either index can rely on global reference readiness.
			sm := dm.SnapshotMeta
			sm.SnapshotID2Info.Insert(90, &datapb.SnapshotInfo{Id: 90, CollectionId: 99})
			sm.RebuildAllSegmentProtection()
			data := path.Join(base, "data")
			require.NoError(t, cm.Write(ctx, data, []byte("data")))
			var entries []packed.ManifestIndexInfo
			var files []string
			for i, version := range []indexpb.IndexStorePathVersion{
				indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
				indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			} {
				buildID := int64(i + 4)
				builder := metautil.NewIndexPathBuilder(root, version, 1, 2, 3, buildID, 1).WithManifestPath(manifest)
				entries = append(entries, packed.ManifestIndexInfo{
					IndexID: buildID + 10, BuildID: buildID, IndexName: "idx", IndexType: "HNSW", IndexVersion: 1,
					IndexStorePathVersion: version, Path: builder.BuildPrefix(), IndexFileKeys: []string{"key"},
				})
				files = append(files, builder.BuildFilePath("key"))
				require.False(t, dm.IndexMeta.HasBuildInfo(buildID))
			}
			require.Equal(t, path.Join(root, "index_files/4/1/2/3/key"), files[0])
			require.Equal(t, path.Join(base, "_index/5/1/key"), files[1])
			defer mockey.Mock(packed.GetManifestIndexInfosAsync).Return(entries, nil).Build().UnPatch()

			// Install a pin after selection, before the nested deletes. The
			// manifest is the only retry list for these two retired builds.
			var segments, builds []int64
			pin := mockey.Mock((*GarbageCollector).markSegmentIndexesDeleted).To(func(_ *GarbageCollector, _ context.Context, indexes []*model.SegmentIndexSummary) error {
				require.Empty(t, indexes)
				sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 91, CollectionId: 1}, segments, builds)
				return nil
			}).Build()
			defer pin.UnPatch()
			for i, file := range files {
				for _, f := range files {
					require.NoError(t, cm.Write(ctx, f, []byte("index")))
				}
				builds = []int64{int64(i + 4)}
				gc.RecycleDroppedSegment(ctx, io, 3)
				require.NotNil(t, m.GetSegment(ctx, 3))
				require.FileExists(t, file)
				require.FileExists(t, data)
				sm.RebuildAllSegmentProtection()
			}
			builds, segments = nil, []int64{3}
			gc.RecycleDroppedSegment(ctx, io, 3)
			require.FileExists(t, data)
			require.NotNil(t, m.GetSegment(ctx, 3), "a skipped prefix must retain the segment")
			for _, f := range files {
				require.NoFileExists(t, f)
			}
			segments = nil
			sm.RebuildAllSegmentProtection()
			gc.RecycleDroppedSegment(ctx, io, 3)
			require.NoFileExists(t, data)
			require.Nil(t, m.GetSegment(ctx, 3))
		})
	}
}

func TestGCRecordedIndexesAtBucketRoot(t *testing.T) {
	for _, root := range []string{"", ".", "tenant"} {
		t.Run("root="+root, func(t *testing.T) {
			ctx := t.Context()
			cm := storage.NewRemoteChunkManagerForTesting(nil, "bucket", root)
			m, dm, err := newMemoryMetaWithSnapshot(t)
			require.NoError(t, err)
			sm := dm.SnapshotMeta
			defer sm.Close()
			m.MetaStore.SetCollectionSource(gcLiveCollectionMeta().MetaStore.CollectionSource())
			manifest := packed.MarshalManifestPath(path.Join(root, "files/insert_log/1/2/3"), 1)
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 3, CollectionID: 1, PartitionID: 2, State: commonpb.SegmentState_Dropped,
				StorageVersion: storage.StorageV3, ManifestPath: manifest,
			})))
			gc := NewGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
			defer gc.Close()
			remove := mockey.Mock((*storage.RemoteChunkManager).Remove).Return(nil).Build()
			defer remove.UnPatch()
			files := make(map[string]struct{})
			for i, version := range []indexpb.IndexStorePathVersion{
				indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
				indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
			} {
				build := int64(i + 4)
				require.False(t, dm.IndexMeta.HasBuildInfo(build))
				file := metautil.NewIndexPathBuilder(root, version, 1, 2, 3, build, 1).WithManifestPath(manifest).BuildFilePath("key")
				c, s, b := gc.resourceFileIdentity(file)
				require.Equal(t, []int64{1, 3, build}, []int64{c, s, b}, file)
				files[file] = struct{}{}
			}
			sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 1, CollectionId: 1}, nil, []int64{4, 5})
			require.ErrorIs(t, gc.RemoveObjectFiles(ctx, files), merr.ErrServiceNotReady)
			require.Zero(t, remove.Times())
			sm.RebuildAllSegmentProtection()
			require.NoError(t, gc.RemoveObjectFiles(ctx, files))
			require.Equal(t, 2, remove.Times())
			if root == "tenant" {
				for _, file := range []string{"index_files/4/1/2/3/key", "insert_log/1/2/3/_index/5/1/key"} {
					owner, _, _ := gc.resourceFileIdentity(file)
					require.EqualValues(t, -1, owner, file)
				}
			}
			for _, file := range []string{
				"/index_files/4/1/2/3/key", "tenant-other/index_files/4/1/2/3/key",
				"/files/insert_log/1/2/3/_index/5/1/key", path.Join(root, "other/insert_log/1/2/3/_index/5/1/key"),
			} {
				owner, _, _ := gc.resourceFileIdentity(file)
				require.EqualValues(t, -1, owner, file)
			}
		})
	}
}

func TestGCUnknownFileRequiresLoadedReferences(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	sm := dm.SnapshotMeta
	defer sm.Close()
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, State: commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(path.Join(root, "files/insert_log/1/2/3"), 1),
	})))
	gc := NewGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
	defer gc.Close()
	files := map[string]struct{}{}
	for _, key := range []string{
		"index_files/4/1/2/33/key", "index_files/4/1/22/3/key",
		"other/insert_log/1/2/3/_index/5/1/key", "files/insert_log/1/2/33/_index/5/1/key", "unknown/object",
	} {
		f := path.Join(root, key)
		owner, _, _ := gc.resourceFileIdentity(f)
		require.EqualValues(t, -1, owner)
		files[f] = struct{}{}
		require.NoError(t, cm.Write(ctx, f, []byte("data")))
	}
	sm.SnapshotID2Info.Insert(1, &datapb.SnapshotInfo{Id: 1, CollectionId: 9})
	sm.RebuildAllSegmentProtection()
	require.ErrorIs(t, gc.RemoveObjectFiles(ctx, files), merr.ErrServiceNotReady)
	for f := range files {
		require.FileExists(t, f)
	}
	sm.SnapshotID2Info.Remove(1)
	sm.RebuildAllSegmentProtection()
	require.NoError(t, gc.RemoveObjectFiles(ctx, files))
	for f := range files {
		require.NoFileExists(t, f)
	}
}

func TestSnapshotL0Retention(t *testing.T) {
	ctx := t.Context()
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	t.Cleanup(dm.SnapshotMeta.Close)
	m.AddCollection(&meta.CollectionInfo{ID: 1, State: etcdpb.CollectionState_CollectionCreated})
	catalog := m.Catalog
	views := dataview.NewManager(catalog, nil)
	m.DataViewManager = views
	const channel = "p_1v0"
	_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{channel}, TransformStarts: map[string]uint64{channel: 50}})
	require.NoError(t, err)
	pin, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	view, commit, abort, err := views.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: 1, GrowingTransformStarts: map[string]uint64{channel: 100},
		Segments: []dataview.LoadableSegment{{SegmentID: 10, PartitionID: 2, VChannel: channel, TransformStartAfterTimetick: 120}},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(view)))
	commit()
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))
	require.EqualValues(t, 50, views.DataViewRetention("p")[channel])

	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	defer mockey.Mock(binlog.GetRootPath).Return(cm.RootPath()).Build().UnPatch()
	gc := NewGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcTestDomainOption(dm, GcOption{Cli: cm, StreamingNodeCatalog: MockCheckpointCatalog(t, 1000)}))
	t.Cleanup(gc.Close)
	files := map[int64]string{}
	for i, end := range []uint64{50, 70, 100, 101, 0, 20} {
		id := int64(i + 1)
		seg := &datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 2, InsertChannel: channel,
			Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Dropped, Compacted: true,
			DmlPosition: &msgpb.MsgPosition{Timestamp: end},
			Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 10, EntriesNum: 1}}}},
		}
		if id == 2 {
			seg.Compacted = false
			seg.L0InvalidatedAtTimetick = 90
		}
		if id == 6 {
			seg.CommitTimestamp = 110
		}
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
		files[id] = metautil.BuildDeltaLogPath(cm.RootPath(), 1, 2, id, 10)
		require.NoError(t, cm.Write(ctx, files[id], []byte("delete")))
	}
	check := func(id int64, keep bool) {
		t.Helper()
		require.Equal(t, keep, m.GetSegment(ctx, id) != nil, "metadata %d", id)
		exists, err := cm.Exist(ctx, files[id])
		require.NoError(t, err)
		require.Equal(t, keep, exists, "delta %d", id)
	}
	gc.RecycleDroppedSegments(ctx, nil)
	check(1, false)
	for id := int64(2); id <= 6; id++ {
		check(id, true)
	}
	dm.SnapshotMeta.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 42, CollectionId: 1}, []int64{2}, nil)
	pin.Deref()
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))
	require.EqualValues(t, 100, views.DataViewRetention("p")[channel])
	gc.RecycleDroppedSegments(ctx, nil)
	check(2, true)
	check(3, false)
	check(4, true)
	check(5, true)
	check(6, true)
	dm.SnapshotMeta.RebuildAllSegmentProtection()
	gc.RecycleDroppedSegments(ctx, nil)
	check(2, false)
	m.AddCollection(&meta.CollectionInfo{ID: 1, State: etcdpb.CollectionState_CollectionDropping})
	gc.RecycleDroppedSegments(ctx, nil)
	for id := int64(4); id <= 6; id++ {
		check(id, false)
	}
}

func TestL0RetentionIncompleteCoverage(t *testing.T) {
	m := gcLiveCollectionMeta()
	gc := &GarbageCollector{Meta: m}
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{CollectionID: 1, Level: datapb.SegmentLevel_L0, InsertChannel: "p_1v0", CommitTimestamp: 10})
	cache := l0Frontiers{"p": {"p_2v0": 100}}
	require.False(t, gc.retainL0(seg, cache), "ordinary drop has no eligible cut")
	seg.Compacted = true
	require.True(t, gc.retainL0(seg, cache))
	m.DataViewManager = dataview.NewManager(nil, nil)
	require.True(t, gc.retainL0(seg, cache), "another shard cannot prove coverage")
	cache["p"]["p_1v0"] = 0
	require.True(t, gc.retainL0(seg, cache))
	cache["p"]["p_1v0"] = 10
	require.False(t, gc.retainL0(seg, cache))
	seg.IsImporting = true
	require.True(t, gc.retainL0(seg, cache), "restore still owns compacted input")
	seg.Compacted = false
	require.False(t, gc.retainL0(seg, cache), "unpublished failed import")
	seg.IsImporting = false
	seg.Compacted = true
	seg.CollectionID = 2
	require.False(t, gc.retainL0(seg, cache), "collection gone")
}

func TestQueuedOrphanBecomesRegisteredDelta(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	file := metautil.BuildDeltaLogPath(cm.RootPath(), 1, 2, 3, 10)
	require.NoError(t, cm.Write(ctx, file, []byte("delete")))
	pool := conc.NewPool[struct{}](1)
	t.Cleanup(pool.Release)
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{Cli: cm, RemoveObjectPool: pool, MissingTolerance: -time.Second}}
	occupied := make(chan struct{})
	pool.Submit(func() (struct{}, error) { <-occupied; return struct{}{}, nil })
	done := make(chan struct{})
	go func() {
		defer close(done)
		gc.recycleUnusedBinLogWithChecker(ctx, path.Join(cm.RootPath(), "delta_log"), "test", storage.ParseSegmentIDByBinlog, func(_ *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
			return segment != nil && segment.IsDeltaLogExists(10)
		})
	}()
	require.Eventually(t, func() bool { return pool.Waiting() > 0 }, time.Second, 5*time.Millisecond)
	gc.Meta.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, Level: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 10}}}},
	}))
	close(occupied)
	<-done
	require.FileExists(t, file)
}

func TestSnapshotIndexReclamationAfterPause(t *testing.T) {
	ctx := t.Context()
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	t.Cleanup(dm.SnapshotMeta.Close)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	gc := NewGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
	t.Cleanup(gc.Close)
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 1, IndexID: 4, FieldID: 100, IndexName: "old"}))
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5, IndexVersion: 1,
		IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"key"},
	}))
	require.NoError(t, dm.IndexMeta.MarkIndexAsDeleted(ctx, 1, []int64{4}))
	file := path.Join(cm.RootPath(), "index_files/5/1/2/3/key")
	require.NoError(t, cm.Write(ctx, file, []byte("index")))
	records := NewGCPauseRecords()
	_, err = records.Insert("pause", time.Now().Add(time.Hour))
	require.NoError(t, err)
	gc.PausedCollection.Insert(1, records)
	gc.recycleUnusedIndexes(ctx, nil)
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.Len(t, dm.IndexMeta.GetDeletedIndexes(), 1)
	require.True(t, dm.IndexMeta.HasBuildInfo(5))
	release, err := dm.SnapshotMeta.PinSnapshotFiles(ctx, 1)
	require.NoError(t, err)
	records.Clear()
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.True(t, dm.IndexMeta.HasBuildInfo(5))
	require.FileExists(t, file)
	release()
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.False(t, dm.IndexMeta.HasBuildInfo(5))
	require.NoFileExists(t, file)
}
