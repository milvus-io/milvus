package gc

import (
	"context"
	"path"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestGCAssertionFileExecutionAndSnapshotHandoff(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm := snapshot.CreateTestSnapshotMeta(t)
	defer sm.LoaderCancel()
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{Cli: cm, SnapshotMeta: sm}}
	file := path.Join(cm.RootPath(), "insert_log/1/2/3/4/5")
	var err error
	require.NoError(t, cm.Write(ctx, file, []byte("data")))
	protected := true
	released := 0
	handoff := false
	patch := patchGCResourceKeys(t, func(_ context.Context, resources ...message.ResourceKey) (broadcaster.Guard, error) {
		require.Equal(t, []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", "coll")}, resources)
		if protected {
			return nil, context.DeadlineExceeded
		}
		if handoff {
			sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 42, CollectionId: 1}, []int64{3}, nil)
		}
		return testResourceGuard(func() { released++ }), nil
	})
	_, err = gc.removeResourceFile(ctx, file)
	require.NoError(t, err)
	exists, err := cm.Exist(ctx, file)
	require.NoError(t, err)
	require.True(t, exists)
	protected = false
	handoff = true
	_, err = gc.removeResourceFile(ctx, file)
	require.NoError(t, err)
	exists, err = cm.Exist(ctx, file)
	require.NoError(t, err)
	require.True(t, exists, "fresh formal references replace the completed Task assertion")
	require.Equal(t, 1, released)
	handoff = false
	gc.Option.SnapshotMeta = nil
	_, err = gc.removeResourceFile(ctx, file)
	require.NoError(t, err)
	exists, err = cm.Exist(ctx, file)
	require.NoError(t, err)
	require.False(t, exists)
	require.Equal(t, 2, released)
	require.NoError(t, cm.Write(ctx, file, []byte("data")))
	require.NoError(t, gc.removeResourcePrefix(ctx, path.Dir(file)+"/", 1, 3))
	exists, err = cm.Exist(ctx, file)
	require.NoError(t, err)
	require.False(t, exists)
	protected = true
	require.ErrorIs(t, gc.removeResourcePrefix(ctx, path.Dir(file)+"/", 1, 3), merr.ErrServiceNotReady)
	patch.UnPatch()
	patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		return nil, merr.ErrServiceNotReady
	})
	_, err = gc.removeResourceFile(ctx, file)
	require.NoError(t, err)
}

func TestGCAssertionNestedScopeAndMetadataDenial(t *testing.T) {
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta()}
	ctx, release, ok := gc.beginResourceGC(t.Context(), 1)
	require.True(t, ok)
	release()
	require.NotNil(t, ctx)
	calls := 0
	patch := patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		calls++
		return testResourceGuard(func() {}), nil
	})
	ctx, release, ok = gc.beginResourceGC(t.Context(), 1)
	require.True(t, ok)
	_, nested, ok := gc.beginResourceGC(ctx, 1)
	require.True(t, ok)
	nested()
	require.Equal(t, 1, calls)
	release()
	ctx, release, ok = gc.beginResourceGC(t.Context(), -1)
	require.True(t, ok)
	_, nested, ok = gc.beginResourceGC(ctx, 2)
	require.True(t, ok)
	nested()
	require.Equal(t, 2, calls)
	release()
	patch.UnPatch()
	patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		return nil, context.DeadlineExceeded
	})
	defer mockey.Mock(broadcast.TryAcquireResourceKeys).Return(nil, context.DeadlineExceeded).Build().UnPatch()
	// No domain metas are supplied: denial must precede all destructive access.
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 1, State: commonpb.SegmentState_Dropped})
	gc.Meta.Segments.SetSegment(3, seg)
	gc.RecycleDroppedSegment(t.Context(), nil, 3)
	gc.recycleUnusedSegIndexesForSegment(t.Context(), nil, 3, []*model.SegmentIndexSummary{{CollectionID: 1}}, nil)
	gc.recycleUnusedSegIndexesForSegment(t.Context(), nil, 3, nil, nil)
	require.NoError(t, gc.recycleDroppedCollection(t.Context(), 1, nil))
	cleaned, err := gc.recyclePendingSnapshot(t.Context(), &datapb.SnapshotInfo{CollectionId: 1})
	require.NoError(t, err)
	require.False(t, cleaned)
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
	protected := atomic.Bool{}
	admissions := atomic.Int32{}
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{
		Cli: cm, RemoveObjectPool: pool, MissingTolerance: -time.Second,
	}}
	patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		admissions.Add(1)
		if protected.Load() {
			return nil, context.DeadlineExceeded
		}
		return testResourceGuard(func() {}), nil
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		gc.recycleUnusedBinLogWithChecker(ctx, path.Join(cm.RootPath(), "insert_log/"), "test", func(string, string) (int64, error) { return 3, nil }, func(*storage.ChunkObjectInfo, *meta.SegmentInfo) bool { return false })
	}()
	require.Eventually(t, func() bool { return pool.Waiting() > 0 }, time.Second, 5*time.Millisecond)
	protected.Store(true) // Task registered after scanning but before removal.
	close(occupied)
	<-done
	require.EqualValues(t, 1, admissions.Load())
	exists, err := cm.Exist(ctx, file)
	require.NoError(t, err)
	require.True(t, exists)
}

type testResourceGuard func()

func (g testResourceGuard) Release() { g() }

func patchGCResourceKeys(t *testing.T, f func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error)) *mockey.Mocker {
	t.Helper()
	patch := mockey.Mock(broadcast.AcquireResourceKeys).To(f).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return patch
}

func gcLiveCollectionMeta() *meta.Meta {
	m := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "coll"}})
	m.Segments = meta.NewSegmentsInfo(m.MetaStore)
	return m
}

func TestGCResourceKeysCollectionLifecycle(t *testing.T) {
	for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionCreated, etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionDropping} {
		t.Run(state.String(), func(t *testing.T) {
			m := gcLiveCollectionMeta()
			coll := m.GetCollection(1)
			coll.State = state
			collector := &GarbageCollector{Meta: m}
			calls, released := 0, 0
			patchGCResourceKeys(t, func(_ context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
				calls++
				require.Equal(t, []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", "coll")}, keys)
				return testResourceGuard(func() { released++ }), nil
			})
			_, release, ok := collector.beginResourceGC(t.Context(), 1)
			require.True(t, ok)
			release()
			if state == etcdpb.CollectionState_CollectionDropping {
				require.Zero(t, calls)
				require.Zero(t, released)
			} else {
				require.Equal(t, 1, calls)
				require.Equal(t, 1, released)
			}
		})
	}
	t.Run("missing_meta_bypasses_broadcast_but_not_snapshot_references", func(t *testing.T) {
		patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
			t.Fatal("NotFound must not acquire")
			return nil, nil
		})
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm := snapshot.CreateTestSnapshotMeta(t)
		defer sm.LoaderCancel()
		sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 42, CollectionId: 1}, []int64{3}, nil)
		collector := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{Cli: cm, SnapshotMeta: sm}}
		file := path.Join(cm.RootPath(), "insert_log/1/2/3/file")
		require.NoError(t, cm.Write(t.Context(), file, []byte("retained")))
		removed, err := collector.removeResourceFile(t.Context(), file)
		require.NoError(t, err)
		require.False(t, removed)
		exists, err := cm.Exist(t.Context(), file)
		require.NoError(t, err)
		require.True(t, exists)
	})
	for _, change := range []string{"rename", "move_database", "drop", "remove"} {
		t.Run("change_before_acquire_"+change, func(t *testing.T) {
			m := gcLiveCollectionMeta()
			collector := &GarbageCollector{Meta: m}
			released := 0
			patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
				coll := m.GetCollection(1)
				switch change {
				case "rename":
					coll.Schema = &schemapb.CollectionSchema{Name: "renamed"}
				case "move_database":
					coll.DatabaseName = "newdb"
				case "drop":
					coll.State = etcdpb.CollectionState_CollectionDropping
				case "remove":
					m.MetaStore.SetCollectionSource(metacache.NewCollections())
				}
				return testResourceGuard(func() { released++ }), nil
			})
			_, release, ok := collector.beginResourceGC(t.Context(), 1)
			require.Equal(t, change == "drop" || change == "remove", ok)
			if ok {
				release()
			}
			require.Equal(t, 1, released)
		})
	}
	t.Run("unknown_owner_is_not_notfound", func(t *testing.T) {
		collector := &GarbageCollector{Meta: meta.NewEmptyTestMeta()}
		calls := 0
		patchGCResourceKeys(t, func(_ context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
			calls++
			require.Equal(t, []message.ResourceKey{message.NewExclusiveClusterResourceKey()}, keys)
			return testResourceGuard(func() {}), nil
		})
		_, release, ok := collector.beginResourceGC(t.Context(), -1)
		require.True(t, ok)
		release()
		require.Equal(t, 1, calls)
	})
}

func TestGCAssertionIndexDeletionAdmissionOrder(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{Cli: cm}}
	for _, collectionID := range []int64{1, -1} {
		t.Run(strconv.FormatInt(collectionID, 10), func(t *testing.T) {
			var calls []string
			allowBroadcast, allowIndex := false, false
			defer mockey.Mock(broadcast.TryAcquireResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
				if collectionID < 0 {
					require.Equal(t, []message.ResourceKey{message.NewExclusiveClusterResourceKey()}, keys)
				}
				calls = append(calls, "broadcast")
				if !allowBroadcast {
					return nil, context.DeadlineExceeded
				}
				return testResourceGuard(func() { calls = append(calls, "release broadcast") }), nil
			}).Build().UnPatch()
			local := mockey.Mock((*GarbageCollector).guardIndexGC).To(func(_ *GarbageCollector, id int64) (func(), bool) {
				require.Equal(t, collectionID, id)
				calls = append(calls, "index")
				return func() { calls = append(calls, "release index") }, allowIndex
			}).Build()
			defer local.UnPatch()
			file := path.Join(cm.RootPath(), "index")
			require.NoError(t, cm.Write(ctx, file, []byte("index")))
			removed, err := gc.removeIndexFile(ctx, file, collectionID, 5)
			require.NoError(t, err)
			require.False(t, removed)
			require.Equal(t, []string{"broadcast"}, calls)
			allowBroadcast, calls = true, nil
			removed, err = gc.removeIndexFile(ctx, file, collectionID, 5)
			require.NoError(t, err)
			require.False(t, removed)
			require.Equal(t, []string{"broadcast", "index", "release broadcast"}, calls)
			allowIndex, calls = true, nil
			removed, err = gc.removeIndexFile(ctx, file, collectionID, 5)
			require.NoError(t, err)
			require.True(t, removed)
			require.Equal(t, []string{"broadcast", "index", "release index", "release broadcast"}, calls)
		})
	}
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
			// the legacy base nor either index can rely on a cluster-wide permit.
			sm := dm.SnapshotMeta
			sm.SnapshotID2Info.Insert(90, &datapb.SnapshotInfo{Id: 90, CollectionId: 99})
			sm.RebuildAllSegmentProtection()
			recursive := patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
				return nil, context.DeadlineExceeded
			})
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
			require.Zero(t, recursive.Times(), "verified children inherit exactly their collection's permit")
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
			ctx, release, ok := gc.beginResourceGC(ctx, 1)
			require.True(t, ok)
			defer release()
			// Hold the real collection guard. An unknown key cannot upgrade its
			// shared cluster key to an exclusive one during nested deletion.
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

func TestGCUnknownFileCannotBorrowCollectionPermit(t *testing.T) {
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
	ctx, release, ok := gc.beginResourceGC(ctx, 1)
	require.True(t, ok)
	defer release()
	denied := patchGCResourceKeys(t, func(_ context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
		return nil, context.DeadlineExceeded
	})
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
	require.ErrorIs(t, gc.RemoveObjectFiles(ctx, files), merr.ErrServiceNotReady)
	require.Equal(t, len(files), denied.Times())
	denied.UnPatch()
	patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		return testResourceGuard(func() {}), nil
	})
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
