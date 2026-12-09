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
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	require.NoError(t, gc.removeResourcePrefix(ctx, path.Dir(file)+"/"))
	exists, err = cm.Exist(ctx, file)
	require.NoError(t, err)
	require.False(t, exists)
	protected = true
	require.NoError(t, gc.removeResourcePrefix(ctx, path.Dir(file)+"/"))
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
