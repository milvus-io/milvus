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

package gc

import (
	"context"
	"os"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLOBManifestCache(t *testing.T) {
	t.Run("basic cache operations", func(t *testing.T) {
		cache := newLOBManifestCache(10 * time.Minute)
		assert.NotNil(t, cache)
		assert.Equal(t, 0, cache.Size())

		// test invalidate on empty cache
		cache.Invalidate("non-existent")
		assert.Equal(t, 0, cache.Size())

		// test cleanup on empty cache
		cache.Cleanup()
		assert.Equal(t, 0, cache.Size())

		// test invalidate all on empty cache
		cache.InvalidateAll()
		assert.Equal(t, 0, cache.Size())
	})

	t.Run("cache entry management", func(t *testing.T) {
		cache := newLOBManifestCache(100 * time.Millisecond)

		// manually add entry for testing
		cache.mu.Lock()
		cache.cache["test-path"] = &lobManifestCacheEntry{
			lobFiles: []packed.LobFileInfo{
				{Path: "lob1.vx", FieldID: 100, TotalRows: 1000, ValidRows: 900},
			},
			cachedAt: time.Now(),
		}
		cache.mu.Unlock()

		assert.Equal(t, 1, cache.Size())

		// test invalidate
		cache.Invalidate("test-path")
		assert.Equal(t, 0, cache.Size())
	})

	t.Run("cache cleanup expired entries", func(t *testing.T) {
		cache := newLOBManifestCache(50 * time.Millisecond)

		// add entries with different timestamps
		cache.mu.Lock()
		cache.cache["fresh"] = &lobManifestCacheEntry{
			lobFiles: []packed.LobFileInfo{},
			cachedAt: time.Now(),
		}
		cache.cache["expired"] = &lobManifestCacheEntry{
			lobFiles: []packed.LobFileInfo{},
			cachedAt: time.Now().Add(-100 * time.Millisecond), // expired
		}
		cache.mu.Unlock()

		assert.Equal(t, 2, cache.Size())

		// cleanup should remove expired entry
		cache.Cleanup()
		assert.Equal(t, 1, cache.Size())

		// verify "fresh" is still there
		cache.mu.RLock()
		_, ok := cache.cache["fresh"]
		cache.mu.RUnlock()
		assert.True(t, ok)
	})

	t.Run("invalidate all", func(t *testing.T) {
		cache := newLOBManifestCache(10 * time.Minute)

		// add multiple entries
		cache.mu.Lock()
		cache.cache["path1"] = &lobManifestCacheEntry{lobFiles: []packed.LobFileInfo{}, cachedAt: time.Now()}
		cache.cache["path2"] = &lobManifestCacheEntry{lobFiles: []packed.LobFileInfo{}, cachedAt: time.Now()}
		cache.cache["path3"] = &lobManifestCacheEntry{lobFiles: []packed.LobFileInfo{}, cachedAt: time.Now()}
		cache.mu.Unlock()

		assert.Equal(t, 3, cache.Size())

		cache.InvalidateAll()
		assert.Equal(t, 0, cache.Size())
	})
}

func TestIsLOBFile(t *testing.T) {
	tests := []struct {
		name     string
		path     string
		expected bool
	}{
		{
			name:     "valid LOB file",
			path:     "/data/insert_log/100/200/lobs/300/_data/abc123.vx",
			expected: true,
		},
		{
			name:     "valid LOB file with different structure",
			path:     "/root/lobs/field/abc.vx",
			expected: true,
		},
		{
			name:     "parquet file in lobs directory",
			path:     "/data/lobs/field/abc.parquet",
			expected: false,
		},
		{
			name:     "vx file not in lobs directory",
			path:     "/data/insert_log/100/200/300/_data/abc.vx",
			expected: false,
		},
		{
			name:     "regular parquet file",
			path:     "/data/insert_log/100/200/300/_data/abc.parquet",
			expected: false,
		},
		{
			name:     "short path",
			path:     "ab.vx",
			expected: false,
		},
		{
			name:     "empty path",
			path:     "",
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isLOBFile(tt.path)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestExtractLOBRelativePath(t *testing.T) {
	tests := []struct {
		name     string
		fullPath string
		expected string
	}{
		{
			name:     "standard LOB path",
			fullPath: "/data/insert_log/100/200/lobs/300/_data/file.vx",
			expected: "lobs/300/_data/file.vx",
		},
		{
			name:     "path without lobs",
			fullPath: "/data/insert_log/100/200/300/_data/file.vx",
			expected: "/data/insert_log/100/200/300/_data/file.vx", // fallback to full path
		},
		{
			name:     "lobs at start",
			fullPath: "lobs/300/_data/file.vx",
			expected: "lobs/300/_data/file.vx",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := extractLOBRelativePath(tt.fullPath)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestExtractLOBRelativePath_EdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		fullPath string
		expected string
	}{
		{
			name:     "multiple lobs/ in path",
			fullPath: "/data/lobs/insert_log/1/2/lobs/101/_data/file.vx",
			expected: "lobs/101/_data/file.vx",
		},
		{
			name:     "empty full path",
			fullPath: "",
			expected: "",
		},
		{
			name:     "lobs/ with trailing slash only",
			fullPath: "/data/insert_log/100/200/lobs/",
			expected: "lobs/",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := extractLOBRelativePath(tt.fullPath)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsLOBFile_EdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		path     string
		expected bool
	}{
		{
			name:     "uppercase .VX extension",
			path:     "/data/insert_log/100/200/lobs/300/_data/file.VX",
			expected: false, // case sensitive
		},
		{
			name:     ".vx without lobs directory",
			path:     "/data/insert_log/100/200/300/_data/file.vx",
			expected: false,
		},
		{
			name:     ".vortex in lobs directory",
			path:     "/data/insert_log/100/200/lobs/300/_data/file.vortex",
			expected: false, // only .vx suffix
		},
		{
			name:     "lobs in filename not directory",
			path:     "/data/insert_log/100/200/lobs_file.vx",
			expected: false, // needs /lobs/ as directory component
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isLOBFile(tt.path)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestNewLOBGCContext(t *testing.T) {
	// create a minimal garbage collector for testing
	gc := &GarbageCollector{}
	lobCtx := newLOBGCContext(gc)

	require.NotNil(t, lobCtx)
	require.NotNil(t, lobCtx.cache)
	assert.Equal(t, gc, lobCtx.gc)
}

// LOB GC reads manifests through the primary storage config, so its key prefix
// must be localStorage.path under local storage. Deriving it from minio.rootPath
// would address a namespace that holds no LOB files (#53051).
func TestLOBGCStorageConfigUsesPrimaryStorageRoot(t *testing.T) {
	params := Params
	localRoot := t.TempDir()
	require.NoError(t, params.Save(params.MinioCfg.RootPath.Key, "files"))
	require.NoError(t, params.Save(params.LocalStorageCfg.Path.Key, localRoot))
	t.Cleanup(func() {
		_ = params.Reset(params.CommonCfg.StorageType.Key)
		_ = params.Reset(params.MinioCfg.RootPath.Key)
		_ = params.Reset(params.LocalStorageCfg.Path.Key)
	})

	require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, "local"))
	config := meta.CreateStorageConfig()
	require.NotNil(t, config)
	assert.Equal(t, "local", config.GetStorageType())
	assert.Equal(t, localRoot, config.GetRootPath())

	require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, "remote"))
	config = meta.CreateStorageConfig()
	require.NotNil(t, config)
	assert.Equal(t, "files", config.GetRootPath())
}

func TestCollectLOBFilesFromManifest(t *testing.T) {
	lob := newLOBGCContext(&GarbageCollector{})
	lob.cache.cache["manifest"] = &lobManifestCacheEntry{
		cachedAt: time.Now(),
		lobFiles: []packed.LobFileInfo{
			{Path: "lobs/100/_data/file1.vx"},
			{Path: "/root/insert_log/1/2/lobs/100/_data/file2.vx"},
			{},
		},
	}
	files := typeutil.NewSet[string]()
	require.NoError(t, lob.collectLOBFilesFromManifest(t.Context(), nil, "", files))
	require.Empty(t, files)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, lob.collectLOBFilesFromManifest(ctx, nil, "manifest", files), context.Canceled)
	require.Empty(t, files)
	require.NoError(t, lob.collectLOBFilesFromManifest(t.Context(), nil, "manifest", files))
	require.ElementsMatch(t, []string{"lobs/100/_data/file1.vx", "lobs/100/_data/file2.vx"}, files.Collect())
}

func TestLOBGCSnapshotManifestRevision(t *testing.T) {
	ctx := t.Context()
	root := path.Join(t.TempDir(), "lobs")
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	base := path.Join(root, "insert_log/1/2/3")
	lobDir := path.Join(root, "insert_log/1/2/lobs/101/_data")
	segmentFile := path.Join(base, "_data", "segment.vx")
	require.NoError(t, cm.Write(ctx, segmentFile, []byte("segment")))
	writeLOB := func(name string) packed.LobFileInfo {
		file := path.Join(lobDir, name)
		require.NoError(t, cm.Write(ctx, file, []byte(name)))
		return packed.LobFileInfo{Path: file, FieldID: 101, TotalRows: 1, ValidRows: 1, FileSizeBytes: int64(len(name))}
	}
	oldFile := writeLOB("old.vx")
	oldManifest, err := packed.AddLobFilesToTransaction(packed.MarshalManifestPath(base, packed.ManifestEarliest), config, []packed.LobFileInfo{oldFile})
	require.NoError(t, err)
	newFile := writeLOB("new.vx")
	newManifest, err := packed.AddLobFilesToTransaction(oldManifest, config, []packed.LobFileInfo{newFile})
	require.NoError(t, err)
	require.NotEqual(t, oldManifest, newManifest)
	old := time.Now().Add(-2 * time.Hour)
	for _, file := range []string{oldFile.Path, newFile.Path} {
		require.NoError(t, os.Chtimes(file, old, old))
	}
	recent := writeLOB("recent.vx")

	// Recover a named snapshot from its catalog record and immutable objects.
	info := &datapb.SnapshotInfo{Id: 8, CollectionId: 1, Name: "before", State: datapb.SnapshotState_SnapshotStateCommitted}
	info.S3Location, err = snapshotstorage.NewSnapshotWriter(cm).Save(ctx, &snapshotstorage.SnapshotData{
		SnapshotInfo: info, Collection: &datapb.CollectionDescription{}, SegmentIDs: []int64{3, 4},
		Segments: []*datapb.SegmentDescription{
			{SegmentId: 3, PartitionId: 2, StorageVersion: storage.StorageV3, ManifestPath: oldManifest},
			{SegmentId: 4, PartitionId: 2, StorageVersion: storage.StorageV2},
		},
	})
	require.NoError(t, err)
	defer mockey.Mock((*kvcatalog.Catalog).ListSnapshots).Return([]*datapb.SnapshotInfo{info}, nil).Build().UnPatch()
	sm, err := snapshot.NewSnapshotMeta(ctx, &kvcatalog.Catalog{}, cm)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	pool := conc.NewPool[struct{}](1)
	t.Cleanup(pool.Release)
	gc := &GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{Cli: cm, SnapshotMeta: sm, RemoveObjectPool: pool}}
	storageType := Params.CommonCfg.StorageType.SwapTempValue("local")
	defer Params.CommonCfg.StorageType.SwapTempValue(storageType)
	storageRoot := Params.LocalStorageCfg.Path.SwapTempValue(root)
	defer Params.LocalStorageCfg.Path.SwapTempValue(storageRoot)
	safetyWindow := Params.DataCoordCfg.GCLOBSafetyWindow.SwapTempValue("3600")
	defer Params.DataCoordCfg.GCLOBSafetyWindow.SwapTempValue(safetyWindow)

	// An unreadable historical revision defers deletion until a later sweep.
	readFailure := mockey.Mock(packed.GetManifestLobFilesAsync).Return(nil, context.DeadlineExceeded).Build()
	defer readFailure.UnPatch()
	gc.recycleUnusedLOBFiles(ctx)
	require.FileExists(t, oldFile.Path)
	require.FileExists(t, newFile.Path)
	readFailure.UnPatch()
	gc.recycleUnusedLOBFiles(ctx)
	require.FileExists(t, oldFile.Path)
	require.NoFileExists(t, newFile.Path, "post-snapshot revision is also unreferenced by live segments")

	defer mockey.Mock((*kvcatalog.Catalog).SaveSnapshot).Return(nil).Build().UnPatch()
	defer mockey.Mock((*kvcatalog.Catalog).DropSnapshot).Return(nil).Build().UnPatch()
	require.NoError(t, sm.DropSnapshot(ctx, 1, "before"))
	gc.recycleUnusedLOBFiles(ctx)
	require.NoFileExists(t, oldFile.Path)
	require.FileExists(t, recent.Path, "the safety window still protects recently written files")
	require.FileExists(t, segmentFile, "a storage root named lobs must not make segment data eligible for LOB GC")
}

func TestLOBGCLiveAndDroppedManifestScan(t *testing.T) {
	sm := snapshot.CreateTestSnapshotMeta(t)
	t.Cleanup(sm.Close)
	lob := newLOBGCContext(&GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{SnapshotMeta: sm}})
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 2, CollectionID: 1, State: commonpb.SegmentState_Flushed, ManifestPath: "live"},
		{ID: 3, CollectionID: 1, State: commonpb.SegmentState_Dropped, ManifestPath: "retained"},
		{ID: 4, CollectionID: 1, State: commonpb.SegmentState_Dropped, ManifestPath: "unreferenced"},
		{ID: 5, CollectionID: 1, State: commonpb.SegmentState_Dropped},
	} {
		lob.gc.Meta.Segments.SetSegment(seg.ID, &meta.SegmentInfo{SegmentInfo: seg})
		lob.cache.cache[seg.ManifestPath] = &lobManifestCacheEntry{cachedAt: time.Now(), lobFiles: []packed.LobFileInfo{{Path: seg.ManifestPath}}}
	}
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{Id: 8, CollectionId: 1}, []int64{3}, nil)
	used, err := lob.collectUsedLOBFiles(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"live", "retained"}, used.Collect())
	lob.cache.Invalidate("retained")
	_, err = lob.collectUsedLOBFiles(t.Context())
	require.Error(t, err)
	lob.cache.Invalidate("live")
	_, err = lob.collectUsedLOBFiles(t.Context())
	require.Error(t, err)
}

func TestLOBGCSnapshotHandoff(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	pool := conc.NewPool[struct{}](1)
	t.Cleanup(pool.Release)
	sm := snapshot.CreateTestSnapshotMeta(t)
	t.Cleanup(sm.Close)
	lob := newLOBGCContext(&GarbageCollector{Meta: gcLiveCollectionMeta(), Option: GcOption{Cli: cm, SnapshotMeta: sm, RemoveObjectPool: pool}})
	file := path.Join(cm.RootPath(), "insert_log/1/2/lobs/101/_data/a.vx")
	candidates := []*storage.ChunkObjectInfo{{FilePath: file}}
	require.NoError(t, cm.Write(ctx, file, []byte("data")))
	capturing := true
	released := 0
	patchGCResourceKeys(t, func(_ context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
		assert.Equal(t, []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", "coll")}, keys)
		if capturing {
			return nil, context.DeadlineExceeded
		}
		snapshot.InsertTestSnapshot(sm, &datapb.SnapshotInfo{Id: 9, CollectionId: 1, Name: "at-handoff"}, nil, nil)
		return testResourceGuard(func() { released++ }), nil
	})
	lob.removeOrphanLOBFiles(ctx, candidates)
	require.FileExists(t, file)
	capturing = false
	lob.removeOrphanLOBFiles(ctx, candidates)
	require.FileExists(t, file, "snapshot published after scan")
	require.Equal(t, 1, released)

	// Its snapshot object is unreadable on the next sweep. Other collections
	// must still reclaim their own unreferenced files.
	other := path.Join(cm.RootPath(), "insert_log/2/3/lobs/101/_data/b.vx")
	require.NoError(t, cm.Write(ctx, other, []byte("orphan")))
	unknown := path.Join(cm.RootPath(), "insert_log/unknown/3/lobs/101/_data/c.vx")
	require.NoError(t, cm.Write(ctx, unknown, []byte("unknown")))
	lob.removeOrphanLOBFiles(ctx, append(candidates, &storage.ChunkObjectInfo{FilePath: other}, &storage.ChunkObjectInfo{FilePath: unknown}))
	require.FileExists(t, file)
	require.FileExists(t, unknown)
	require.NoFileExists(t, other)
}

func TestCollectUsedLOBFilesRetainedViews(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	catalog := m.Catalog
	views := dataview.NewManager(catalog, nil)
	m.DataViewManager = views
	_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"v0"}})
	require.NoError(t, err)
	beforeSeal, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	seal, commit, abort, err := views.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: 1, Segments: []dataview.LoadableSegment{{VChannel: "v0", PartitionID: 1, SegmentID: 10}},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(seal)))
	commit()
	atSeal, err := views.Latest(ctx, 1)
	require.NoError(t, err)
	_, err = views.RecomputeNow(ctx, 1, func(context.Context, int64, *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
		return []dataview.LoadableSegment{{VChannel: "v0", PartitionID: 1, SegmentID: 30}}, nil
	})
	require.NoError(t, err)

	// Both dropped manifests have their own LOB. Only the source has a seal
	// version. Its intermediate child depends on compaction-lineage protection.
	const sourceLOB = "lobs/100/_data/source.vx"
	const childLOB = "lobs/100/_data/child.vx"
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 10, CollectionID: 1, ManifestPath: "source", State: commonpb.SegmentState_Dropped, SealedAtDataVersion: seal.GetDataVersion()},
		{ID: 20, CollectionID: 1, ManifestPath: "child", State: commonpb.SegmentState_Dropped, CompactionFrom: []int64{10}},
	} {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	lob := newLOBGCContext(&GarbageCollector{Meta: m})
	for manifest, file := range map[string]string{"source": sourceLOB, "child": childLOB} {
		lob.cache.cache[manifest] = &lobManifestCacheEntry{cachedAt: time.Now(), lobFiles: []packed.LobFileInfo{{Path: file}}}
	}
	used, err := lob.collectUsedLOBFiles(ctx)
	require.NoError(t, err)
	require.Equal(t, typeutil.NewSet(sourceLOB, childLOB), used)

	atSeal.Deref()
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))
	used, err = lob.collectUsedLOBFiles(ctx)
	require.NoError(t, err)
	require.Equal(t, typeutil.NewSet(sourceLOB), used)
	lob.cache.Invalidate("source")
	used, err = lob.collectUsedLOBFiles(ctx)
	require.Error(t, err, "an unreadable retained manifest must abort the sweep")
	require.Nil(t, used)

	beforeSeal.Deref()
	require.NoError(t, views.GarbageCollect(ctx, 1, 1))
	used, err = lob.collectUsedLOBFiles(ctx)
	require.NoError(t, err)
	require.Empty(t, used)
}
