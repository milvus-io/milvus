// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshot

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSummarySnapshotExportRetiredJSONFlat(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: cm.RootPath()}
	defer mockey.Mock(compaction.CreateStorageConfig).Return(cfg).Build().UnPatch()
	defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
	base := filepath.Join(cm.RootPath(), "insert_log", "1", "2", "3")
	version := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	vector := packed.ManifestIndexInfo{
		ColumnName: "100", FieldID: 100, IndexID: 10, BuildID: 20, IndexName: "vector",
		IndexType: "FLAT", IndexVersion: 1, Path: "20/1", IndexFileKeys: []string{"vector.bin"}, IndexStorePathVersion: version,
	}
	flat := packed.ManifestIndexInfo{
		ColumnName: "101", FieldID: 101, IndexID: 11, BuildID: 21, IndexName: "json_flat",
		IndexType: "INVERTED", IndexVersion: 1, Path: "21/1", IndexFileKeys: []string{"flat.bin"}, IndexStorePathVersion: version,
	}
	pinned, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg,
		&packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{vector, flat}})
	require.NoError(t, err)
	data := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 1, Name: "retired-flat"},
		Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source", Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "vector", DataType: schemapb.DataType_FloatVector},
			{FieldID: 101, Name: "json", DataType: schemapb.DataType_JSON},
		}}},
		Indexes: []*indexpb.IndexInfo{
			{IndexID: vector.IndexID, FieldID: vector.FieldID, IndexName: vector.IndexName},
			{IndexID: flat.IndexID, FieldID: flat.FieldID, IndexName: flat.IndexName, IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"}, {Key: common.JSONCastTypeKey, Value: "JSON"},
			}},
		},
		Segments: []*datapb.SegmentDescription{{
			SegmentId: 3, PartitionId: 2, StorageVersion: storage.StorageV3, ManifestPath: pinned, ManifestHasIndex: proto.Bool(true),
		}},
		SegmentIDs: []int64{3}, BuildIDs: []int64{20, 21},
	}
	entries, err := packed.GetManifestIndexInfos(pinned, cfg)
	require.NoError(t, err)
	for _, entry := range entries {
		info, valid := packed.ManifestIndexFilePathInfoForSegment(cm.RootPath(), pinned, 1, 2, 3, entry)
		require.True(t, valid)
		data.Segments[0].IndexFiles = append(data.Segments[0].IndexFiles, info)
		require.NoError(t, cm.Write(ctx, info.GetIndexFilePaths()[0], []byte(entry.IndexName)))
	}
	sm := &SnapshotMeta{
		reader: snapshotstorage.NewSnapshotReader(cm),
		writer: snapshotstorage.NewSnapshotWriter(cm),
	}
	sourceURI, err := sm.writer.Save(ctx, data)
	require.NoError(t, err)
	targetStore := newSnapshotExporterStoreMock(t, func(ctx context.Context, _, source, _, target string) error {
		return cm.Copy(ctx, source, target)
	})
	exportRoot := filepath.Join(cm.RootPath(), "exported")
	req := &datapb.SnapshotExportCopyRequest{
		TaskId: 1, SegmentEnd: 1, SnapshotId: 1, CollectionId: 1,
		SnapshotMetadataPath: sourceURI, TargetUri: exportRoot,
		SourceStorageConfig: cfg,
	}
	resolved := &snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, TargetStore: targetStore, ForeignStorageConfig: cfg}
	copied, err := snapshotstorage.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	final, err := snapshotstorage.FinalizeSnapshotExport(ctx, req,
		[]*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 1, Result: copied}}, cm, resolved)
	require.NoError(t, err)
	uri := final.MetadataURI
	require.NoError(t, commitSnapshotExportMetadata(ctx, cm, exportRoot, uri))
	bundle, err := sm.ReadAndValidateExternalSnapshotDataWithChunkManager(ctx, cm, cfg, uri, true)
	require.NoError(t, err)
	require.Len(t, bundle.Indexes, 2, "restore retains the logical flat definition")
	require.Equal(t, []int64{20}, bundle.BuildIDs)
	require.False(t, bundle.IndexFilesFromManifest)
	segment := bundle.Segments[0]
	require.Len(t, segment.GetIndexFiles(), 1)
	require.Equal(t, vector.IndexID, segment.GetIndexFiles()[0].GetIndexID())
	exportedBase, _, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
	require.NoError(t, err)
	entries, err = packed.GetManifestIndexInfos(segment.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Len(t, entries, 2, "export preserves the pinned manifest's historical flat entry")
	exists, err := cm.Exist(ctx, filepath.Join(exportedBase, "_index", flat.Path, "flat.bin"))
	require.NoError(t, err)
	require.False(t, exists, "the retired artifact is intentionally absent from the bundle")

	// Exercise the worker with the exported inventory: it must remove inherited
	// flat entries while publishing the copied vector under the target identity.
	target := &datapb.CopySegmentTarget{
		CollectionId: 4, PartitionId: 5, SegmentId: 6, TargetRootPath: cm.RootPath(),
		NewBuildIds: map[int64]int64{20: 200}, IndexStorePathVersion: &version,
		TargetIndexes: []*datapb.CopySegmentTargetIndex{{
			FieldId: 100, ColumnName: "100", IndexId: 1000, IndexName: "vector", IndexType: "FLAT",
		}},
	}
	result, _, err := importv2.CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, targetStore, "", "",
		&datapb.CopySegmentSource{
			CollectionId: 1, PartitionId: 2, SegmentId: 3, StorageVersion: storage.StorageV3,
			ManifestPath: segment.GetManifestPath(), ManifestHasIndex: segment.ManifestHasIndex,
			IndexFiles: segment.GetIndexFiles(), SourceRootPath: filepath.Join(exportRoot, snapshotstorage.ExportedSnapshotFilesPath),
		}, target, nil)
	require.NoError(t, err)
	require.True(t, result.GetManifestIndexRewritten())
	require.Equal(t, []int64{200}, result.GetManifestIndexBuildIds())
	entries, err = packed.GetManifestIndexInfos(result.GetManifestPath(), cfg)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.EqualValues(t, 1000, entries[0].IndexID)
	require.EqualValues(t, 200, entries[0].BuildID)
	info, valid := packed.ManifestIndexFilePathInfoForSegment(cm.RootPath(), result.GetManifestPath(), 4, 5, 6, entries[0])
	require.True(t, valid)
	contents, err := cm.Read(ctx, info.GetIndexFilePaths()[0])
	require.NoError(t, err)
	require.Equal(t, "vector", string(contents))

	// Admit the real worker result and persist the target's summary inventory.
	defer meta.DrainBuildIndexChForTest()
	defer meta.DrainStatsBuildChForTest()
	task := copysegment.CreateTestCopyTask(4, 6).(*copysegment.Task)
	copysegment.UpdateCopyTaskIndexWriteToManifest(true)(task)
	copies, targetMeta := copysegment.NewCopySegmentTaskTestMeta(t, task)
	indexMeta := index.CreateTestIndexMeta(t, 4, map[int64]*model.Index{
		1000: {CollectionID: 4, FieldID: 100, IndexID: 1000, IndexName: "vector", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}},
		1001: {CollectionID: 4, FieldID: 101, IndexID: 1001, IndexName: "json_flat", IndexParams: data.Indexes[1].GetIndexParams()},
	}, targetMeta.Catalog)
	indexMeta.SetCollectionSchemaGetter(func(int64) *schemapb.CollectionSchema { return data.Collection.GetSchema() })
	targetMeta.IndexCatalog = indexMeta
	targetMeta.ChunkManager = cm
	require.NoError(t, indexMeta.UseSegmentSummaries(targetMeta.MetaStore))
	require.NoError(t, targetMeta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6, CollectionID: 4, PartitionID: 5, State: commonpb.SegmentState_Importing,
		StorageVersion: storage.StorageV3, IsImporting: true, InsertChannel: "channel",
	})))
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, &datapb.QueryCopySegmentResponse{
		TaskID: task.GetTaskId(), State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{result},
	}, copies, targetMeta, indexMeta))
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, task.GetTaskId()).GetState())
	persisted, err := metastore.ListSegments(ctx, targetMeta.Catalog, 4, "")
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.Equal(t, commonpb.SegmentState_Flushed, persisted[0].GetState())
	require.Equal(t, result.GetManifestPath(), persisted[0].GetManifestPath())
	require.Len(t, persisted[0].GetIndexSummaries(), 1)
	require.EqualValues(t, 1000, persisted[0].GetIndexSummaries()[0].GetIndexId())
	require.EqualValues(t, 200, persisted[0].GetIndexSummaries()[0].GetBuildId())
	require.True(t, persisted[0].GetIndexSummaries()[0].GetHasArtifact())
	require.Len(t, indexMeta.GetIndexesForCollection(4, ""), 2)
	require.Zero(t, indexMeta.SegmentIndexes.Len())
	require.Len(t, data.Segments[0].GetIndexFiles(), 2, "export must not mutate the source snapshot")
}

func TestSummarySnapshotResolvesPinnedIndexesForRestoreAndExport(t *testing.T) {
	t.Run("legacy Avro with explicit empty build", func(t *testing.T) { testPinnedSnapshotIndexes(t, false) })
	t.Run("inline without empty build", func(t *testing.T) { testPinnedSnapshotIndexes(t, true) })
}

func testPinnedSnapshotIndexes(t *testing.T, inline bool) {
	t.Helper()
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: cm.RootPath()}
	defer mockey.Mock(meta.CreateStorageConfig).Return(config).Build().UnPatch()
	defer mockey.Mock(packed.GetManifestLobFiles).Return(nil, nil).Build().UnPatch()
	sm := CreateTestSnapshotMeta(t)
	t.Cleanup(sm.LoaderCancel)
	sm.catalog = kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	sm.chunkManager = cm
	sm.reader = snapshotstorage.NewSnapshotReader(cm)
	sm.writer = snapshotstorage.NewSnapshotWriter(cm, snapshotstorage.WithInlineV3Metadata(inline))
	limit := &paramtable.Get().DataCoordCfg.SegmentIndexManifestLoadConcurrency
	previousLimit := limit.SwapTempValue("1")
	defer limit.SwapTempValue(previousLimit)
	mt := &meta.Meta{}
	sm.SetManifestIndexReader(mt.ReadManifestIndexesWithIO)

	base := filepath.Join(cm.RootPath(), "insert_log", "1", "2", "3")
	version := indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	selected := packed.ManifestIndexInfo{
		ColumnName: "100", FieldID: 100, IndexID: 10, BuildID: 20, IndexName: "vector",
		IndexType: "FLAT", IndexVersion: 1, Path: "20/1", IndexFileKeys: []string{"index.bin"}, IndexStorePathVersion: version,
	}
	unselected := selected
	unselected.IndexID, unselected.BuildID, unselected.Path = 12, 22, "22/1"
	pinned, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{selected, unselected}})
	require.NoError(t, err)
	buildPath := filepath.Join(base, "_index", selected.Path, "index.bin")
	unselectedPath := filepath.Join(base, "_index", unselected.Path, "index.bin")
	require.NoError(t, cm.Write(ctx, buildPath, []byte("selected index")))
	require.NoError(t, cm.Write(ctx, unselectedPath, []byte("unselected index")))

	data := &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 1, Name: "pinned"},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}},
		Indexes:      []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100, IndexName: "vector"}, {IndexID: 11, FieldID: 101, IndexName: "empty"}},
		Segments: []*datapb.SegmentDescription{{
			SegmentId: 3, PartitionId: 2, StorageVersion: storage.StorageV3, ManifestPath: pinned, ManifestHasIndex: proto.Bool(true),
		}},
		IndexFilesFromManifest: true,
		BuildIDs:               []int64{20},
	}
	wantBuilds := []int64{20}
	if !inline {
		data.Segments[0].IndexFiles = []*indexpb.IndexFilePathInfo{{SegmentID: 3, FieldID: 101, IndexID: 11, IndexName: "empty", BuildID: 21}}
		wantBuilds = append(wantBuilds, 21)
	}
	explicitCount := len(data.Segments[0].IndexFiles)
	require.NoError(t, sm.SaveSnapshot(ctx, data))
	require.True(t, sm.IsBuildIDGCBlocked(1, 20))
	require.False(t, sm.IsBuildIDGCBlocked(1, 22))
	require.Equal(t, !inline, sm.IsBuildIDGCBlocked(1, 21))
	metadataOnly, err := sm.ReadSnapshotData(ctx, 1, "pinned", false)
	require.NoError(t, err)
	require.Equal(t, wantBuilds, metadataOnly.BuildIDs)
	require.Empty(t, metadataOnly.Segments)
	require.Equal(t, inline, len(metadataOnly.ManifestPaths) == 0)
	sm.SnapshotID2RefIndex.Insert(1, NewSnapshotRefIndex())
	require.True(t, sm.loadUnloadedRefIndexes())
	sm.RebuildAllSegmentProtection()
	require.True(t, sm.IsBuildIDGCBlocked(1, 20))
	require.False(t, sm.IsBuildIDGCBlocked(1, 22))
	stored, err := sm.reader.ReadSnapshot(ctx, data.SnapshotInfo.GetS3Location(), true)
	require.NoError(t, err)
	require.True(t, stored.IndexFilesFromManifest)
	require.Len(t, stored.Segments[0].GetIndexFiles(), explicitCount)
	require.Equal(t, !inline, sm.IsBuildIDGCBlocked(1, 21))

	// The revision currently at the same base no longer contains the selected build.
	_, err = packed.CommitManifestUpdates(pinned, config, &packed.ManifestUpdates{
		DropIndexes: []packed.DropIndexEntry{{IndexID: selected.IndexID, ExpectedBuildID: selected.BuildID}},
	})
	require.NoError(t, err)

	t.Run("shared budget", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		otherRead := make(chan error, 1)
		reader := mockey.Mock(packed.GetManifestIndexInfosAsync).To(func(_ context.Context, _ *packed.ManifestIOContext, path string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			if path != "other reader" {
				return nil, merr.ErrServiceUnavailable
			}
			close(entered)
			<-release
			return nil, nil
		}).Build()
		defer reader.UnPatch()
		go func() {
			_, err := mt.ReadManifestIndexesWithIO(t.Context(), nil, "other reader", config)
			otherRead <- err
		}()
		defer func() {
			close(release)
			require.NoError(t, <-otherRead)
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the other reader did not acquire the shared permit")
		}

		hydrating := make(chan struct{})
		sm.SetManifestIndexReader(func(ctx context.Context, io *packed.ManifestIOContext, path string, cfg *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
			close(hydrating)
			return mt.ReadManifestIndexesWithIO(ctx, io, path, cfg)
		})
		defer sm.SetManifestIndexReader(mt.ReadManifestIndexesWithIO)
		waitCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := sm.ReadSnapshotData(waitCtx, 1, "pinned", true)
			done <- err
		}()
		select {
		case <-hydrating:
		case err := <-done:
			t.Fatalf("snapshot hydration bypassed the shared reader: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot hydration did not reach the shared reader")
		}
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot hydration did not cancel while waiting for the shared permit")
		}
		require.Equal(t, 1, reader.Times(), "snapshot hydration must wait for the same permit")
	})

	loaded, err := sm.ReadSnapshotData(ctx, 1, "pinned", true)
	require.NoError(t, err)
	require.Len(t, loaded.Segments[0].GetIndexFiles(), len(wantBuilds))
	if !inline {
		require.Empty(t, loaded.Segments[0].GetIndexFiles()[0].GetIndexFilePaths())
	}
	require.Equal(t, []string{buildPath}, loaded.Segments[0].GetIndexFiles()[explicitCount].GetIndexFilePaths())

	targetStore := newSnapshotExporterStoreMock(t, func(ctx context.Context, _, source, _, target string) error {
		return cm.Copy(ctx, source, target)
	})
	targetRoot := filepath.Join(cm.RootPath(), "exported")
	req := &datapb.SnapshotExportCopyRequest{
		TaskId: 1, SegmentEnd: 1, SnapshotId: 1, CollectionId: 1,
		SnapshotMetadataPath: data.SnapshotInfo.GetS3Location(), TargetUri: targetRoot,
		SourceStorageConfig: config,
	}
	resolved := &snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, TargetStore: targetStore, ForeignStorageConfig: config}
	copied, err := snapshotstorage.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	final, err := snapshotstorage.FinalizeSnapshotExport(ctx, req,
		[]*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 1, Result: copied}}, cm, resolved)
	require.NoError(t, err)
	uri := final.MetadataURI
	err = commitSnapshotExportMetadata(ctx, cm, targetRoot, uri)
	require.NoError(t, err)
	bundle, err := sm.reader.ReadSnapshot(ctx, uri, true)
	require.NoError(t, err)
	require.False(t, bundle.IndexFilesFromManifest)
	require.Len(t, bundle.Indexes, 2)
	require.Len(t, bundle.Segments[0].GetIndexFiles(), len(wantBuilds))
	if !inline {
		require.Equal(t, int64(21), bundle.Segments[0].IndexFiles[0].GetBuildID())
		require.Empty(t, bundle.Segments[0].IndexFiles[0].GetIndexFilePaths())
	}
	exported := bundle.Segments[0].GetIndexFiles()[explicitCount]
	require.EqualValues(t, 20, exported.GetBuildID())
	require.Len(t, exported.GetIndexFilePaths(), 1)
	exportedPath := exported.GetIndexFilePaths()[0]
	bytes, err := cm.Read(ctx, exportedPath)
	require.NoError(t, err)
	require.Equal(t, "selected index", string(bytes))
	exportedBase, _, err := packed.UnmarshalManifestPath(bundle.Segments[0].GetManifestPath())
	require.NoError(t, err)
	exists, err := cm.Exist(ctx, filepath.Join(exportedBase, "_index", unselected.Path, "index.bin"))
	require.NoError(t, err)
	require.False(t, exists)

	// A selected ID absent from the pinned revision fails before publishing any
	// resolved entries to the caller.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, snapshotstorage.ResolveSnapshotIndexFiles(canceled, stored, config, mt.ReadManifestIndexesWithIO), context.Canceled)
	require.Len(t, stored.Segments[0].GetIndexFiles(), explicitCount)
	stored.BuildIDs = append(stored.BuildIDs, 23)
	err = snapshotstorage.ResolveSnapshotIndexFiles(ctx, stored, config, mt.ReadManifestIndexesWithIO)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "snapshot build 23 is missing")
	require.Len(t, stored.Segments[0].GetIndexFiles(), explicitCount)

	// Finalization must reject missing global builds across shards before publishing metadata.
	sourceURI, err := sm.writer.Save(ctx, stored)
	require.NoError(t, err)
	req.SnapshotMetadataPath = sourceURI
	req.TargetUri = filepath.Join(cm.RootPath(), "missing-build-export")
	missingShard, err := snapshotstorage.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	_, err = snapshotstorage.FinalizeSnapshotExport(ctx, req,
		[]*datapb.SnapshotExportCopyTask{{TaskId: 1, SegmentEnd: 1, Result: missingShard}}, cm, resolved)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "snapshot build 23 is missing")
	_, missingMetaPath := snapshotstorage.GetSnapshotPaths(req.TargetUri, req.CollectionId, req.SnapshotId)
	exists, err = cm.Exist(ctx, missingMetaPath)
	require.NoError(t, err)
	require.False(t, exists)

	// Exercise cross-shard ordering with the original Avro-only inventory.
	if inline {
		return
	}
	// A build explicitly completed without files in another range is valid across shards.
	stored.BuildIDs[len(stored.BuildIDs)-1] = 24
	stored.Segments = append(stored.Segments, &datapb.SegmentDescription{
		SegmentId: 4, PartitionId: 2,
		IndexFiles: []*indexpb.IndexFilePathInfo{{SegmentID: 4, BuildID: 24}},
	})
	stored.SegmentIDs = append(stored.SegmentIDs, 4)
	sourceURI, err = sm.writer.Save(ctx, stored)
	require.NoError(t, err)
	req.SnapshotMetadataPath = sourceURI
	req.TargetUri = filepath.Join(cm.RootPath(), "multi-shard-export")
	shard1, err := snapshotstorage.ExecuteSnapshotExport(ctx, req, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	req2 := proto.Clone(req).(*datapb.SnapshotExportCopyRequest)
	req2.TaskId, req2.SegmentStart, req2.SegmentEnd = 2, 1, 2
	shard2, err := snapshotstorage.ExecuteSnapshotExport(ctx, req2, cm, resolved, make(chan struct{}, 2), nil)
	require.NoError(t, err)
	_, err = snapshotstorage.FinalizeSnapshotExport(ctx, req, []*datapb.SnapshotExportCopyTask{
		{TaskId: 1, SegmentStart: 0, SegmentEnd: 1, Result: shard1},
		{TaskId: 2, SegmentStart: 1, SegmentEnd: 2, Result: shard2},
	}, cm, resolved)
	require.NoError(t, err)

	// Cross-shard duplicate BuildIDs must be rejected at finalization.
	dupShard2 := proto.Clone(shard2).(*datapb.SnapshotExportCopyResponse)
	dupShard2.ResolvedBuildIds = append(dupShard2.ResolvedBuildIds, shard1.GetResolvedBuildIds()...)
	_, err = snapshotstorage.FinalizeSnapshotExport(ctx, req, []*datapb.SnapshotExportCopyTask{
		{TaskId: 1, SegmentStart: 0, SegmentEnd: 1, Result: shard1},
		{TaskId: 2, SegmentStart: 1, SegmentEnd: 2, Result: dupShard2},
	}, cm, resolved)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "duplicate or unexpected build")
}
