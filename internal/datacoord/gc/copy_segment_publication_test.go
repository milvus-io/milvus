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

package gc

import (
	"context"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	dctask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	metastorekv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type copyCompletionFailCatalog struct {
	metastore.GenericCatalog
	failCompletion bool
}

// Update fails a write that saves a completed copy-segment task.
func (c *copyCompletionFailCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	for _, action := range actions {
		task, ok := action.Entry.(*datapb.CopySegmentTask)
		if ok && c.failCompletion && task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
			return errors.New("injected task completion persistence failure")
		}
	}
	return c.GenericCatalog.Update(ctx, actions...)
}

func bootMigrationMetaNoBroker(t *testing.T, catalog metastore.GenericCatalog, collectionID int64) *meta.Meta {
	t.Helper()
	cm := meta.MetadataOnlyCopyManager{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-restart"))}
	dm := &index.IndexTestMetas{}
	m, err := meta.NewMeta(context.TODO(), catalog, cm, meta.NewMetaStoreWithCollections(catalog, collectionID), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	return m
}

func copyPublicationFixture(t *testing.T) (*meta.Meta, *copyCompletionFailCatalog, copysegment.CopySegmentMeta, copysegment.CopySegmentTask, *datapb.QueryCopySegmentResponse, *meta.FakeManifestStore) {
	t.Helper()
	meta.WithSegmentIndexManifestWrites(t, true)

	store := meta.NewFakeManifestStore(t)
	ctx := context.Background()
	catalog := &copyCompletionFailCatalog{GenericCatalog: metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "")}
	m := bootMigrationMetaNoBroker(t, catalog, meta.RestartCollID)
	index.SeedBackfillIndexDefinition(t, m)
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: meta.RestartSegID, CollectionID: meta.RestartCollID, PartitionID: index.RestartPartID,
		State: commonpb.SegmentState_Importing, IsImporting: true,
		NumOfRows: 1000, StorageVersion: storage.StorageV3,
		ManifestPath: packed.MarshalManifestPath("/tmp/test-restart/insert_log/300/30/8001", 0),
	})
	require.NoError(t, m.AddSegment(ctx, segment))
	record := &model.SegmentIndex{
		SegmentID: meta.RestartSegID, CollectionID: meta.RestartCollID, PartitionID: index.RestartPartID,
		IndexID: meta.RestartIndexID, BuildID: meta.RestartBuildID, IndexState: commonpb.IndexState_Finished,
		IndexVersion: 1, NumRows: 1000, IndexFileKeys: []string{"index.bin"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	entry, err := meta.BuildManifestIndexInfo(m, segment, record)
	require.NoError(t, err)
	manifest := packed.MarshalManifestPath("/tmp/test-restart/insert_log/300/30/8001", 1)
	store.Revisions[manifest] = []packed.ManifestIndexInfo{entry}
	task := copysegment.CreateTestCopyTask(meta.RestartCollID, meta.RestartSegID).(*copysegment.Task)
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	task.Task.Load().IndexWriteToManifest = proto.Bool(true)
	task.Task.Load().IdMappings[0].PartitionId = index.RestartPartID
	copies, err := copysegment.NewCopySegmentMeta(ctx, catalog, m, m.IndexCatalog.(*index.IndexMeta), nil, nil)
	require.NoError(t, err)
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.CollectionId = meta.RestartCollID
	job.IdMappings = task.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, copies.AddTask(ctx, task))
	result := &datapb.QueryCopySegmentResponse{
		State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{
			SegmentId: meta.RestartSegID, ManifestPath: manifest,
			ManifestIndexRewritten: proto.Bool(true), ManifestIndexBuildIds: []int64{meta.RestartBuildID},
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{meta.RestartBuildID: {
				FieldId: meta.RestartFieldID, BuildId: meta.RestartBuildID, IndexName: entry.IndexName,
				Version: record.IndexVersion, IndexFilePaths: record.IndexFileKeys,
				IndexStorePathVersion: record.IndexStorePathVersion,
			}},
		}},
	}
	return m, catalog, copies, task, result, store
}

func TestCopyResultRestoreReplayKeepsImportProtection(t *testing.T) {
	ctx := t.Context()
	m, catalog, copies, task, result, store := copyPublicationFixture(t)
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.CreatesCollection = true
	job.CollectionId = meta.RestartCollID
	job.IdMappings = task.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))
	catalog.failCompletion = true
	require.ErrorContains(t, copysegment.SyncCopySegmentTask(ctx, task, result, copies, m, m.IndexCatalog.(*index.IndexMeta)), "injected task completion")
	segment := m.GetSegment(ctx, meta.RestartSegID)
	require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
	require.True(t, segment.GetIsImporting())

	restarted := bootMigrationMetaNoBroker(t, catalog, meta.RestartCollID)
	recovered, err := copysegment.NewCopySegmentMeta(ctx, catalog, restarted, restarted.IndexCatalog.(*index.IndexMeta), nil, nil)
	require.NoError(t, err)
	catalog.failCompletion = false
	store.FailReadsFrom()
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, recovered.GetTask(ctx, task.GetTaskId()), result, recovered, restarted, restarted.IndexCatalog.(*index.IndexMeta)))
	require.True(t, restarted.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
	require.Equal(t, segment.GetManifestPath(), restarted.GetSegment(ctx, meta.RestartSegID).GetManifestPath())
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, recovered.GetTask(ctx, task.GetTaskId()).GetState())
}

func TestCopyResultKeepsImportProtectionThroughIndexInstall(t *testing.T) {
	ctx := context.Background()
	m, _, copies, task, result, _ := copyPublicationFixture(t)
	gc := &GarbageCollector{Meta: m, Option: GcOption{Cli: m.ChunkManager, IndexMeta: m.IndexCatalog.(*index.IndexMeta)}}
	require.False(t, gc.newIndexFileReclaimChecker(ctx)("copied-index", meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID))
	// Inspect the target after the real vector/scalar installer returns,
	// before finalization publishes the summaries and clears import protection.
	patch := mockey.Mock(copysegment.SyncJSONKeyIndexesForTest).When(func(ctx context.Context, _ *datapb.CopySegmentResult,
		_ copysegment.CopySegmentTask, m *meta.Meta, _ copysegment.CopySegmentMeta,
	) bool {
		segment := m.GetSegment(ctx, meta.RestartSegID)
		require.True(t, segment.GetIsImporting())
		require.Equal(t, commonpb.SegmentState_Importing, segment.GetState())
		require.False(t, gc.newIndexFileReclaimChecker(ctx)("copied-index", meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID))
		require.False(t, m.GetSegmentManifestLocks().TryLock(meta.RestartSegID), "migration must wait until target finalization")
		return false
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, result, copies, m, m.IndexCatalog.(*index.IndexMeta)))
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, meta.RestartSegID).GetState())
	require.True(t, m.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
	require.Equal(t, 1, patch.Times())
	require.False(t, m.IndexCatalog.HasBuildInfo(meta.RestartBuildID))
	summaries := m.GetSegment(ctx, meta.RestartSegID).GetIndexSummaries()
	require.Len(t, summaries, 1)
	require.True(t, summaries[0].GetHasArtifact())
	require.EqualValues(t, meta.RestartBuildID, summaries[0].GetBuildId())
}

func TestCopyResultGCFinalizationReadOrdering(t *testing.T) {
	ctx := context.Background()
	m, _, copies, task, result, _ := copyPublicationFixture(t)
	gc := &GarbageCollector{Meta: m, Option: GcOption{Cli: m.ChunkManager, IndexMeta: m.IndexCatalog.(*index.IndexMeta)}}
	var original func(*meta.Meta, context.Context, int64) *meta.SegmentInfo
	finalized := false
	patch := mockey.Mock((*meta.Meta).GetSegment).Origin(&original).To(func(receiver *meta.Meta, ctx context.Context, segmentID int64) *meta.SegmentInfo {
		if receiver == m && !finalized {
			finalized = true
			// Force completion just before GC reads the segment state. A prior
			// missing-build observation must not be used with this finalized state.
			require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, result, copies, m, m.IndexCatalog.(*index.IndexMeta)))
			require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(meta.RestartSegID, false)))
		}
		return original(receiver, ctx, segmentID)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	file := "/tmp/test-restart/insert_log/300/30/8001/_index/8100/1/index.bin"
	require.False(t, gc.newIndexFileReclaimChecker(ctx)(file, meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID))
	require.True(t, finalized)
	require.False(t, m.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
}

func TestCopyResultEtcdFinalizationWakesBackfill(t *testing.T) {
	ctx := context.Background()
	m, _, copies, task, result, _ := copyPublicationFixture(t)
	task.(*copysegment.Task).Task.Load().IndexWriteToManifest = proto.Bool(false)
	result.SegmentResults[0].ManifestIndexBuildIds = nil
	result.SegmentResults[0].IndexInfos[meta.RestartBuildID].IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
	patch := mockey.Mock(copysegment.SyncJSONKeyIndexesForTest).When(func(ctx context.Context, _ *datapb.CopySegmentResult,
		_ copysegment.CopySegmentTask, m *meta.Meta, _ copysegment.CopySegmentMeta,
	) bool {
		select {
		case <-m.IndexCatalog.(*index.IndexMeta).ManifestIndexBackfillNotifyForTest():
		default:
			t.Fatal("index install did not notify")
		}
		work, pending := index.NewMigrationBackfillInspector(ctx, m).ScanForTest(ctx)
		require.Empty(t, work)
		require.Zero(t, pending, "an importing target must not be migrated")
		return false
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, result, copies, m, m.IndexCatalog.(*index.IndexMeta)))
	require.Equal(t, 1, patch.Times())
	select {
	case <-m.IndexCatalog.(*index.IndexMeta).ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("finalized target did not wake backfill")
	}
	require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(meta.RestartSegID, false)))
	work, pending := index.NewMigrationBackfillInspector(ctx, m).ScanForTest(ctx)
	require.Len(t, work, 1)
	require.Equal(t, 1, pending)
}

func TestCopyResultRevalidatesTargetBeforeFinalization(t *testing.T) {
	for _, dropped := range []bool{true, false} {
		name := "manifest advanced"
		if dropped {
			name = "segment dropped"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			m, _, copies, task, result, _ := copyPublicationFixture(t)
			changedPath := packed.MarshalManifestPath("/tmp/test-restart/insert_log/300/30/8001", 2)
			patch := mockey.Mock(copysegment.SyncJSONKeyIndexesForTest).To(func(context.Context, *datapb.CopySegmentResult, copysegment.CopySegmentTask, *meta.Meta, copysegment.CopySegmentMeta) error {
				if dropped {
					return m.SetState(ctx, meta.RestartSegID, commonpb.SegmentState_Dropped)
				}
				return m.UpdateSegmentsInfo(ctx, meta.UpdateManifest(meta.RestartSegID, changedPath))
			}).Build()
			t.Cleanup(func() { patch.UnPatch() })
			require.Error(t, copysegment.SyncCopySegmentTask(ctx, task, result, copies, m, m.IndexCatalog.(*index.IndexMeta)))
			segment := m.GetSegment(ctx, meta.RestartSegID)
			require.True(t, segment.GetIsImporting())
			if dropped {
				require.Equal(t, commonpb.SegmentState_Dropped, segment.GetState())
			} else {
				require.Equal(t, changedPath, segment.GetManifestPath())
			}
		})
	}
}

type legacyCopyListing struct {
	storage.ChunkManager
	afterList func(string) error
}

func (c legacyCopyListing) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walk storage.ChunkObjectWalkFunc) error {
	if err := c.ChunkManager.WalkWithPrefix(ctx, prefix, recursive, walk); err != nil {
		return err
	}
	if recursive {
		return c.afterList(prefix)
	}
	return nil
}

type v0CopyScenario int

const (
	v0CopyInProgress v0CopyScenario = iota
	v0CopyHandoff
	v0CopyFailed
)

func TestV0RecyclerKeepsUnpublishedCopyDestination(t *testing.T) {
	t.Run("recovered task owns destination", func(t *testing.T) {
		testV0CopyDestination(t, false, v0CopyInProgress)
	})
	t.Run("install after first catalog miss", func(t *testing.T) {
		testV0CopyDestination(t, false, v0CopyHandoff)
	})
}

func TestV0RecyclerKeepsRecoveredLegacyCopyDestination(t *testing.T) {
	t.Run("before publication", func(t *testing.T) {
		testV0CopyDestination(t, true, v0CopyInProgress)
	})
	t.Run("publication after first catalog miss", func(t *testing.T) {
		testV0CopyDestination(t, true, v0CopyHandoff)
	})
	t.Run("failed task cannot publish after GC", func(t *testing.T) {
		testV0CopyDestination(t, true, v0CopyFailed)
	})
}

func testV0CopyDestination(t *testing.T, legacy bool, scenario v0CopyScenario) {
	t.Helper()
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "")
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(ctx, catalog, cm, metacache.NewMetaStore(catalog), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 100, IndexID: 4, FieldID: 100, IndexName: "scalar"}))
	segment := copysegment.NewTestCopySegment(2001)
	segment.StorageVersion = storage.StorageV2
	segment.IsImporting = true
	require.NoError(t, mt.AddSegment(ctx, segment))
	task := copysegment.CreateTestCopyTask(100, 2001).(*copysegment.Task)
	state := datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	nodeID := int64(7)
	if scenario == v0CopyFailed {
		state = datapb.CopySegmentTaskState_CopySegmentTaskFailed
		nodeID = meta.NullNodeID
	}
	if legacy {
		// Model a task without CleanupPrefixes (fallback V0 ownership tracking).
		mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 2001, PartitionId: 10}}
		require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
			JobId: task.GetJobId(), CollectionId: 100, SourceCollectionId: 2, CreatesCollection: true,
			State: datapb.CopySegmentJobState_CopySegmentJobExecuting, IdMappings: mappings, TotalSegments: 1,
		})))
		require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
			TaskId: task.GetTaskId(), JobId: task.GetJobId(), CollectionId: 100,
			NodeId: nodeID, TaskVersion: 1, State: state,
			IdMappings: mappings,
		})))
	} else {
		copies, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, nil)
		require.NoError(t, err)
		require.NoError(t, copies.AddJob(ctx, copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting)))
		require.NoError(t, copies.AddTask(ctx, task))
	}
	sourceFile := path.Join(root, "index_files/10/1/2/3/artifact")
	targetFile := path.Join(root, "index_files/51/1/10/2001/artifact")
	orphan := path.Join(root, "index_files/5/1/10/2001/orphan")
	require.NoError(t, cm.Write(ctx, sourceFile, []byte("copied index bytes")))
	if legacy {
		orphan = path.Join(root, "index_files/5/1/10/20010/orphan")
	}
	require.NoError(t, cm.Write(ctx, orphan, []byte("unowned")))
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	source := &datapb.CopySegmentSource{
		CollectionId:   2,
		PartitionId:    3,
		SegmentId:      3,
		StorageVersion: storage.StorageV2,
		IndexFiles: []*indexpb.IndexFilePathInfo{{
			BuildID: 10, IndexVersion: 1, IndexName: "scalar", FieldID: 100, IndexFilePaths: []string{sourceFile},
		}},
	}
	target := &datapb.CopySegmentTarget{CollectionId: 100, PartitionId: 10, SegmentId: 2001, TargetRootPath: root, NewBuildIds: map[int64]int64{10: 51}}
	if !legacy {
		require.NoError(t, task.PrepareCopyCleanup(ctx, &datapb.CopySegmentRequest{
			StorageConfig: cfg, Sources: []*datapb.CopySegmentSource{source}, Targets: []*datapb.CopySegmentTarget{target},
		}))
	}
	result, paths, err := importv2.CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, storage.NewObjectStore(cm), "", "", source, target, nil)
	require.NoError(t, err)
	require.Contains(t, paths, targetFile)
	require.False(t, dm.IndexMeta.HasBuildInfo(51))
	recovered, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)
	recoveredTask := recovered.GetTask(ctx, task.GetTaskId())
	if legacy {
		require.Empty(t, recoveredTask.GetCleanupPrefixes())
		require.Equal(t, state, recoveredTask.GetState())
	} else {
		require.Contains(t, recoveredTask.GetCleanupPrefixes(), path.Dir(targetFile)+"/")
	}
	install := func() error {
		return copysegment.SyncCopySegmentTask(ctx, recoveredTask, &datapb.QueryCopySegmentResponse{
			State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, SegmentResults: []*datapb.CopySegmentResult{result},
		}, recovered, mt, dm.IndexMeta)
	}
	ambiguous := []string{
		path.Join(root, "index_files/52/1/10/2001/abandoned"),
		path.Join(root, "index_files/53/unrecognized"),
	}
	var gcStorage storage.ChunkManager = cm
	late := path.Join(root, "index_files/5/1/10/2001/late")
	otherPartition := path.Join(root, "index_files/54/1/11/2001/orphan")
	orphanListings := 0
	if legacy && scenario == v0CopyInProgress {
		for _, file := range ambiguous {
			require.NoError(t, cm.Write(ctx, file, []byte("unowned")))
		}
		require.NoError(t, cm.Write(ctx, otherPartition, []byte("unowned")))
		gcStorage = legacyCopyListing{ChunkManager: cm, afterList: func(prefix string) error {
			if prefix == path.Join(root, "index_files/5")+"/" {
				orphanListings++
				switch orphanListings {
				case 1:
					return errors.New("injected V0 listing error")
				case 2:
					// Model an object added after enumeration. A prefix
					// deletion would include it without checking ownership.
					require.NoError(t, cm.Write(ctx, late, []byte("late write")))
				}
			}
			return nil
		}}
	}
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: gcStorage, IndexMeta: dm.IndexMeta, CopyMeta: recovered})
	t.Cleanup(collector.Close)
	if scenario == v0CopyFailed {
		collector.RecycleUnusedIndexFilesV0(ctx)
		require.NoFileExists(t, targetFile)
		require.ErrorContains(t, install(), "cannot publish a failed copy task")
		require.False(t, dm.IndexMeta.HasBuildInfo(51))
		return
	}
	if scenario == v0CopyHandoff {
		var lookup func(*index.IndexMeta, int64) (bool, *model.SegmentIndex)
		installed := false
		patch := mockey.Mock((*index.IndexMeta).CheckCleanSegmentIndex).Origin(&lookup).
			To(func(im *index.IndexMeta, id int64) (bool, *model.SegmentIndex) {
				canRecycle, row := lookup(im, id)
				if id == 51 && !installed {
					require.Nil(t, row)
					installed = true
					require.NoError(t, install())
				}
				return canRecycle, row
			}).Build()
		defer patch.UnPatch()
		collector.RecycleUnusedIndexFilesV0(ctx)
		require.True(t, installed)
	} else {
		collector.RecycleUnusedIndexFilesV0(ctx)
		require.FileExists(t, targetFile, "copy owns the destination before index installation")
		if legacy {
			require.Equal(t, 1, orphanListings)
			require.FileExists(t, orphan, "a failed listing preserves its entire build")
			require.NoFileExists(t, otherPartition)
			collector.RecycleUnusedIndexFilesV0(ctx)
			require.Equal(t, 2, orphanListings)
			require.NoFileExists(t, orphan)
			require.FileExists(t, late)
			for _, file := range ambiguous {
				require.FileExists(t, file)
			}
		}
		require.NoError(t, install())
		if legacy {
			collector.RecycleUnusedIndexFilesV0(ctx)
			require.NoFileExists(t, late)
			for _, file := range ambiguous {
				require.NoFileExists(t, file)
			}
		}
	}
	require.NoFileExists(t, orphan)
	rows, err := metastore.ListSegmentIndexes(ctx, mt.Catalog, 100)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.EqualValues(t, 51, rows[0].BuildID)
	require.Equal(t, commonpb.IndexState_Finished, rows[0].IndexState)
	data, err := cm.Read(ctx, targetFile)
	require.NoError(t, err)
	require.Equal(t, []byte("copied index bytes"), data)
}

func TestRecoveredStagedCopyWakesEmptyIndexBackfill(t *testing.T) {
	ctx := t.Context()
	m, catalog, copies, task, result, store := copyPublicationFixture(t)
	meta.WithSegmentIndexManifestWrites(t, false)
	task.(*copysegment.Task).Task.Load().IndexWriteToManifest = proto.Bool(false)
	require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress)))
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.CreatesCollection = false
	job.CollectionId = meta.RestartCollID
	job.IdMappings = task.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))

	copyResult := result.GetSegmentResults()[0]
	copyResult.ManifestIndexBuildIds = nil
	info := copyResult.IndexInfos[meta.RestartBuildID]
	info.IndexFilePaths = nil
	info.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
	store.Revisions[copyResult.GetManifestPath()] = nil

	preIM := m.IndexCatalog.(*index.IndexMeta)
	require.NoError(t, preIM.AddSegmentIndex(ctx, &model.SegmentIndex{
		SegmentID:             meta.RestartSegID,
		CollectionID:          meta.RestartCollID,
		PartitionID:           index.RestartPartID,
		NumRows:               1000,
		IndexID:               meta.RestartIndexID,
		BuildID:               meta.RestartBuildID,
		IndexState:            commonpb.IndexState_Finished,
		IndexVersion:          1,
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
	}))
	require.NoError(t, m.UpdateSegmentsInfo(ctx,
		meta.UpdateStatusOperator(meta.RestartSegID, commonpb.SegmentState_Flushed),
		meta.UpdateManifest(meta.RestartSegID, copyResult.GetManifestPath()),
	))
	_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:                  task.GetTaskId(),
		SourceJobID:              task.GetTaskId(),
		Source:                   model.SegmentChangeSourceCopySegment,
		CollectionID:             meta.RestartCollID,
		NewSegmentIDs:            []int64{meta.RestartSegID},
		PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)

	restarted := bootMigrationMetaNoBroker(t, catalog, meta.RestartCollID)
	im := restarted.IndexCatalog.(*index.IndexMeta)
	recovered, err := copysegment.NewCopySegmentMeta(ctx, catalog, restarted, im, nil, nil)
	require.NoError(t, err)
	task = recovered.GetTask(ctx, task.GetTaskId())
	meta.WithSegmentIndexManifestWrites(t, true)
	p := paramtable.Get()
	index.SetMigrationTestParam(t, &p.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
	index.SetMigrationTestParam(t, &p.DataCoordCfg.ManifestIndexBackfillInterval, "1")
	index.SetMigrationTestParam(t, &p.DataCoordCfg.SegmentChangeEnabled, "true")
	require.False(t, restarted.GetSegment(ctx, meta.RestartSegID).GetIsImporting())

	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
	}
	catalog.failCompletion = true
	task.(*copysegment.Task).QueryTaskOnWorker(nil)
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("worker recovery of the staged group did not wake backfill")
	}

	backfillInspector := index.NewMigrationBackfillInspector(ctx, restarted)
	require.True(t, backfillInspector.RunOnceForTest(ctx))
	require.False(t, im.HasBuildInfo(meta.RestartBuildID))
	summaries := restarted.GetSegment(ctx, meta.RestartSegID).GetIndexSummaries()
	require.Len(t, summaries, 1)
	require.False(t, summaries[0].GetHasArtifact())
	rows, err := metastore.ListSegmentIndexes(ctx, catalog, meta.RestartCollID)
	require.NoError(t, err)
	require.Empty(t, rows)

	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
	}
	catalog.failCompletion = false
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, result, recovered, restarted, im))
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("staged-group replay did not wake backfill")
	}
}

type stubCopyDropCluster struct {
	session.Cluster
	mu        sync.Mutex
	dropErr   error
	dropCalls atomic.Int32
}

func (c *stubCopyDropCluster) QuerySlot() map[int64]*session.WorkerSlots {
	return map[int64]*session.WorkerSlots{}
}

func (c *stubCopyDropCluster) QueryCopySegment(_ int64, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	return &datapb.QueryCopySegmentResponse{
		TaskID: req.GetTaskID(),
		State:  datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	}, nil
}

func (c *stubCopyDropCluster) DropCopySegment(int64, int64) error {
	c.dropCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dropErr
}

func (c *stubCopyDropCluster) DropCopySegmentAttempt(nodeID int64, req *datapb.DropCopySegmentRequest) error {
	return c.DropCopySegment(nodeID, req.GetTaskID())
}

func (c *stubCopyDropCluster) setDropErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropErr = err
}

type stubCollectionRestorer struct{}

func (stubCollectionRestorer) CompleteRestoreCollection(context.Context, int64) error { return nil }
func (stubCollectionRestorer) FailRestoreCollection(context.Context, int64) error     { return nil }
func (stubCollectionRestorer) IsCollectionDropped(context.Context, int64) (bool, error) {
	return false, nil
}

func TestV0RecyclerProtectsUnprefixedLegacyFailedTaskUntilWorkerReleased(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "")
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(ctx, catalog, cm, meta.NewMetaStoreWithCollections(catalog, 100), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)

	seg := copysegment.NewTestCopySegment(2001)
	seg.StorageVersion = storage.StorageV2
	seg.IsImporting = true
	require.NoError(t, mt.AddSegment(ctx, seg))

	targetFile := path.Join(root, "index_files/51/1/10/2001/artifact")
	unrelatedOrphan := path.Join(root, "index_files/5/1/10/20010/orphan")
	require.NoError(t, cm.Write(ctx, targetFile, []byte("in-flight 3.0.8 v0 index")))
	require.NoError(t, cm.Write(ctx, unrelatedOrphan, []byte("unrelated orphan")))

	// 3.0.8 persisted CopySegmentTask without CleanupPrefixes/CleanupRequired,
	// including an all-partitions L0 mapping (PartitionId=-1).
	mappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 3, TargetSegmentId: 2001, PartitionId: 10},
		{SourceSegmentId: 4, TargetSegmentId: 2002, PartitionId: common.AllPartitionsID},
	}
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:              707,
		CollectionId:       100,
		SourceCollectionId: 2,
		CreatesCollection:  false,
		State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
		IdMappings:         mappings,
		TotalSegments:      2,
	})))
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId:       7071,
		JobId:        707,
		CollectionId: 100,
		NodeId:       7,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   mappings,
	})))

	copyMeta, err := copysegment.NewCopySegmentMeta(ctx, catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)

	oldCheckInterval := paramtable.Get().DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
	defer paramtable.Get().DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldCheckInterval)

	// Step 1: Upgrade/Checker fails the legacy job and task while retaining NodeId=7.
	checker := copysegment.NewCopySegmentChecker(ctx, mt, nil, nil, copyMeta)
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	stopChecker := sync.OnceFunc(func() {
		checker.Close()
		<-checkerDone
	})
	defer stopChecker()

	require.Eventually(t, func() bool {
		job := copyMeta.GetJob(ctx, 707)
		task := copyMeta.GetTask(ctx, 7071)
		return job != nil && job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed &&
			task != nil && task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed
	}, 5*time.Second, 10*time.Millisecond)
	stopChecker()

	// Step 2: Simulate first DropCopySegment timeout and a DataCoord restart;
	// targetFile stays protected while unrelatedOrphan is reclaimed (AllPartitionsID=-1 does not stall GC).
	cluster := &stubCopyDropCluster{dropErr: merr.ErrServiceUnavailable}
	copyMeta.GetTask(ctx, 7071).DropTaskOnWorker(cluster)
	require.Equal(t, int64(7), copyMeta.GetTask(ctx, 7071).GetNodeId())

	restarted, err := copysegment.NewCopySegmentMeta(ctx, catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: cm, IndexMeta: dm.IndexMeta, CopyMeta: restarted})
	t.Cleanup(collector.Close)
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.FileExists(t, targetFile, "unprefixed failed legacy task must remain protected before worker release")
	require.NoFileExists(t, unrelatedOrphan, "all-partitions L0 mapping must not stall unrelated V0 orphan GC")

	// Step 3: DropCopySegment recovers and Checker.ReleaseCopyTask releases NodeId without another restart;
	// V0 GC now reclaims targetFile.
	cluster.setDropErr(nil)
	checker2 := copysegment.NewCopySegmentChecker(ctx, mt, nil, nil, restarted).(*copysegment.Checker)
	checker2.ReleaseCopyTask = func(t copysegment.CopySegmentTask) {
		copysegment.ReleaseCopyTask(nil, cluster, t)
	}
	checker2Done := make(chan struct{})
	go func() {
		defer close(checker2Done)
		checker2.Start()
	}()
	stopChecker2 := sync.OnceFunc(func() {
		checker2.Close()
		<-checker2Done
	})
	defer stopChecker2()

	require.Eventually(t, func() bool {
		return restarted.GetTask(ctx, 7071).GetNodeId() == meta.NullNodeID
	}, 5*time.Second, 10*time.Millisecond)
	stopChecker2()

	collector.RecycleUnusedIndexFilesV0(ctx)
	require.NoFileExists(t, targetFile, "target V0 index file must be reclaimed once worker release completes")
}

func TestV0RecyclerReclaimsOrdinaryFailedTaskAfterCheckerDropRetry(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "")
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(ctx, catalog, cm, meta.NewMetaStoreWithCollections(catalog, 100), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)

	seg := copysegment.NewTestCopySegment(2001)
	seg.StorageVersion = storage.StorageV2
	seg.IsImporting = true
	require.NoError(t, mt.AddSegment(ctx, seg))

	v0Prefix := path.Join(root, "index_files/51/1/10/2001") + "/"
	targetFile := path.Join(root, "index_files/51/1/10/2001/artifact")
	unrelatedOrphan := path.Join(root, "index_files/5/1/10/20010/orphan")
	require.NoError(t, cm.Write(ctx, targetFile, []byte("in-flight ordinary v0 index")))
	require.NoError(t, cm.Write(ctx, unrelatedOrphan, []byte("unrelated orphan")))

	mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 2001, PartitionId: 10}}
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:              708,
		CollectionId:       100,
		SourceCollectionId: 2,
		CreatesCollection:  true,
		State:              datapb.CopySegmentJobState_CopySegmentJobFailed,
		TimeoutTs:          tsoutil.ComposeTSByTime(time.Now().Add(-time.Minute)),
		IdMappings:         mappings,
		TotalSegments:      1,
	})))
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId:          7081,
		JobId:           708,
		CollectionId:    100,
		NodeId:          7,
		State:           datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		CleanupRequired: false,
		CleanupPrefixes: []string{v0Prefix},
		IdMappings:      mappings,
	})))

	copyMeta, err := copysegment.NewCopySegmentMeta(ctx, catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)

	oldSchedInterval := paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer paramtable.Get().DataCoordCfg.TaskScheduleInterval.SwapTempValue(oldSchedInterval)
	oldCheckInterval := paramtable.Get().DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
	defer paramtable.Get().DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldCheckInterval)

	cluster := &stubCopyDropCluster{dropErr: merr.ErrServiceUnavailable}
	scheduler := dctask.NewGlobalTaskScheduler(ctx, cluster)
	scheduler.Enqueue(copyMeta.GetTask(ctx, 7081))
	scheduler.Start()
	t.Cleanup(scheduler.Stop)

	checker := copysegment.NewCopySegmentChecker(ctx, mt, nil, nil, copyMeta).(*copysegment.Checker)
	checker.CollectionRestorer = stubCollectionRestorer{}
	checker.ReleaseCopyTask = func(t copysegment.CopySegmentTask) {
		copysegment.ReleaseCopyTask(scheduler, cluster, t)
	}
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	stopChecker := sync.OnceFunc(func() {
		checker.Close()
		<-checkerDone
	})
	defer stopChecker()

	require.Eventually(t, func() bool {
		task := copyMeta.GetTask(ctx, 7081)
		return task != nil && task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed &&
			cluster.dropCalls.Load() >= 1
	}, 5*time.Second, 10*time.Millisecond)

	require.Equal(t, int64(7), copyMeta.GetTask(ctx, 7081).GetNodeId())
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: cm, IndexMeta: dm.IndexMeta, CopyMeta: copyMeta})
	t.Cleanup(collector.Close)
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.FileExists(t, targetFile, "ordinary failed task prefix must be protected before worker release")
	require.NoFileExists(t, unrelatedOrphan)

	// Once Drop recovers, Checker.ReleaseCopyTask clears NodeId and admits abandoned prefix cleanup.
	cluster.setDropErr(nil)
	require.Eventually(t, func() bool {
		task := copyMeta.GetTask(ctx, 7081)
		return task != nil && task.GetNodeId() == meta.NullNodeID && task.GetCleanupRequired()
	}, 5*time.Second, 10*time.Millisecond)
	stopChecker()

	require.NoError(t, mt.DropSegment(ctx, 2001))
	require.NoError(t, copysegment.CleanupRejectedCopy(ctx, copyMeta.GetTask(ctx, 7081), mt, copyMeta))
	require.False(t, copyMeta.GetTask(ctx, 7081).GetCleanupRequired())
	require.NoFileExists(t, targetFile, "ordinary failed task prefix must be reclaimed once worker release and cleanup complete")
}
