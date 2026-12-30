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
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/metastore"
	metastorekv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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

func copyPublicationFixture(t *testing.T) (*meta.Meta, *copyCompletionFailCatalog, copysegment.CopySegmentMeta, copysegment.CopySegmentTask, *datapb.QueryCopySegmentResponse, *meta.FakeManifestStore) {
	t.Helper()
	meta.WithSegmentIndexManifestWrites(t, true)

	store := meta.NewFakeManifestStore(t)
	ctx := context.Background()
	catalog := &copyCompletionFailCatalog{GenericCatalog: metastorekv.NewCatalog(meta.NewMetaMemoryKV(), "")}
	m := index.BootMigrationMeta(t, catalog, meta.RestartCollID)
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

	restarted := index.BootMigrationMeta(t, catalog, meta.RestartCollID)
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
	require.False(t, m.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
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
		}
		return original(receiver, ctx, segmentID)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	file := "/tmp/test-restart/insert_log/300/30/8001/_index/8100/1/index.bin"
	require.False(t, gc.newIndexFileReclaimChecker(ctx)(file, meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID))
	require.True(t, finalized)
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
	t.Run("failed worker with a persisted cleanup plan", func(t *testing.T) {
		testV0CopyDestination(t, false, v0CopyFailed)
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
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = cm
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 100, IndexID: 4, FieldID: 100, IndexName: "scalar"}))
	segment := copysegment.NewTestCopySegment(2001)
	segment.StorageVersion = storage.StorageV2
	segment.IsImporting = true
	require.NoError(t, mt.AddSegment(ctx, segment))
	task := copysegment.CreateTestCopyTask(100, 2001).(*copysegment.Task)
	state := datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	if scenario == v0CopyFailed {
		state = datapb.CopySegmentTaskState_CopySegmentTaskFailed
	}
	if legacy {
		// v3.0.7 persisted the assignment and segment mappings, but
		// destination BuildIDs were only in the worker request.
		mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 2001, PartitionId: 10}}
		if scenario == v0CopyFailed {
			mappings = append(mappings, &datapb.CopySegmentIDMapping{SourceSegmentId: 4, TargetSegmentId: 2002, PartitionId: common.AllPartitionsID})
		}
		require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
			JobId: task.GetJobId(), CollectionId: 100, SourceCollectionId: 2,
			State: datapb.CopySegmentJobState_CopySegmentJobExecuting, IdMappings: mappings, TotalSegments: int64(len(mappings)),
		})))
		require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
			TaskId: task.GetTaskId(), JobId: task.GetJobId(), CollectionId: 100,
			NodeId: 7, TaskVersion: 1, State: state,
			IdMappings: mappings,
		})))
	} else {
		copies, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, nil)
		require.NoError(t, err)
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
		if scenario == v0CopyFailed {
			require.NoError(t, task.CopyMeta.UpdateTask(ctx, task.GetTaskId(),
				copysegment.UpdateCopyTaskNodeID(7), copysegment.UpdateCopyTaskState(state)))
		}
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
		require.False(t, recoveredTask.GetCleanupRequired())
		collector.RecycleUnusedIndexFilesV0(ctx)
		require.FileExists(t, targetFile, "the worker may still be writing the destination")
		require.NoFileExists(t, orphan, "copy ownership must not stall unrelated index GC")
		require.NoError(t, recovered.UpdateTask(ctx, task.GetTaskId(), copysegment.UpdateCopyTaskNodeID(meta.NullNodeID)))
		collector.RecycleUnusedIndexFilesV0(ctx)
		if !legacy {
			require.FileExists(t, targetFile, "the persisted plan now owns cleanup")
			require.NoError(t, mt.DropSegment(ctx, 2001))
			require.NoError(t, copysegment.CleanupRejectedCopy(ctx, recoveredTask, mt, recovered))
		}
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
	_, catalog, copies, task, result, store := copyPublicationFixture(t)
	meta.WithSegmentIndexManifestWrites(t, false)
	task.(*copysegment.Task).Task.Load().IndexWriteToManifest = proto.Bool(false)
	require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress)))
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.CollectionId = meta.RestartCollID
	job.IdMappings = task.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))

	restarted := index.BootMigrationMeta(t, catalog, meta.RestartCollID)
	im := restarted.IndexCatalog.(*index.IndexMeta)
	recovered, err := copysegment.NewCopySegmentMeta(ctx, catalog, restarted, im, nil, nil)
	require.NoError(t, err)
	task = recovered.GetTask(ctx, task.GetTaskId())
	meta.WithSegmentIndexManifestWrites(t, true)
	p := paramtable.Get()
	index.SetMigrationTestParam(t, &p.DataCoordCfg.ManifestIndexBackfillEnabled, "true")
	index.SetMigrationTestParam(t, &p.DataCoordCfg.ManifestIndexBackfillInterval, "1")
	index.SetMigrationTestParam(t, &p.DataCoordCfg.SegmentChangeEnabled, "true")
	copyResult := result.GetSegmentResults()[0]
	copyResult.ManifestIndexBuildIds = nil
	info := copyResult.IndexInfos[meta.RestartBuildID]
	info.IndexFilePaths = nil
	info.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
	store.Revisions[copyResult.GetManifestPath()] = nil

	inspector := index.NewMigrationBackfillInspector(ctx, restarted)
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	firstScan := make(chan bool, 1)
	// Start at the stage boundary. The real loop drains the earlier wakes
	// before scanning. Its first scan sees the empty completion still importing.
	stage := mockey.Mock((*meta.Meta).StageAdmittedChange).When(func(_ *meta.Meta, _ context.Context, _ *model.SegmentChangeGroup, _ bool, _ ...meta.UpdateOperator) bool {
		require.True(t, restarted.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
		require.True(t, im.HasBuildInfo(meta.RestartBuildID))
		go func() {
			defer close(done)
			observed := false
			inspector.RunLoopForTest(loopCtx, func(active bool) {
				if !observed {
					firstScan <- active
					observed = true
				}
			})
		}()
		t.Cleanup(func() { cancel(); <-done })
		select {
		case active := <-firstScan:
			require.False(t, active, "the inspector is idle before staging")
		case <-time.After(5 * time.Second):
			t.Fatal("inspector did not scan before staging")
		}
		return false
	}).Build()
	defer stage.UnPatch()
	catalog.failCompletion = true
	require.ErrorContains(t, copysegment.SyncCopySegmentTask(ctx, task, result, recovered, restarted, im), "injected task completion")
	require.False(t, restarted.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
	require.Eventually(t, func() bool { return !im.HasBuildInfo(meta.RestartBuildID) }, 5*time.Second, 10*time.Millisecond,
		"staging must wake the idle inspector without other activity")
	cancel()
	<-done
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
	task.(*copysegment.Task).QueryTaskOnWorker(nil)
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("worker recovery of the staged group did not wake backfill")
	}
	catalog.failCompletion = false
	require.NoError(t, copysegment.SyncCopySegmentTask(ctx, task, result, recovered, restarted, im))
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("staged-group replay did not wake backfill")
	}
}
