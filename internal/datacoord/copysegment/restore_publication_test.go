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

package copysegment

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/metacache"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRestorePublicationRetriesWithoutNewState(t *testing.T) {
	lookup := mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(false, nil).Build()
	defer lookup.UnPatch()
	ctx := t.Context()
	task := CreateTestCopyTask(100, 2001).(*Task)
	copies, meta := NewCopySegmentTaskTestMeta(t, task)
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CreatesCollection = true
	job.IdMappings = task.GetIdMappings()
	job.TimeoutTs = CopyJobTimeoutTs(-time.Hour)
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	// A restart reconstructs the publication prerequisite from existing records.
	recovered, err := NewCopySegmentMeta(ctx, meta.Catalog, meta, nil, nil, nil)
	require.NoError(t, err)
	checker := &Checker{Ctx: ctx, CopyMeta: recovered, Meta: meta, CollectionRestorer: &restoreCollectionTarget{}}
	checker.tryTimeoutJob(job)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, recovered.GetJob(ctx, 100).GetState())
	patch := mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(merr.ErrServiceUnavailable).Build()
	checker.publishRestoredCollection(job, 10)
	patch.UnPatch()
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, recovered.GetJob(ctx, 100).GetState())
	// Stale task failure and timeout cannot revoke copied data while publication retries.
	require.NoError(t, recovered.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed)))
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, recovered.GetTask(ctx, task.GetTaskId()).GetState())
	require.NoError(t, recovered.UpdateJobStateAndReleaseRef(ctx, 100, UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)))
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, recovered.GetJob(ctx, 100).GetState())
	patch = mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(nil).Build()
	checker.publishRestoredCollection(job, 10)
	patch.UnPatch()
	checker.tryTimeoutJob(job) // Snapshot from before completion.
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, recovered.GetJob(ctx, 100).GetState())
}

func TestRestorePublicationWakesManifestBackfill(t *testing.T) {
	ctx := t.Context()
	meta.WithSegmentIndexManifestWrites(t, false)
	meta.NewFakeManifestStore(t)
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m := index.BootMigrationMeta(t, catalog, meta.RestartCollID)
	im := m.IndexCatalog.(*index.IndexMeta)
	index.SeedLegacyBackfillRecord(t, m, meta.RestartSegID, meta.RestartBuildID)
	require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(meta.RestartSegID, true)))
	copies, err := NewCopySegmentMeta(ctx, catalog, m, im, nil, nil)
	require.NoError(t, err)
	task := CreateTestCopyTask(meta.RestartCollID, meta.RestartSegID).(*Task)
	require.NoError(t, copies.AddTask(ctx, task))
	require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	job := NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CreatesCollection = true
	job.CollectionId = meta.RestartCollID
	job.IdMappings = task.GetIdMappings()
	require.NoError(t, copies.AddJob(ctx, job))
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
	}
	inspector := index.NewMigrationBackfillInspector(ctx, m)
	work, pending := inspector.ScanForTest(ctx)
	require.Empty(t, work)
	require.Zero(t, pending)
	complete := mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(nil).Build()
	defer complete.UnPatch()
	checker := &Checker{Ctx: ctx, CopyMeta: copies, Meta: m, CollectionRestorer: &restoreCollectionTarget{}}
	checker.finishJob(job, 1000)
	require.False(t, m.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("restore publication did not wake manifest backfill")
	}
	work, pending = inspector.ScanForTest(ctx)
	require.Len(t, work, 1)
	require.Equal(t, 1, pending)
}

func TestRestoreCopyCoverageRequiresEveryExpectedSegment(t *testing.T) {
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2001}, {SourceSegmentId: 2, TargetSegmentId: 2002}}
	task := CreateTestCopyTask(100, 2001).(*Task)
	UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)(task)
	require.False(t, allRestoreSegmentsCopied(job, []CopySegmentTask{task}))
	task.Task.Load().IdMappings = job.IdMappings
	require.True(t, allRestoreSegmentsCopied(job, []CopySegmentTask{task}))
	job.IdMappings = nil
	require.True(t, allRestoreSegmentsCopied(job, nil))
}

func TestRestoreSegmentRegistrationResumesFromJob(t *testing.T) {
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(nil)
	source := &restoreSnapshotSource{}
	m := &meta.Meta{MetaStore: store, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
	copies, err := NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
	require.NoError(t, err)
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobPending).(*Job)
	job.CreatesCollection = true
	job.IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 2001, PartitionId: 10}, {SourceSegmentId: 2, TargetSegmentId: 2002, PartitionId: 10}}
	job.ChannelMapping = map[string]string{"source": "target"}
	job.TransformStartAfterTimeticks = map[string]uint64{"target": 123}
	require.NoError(t, copies.AddJob(ctx, job))
	snapshot := &snapshotstorage.SnapshotData{Segments: []*datapb.SegmentDescription{
		{SegmentId: 1, ChannelName: "source", SegmentLevel: datapb.SegmentLevel_L1},
		{SegmentId: 2, ChannelName: "source", SegmentLevel: datapb.SegmentLevel_L1},
	}}
	patch := mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).Return(snapshot, nil).Build()
	defer patch.UnPatch()
	// Crash after Job persistence: no target segment has been registered yet.
	copies, err = NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
	require.NoError(t, err)
	checker := &Checker{SnapshotSource: source, Ctx: ctx, Meta: m, CopyMeta: copies}
	var original func(*meta.Meta, context.Context, *meta.SegmentInfo) error
	fail := mockey.Mock((*meta.Meta).AddSegment).Origin(&original).To(func(meta *meta.Meta, ctx context.Context, segment *meta.SegmentInfo) error {
		if segment.GetID() == 2002 {
			return merr.ErrServiceUnavailable
		}
		return original(meta, ctx, segment)
	}).Build()
	require.ErrorIs(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)), errCopySnapshotLoading)
	waitCopySnapshotLoadDone(t, copies.GetJob(ctx, 100))
	require.ErrorIs(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)), merr.ErrServiceUnavailable)
	fail.UnPatch()
	require.NotNil(t, m.GetSegment(ctx, 2001))
	require.Nil(t, m.GetSegment(ctx, 2002))
	// Another restart after partial registration reuses both original IDs.
	copies, err = NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
	require.NoError(t, err)
	checker.CopyMeta = copies
	require.ErrorIs(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)), errCopySnapshotLoading)
	waitCopySnapshotLoadDone(t, copies.GetJob(ctx, 100))
	require.NoError(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)))
	require.NoError(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)))
	for _, id := range []int64{2001, 2002} {
		segment := m.GetSegment(ctx, id)
		require.Equal(t, "target", segment.GetInsertChannel())
		require.EqualValues(t, 123, segment.GetTransformStartAfterTimetick())
	}
}

func TestSnapshotRestoreLatencyMetrics_AfterReload(t *testing.T) {
	ctx := context.Background()
	copies, mt := NewCopySegmentTaskTestMeta(t, CreateTestCopyTask(100, 2001).(*Task))
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.StartTs = uint64(time.Now().Add(-time.Hour).UnixNano())
	require.NoError(t, copies.AddJob(ctx, job))
	recovered, err := NewCopySegmentMeta(ctx, mt.Catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	before := &dto.Metric{}
	require.NoError(t, metrics.CopySegmentJobLatency.Write(before))
	checker := &Checker{Ctx: ctx, CopyMeta: recovered, Meta: mt}
	checker.publishRestoredCollection(recovered.GetJob(ctx, 100), 10)
	completed := recovered.GetJob(ctx, 100)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, completed.GetState())
	after := &dto.Metric{}
	require.NoError(t, metrics.CopySegmentJobLatency.Write(after))
	require.Equal(t, before.GetHistogram().GetSampleCount()+1, after.GetHistogram().GetSampleCount())
	want := time.Duration(completed.GetCompleteTs() - job.GetStartTs()).Milliseconds()
	require.Equal(t, float64(want), after.GetHistogram().GetSampleSum()-before.GetHistogram().GetSampleSum())
}

func TestSnapshotRestoreLatencyMetrics_InvalidStartTime(t *testing.T) {
	for _, tc := range []struct {
		name    string
		startTs uint64
	}{
		{name: "missing"},
		{name: "future", startTs: uint64(time.Now().Add(time.Hour).UnixNano())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			copies, mt := NewCopySegmentTaskTestMeta(t, CreateTestCopyTask(100, 2001).(*Task))
			started := time.Now()
			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.StartTs = tc.startTs
			require.NoError(t, copies.AddJob(ctx, job))
			before := &dto.Metric{}
			require.NoError(t, metrics.CopySegmentJobLatency.Write(before))
			checker := &Checker{Ctx: ctx, CopyMeta: copies, Meta: mt}
			checker.publishRestoredCollection(job, 10)
			after := &dto.Metric{}
			require.NoError(t, metrics.CopySegmentJobLatency.Write(after))
			require.Equal(t, before.GetHistogram().GetSampleCount()+1, after.GetHistogram().GetSampleCount())
			elapsed := after.GetHistogram().GetSampleSum() - before.GetHistogram().GetSampleSum()
			require.GreaterOrEqual(t, elapsed, float64(0))
			require.LessOrEqual(t, elapsed, float64(time.Since(started).Milliseconds()))
		})
	}
}

type restoreLocalIndexCopier struct {
	*storage.LocalChunkManager
	removeBeforeCopy string
}

func (copier restoreLocalIndexCopier) Copy(ctx context.Context, source, target string) error {
	if source == copier.removeBeforeCopy {
		if err := copier.Remove(ctx, source); err != nil {
			return err
		}
	}
	return copier.LocalChunkManager.Copy(ctx, source, target)
}

func TestRestoreRebuildsLegacyRowDomainIndex(t *testing.T) {
	for _, writeToManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("manifest=%t", writeToManifest), func(t *testing.T) {
			const targetCollection, targetSegment, fieldID, targetIndexID = 100, 2001, 101, 301
			const safeFieldID, safeIndexID, safeBuildID, safeTargetIndexID = 102, 12, 52, 302
			ctx := t.Context()
			meta.WithSegmentIndexManifestWrites(t, writeToManifest)
			index.SetMigrationTestParam(t, &paramtable.Get().DataCoordCfg.SegmentChangeEnabled, "false")
			meta.DrainBuildIndexChForTest()
			t.Cleanup(func() { meta.DrainBuildIndexChForTest(); meta.DrainStatsBuildChForTest() })

			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: cm.RootPath()}
			defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
			base := filepath.Join(cm.RootPath(), "insert_log", "1", "2", "1")
			dataFile := filepath.Join(base, "_data", "columns.parquet")
			require.NoError(t, cm.Write(ctx, dataFile, []byte("segment data")))
			manifest, err := packed.CreateManifestForSegment(base, []string{"101", "102"}, "parquet",
				[]packed.Fragment{{FilePath: dataFile, EndRow: 2}}, cfg)
			require.NoError(t, err)

			schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID: 100, Fields: []*schemapb.FieldSchema{
					{FieldID: fieldID, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
					{FieldID: safeFieldID, Name: "items[other]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
				},
			}}}
			legacy := &indexpb.IndexFilePathInfo{
				FieldID: fieldID, IndexID: 11, BuildID: 51, IndexName: "nested", IndexType: "INVERTED", IndexVersion: 1,
				IndexFilePaths: []string{filepath.Join(cm.RootPath(), "index_files", "51", "1", "2", "1", "legacy.idx")},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.LegacyRowDomainKey, Value: "true"}},
			}
			safePath := filepath.Join(cm.RootPath(), "index_files", "52", "1", "2", "1", "safe.idx")
			require.NoError(t, cm.Write(ctx, safePath, []byte("unmarked index")))
			safe := &indexpb.IndexFilePathInfo{
				FieldID: safeFieldID, IndexID: safeIndexID, BuildID: safeBuildID, IndexName: "unmarked", IndexType: "INVERTED", IndexVersion: 1,
				IndexFilePaths: []string{safePath},
			}
			snapshot := &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1},
				Collection:   &datapb.CollectionDescription{Schema: schema},
				Indexes: []*indexpb.IndexInfo{
					{FieldID: fieldID, IndexID: 11, IndexName: "nested"},
					{FieldID: safeFieldID, IndexID: safeIndexID, IndexName: "unmarked"},
				},
				Segments: []*datapb.SegmentDescription{{
					SegmentId: 1, PartitionId: 2, NumOfRows: 2, StorageVersion: storage.StorageV3, ManifestPath: manifest,
					ManifestHasIndex: proto.Bool(false), IndexFiles: []*indexpb.IndexFilePathInfo{legacy, safe},
				}},
			}
			defer mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).Return(snapshot, nil).Build().UnPatch()
			source := &restoreSnapshotSource{}
			alloc := meta.NewMockAllocator(t)
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			boot := func() (*meta.Meta, *index.IndexMeta, CopySegmentMeta) {
				m, domains := index.BootMetaForRestart(t, catalog, targetCollection)
				m.ChunkManager = cm
				m.AddCollection(&meta.CollectionInfo{ID: targetCollection, Schema: schema})
				copies, err := NewCopySegmentMeta(ctx, catalog, m, domains.IndexMeta, source, alloc)
				require.NoError(t, err)
				return m, domains.IndexMeta, copies
			}
			m, im, copies := boot()
			task := CreateTestCopyTask(targetCollection, targetSegment).(*Task)
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending)(task)
			UpdateCopyTaskIndexWriteToManifest(writeToManifest)(task)
			require.NoError(t, copies.AddTask(ctx, task))
			require.NoError(t, im.CreateIndex(ctx, &model.Index{
				CollectionID: targetCollection, FieldID: fieldID, IndexID: targetIndexID, IndexName: "nested",
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
			}))
			require.NoError(t, im.CreateIndex(ctx, &model.Index{
				CollectionID: targetCollection, FieldID: safeFieldID, IndexID: safeTargetIndexID, IndexName: "unmarked",
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
			}))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: targetSegment, CollectionID: targetCollection, PartitionID: 10, InsertChannel: "ch",
				State: commonpb.SegmentState_Importing, IsImporting: true, StorageVersion: storage.StorageV3, NumOfRows: 2,
			})))

			job := NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.CreatesCollection = true
			job.SourceCollectionId = 1
			job.IdMappings = task.GetIdMappings()
			require.NoError(t, copies.AddJob(ctx, job))

			// Reload the clean Pending task before any request has been assembled.
			m, im, copies = boot()
			task = copies.GetTask(ctx, task.GetTaskId()).(*Task)
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
			var request *datapb.CopySegmentRequest
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().CreateCopySegment(int64(10), mock.Anything, int64(targetCollection), false, taskcommon.Resource{}).
				Run(func(_ int64, req *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) { request = req }).Return(nil).Once()
			task.CreateTaskOnWorker(10, cluster, taskcommon.Resource{})
			require.Nil(t, request)
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
			waitCopySnapshotLoadDone(t, copies.GetJob(ctx, task.GetJobId()))
			task.CreateTaskOnWorker(10, cluster, taskcommon.Resource{})
			require.NotNil(t, request)
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
			indexFiles := request.GetSources()[0].GetIndexFiles()
			require.Len(t, indexFiles, 1, "new dispatch must omit the marked index")
			require.EqualValues(t, safeBuildID, indexFiles[0].GetBuildID())
			target := request.GetTargets()[0]
			require.Equal(t, map[int64]int64{safeBuildID: 1}, target.GetNewBuildIds())
			alloc.AssertNumberOfCalls(t, "AllocID", 1)
			require.Len(t, snapshot.Segments[0].GetIndexFiles(), 2, "the shared snapshot retains source ownership")
			target.TargetIndexes = request.GetTargetIndexes()
			if writeToManifest {
				require.Len(t, target.GetTargetIndexes(), 2)
			}
			copyFiles := func(removeBeforeCopy string) (*datapb.CopySegmentResult, []string, error) {
				copier := restoreLocalIndexCopier{LocalChunkManager: cm, removeBeforeCopy: removeBeforeCopy}
				return importv2.CopySegmentAndIndexFiles(ctx, make(chan struct{}, 2), cm, cfg, cfg, storage.NewObjectStore(copier), "", "",
					request.GetSources()[0], target, nil)
			}
			_, _, err = copyFiles(dataFile)
			require.ErrorContains(t, err, dataFile, "a data file lost after listing must fail the copy")
			require.True(t, m.GetSegment(ctx, targetSegment).GetIsImporting())
			meta.AssertNoBuildIndexEvent(t)

			require.NoError(t, cm.Write(ctx, dataFile, []byte("segment data")))
			result, files, err := copyFiles("")
			require.NoError(t, err, "the legacy index file is deliberately absent")
			require.Contains(t, files, filepath.Join(cm.RootPath(), "insert_log", "100", "10", "2001", "_data", "columns.parquet"))
			require.Len(t, result.GetIndexInfos(), 1)
			copied := result.GetIndexInfos()[target.GetNewBuildIds()[safeBuildID]]
			require.EqualValues(t, safeFieldID, copied.GetFieldId())
			require.Equal(t, []string{"safe.idx"}, copied.GetIndexFilePaths())
			copiedPath := filepath.Join(cm.RootPath(), "index_files", "1", "1", "10", "2001", "safe.idx")
			if writeToManifest {
				copiedPath = filepath.Join(cm.RootPath(), "insert_log", "100", "10", "2001", "_index", "1", "1", "safe.idx")
				require.Equal(t, []int64{copied.GetBuildId()}, result.GetManifestIndexBuildIds())
			} else {
				require.Empty(t, result.GetManifestIndexBuildIds())
			}
			require.Contains(t, files, copiedPath)
			contents, err := cm.Read(ctx, copiedPath)
			require.NoError(t, err)
			require.Equal(t, []byte("unmarked index"), contents)
			resp := &datapb.QueryCopySegmentResponse{
				TaskID:         task.GetTaskId(),
				State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{result},
			}
			require.NoError(t, SyncCopySegmentTask(ctx, task, resp, copies, m, im))
			meta.AssertBuildIndexEvents(t, targetSegment)
			require.True(t, m.GetSegment(ctx, targetSegment).GetIsImporting(), "Copy observes the restore publication fence")

			m, im, copies = boot()
			require.Equal(t, commonpb.IndexState_Finished, im.GetSegmentIndexState(targetCollection, targetSegment, safeTargetIndexID).GetState())
			require.Equal(t, writeToManifest, m.GetSegment(ctx, targetSegment).GetManifestHasIndex())
			require.NoError(t, SyncCopySegmentTask(ctx, copies.GetTask(ctx, task.GetTaskId()), resp, copies, m, im))
			meta.AssertNoBuildIndexEvent(t)
			defer mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(nil).Build().UnPatch()
			checker := &Checker{Ctx: ctx, CopyMeta: copies, Meta: m, CollectionRestorer: &restoreCollectionTarget{}}
			checker.finishJob(copies.GetJob(ctx, job.GetJobId()), 2)
			require.False(t, m.GetSegment(ctx, targetSegment).GetIsImporting())
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, copies.GetJob(ctx, job.GetJobId()).GetState())
			require.True(t, im.IsIndexExist(targetCollection, targetIndexID))
			require.Equal(t, commonpb.IndexState_Unissued, im.GetSegmentIndexState(targetCollection, targetSegment, targetIndexID).GetState())
			require.True(t, im.GetUnIndexedSegmentIDsForIndexTask(targetCollection, []int64{targetSegment}).Contain(targetSegment))
		})
	}
}
