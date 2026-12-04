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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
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
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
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
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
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
	require.ErrorIs(t, checker.registerRestoreSegments(copies.GetJob(ctx, 100)), merr.ErrServiceUnavailable)
	fail.UnPatch()
	require.NotNil(t, m.GetSegment(ctx, 2001))
	require.Nil(t, m.GetSegment(ctx, 2002))
	// Another restart after partial registration reuses both original IDs.
	copies, err = NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
	require.NoError(t, err)
	checker.CopyMeta = copies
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

func (copier restoreLocalIndexCopier) CopyCrossBucket(ctx context.Context, _, source, _, target string) error {
	if source == copier.removeBeforeCopy {
		if err := copier.Remove(ctx, source); err != nil {
			return err
		}
	}
	return copier.Copy(ctx, source, target)
}

func TestRestoreRebuildsLegacyRowDomainIndex(t *testing.T) {
	for _, writeToManifest := range []bool{false, true} {
		t.Run(fmt.Sprintf("manifest=%t", writeToManifest), func(t *testing.T) {
			const targetCollection, targetSegment, fieldID, targetIndexID = 100, 2001, 101, 301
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
			manifest, err := packed.CreateManifestForSegment(base, []string{"101"}, "parquet",
				[]packed.Fragment{{FilePath: dataFile, EndRow: 2}}, cfg)
			require.NoError(t, err)

			schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID: 100, Fields: []*schemapb.FieldSchema{{
					FieldID: fieldID, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32,
				}},
			}}}
			legacy := &indexpb.IndexFilePathInfo{
				FieldID: fieldID, IndexID: 11, BuildID: 51, IndexName: "nested", IndexType: "INVERTED", IndexVersion: 1,
				IndexFilePaths: []string{filepath.Join(cm.RootPath(), "index_files", "51", "1", "2", "1", "legacy.idx")},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.LegacyRowDomainKey, Value: "true"}},
			}
			snapshot := &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1},
				Collection:   &datapb.CollectionDescription{Schema: schema},
				Indexes:      []*indexpb.IndexInfo{{FieldID: fieldID, IndexID: 11, IndexName: "nested"}},
				Segments: []*datapb.SegmentDescription{{
					SegmentId: 1, PartitionId: 2, NumOfRows: 2, StorageVersion: storage.StorageV3, ManifestPath: manifest,
					ManifestHasIndex: proto.Bool(false), IndexFiles: []*indexpb.IndexFilePathInfo{legacy},
				}},
			}
			defer mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).Return(snapshot, nil).Build().UnPatch()
			task := CreateTestCopyTask(targetCollection, targetSegment).(*Task)
			UpdateCopyTaskIndexWriteToManifest(writeToManifest)(task)
			copies, m := NewCopySegmentTaskTestMeta(t, task)
			m.ChunkManager = cm
			m.AddCollection(&meta.CollectionInfo{ID: targetCollection, Schema: schema})
			im, err := index.NewIndexMeta(ctx, m.Catalog, []int64{targetCollection})
			require.NoError(t, err)
			require.NoError(t, im.UseSegmentSummaries(m.MetaStore))
			m.IndexCatalog = im
			require.NoError(t, im.CreateIndex(ctx, &model.Index{
				CollectionID: targetCollection, FieldID: fieldID, IndexID: targetIndexID, IndexName: "nested",
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
			}))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: targetSegment, CollectionID: targetCollection, PartitionID: 10, InsertChannel: "ch",
				State: commonpb.SegmentState_Importing, IsImporting: true, StorageVersion: storage.StorageV3, NumOfRows: 2,
			})))

			task.Meta, task.indexMeta, task.SnapshotMeta = m, im, &restoreSnapshotSource{}
			alloc := meta.NewMockAllocator(t)
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(52), nil).Maybe()
			task.Alloc = alloc
			job := NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.CreatesCollection = true
			job.SourceCollectionId = 1
			job.IdMappings = task.GetIdMappings()
			job.SnapshotCache = &CopySegmentSnapshotCache{}
			require.NoError(t, copies.AddJob(ctx, job))

			request, err := AssembleCopySegmentRequest(task, job)
			require.NoError(t, err)
			require.Empty(t, request.GetSources()[0].GetIndexFiles())
			require.Empty(t, request.GetTargets()[0].GetNewBuildIds())
			require.Len(t, snapshot.Segments[0].GetIndexFiles(), 1, "the shared snapshot retains source ownership")
			target := request.GetTargets()[0]
			target.TargetIndexes = request.GetTargetIndexes()
			if writeToManifest {
				require.Len(t, target.GetTargetIndexes(), 1)
				require.EqualValues(t, targetIndexID, target.GetTargetIndexes()[0].GetIndexId())
			}
			copyFiles := func(removeBeforeCopy string) (*datapb.CopySegmentResult, []string, error) {
				copier := restoreLocalIndexCopier{LocalChunkManager: cm, removeBeforeCopy: removeBeforeCopy}
				return importv2.CopySegmentAndIndexFiles(ctx, cm, cfg, cfg, copier, "", "",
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
			require.Empty(t, result.GetIndexInfos())
			require.Empty(t, result.GetManifestIndexBuildIds())
			resp := &datapb.QueryCopySegmentResponse{
				TaskID:         task.GetTaskId(),
				State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
				SegmentResults: []*datapb.CopySegmentResult{result},
			}
			require.NoError(t, SyncCopySegmentTask(ctx, task, resp, copies, m, im))
			meta.AssertBuildIndexEvents(t, targetSegment)
			require.True(t, m.GetSegment(ctx, targetSegment).GetIsImporting(), "Copy observes the restore publication fence")

			reloaded, err := index.NewIndexMeta(ctx, m.Catalog, []int64{targetCollection})
			require.NoError(t, err)
			require.NoError(t, reloaded.UseSegmentSummaries(m.MetaStore))
			require.True(t, reloaded.IsIndexExist(targetCollection, targetIndexID))
			require.True(t, reloaded.GetUnIndexedSegmentIDsForIndexTask(targetCollection, []int64{targetSegment}).Contain(targetSegment))
			require.Empty(t, m.GetSegment(ctx, targetSegment).GetIndexSummaries())
			require.False(t, m.GetSegment(ctx, targetSegment).GetManifestHasIndex())
			copies, err = NewCopySegmentMeta(ctx, m.Catalog, m, reloaded, nil, nil)
			require.NoError(t, err)
			require.NoError(t, SyncCopySegmentTask(ctx, copies.GetTask(ctx, task.GetTaskId()), resp, copies, m, reloaded))
			meta.AssertNoBuildIndexEvent(t)
			defer mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(nil).Build().UnPatch()
			checker := &Checker{Ctx: ctx, CopyMeta: copies, Meta: m, CollectionRestorer: &restoreCollectionTarget{}}
			checker.finishJob(job, 2)
			require.False(t, m.GetSegment(ctx, targetSegment).GetIsImporting())
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, copies.GetJob(ctx, job.GetJobId()).GetState())
		})
	}
}

func TestRecoveredRestoreChecksNestedIndexBeforePublishing(t *testing.T) {
	const (
		collectionID    = 100
		ordinaryFieldID = 101
		nestedFieldID   = 102
		vectorFieldID   = 103
	)
	for _, tc := range []struct {
		name           string
		secondFieldID  int64
		pinnedMaster   bool
		fileless       bool
		dataOnly       bool
		noTargetSchema bool
		external       bool
		installed      bool
		wantFailure    bool
	}{
		{name: "unverifiable second target", secondFieldID: nestedFieldID, wantFailure: true},
		{name: "external legacy result", secondFieldID: nestedFieldID, external: true, wantFailure: true},
		{name: "pinned master reserved V0", secondFieldID: nestedFieldID, pinnedMaster: true, wantFailure: true},
		{name: "ordinary array", secondFieldID: ordinaryFieldID},
		{name: "nested vector", secondFieldID: vectorFieldID},
		{name: "missing target schema", secondFieldID: nestedFieldID, noTargetSchema: true, wantFailure: true},
		{name: "missing field ID", wantFailure: true},
		{name: "unknown field ID", secondFieldID: 999, wantFailure: true},
		{name: "fileless with no target schema", secondFieldID: nestedFieldID, fileless: true, noTargetSchema: true},
		{name: "data only with no target schema", dataOnly: true, noTargetSchema: true},
		{name: "already installed nested index target", secondFieldID: nestedFieldID, installed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			index.SetMigrationTestParam(t, &paramtable.Get().DataCoordCfg.SegmentChangeEnabled, "false")
			meta.DrainBuildIndexChForTest()
			t.Cleanup(func() { meta.DrainBuildIndexChForTest(); meta.DrainStatsBuildChForTest() })
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: cm.RootPath()}
			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{FieldID: ordinaryFieldID, Name: "values", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32}},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{
					FieldID: 104, Fields: []*schemapb.FieldSchema{
						{FieldID: nestedFieldID, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
						{FieldID: vectorFieldID, Name: "items[vector]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector},
					},
				}},
			}
			task := CreateTestCopyTask(collectionID, 2001).(*Task)
			task.Task.Load().NodeId = 7
			task.Task.Load().IdMappings = append(task.GetIdMappings(), &datapb.CopySegmentIDMapping{SourceSegmentId: 2, TargetSegmentId: 2002, PartitionId: 10})
			if tc.pinnedMaster {
				UpdateCopyTaskIndexWriteToManifest(false)(task)
			}
			copies, m := NewCopySegmentTaskTestMeta(t, task)
			m.ChunkManager = cm
			if !tc.noTargetSchema {
				m.AddCollection(&meta.CollectionInfo{ID: collectionID, Schema: schema})
			}
			im, err := index.NewIndexMeta(ctx, m.Catalog, []int64{collectionID})
			require.NoError(t, err)
			m.IndexCatalog = im
			job := NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.SourceCollectionId, job.SnapshotName = 1, "source"
			job.PinId = 3
			if tc.external {
				job.PinId = 0
				job.External = true
				job.SnapshotS3Location = "s3://bucket/export/source"
			}
			job.IdMappings = task.GetIdMappings()
			job.CreatesCollection = true
			require.NoError(t, copies.AddJob(ctx, job))

			// A named lookup can return matching, unmarked descriptors even
			// though the old worker response cannot establish its row domain.
			snapshot := &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{Id: 4, CollectionId: 1, Name: "source"},
				Collection:   &datapb.CollectionDescription{Schema: schema},
			}
			resp := &datapb.QueryCopySegmentResponse{TaskID: task.GetTaskId(), State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted}
			for i, mapping := range task.GetIdMappings() {
				sourceID, targetID := mapping.GetSourceSegmentId(), mapping.GetTargetSegmentId()
				segment := NewTestCopySegment(targetID)
				segment.StorageVersion, segment.IsImporting = storage.StorageV2, true
				require.NoError(t, m.AddSegment(ctx, segment))

				if tc.dataOnly {
					resp.SegmentResults = append(resp.SegmentResults, &datapb.CopySegmentResult{SegmentId: targetID, Binlogs: MakeTestCopySegmentBinlogs()})
					continue
				}
				fieldID := int64(ordinaryFieldID)
				if i == 1 {
					fieldID = tc.secondFieldID
				}
				indexName := fmt.Sprintf("idx_%d", sourceID)
				indexType := "INVERTED"
				if fieldID == vectorFieldID {
					indexType = "HNSW"
				}
				require.NoError(t, im.CreateIndex(ctx, &model.Index{
					CollectionID: collectionID, FieldID: fieldID, IndexID: sourceID + 300, IndexName: indexName,
				}))
				artifact := filepath.Join(cm.RootPath(), fmt.Sprintf("index_files/%d/1/2/%d/index", sourceID+50, sourceID))
				desc := &indexpb.IndexFilePathInfo{
					FieldID: fieldID, IndexID: sourceID + 10, BuildID: sourceID + 50, IndexName: indexName, IndexType: indexType, IndexVersion: 1,
				}
				if tc.pinnedMaster && i == 1 {
					desc.IndexParams = []*commonpb.KeyValuePair{{Key: common.LegacyRowDomainKey, Value: "true"}}
				}
				if !tc.fileless {
					require.NoError(t, cm.Write(ctx, artifact, []byte("index bytes")))
					desc.IndexFilePaths = []string{artifact}
				}
				snapshot.Segments = append(snapshot.Segments, &datapb.SegmentDescription{SegmentId: sourceID, PartitionId: 2, StorageVersion: storage.StorageV2, IndexFiles: []*indexpb.IndexFilePathInfo{desc}})
				result, files, err := importv2.CopySegmentAndIndexFiles(ctx, cm, cfg, cfg, restoreLocalIndexCopier{LocalChunkManager: cm}, "", "",
					&datapb.CopySegmentSource{CollectionId: 1, PartitionId: 2, SegmentId: sourceID, StorageVersion: storage.StorageV2, IndexFiles: []*indexpb.IndexFilePathInfo{desc}},
					&datapb.CopySegmentTarget{CollectionId: collectionID, PartitionId: 10, SegmentId: targetID, TargetRootPath: cm.RootPath(), NewBuildIds: map[int64]int64{desc.GetBuildID(): sourceID + 60}}, nil)
				require.NoError(t, err)
				require.Len(t, files, len(desc.GetIndexFilePaths()))
				require.Equal(t, desc.GetIndexID(), result.GetIndexInfos()[sourceID+60].GetIndexId())
				require.Equal(t, desc.GetFieldID(), result.GetIndexInfos()[sourceID+60].GetFieldId())
				resp.SegmentResults = append(resp.SegmentResults, result)
				if tc.pinnedMaster {
					prefix := metautil.NewIndexPathBuilder(cm.RootPath(), desc.GetIndexStorePathVersion(), collectionID, 10, targetID, sourceID+60, 1).BuildPrefix()
					require.FileExists(t, filepath.Join(prefix, "index"))
					appendCopyTaskCleanupPrefixes([]string{prefix + "/"})(task)
				}
			}
			storedTask := proto.CloneOf(task.Task.Load())
			require.NoError(t, m.Catalog.SaveCopySegmentTask(ctx, storedTask))
			reads, unpins := 0, 0
			defer mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).To(func(_ *restoreSnapshotSource, _ context.Context, collectionID int64, name string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
				require.EqualValues(t, 1, collectionID)
				require.Equal(t, "source", name)
				require.True(t, includeSegments)
				reads++
				return snapshot, nil
			}).Build().UnPatch()
			defer mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).To(func(_ *restoreSnapshotSource, _ context.Context, _ storage.ChunkManager, _ string, _ bool) (*snapshotstorage.SnapshotData, error) {
				reads++
				return snapshot, nil
			}).Build().UnPatch()
			defer mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).To(func(_ *restoreSnapshotSource, _ context.Context, pinID int64) (int64, string, int, error) {
				require.EqualValues(t, 3, pinID)
				unpins++
				return 1, "source", 0, nil
			}).Build().UnPatch()
			source := &restoreSnapshotSource{}
			copies, err = NewCopySegmentMeta(ctx, m.Catalog, m, im, source, nil)
			require.NoError(t, err)
			task = copies.GetTask(ctx, task.GetTaskId()).(*Task)
			if tc.pinnedMaster {
				require.Len(t, task.GetCleanupPrefixes(), 2)
				require.NoError(t, validateV0CopyDestinations(task, resp.GetSegmentResults(), m))
			} else {
				require.Empty(t, task.GetCleanupPrefixes())
			}
			placement, known := task.GetIndexWriteToManifest()
			require.Equal(t, tc.pinnedMaster, known)
			require.False(t, placement)
			if tc.installed {
				require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(2002, commonpb.SegmentState_Flushed)))
			}
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCopySegment(int64(7), &datapb.QueryCopySegmentRequest{TaskID: task.GetTaskId()}).Return(resp, nil)
			task.QueryTaskOnWorker(cluster)
			if tc.wantFailure {
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState(), "source lookups during admission: %d", reads)
				require.Contains(t, task.GetReason(), "rerun the restore as a new job")
				require.True(t, task.GetCleanupRequired())
				require.Equal(t, storedTask.GetCleanupPrefixes(), task.GetCleanupPrefixes(), "rejection must preserve cleanup ownership")
				if tc.external {
					require.Zero(t, unpins)
				} else {
					require.Equal(t, 1, unpins)
				}
				for i, result := range resp.GetSegmentResults() {
					require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, result.GetSegmentId()).GetState())
					require.False(t, im.HasBuildInfo(int64(i+61)))
				}
				meta.AssertNoBuildIndexEvent(t)

				// The job state API exposes the persisted job state and reason.
				copies, err = NewCopySegmentMeta(ctx, m.Catalog, m, im, source, nil)
				require.NoError(t, err)
				failedJob := copies.GetJob(ctx, job.GetJobId())
				require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, failedJob.GetState())
				require.Contains(t, failedJob.GetReason(), "rerun the restore as a new job")
				if !tc.noTargetSchema {
					require.Contains(t, failedJob.GetReason(), "target segment 2002")
				}
				inspector := &Inspector{Ctx: ctx, CopyMeta: copies, Meta: m}
				failedTask := copies.GetTask(ctx, task.GetTaskId())
				require.True(t, failedTask.GetCleanupRequired())
				inspector.ProcessFailed(failedTask)
				for _, result := range resp.GetSegmentResults() {
					require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, result.GetSegmentId()).GetState())
				}
				require.Zero(t, reads)
				return
			}
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
			require.False(t, task.GetCleanupRequired())
			require.Zero(t, unpins)
			for i, result := range resp.GetSegmentResults() {
				require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, result.GetSegmentId()).GetState())
				if tc.dataOnly || (tc.installed && i == 1) {
					require.False(t, im.HasBuildInfo(int64(i+61)))
					continue
				}
				record, ok := im.GetIndexJob(int64(i + 61))
				require.True(t, ok)
				require.EqualValues(t, i+301, record.IndexID)
				require.False(t, record.LegacyRowDomain)
			}
			require.Zero(t, reads)
			// Model loss of only the task completion record. The durable
			// Flushed targets keep their existing replay semantics.
			require.NoError(t, m.Catalog.SaveCopySegmentTask(ctx, storedTask))
			copies, err = NewCopySegmentMeta(ctx, m.Catalog, m, im, source, nil)
			require.NoError(t, err)
			task = copies.GetTask(ctx, task.GetTaskId()).(*Task)
			task.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
			require.Zero(t, reads)
		})
	}
}
