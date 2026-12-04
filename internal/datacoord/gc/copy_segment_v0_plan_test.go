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
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type v0CopySnapshotSource struct {
	copysegment.SnapshotSource
	data  *snapshotstorage.SnapshotData
	reads int
}

func (s *v0CopySnapshotSource) ReadSnapshotData(context.Context, int64, string, bool) (*snapshotstorage.SnapshotData, error) {
	s.reads++
	return s.data, nil
}

func TestV0CopyValidatesBatchBeforePublication(t *testing.T) {
	for _, name := range []string{"planned", "zero artifact", "adjacent build", "wrong target", "wrong version", "escaping file key"} {
		t.Run(name, func(t *testing.T) {
			f := newV0CopyPlanFixture(t, name == "zero artifact")
			task := f.createPending(100, 1001, 2001)
			f.dispatch(task)
			f.query(task, func(results []*datapb.CopySegmentResult) {
				require.EqualValues(t, 51, results[0].GetIndexInfos()[51].GetBuildId())
				last := results[1].GetIndexInfos()[52]
				require.NotNil(t, last)
				switch name {
				case "adjacent build":
					delete(results[1].GetIndexInfos(), 52)
					last.BuildId = 520
					results[1].GetIndexInfos()[520] = last
				case "wrong target":
					// This build is in the durable plan, for the first segment only.
					results[1].IndexInfos = results[0].GetIndexInfos()
				case "wrong version":
					last.Version++
				case "escaping file key":
					last.IndexFilePaths = []string{"../unplanned"}
				}
			})
			switch name {
			case "planned", "zero artifact":
				f.assertPublished(task, 51, name == "zero artifact")
			case "escaping file key":
				f.assertRejected(task, "outside")
			default:
				f.assertRejected(task, "unplanned V0 index destination")
			}
		})
	}
}

func TestV0CopyRejectsStaleWorkerResultAfterPendingRecovery(t *testing.T) {
	f := newV0CopyPlanFixture(t, false)
	pending := f.createPending(100, 1001, 2001)
	// v3.0.7 sent the RPC before saving the InProgress assignment. Model
	// the crash in that window by letting the worker finish the old request
	// while the durable coordinator record is still Pending and planless.
	oldReq, err := copysegment.AssembleCopySegmentRequest(pending, f.copies.GetJob(f.ctx, pending.GetJobId()))
	require.NoError(t, err)
	f.acceptOnWorker(oldReq)
	f.copies = f.recover()
	recovered := f.copies.GetTask(f.ctx, pending.GetTaskId()).(*copysegment.Task)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, recovered.GetState())
	require.Empty(t, recovered.GetCleanupPrefixes())

	f.dispatch(recovered)
	require.Contains(t, recovered.GetCleanupPrefixes(), path.Join(f.root, "index_files/54/1/11/2002")+"/")
	staleFile := path.Join(f.root, "index_files/52/1/11/2002/artifact")
	require.FileExists(t, staleFile)
	collector := NewGarbageCollector(f.mt, nil, GcOption{Cli: f.cm, IndexMeta: f.indexMeta, CopyMeta: f.copies})
	t.Cleanup(collector.Close)
	collector.RecycleUnusedIndexFilesV0(f.ctx)
	require.NoFileExists(t, staleFile)

	f.query(recovered, func(results []*datapb.CopySegmentResult) {
		require.EqualValues(t, 51, results[0].GetIndexInfos()[51].GetBuildId())
		require.EqualValues(t, 52, results[1].GetIndexInfos()[52].GetBuildId())
	})
	f.assertRejected(recovered, "unplanned V0 index destination")

	// A new job and task get fresh target and build IDs. The same worker can
	// execute the new request and GC must retain the newly published files.
	fresh := f.createPending(101, 1002, 2003)
	f.dispatch(fresh)
	f.query(fresh, nil)
	collector.RecycleUnusedIndexFilesV0(f.ctx)
	f.assertPublished(fresh, 55, false)
	checker := copysegment.NewCopySegmentChecker(f.ctx, f.mt, nil, f.alloc, f.copies)
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	t.Cleanup(func() {
		checker.Close()
		<-checkerDone
	})
	require.Eventually(t, func() bool {
		return f.copies.GetJob(f.ctx, fresh.GetJobId()).GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, f.recover().GetJob(f.ctx, fresh.GetJobId()).GetState())
}

func TestRestoreNestedScalarDispatchIdentity(t *testing.T) {
	for _, name := range []string{
		"stale V1 after Pending recovery", "stale V1 after Create reply loss", "matching V0", "matching V1", "lost proof after restart",
		"wrong target", "wrong field", "wrong source index", "wrong index name", "wrong index version",
	} {
		t.Run(name, func(t *testing.T) {
			const nestedFieldID = 101
			f := newV0CopyPlanFixture(t, false)
			index.SetMigrationTestParam(t, &Params.DataCoordCfg.WriteSegmentIndexToManifest, "false")
			f.mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Array}},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 103, Fields: []*schemapb.FieldSchema{
					{FieldID: nestedFieldID, DataType: schemapb.DataType_Array},
					{FieldID: 102, DataType: schemapb.DataType_Array},
				}}},
			}})
			require.NoError(t, f.indexMeta.CreateIndex(f.ctx, &model.Index{
				CollectionID: 100, FieldID: nestedFieldID, IndexID: 5, IndexName: "nested",
			}))
			lastSource := f.source.data.Segments[1]
			nested := lastSource.IndexFiles[0]
			nested.FieldID, nested.IndexID, nested.IndexName = nestedFieldID, 14, "nested"
			if name != "matching V0" {
				for _, source := range f.source.data.Segments {
					info := source.IndexFiles[0]
					info.IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED
					builder := metautil.NewIndexPathBuilder(f.root, info.GetIndexStorePathVersion(),
						2, source.GetPartitionId(), source.GetSegmentId(), info.GetBuildID(), info.GetIndexVersion())
					indexPath := builder.BuildFilePath("artifact")
					require.NoError(t, f.cm.Write(f.ctx, indexPath, []byte("copied index bytes")))
					info.IndexFilePaths = []string{indexPath}
				}
			}
			marked := &commonpb.KeyValuePair{Key: common.LegacyRowDomainKey, Value: "true"}
			task := f.createPending(100, 1001, 2001)
			switch name {
			case "stale V1 after Pending recovery":
				// Model the v3.0.7 ordering and unfiltered request. Leave the
				// durable task Pending while its worker finishes the old copy.
				old, err := copysegment.AssembleCopySegmentRequest(task, f.copies.GetJob(f.ctx, task.GetJobId()))
				require.NoError(t, err)
				old = proto.CloneOf(old)
				old.Sources[1].IndexFiles[0].IndexParams = []*commonpb.KeyValuePair{marked}
				f.acceptOnWorker(old)
				nested.IndexParams = []*commonpb.KeyValuePair{marked}
				f.copies = f.recover()
				task = f.copies.GetTask(f.ctx, task.GetTaskId()).(*copysegment.Task)
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
				require.Empty(t, task.GetCleanupPrefixes())
			case "stale V1 after Create reply loss":
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().CreateCopySegment(int64(7), mock.Anything, int64(100), false, taskcommon.Resource{}).
					RunAndReturn(func(_ int64, req *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) error {
						f.acceptOnWorker(req)
						return context.DeadlineExceeded
					}).Once()
				task.CreateTaskOnWorker(7, cluster, taskcommon.Resource{})
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
				require.Contains(t, task.GetCleanupPrefixes(), path.Join(f.root, "index_v1/100/11/2002/52/1")+"/")
			default:
				excluded := proto.CloneOf(nested)
				excluded.BuildID = 12
				excluded.IndexParams = []*commonpb.KeyValuePair{marked}
				lastSource.IndexFiles = append(lastSource.IndexFiles, excluded)
			}

			f.dispatchRequest(task, func(req *datapb.CopySegmentRequest) {
				if name == "stale V1 after Pending recovery" {
					require.Empty(t, req.Sources[1].GetIndexFiles())
					require.Empty(t, req.Targets[1].GetNewBuildIds())
					return
				}
				require.Len(t, req.Sources[1].GetIndexFiles(), 1)
				require.NotContains(t, req.Targets[1].GetNewBuildIds(), int64(12))
				if name == "stale V1 after Create reply loss" {
					require.EqualValues(t, 54, req.Targets[1].GetNewBuildIds()[11])
				}
			})
			placement, known := task.GetIndexWriteToManifest()
			require.True(t, known)
			require.False(t, placement)
			dispatched := proto.CloneOf(task.Task.Load())
			if name == "lost proof after restart" {
				f.copies = f.recover()
				task = f.copies.GetTask(f.ctx, task.GetTaskId()).(*copysegment.Task)
				require.Equal(t, dispatched.GetCleanupPrefixes(), task.GetCleanupPrefixes())
			}
			reads := f.source.reads
			f.query(task, func(results []*datapb.CopySegmentResult) {
				last := results[1].GetIndexInfos()[52]
				require.NotNil(t, last)
				require.EqualValues(t, nestedFieldID, last.GetFieldId())
				switch name {
				case "wrong target":
					results[0].IndexInfos = results[1].GetIndexInfos()
					results[1].IndexInfos = nil
				case "wrong field":
					last.FieldId = 102
				case "wrong source index":
					last.IndexId++
				case "wrong index name":
					last.IndexName = "scalar"
				case "wrong index version":
					last.Version++
				}
			})
			require.Equal(t, reads, f.source.reads, "completion must perform zero source snapshot lookups")
			if name == "matching V0" || name == "matching V1" {
				f.assertPublished(task, 51, false)
				// Lose only the task completion save. Flushed targets own
				// their files and replay without the process-local proof.
				require.NoError(t, f.mt.Catalog.SaveCopySegmentTask(f.ctx, dispatched))
				f.copies = f.recover()
				task = f.copies.GetTask(f.ctx, task.GetTaskId()).(*copysegment.Task)
				f.query(task, nil)
				f.assertPublished(task, 51, false)
				require.Equal(t, reads, f.source.reads)
				return
			}
			f.assertRejected(task, "rerun the restore as a new job")
			require.Equal(t, dispatched.GetCleanupPrefixes(), task.GetCleanupPrefixes())
		})
	}
}

type v0CopyPlanFixture struct {
	t         *testing.T
	ctx       context.Context
	root      string
	cm        storage.ChunkManager
	mt        *meta.Meta
	indexMeta *index.IndexMeta
	copies    copysegment.CopySegmentMeta
	worker    importv2.TaskManager
	source    *v0CopySnapshotSource
	alloc     allocator.Allocator
}

func newV0CopyPlanFixture(t *testing.T, emptyLast bool) *v0CopyPlanFixture {
	t.Helper()
	root := t.TempDir()
	for item, value := range map[*paramtable.ParamItem]string{
		&Params.CommonCfg.StorageType:                 "local",
		&Params.LocalStorageCfg.Path:                  root,
		&Params.DataCoordCfg.SegmentChangeEnabled:     "false",
		&Params.DataCoordCfg.CopySegmentCheckInterval: "1",
	} {
		previous := item.GetValue()
		require.NoError(t, Params.Save(item.Key, value))
		t.Cleanup(func() { require.NoError(t, Params.Save(item.Key, previous)) })
	}
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Array}},
	}})
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt.ChunkManager = cm
	ctx := t.Context()
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{CollectionID: 100, IndexID: 4, FieldID: 100, IndexName: "scalar"}))
	data := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 2}}
	for i := int64(0); i < 2; i++ {
		insert := path.Join(root, fmt.Sprintf("insert_log/2/3/%d/100/1", 20+i))
		require.NoError(t, cm.Write(ctx, insert, []byte("copied insert bytes")))
		info := &indexpb.IndexFilePathInfo{BuildID: 10 + i, IndexVersion: 1, IndexName: "scalar", FieldID: 100}
		if !emptyLast || i == 0 {
			artifact := path.Join(root, fmt.Sprintf("index_files/%d/1/3/%d/artifact", 10+i, 20+i))
			require.NoError(t, cm.Write(ctx, artifact, []byte("copied index bytes")))
			info.IndexFilePaths = []string{artifact}
			require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
				CollectionID: 2, PartitionID: 3, SegmentID: 20 + i, IndexID: 4, BuildID: 10 + i,
				IndexVersion: 1, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"artifact"},
			}))
		}
		data.Segments = append(data.Segments, &datapb.SegmentDescription{
			SegmentId: 20 + i, PartitionId: 3, StorageVersion: storage.StorageV2,
			IndexFiles: []*indexpb.IndexFilePathInfo{info},
			Binlogs:    []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: insert, EntriesNum: 1}}}},
		})
	}
	alloc := allocator.NewMockAllocator(t)
	next := int64(51)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		id := next
		next++
		return id, nil
	})
	f := &v0CopyPlanFixture{
		t: t, ctx: ctx, root: root, cm: cm, mt: mt, indexMeta: dm.IndexMeta,
		source: &v0CopySnapshotSource{data: data}, alloc: alloc, worker: importv2.NewTaskManager(),
	}
	f.copies = f.recover()
	return f
}

func (f *v0CopyPlanFixture) recover() copysegment.CopySegmentMeta {
	f.t.Helper()
	copies, err := copysegment.NewCopySegmentMeta(f.ctx, f.mt.Catalog, f.mt, f.indexMeta, f.source, f.alloc)
	require.NoError(f.t, err)
	return copies
}

func (f *v0CopyPlanFixture) createPending(jobID, taskID, firstSegment int64) *copysegment.Task {
	f.t.Helper()
	mappings := make([]*datapb.CopySegmentIDMapping, 0, 2)
	for i := int64(0); i < 2; i++ {
		segment := copysegment.NewTestCopySegment(firstSegment + i)
		segment.PartitionID = 10 + i
		segment.StorageVersion = storage.StorageV2
		segment.IsImporting = true
		require.NoError(f.t, f.mt.AddSegment(f.ctx, segment))
		mappings = append(mappings, &datapb.CopySegmentIDMapping{SourceSegmentId: 20 + i, TargetSegmentId: segment.GetID(), PartitionId: segment.GetPartitionID()})
	}
	require.NoError(f.t, f.mt.Catalog.SaveCopySegmentJob(f.ctx, &datapb.CopySegmentJob{
		JobId: jobID, CollectionId: 100, SourceCollectionId: 2, TotalSegments: 2, IdMappings: mappings,
		State: datapb.CopySegmentJobState_CopySegmentJobExecuting, StartTs: uint64(time.Now().UnixNano()),
	}))
	require.NoError(f.t, f.mt.Catalog.SaveCopySegmentTask(f.ctx, &datapb.CopySegmentTask{
		TaskId: taskID, JobId: jobID, CollectionId: 100, NodeId: meta.NullNodeID, IdMappings: mappings,
		State: datapb.CopySegmentTaskState_CopySegmentTaskPending,
	}))
	f.copies = f.recover()
	return f.copies.GetTask(f.ctx, taskID).(*copysegment.Task)
}

func (f *v0CopyPlanFixture) acceptOnWorker(req *datapb.CopySegmentRequest) {
	f.t.Helper()
	cfg := req.GetStorageConfig()
	task := importv2.NewCopySegmentTask(f.ctx, req, f.worker, f.cm, f.cm, cfg, localCopyObjects{f.cm}, "", "", taskcommon.Resource{})
	f.worker.Add(task)
	if f.worker.Get(task.GetTaskID()) == task {
		for _, future := range task.Execute() {
			require.NoError(f.t, future.Err())
		}
		require.Equal(f.t, datapb.ImportTaskStateV2_InProgress, f.worker.Get(task.GetTaskID()).GetState())
		f.worker.Update(task.GetTaskID(), importv2.UpdateState(datapb.ImportTaskStateV2_Completed))
	}
}

func (f *v0CopyPlanFixture) dispatch(task *copysegment.Task) {
	f.t.Helper()
	f.dispatchRequest(task, nil)
}

func (f *v0CopyPlanFixture) dispatchRequest(task *copysegment.Task, check func(*datapb.CopySegmentRequest)) {
	f.t.Helper()
	cluster := session.NewMockCluster(f.t)
	cluster.EXPECT().CreateCopySegment(int64(7), mock.Anything, int64(100), false, taskcommon.Resource{}).
		RunAndReturn(func(_ int64, req *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) error {
			if check != nil {
				check(req)
			}
			f.acceptOnWorker(req)
			return nil
		}).Once()
	task.CreateTaskOnWorker(7, cluster, taskcommon.Resource{})
	require.Equal(f.t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
}

func (f *v0CopyPlanFixture) query(task *copysegment.Task, alter func([]*datapb.CopySegmentResult)) {
	f.t.Helper()
	worker := f.worker.Get(task.GetTaskID()).(*importv2.CopySegmentTask)
	require.Equal(f.t, datapb.ImportTaskStateV2_Completed, worker.GetState())
	workerResults := worker.GetSegmentResults()
	var results []*datapb.CopySegmentResult
	// Put the valid target first so any per-target validation in the install
	// loop would publish it before seeing an invalid last target.
	for _, mapping := range task.GetIdMappings() {
		results = append(results, proto.Clone(workerResults[mapping.GetTargetSegmentId()]).(*datapb.CopySegmentResult))
	}
	if alter != nil {
		alter(results)
	}
	cluster := session.NewMockCluster(f.t)
	cluster.EXPECT().QueryCopySegment(int64(7), &datapb.QueryCopySegmentRequest{TaskID: task.GetTaskId()}).
		Return(&datapb.QueryCopySegmentResponse{
			TaskID: task.GetTaskId(), State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, SegmentResults: results,
		}, nil).Once()
	task.QueryTaskOnWorker(cluster)
}

func (f *v0CopyPlanFixture) assertRejected(task *copysegment.Task, reason string) {
	f.t.Helper()
	reloaded := f.recover()
	rejected := reloaded.GetTask(f.ctx, task.GetTaskId())
	require.Equal(f.t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, rejected.GetState())
	require.Contains(f.t, rejected.GetReason(), reason)
	require.True(f.t, rejected.GetCleanupRequired())
	job := reloaded.GetJob(f.ctx, task.GetJobId())
	require.Equal(f.t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
	require.Contains(f.t, job.GetReason(), reason)
	rows, err := f.mt.Catalog.ListSegmentIndexes(f.ctx, 100)
	require.NoError(f.t, err)
	require.Empty(f.t, rows)
	segments, err := f.mt.Catalog.ListSegments(f.ctx, 100)
	require.NoError(f.t, err)
	require.Len(f.t, segments, 2)
	for _, segment := range segments {
		require.Equal(f.t, commonpb.SegmentState_Importing, segment.GetState())
		require.True(f.t, segment.GetIsImporting())
		require.Empty(f.t, segment.GetBinlogs())
	}
}

func (f *v0CopyPlanFixture) assertPublished(task *copysegment.Task, firstBuild int64, emptyLast bool) {
	f.t.Helper()
	reloaded := f.recover().GetTask(f.ctx, task.GetTaskId())
	require.Equal(f.t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, reloaded.GetState())
	require.False(f.t, reloaded.GetCleanupRequired())
	rows, err := f.mt.Catalog.ListSegmentIndexes(f.ctx, 100)
	require.NoError(f.t, err)
	require.Len(f.t, rows, 2)
	for _, row := range rows {
		segment := f.mt.GetSegment(f.ctx, row.SegmentID)
		require.Equal(f.t, commonpb.SegmentState_Flushed, segment.GetState())
		require.Equal(f.t, commonpb.IndexState_Finished, row.IndexState)
		require.Equal(f.t, firstBuild+segment.GetID()-task.GetIdMappings()[0].GetTargetSegmentId(), row.BuildID)
		files, err := meta.SegmentIndexFilePaths(f.root, row, segment.SegmentInfo)
		require.NoError(f.t, err)
		if emptyLast && row.BuildID == firstBuild+1 {
			require.Empty(f.t, files)
			continue
		}
		require.Len(f.t, files, 1)
		bytes, err := f.cm.Read(f.ctx, files[0])
		require.NoError(f.t, err)
		require.Equal(f.t, []byte("copied index bytes"), bytes)
	}
}
