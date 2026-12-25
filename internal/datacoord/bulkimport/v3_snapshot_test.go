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

package bulkimport

import (
	"context"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore"
	metamocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newSnapshotV3TestJob(jobID int64, mapped bool) *Job {
	opts := append(SnapshotImportTestOptions(),
		&commonpb.KeyValuePair{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/root/snapshots/1/metadata/2.json"},
		&commonpb.KeyValuePair{Key: importutilv2.SnapshotLayout, Value: "referenced"},
	)
	partitions := []int64{10}
	if mapped {
		opts = append(opts, &commonpb.KeyValuePair{Key: importutilv2.PartitionMapping, Value: `{"p1":"dst1","p2":"dst2"}`})
		partitions = []int64{100, 200}
	}
	return NewJob(&datapb.ImportJob{
		JobID:          jobID,
		CollectionID:   1,
		PartitionIDs:   partitions,
		Vchannels:      []string{"vch0", "vch1"},
		ReadyVchannels: []string{"vch0", "vch1"},
		Schema:         SnapshotImportTestSchema(),
		State:          internalpb.ImportJobState_Pending,
		Version:        internalpb.ImportVersion_ImportVersionV3,
		Options:        opts,
		Files: []*internalpb.ImportFile{{
			SnapshotSource: &internalpb.SnapshotImportSource{Version: importutilv2.SnapshotPreparationVersion},
		}},
		CreateTime: time.Now().Format(time.RFC3339),
	})
}

func writeTestSnapshotPlan(t *testing.T, cm storage.ChunkManager, jobID, taskID, runID int64, plan *importv3pb.SnapshotImportPlan) string {
	t.Helper()
	relPath := metautil.BuildImportSnapshotPlanPath(jobID, taskID, runID)
	payload, err := proto.Marshal(plan)
	require.NoError(t, err)
	require.NoError(t, cm.Write(context.Background(), path.Join(cm.RootPath(), relPath), payload))
	return relPath
}

func newSnapshotV3TestImportMeta(t *testing.T, jobs ...*datapb.ImportJob) ImportMeta {
	t.Helper()
	catalog := metamocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(jobs), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(metamocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()
	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	require.NoError(t, err)
	return im
}

func TestV3SnapshotLifecycleAndRestartRecovery(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt := &meta.Meta{ChunkManager: cm}

	job := newSnapshotV3TestJob(100, true)
	im := newSnapshotV3TestImportMeta(t, job.ImportJob)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(500), nil).Once()
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 600, 600 + n, nil
	}).Once()

	checker := &importCheckerV3{
		ctx:        ctx,
		meta:       mt,
		alloc:      alloc,
		importMeta: im,
	}

	// Stage 0: Pending creates a single snapshot PreImportTaskV3 with RunId=1.
	jc := newImportV3JobContext(checker, im.GetJob(ctx, job.GetJobID()))
	require.NoError(t, pendingHandler{}.Handle(jc))
	require.Equal(t, internalpb.ImportJobState_PreImporting, im.GetJob(ctx, job.GetJobID()).GetState())

	preTasks := im.GetTaskByJob(ctx, job.GetJobID(), WithType(PreImportTaskV3Type))
	require.Len(t, preTasks, 1)
	pt := preTasks[0].(*preImportV3Task)
	require.Equal(t, int64(1), pt.GetRunID())
	require.Equal(t, taskresource.PreImportV3Snapshot(), pt.GetTaskResource())
	require.Equal(t, float32(1), getPendingProgress(ctx, im.GetJob(ctx, job.GetJobID()), im))

	req, err := AssemblePreImportV3Request(pt, im.GetJob(ctx, job.GetJobID()))
	require.NoError(t, err)
	require.Equal(t, int64(1), req.GetRunId())
	require.True(t, importutilv2.IsSnapshotPreparation(req.GetImportFiles()))

	// Simulate transient retry on QueryTaskOnWorker: bumps RunId to 2 and drops old node.
	cluster := session.NewMockCluster(t)
	require.NoError(t, im.UpdateTask(ctx, pt.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress), UpdateNodeID(7)))
	pt = im.GetTask(ctx, pt.GetTaskID()).(*preImportV3Task)
	cluster.EXPECT().QueryPreImportV3(int64(7), mock.Anything).Return(&datapb.QueryPreImportV3Response{
		State: datapb.ImportTaskStateV2_Retry, Reason: "transient s3 throttle",
	}, nil).Once()
	cluster.EXPECT().DropPreImportV3(int64(7), pt.GetTaskID()).Return(nil).Once()
	pt.QueryTaskOnWorker(cluster)

	pt = im.GetTask(ctx, pt.GetTaskID()).(*preImportV3Task)
	require.Equal(t, datapb.ImportTaskStateV2_Pending, pt.GetState())
	require.Equal(t, int64(2), pt.GetRunID())
	require.Equal(t, int64(meta.NullNodeID), pt.GetNodeID())

	// Persist valid SnapshotImportPlan for RunId=2 and complete PreImportV3.
	sharedVer := importutilv2.EncodeSnapshotSourceVersion(importutilv2.SnapshotSourceCapabilities{
		SharedL0:         true,
		PartitionMapping: true,
	})
	m1 := packed.MarshalManifestPath("root/insert_log/1/10/1", 1)
	m2 := packed.MarshalManifestPath("root/insert_log/1/20/2", 1)
	plan := &importv3pb.SnapshotImportPlan{
		RunId: 2,
		Entries: []*importv3pb.SnapshotImportPlanEntry{
			{
				File: &internalpb.ImportFile{
					Id: 1,
					SnapshotSource: &internalpb.SnapshotImportSource{
						Version: sharedVer, ManifestPath: m1, SourceCommitTimestamp: 10,
						SourceChannel: "ch0", SourcePartitionId: 10, TargetPartitionId: 100,
					},
				},
				PackingBytes: 1024, DecodedBytes: 1024, NumRows: 500,
			},
			{
				File: &internalpb.ImportFile{
					Id: 2,
					SnapshotSource: &internalpb.SnapshotImportSource{
						Version: sharedVer, ManifestPath: m2, SourceCommitTimestamp: 20,
						SourceChannel: "ch1", SourcePartitionId: 20, TargetPartitionId: 200,
					},
				},
				PackingBytes: 2048, DecodedBytes: 2048, NumRows: 800,
			},
		},
		L0Sources: []*internalpb.SnapshotImportL0Source{
			{SourceChannel: "ch0", SourcePartitionId: common.AllPartitionsID, LegacyL0Deltalogs: []string{"root/delta/all0"}},
			{SourceChannel: "ch0", SourcePartitionId: 10, LegacyL0Deltalogs: []string{"root/delta/p10"}},
			{SourceChannel: "ch1", SourcePartitionId: 20},
		},
		Options: job.GetOptions(),
	}
	planPath := writeTestSnapshotPlan(t, cm, job.GetJobID(), pt.GetTaskID(), 2, plan)

	require.NoError(t, im.UpdateTask(ctx, pt.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress), UpdateNodeID(8)))
	pt = im.GetTask(ctx, pt.GetTaskID()).(*preImportV3Task)
	cluster.EXPECT().QueryPreImportV3(int64(8), mock.Anything).Return(&datapb.QueryPreImportV3Response{
		State:            datapb.ImportTaskStateV2_Completed,
		SnapshotPlanPath: planPath,
	}, nil).Once()
	pt.QueryTaskOnWorker(cluster)

	pt = im.GetTask(ctx, pt.GetTaskID()).(*preImportV3Task)
	require.Equal(t, datapb.ImportTaskStateV2_Completed, pt.GetState())
	require.Equal(t, planPath, pt.GetSnapshotPlanPath())

	// Stage 1: preImportingHandler skips AssigningIDRange and creates ReshardTasks.
	jc = newImportV3JobContext(checker, im.GetJob(ctx, job.GetJobID()))
	require.NoError(t, preImportingHandler{}.Handle(jc))
	require.Equal(t, internalpb.ImportJobState_Resharding, im.GetJob(ctx, job.GetJobID()).GetState())

	reshards := im.GetTaskByJob(ctx, job.GetJobID(), WithType(ReshardTaskType))
	require.Len(t, reshards, 1)
	rt := reshards[0].(*reshardTask)
	rtProto := rt.task.Load()
	require.Equal(t, []int64{2, 1}, rtProto.GetFileIds()) // BFD sorts descending by size
	deleteBudget := Params.DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	require.Equal(t, deleteBudget*2, rtProto.GetSnapshotDeleteBytes())
	require.Equal(t, taskresource.Reshard(rtProto.GetDecodedBytes(), rtProto.GetSegmentTargetBytes(), deleteBudget*2), rt.GetTaskResource())

	// Simulate DataCoord restart: clear cached plan on *Job and verify CreateTaskOnWorker reloads from object storage.
	liveJob := im.GetJob(ctx, job.GetJobID()).(*Job)
	liveJob.clearSnapshotPlan()
	require.Nil(t, liveJob.getSnapshotPlan())

	var dispatched *datapb.ReshardTaskRequest
	cluster.EXPECT().CreateReshard(int64(9), mock.Anything, int64(1), mock.Anything).RunAndReturn(
		func(_ int64, req *datapb.ReshardTaskRequest, _ int64, _ taskcommon.Resource) error {
			dispatched = req
			return nil
		}).Once()
	rt.CreateTaskOnWorker(9, cluster, rt.GetTaskResource())
	require.NotNil(t, dispatched)
	require.Equal(t, deleteBudget*2, dispatched.GetPlan().GetSnapshotDeleteBytes())
	require.Equal(t, []int64{100, 200}, dispatched.GetPlan().GetPartitionIds())
	require.Len(t, dispatched.GetPlan().GetFiles(), 2)
	require.Len(t, dispatched.GetPlan().GetSnapshotL0Sources(), 3)
	require.NotNil(t, liveJob.getSnapshotPlan(), "plan must be re-cached after lazy load")

	// Progress projection returns 1 summary entry per ReshardTask with URI.
	rt.setSourceProgress([]*datapb.ReshardSourceProgress{{FileId: 1, HashedRows: 120}, {FileId: 2, HashedRows: 80}})
	progresses := getV3TaskProgresses(ctx, im.GetJob(ctx, job.GetJobID()), im)
	require.Len(t, progresses, 1)
	require.Equal(t, "s3://source/root/snapshots/1/metadata/2.json", progresses[0].GetFileName())
	require.Equal(t, int64(200), progresses[0].GetImportedRows())

	// Terminal GC clears cached plan and removes import_v3/<jobID>/ including preimport plan object.
	require.NoError(t, im.UpdateJob(ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Completed)))
	gcJob := im.GetJob(ctx, job.GetJobID()).(*Job)
	require.True(t, deleteImportV3JobObjects(newImportV3JobContext(checker, gcJob)))
	require.Nil(t, gcJob.getSnapshotPlan())
	exist, err := cm.Exist(ctx, path.Join(cm.RootPath(), planPath))
	require.NoError(t, err)
	require.False(t, exist, "terminal GC must delete snapshot plan under import_v3/<jobID>/")
}

func TestPreImportV3SnapshotAcceptanceFailureModes(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	t.Run("missing_plan_path_fails_task", func(t *testing.T) {
		job := newSnapshotV3TestJob(200, false)
		im := newPreImportV3TestImportMeta(t, job.ImportJob)
		pt := newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: 200, TaskId: 201, CollectionId: 1, NodeId: 5,
			State: datapb.ImportTaskStateV2_InProgress, RunId: 1,
		}, im, &meta.Meta{ChunkManager: mocks.NewChunkManager(t)})
		require.NoError(t, im.AddTask(ctx, pt))

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryPreImportV3(int64(5), mock.Anything).Return(&datapb.QueryPreImportV3Response{
			State: datapb.ImportTaskStateV2_Completed,
		}, nil).Once()
		pt.QueryTaskOnWorker(cluster)

		got := im.GetTask(ctx, 201)
		require.Equal(t, datapb.ImportTaskStateV2_Failed, got.GetState())
		require.Contains(t, got.GetReason(), "plan path")
	})

	t.Run("transient_read_error_keeps_task_in_progress", func(t *testing.T) {
		job := newSnapshotV3TestJob(202, false)
		im := newPreImportV3TestImportMeta(t, job.ImportJob)
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().Read(mock.Anything, mock.Anything).Return(nil, merr.ErrIoTooManyRequests).Once()

		pt := newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: 202, TaskId: 203, CollectionId: 1, NodeId: 5,
			State: datapb.ImportTaskStateV2_InProgress, RunId: 1,
		}, im, &meta.Meta{ChunkManager: cm})
		require.NoError(t, im.AddTask(ctx, pt))

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryPreImportV3(int64(5), mock.Anything).Return(&datapb.QueryPreImportV3Response{
			State:            datapb.ImportTaskStateV2_Completed,
			SnapshotPlanPath: metautil.BuildImportSnapshotPlanPath(202, 203, 1),
		}, nil).Once()
		pt.QueryTaskOnWorker(cluster)

		got := im.GetTask(ctx, 203)
		require.Equal(t, datapb.ImportTaskStateV2_InProgress, got.GetState(),
			"transient object-store throttle must retry acceptance instead of failing the task")
	})

	t.Run("run_id_mismatch_fails_task", func(t *testing.T) {
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		job := newSnapshotV3TestJob(204, false)
		im := newPreImportV3TestImportMeta(t, job.ImportJob)
		pt := newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: 204, TaskId: 205, CollectionId: 1, NodeId: 5,
			State: datapb.ImportTaskStateV2_InProgress, RunId: 2,
		}, im, &meta.Meta{ChunkManager: cm})
		require.NoError(t, im.AddTask(ctx, pt))

		stalePath := writeTestSnapshotPlan(t, cm, 204, 205, 1, &importv3pb.SnapshotImportPlan{
			RunId: 1,
			Entries: []*importv3pb.SnapshotImportPlanEntry{{
				File: &internalpb.ImportFile{Id: 1, Paths: []string{packed.MarshalManifestPath("root/insert_log/1/10/1", 1)}},
			}},
			Options: job.GetOptions(),
		})
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryPreImportV3(int64(5), mock.Anything).Return(&datapb.QueryPreImportV3Response{
			State:            datapb.ImportTaskStateV2_Completed,
			SnapshotPlanPath: stalePath,
		}, nil).Once()
		pt.QueryTaskOnWorker(cluster)

		got := im.GetTask(ctx, 205)
		require.Equal(t, datapb.ImportTaskStateV2_Failed, got.GetState())
		require.Contains(t, got.GetReason(), "run_id mismatch")
	})
}
