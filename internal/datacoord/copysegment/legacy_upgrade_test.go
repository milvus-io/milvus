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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type stubCopyCluster struct {
	session.Cluster
	createCalls int
	queryFn     func(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error)
	dropFn      func(nodeID int64, taskID int64) error
	dropCalls   atomic.Int32
}

func (s *stubCopyCluster) CreateCopySegment(_ int64, _ *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) error {
	s.createCalls++
	return nil
}

func (s *stubCopyCluster) QueryCopySegment(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	if s.queryFn != nil {
		return s.queryFn(nodeID, in)
	}
	return nil, merr.WrapErrNodeNotFound(nodeID)
}

func (s *stubCopyCluster) DropCopySegment(nodeID int64, taskID int64) error {
	s.dropCalls.Add(1)
	if s.dropFn != nil {
		return s.dropFn(nodeID, taskID)
	}
	return nil
}

func (s *stubCopyCluster) DropCopySegmentAttempt(nodeID int64, req *datapb.DropCopySegmentRequest) error {
	return s.DropCopySegment(nodeID, req.GetTaskID())
}

type stubSnapshotUnpinner struct {
	SnapshotSource
	unpinned []int64
}

func (u *stubSnapshotUnpinner) UnpinSnapshot(_ context.Context, pinID int64) (int64, string, int, error) {
	u.unpinned = append(u.unpinned, pinID)
	return 0, "", 0, nil
}

func (u *stubSnapshotUnpinner) IsPinActive(int64) bool { return false }

func newLegacyUpgradeTestEnv(t *testing.T) (context.Context, *meta.Meta, CopySegmentMeta, *stubSnapshotUnpinner) {
	t.Helper()
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	dm := &index.IndexTestMetas{}
	m, err := meta.NewMeta(ctx, catalog, nil, metacache.NewMetaStore(catalog), nil, index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	unpinner := &stubSnapshotUnpinner{}
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, m, dm.IndexMeta, unpinner, nil)
	require.NoError(t, err)
	return ctx, m, copyMeta, unpinner
}

func TestLegacyUpgradeCheckerFailsPendingExecutingTimeoutAndFinish(t *testing.T) {
	ctx, m, copyMeta, unpinner := newLegacyUpgradeTestEnv(t)
	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)

	for _, tc := range []struct {
		name  string
		jobID int64
		pinID int64
		state datapb.CopySegmentJobState
		run   func(CopySegmentJob)
	}{
		{
			name:  "pending",
			jobID: 101,
			pinID: 11,
			state: datapb.CopySegmentJobState_CopySegmentJobPending,
			run:   checker.checkPendingJob,
		},
		{
			name:  "executing",
			jobID: 102,
			pinID: 12,
			state: datapb.CopySegmentJobState_CopySegmentJobExecuting,
			run:   checker.checkCopyingJob,
		},
		{
			name:  "finish_direct",
			jobID: 104,
			pinID: 14,
			state: datapb.CopySegmentJobState_CopySegmentJobExecuting,
			run:   func(j CopySegmentJob) { checker.finishJob(j, 100) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId:             tc.jobID,
					CollectionId:      200,
					PinId:             tc.pinID,
					State:             tc.state,
					CreatesCollection: false,
					TimeoutTs:         tsoutil.ComposeTSByTime(time.Now().Add(-time.Minute)),
				},
				Tr: timerecord.NewTimeRecorder(tc.name),
			}
			require.NoError(t, copyMeta.AddJob(ctx, job))
			tc.run(job)
			got := copyMeta.GetJob(ctx, tc.jobID)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, got.GetState())
			require.Equal(t, legacyUpgradeCopyJobFailReason, got.GetReason())
		})
	}
	require.Equal(t, []int64{11, 12, 14}, unpinner.unpinned)

	// Catalog write failure in failLegacyUpgradeJob logs rated warn and leaves job retryable.
	retryJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             105,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection: false,
		},
		Tr: timerecord.NewTimeRecorder("retry"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, retryJob))
	var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
	catFail := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
		func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error {
			return merr.ErrServiceUnavailable
		},
	).Build()
	checker.checkPendingJob(retryJob)
	catFail.UnPatch()
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobPending, copyMeta.GetJob(ctx, 105).GetState())
	checker.checkPendingJob(retryJob)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 105).GetState())
}

func TestLegacyUpgradeTaskRejectsDispatchLateSyncAndWorkerLoss(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 201, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true,
	})))

	legacyJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             200,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 201, PartitionId: 10}},
		},
		Tr: timerecord.NewTimeRecorder("legacy"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, legacyJob))

	// 1. CreateTaskOnWorker refuses to dispatch legacy tasks.
	pendingTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("p"), Times: taskcommon.NewTimes()}
	pendingTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       2001,
		JobId:        200,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		IdMappings:   legacyJob.GetIdMappings(),
	})
	require.NoError(t, copyMeta.AddTask(ctx, pendingTask))
	cluster := &stubCopyCluster{}
	pendingTask.CreateTaskOnWorker(1, cluster, taskcommon.Resource{})
	require.Zero(t, cluster.createCalls)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 2001).GetState())
	require.Equal(t, legacyUpgradeCopyJobFailReason, copyMeta.GetTask(ctx, 2001).GetReason())

	// 2. SyncCopySegmentTask rejects late Completed results on legacy jobs.
	inProgress := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("ip"), Times: taskcommon.NewTimes()}
	inProgress.Task.Store(&datapb.CopySegmentTask{
		TaskId:       2002,
		JobId:        200,
		CollectionId: 200,
		NodeId:       7,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   legacyJob.GetIdMappings(),
	})
	require.NoError(t, copyMeta.AddTask(ctx, inProgress))
	err := SyncCopySegmentTask(ctx, inProgress, &datapb.QueryCopySegmentResponse{
		State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 201, ImportedRows: 10}},
	}, copyMeta, m, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, legacyUpgradeCopyJobFailReason)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 2002).GetState())
	require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 201).GetState())

	// 3. Confirmed worker loss on a legacy InProgress task fails without resurrecting to Pending,
	//    and leaves CleanupRequired=false when the 3.0.8 task has no CleanupPrefixes.
	lostTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("lost"), Times: taskcommon.NewTimes()}
	lostTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       2003,
		JobId:        200,
		CollectionId: 200,
		NodeId:       9,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   legacyJob.GetIdMappings(),
	})
	require.NoError(t, copyMeta.AddTask(ctx, lostTask))
	lostTask.QueryTaskOnWorker(&stubCopyCluster{})
	gotLost := copyMeta.GetTask(ctx, 2003)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, gotLost.GetState())
	require.Equal(t, legacyUpgradeCopyJobFailReason, gotLost.GetReason())
	require.Equal(t, int64(meta.NullNodeID), gotLost.GetNodeId())
	require.False(t, gotLost.GetCleanupRequired())
}

func TestCompletedLegacyJobKeepsL0ProvenanceUntilCompaction(t *testing.T) {
	ctx, m, copies, _ := newLegacyUpgradeTestEnv(t)
	deltas := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 1}}}}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 301, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 100,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 302, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, Deltalogs: deltas,
	})))
	job := &Job{CopySegmentJob: &datapb.CopySegmentJob{
		JobId: 300, CollectionId: 200, State: datapb.CopySegmentJobState_CopySegmentJobCompleted,
		CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
		IdMappings: []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 301, PartitionId: 10},
			{SourceSegmentId: 2, TargetSegmentId: 302, PartitionId: 10},
		},
	}}
	require.NoError(t, copies.AddJob(ctx, job))
	task := &Task{Ctx: ctx, CopyMeta: copies, Meta: m, Tr: timerecord.NewTimeRecorder("completed"), Times: taskcommon.NewTimes()}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId: 3001, JobId: 300, CollectionId: 200, NodeId: meta.NullNodeID,
		State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, IdMappings: job.GetIdMappings(),
	})
	require.NoError(t, copies.AddTask(ctx, task))
	checker := NewCopySegmentChecker(ctx, m, nil, nil, copies).(*Checker)
	defer checker.Close()
	checker.checkGC(job)

	// The expired worker task is gone. The job alone identifies the L0 on restart.
	reloaded, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	require.Nil(t, reloaded.GetTask(ctx, 3001))
	require.NotNil(t, reloaded.GetJob(ctx, 300))
	targets := SnapshotLegacyCopyL0s(ctx, m, reloaded, 200)
	has, err := targets.HasDeletesFor(m.GetSegment(ctx, 301))
	require.NoError(t, err)
	require.True(t, has)
	has, err = targets.HasDeletesFor(m.GetSegment(ctx, 302))
	require.NoError(t, err)
	require.False(t, has)

	require.NoError(t, m.UpdateSegmentsInfo(ctx,
		meta.AddBinlogsOperator(301, nil, nil, deltas, nil),
		meta.UpdateStatusOperator(302, commonpb.SegmentState_Dropped)))
	require.Empty(t, SnapshotLegacyCopyL0s(ctx, m, reloaded, 200))
	restarted := NewCopySegmentChecker(ctx, m, nil, nil, reloaded).(*Checker)
	defer restarted.Close()
	restarted.checkGC(reloaded.GetJob(ctx, 300))
	require.Nil(t, reloaded.GetJob(ctx, 300))
	require.NotNil(t, m.GetSegment(ctx, 301))
}

func TestLegacyUpgradeInspectorDropsSegmentsReleasesWorkersAndUnblocksGC(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 301, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 302, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true,
	})))

	legacyJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             300,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
			CleanupTs:         tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
		},
		Tr: timerecord.NewTimeRecorder("legacy-gc"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, legacyJob))

	completedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("c"), Times: taskcommon.NewTimes()}
	completedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       3001,
		JobId:        300,
		CollectionId: 200,
		NodeId:       10,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 301, PartitionId: 10}},
	})
	failedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("f"), Times: taskcommon.NewTimes()}
	failedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       3002,
		JobId:        300,
		CollectionId: 200,
		NodeId:       11,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 2, TargetSegmentId: 302, PartitionId: 10}},
	})
	pendingTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("p"), Times: taskcommon.NewTimes()}
	pendingTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       3003,
		JobId:        300,
		CollectionId: 200,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	require.NoError(t, copyMeta.AddTask(ctx, completedTask))
	require.NoError(t, copyMeta.AddTask(ctx, failedTask))
	require.NoError(t, copyMeta.AddTask(ctx, pendingTask))

	sched := &recordingCopyScheduler{}
	deadCluster := &stubCopyCluster{
		dropFn: func(nodeID, _ int64) error { return merr.WrapErrNodeNotFound(nodeID) },
	}
	inspector := NewCopySegmentInspector(ctx, m, copyMeta, sched).(*Inspector)
	inspector.inspect()
	require.Empty(t, sched.enqueuedTaskIDs, "Inspector must not enqueue legacy Pending tasks")
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 301).GetState())
	require.False(t, m.GetSegment(ctx, 301).GetIsImporting())
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 302).GetState())
	require.False(t, m.GetSegment(ctx, 302).GetIsImporting())

	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
	checker.ReleaseCopyTask = func(t CopySegmentTask) {
		ReleaseCopyTask(sched, deadCluster, t)
	}
	checker.checkGC(copyMeta.GetJob(ctx, 300))
	require.ElementsMatch(t, []int64{3001, 3002, 3003}, sched.removedTaskIDs, "ReleaseCopyTask must use RemoveTask")
	require.Empty(t, sched.abortedTaskIDs, "ReleaseCopyTask must not call AbortAndRemoveTask")
	require.Equal(t, int32(2), deadCluster.dropCalls.Load(), "each assigned task must issue exactly one Drop RPC per round")
	require.Equal(t, int64(meta.NullNodeID), copyMeta.GetTask(ctx, 3001).GetNodeId())
	require.Equal(t, int64(meta.NullNodeID), copyMeta.GetTask(ctx, 3002).GetNodeId())
	require.NotNil(t, copyMeta.GetJob(ctx, 300), "job must remain while target segments exist")

	// After ordinary GC removes dropped segments, Checker.checkGC removes tasks and job.
	require.NoError(t, m.DropSegment(ctx, 301))
	require.NoError(t, m.DropSegment(ctx, 302))
	checker.checkGC(copyMeta.GetJob(ctx, 300))
	require.Nil(t, copyMeta.GetJob(ctx, 300))
}

func TestCheckerReleaseCopyTaskRetriesDropAndCatalogClear(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             400,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("master-retry"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))

	failedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("m"), Times: taskcommon.NewTimes()}
	failedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       4001,
		JobId:        400,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		NodeId:       10,
	})
	require.NoError(t, copyMeta.AddTask(ctx, failedTask))

	var dropErr error = merr.ErrServiceUnavailable
	cluster := &stubCopyCluster{dropFn: func(int64, int64) error { return dropErr }}
	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
	checker.CollectionRestorer = noopCollectionRestorer{}
	checker.ReleaseCopyTask = func(t CopySegmentTask) {
		ReleaseCopyTask(nil, cluster, t)
	}

	// Transient drop failure retains NodeId so Checker retries on the next tick.
	require.False(t, checker.CheckFailedJob(copyMeta.GetJob(ctx, 400)))
	require.Equal(t, int32(1), cluster.dropCalls.Load())
	require.Equal(t, int64(10), copyMeta.GetTask(ctx, 4001).GetNodeId())

	// Retry hits catalog clear-NodeID failure; NodeId stays retained for retry.
	dropErr = nil
	var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
	catFail := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
		func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error {
			return merr.ErrServiceUnavailable
		},
	).Build()
	require.False(t, checker.CheckFailedJob(copyMeta.GetJob(ctx, 400)))
	catFail.UnPatch()
	require.Equal(t, int32(2), cluster.dropCalls.Load())
	require.Equal(t, int64(10), copyMeta.GetTask(ctx, 4001).GetNodeId())

	// Next Checker pass clears NodeId cleanly.
	require.True(t, checker.CheckFailedJob(copyMeta.GetJob(ctx, 400)))
	require.Equal(t, int32(3), cluster.dropCalls.Load())
	require.Equal(t, int64(meta.NullNodeID), copyMeta.GetTask(ctx, 4001).GetNodeId())
}

func TestLegacyUpgradeUncoveredJobMappingsRetireAndBlockGC(t *testing.T) {
	for _, partial := range []bool{false, true} {
		name := "zero_tasks"
		if partial {
			name = "partial_tasks"
		}
		t.Run(name, func(t *testing.T) {
			ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
			for _, segID := range []int64{501, 502} {
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: segID, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
					State: commonpb.SegmentState_Importing, IsImporting: true,
				})))
			}
			mappings := []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 501, PartitionId: 10},
				{SourceSegmentId: 2, TargetSegmentId: 502, PartitionId: 10},
			}
			job := &Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId:             500,
					CollectionId:      200,
					State:             datapb.CopySegmentJobState_CopySegmentJobPending,
					CreatesCollection: false,
					IdMappings:        mappings,
					TotalSegments:     2,
				},
				Tr: timerecord.NewTimeRecorder(name),
			}
			require.NoError(t, copyMeta.AddJob(ctx, job))
			if partial {
				taskA := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("a"), Times: taskcommon.NewTimes()}
				taskA.Task.Store(&datapb.CopySegmentTask{
					TaskId:       5001,
					JobId:        500,
					CollectionId: 200,
					NodeId:       meta.NullNodeID,
					State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
					IdMappings:   mappings[:1],
				})
				require.NoError(t, copyMeta.AddTask(ctx, taskA))
			}

			checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
			checker.checkPendingJob(job)
			checker.CheckFailedJob(copyMeta.GetJob(ctx, 500))
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 500).GetState())

			// Expire CleanupTs: GC must keep the failed legacy job while uncovered target 502 remains in meta.
			require.NoError(t, copyMeta.UpdateJob(ctx, 500, func(j CopySegmentJob) {
				j.(*Job).CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
			}))
			checker.checkGC(copyMeta.GetJob(ctx, 500))
			require.NotNil(t, copyMeta.GetJob(ctx, 500), "checkGC must retain failed legacy job while uncovered targets remain")

			// First Inspector pass hits a transient segment-drop write error; targets stay Importing for retry.
			inspector := NewCopySegmentInspector(ctx, m, copyMeta, &recordingCopyScheduler{}).(*Inspector)
			var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
			catFail := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
				func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error {
					return merr.ErrServiceUnavailable
				},
			).Build()
			inspector.inspect()
			catFail.UnPatch()
			require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 502).GetState())
			require.True(t, m.GetSegment(ctx, 502).GetIsImporting())

			// Retry drops both covered and uncovered targets and clears IsImporting.
			inspector.inspect()
			for _, segID := range []int64{501, 502} {
				seg := m.GetSegment(ctx, segID)
				require.Equal(t, commonpb.SegmentState_Dropped, seg.GetState())
				require.False(t, seg.GetIsImporting())
			}

			// Still blocked until ordinary GC removes 502, then checkGC removes the job.
			require.NoError(t, m.DropSegment(ctx, 501))
			checker.checkGC(copyMeta.GetJob(ctx, 500))
			require.NotNil(t, copyMeta.GetJob(ctx, 500))

			require.NoError(t, m.DropSegment(ctx, 502))
			checker.checkGC(copyMeta.GetJob(ctx, 500))
			require.Nil(t, copyMeta.GetJob(ctx, 500))
		})
	}
}

func TestLegacyUpgradeFailAbortsUncommittedGroupBeforeExposingFailed(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 601, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
	})))
	_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 6001, SourceJobID: 6001,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 200, NewSegmentIDs: []int64{601},
	}, true)
	require.NoError(t, err)
	require.True(t, staged)

	mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 601, PartitionId: 10}}
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             600,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        mappings,
		},
		Tr: timerecord.NewTimeRecorder("legacy-group"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))
	task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t"), Times: taskcommon.NewTimes()}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       6001,
		JobId:        600,
		CollectionId: 200,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   mappings,
	})
	require.NoError(t, copyMeta.AddTask(ctx, task))

	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)

	// Transient abort failure keeps job Executing instead of exposing Failed prematurely.
	var origAbort func(*meta.Meta, context.Context, *model.SegmentChangeGroup, string) error
	abortFail := mockey.Mock((*meta.Meta).AbortProducerChange).Origin(&origAbort).To(
		func(*meta.Meta, context.Context, *model.SegmentChangeGroup, string) error {
			return merr.ErrServiceUnavailable
		},
	).Build()
	checker.checkCopyingJob(job)
	abortFail.UnPatch()
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.GetJob(ctx, 600).GetState())

	// Once abort succeeds, the group is Aborted BEFORE job 600 transitions to Failed.
	checker.checkCopyingJob(job)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 600).GetState())
	g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 6001, "")
	require.True(t, g == nil || g.State == model.SegmentChangeStateAborted)
	seg := m.GetSegment(ctx, 601)
	require.True(t, seg == nil || seg.GetState() == commonpb.SegmentState_Dropped)

	// Concurrent Commit racing with AbortProducerChange must not block job failure.
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 602, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
	})))
	_, staged2, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 6002, SourceJobID: 6002,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 200, NewSegmentIDs: []int64{602},
	}, true)
	require.NoError(t, err)
	require.True(t, staged2)
	mappings2 := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 2, TargetSegmentId: 602, PartitionId: 10}}
	job2 := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             601,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        mappings2,
		},
		Tr: timerecord.NewTimeRecorder("legacy-group-race"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job2))
	task2 := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t2"), Times: taskcommon.NewTimes()}
	task2.Task.Store(&datapb.CopySegmentTask{
		TaskId:       6002,
		JobId:        601,
		CollectionId: 200,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   mappings2,
	})
	require.NoError(t, copyMeta.AddTask(ctx, task2))

	abortRace := mockey.Mock((*meta.Meta).AbortProducerChange).Origin(&origAbort).To(
		func(mt *meta.Meta, c context.Context, group *model.SegmentChangeGroup, reason string) error {
			ready := group.Clone()
			ready.State = model.SegmentChangeStateReady
			require.NoError(t, mt.UpdateSegmentChangeGroup(c, ready))
			committed := ready.Clone()
			committed.State = model.SegmentChangeStateCommitted
			committed.CommitTS = 500
			require.NoError(t, mt.UpdateSegmentsInfoAndChangeGroups(c,
				[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
				meta.SetSegmentIsInvisible(602, false),
				meta.UpdateCommitTimestamp(602, 500),
			))
			return origAbort(mt, c, group, reason)
		},
	).Build()
	checker.checkCopyingJob(job2)
	abortRace.UnPatch()
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 601).GetState())

	// Nil Meta guard in abortLegacyCopyGroups returns cleanly.
	require.NoError(t, abortLegacyCopyGroups(ctx, nil, copyMeta, job2.GetJobId()))
}

func TestLegacyUpgradeAbortBoundsReclaimFailureAndReleasesLock(t *testing.T) {
	t.Run("reclaim_timeout_releases_group_lock", func(t *testing.T) {
		oldTimeout := legacyAbortGroupTimeout
		legacyAbortGroupTimeout = 80 * time.Millisecond
		t.Cleanup(func() { legacyAbortGroupTimeout = oldTimeout })

		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 701, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
		})))
		_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
			GroupID: 7001, SourceJobID: 7001,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 200, NewSegmentIDs: []int64{701},
		}, true)
		require.NoError(t, err)
		require.True(t, staged)

		mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 701, PartitionId: 10}}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 700, CollectionId: 200,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        mappings,
			},
			Tr: timerecord.NewTimeRecorder("reclaim-timeout"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t7001"), Times: taskcommon.NewTimes()}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId: 7001, JobId: 700, CollectionId: 200, NodeId: meta.NullNodeID,
			State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress, IdMappings: mappings,
		})
		require.NoError(t, copyMeta.AddTask(ctx, task))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		defer checker.Close()

		// Allow the first catalog update (UpdateSegmentChangeGroup -> ABORTED),
		// then fail all subsequent updates (ReclaimSegmentChangeGroup writeUntilDone).
		var calls atomic.Int32
		var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
		catPatch := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
			func(c *kvdatacoord.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
				if calls.Add(1) == 1 {
					return origUpdate(c, callCtx, actions...)
				}
				return merr.ErrServiceUnavailable
			},
		).Build()

		done := make(chan struct{})
		go func() {
			defer close(done)
			checker.checkCopyingJob(job)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			catPatch.UnPatch()
			t.Fatal("checkCopyingJob did not exit within bounded reclaim timeout")
		}
		catPatch.UnPatch()

		// Verify groupMu was released and group is durably ABORTED.
		g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 7001, "")
		require.NotNil(t, g)
		require.Equal(t, model.SegmentChangeStateAborted, g.State)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.GetJob(ctx, 700).GetState())

		// Next tick after catalog recovers finishes reclaim and marks job Failed.
		checker.checkCopyingJob(job)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 700).GetState())
		seg := m.GetSegment(ctx, 701)
		require.True(t, seg == nil || seg.GetState() == commonpb.SegmentState_Dropped)
	})

	t.Run("checker_close_cancels_in_flight_reclaim", func(t *testing.T) {
		oldTimeout := legacyAbortGroupTimeout
		legacyAbortGroupTimeout = 30 * time.Second
		t.Cleanup(func() { legacyAbortGroupTimeout = oldTimeout })

		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 702, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
		})))
		_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
			GroupID: 7002, SourceJobID: 7002,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 200, NewSegmentIDs: []int64{702},
		}, true)
		require.NoError(t, err)
		require.True(t, staged)

		mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 2, TargetSegmentId: 702, PartitionId: 10}}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 701, CollectionId: 200,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        mappings,
			},
			Tr: timerecord.NewTimeRecorder("close-reclaim"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t7002"), Times: taskcommon.NewTimes()}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId: 7002, JobId: 701, CollectionId: 200, NodeId: meta.NullNodeID,
			State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress, IdMappings: mappings,
		})
		require.NoError(t, copyMeta.AddTask(ctx, task))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		reclaimEntered := make(chan struct{})
		var calls atomic.Int32
		var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
		catPatch := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
			func(c *kvdatacoord.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
				n := calls.Add(1)
				if n == 1 {
					return origUpdate(c, callCtx, actions...)
				}
				if n == 2 {
					close(reclaimEntered)
				}
				return merr.ErrServiceUnavailable
			},
		).Build()
		defer catPatch.UnPatch()

		done := make(chan struct{})
		go func() {
			defer close(done)
			checker.checkCopyingJob(job)
		}()
		select {
		case <-reclaimEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("reclaim write was not entered")
		}
		checker.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Checker.Close did not unblock in-flight reclaim")
		}
		// groupMu must be unlocked immediately after Close unblocks reclaim.
		g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 7002, "")
		require.NotNil(t, g)
		require.Equal(t, model.SegmentChangeStateAborted, g.State)
	})

	t.Run("check_failed_job_and_cleanup_rejected_copy_bound_reclaim", func(t *testing.T) {
		oldTimeout := legacyAbortGroupTimeout
		legacyAbortGroupTimeout = 80 * time.Millisecond
		t.Cleanup(func() { legacyAbortGroupTimeout = oldTimeout })

		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 703, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
		})))
		_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
			GroupID: 7003, SourceJobID: 7003,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 200, NewSegmentIDs: []int64{703},
		}, true)
		require.NoError(t, err)
		require.True(t, staged)

		mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 703, PartitionId: 10}}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 702, CollectionId: 200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings:        mappings,
			},
			Tr: timerecord.NewTimeRecorder("bounded-check-failed"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))
		task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t7003"), Times: taskcommon.NewTimes()}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId: 7003, JobId: 702, CollectionId: 200, NodeId: meta.NullNodeID,
			State: datapb.CopySegmentTaskState_CopySegmentTaskFailed, CleanupRequired: true, IdMappings: mappings,
		})
		require.NoError(t, copyMeta.AddTask(ctx, task))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		defer checker.Close()

		var calls atomic.Int32
		var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
		catPatch := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
			func(c *kvdatacoord.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
				if calls.Add(1) == 1 {
					return origUpdate(c, callCtx, actions...)
				}
				return merr.ErrServiceUnavailable
			},
		).Build()
		defer catPatch.UnPatch()

		done := make(chan struct{})
		go func() {
			defer close(done)
			checker.CheckFailedJob(job)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("CheckFailedJob did not exit within bounded reclaim timeout")
		}
		g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 7003, "")
		require.NotNil(t, g)
		require.Equal(t, model.SegmentChangeStateAborted, g.State)

		cleanupDone := make(chan error, 1)
		go func() {
			cleanupDone <- CleanupRejectedCopy(ctx, task, m, copyMeta)
		}()
		select {
		case cleanupErr := <-cleanupDone:
			require.Error(t, cleanupErr)
		case <-time.After(2 * time.Second):
			t.Fatal("CleanupRejectedCopy did not exit within bounded reclaim timeout")
		}
		// groupMu must be unlocked after both bounded retries return.
		require.NotNil(t, m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 7003, ""))
	})
}

type hookedCopyScheduler struct {
	task2.GlobalScheduler
	onRemove     func(taskID int64)
	enqueueCalls atomic.Int32
}

func (h *hookedCopyScheduler) RemoveTask(taskID int64) {
	if h.onRemove != nil {
		h.onRemove(taskID)
	}
	h.GlobalScheduler.RemoveTask(taskID)
}

func (h *hookedCopyScheduler) Enqueue(t task2.Task) {
	h.enqueueCalls.Add(1)
	h.GlobalScheduler.Enqueue(t)
}

func TestInspectorReleaseTerminalWorkerPreservesInFlightCleanupRetry(t *testing.T) {
	oldScheduleInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("20")
	defer Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(oldScheduleInterval)

	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 801, CollectionID: 200, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true,
	})))
	mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 801, PartitionId: 10}}
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 800, CollectionId: 200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
			IdMappings:        mappings,
		},
		Tr: timerecord.NewTimeRecorder("inflight-cleanup-retry"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))

	task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t8001"), Times: taskcommon.NewTimes()}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:          8001,
		JobId:           800,
		CollectionId:    200,
		NodeId:          10,
		State:           datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		CleanupPrefixes: []string{"files/insert_log/200/10/801/"},
		IdMappings:      mappings,
	})
	require.NoError(t, copyMeta.AddTask(ctx, task))

	queryEntered := make(chan struct{})
	releaseQuery := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseQuery) })
	}
	var queryCalls atomic.Int32
	cluster := &stubCopyCluster{
		queryFn: func(_ int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			if queryCalls.Add(1) == 1 {
				close(queryEntered)
				<-releaseQuery
			}
			return &datapb.QueryCopySegmentResponse{
				TaskID: in.GetTaskID(),
				State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			}, nil
		},
	}

	removeEntered := make(chan struct{})
	var removeEnteredOnce sync.Once
	sched := &hookedCopyScheduler{
		GlobalScheduler: task2.NewGlobalTaskScheduler(ctx, cluster),
		onRemove: func(int64) {
			removeEnteredOnce.Do(func() { close(removeEntered) })
		},
	}
	sched.Enqueue(task)
	sched.Start()
	var stopOnce sync.Once
	stopSched := func() {
		// Always unblock any paused QueryCopySegment before joining Stop.
		release()
		stopOnce.Do(func() { sched.Stop() })
	}
	defer stopSched()

	select {
	case <-queryEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not start in-flight QueryTaskOnWorker")
	}

	// While QueryTaskOnWorker holds the scheduler read lock, Checker marks the task Failed.
	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
	defer checker.Close()
	checker.CheckFailedJob(job)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 8001).GetState())

	// ReleaseCopyTask enters sched.RemoveTask and blocks waiting for the
	// in-flight QueryTaskOnWorker read lock.
	releaseDone := make(chan struct{})
	go func() {
		defer close(releaseDone)
		ReleaseCopyTask(sched, cluster, task)
	}()
	select {
	case <-removeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("ReleaseCopyTask did not enter RemoveTask")
	}

	// Fail the first CleanupRequired persistence so QueryTaskOnWorker leaves
	// cleanupAdmissionPending=true (GetTaskState()==InProgress) for retry.
	var failUpdate atomic.Bool
	failUpdate.Store(true)
	var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
	catPatch := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
		func(c *kvdatacoord.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
			if failUpdate.Load() {
				return merr.ErrServiceUnavailable
			}
			return origUpdate(c, callCtx, actions...)
		},
	).Build()
	defer func() {
		stopSched()
		catPatch.UnPatch()
	}()

	enqueuesBefore := sched.enqueueCalls.Load()
	release()
	select {
	case <-releaseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("ReleaseCopyTask did not return after QueryTaskOnWorker finished")
	}

	// ReleaseCopyTask must have observed InProgress after RemoveTask,
	// explicitly re-enqueued the task, and skipped DropTaskOnWorker.
	require.Equal(t, enqueuesBefore+1, sched.enqueueCalls.Load(), "ReleaseCopyTask must re-enqueue the task after RemoveTask")
	require.Equal(t, int32(0), cluster.dropCalls.Load(), "must not drop worker while CleanupRequired retry is pending")
	require.Equal(t, int64(10), copyMeta.GetTask(ctx, 8001).GetNodeId())
	require.Equal(t, taskcommon.InProgress, task.GetTaskState())

	// Allow CleanupRequired persistence to succeed; the re-enqueued poll must persist
	// CleanupRequired=true and then release the worker cleanly.
	failUpdate.Store(false)
	require.Eventually(t, func() bool {
		cur := copyMeta.GetTask(ctx, 8001)
		return cur != nil && cur.GetCleanupRequired() && cur.GetNodeId() == meta.NullNodeID && cluster.dropCalls.Load() >= 1
	}, 3*time.Second, 20*time.Millisecond)
	stopSched()
}

func TestHasCopiedL0DeletesAndLegacyActivationErrors(t *testing.T) {
	has, err := hasCopiedL0Deletes(nil)
	require.NoError(t, err)
	require.False(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, Level: datapb.SegmentLevel_L1,
		Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	}))
	require.NoError(t, err)
	require.False(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, Level: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{FieldID: 0}},
	}))
	require.NoError(t, err)
	require.False(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, Level: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 10}}}},
	}))
	require.NoError(t, err)
	require.True(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4, Level: datapb.SegmentLevel_L0,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("base", packed.ManifestEarliest),
	}))
	require.NoError(t, err)
	require.False(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 5, Level: datapb.SegmentLevel_L0,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("base", 1),
	}))
	require.NoError(t, err)
	require.True(t, has)

	has, err = hasCopiedL0Deletes(meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6, Level: datapb.SegmentLevel_L0,
		StorageVersion: storage.StorageV3,
		ManifestPath:   "not-json-manifest",
	}))
	require.Error(t, err)
	require.False(t, has)

	// Verify dropTargetSegmentsNonL0First surfaces malformed manifest errors
	// without dropping the L0, and surfaces activation write errors cleanly.
	ctx, m, _, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8100, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		IsImporting: false, IsInvisible: false, NumOfRows: 10,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8101, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L0,
		IsImporting: true, StorageVersion: storage.StorageV3, ManifestPath: "bad-manifest",
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8102, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L0,
		IsImporting: true, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("base", 1),
	})))

	err = dropTargetSegmentsNonL0First(ctx, m, 9001, 100, []int64{8101}, nil, true)
	require.Error(t, err)
	require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 8101).GetState(), "malformed L0 manifest must not be silently dropped")

	patch := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Return(merr.ErrServiceUnavailable).Build()
	err = dropTargetSegmentsNonL0First(ctx, m, 9001, 100, []int64{8102}, nil, true)
	patch.UnPatch()
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 8102).GetState())

	require.NoError(t, dropTargetSegmentsNonL0First(ctx, m, 9001, 100, []int64{8102}, nil, true))
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 8102).GetState())
	require.False(t, m.GetSegment(ctx, 8102).GetIsImporting())
}

func TestCollectIncompleteCompactionOutputs(t *testing.T) {
	ctx, m, _, _ := newLegacyUpgradeTestEnv(t)

	// No live candidates -> nil.
	require.Nil(t, collectIncompleteCompactionOutputs(ctx, m, 100, []int64{8200}))

	// Live candidate without any compacted children -> nil.
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8201, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	})))
	require.Nil(t, collectIncompleteCompactionOutputs(ctx, m, 100, []int64{8201}))

	// Partial-retirement compaction (parent 8202 already Dropped, 8201 Flushed):
	// output 8203 is complete and must NOT be treated as incomplete.
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8202, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8203, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		CompactionFrom: []int64{8201, 8202}, NumOfRows: 20,
	})))
	require.Empty(t, collectIncompleteCompactionOutputs(ctx, m, 100, []int64{8201}))

	// Two-hop incomplete chain: live parents 8201 + 8204 -> 8205 -> 8206.
	// Must return [8206, 8205] (child before parent) while leaving 8203 untouched.
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8204, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8205, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		CompactionFrom: []int64{8201, 8204}, NumOfRows: 20,
	})))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8206, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		CompactionFrom: []int64{8205}, NumOfRows: 20,
	})))
	require.Equal(t, []int64{8206, 8205}, collectIncompleteCompactionOutputs(ctx, m, 100, []int64{8201}))
}

func TestReleaseCopyTask_TerminalGroupWithCleanupRequiredReleasesWorkerWhileTargetLives(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)

	// Target segment stays live in meta (e.g. GC delayed or L0 preserved).
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8301, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsImporting: true, NumOfRows: 10,
	})))

	// Persisted publication group already reached terminal Aborted state.
	_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 83001, SourceJobID: 83001,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 100, NewSegmentIDs: []int64{8301},
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 83001, "")
	require.NotNil(t, g)
	aborted := g.Clone()
	aborted.State = model.SegmentChangeStateAborted
	aborted.FailReason = "copy job failed"
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))

	mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 8301, PartitionId: 10}}
	require.NoError(t, copyMeta.AddJob(ctx, &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             8300,
			CollectionId:      100,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
			IdMappings:        mappings,
		},
		Tr: timerecord.NewTimeRecorder("legacy-terminal-group"),
	}))
	seedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t"), Times: taskcommon.NewTimes()}
	seedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:          83001,
		JobId:           8300,
		CollectionId:    100,
		NodeId:          42,
		State:           datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:      mappings,
		CleanupPrefixes: []string{"files/index_v1/100/10/8301/1/1/"},
		CleanupRequired: true,
	})
	require.NoError(t, copyMeta.AddTask(ctx, seedTask))

	// Case 1: Restart with terminal group + Failed + NodeId + CleanupPrefixes + CleanupRequired=true.
	// Reload must NOT keep the task stuck in InProgress polling, and ReleaseCopyTask
	// must drop the worker and clear NodeId even while target segment 8301 still exists.
	reloadedMeta, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	reloaded := reloadedMeta.GetTask(ctx, 83001).(*Task)
	require.Equal(t, taskcommon.Failed, reloaded.GetTaskState())
	require.NotNil(t, m.GetSegment(ctx, 8301))

	sched := &recordingCopyScheduler{}
	cluster := &stubCopyCluster{}
	ReleaseCopyTask(sched, cluster, reloaded)
	require.Equal(t, int32(1), cluster.dropCalls.Load())
	require.EqualValues(t, meta.NullNodeID, reloadedMeta.GetTask(ctx, 83001).GetNodeId())
	require.Empty(t, sched.enqueuedTaskIDs)
	require.NotNil(t, m.GetSegment(ctx, 8301), "worker release must not wait for target GC")

	// Case 2: In-process QueryTaskOnWorker (resumeCopyPublication) when cleanupAdmissionPending
	// is already true on a terminal Aborted group must clear pending and allow immediate release.
	require.NoError(t, reloadedMeta.UpdateTask(ctx, 83001, UpdateCopyTaskNodeID(42)))
	reloaded = reloadedMeta.GetTask(ctx, 83001).(*Task)
	reloaded.cleanupAdmissionPending.Store(true)
	require.Equal(t, taskcommon.InProgress, reloaded.GetTaskState())

	reloaded.QueryTaskOnWorker(cluster)
	require.Equal(t, taskcommon.Failed, reloaded.GetTaskState())

	ReleaseCopyTask(sched, cluster, reloaded)
	require.Equal(t, int32(2), cluster.dropCalls.Load())
	require.EqualValues(t, meta.NullNodeID, reloadedMeta.GetTask(ctx, 83001).GetNodeId())
	require.NotNil(t, m.GetSegment(ctx, 8301))

	// Case 3: Terminal Aborted group with CleanupRequired=false where the first
	// CleanupRequired persistence fails transiently: QueryTaskOnWorker must keep
	// InProgress and defer Drop until the retry persists CleanupRequired=true.
	require.NoError(t, reloadedMeta.UpdateTask(ctx, 83001, UpdateCopyTaskNodeID(42), UpdateCopyTaskCleanup(false)))
	reloaded = reloadedMeta.GetTask(ctx, 83001).(*Task)
	reloaded.cleanupAdmissionPending.Store(true)
	var origUpdate func(*kvdatacoord.Catalog, context.Context, ...metastore.UpdateAction) error
	failCleanupSave := mockey.Mock((*kvdatacoord.Catalog).Update).Origin(&origUpdate).To(
		func(c *kvdatacoord.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
			if metastore.Writes(actions, metastore.CopySegmentTaskType) {
				return merr.ErrServiceUnavailable
			}
			return origUpdate(c, callCtx, actions...)
		},
	).Build()
	reloaded.QueryTaskOnWorker(cluster)
	failCleanupSave.UnPatch()
	require.Equal(t, taskcommon.InProgress, reloaded.GetTaskState())
	require.False(t, reloadedMeta.GetTask(ctx, 83001).GetCleanupRequired())
	ReleaseCopyTask(sched, cluster, reloaded)
	require.Equal(t, int32(2), cluster.dropCalls.Load(), "must not drop worker while CleanupRequired save is retrying")
	require.Equal(t, []int64{83001}, sched.enqueuedTaskIDs)

	// Retry succeeds, clears pending, and ReleaseCopyTask immediately drops worker.
	reloaded.QueryTaskOnWorker(cluster)
	require.True(t, reloadedMeta.GetTask(ctx, 83001).GetCleanupRequired())
	require.Equal(t, taskcommon.Failed, reloaded.GetTaskState())
	ReleaseCopyTask(sched, cluster, reloaded)
	require.Equal(t, int32(3), cluster.dropCalls.Load())
	require.EqualValues(t, meta.NullNodeID, reloadedMeta.GetTask(ctx, 83001).GetNodeId())
}

func TestReleaseCopyTask_RestartedFailedTaskWithRunningWorkerCancelsAndCleansUp(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	root := t.TempDir()
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))

	seg := NewTestCopySegment(8401)
	seg.CollectionID = 100
	seg.PartitionID = 10
	require.NoError(t, m.AddSegment(ctx, seg))

	mappings := []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 8401, PartitionId: 10}}
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             8400,
			CollectionId:      100,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: true,
			IdMappings:        mappings,
		},
		Tr: timerecord.NewTimeRecorder("restarted-failed-running-worker"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))

	prefix := root + "/index_v1/100/10/8401/1/1/"
	require.NoError(t, m.ChunkManager.Write(ctx, prefix+"artifact", []byte("partial copy")))

	// Simulate crash after Checker marked task Failed (due to sibling failure)
	// while the worker is still running (NodeId=42, CleanupPrefixes present,
	// CleanupRequired=false, TaskVersion=3).
	seedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t"), Times: taskcommon.NewTimes()}
	seedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:          84001,
		JobId:           8400,
		CollectionId:    100,
		NodeId:          42,
		TaskVersion:     3,
		State:           datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:      mappings,
		CleanupPrefixes: []string{prefix},
		CleanupRequired: false,
	})
	require.NoError(t, copyMeta.AddTask(ctx, seedTask))

	// Restart DataCoord: reload CopyMeta, wire real GlobalTaskScheduler + Checker + Inspector.
	reloadedMeta, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	reloadedTask := reloadedMeta.GetTask(ctx, 84001).(*Task)
	require.Equal(t, taskcommon.InProgress, reloadedTask.GetTaskState())

	var droppedVersions []int64
	var dropMu sync.Mutex
	var queryCount atomic.Int32
	cluster := &stubCopyCluster{
		queryFn: func(nodeID int64, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			require.EqualValues(t, 42, nodeID)
			queryCount.Add(1)
			return &datapb.QueryCopySegmentResponse{
				TaskID:      req.GetTaskID(),
				TaskVersion: req.GetTaskVersion(),
				State:       datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			}, nil
		},
	}
	var dropAttemptCalls atomic.Int32
	dropPatch := mockey.Mock((*stubCopyCluster).DropCopySegmentAttempt).To(
		func(_ *stubCopyCluster, nodeID int64, req *datapb.DropCopySegmentRequest) error {
			require.EqualValues(t, 42, nodeID)
			require.EqualValues(t, 84001, req.GetTaskID())
			dropMu.Lock()
			droppedVersions = append(droppedVersions, req.GetTaskVersion())
			dropMu.Unlock()
			dropAttemptCalls.Add(1)
			return nil
		},
	).Build()
	defer dropPatch.UnPatch()

	sched := task2.NewGlobalTaskScheduler(ctx, cluster)
	inspector := NewCopySegmentInspector(ctx, m, reloadedMeta, sched).(*Inspector)
	inspector.ReloadFromMeta()
	sched.Start()
	defer sched.Stop()

	// Wait until GlobalTaskScheduler has polled QueryCopySegment at least once
	// and observed the running worker (InProgress).
	require.Eventually(t, func() bool { return queryCount.Load() >= 1 }, 5*time.Second, 10*time.Millisecond)

	// Real Checker.CheckFailedJob wired with ReleaseCopyTask must cancel the
	// running worker with the exact TaskVersion instead of re-enqueueing forever.
	checker := NewCopySegmentChecker(ctx, m, nil, nil, reloadedMeta).(*Checker)
	defer checker.Close()
	checker.CollectionRestorer = noopCollectionRestorer{}
	checker.ReleaseCopyTask = func(tk CopySegmentTask) {
		ReleaseCopyTask(sched, cluster, tk)
	}

	require.False(t, checker.CheckFailedJob(reloadedMeta.GetJob(ctx, 8400)),
		"first pass releases worker and sets CleanupRequired=true, so cleanup still needs to run")
	require.Equal(t, int32(1), dropAttemptCalls.Load())
	dropMu.Lock()
	require.Equal(t, []int64{3}, droppedVersions)
	dropMu.Unlock()

	updated := reloadedMeta.GetTask(ctx, 84001)
	require.EqualValues(t, meta.NullNodeID, updated.GetNodeId())
	require.True(t, updated.GetCleanupRequired())
	require.Equal(t, taskcommon.Failed, updated.GetTaskState())
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 8401).GetState())

	// Once segment metadata is retired by GC, CleanupRejectedCopy deletes the
	// prefix and clears CleanupRequired, allowing CheckFailedJob + checkGC to finish.
	require.NoError(t, m.DropSegment(ctx, 8401))
	require.NoError(t, CleanupRejectedCopy(ctx, updated, m, reloadedMeta))
	exists, err := m.ChunkManager.Exist(ctx, prefix+"artifact")
	require.NoError(t, err)
	require.False(t, exists)
	require.False(t, reloadedMeta.GetTask(ctx, 84001).GetCleanupRequired())
	require.True(t, checker.CheckFailedJob(reloadedMeta.GetJob(ctx, 8400)))
}
