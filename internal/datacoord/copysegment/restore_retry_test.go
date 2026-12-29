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
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newForwardRetryTestJob(t *testing.T) (*Task, CopySegmentMeta, *meta.Meta, *Job) {
	t.Helper()
	task := CreateTestCopyTask(100, 2001).(*Task)
	task.Task.Load().NodeId = 42
	copies, m := NewCopySegmentTaskTestMeta(t, task)
	task.CopyMeta, task.Meta = copies, m
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CreatesCollection = true
	job.IdMappings = task.GetIdMappings()
	job.TotalSegments = int64(len(job.IdMappings))
	job.TimeoutTs = CopyJobTimeoutTs(-time.Hour)
	require.NoError(t, copies.AddJob(t.Context(), job))
	require.NoError(t, m.AddSegment(t.Context(), NewTestCopySegment(2001)))
	return task, copies, m, job
}

func TestRestoreRetryWorkerFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		permanent bool
	}{
		{"legacy reason only", nil, false},
		{"storage unavailable", merr.ErrServiceUnavailable, false},
		{"unclassified system error", merr.ErrIoFailed, false},
		{"worker upgrade", merr.ErrServiceUnimplemented, false},
		{"corrupt source", merr.ErrDataIntegrity, true},
		{"permanent manifest", merr.WrapErrDataIntegrity(merr.WrapErrStorage(objectstorage.ErrLoonPermanent, "read"), "permanent storage manifest error"), true},
		{"transient manifest", merr.WrapErrStorage(objectstorage.ErrLoonTransient, "read"), false},
		{"bare transient", objectstorage.ErrLoonTransient, false},
		{"storage error", merr.ErrStorage, false},
		{"missing source object", merr.ErrIoKeyNotFound, true},
		{"missing snapshot", merr.ErrSnapshotNotFound, true},
		{"invalid credentials", merr.ErrIoInvalidCredentials, true},
		{"source access denied", merr.ErrIoPermissionDenied, true},
		{"internal system error", merr.ErrServiceInternal, false},
		{"invalid source", merr.WrapErrParameterInvalidMsg("bad source"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey(tc.name, t, func() {
				task, copies, _, job := newForwardRetryTestJob(t)
				response := &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskFailed, Reason: tc.name}
				if tc.err != nil {
					response.FailureStatus = merr.Status(tc.err)
				}
				encoded, err := proto.Marshal(response)
				require.NoError(t, err)
				response = &datapb.QueryCopySegmentResponse{}
				require.NoError(t, proto.Unmarshal(encoded, response))
				mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(response, nil).Build()
				drops := 0
				mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).To(func(_ *copySegmentClusterMock, _ int64, _ *datapb.DropCopySegmentRequest) error { drops++; return nil }).Build()
				task.QueryTaskOnWorker(&copySegmentClusterMock{})
				if tc.permanent {
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(t.Context(), job.JobId).GetState())
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState())
					require.Zero(t, drops)
				} else {
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
					require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
					require.EqualValues(t, meta.NullNodeID, task.GetNodeId())
					require.Equal(t, 1, drops)
				}
			})
		})
	}
}

func TestRestoreRetryWaitsForWorkerRemoval(t *testing.T) {
	mockey.PatchConvey("failed attempt must be removed before reset", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskFailed}, nil).Build()
		patch := mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).Return(merr.ErrServiceUnavailable).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
		patch.UnPatch()
		mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).Return(nil).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
	})
}

func TestRestoreRetryCompletedMetadata(t *testing.T) {
	mockey.PatchConvey("same completed result survives transient catalog failure and recovery", t, func() {
		task, copies, m, job := newForwardRetryTestJob(t)
		response := &datapb.QueryCopySegmentResponse{
			State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 2001, Binlogs: MakeTestCopySegmentBinlogs()}},
		}
		mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(response, nil).Build()
		patch := mockey.Mock((*meta.Meta).UpdateSegmentsInfoWithoutNotify).Return([]*meta.SegmentInfo(nil), merr.ErrServiceUnavailable).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.True(t, task.GetCleanupRequired())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
		patch.UnPatch()
		recovered, err := NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		task = recovered.GetTask(t.Context(), task.GetTaskId()).(*Task)
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, task.GetState())
		require.False(t, task.GetCleanupRequired())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2001).GetState())
	})
}

func TestRestoreRetryIgnoresElapsedTimeout(t *testing.T) {
	task, copies, m, job := newForwardRetryTestJob(t)
	checker := &Checker{Ctx: t.Context(), Meta: m, CopyMeta: copies, CollectionRestorer: noopCollectionRestorer{}}
	checker.checkJobs()
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
}

func TestRestoreRetryUnsupportedWorkerDispatch(t *testing.T) {
	mockey.PatchConvey("rolling upgrade retries an unsupported worker", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		require.NoError(t, copies.UpdateJob(t.Context(), job.JobId, func(j CopySegmentJob) { j.(*Job).External = true }))
		require.NoError(t, copies.UpdateTask(t.Context(), task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending)))
		mockey.Mock(AssembleCopySegmentRequest).Return(&datapb.CopySegmentRequest{TaskID: task.GetTaskId()}, nil).Build()
		patch := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(merr.ErrServiceUnimplemented).Build()
		task.CreateTaskOnWorker(42, &copySegmentClusterMock{}, task.GetTaskResource())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
		patch.UnPatch()
		mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(nil).Build()
		task.CreateTaskOnWorker(42, &copySegmentClusterMock{}, task.GetTaskResource())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
		require.EqualValues(t, 42, task.GetNodeId())
	})
}

func TestRestoreRetryUnsafeLostResultRequiresManualIntervention(t *testing.T) {
	mockey.PatchConvey("lost worker cannot recreate a partially installed result", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		require.NoError(t, copies.UpdateTask(t.Context(), task.GetTaskId(), UpdateCopyTaskCleanup(true)))
		mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(nil, merr.ErrNodeNotFound).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(t.Context(), job.JobId).GetState())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState())
		require.True(t, task.GetCleanupRequired())
	})
}

func TestRestoreRetryCannotRedispatchAdmittedFailure(t *testing.T) {
	mockey.PatchConvey("failed worker cannot overwrite an admitted result", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		require.NoError(t, copies.UpdateTask(t.Context(), task.GetTaskId(), UpdateCopyTaskCleanup(true)))
		mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskFailed}, nil).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(t.Context(), job.JobId).GetState())
		require.Contains(t, task.GetReason(), "manual intervention")
	})
}

func TestRestoreRetryRescheduleSaveFailure(t *testing.T) {
	mockey.PatchConvey("failed reset is recovered from a confirmed missing worker", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		query := mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskFailed}, nil).Build()
		mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).Return(nil).Build()
		save := mockey.Mock((*Meta).UpdateTask).Return(merr.ErrServiceUnavailable).Build()
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
		save.UnPatch()
		query.Return(nil, merr.ErrNodeNotFound)
		task.QueryTaskOnWorker(&copySegmentClusterMock{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(t.Context(), job.JobId).GetState())
	})
}

func TestRestoreRegistrationFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		err       error
		permanent bool
	}{
		{merr.ErrServiceUnavailable, false},
		{merr.ErrDataIntegrity, true},
		{objectstorage.ErrLoonPermanent, true},
		{merr.WrapErrStorage(objectstorage.ErrLoonPermanent, "read"), true},
		{objectstorage.ErrLoonTransient, false},
		{merr.WrapErrStorage(objectstorage.ErrLoonTransient, "read"), false},
		{merr.ErrStorage, false},
		{errors.Join(objectstorage.ErrLoonPermanent, objectstorage.ErrLoonTransient), false},
	} {
		sourceErr := tc.err
		require.Equal(t, tc.permanent, IsPermanentSnapshotError(sourceErr))
		mockey.PatchConvey("dispatch "+sourceErr.Error(), t, func() {
			task, copies, _, job := newForwardRetryTestJob(t)
			require.NoError(t, copies.UpdateTask(t.Context(), task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending)))
			mockey.Mock(AssembleCopySegmentRequest).Return(nil, sourceErr).Build()
			task.CreateTaskOnWorker(42, &copySegmentClusterMock{}, task.GetTaskResource())
			expected := datapb.CopySegmentJobState_CopySegmentJobExecuting
			if tc.permanent {
				expected = datapb.CopySegmentJobState_CopySegmentJobFailed
			}
			require.Equal(t, expected, copies.GetJob(t.Context(), job.JobId).GetState())
		})
		mockey.PatchConvey(sourceErr.Error(), t, func() {
			_, copies, m, job := newForwardRetryTestJob(t)
			require.NoError(t, copies.UpdateJob(t.Context(), job.JobId, UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobPending)))
			checker := &Checker{Ctx: t.Context(), Meta: m, CopyMeta: copies}
			mockey.Mock((*Checker).checkRestoreTarget).Return(true).Build()
			mockey.Mock((*Checker).registerRestoreSegments).Return(sourceErr).Build()
			checker.checkPendingJob(copies.GetJob(t.Context(), job.JobId))
			expected := datapb.CopySegmentJobState_CopySegmentJobPending
			if tc.permanent {
				expected = datapb.CopySegmentJobState_CopySegmentJobFailed
			}
			require.Equal(t, expected, copies.GetJob(t.Context(), job.JobId).GetState())
		})
	}
}

func TestCopyAttemptDispatchFence(t *testing.T) {
	mockey.PatchConvey("persist assignments and fresh index directories before dispatch", t, func() {
		ctx := t.Context()
		task, job := newAvroAssembleFixture(ctx, 1)
		job.CreatesCollection = true
		job.State = datapb.CopySegmentJobState_CopySegmentJobExecuting
		job.IdMappings = task.GetIdMappings()
		job.SnapshotCache.data.Segments[0].IndexFiles = []*indexpb.IndexFilePathInfo{{BuildID: 3001, FieldID: 100, IndexID: 1001}}
		task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskPending
		task.Task.Load().NodeId = meta.NullNodeID
		copies, mt := NewCopySegmentTaskTestMeta(t, task)
		task.Alloc = &EmbeddedAllocator{}
		task.SnapshotMeta = &snapshotReadTarget{}
		require.NoError(t, copies.AddJob(ctx, job))
		require.NoError(t, mt.AddSegment(ctx, NewTestCopySegment(2001)))
		mockey.Mock(meta.CreateStorageConfig).Return(&indexpb.StorageConfig{RootPath: "files"}).Build()
		var next int64 = 9000
		mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) { next++; return next, nil }).Build()
		cluster := &copySegmentClusterMock{}
		var dispatched int64
		mockey.Mock((*copySegmentClusterMock).CreateCopySegment).To(func(_ *copySegmentClusterMock, node int64, req *datapb.CopySegmentRequest, collection int64, external bool, _ taskcommon.Resource) error {
			dispatched++
			require.EqualValues(t, 100, collection)
			require.False(t, external)
			require.Equal(t, dispatched, req.GetTaskVersion())
			require.EqualValues(t, 2001, req.GetTargets()[0].GetSegmentId())
			require.Equal(t, 9000+dispatched, req.GetTargets()[0].GetNewBuildIds()[3001])
			recovered, err := NewCopySegmentMeta(ctx, mt.Catalog, mt, nil, nil, nil)
			require.NoError(t, err)
			saved := recovered.GetTask(ctx, task.GetTaskId()).(*Task)
			require.Equal(t, dispatched, saved.GetTaskVersion())
			require.Equal(t, node, saved.GetNodeId())
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, saved.GetState())
			require.EqualValues(t, 2001, recovered.GetJob(ctx, 100).GetIdMappings()[0].GetTargetSegmentId())
			prefixes := strings.Join(saved.GetCleanupPrefixes(), ",")
			if dispatched == 1 {
				require.Contains(t, prefixes, "9001")
				return merr.ErrServiceUnavailable
			}
			require.NotContains(t, prefixes, "9001")
			require.Contains(t, prefixes, "9002")
			return nil
		}).Build()
		task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState(), "an ambiguous create error must query this assignment")
		task.CreateTaskOnWorker(43, cluster, task.GetTaskResource())
		require.EqualValues(t, 1, dispatched)
		var workerVersion int64 = 2
		query := mockey.Mock((*copySegmentClusterMock).QueryCopySegment).To(func(_ *copySegmentClusterMock, node int64, req *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			require.Equal(t, task.GetTaskVersion(), req.GetTaskVersion())
			require.Equal(t, task.GetNodeId(), node)
			return &datapb.QueryCopySegmentResponse{TaskVersion: workerVersion, State: datapb.CopySegmentTaskState_CopySegmentTaskFailed, FailureStatus: merr.Status(merr.ErrServiceUnavailable)}, nil
		}).Build()
		drops := mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).To(func(_ *copySegmentClusterMock, node int64, req *datapb.DropCopySegmentRequest) error {
			require.Equal(t, task.GetNodeId(), node)
			require.Equal(t, task.GetTaskVersion(), req.GetTaskVersion())
			require.Equal(t, task.GetTaskId(), req.GetTaskID())
			return nil
		}).Build()
		task.QueryTaskOnWorker(cluster)
		require.Zero(t, drops.Times())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
		workerVersion = 1
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, 1, drops.Times())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
		task.CreateTaskOnWorker(43, cluster, task.GetTaskResource())
		require.EqualValues(t, 2, dispatched)
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, 1, drops.Times(), "late failure belongs to the first assignment")
		require.Equal(t, 3, query.Times())
		require.EqualValues(t, 43, task.GetNodeId())
		task.DropTaskOnWorker(cluster)
		require.Equal(t, 2, drops.Times())
		require.EqualValues(t, meta.NullNodeID, task.GetNodeId())
	})
}

func TestCopyAttemptPersistenceFailure(t *testing.T) {
	mockey.PatchConvey("a failed durable assignment cannot create a worker task", t, func() {
		task, copies, _, _ := newForwardRetryTestJob(t)
		require.NoError(t, copies.UpdateTask(t.Context(), task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending), UpdateCopyTaskIndexWriteToManifest(false)))
		mockey.Mock(AssembleCopySegmentRequest).Return(&datapb.CopySegmentRequest{TaskID: task.GetTaskId()}, nil).Build()
		mockey.Mock((*Meta).UpdateTask).Return(merr.ErrServiceUnavailable).Build()
		send := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(nil).Build()
		task.CreateTaskOnWorker(42, &copySegmentClusterMock{}, task.GetTaskResource())
		require.Zero(t, send.Times())
		require.Zero(t, task.GetTaskVersion())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
	})
}

func TestRestoreFailurePublicationAndGC(t *testing.T) {
	mockey.PatchConvey("failure survives restart and retention until published and released", t, func() {
		ctx := t.Context()
		checker, job := newRestoreTargetDropChecker(t, datapb.CopySegmentJobState_CopySegmentJobFailed, false)
		task := checker.CopyMeta.GetTasksByJobID(ctx, job.GetJobId())[0]
		require.NoError(t, checker.CopyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskNodeID(42)))
		require.NoError(t, checker.Meta.AddSegment(ctx, NewTestCopySegment(2001)))
		lookup := mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(false, merr.ErrServiceUnavailable).Build()
		fail := mockey.Mock((*restoreCollectionTarget).FailRestoreCollection).Return(merr.ErrServiceUnavailable).Build()
		pending := mockey.Mock(broadcast.HasPendingBroadcast).Return(true).Build()
		stops := 0
		checker.ReleaseCopyTask = func(tk CopySegmentTask) {
			stops++
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, tk.GetState())
			require.NoError(t, checker.CopyMeta.UpdateTask(ctx, tk.GetTaskId(), UpdateCopyTaskNodeID(meta.NullNodeID)))
		}
		checker.checkGC(job)
		require.Zero(t, fail.Times())
		lookup.Return(false, nil)
		checker.checkGC(job)
		require.Equal(t, 1, fail.Times())
		require.NotNil(t, checker.CopyMeta.GetJob(ctx, job.GetJobId()))
		require.Equal(t, commonpb.SegmentState_Importing, checker.Meta.GetSegment(ctx, 2001).GetState())
		require.Zero(t, stops)
		fail.Return(nil)
		checker.checkGC(job)
		require.Equal(t, 1, stops)
		require.Equal(t, commonpb.SegmentState_Dropped, checker.Meta.GetSegment(ctx, 2001).GetState())
		require.NoError(t, checker.Meta.DropSegment(ctx, 2001))
		checker.checkGC(job)
		require.NotNil(t, checker.CopyMeta.GetJob(ctx, job.GetJobId()), "pending restore replay still needs the original job")
		pending.Return(false)
		checker.checkGC(job)
		require.Nil(t, checker.CopyMeta.GetJob(ctx, job.GetJobId()))
	})
	mockey.PatchConvey("a dropped target skips the failed-state transition", t, func() {
		checker, job := newRestoreTargetDropChecker(t, datapb.CopySegmentJobState_CopySegmentJobFailed, true)
		require.NoError(t, checker.CopyMeta.UpdateTask(t.Context(), 1001, UpdateCopyTaskNodeID(meta.NullNodeID)))
		mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(true, nil).Build()
		fail := mockey.Mock((*restoreCollectionTarget).FailRestoreCollection).Return(nil).Build()
		require.True(t, checker.CheckFailedJob(job))
		require.Zero(t, fail.Times())
	})
}

func TestTerminalCopyRetainsAssignmentUntilDropConfirmed(t *testing.T) {
	mockey.PatchConvey("completed assignment survives a lost drop reply", t, func() {
		task, copies, m, job := newForwardRetryTestJob(t)
		ctx := t.Context()
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
		require.NoError(t, copies.UpdateJob(ctx, job.GetJobId(), UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted), func(j CopySegmentJob) { j.(*Job).CleanupTs = 0 }))
		cluster := &copySegmentClusterMock{}
		checker := &Checker{Ctx: ctx, Meta: m, CopyMeta: copies, ReleaseCopyTask: func(tk CopySegmentTask) { tk.DropTaskOnWorker(cluster) }}
		drop := mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).Return(merr.ErrServiceUnavailable).Build()
		checker.checkGC(copies.GetJob(ctx, job.GetJobId()))
		require.EqualValues(t, 42, task.GetNodeId())
		require.NotNil(t, copies.GetTask(ctx, task.GetTaskId()))
		require.Equal(t, 1, drop.Times())
		drop.Return(merr.ErrNodeNotFound)
		checker.checkGC(copies.GetJob(ctx, job.GetJobId()))
		require.EqualValues(t, meta.NullNodeID, task.GetNodeId())
		require.Equal(t, 1, drop.Times())
		require.Nil(t, copies.GetJob(ctx, job.GetJobId()))
	})
	mockey.PatchConvey("no prefix cleanup before the worker is drained", t, func() {
		task, copies, m, _ := newForwardRetryTestJob(t)
		ctx := t.Context()
		require.NoError(t, m.DropSegment(ctx, 2001))
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), appendCopyTaskCleanupPrefixes([]string{"owned/"}), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed)))
		require.NoError(t, CleanupRejectedCopy(ctx, task, m, copies))
		require.False(t, task.GetCleanupRequired())
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskNodeID(meta.NullNodeID)))
		require.True(t, task.GetCleanupRequired())
		require.ErrorIs(t, CleanupRejectedCopy(ctx, task, m, copies), merr.ErrServiceUnavailable)
	})
}

func TestCopyAttemptPreDispatchFailure(t *testing.T) {
	mockey.PatchConvey("placement, assembly and cleanup must all succeed before assigning an attempt", t, func() {
		task, copies, _, job := newForwardRetryTestJob(t)
		ctx := t.Context()
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending), UpdateCopyTaskNodeID(meta.NullNodeID)))
		send := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(nil).Build()
		assemble := mockey.Mock(AssembleCopySegmentRequest).Return(nil, merr.ErrServiceUnavailable).Build()
		dispatch := func() {
			task.CreateTaskOnWorker(42, &copySegmentClusterMock{}, task.GetTaskResource())
			require.Zero(t, send.Times())
			require.Zero(t, task.GetTaskVersion())
			require.EqualValues(t, meta.NullNodeID, task.GetNodeId())
		}
		save := mockey.Mock((*Meta).UpdateTask).Return(merr.ErrServiceUnavailable).Build()
		dispatch()
		require.Zero(t, assemble.Times())
		save.UnPatch()
		dispatch()
		require.Equal(t, 1, assemble.Times())
		assemble.Return(&datapb.CopySegmentRequest{TaskID: task.GetTaskId()}, nil)
		cleanup := mockey.Mock((*Task).PrepareCopyCleanup).Return(merr.ErrServiceUnavailable).Build()
		dispatch()
		require.Equal(t, 1, cleanup.Times())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, job.JobId).GetState())
		assemble.Return(nil, merr.ErrDataIntegrity)
		dispatch()
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(ctx, job.JobId).GetState())
	})
}

func TestRestoreFailureCleanupRetries(t *testing.T) {
	mockey.PatchConvey("each failed cleanup step keeps the durable job for another tick", t, func() {
		ctx := t.Context()
		checker, job := newRestoreTargetDropChecker(t, datapb.CopySegmentJobState_CopySegmentJobFailed, false)
		checker.Compactions = &compaction.Inspector{}
		copies := checker.CopyMeta
		require.NoError(t, copies.UpdateJob(ctx, job.GetJobId(), func(j CopySegmentJob) {
			j.(*Job).RestoreCompactionPlans = map[string]int64{"v1/-1": 77}
		}))
		job = copies.GetJob(ctx, job.GetJobId())
		require.NoError(t, copies.UpdateTask(ctx, 1001, UpdateCopyTaskNodeID(meta.NullNodeID)))
		require.NoError(t, checker.Meta.AddSegment(ctx, NewTestCopySegment(2001)))
		mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(true, nil).Build()
		mockey.Mock(broadcast.HasPendingBroadcast).Return(false).Build()
		cancel := mockey.Mock((*compaction.Inspector).AbortRestoreCompactions).Return(merr.ErrServiceUnavailable).Build()
		retry := func() {
			checker.checkGC(job)
			require.NotNil(t, copies.GetJob(ctx, job.GetJobId()))
		}
		for _, step := range []any{(*meta.Meta).AbortProducerChange, (*Meta).UpdateTask} {
			patch := mockey.Mock(step).Return(merr.ErrServiceUnavailable).Build()
			retry()
			require.Equal(t, 1, patch.Times())
			patch.UnPatch()
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, copies.GetTask(ctx, 1001).GetState())
		}
		retry()
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copies.GetTask(ctx, 1001).GetState())
		require.Equal(t, commonpb.SegmentState_Importing, checker.Meta.GetSegment(ctx, 2001).GetState())
		cancel.Return(nil)
		retire := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Return(merr.ErrServiceUnavailable).Build()
		retry()
		require.Equal(t, 1, retire.Times())
		retire.UnPatch()
		retry()
		require.Equal(t, commonpb.SegmentState_Dropped, checker.Meta.GetSegment(ctx, 2001).GetState())
		require.NoError(t, checker.Meta.DropSegment(ctx, 2001))
		removeTask := mockey.Mock((*Meta).RemoveTask).Return(merr.ErrServiceUnavailable).Build()
		retry()
		require.NotNil(t, copies.GetTask(ctx, 1001))
		removeTask.UnPatch()
		removeJob := mockey.Mock((*Meta).RemoveJob).Return(merr.ErrServiceUnavailable).Build()
		retry()
		require.Nil(t, copies.GetTask(ctx, 1001))
		removeJob.UnPatch()
		checker.checkGC(job)
		require.Nil(t, copies.GetJob(ctx, job.GetJobId()))
	})
}

func TestRestoreDropDrainsCurrentTick(t *testing.T) {
	mockey.PatchConvey("drop cancels an active worker and retires its segments in the same checker pass", t, func() {
		ctx := t.Context()
		checker, job := newRestoreTargetDropChecker(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, false)
		require.NoError(t, checker.Meta.AddSegment(ctx, NewTestCopySegment(2001)))
		require.NoError(t, checker.CopyMeta.UpdateTask(ctx, 1001, UpdateCopyTaskNodeID(42)))
		mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(true, nil).Build()
		unpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).Return(int64(0), "", 0, nil).Build()
		released := 0
		checker.ReleaseCopyTask = func(tk CopySegmentTask) {
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, checker.CopyMeta.GetJob(ctx, job.GetJobId()).GetState())
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, tk.GetState())
			released++
			require.NoError(t, checker.CopyMeta.UpdateTask(ctx, tk.GetTaskId(), UpdateCopyTaskNodeID(meta.NullNodeID)))
		}
		require.False(t, checker.checkRestoreTarget(job))
		require.Equal(t, 1, released)
		require.Equal(t, 1, unpin.Times())
		require.Equal(t, commonpb.SegmentState_Dropped, checker.Meta.GetSegment(ctx, 2001).GetState())
		require.False(t, checker.checkRestoreTarget(job))
		require.Equal(t, 1, released)
		require.Equal(t, 1, unpin.Times())
	})
}

func TestRestorePendingJobRecoversTaskBinding(t *testing.T) {
	mockey.PatchConvey("partial dispatch setup preserves one durable mapping across restart", t, func() {
		ctx := t.Context()
		task, copies, m, job := newForwardRetryTestJob(t)
		require.NoError(t, copies.RemoveTask(ctx, task.GetTaskId()))
		require.NoError(t, copies.UpdateJob(ctx, job.JobId, UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobPending)))
		c := &Checker{Ctx: ctx, Meta: m, CopyMeta: copies, alloc: &restoreAllocatorTarget{}, CollectionRestorer: &restoreCollectionTarget{}}
		mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(false, nil).Build()
		register := mockey.Mock((*Checker).registerRestoreSegments).Return(merr.ErrDataIntegrity).Build()
		save := mockey.Mock((*Meta).UpdateJobStateAndReleaseRef).Return(merr.ErrServiceUnavailable).Build()
		pending := copies.GetJob(ctx, job.JobId)
		c.checkPendingJob(pending)
		require.Equal(t, 1, save.Times())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobPending, copies.GetJob(ctx, job.JobId).GetState())
		save.UnPatch()
		register.Return(nil)
		alloc := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), merr.ErrServiceUnavailable).Build()
		c.checkPendingJob(pending)
		require.Empty(t, copies.GetTasksByJobID(ctx, job.JobId))
		alloc.Return(int64(4001), nil)
		add := mockey.Mock((*Meta).AddTask).Return(merr.ErrServiceUnavailable).Build()
		c.checkPendingJob(pending)
		require.Empty(t, copies.GetTasksByJobID(ctx, job.JobId))
		add.UnPatch()
		start := mockey.Mock((*Meta).UpdateJobInState).Return(false, merr.ErrServiceUnavailable).Build()
		c.checkPendingJob(pending)
		require.Len(t, copies.GetTasksByJobID(ctx, job.JobId), 1)
		start.UnPatch()
		recovered, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		c.CopyMeta = recovered
		c.checkPendingJob(recovered.GetJob(ctx, job.JobId))
		require.Equal(t, 2, alloc.Times())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, recovered.GetJob(ctx, job.JobId).GetState())
		tasks := recovered.GetTasksByJobID(ctx, job.JobId)
		require.Len(t, tasks, 1)
		require.EqualValues(t, 4001, tasks[0].GetTaskId())
		require.EqualValues(t, 2001, tasks[0].GetIdMappings()[0].GetTargetSegmentId())
		require.Zero(t, tasks[0].GetTaskVersion())
	})
}

func TestAmbiguousDropCooldown(t *testing.T) {
	paramtable.Init()
	ttl := &paramtable.Get().CommonCfg.SessionTTL
	for _, tc := range []struct {
		seconds string
		want    time.Duration
	}{
		{"60", 65 * time.Second},
		{"15", 35 * time.Second},
	} {
		t.Run(tc.seconds, func(t *testing.T) {
			old := ttl.SwapTempValue(tc.seconds)
			defer ttl.SwapTempValue(old)

			task := CreateTestCopyTask(100, 2001).(*Task)
			task.Task.Load().TaskVersion = 1
			task.CopyMeta, task.Meta = NewCopySegmentTaskTestMeta(t, task)
			start := time.Now()
			task.resetLostAttempt("lost worker", true)
			require.WithinRange(t, task.retryNotBefore, start.Add(tc.want), time.Now().Add(tc.want))

			start = time.Now()
			recovered, err := NewCopySegmentMeta(t.Context(), task.Meta.Catalog, task.Meta, nil, nil, nil)
			require.NoError(t, err)
			pending := recovered.GetTask(t.Context(), task.GetTaskId()).(*Task)
			require.WithinRange(t, pending.retryNotBefore, start.Add(tc.want), time.Now().Add(tc.want))
		})
	}
}

func TestCopyAttemptMissingWorkerFence(t *testing.T) {
	for _, tc := range []struct {
		name              string
		queryErr, dropErr error
	}{
		{"late registration", merr.ErrImportSysFailed, nil},
		{"lost session after restart", merr.ErrNodeNotFound, nil},
		{"lost during drop", merr.ErrImportSysFailed, merr.ErrNodeNotFound},
		{"unknown drop", merr.ErrImportSysFailed, merr.ErrImportSysFailed},
	} {
		mockey.PatchConvey(tc.name, t, func() {
			ctx := t.Context()
			task, copies, mt, _ := newForwardRetryTestJob(t)
			id := task.GetTaskId()
			require.NoError(t, copies.UpdateTask(ctx, id, func(current CopySegmentTask) { current.(*Task).Task.Load().TaskVersion = 7 }))
			reload := func() *Task {
				recovered, err := NewCopySegmentMeta(ctx, mt.Catalog, mt, nil, nil, nil)
				require.NoError(t, err)
				return recovered.GetTask(ctx, id).(*Task)
			}
			task = reload()
			cluster := &copySegmentClusterMock{}
			mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(nil, tc.queryErr).Build()
			var calls int
			mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).To(func(node int64, req *datapb.DropCopySegmentRequest) error {
				calls++
				require.EqualValues(t, 42, node)
				require.EqualValues(t, 7, req.GetTaskVersion())
				require.Equal(t, id, req.GetTaskID())
				require.EqualValues(t, 42, task.GetNodeId())
				if calls == 1 {
					return merr.ErrServiceUnavailable
				}
				return tc.dropErr
			}).Build()
			task.QueryTaskOnWorker(cluster)
			if tc.queryErr == merr.ErrImportSysFailed {
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, task.GetState())
				require.EqualValues(t, 42, task.GetNodeId())
				task.QueryTaskOnWorker(cluster)
				require.Equal(t, 2, calls)
			} else {
				require.Zero(t, calls)
			}
			require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
			require.EqualValues(t, meta.NullNodeID, task.GetNodeId())
			mockey.Mock(AssembleCopySegmentRequest).Return(&datapb.CopySegmentRequest{TaskID: id}, nil).Build()
			send := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(nil).Build()
			if tc.queryErr == merr.ErrNodeNotFound || tc.dropErr != nil {
				require.Greater(t, ambiguousDropCooldownDuration(), 30*time.Second)
				for _, pending := range []*Task{task, reload()} {
					require.True(t, pending.retryNotBefore.After(time.Now()))
					pending.CreateTaskOnWorker(43, cluster, pending.GetTaskResource())
					require.Zero(t, send.Times())
				}
				task.retryNotBefore = time.Now().Add(-time.Second)
			} else {
				require.True(t, task.retryNotBefore.IsZero())
			}
			task.CreateTaskOnWorker(43, cluster, task.GetTaskResource())
			require.Equal(t, 1, send.Times())
			require.EqualValues(t, 8, task.GetTaskVersion())
		})
	}
}

func TestCopyAttemptBoundedCleanup(t *testing.T) {
	for _, scenario := range []string{"confirmed", "abandoned"} {
		mockey.PatchConvey(scenario, t, func() {
			ctx := t.Context()
			task, copies, mt, _ := newForwardRetryTestJob(t)
			require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending), UpdateCopyTaskNodeID(meta.NullNodeID)))
			root := t.TempDir()
			mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))
			cluster := &copySegmentClusterMock{}
			mockey.Mock(AssembleCopySegmentRequest).To(func(CopySegmentTask, CopySegmentJob) (*datapb.CopySegmentRequest, error) {
				build := task.GetTaskVersion() + 1
				return &datapb.CopySegmentRequest{
					TaskID: task.GetTaskId(), StorageConfig: &indexpb.StorageConfig{RootPath: root},
					Sources: []*datapb.CopySegmentSource{{IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 1, IndexVersion: 1, IndexStorePathVersion: indexpb.IndexStorePathVersion(build % 3)}}}},
					Targets: []*datapb.CopySegmentTarget{{CollectionId: 100, PartitionId: 10, SegmentId: 2001, NewBuildIds: map[int64]int64{1: build}}},
				}, nil
			}).Build()
			send := mockey.Mock((*copySegmentClusterMock).CreateCopySegment).Return(nil).Build()
			var dropErr error
			if scenario == "abandoned" {
				dropErr = merr.ErrNodeNotFound
			}
			mockey.Mock((*copySegmentClusterMock).DropCopySegmentAttempt).Return(dropErr).Build()
			var first string
			for i := 1; i <= 100; i++ {
				if i == maxAbandonedIndexPrefixes+2 && dropErr != nil {
					failure := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).Return(merr.ErrServiceUnavailable).Build()
					task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
					require.Equal(t, i-1, send.Times())
					require.Equal(t, 1, failure.Times())
					require.Contains(t, task.GetCleanupPrefixes(), first)
					failure.UnPatch()
				}
				task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
				require.Equal(t, i, send.Times())
				require.LessOrEqual(t, len(task.GetCleanupPrefixes()), maxAbandonedIndexPrefixes+5)
				if i == 1 {
					for prefix := range task.attemptIndexPrefixes {
						first = prefix
					}
					require.NotEmpty(t, first)
					if dropErr != nil {
						require.NoError(t, mt.ChunkManager.Write(ctx, first+"owned", []byte("old")))
						require.NoError(t, mt.ChunkManager.Write(ctx, root+"/insert_log/100/10/2001/data", []byte("keep")))
					}
				}
				task.retryFailedCopy(cluster, "retry")
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
				if dropErr == nil {
					require.True(t, task.retryNotBefore.IsZero())
					require.Len(t, task.GetCleanupPrefixes(), 4)
				} else {
					task.CreateTaskOnWorker(43, cluster, task.GetTaskResource())
					require.Equal(t, i, send.Times())
					task.retryNotBefore = time.Now().Add(-time.Second)
				}
			}
			require.NotContains(t, task.GetCleanupPrefixes(), first)
			if dropErr != nil {
				_, err := mt.ChunkManager.Read(ctx, first+"owned")
				require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
				data, err := mt.ChunkManager.Read(ctx, root+"/insert_log/100/10/2001/data")
				require.NoError(t, err)
				require.Equal(t, "keep", string(data))
			}
		})
	}
}

func TestDeterministicCompletedResultErrorsArePermanent(t *testing.T) {
	mockey.PatchConvey("out-of-plan V0 destinations and invalid summary results fail permanently without retry", t, func() {
		ctx := t.Context()
		task, copies, mt, _ := newForwardRetryTestJob(t)
		root := t.TempDir()
		mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))
		plannedPrefix := root + "/index_files/9001/1/"
		require.NoError(t, copies.UpdateTask(ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress),
			UpdateCopyTaskNodeID(42),
			func(ct CopySegmentTask) { ct.(*Task).Task.Load().CleanupPrefixes = []string{plannedPrefix} },
		))

		unplanned := []*datapb.CopySegmentResult{{
			SegmentId: 2001,
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
				1: {
					BuildId:               9999,
					Version:               1,
					IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
					IndexFilePaths:        []string{"key"},
				},
			},
		}}
		err := validateV0CopyDestinations(task, unplanned, mt)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.True(t, IsPermanentSnapshotError(err))

		escaped := []*datapb.CopySegmentResult{{
			SegmentId: 2001,
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
				1: {
					BuildId:               9001,
					Version:               1,
					IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
					IndexFilePaths:        []string{"../escape"},
				},
			},
		}}
		err = validateV0CopyDestinations(task, escaped, mt)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.True(t, IsPermanentSnapshotError(err))

		fixture := &CopySegmentTaskSuite{}
		fixture.SetT(t)
		_, _, indexMT, _ := fixture.newCopiedManifestResultFixture()
		im := testCopyIndexMeta(indexMT)
		missingManifestResult := &datapb.CopySegmentResult{
			SegmentId: 2001,
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
				1: {
					IndexName:      "vec_idx",
					BuildId:        5001,
					IndexFilePaths: []string{"index.bin"},
				},
			},
		}
		var summaries []*datapb.SegmentIndexSummary
		err = syncVectorScalarIndexesWithSummary(ctx, missingManifestResult, task, mt, im, copies, nil, &summaries)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.True(t, IsPermanentSnapshotError(err))

		seg := NewTestCopySegment(2001)
		seg.StorageVersion = storage.StorageV3
		mt.Segments.SetSegment(2001, seg)
		dupResult := &datapb.CopySegmentResult{
			SegmentId: 2001,
			IndexInfos: map[int64]*datapb.VectorScalarIndexInfo{
				1: {IndexName: "vec_idx", BuildId: 5001, IndexFilePaths: []string{"a"}},
				2: {IndexName: "vec_idx", BuildId: 5002, IndexFilePaths: []string{"b"}},
			},
		}
		err = syncVectorScalarIndexesWithSummary(ctx, dupResult, task, mt, im, copies, map[int64]int64{5001: 300, 5002: 300}, &summaries)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.True(t, IsPermanentSnapshotError(err))

		cluster := &copySegmentClusterMock{}
		mockey.Mock((*copySegmentClusterMock).QueryCopySegment).Return(&datapb.QueryCopySegmentResponse{
			State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: unplanned,
		}, nil).Build()
		task.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(ctx, task.GetJobId()).GetState())
	})
}
