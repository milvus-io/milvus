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

package externalrefresh

import (
	"context"
	"crypto/sha256"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func createMetaTestRefreshMeta(t *testing.T, jobs []*datapb.ExternalCollectionRefreshJob, tasks []*datapb.ExternalCollectionRefreshTask) *ExternalCollectionRefreshMeta {
	catalog := &StubCatalog{
		jobs:  jobs,
		tasks: tasks,
	}
	meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)
	return meta
}

func createMetaTestRefreshResultStore(t *testing.T) (*externalCollectionRefreshResultStore, *storage.LocalChunkManager) {
	chunkManager := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	return NewExternalCollectionRefreshResultStore(chunkManager), chunkManager
}

func TestExternalCollectionRefreshResultStore(t *testing.T) {
	ctx := context.Background()
	assert.Nil(t, NewExternalCollectionRefreshResultStore(nil))
	resultStore, chunkManager := createMetaTestRefreshResultStore(t)
	task := &datapb.ExternalCollectionRefreshTask{
		CollectionId: 100,
		JobId:        1,
		TaskId:       1001,
		Version:      3,
	}
	updatedSegment := &datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 7}

	resultRef, err := resultStore.Save(ctx, task, []int64{1, 2}, []*datapb.SegmentInfo{updatedSegment})
	assert.NoError(t, err)
	assert.Len(t, resultRef.checksum, sha256.Size)
	assert.Contains(t, resultRef.path, path.Join(externalRefreshTaskResultRoot, "100", "1", "1001", "3"))

	updatedSegment.NumOfRows = 99
	storedTask := &datapb.ExternalCollectionRefreshTask{
		CollectionId:   task.GetCollectionId(),
		JobId:          task.GetJobId(),
		TaskId:         task.GetTaskId(),
		Version:        task.GetVersion(),
		ResultPath:     resultRef.path,
		ResultChecksum: resultRef.checksum,
	}
	result, err := resultStore.Load(ctx, storedTask)
	assert.NoError(t, err)
	assert.Equal(t, []int64{1, 2}, result.GetKeptSegments())
	assert.Equal(t, int64(7), result.GetUpdatedSegments()[0].GetNumOfRows())
	cloneStoredTask := func() *datapb.ExternalCollectionRefreshTask {
		return proto.Clone(storedTask).(*datapb.ExternalCollectionRefreshTask)
	}

	t.Run("checksum_mismatch", func(t *testing.T) {
		checksum := append([]byte(nil), resultRef.checksum...)
		checksum[0] ^= 0xff
		corruptTask := cloneStoredTask()
		corruptTask.ResultChecksum = checksum

		_, err := resultStore.Load(ctx, corruptTask)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("identity_mismatch", func(t *testing.T) {
		foreignTask := cloneStoredTask()
		foreignTask.JobId = 2

		_, err := resultStore.Load(ctx, foreignTask)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("invalid_reference", func(t *testing.T) {
		emptyPathTask := cloneStoredTask()
		emptyPathTask.ResultPath = ""
		_, err := resultStore.Load(ctx, emptyPathTask)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)

		shortChecksumTask := cloneStoredTask()
		shortChecksumTask.ResultChecksum = []byte{1}
		_, err = resultStore.Load(ctx, shortChecksumTask)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("read_failed", func(t *testing.T) {
		missingTask := cloneStoredTask()
		missingTask.ResultPath = path.Join(chunkManager.RootPath(), "missing.pb")
		_, err := resultStore.Load(ctx, missingTask)
		assert.Error(t, err)
	})

	t.Run("invalid_proto", func(t *testing.T) {
		payload := []byte{0xff}
		checksum := sha256.Sum256(payload)
		invalidPath := path.Join(chunkManager.RootPath(), "invalid.pb")
		assert.NoError(t, chunkManager.Write(ctx, invalidPath, payload))
		invalidTask := cloneStoredTask()
		invalidTask.ResultPath = invalidPath
		invalidTask.ResultChecksum = checksum[:]

		_, err := resultStore.Load(ctx, invalidTask)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("marshal_failed", func(t *testing.T) {
		_, err := resultStore.Save(ctx, task, nil, []*datapb.SegmentInfo{{
			ManifestPath: string([]byte{0xff}),
		}})
		assert.ErrorIs(t, err, merr.ErrSerializationFailed)
	})

	t.Run("remove", func(t *testing.T) {
		assert.NoError(t, resultStore.Remove(ctx, ""))
		removeTask := &datapb.ExternalCollectionRefreshTask{
			CollectionId: 100,
			JobId:        3,
			TaskId:       3001,
			Version:      1,
		}
		removeRef, err := resultStore.Save(ctx, removeTask, nil, nil)
		assert.NoError(t, err)
		assert.NoError(t, resultStore.Remove(ctx, removeRef.path))
		exists, err := chunkManager.Exist(ctx, removeRef.path)
		assert.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("remove_failed", func(t *testing.T) {
		mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).
			Return(merr.WrapErrIoFailed("result", errors.New("remove failed"))).
			Build()
		defer mockRemove.UnPatch()

		err := resultStore.Remove(ctx, resultRef.path)
		assert.Error(t, err)
	})

	t.Run("remove_job_prefix_failed", func(t *testing.T) {
		mockRemovePrefix := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).
			Return(merr.WrapErrIoFailed("result", errors.New("remove prefix failed"))).
			Build()
		defer mockRemovePrefix.UnPatch()

		err := resultStore.RemoveJob(ctx, 100, 10)
		assert.Error(t, err)
	})

	t.Run("remove_job_root_failed", func(t *testing.T) {
		rootTask := &datapb.ExternalCollectionRefreshTask{
			CollectionId: 100,
			JobId:        10,
			TaskId:       10001,
			Version:      1,
		}
		rootRef, err := resultStore.Save(ctx, rootTask, nil, nil)
		assert.NoError(t, err)
		assert.NoError(t, resultStore.Remove(ctx, rootRef.path))

		mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).
			Return(merr.WrapErrIoFailed("result", errors.New("remove root failed"))).
			Build()
		defer mockRemove.UnPatch()

		err = resultStore.RemoveJob(ctx, 100, 10)
		assert.Error(t, err)
	})

	t.Run("remove_job_prefix", func(t *testing.T) {
		secondTask := &datapb.ExternalCollectionRefreshTask{
			CollectionId: 100,
			JobId:        1,
			TaskId:       1002,
			Version:      1,
		}
		secondRef, err := resultStore.Save(ctx, secondTask, nil, nil)
		assert.NoError(t, err)
		otherJobTask := &datapb.ExternalCollectionRefreshTask{
			CollectionId: 100,
			JobId:        2,
			TaskId:       2001,
			Version:      1,
		}
		otherJobRef, err := resultStore.Save(ctx, otherJobTask, nil, nil)
		assert.NoError(t, err)

		assert.NoError(t, resultStore.RemoveJob(ctx, 100, 1))
		firstExists, err := chunkManager.Exist(ctx, resultRef.path)
		assert.NoError(t, err)
		assert.False(t, firstExists)
		secondExists, err := chunkManager.Exist(ctx, secondRef.path)
		assert.NoError(t, err)
		assert.False(t, secondExists)
		otherJobExists, err := chunkManager.Exist(ctx, otherJobRef.path)
		assert.NoError(t, err)
		assert.True(t, otherJobExists)
	})
}

func TestExternalCollectionRefreshMeta_NewMeta(t *testing.T) {
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, CollectionName: "test_collection"},
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, CollectionId: 100},
		}
		catalog := &StubCatalog{jobs: jobs, tasks: tasks}
		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.NoError(t, err)
		assert.NotNil(t, meta)

		// Verify job loaded
		job := meta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, int64(1), job.GetJobId())
		assert.Equal(t, int64(100), job.GetCollectionId())

		// Verify task loaded
		task := meta.GetTask(1001)
		assert.NotNil(t, task)
		assert.Equal(t, int64(1001), task.GetTaskId())
	})

	t.Run("list_jobs_failed", func(t *testing.T) {
		catalog := &StubCatalog{}

		// Mock ListExternalCollectionRefreshJobs to return error
		mockList := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, errors.New("list jobs error")).Build()
		defer mockList.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.Error(t, err)
		assert.Nil(t, meta)
	})

	t.Run("list_tasks_failed", func(t *testing.T) {
		catalog := &StubCatalog{}

		// Mock ListExternalCollectionRefreshTasks to return error
		mockList := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, errors.New("list tasks error")).Build()
		defer mockList.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.Error(t, err)
		assert.Nil(t, meta)
	})
}

func TestExternalCollectionRefreshMeta_AddJob(t *testing.T) {
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			CollectionName: "test_collection",
			State:          indexpb.JobState_JobStateInit,
			StartTime:      time.Now().UnixMilli(),
		}

		err := meta.AddJob(job)
		assert.NoError(t, err)

		// Verify job added
		got := meta.GetJob(1)
		assert.NotNil(t, got)
		assert.Equal(t, int64(1), got.GetJobId())
		assert.Equal(t, int64(100), got.GetCollectionId())
	})

	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.NoError(t, err)

		// Mock SaveExternalCollectionRefreshJob to return error
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
		}

		err = meta.AddJob(job)
		assert.Error(t, err)

		// Verify job not added
		got := meta.GetJob(1)
		assert.Nil(t, got)
	})
}

func TestExternalCollectionRefreshMeta_GetJob(t *testing.T) {
	ctx := context.Background()

	jobs := []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, CollectionId: 100, CollectionName: "test_collection"},
	}
	catalog := &StubCatalog{jobs: jobs}
	meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	t.Run("job_exists", func(t *testing.T) {
		job := meta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, int64(1), job.GetJobId())
	})

	t.Run("job_not_exists", func(t *testing.T) {
		job := meta.GetJob(999)
		assert.Nil(t, job)
	})
}

func TestExternalCollectionRefreshMeta_GetActiveJobByCollectionID(t *testing.T) {
	now := time.Now().UnixMilli()
	jobs := []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit, StartTime: now - 1000},
		{JobId: 2, CollectionId: 100, State: indexpb.JobState_JobStateInProgress, StartTime: now},
		{JobId: 3, CollectionId: 100, State: indexpb.JobState_JobStateFinished, StartTime: now + 1000},
		{JobId: 4, CollectionId: 200, State: indexpb.JobState_JobStateInit, StartTime: now},
	}
	meta := createMetaTestRefreshMeta(t, jobs, nil)

	t.Run("has_active_job", func(t *testing.T) {
		job := meta.GetActiveJobByCollectionID(100)
		assert.NotNil(t, job)
		// Should return the newest active job (jobId=2 with InProgress state)
		assert.Equal(t, int64(2), job.GetJobId())
	})

	t.Run("no_active_job", func(t *testing.T) {
		// Collection 300 has no jobs
		job := meta.GetActiveJobByCollectionID(300)
		assert.Nil(t, job)
	})
}

func TestExternalCollectionRefreshMeta_ListJobsByCollectionID(t *testing.T) {
	now := time.Now().UnixMilli()
	jobs := []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, CollectionId: 100, StartTime: now - 2000},
		{JobId: 2, CollectionId: 100, StartTime: now - 1000},
		{JobId: 3, CollectionId: 100, StartTime: now},
		{JobId: 4, CollectionId: 200, StartTime: now},
	}
	meta := createMetaTestRefreshMeta(t, jobs, nil)

	t.Run("all_jobs", func(t *testing.T) {
		jobs := meta.ListJobsByCollectionID(100)
		assert.Len(t, jobs, 3)
		// Should be sorted by StartTime descending
		assert.Equal(t, int64(3), jobs[0].GetJobId())
		assert.Equal(t, int64(2), jobs[1].GetJobId())
		assert.Equal(t, int64(1), jobs[2].GetJobId())
	})

	t.Run("no_jobs", func(t *testing.T) {
		jobs := meta.ListJobsByCollectionID(300)
		assert.Nil(t, jobs)
	})
}

func TestExternalCollectionRefreshMeta_GetAllJobs(t *testing.T) {
	jobs := []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, CollectionId: 100, StartTime: 100},
		{JobId: 2, CollectionId: 200, StartTime: 200},
	}
	meta := createMetaTestRefreshMeta(t, jobs, nil)

	allJobs := meta.GetAllJobs()
	assert.Len(t, allJobs, 2)
	assert.NotNil(t, allJobs[1])
	assert.NotNil(t, allJobs[2])

	listedJobs := meta.ListAllJobs()
	assert.Len(t, listedJobs, 2)
	assert.Equal(t, int64(2), listedJobs[0].GetJobId())
	assert.Equal(t, int64(1), listedJobs[1].GetJobId())
}

func TestExternalCollectionRefreshMeta_UpdateJobState(t *testing.T) {
	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Mock save to fail
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		applied, err := meta.UpdateJobState(1, indexpb.JobState_JobStateInProgress, "")
		assert.Error(t, err)
		assert.False(t, applied)

		// State should remain Init
		assert.Equal(t, indexpb.JobState_JobStateInit, meta.GetJob(1).GetState())
	})

	t.Run("success", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit},
		}
		meta := createMetaTestRefreshMeta(t, jobs, nil)

		applied, err := meta.UpdateJobState(1, indexpb.JobState_JobStateInProgress, "")
		assert.NoError(t, err)
		assert.True(t, applied)

		job := meta.GetJob(1)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, job.GetState())
	})

	t.Run("finished_sets_end_time_and_progress", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInProgress},
		}
		meta := createMetaTestRefreshMeta(t, jobs, nil)

		applied, err := meta.UpdateJobState(1, indexpb.JobState_JobStateFinished, "")
		assert.NoError(t, err)
		assert.True(t, applied)

		job := meta.GetJob(1)
		assert.Equal(t, indexpb.JobState_JobStateFinished, job.GetState())
		assert.Equal(t, int64(100), job.GetProgress())
		assert.Greater(t, job.GetEndTime(), int64(0))
	})

	t.Run("failed_sets_end_time_and_reason", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInProgress},
		}
		meta := createMetaTestRefreshMeta(t, jobs, nil)

		applied, err := meta.UpdateJobState(1, indexpb.JobState_JobStateFailed, "timeout")
		assert.NoError(t, err)
		assert.True(t, applied)

		job := meta.GetJob(1)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
		assert.Equal(t, "timeout", job.GetFailReason())
		assert.Greater(t, job.GetEndTime(), int64(0))
	})

	t.Run("terminal_state_guard_skips_write", func(t *testing.T) {
		// Once a job is Finished, a follow-up UpdateJobState(Failed) must
		// NOT persist the transition and MUST return applied=false so the
		// caller can distinguish "silently skipped" from "persisted".
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		meta := createMetaTestRefreshMeta(t, jobs, nil)

		applied, err := meta.UpdateJobState(1, indexpb.JobState_JobStateFailed, "timeout")
		assert.NoError(t, err)
		assert.False(t, applied, "terminal-state guard must report applied=false")

		job := meta.GetJob(1)
		assert.Equal(t, indexpb.JobState_JobStateFinished, job.GetState(), "state must remain Finished")
	})

	t.Run("job_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		applied, err := meta.UpdateJobState(999, indexpb.JobState_JobStateInProgress, "")
		assert.Error(t, err)
		assert.False(t, applied)
	})
}

func TestExternalCollectionRefreshMeta_UpdateJobStateWithPreApply(t *testing.T) {
	t.Run("pre_apply_failure_marks_job_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInProgress},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, nil).Build()
		defer mockListTasks.UnPatch()

		var savedJob *datapb.ExternalCollectionRefreshJob
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, job *datapb.ExternalCollectionRefreshJob) error {
				savedJob = job
				return nil
			}).Build()
		defer mockSave.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		applied, err := meta.UpdateJobStateWithPreApply(
			1,
			indexpb.JobState_JobStateFinished,
			"",
			func(*datapb.ExternalCollectionRefreshJob) error {
				return errors.New("apply failed")
			})

		assert.True(t, applied)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "apply failed")
		assert.NotNil(t, savedJob)
		assert.Equal(t, indexpb.JobState_JobStateFailed, savedJob.GetState())
		assert.Equal(t, "apply failed", savedJob.GetFailReason())
		assert.Equal(t, indexpb.JobState_JobStateFailed, meta.GetJob(1).GetState())
	})

	t.Run("pre_apply_success_save_job_failure_keeps_original_job", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInProgress},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		preApplyCalled := false
		applied, err := meta.UpdateJobStateWithPreApply(
			1,
			indexpb.JobState_JobStateFinished,
			"",
			func(*datapb.ExternalCollectionRefreshJob) error {
				preApplyCalled = true
				return nil
			})

		assert.False(t, applied)
		assert.Error(t, err)
		assert.True(t, preApplyCalled)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, meta.GetJob(1).GetState())
	})
}

func TestExternalCollectionRefreshMeta_UpdateJobProgress(t *testing.T) {
	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, Progress: 0},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateJobProgress(1, 50)
		assert.Error(t, err)
		assert.Equal(t, int64(0), meta.GetJob(1).GetProgress())
	})

	t.Run("success", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, Progress: 0},
		}
		meta := createMetaTestRefreshMeta(t, jobs, nil)

		err := meta.UpdateJobProgress(1, 50)
		assert.NoError(t, err)

		job := meta.GetJob(1)
		assert.Equal(t, int64(50), job.GetProgress())
	})

	t.Run("job_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.UpdateJobProgress(999, 50)
		assert.Error(t, err)
	})
}

func TestExternalCollectionRefreshMeta_AddTasksToJob(t *testing.T) {
	newTask := func(taskID int64) *datapb.ExternalCollectionRefreshTask {
		return &datapb.ExternalCollectionRefreshTask{TaskId: taskID, JobId: 1, CollectionId: 100}
	}

	t.Run("success", func(t *testing.T) {
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{{
			JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit,
		}}}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		var savedTaskIDs []int64
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, task *datapb.ExternalCollectionRefreshTask) error {
				savedTaskIDs = append(savedTaskIDs, task.GetTaskId())
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		var savedJob *datapb.ExternalCollectionRefreshJob
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, job *datapb.ExternalCollectionRefreshJob) error {
				savedJob = job
				return nil
			}).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{newTask(1001), newTask(1002)})
		assert.NoError(t, err)
		assert.Equal(t, []int64{1001, 1002}, savedTaskIDs)
		assert.Equal(t, []int64{1001, 1002}, savedJob.GetTaskIds())
		assert.Equal(t, []int64{1001, 1002}, meta.GetJob(1).GetTaskIds())
		assert.NotNil(t, meta.GetTask(1001))
		assert.NotNil(t, meta.GetTask(1002))
	})

	t.Run("task_save_partial_failure", func(t *testing.T) {
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{{
			JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit,
		}}}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		var savedTaskIDs []int64
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, task *datapb.ExternalCollectionRefreshTask) error {
				savedTaskIDs = append(savedTaskIDs, task.GetTaskId())
				if task.GetTaskId() == 1002 {
					return errors.New("save second task failed")
				}
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		saveJobCalls := 0
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshJob) error {
				saveJobCalls++
				return nil
			}).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{newTask(1001), newTask(1002)})
		assert.ErrorContains(t, err, "save second task failed")
		assert.False(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
		assert.Equal(t, []int64{1001, 1002}, savedTaskIDs)
		assert.Zero(t, saveJobCalls)
		assert.Empty(t, meta.GetJob(1).GetTaskIds())
		assert.Nil(t, meta.GetTask(1001))
		assert.Nil(t, meta.GetTask(1002))
	})

	t.Run("job_save_failure", func(t *testing.T) {
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{{
			JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit,
		}}}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		var savedTaskIDs []int64
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, task *datapb.ExternalCollectionRefreshTask) error {
				savedTaskIDs = append(savedTaskIDs, task.GetTaskId())
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			Return(errors.New("publish task plan failed")).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{newTask(1001), newTask(1002)})
		assert.ErrorContains(t, err, "publish task plan failed")
		assert.False(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
		assert.Equal(t, []int64{1001, 1002}, savedTaskIDs)
		assert.Empty(t, meta.GetJob(1).GetTaskIds())
		assert.Nil(t, meta.GetTask(1001))
		assert.Nil(t, meta.GetTask(1002))
	})

	t.Run("terminal_job", func(t *testing.T) {
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{{
			JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateFailed,
		}}}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		saveCalls := 0
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshJob) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{newTask(1001)})
		assert.ErrorContains(t, err, "state JobStateFailed")
		assert.True(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
		assert.Zero(t, saveCalls)
		assert.Empty(t, meta.GetJob(1).GetTaskIds())
		assert.Nil(t, meta.GetTask(1001))
	})

	t.Run("empty_plan", func(t *testing.T) {
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{{
			JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit,
		}}}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		saveCalls := 0
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshJob) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, nil)
		assert.ErrorContains(t, err, "empty task plan")
		assert.True(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
		assert.Zero(t, saveCalls)
	})

	t.Run("already_published", func(t *testing.T) {
		existingTask := newTask(1001)
		catalog := &StubCatalog{
			jobs: []*datapb.ExternalCollectionRefreshJob{{
				JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit, TaskIds: []int64{1001},
			}},
			tasks: []*datapb.ExternalCollectionRefreshTask{existingTask},
		}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)
		saveCalls := 0
		mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveTask.UnPatch()
		mockSaveJob := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshJob) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSaveJob.UnPatch()

		err = meta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{newTask(1002)})
		assert.ErrorContains(t, err, "already has a published task plan")
		assert.True(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
		assert.Zero(t, saveCalls)
		assert.Equal(t, []int64{1001}, meta.GetJob(1).GetTaskIds())
		assert.Nil(t, meta.GetTask(1002))
	})

	t.Run("job_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.AddTasksToJob(999, []*datapb.ExternalCollectionRefreshTask{newTask(1001)})
		assert.Error(t, err)
		assert.False(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
	})
}

func TestExternalCollectionRefreshMeta_GetCommittedTasksByJobIDMissingTask(t *testing.T) {
	meta := createMetaTestRefreshMeta(t, []*datapb.ExternalCollectionRefreshJob{{
		JobId:        1,
		CollectionId: 100,
		TaskIds:      []int64{1001},
	}}, nil)

	_, err := meta.GetCommittedTasksByJobID(1)
	assert.ErrorContains(t, err, "references missing task 1001")
}

func TestExternalCollectionRefreshMeta_GetCommittedTaskResultsByJobID(t *testing.T) {
	newJob := func() []*datapb.ExternalCollectionRefreshJob {
		return []*datapb.ExternalCollectionRefreshJob{{
			JobId:        1,
			CollectionId: 100,
			TaskIds:      []int64{1001},
		}}
	}

	t.Run("job_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)
		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.Error(t, err)
	})

	t.Run("reference_without_storage_version", func(t *testing.T) {
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:     1001,
			JobId:      1,
			ResultPath: "result.pb",
		}
		meta := createMetaTestRefreshMeta(t, newJob(), []*datapb.ExternalCollectionRefreshTask{task})

		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("version_two_inline_result", func(t *testing.T) {
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			ResultReady:          true,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
			KeptSegments:         []int64{1},
		}
		meta := createMetaTestRefreshMeta(t, newJob(), []*datapb.ExternalCollectionRefreshTask{task})

		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("unpublished_external_result", func(t *testing.T) {
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			ResultStorageVersion: externalRefreshTaskResultStorageVersion,
		}
		meta := createMetaTestRefreshMeta(t, newJob(), []*datapb.ExternalCollectionRefreshTask{task})

		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	})

	t.Run("missing_result_store", func(t *testing.T) {
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			ResultReady:          true,
			ResultStorageVersion: externalRefreshTaskResultStorageVersion,
			ResultPath:           "result.pb",
			ResultChecksum:       make([]byte, sha256.Size),
		}
		meta := createMetaTestRefreshMeta(t, newJob(), []*datapb.ExternalCollectionRefreshTask{task})

		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.ErrorContains(t, err, "unconfigured result store")
	})

	t.Run("load_failed", func(t *testing.T) {
		resultStore, chunkManager := createMetaTestRefreshResultStore(t)
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			ResultReady:          true,
			ResultStorageVersion: externalRefreshTaskResultStorageVersion,
			ResultPath:           path.Join(chunkManager.RootPath(), "missing.pb"),
			ResultChecksum:       make([]byte, sha256.Size),
		}
		catalog := &StubCatalog{jobs: newJob(), tasks: []*datapb.ExternalCollectionRefreshTask{task}}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		_, err = meta.GetCommittedTaskResultsByJobID(1)
		assert.Error(t, err)
	})

	t.Run("unsupported_storage_version", func(t *testing.T) {
		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			ResultReady:          true,
			ResultStorageVersion: 99,
		}
		meta := createMetaTestRefreshMeta(t, newJob(), []*datapb.ExternalCollectionRefreshTask{task})

		_, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.ErrorContains(t, err, "unsupported result storage version 99")
	})
}

func TestExternalCollectionRefreshMeta_DropJob(t *testing.T) {
	ctx := context.Background()

	t.Run("drop_task_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100},
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, CollectionId: 100},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.NoError(t, err)

		mockDropTask := mockey.Mock((*StubCatalog).DropExternalCollectionRefreshTask).Return(errors.New("drop task error")).Build()
		defer mockDropTask.UnPatch()

		err = meta.DropJob(ctx, 1)
		assert.Error(t, err)

		// Job should still exist
		assert.NotNil(t, meta.GetJob(1))
	})

	t.Run("drop_job_catalog_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(nil, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.NoError(t, err)

		// Mock drop job to fail
		mockDropJob := mockey.Mock((*StubCatalog).DropExternalCollectionRefreshJob).Return(errors.New("drop job error")).Build()
		defer mockDropJob.UnPatch()

		err = meta.DropJob(ctx, 1)
		assert.Error(t, err)

		// Job should still exist
		assert.NotNil(t, meta.GetJob(1))
	})

	t.Run("success_with_tasks", func(t *testing.T) {
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100},
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, CollectionId: 100},
			{TaskId: 1002, JobId: 1, CollectionId: 100},
		}
		meta := createMetaTestRefreshMeta(t, jobs, tasks)

		err := meta.DropJob(ctx, 1)
		assert.NoError(t, err)

		// Verify job and tasks removed
		assert.Nil(t, meta.GetJob(1))
		assert.Nil(t, meta.GetTask(1001))
		assert.Nil(t, meta.GetTask(1002))
	})

	t.Run("job_not_exists", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		// Should not error if job doesn't exist
		err := meta.DropJob(ctx, 999)
		assert.NoError(t, err)
	})

	t.Run("removes_external_result_prefix", func(t *testing.T) {
		resultStore, chunkManager := createMetaTestRefreshResultStore(t)
		job := &datapb.ExternalCollectionRefreshJob{JobId: 1, CollectionId: 100}
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{job}}
		meta, err := NewExternalCollectionRefreshMeta(
			ctx,
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		orphanPath := path.Join(
			chunkManager.RootPath(),
			externalRefreshTaskResultRoot,
			"100",
			"1",
			"1001",
			"1",
			"orphan.pb",
		)
		assert.NoError(t, chunkManager.Write(ctx, orphanPath, []byte("orphan")))

		assert.NoError(t, meta.DropJob(ctx, 1))
		exists, err := chunkManager.Exist(ctx, orphanPath)
		assert.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("result_cleanup_failure_is_best_effort", func(t *testing.T) {
		resultStore, _ := createMetaTestRefreshResultStore(t)
		job := &datapb.ExternalCollectionRefreshJob{JobId: 1, CollectionId: 100}
		catalog := &StubCatalog{jobs: []*datapb.ExternalCollectionRefreshJob{job}}
		meta, err := NewExternalCollectionRefreshMeta(
			ctx,
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		mockRemovePrefix := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).
			Return(merr.WrapErrIoFailed("result", errors.New("remove prefix failed"))).
			Build()
		defer mockRemovePrefix.UnPatch()

		assert.NoError(t, meta.DropJob(ctx, 1))
		assert.Nil(t, meta.GetJob(1))
	})
}

func TestExternalCollectionRefreshMeta_AddTask(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		task := &datapb.ExternalCollectionRefreshTask{
			TaskId:       1001,
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInit,
		}

		err := meta.AddTask(task)
		assert.NoError(t, err)

		// Verify task added
		got := meta.GetTask(1001)
		assert.NotNil(t, got)
		assert.Equal(t, int64(1001), got.GetTaskId())
	})

	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Mock SaveExternalCollectionRefreshTask to return error
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		task := &datapb.ExternalCollectionRefreshTask{
			TaskId: 1001,
			JobId:  1,
		}

		err = meta.AddTask(task)
		assert.Error(t, err)

		// Verify task not added
		got := meta.GetTask(1001)
		assert.Nil(t, got)
	})
}

func TestExternalCollectionRefreshMeta_GetTask(t *testing.T) {
	tasks := []*datapb.ExternalCollectionRefreshTask{
		{TaskId: 1001, JobId: 1, CollectionId: 100},
	}
	meta := createMetaTestRefreshMeta(t, nil, tasks)

	t.Run("task_exists", func(t *testing.T) {
		task := meta.GetTask(1001)
		assert.NotNil(t, task)
		assert.Equal(t, int64(1001), task.GetTaskId())
	})

	t.Run("task_not_exists", func(t *testing.T) {
		task := meta.GetTask(9999)
		assert.Nil(t, task)
	})
}

func TestExternalCollectionRefreshMeta_GetTasksByJobID(t *testing.T) {
	tasks := []*datapb.ExternalCollectionRefreshTask{
		{TaskId: 1001, JobId: 1, CollectionId: 100},
		{TaskId: 1002, JobId: 1, CollectionId: 100},
		{TaskId: 2001, JobId: 2, CollectionId: 200},
	}
	meta := createMetaTestRefreshMeta(t, nil, tasks)

	t.Run("has_tasks", func(t *testing.T) {
		tasks := meta.GetTasksByJobID(1)
		assert.Len(t, tasks, 2)
	})

	t.Run("no_tasks", func(t *testing.T) {
		tasks := meta.GetTasksByJobID(999)
		assert.Nil(t, tasks)
	})
}

func TestExternalCollectionRefreshMeta_GetAllTasks(t *testing.T) {
	tasks := []*datapb.ExternalCollectionRefreshTask{
		{TaskId: 1001, JobId: 1},
		{TaskId: 1002, JobId: 1},
		{TaskId: 2001, JobId: 2},
	}
	meta := createMetaTestRefreshMeta(t, nil, tasks)

	allTasks := meta.GetAllTasks()
	assert.Len(t, allTasks, 3)
}

func TestExternalCollectionRefreshMeta_GetTaskState(t *testing.T) {
	tasks := []*datapb.ExternalCollectionRefreshTask{
		{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInProgress},
	}
	meta := createMetaTestRefreshMeta(t, nil, tasks)

	t.Run("task_exists", func(t *testing.T) {
		state := meta.GetTaskState(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, state)
	})

	t.Run("task_not_exists", func(t *testing.T) {
		state := meta.GetTaskState(9999)
		assert.Equal(t, indexpb.JobState_JobStateNone, state)
	})
}

func TestExternalCollectionRefreshMeta_UpdateTaskState(t *testing.T) {
	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInit},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskState(1001, indexpb.JobState_JobStateInProgress, "")
		assert.Error(t, err)
		assert.Equal(t, indexpb.JobState_JobStateInit, meta.GetTask(1001).GetState())
	})

	t.Run("success", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInit},
		}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskState(1001, indexpb.JobState_JobStateInProgress, "")
		assert.NoError(t, err)

		task := meta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, task.GetState())
	})

	t.Run("failed_state", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInProgress},
		}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskState(1001, indexpb.JobState_JobStateFailed, "connection timeout")
		assert.NoError(t, err)

		task := meta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, task.GetState())
		assert.Equal(t, "connection timeout", task.GetFailReason())
	})

	t.Run("task_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.UpdateTaskState(9999, indexpb.JobState_JobStateInProgress, "")
		assert.Error(t, err)
	})
}

func TestExternalCollectionRefreshMeta_UpdateTaskResult(t *testing.T) {
	t.Run("persists_result_and_clones_segments", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInProgress},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		var savedTask *datapb.ExternalCollectionRefreshTask
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, task *datapb.ExternalCollectionRefreshTask) error {
				savedTask = task
				return nil
			}).Build()
		defer mockSave.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		updatedSegment := &datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 7}
		err = meta.UpdateTaskResult(
			1001,
			indexpb.JobState_JobStateFinished,
			"",
			[]int64{1, 2},
			[]*datapb.SegmentInfo{updatedSegment},
		)
		assert.NoError(t, err)
		assert.NotNil(t, savedTask)
		assert.Equal(t, indexpb.JobState_JobStateFinished, savedTask.GetState())
		assert.Equal(t, int64(100), savedTask.GetProgress())
		assert.True(t, savedTask.GetResultReady())
		assert.Equal(t, []int64{1, 2}, savedTask.GetKeptSegments())
		assert.Len(t, savedTask.GetUpdatedSegments(), 1)
		assert.Equal(t, int64(10), savedTask.GetUpdatedSegments()[0].GetID())
		assert.Equal(t, int64(7), savedTask.GetUpdatedSegments()[0].GetNumOfRows())

		updatedSegment.NumOfRows = 99
		task := meta.GetTask(1001)
		assert.Equal(t, int64(7), task.GetUpdatedSegments()[0].GetNumOfRows())
		assert.Equal(t, int64(7), savedTask.GetUpdatedSegments()[0].GetNumOfRows())
	})

	t.Run("save_failed_keeps_original_task", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInProgress},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskResult(
			1001,
			indexpb.JobState_JobStateFinished,
			"",
			[]int64{1},
			[]*datapb.SegmentInfo{{ID: 10, CollectionID: 100, NumOfRows: 7}},
		)
		assert.Error(t, err)

		task := meta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, task.GetState())
		assert.Empty(t, task.GetKeptSegments())
		assert.Empty(t, task.GetUpdatedSegments())
	})

	t.Run("stores_version_two_result_outside_task_metadata", func(t *testing.T) {
		resultStore, chunkManager := createMetaTestRefreshResultStore(t)
		jobs := []*datapb.ExternalCollectionRefreshJob{{
			JobId:        1,
			CollectionId: 100,
			TaskIds:      []int64{1001},
		}}
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			Version:              3,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
		}}
		catalog := &StubCatalog{jobs: jobs, tasks: tasks}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		updatedSegment := &datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 7}
		err = meta.UpdateTaskResult(
			1001,
			indexpb.JobState_JobStateFinished,
			"",
			[]int64{1, 2},
			[]*datapb.SegmentInfo{updatedSegment},
		)
		assert.NoError(t, err)

		header := meta.GetTask(1001)
		assert.Equal(t, externalRefreshTaskResultStorageVersion, header.GetResultStorageVersion())
		assert.NotEmpty(t, header.GetResultPath())
		assert.Len(t, header.GetResultChecksum(), sha256.Size)
		assert.Empty(t, header.GetKeptSegments())
		assert.Empty(t, header.GetUpdatedSegments())
		exists, err := chunkManager.Exist(context.Background(), header.GetResultPath())
		assert.NoError(t, err)
		assert.True(t, exists)

		updatedSegment.NumOfRows = 99
		resultTasks, err := meta.GetCommittedTaskResultsByJobID(1)
		assert.NoError(t, err)
		assert.Len(t, resultTasks, 1)
		assert.Equal(t, []int64{1, 2}, resultTasks[0].GetKeptSegments())
		assert.Equal(t, int64(7), resultTasks[0].GetUpdatedSegments()[0].GetNumOfRows())

		resultPath := header.GetResultPath()
		assert.NoError(t, meta.ClearTaskResult(1001))
		cleared := meta.GetTask(1001)
		assert.True(t, cleared.GetResultReady())
		assert.Zero(t, cleared.GetResultStorageVersion())
		assert.Empty(t, cleared.GetResultPath())
		assert.Empty(t, cleared.GetResultChecksum())
		exists, err = chunkManager.Exist(context.Background(), resultPath)
		assert.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("object_write_failed_does_not_update_catalog", func(t *testing.T) {
		resultStore, _ := createMetaTestRefreshResultStore(t)
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
		}}
		catalog := &StubCatalog{tasks: tasks}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		mockWrite := mockey.Mock((*storage.LocalChunkManager).Write).
			Return(merr.WrapErrIoFailed("result", errors.New("write failed"))).
			Build()
		defer mockWrite.UnPatch()
		saveCalls := 0
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
				saveCalls++
				return nil
			}).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskResult(1001, indexpb.JobState_JobStateFinished, "", []int64{1}, nil)
		assert.Error(t, err)
		assert.Zero(t, saveCalls)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, meta.GetTask(1001).GetState())
		assert.Empty(t, meta.GetTask(1001).GetResultPath())
	})

	t.Run("version_two_requires_result_store", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
		}}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskResult(1001, indexpb.JobState_JobStateFinished, "", nil, nil)
		assert.ErrorContains(t, err, "unconfigured result store")
	})

	t.Run("rejects_unknown_ownership_version", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: 99,
		}}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskResult(1001, indexpb.JobState_JobStateFinished, "", nil, nil)
		assert.ErrorContains(t, err, "unsupported ownership plan version 99")
	})

	t.Run("rejects_result_if_task_version_changes_during_write", func(t *testing.T) {
		resultStore, _ := createMetaTestRefreshResultStore(t)
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			Version:              1,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
		}}
		catalog := &StubCatalog{tasks: tasks}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		mockWrite := mockey.Mock((*storage.LocalChunkManager).Write).
			To(func(_ context.Context, _ string, _ []byte) error {
				return meta.UpdateTaskVersion(1001, 10)
			}).Build()
		defer mockWrite.UnPatch()

		err = meta.UpdateTaskResult(1001, indexpb.JobState_JobStateFinished, "", nil, nil)
		assert.ErrorContains(t, err, "changed while persisting result")
		assert.Equal(t, int64(2), meta.GetTask(1001).GetVersion())
		assert.Equal(t, indexpb.JobState_JobStateInProgress, meta.GetTask(1001).GetState())
		assert.Empty(t, meta.GetTask(1001).GetResultPath())
	})

	t.Run("catalog_failure_leaves_external_result_for_job_gc", func(t *testing.T) {
		resultStore, chunkManager := createMetaTestRefreshResultStore(t)
		tasks := []*datapb.ExternalCollectionRefreshTask{{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			Version:              1,
			State:                indexpb.JobState_JobStateInProgress,
			OwnershipPlanVersion: externalRefreshOwnershipPlanVersion,
		}}
		catalog := &StubCatalog{tasks: tasks}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
			Return(errors.New("save error")).
			Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskResult(1001, indexpb.JobState_JobStateFinished, "", []int64{1}, nil)
		assert.Error(t, err)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, meta.GetTask(1001).GetState())
		assert.Empty(t, meta.GetTask(1001).GetResultPath())

		prefix := path.Join(
			chunkManager.RootPath(),
			externalRefreshTaskResultRoot,
			"100",
			"1",
		) + "/"
		paths, _, err := storage.ListAllChunkWithPrefix(context.Background(), chunkManager, prefix, true)
		assert.NoError(t, err)
		assert.Len(t, paths, 1)
	})

	t.Run("task_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.UpdateTaskResult(
			9999,
			indexpb.JobState_JobStateFinished,
			"",
			[]int64{1},
			[]*datapb.SegmentInfo{{ID: 10}},
		)
		assert.Error(t, err)
	})
}

func TestExternalCollectionRefreshMeta_ClearTaskResultsByJobID_PartialFailure(t *testing.T) {
	catalog := &StubCatalog{}
	jobs := []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, CollectionId: 100, TaskIds: []int64{1001, 1002}},
	}
	tasks := []*datapb.ExternalCollectionRefreshTask{
		{
			TaskId:          1001,
			JobId:           1,
			State:           indexpb.JobState_JobStateFinished,
			ResultReady:     true,
			KeptSegments:    []int64{1},
			UpdatedSegments: []*datapb.SegmentInfo{{ID: 10}},
		},
		{
			TaskId:          1002,
			JobId:           1,
			State:           indexpb.JobState_JobStateFinished,
			ResultReady:     true,
			KeptSegments:    []int64{2},
			UpdatedSegments: []*datapb.SegmentInfo{{ID: 20}},
		},
	}
	mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(jobs, nil).Build()
	defer mockListJobs.UnPatch()
	mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
	defer mockListTasks.UnPatch()

	saveCalls := 0
	mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
		To(func(_ context.Context, task *datapb.ExternalCollectionRefreshTask) error {
			saveCalls++
			if task.GetTaskId() == 1002 {
				return errors.New("save error")
			}
			return nil
		}).Build()
	defer mockSave.UnPatch()

	meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	err = meta.ClearTaskResultsByJobID(1)
	assert.Error(t, err)
	assert.Equal(t, 2, saveCalls)
	assert.Empty(t, meta.GetTask(1001).GetKeptSegments())
	assert.Empty(t, meta.GetTask(1001).GetUpdatedSegments())
	assert.Equal(t, []int64{2}, meta.GetTask(1002).GetKeptSegments())
	assert.Len(t, meta.GetTask(1002).GetUpdatedSegments(), 1)
}

func TestExternalCollectionRefreshMeta_ClearExternalTaskResultBestEffort(t *testing.T) {
	newTask := func() *datapb.ExternalCollectionRefreshTask {
		return &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			State:                indexpb.JobState_JobStateFinished,
			ResultReady:          true,
			ResultStorageVersion: externalRefreshTaskResultStorageVersion,
			ResultPath:           "result.pb",
			ResultChecksum:       make([]byte, sha256.Size),
		}
	}

	t.Run("missing_store", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, []*datapb.ExternalCollectionRefreshTask{newTask()})

		assert.NoError(t, meta.ClearTaskResult(1001))
		assert.Empty(t, meta.GetTask(1001).GetResultPath())
	})

	t.Run("remove_failed", func(t *testing.T) {
		resultStore, _ := createMetaTestRefreshResultStore(t)
		catalog := &StubCatalog{tasks: []*datapb.ExternalCollectionRefreshTask{newTask()}}
		meta, err := NewExternalCollectionRefreshMeta(
			context.Background(),
			catalog,
			WithExternalCollectionRefreshResultStore(resultStore),
		)
		assert.NoError(t, err)

		mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).
			Return(merr.WrapErrIoFailed("result", errors.New("remove failed"))).
			Build()
		defer mockRemove.UnPatch()

		assert.NoError(t, meta.ClearTaskResult(1001))
		assert.Empty(t, meta.GetTask(1001).GetResultPath())
	})
}

func TestExternalCollectionRefreshMeta_UpdateTaskProgress(t *testing.T) {
	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, Progress: 0},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskProgress(1001, 50)
		assert.Error(t, err)
		assert.Equal(t, int64(0), meta.GetTask(1001).GetProgress())
	})

	t.Run("success", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, Progress: 0},
		}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskProgress(1001, 50)
		assert.NoError(t, err)

		task := meta.GetTask(1001)
		assert.Equal(t, int64(50), task.GetProgress())
	})

	t.Run("task_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.UpdateTaskProgress(9999, 50)
		assert.Error(t, err)
	})
}

func TestExternalCollectionRefreshMeta_UpdateTaskVersion(t *testing.T) {
	t.Run("save_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, Version: 0, NodeId: 0},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save error")).Build()
		defer mockSave.UnPatch()

		err = meta.UpdateTaskVersion(1001, 10)
		assert.Error(t, err)
		// Version and NodeId should remain unchanged
		task := meta.GetTask(1001)
		assert.Equal(t, int64(0), task.GetVersion())
		assert.Equal(t, int64(0), task.GetNodeId())
	})

	t.Run("success", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, Version: 0, NodeId: 0},
		}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.UpdateTaskVersion(1001, 10)
		assert.NoError(t, err)

		task := meta.GetTask(1001)
		assert.Equal(t, int64(1), task.GetVersion())
		assert.Equal(t, int64(10), task.GetNodeId())
	})

	t.Run("task_not_found", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		err := meta.UpdateTaskVersion(9999, 10)
		assert.Error(t, err)
	})
}

func TestExternalCollectionRefreshMeta_DropTask(t *testing.T) {
	ctx := context.Background()

	t.Run("drop_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1},
		}
		mockListJobs := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshJobs).Return(nil, nil).Build()
		defer mockListJobs.UnPatch()
		mockListTasks := mockey.Mock((*StubCatalog).ListExternalCollectionRefreshTasks).Return(tasks, nil).Build()
		defer mockListTasks.UnPatch()

		meta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
		assert.NoError(t, err)

		mockDrop := mockey.Mock((*StubCatalog).DropExternalCollectionRefreshTask).Return(errors.New("drop error")).Build()
		defer mockDrop.UnPatch()

		err = meta.DropTask(ctx, 1001)
		assert.Error(t, err)

		// Task should still exist
		assert.NotNil(t, meta.GetTask(1001))
	})

	t.Run("success", func(t *testing.T) {
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1},
		}
		meta := createMetaTestRefreshMeta(t, nil, tasks)

		err := meta.DropTask(ctx, 1001)
		assert.NoError(t, err)

		// Verify task removed
		assert.Nil(t, meta.GetTask(1001))
	})

	t.Run("task_not_exists", func(t *testing.T) {
		meta := createMetaTestRefreshMeta(t, nil, nil)

		// Should not error if task doesn't exist
		err := meta.DropTask(ctx, 9999)
		assert.NoError(t, err)
	})
}

func TestExternalCollectionRefreshMeta_AggregateJobStateFromTasks(t *testing.T) {
	testCases := []struct {
		name             string
		tasks            []*datapb.ExternalCollectionRefreshTask
		expectedState    indexpb.JobState
		expectedProgress int64
	}{
		{
			name:             "no_tasks",
			tasks:            nil,
			expectedState:    indexpb.JobState_JobStateNone,
			expectedProgress: 0,
		},
		{
			name: "all_init",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateInit, Progress: 0},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateInit, Progress: 0},
			},
			expectedState:    indexpb.JobState_JobStateInit,
			expectedProgress: 0,
		},
		{
			name: "all_finished",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
			},
			expectedState:    indexpb.JobState_JobStateFinished,
			expectedProgress: 100,
		},
		{
			name: "has_in_progress",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateInProgress, Progress: 50},
			},
			expectedState:    indexpb.JobState_JobStateInProgress,
			expectedProgress: 75, // (100+50)/2
		},
		{
			name: "has_failed",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateInProgress, Progress: 50},
				{TaskId: 1003, JobId: 1, State: indexpb.JobState_JobStateFailed, Progress: 30},
			},
			expectedState:    indexpb.JobState_JobStateFailed,
			expectedProgress: 60, // (100+50+30)/3
		},
		{
			name: "has_retry",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateRetry, Progress: 20},
			},
			expectedState:    indexpb.JobState_JobStateRetry,
			expectedProgress: 60, // (100+20)/2
		},
		{
			name: "init_over_finished",
			tasks: []*datapb.ExternalCollectionRefreshTask{
				{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateInit, Progress: 0},
			},
			expectedState:    indexpb.JobState_JobStateInit,
			expectedProgress: 50, // (100+0)/2
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			taskIDs := make([]int64, 0, len(tc.tasks))
			for _, task := range tc.tasks {
				taskIDs = append(taskIDs, task.GetTaskId())
			}
			meta := createMetaTestRefreshMeta(t, []*datapb.ExternalCollectionRefreshJob{{
				JobId:        1,
				CollectionId: 100,
				TaskIds:      taskIDs,
			}}, tc.tasks)

			state, progress, err := meta.AggregateJobStateFromTasks(1)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedState, state)
			assert.Equal(t, tc.expectedProgress, progress)
		})
	}
}

func TestLatestAppliedJobFollowsDurableState(t *testing.T) {
	m := createMetaTestRefreshMeta(t, []*datapb.ExternalCollectionRefreshJob{
		{JobId: 5, CollectionId: 1, State: indexpb.JobState_JobStateFailed, IndexWaitStartedTime: 1},
		{JobId: 3, CollectionId: 1, State: indexpb.JobState_JobStateFinished, StartTime: 999},
		{JobId: 7, CollectionId: 1, State: indexpb.JobState_JobStateInProgress},
		{JobId: 9, CollectionId: 2, IndexWaitStartedTime: 1},
	}, nil)
	assert.Nil(t, m.GetLatestAppliedJob(3))
	latest := m.GetLatestAppliedJob(1)
	assert.EqualValues(t, 5, latest.GetJobId())
	latest.JobId = 123
	assert.EqualValues(t, 5, m.GetLatestAppliedJob(1).GetJobId())
	_, err := m.BeginIndexWait(7, nil)
	assert.NoError(t, err)
	assert.EqualValues(t, 7, m.GetLatestAppliedJob(1).GetJobId())
	_, err = m.UpdateJobState(7, indexpb.JobState_JobStateFailed, "index wait failed")
	assert.NoError(t, err)
	assert.EqualValues(t, 7, m.GetLatestAppliedJob(1).GetJobId())
	assert.NoError(t, m.DropJob(t.Context(), 7))
	assert.EqualValues(t, 5, m.GetLatestAppliedJob(1).GetJobId())
	assert.EqualValues(t, 9, m.GetLatestAppliedJob(2).GetJobId())
	assert.NoError(t, m.AddJob(&datapb.ExternalCollectionRefreshJob{JobId: 8, CollectionId: 1, State: indexpb.JobState_JobStateInProgress}))
	_, err = m.BeginIndexWait(8, nil)
	assert.NoError(t, err)
	assert.EqualValues(t, 8, m.GetLatestAppliedJob(1).GetJobId())
	assert.Positive(t, m.GetLatestAppliedJob(1).GetIndexWaitStartedTime())
	_, err = m.UpdateJobState(8, indexpb.JobState_JobStateFinished, "")
	assert.NoError(t, err)
	assert.Equal(t, indexpb.JobState_JobStateFinished, m.GetLatestAppliedJob(1).GetState())
}
