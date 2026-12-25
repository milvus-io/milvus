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
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type recordingCopyScheduler struct {
	task2.GlobalScheduler
	enqueuedTaskIDs []int64
	removedTaskIDs  []int64
	abortedTaskIDs  []int64
}

func (r *recordingCopyScheduler) Enqueue(t task2.Task) {
	if copyTask, ok := t.(CopySegmentTask); ok {
		r.enqueuedTaskIDs = append(r.enqueuedTaskIDs, copyTask.GetTaskId())
	}
}

func (r *recordingCopyScheduler) RemoveTask(taskID int64) {
	r.removedTaskIDs = append(r.removedTaskIDs, taskID)
}

func (r *recordingCopyScheduler) AbortAndRemoveTask(taskID int64) {
	r.abortedTaskIDs = append(r.abortedTaskIDs, taskID)
}

type CopySegmentInspectorSuite struct {
	suite.Suite

	collectionID int64
	jobID        int64

	catalog   *kvdatacoord.Catalog
	meta      *meta.Meta
	copyMeta  CopySegmentMeta
	scheduler *recordingCopyScheduler
	inspector *Inspector
}

func (s *CopySegmentInspectorSuite) SetupTest() {
	var err error

	s.collectionID = 1
	s.jobID = 100

	s.catalog = kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")

	dm := &index.IndexTestMetas{}
	s.meta, err = meta.NewMeta(context.TODO(), s.catalog, nil, metacache.NewMetaStore(s.catalog), nil, index.LoadIndexTestMetas(s.catalog, dm))
	s.NoError(err)
	s.meta.AddCollection(&meta.CollectionInfo{
		ID:     s.collectionID,
		Schema: meta.NewTestSchema(),
	})

	s.copyMeta, err = NewCopySegmentMeta(context.TODO(), s.catalog, s.meta, dm.IndexMeta, nil, nil)
	s.NoError(err)

	s.scheduler = &recordingCopyScheduler{}

	s.inspector = NewCopySegmentInspector(
		context.TODO(),
		s.meta,
		s.copyMeta,
		s.scheduler,
		nil,
	).(*Inspector)
}

func (s *CopySegmentInspectorSuite) TearDownTest() {
	s.inspector.Close()
}

func TestCopySegmentInspector(t *testing.T) {
	suite.Run(t, new(CopySegmentInspectorSuite))
}

func (s *CopySegmentInspectorSuite) TestReloadFromMeta_NoPendingTasks() {
	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a completed task (should not be enqueued)
	task := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Reload should not enqueue completed tasks
	s.inspector.ReloadFromMeta()
	s.Empty(s.scheduler.enqueuedTaskIDs)
}

func (s *CopySegmentInspectorSuite) TestReloadFromMeta_WithInProgressTasks() {
	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create an in-progress task
	task1 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task1"),
		Times:    taskcommon.NewTimes(),
	}
	task1.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})
	err = s.copyMeta.AddTask(context.TODO(), task1)
	s.NoError(err)

	// Create a pending task (should not be enqueued by reload)
	task2 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task2"),
		Times:    taskcommon.NewTimes(),
	}
	task2.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1002,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	err = s.copyMeta.AddTask(context.TODO(), task2)
	s.NoError(err)

	// Expect only the in-progress task to be enqueued
	s.inspector.ReloadFromMeta()
	s.Equal([]int64{1001}, s.scheduler.enqueuedTaskIDs)
}

func (s *CopySegmentInspectorSuite) TestProcessPending() {
	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a pending task
	task := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Expect task to be enqueued
	s.inspector.processPending(task)
	s.Equal([]int64{1001}, s.scheduler.enqueuedTaskIDs)
}

func (s *CopySegmentInspectorSuite) TestProcessFailed_DropTargetSegments() {
	// Create target segments
	seg1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            101,
		CollectionID:  s.collectionID,
		PartitionID:   10,
		State:         commonpb.SegmentState_Importing,
		NumOfRows:     100,
		InsertChannel: "ch1",
	})
	err := s.meta.AddSegment(context.TODO(), seg1)
	s.NoError(err)

	seg2 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            102,
		CollectionID:  s.collectionID,
		PartitionID:   10,
		State:         commonpb.SegmentState_Dropped,
		NumOfRows:     100,
		InsertChannel: "ch1",
	})
	s.meta.Segments.SetSegment(seg2.GetID(), seg2)

	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err = s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a failed task with target segment
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
	}

	task := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:   idMappings,
		Reason:       "test failure",
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Process failed task
	s.inspector.ProcessFailed(task)

	// Target segment should be marked as Dropped
	segment := s.meta.GetSegment(context.TODO(), 101)
	s.Equal(commonpb.SegmentState_Dropped, segment.GetState())

	droppedSegment := s.meta.GetSegment(context.TODO(), 102)
	s.Equal(commonpb.SegmentState_Dropped, droppedSegment.GetState())
}

func (s *CopySegmentInspectorSuite) TestProcessFailed_NoTargetSegment() {
	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a failed task with non-existent target segment
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 999, PartitionId: 10},
	}

	task := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:   idMappings,
		Reason:       "test failure",
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Process failed task should not panic when segment doesn't exist
	s.NotPanics(func() {
		s.inspector.ProcessFailed(task)
	})
}

func (s *CopySegmentInspectorSuite) TestInspect_ProcessPendingAndFailedTasks() {
	// Create target segment
	seg1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            101,
		CollectionID:  s.collectionID,
		PartitionID:   10,
		State:         commonpb.SegmentState_Importing,
		NumOfRows:     100,
		InsertChannel: "ch1",
	})
	err := s.meta.AddSegment(context.TODO(), seg1)
	s.NoError(err)

	// Create a job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	err = s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a pending task
	task1 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task1"),
		Times:    taskcommon.NewTimes(),
	}
	task1.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	err = s.copyMeta.AddTask(context.TODO(), task1)
	s.NoError(err)

	// Create an in-progress task (should not be processed by inspect)
	task2 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task2"),
		Times:    taskcommon.NewTimes(),
	}
	task2.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1002,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})
	err = s.copyMeta.AddTask(context.TODO(), task2)
	s.NoError(err)

	// Create a failed task
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
	}
	task3 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task3"),
		Times:    taskcommon.NewTimes(),
	}
	task3.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1003,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		IdMappings:   idMappings,
	})
	err = s.copyMeta.AddTask(context.TODO(), task3)
	s.NoError(err)

	// Inspect should process pending and failed tasks
	s.inspector.inspect()
	s.Equal([]int64{1001}, s.scheduler.enqueuedTaskIDs)

	// Verify failed task's target segment is dropped
	segment := s.meta.GetSegment(context.TODO(), 101)
	s.Equal(commonpb.SegmentState_Dropped, segment.GetState())
}

func (s *CopySegmentInspectorSuite) TestInspect_MultipleJobs() {
	// Create two jobs
	job1 := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             100,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("job1"),
	}
	err := s.copyMeta.AddJob(context.TODO(), job1)
	s.NoError(err)

	job2 := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             200,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("job2"),
	}
	err = s.copyMeta.AddJob(context.TODO(), job2)
	s.NoError(err)

	// Create pending tasks for both jobs
	task1 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task1"),
		Times:    taskcommon.NewTimes(),
	}
	task1.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        100,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	err = s.copyMeta.AddTask(context.TODO(), task1)
	s.NoError(err)

	task2 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task2"),
		Times:    taskcommon.NewTimes(),
	}
	task2.Task.Store(&datapb.CopySegmentTask{
		TaskId:       2001,
		JobId:        200,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	err = s.copyMeta.AddTask(context.TODO(), task2)
	s.NoError(err)

	// Expect both tasks to be enqueued
	s.inspector.inspect()
	s.Equal([]int64{1001, 2001}, s.scheduler.enqueuedTaskIDs)
}

func (s *CopySegmentInspectorSuite) TestClose() {
	// Close should be idempotent
	s.NotPanics(func() {
		s.inspector.Close()
		s.inspector.Close()
	})
}

func (s *CopySegmentInspectorSuite) TestInspect_EmptyJobs() {
	// Inspect with no jobs should not panic
	s.NotPanics(func() {
		s.inspector.inspect()
	})
}

func (s *CopySegmentInspectorSuite) TestInspect_JobsAreSorted() {
	// Create jobs with non-sequential IDs to test sorting
	jobs := []int64{300, 100, 200}
	for _, jobID := range jobs {
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             jobID,
				CollectionId:      s.collectionID,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: true,
			},
			Tr: timerecord.NewTimeRecorder("job"),
		}
		err := s.copyMeta.AddJob(context.TODO(), job)
		s.NoError(err)

		// Create a pending task for each job
		task := &Task{
			CopyMeta: s.copyMeta,
			Tr:       timerecord.NewTimeRecorder("task"),
			Times:    taskcommon.NewTimes(),
		}
		task.Task.Store(&datapb.CopySegmentTask{
			TaskId:       jobID*10 + 1,
			JobId:        jobID,
			CollectionId: s.collectionID,
			State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		})
		err = s.copyMeta.AddTask(context.TODO(), task)
		s.NoError(err)
	}

	s.inspector.inspect()

	// Verify tasks were processed in order of job IDs (100, 200, 300)
	s.Equal([]int64{1001, 2001, 3001}, s.scheduler.enqueuedTaskIDs)
}
