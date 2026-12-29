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
	"sort"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type noopCollectionRestorer struct{}

func (noopCollectionRestorer) CompleteRestoreCollection(context.Context, int64) error { return nil }
func (noopCollectionRestorer) FailRestoreCollection(context.Context, int64) error     { return nil }
func (noopCollectionRestorer) IsCollectionDropped(context.Context, int64) (bool, error) {
	return false, nil
}

func newCheckerRestoreSnapshotCache(mappings []*datapb.CopySegmentIDMapping) *CopySegmentSnapshotCache {
	segs := make([]*datapb.SegmentDescription, 0, len(mappings))
	for _, m := range mappings {
		segs = append(segs, &datapb.SegmentDescription{
			SegmentId:    m.GetSourceSegmentId(),
			PartitionId:  m.GetPartitionId(),
			ChannelName:  "ch1",
			SegmentLevel: datapb.SegmentLevel_L1,
			NumOfRows:    100,
		})
	}
	return &CopySegmentSnapshotCache{
		data: &snapshotstorage.SnapshotData{
			Segments: segs,
		},
	}
}

type stubCheckerAllocator struct {
	allocator.Allocator
	nextIDs []int64
	calls   int
}

func (a *stubCheckerAllocator) AllocID(_ context.Context) (int64, error) {
	a.calls++
	if len(a.nextIDs) == 0 {
		return int64(1000 + a.calls), nil
	}
	id := a.nextIDs[0]
	a.nextIDs = a.nextIDs[1:]
	return id, nil
}

type CopySegmentCheckerSuite struct {
	suite.Suite

	collectionID int64
	jobID        int64

	catalog  *kvdatacoord.Catalog
	alloc    *stubCheckerAllocator
	meta     *meta.Meta
	dm       *index.IndexTestMetas
	copyMeta CopySegmentMeta
	checker  *Checker
}

func (s *CopySegmentCheckerSuite) SetupTest() {
	var err error

	s.collectionID = 1
	s.jobID = 100

	s.catalog = kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	s.alloc = &stubCheckerAllocator{}

	s.dm = &index.IndexTestMetas{}
	s.meta, err = meta.NewMeta(context.TODO(), s.catalog, nil, metacache.NewMetaStore(s.catalog), nil, index.LoadIndexTestMetas(s.catalog, s.dm))
	s.NoError(err)
	s.meta.AddCollection(&meta.CollectionInfo{
		ID:     s.collectionID,
		Schema: meta.NewTestSchema(),
	})

	s.copyMeta, err = NewCopySegmentMeta(context.TODO(), s.catalog, s.meta, s.dm.IndexMeta, nil, nil)
	s.NoError(err)

	s.checker = NewCopySegmentChecker(
		context.TODO(),
		s.meta,
		nil,
		s.alloc,
		s.copyMeta,
	).(*Checker)
	s.checker.CollectionRestorer = noopCollectionRestorer{}
}

func (s *CopySegmentCheckerSuite) TearDownTest() {
	s.checker.Close()
}

func TestCopySegmentChecker(t *testing.T) {
	suite.Run(t, new(CopySegmentCheckerSuite))
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_NoIdMappings() {
	// Create a job with no id mappings
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection: true,
			IdMappings:        nil,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Check pending job
	s.checker.checkPendingJob(job)

	// Job should be completed since there are no segments to copy
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
}

func (s *CopySegmentCheckerSuite) seedCheckerTestSegments(mappings []*datapb.CopySegmentIDMapping) {
	for _, m := range mappings {
		s.meta.Segments.SetSegment(m.GetTargetSegmentId(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            m.GetTargetSegmentId(),
			CollectionID:  s.collectionID,
			PartitionID:   m.GetPartitionId(),
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Importing,
			IsImporting:   true,
			NumOfRows:     100,
		}))
	}
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_CreateTasks() {
	s.alloc.nextIDs = []int64{1001, 1002}

	// Create a job with multiple id mappings
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
		{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: 10},
	}
	s.seedCheckerTestSegments(idMappings)

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:                        s.jobID,
			CollectionId:                 s.collectionID,
			State:                        datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection:            true,
			ChannelMapping:               map[string]string{"ch1": "ch1"},
			TransformStartAfterTimeticks: map[string]uint64{"ch1": 1},
			IdMappings:                   idMappings,
		},
		Tr:            timerecord.NewTimeRecorder("test job"),
		SnapshotCache: newCheckerRestoreSnapshotCache(idMappings),
	}

	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Set max segments per task to 2 to create multiple tasks
	Params.DataCoordCfg.MaxSegmentsPerCopyTask.SwapTempValue("2")
	defer Params.DataCoordCfg.MaxSegmentsPerCopyTask.SwapTempValue("10")

	// Check pending job
	s.checker.checkPendingJob(job)

	// Job should be in executing state
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())

	// Should create 2 tasks (2 segments + 1 segment)
	tasks := s.copyMeta.GetTasksByJobID(context.TODO(), s.jobID)
	s.Len(tasks, 2)

	// Collect mapping counts from all tasks (order doesn't matter)
	var mappingCounts []int
	for _, task := range tasks {
		mappingCounts = append(mappingCounts, len(task.GetIdMappings()))
		s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskPending, task.GetState())
	}

	// Sort and verify: one task should have 1 mapping, another should have 2
	sort.Ints(mappingCounts)
	s.Equal([]int{1, 2}, mappingCounts, "should have one task with 1 mapping and one with 2 mappings")
	s.Equal(2, s.alloc.calls)
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_ResumesPartialTaskCreation() {
	// Simulate a previous round that persisted only the first task before
	// failing (etcd hiccup / DataCoord restart): checkPendingJob must create
	// tasks for the remaining uncovered segments and move the job to Executing
	// instead of returning early and leaving the job Pending forever.
	s.alloc.nextIDs = []int64{1002}

	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
		{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: 10},
	}
	s.seedCheckerTestSegments(idMappings)

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:                        s.jobID,
			CollectionId:                 s.collectionID,
			State:                        datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection:            true,
			ChannelMapping:               map[string]string{"ch1": "ch1"},
			TransformStartAfterTimeticks: map[string]uint64{"ch1": 1},
			IdMappings:                   idMappings,
		},
		Tr:            timerecord.NewTimeRecorder("test job"),
		SnapshotCache: newCheckerRestoreSnapshotCache(idMappings),
	}
	s.NoError(s.copyMeta.AddJob(context.TODO(), job))

	// Pre-existing task from the failed round covers the first two mappings.
	partialTask := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	partialTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		NodeId:       meta.NullNodeID,
		TaskSlot:     1,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		IdMappings:   idMappings[:2],
	})
	s.NoError(s.copyMeta.AddTask(context.TODO(), partialTask))

	Params.DataCoordCfg.MaxSegmentsPerCopyTask.SwapTempValue("2")
	defer Params.DataCoordCfg.MaxSegmentsPerCopyTask.SwapTempValue("10")

	s.checker.checkPendingJob(job)

	// Job must reach Executing.
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())

	// The uncovered mapping (source segment 3) must now have a task.
	tasks := s.copyMeta.GetTasksByJobID(context.TODO(), s.jobID)
	s.Len(tasks, 2)
	coveredSources := make(map[int64]int)
	for _, task := range tasks {
		for _, mapping := range task.GetIdMappings() {
			coveredSources[mapping.GetSourceSegmentId()]++
		}
	}
	s.Equal(map[int64]int{1: 1, 2: 1, 3: 1}, coveredSources,
		"each source segment must be covered exactly once")
	s.Equal(1, s.alloc.calls)
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_AllTasksExistTransitionsToExecuting() {
	// Simulate a previous round that created all tasks but failed to persist
	// the Pending→Executing transition: checkPendingJob must not create any
	// new task (no AllocID call) and must retry the transition.

	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
	}
	s.seedCheckerTestSegments(idMappings)

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:                        s.jobID,
			CollectionId:                 s.collectionID,
			State:                        datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection:            true,
			ChannelMapping:               map[string]string{"ch1": "ch1"},
			TransformStartAfterTimeticks: map[string]uint64{"ch1": 1},
			IdMappings:                   idMappings,
		},
		Tr:            timerecord.NewTimeRecorder("test job"),
		SnapshotCache: newCheckerRestoreSnapshotCache(idMappings),
	}
	s.NoError(s.copyMeta.AddJob(context.TODO(), job))

	fullTask := &Task{
		Tr:    timerecord.NewTimeRecorder("test task"),
		Times: taskcommon.NewTimes(),
	}
	fullTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		NodeId:       meta.NullNodeID,
		TaskSlot:     1,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		IdMappings:   idMappings,
	})
	s.NoError(s.copyMeta.AddTask(context.TODO(), fullTask))

	s.checker.checkPendingJob(job)

	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	s.Len(s.copyMeta.GetTasksByJobID(context.TODO(), s.jobID), 1)
	s.Zero(s.alloc.calls)
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_StaleSnapshotDoesNotResurrectFailedJob() {
	// Regression test: checkPendingJob receives a job snapshot taken before it
	// runs, while tasks of a Pending job can already be dispatched and fail
	// concurrently — markTaskAndJobFailed then moves the job to Failed and
	// releases its snapshot pin. The checker, still holding the stale Pending
	// snapshot, must neither register target segments, create tasks, nor
	// resurrect the job as Executing.

	newPendingRestoreJob := func(jobID, targetSegID int64) *Job {
		idMappings := []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: targetSegID, PartitionId: 10},
		}
		return &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:                        jobID,
				CollectionId:                 s.collectionID,
				State:                        datapb.CopySegmentJobState_CopySegmentJobPending,
				CreatesCollection:            true,
				ChannelMapping:               map[string]string{"ch1": "ch1"},
				TransformStartAfterTimeticks: map[string]uint64{"ch1": 1},
				IdMappings:                   idMappings,
			},
			Tr:            timerecord.NewTimeRecorder("test job"),
			SnapshotCache: newCheckerRestoreSnapshotCache(idMappings),
		}
	}

	staleJob := newPendingRestoreJob(s.jobID, 101)
	s.NoError(s.copyMeta.AddJob(context.TODO(), staleJob))

	// Concurrent failure path moves the cached job to Failed. The cached entry
	// is replaced with a Failed clone; `staleJob` keeps its Pending state and
	// plays the stale snapshot below.
	s.NoError(s.copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), s.jobID,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		UpdateCopyJobReason("task failed concurrently")))

	s.checker.checkPendingJob(staleJob)

	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	s.Equal("task failed concurrently", updatedJob.GetReason())
	s.Nil(s.meta.GetSegment(context.TODO(), 101))
	s.Empty(s.copyMeta.GetTasksByJobID(context.TODO(), s.jobID))
	s.Zero(s.alloc.calls)

	// Control: an identical master restore job that stays Pending must register
	// its target segment, allocate a task ID, create a task, and move to Executing.
	controlJob := newPendingRestoreJob(s.jobID+1, 102)
	s.NoError(s.copyMeta.AddJob(context.TODO(), controlJob))
	s.checker.checkPendingJob(controlJob)

	controlUpdated := s.copyMeta.GetJob(context.TODO(), s.jobID+1)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, controlUpdated.GetState())
	s.NotNil(s.meta.GetSegment(context.TODO(), 102))
	s.Len(s.copyMeta.GetTasksByJobID(context.TODO(), s.jobID+1), 1)
	s.Equal(1, s.alloc.calls)
}

func (s *CopySegmentCheckerSuite) TestCheckCopyingJob_UpdateProgress() {
	// Create a job
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
		{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
	}

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			IdMappings:        idMappings,
			CopiedSegments:    0,
			TotalSegments:     2,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create tasks - one completed, one in progress
	task1 := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task1"),
		Times:    taskcommon.NewTimes(),
	}
	task1.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		IdMappings:   idMappings[:1],
	})
	err = s.copyMeta.AddTask(context.TODO(), task1)
	s.NoError(err)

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
		IdMappings:   idMappings[1:],
	})
	err = s.copyMeta.AddTask(context.TODO(), task2)
	s.NoError(err)

	// Check copying job
	s.checker.checkCopyingJob(job)

	// Job progress should be updated
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	s.Equal(int64(1), updatedJob.GetCopiedSegments())
}

func (s *CopySegmentCheckerSuite) TestCheckCopyingJob_MarkFailed() {
	// Create a job
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
	}

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			IdMappings:        idMappings,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a failed task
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
		Reason:       "test failure",
		IdMappings:   idMappings,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Check copying job
	s.checker.checkCopyingJob(job)

	// Job should be marked as failed
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	s.Contains(updatedJob.GetReason(), "failed")
}

func (s *CopySegmentCheckerSuite) TestCheckCopyingJob_AllTasksCompleted() {
	// Create segments
	seg1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            101,
		CollectionID:  s.collectionID,
		PartitionID:   10,
		State:         commonpb.SegmentState_Flushed,
		IsImporting:   true,
		NumOfRows:     100,
		InsertChannel: "ch1",
	})
	err := s.meta.AddSegment(context.TODO(), seg1)
	s.NoError(err)

	// Create a job
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
	}

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			IdMappings:        idMappings,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err = s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a completed task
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
		IdMappings:   idMappings,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Check copying job
	s.checker.checkCopyingJob(job)

	// Job should be completed
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
	s.Equal(int64(100), updatedJob.GetTotalRows())
}

func (s *CopySegmentCheckerSuite) TestCheckFailedJob_MarkTasksFailed() {
	// Create a failed job
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:        s.jobID,
			CollectionId: s.collectionID,
			State:        datapb.CopySegmentJobState_CopySegmentJobFailed,
			Reason:       "job failed",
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

	// Check failed job
	s.checker.CheckFailedJob(job)

	// Task should be marked as failed
	updatedTask := s.copyMeta.GetTask(context.TODO(), 1001)
	s.Equal(datapb.CopySegmentTaskState_CopySegmentTaskFailed, updatedTask.GetState())
	s.Equal("job failed", updatedTask.GetReason())
}

func (s *CopySegmentCheckerSuite) TestCheckJobs_ExpiredForwardRetryJobKeepsExecuting() {
	// Durable CreatesCollection=true restores use forward retry without a deadline:
	// an elapsed TimeoutTs must keep the job Executing across the Checker tick.
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			TimeoutTs:         CopyJobTimeoutTs(-time.Minute),
			IdMappings: []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 2, PartitionId: 10},
			},
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.NoError(s.copyMeta.AddJob(context.TODO(), job))
	task := &Task{
		CopyMeta: s.copyMeta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   job.GetIdMappings(),
	})
	s.NoError(s.copyMeta.AddTask(context.TODO(), task))

	s.checker.checkJobs()

	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	s.Empty(updatedJob.GetReason())
}

func (s *CopySegmentCheckerSuite) TestCheckJobs_ExpiredLegacyJobWaitsForGroupAbortBeforeFailingOrUnpinning() {
	ctx := context.Background()
	unpinCalls := 0
	src := &restoreSnapshotSource{}
	mockUnpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).To(
		func(_ *restoreSnapshotSource, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalls++
			return 0, "", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()

	s.copyMeta.(*Meta).SnapshotMeta = src
	s.NoError(s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, CollectionID: s.collectionID, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10,
	})))
	_, staged, err := s.meta.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 1001, SourceJobID: 1001,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: s.collectionID, NewSegmentIDs: []int64{2},
	}, true)
	s.NoError(err)
	s.True(staged)

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              s.jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: 10,
			SnapshotName:       "snap_legacy_expired",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection:  false,
			TimeoutTs:          CopyJobTimeoutTs(-time.Hour),
			PinId:              42,
			IdMappings: []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 2, PartitionId: 10},
			},
		},
		Tr: timerecord.NewTimeRecorder("legacy expired"),
	}
	s.NoError(s.copyMeta.AddJob(ctx, job))
	task := &Task{
		CopyMeta: s.copyMeta,
		Meta:     s.meta,
		Tr:       timerecord.NewTimeRecorder("task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        s.jobID,
		CollectionId: s.collectionID,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		IdMappings:   job.GetIdMappings(),
	})
	s.NoError(s.copyMeta.AddTask(ctx, task))

	abortFail := mockey.Mock((*meta.Meta).AbortProducerChange).Return(merr.ErrServiceUnavailable).Build()
	s.checker.checkJobs()
	abortFail.UnPatch()

	// Failed group abort must neither time out the legacy job nor release its pin.
	updatedJob := s.copyMeta.GetJob(ctx, s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	s.Equal(0, unpinCalls)

	// Once group abort succeeds, checkJobs fails the legacy job and releases its pin.
	s.checker.checkJobs()
	updatedJob = s.copyMeta.GetJob(ctx, s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
	s.Equal(legacyUpgradeCopyJobFailReason, updatedJob.GetReason())
	s.Equal(1, unpinCalls)
}

func (s *CopySegmentCheckerSuite) TestCheckGC_RemoveCompletedJob() {
	// Create a completed job with cleanup time in the past
	cleanupTs := tsoutil.ComposeTSByTime(time.Now().Add(-1 * time.Hour))
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:        s.jobID,
			CollectionId: s.collectionID,
			State:        datapb.CopySegmentJobState_CopySegmentJobCompleted,
			CleanupTs:    cleanupTs,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err := s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a completed task with no node ID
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
		NodeId:       meta.NullNodeID,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Check GC
	s.checker.checkGC(job)

	// Job and task should be removed
	removedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Nil(removedJob)

	removedTask := s.copyMeta.GetTask(context.TODO(), 1001)
	s.Nil(removedTask)
}

func (s *CopySegmentCheckerSuite) TestCheckJobs_SkipsTimeoutWhenAllRestoreSegmentsCopied() {
	unpinCalls := 0
	src := &restoreSnapshotSource{}
	mockUnpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).To(
		func(_ *restoreSnapshotSource, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalls++
			return 0, "", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()

	s.copyMeta.(*Meta).SnapshotMeta = src
	s.checker.CollectionRestorer = &restoreCollectionTarget{}
	defer mockey.Mock((*restoreCollectionTarget).IsCollectionDropped).Return(false, nil).Build().UnPatch()
	defer mockey.Mock((*restoreCollectionTarget).CompleteRestoreCollection).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              s.jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: 10,
			SnapshotName:       "snap_race",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			TimeoutTs:          CopyJobTimeoutTs(-time.Minute),
			PinId:              42,
			CreatesCollection:  true,
			IdMappings: []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 2},
			},
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.NoError(s.copyMeta.AddJob(context.TODO(), job))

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
		IdMappings: []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 2},
		},
	})
	s.NoError(s.copyMeta.AddTask(context.TODO(), task))

	s.checker.checkJobs()

	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	s.Equal(0, unpinCalls, "completed restore segments must not be timed out or unpinned")
}

func (s *CopySegmentCheckerSuite) TestCheckGC_UnpinsTerminalJob() {
	ctx := context.Background()
	saveJob := mockey.Mock((*kvdatacoord.Catalog).Update).Return(nil).Build()
	defer saveJob.UnPatch()
	job := &Job{CopySegmentJob: &datapb.CopySegmentJob{JobId: s.jobID, PinId: 88}}
	UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted)(job)
	s.Require().NoError(s.copyMeta.AddJob(ctx, job))
	s.checker.SnapshotSource = &restoreSnapshotSource{}
	unpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).When(
		func(_ *restoreSnapshotSource, _ context.Context, pinID int64) bool { return pinID == job.GetPinId() },
	).Return(int64(10), "snap_gc", 0, nil).Build()
	defer unpin.UnPatch()

	retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
	before := time.Now().Truncate(time.Millisecond)
	s.checker.checkGC(job)
	updated := s.copyMeta.GetJob(ctx, s.jobID)
	s.Require().NotNil(updated)
	s.WithinRange(tsoutil.PhysicalTime(updated.GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
	s.Less(updated.GetCleanupTs(), job.GetCleanupTs())

	unpin.Return(int64(0), "", 0, nil)
	s.checker.checkGC(updated)
	s.Equal(updated.GetCleanupTs(), s.copyMeta.GetJob(ctx, s.jobID).GetCleanupTs())
	s.Equal(2, saveJob.Times(), "only AddJob and the successful unpin write the job")
}

func (s *CopySegmentCheckerSuite) TestCheckGC_NospaceDeletesExpiredJobWithoutSavingIt() {
	ctx := context.Background()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	s.Require().NoError(catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:     s.jobID,
		PinId:     89,
		State:     datapb.CopySegmentJobState_CopySegmentJobCompleted,
		CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
	})))
	s.Require().NoError(catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId: 2001,
		JobId:  s.jobID,
		NodeId: meta.NullNodeID,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})))

	nospace := errors.New("etcdserver: mvcc: database space exceeded")
	unpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).Return(int64(0), "", 0, nospace).Build()
	defer unpin.UnPatch()
	saveJob := mockey.Mock((*kvdatacoord.Catalog).Update).When(
		func(_ *kvdatacoord.Catalog, _ context.Context, actions ...metastore.UpdateAction) bool {
			for _, action := range actions {
				if action.Type != metastore.ActionDelete {
					if _, ok := action.Entry.(*datapb.CopySegmentJob); ok {
						return true
					}
				}
			}
			return false
		}).Return(nospace).Build()
	defer saveJob.UnPatch()
	active := mockey.Mock((*restoreSnapshotSource).IsPinActive).Return(true).Build()
	defer active.UnPatch()

	// Each tick uses a fresh checker and reloads the same catalog, as after a restart.
	check := func() {
		jobs, err := NewCopySegmentMeta(ctx, catalog, nil, nil, nil, nil)
		s.Require().NoError(err)
		checker := NewCopySegmentChecker(ctx, nil, nil, nil, jobs).(*Checker)
		checker.SnapshotSource = &restoreSnapshotSource{}
		job := jobs.GetJob(ctx, s.jobID)
		s.Require().NotNil(job)
		checker.checkGC(job)
	}
	check()
	jobs, err := metastore.ListValues[*datapb.CopySegmentJob](ctx, catalog, metastore.CopySegmentJobType, nil)
	s.Require().NoError(err)
	s.Len(jobs, 1)
	tasks, err := metastore.ListValues[*datapb.CopySegmentTask](ctx, catalog, metastore.CopySegmentTaskType, nil)
	s.Require().NoError(err)
	s.Len(tasks, 1)

	active.Return(false)
	check()
	jobs, err = metastore.ListValues[*datapb.CopySegmentJob](ctx, catalog, metastore.CopySegmentJobType, nil)
	s.Require().NoError(err)
	s.Empty(jobs)
	tasks, err = metastore.ListValues[*datapb.CopySegmentTask](ctx, catalog, metastore.CopySegmentTaskType, nil)
	s.Require().NoError(err)
	s.Empty(tasks)
	s.Equal(2, unpin.Times())
	s.Zero(saveJob.MockTimes(), "GC must make progress using only DELETEs")
}

func (s *CopySegmentCheckerSuite) TestCheckGC_RefreshesElapsedCleanupTsAfterDelayedUnpin() {
	for _, tc := range []struct {
		name    string
		jobID   int64
		saveErr error
	}{
		{name: "deadline persisted", jobID: 100},
		{name: "deadline write fails", jobID: 101, saveErr: errors.New("transient catalog error")},
	} {
		s.Run(tc.name, func() {
			ctx := context.Background()
			save := mockey.Mock((*kvdatacoord.Catalog).Update).Return(nil).Build()
			defer save.UnPatch()
			unpin := mockey.Mock((*restoreSnapshotSource).UnpinSnapshot).
				Return(int64(0), "", 0, errors.New("transient etcd error")).Build()
			defer unpin.UnPatch()
			active := mockey.Mock((*restoreSnapshotSource).IsPinActive).Return(true).Build()
			defer active.UnPatch()
			s.checker.SnapshotSource = &restoreSnapshotSource{}

			job := &Job{CopySegmentJob: &datapb.CopySegmentJob{
				JobId:     tc.jobID,
				PinId:     90,
				State:     datapb.CopySegmentJobState_CopySegmentJobCompleted,
				CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
			}}
			s.Require().NoError(s.copyMeta.AddJob(ctx, job))
			s.checker.checkGC(job)
			s.Equal(job.GetCleanupTs(), s.copyMeta.GetJob(ctx, tc.jobID).GetCleanupTs())

			unpin.Return(int64(10), "snap_delayed", 0, nil)
			save.Return(tc.saveErr)
			before := time.Now().Truncate(time.Millisecond)
			s.checker.checkGC(job)
			updated := s.copyMeta.GetJob(ctx, tc.jobID)
			s.Require().NotNil(updated, "never delete the job in the tick that released the pin")
			s.Equal(1, save.Times())
			if tc.saveErr != nil {
				s.Equal(job.GetCleanupTs(), updated.GetCleanupTs())
				return
			}
			retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
			s.WithinRange(tsoutil.PhysicalTime(updated.GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
		})
	}
}

func (s *CopySegmentCheckerSuite) TestLogJobStats() {
	// Create jobs in different states
	jobs := []*Job{
		{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:        100,
				CollectionId: s.collectionID,
				State:        datapb.CopySegmentJobState_CopySegmentJobPending,
			},
			Tr: timerecord.NewTimeRecorder("job1"),
		},
		{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:        101,
				CollectionId: s.collectionID,
				State:        datapb.CopySegmentJobState_CopySegmentJobExecuting,
			},
			Tr: timerecord.NewTimeRecorder("job2"),
		},
		{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:        102,
				CollectionId: s.collectionID,
				State:        datapb.CopySegmentJobState_CopySegmentJobCompleted,
			},
			Tr: timerecord.NewTimeRecorder("job3"),
		},
	}

	for _, job := range jobs {
		err := s.copyMeta.AddJob(context.TODO(), job)
		s.NoError(err)
	}

	// Convert to interface slice
	jobInterfaces := make([]CopySegmentJob, len(jobs))
	for i, job := range jobs {
		jobInterfaces[i] = job
	}

	// Log job stats should not panic
	s.NotPanics(func() {
		s.checker.LogJobStats(jobInterfaces)
	})
}

func (s *CopySegmentCheckerSuite) TestLogTaskStats() {
	// Create tasks in different states
	tasks := []*Task{
		{
			CopyMeta: s.copyMeta,
			Tr:       timerecord.NewTimeRecorder("task1"),
			Times:    taskcommon.NewTimes(),
		},
		{
			CopyMeta: s.copyMeta,
			Tr:       timerecord.NewTimeRecorder("task2"),
			Times:    taskcommon.NewTimes(),
		},
		{
			CopyMeta: s.copyMeta,
			Tr:       timerecord.NewTimeRecorder("task3"),
			Times:    taskcommon.NewTimes(),
		},
		{
			CopyMeta: s.copyMeta,
			Tr:       timerecord.NewTimeRecorder("task4"),
			Times:    taskcommon.NewTimes(),
		},
	}

	tasks[0].Task.Store(&datapb.CopySegmentTask{
		TaskId: 1, JobId: s.jobID, State: datapb.CopySegmentTaskState_CopySegmentTaskPending,
	})
	tasks[1].Task.Store(&datapb.CopySegmentTask{
		TaskId: 2, JobId: s.jobID, State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
	})
	tasks[2].Task.Store(&datapb.CopySegmentTask{
		TaskId: 3, JobId: s.jobID, State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})
	tasks[3].Task.Store(&datapb.CopySegmentTask{
		TaskId: 4, JobId: s.jobID, State: datapb.CopySegmentTaskState_CopySegmentTaskFailed,
	})

	for _, task := range tasks {
		err := s.copyMeta.AddTask(context.TODO(), task)
		s.NoError(err)
	}

	// Log task stats should not panic
	s.NotPanics(func() {
		s.checker.LogTaskStats()
	})
}

func (s *CopySegmentCheckerSuite) TestClose() {
	// Close should be idempotent
	s.NotPanics(func() {
		s.checker.Close()
		s.checker.Close()
	})
}

func (s *CopySegmentCheckerSuite) TestFinishJob_UpdateSegmentStates() {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()
	meta.DrainStatsBuildChForTest()
	defer meta.DrainStatsBuildChForTest()

	// Create target segments in Flushed+IsImporting state (awaiting publication)
	seg1 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            101,
		CollectionID:  s.collectionID,
		PartitionID:   10,
		State:         commonpb.SegmentState_Flushed,
		IsImporting:   true,
		NumOfRows:     100,
		InsertChannel: "ch1",
	})
	err := s.meta.AddSegment(context.TODO(), seg1)
	s.NoError(err)

	// Create a job
	idMappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
	}

	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             s.jobID,
			CollectionId:      s.collectionID,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			IdMappings:        idMappings,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}

	err = s.copyMeta.AddJob(context.TODO(), job)
	s.NoError(err)

	// Create a completed task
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
		IdMappings:   idMappings,
	})
	err = s.copyMeta.AddTask(context.TODO(), task)
	s.NoError(err)

	// Finish job
	s.checker.finishJob(job, 100)

	// Target segment should be in Flushed state with IsImporting cleared
	segment := s.meta.GetSegment(context.TODO(), 101)
	s.Equal(commonpb.SegmentState_Flushed, segment.GetState())
	s.False(segment.GetIsImporting())
	// and enqueued for index building and stats discovery.
	meta.AssertBuildIndexEvents(s.T(), 101)
	meta.AssertNoBuildIndexEvent(s.T())
	s.Equal([]UniqueID{101}, meta.DrainStatsBuildChForTest())

	// Job should be completed
	updatedJob := s.copyMeta.GetJob(context.TODO(), s.jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
	s.Equal(int64(100), updatedJob.GetTotalRows())
}

func (s *CopySegmentCheckerSuite) TestUpdateJobStateAndReleaseRef_Completed() {
	snapshotName := "test_snapshot"
	jobID := int64(100)

	// Setup: Create job and increment ref count
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobPending,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Execute: Update job to Completed via atomic meta method
	err := s.copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	s.NoError(err)

	// Verify: Ref count is released
}

func (s *CopySegmentCheckerSuite) TestUpdateJobStateAndReleaseRef_Failed() {
	snapshotName := "test_snapshot_fail"
	jobID := int64(101)

	// Setup: Create job and increment ref count
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Execute: Update job to Failed via atomic meta method
	err := s.copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed))
	s.NoError(err)

	// Verify: Ref count is released
}

func (s *CopySegmentCheckerSuite) TestUpdateJobStateAndReleaseRef_Executing() {
	snapshotName := "test_snapshot_exec"
	jobID := int64(102)

	// Setup: Create job and increment ref count
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobPending,
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Execute: Update job to Executing (non-terminal state) via atomic meta method
	err := s.copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobExecuting))
	s.NoError(err)

	// Verify: Ref count is NOT released
}

func (s *CopySegmentCheckerSuite) TestCheckPendingJob_NoMappings_ReleasesRef() {
	snapshotName := "test_snapshot_no_mappings"
	jobID := int64(200)

	// Setup: Create job with no ID mappings
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobPending,
			CreatesCollection:  true,
			IdMappings:         []*datapb.CopySegmentIDMapping{}, // Empty
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Execute: Check pending job
	s.checker.checkPendingJob(job)

	// Verify: Job marked as Completed and ref released
	updatedJob := s.copyMeta.GetJob(context.TODO(), jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
}

func (s *CopySegmentCheckerSuite) TestCheckCopyingJob_AllTasksDone_ReleasesRef() {
	snapshotName := "test_snapshot_copying_completed"
	jobID := int64(400)

	// Setup: Create job in Executing state with all tasks completed
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection:  true,
			IdMappings: []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
			},
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Create segments for target segment ID mapping
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            101,
			State:         commonpb.SegmentState_Flushed,
			IsImporting:   true,
			NumOfRows:     100,
			CollectionID:  s.collectionID,
			InsertChannel: "ch1",
		},
	}
	s.meta.AddSegment(context.TODO(), segment)

	// Create a completed task
	task := &Task{
		CopyMeta:  s.copyMeta,
		Meta:      s.meta,
		indexMeta: s.dm.IndexMeta,
		Tr:        timerecord.NewTimeRecorder("test task"),
		Times:     taskcommon.NewTimes(),
	}
	taskProto := &datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10}},
	}
	task.Task.Store(taskProto)
	s.copyMeta.AddTask(context.TODO(), task)

	// Execute: Check copying job
	s.checker.checkCopyingJob(job)

	// Verify: Job marked as Completed and ref released
	updatedJob := s.copyMeta.GetJob(context.TODO(), jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
}

func (s *CopySegmentCheckerSuite) TestCheckCopyingJob_FailedTask_ReleasesRef() {
	snapshotName := "test_snapshot_task_failed"
	jobID := int64(500)

	// Setup: Create job in Executing state with a failed task
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       s.collectionID,
			SourceCollectionId: s.collectionID,
			SnapshotName:       snapshotName,
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection:  true,
			IdMappings: []*datapb.CopySegmentIDMapping{
				{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
			},
		},
		Tr: timerecord.NewTimeRecorder("test job"),
	}
	s.copyMeta.AddJob(context.TODO(), job)

	// Create a failed task
	task := &Task{
		CopyMeta:  s.copyMeta,
		Meta:      s.meta,
		indexMeta: s.dm.IndexMeta,
		Tr:        timerecord.NewTimeRecorder("test task"),
		Times:     taskcommon.NewTimes(),
	}
	taskProto := &datapb.CopySegmentTask{
		TaskId:       1002,
		JobId:        jobID,
		CollectionId: s.collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		Reason:       "test failure",
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10}},
	}
	task.Task.Store(taskProto)
	s.copyMeta.AddTask(context.TODO(), task)

	// Execute: Check copying job - should detect failed task and mark job as Failed
	s.checker.checkCopyingJob(job)

	// Verify: Job marked as Failed and ref released
	updatedJob := s.copyMeta.GetJob(context.TODO(), jobID)
	s.Equal(datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
}

// The task index uses a map. Pin the traversal order so L0 is always seen first.
type orderedLegacyCopyTasks struct {
	CopySegmentMeta
	tasks []CopySegmentTask
}

func (m orderedLegacyCopyTasks) GetTasksByJobID(context.Context, int64) []CopySegmentTask {
	return m.tasks
}

type legacyCopyPublicationCatalog struct {
	metastore.GenericCatalog
	writes []*datapb.SegmentInfo
	failID int64
}

func (c *legacyCopyPublicationCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	for _, action := range actions {
		if segment, ok := action.Entry.(*datapb.SegmentInfo); ok {
			c.writes = append(c.writes, segment)
			if segment.GetID() == c.failID {
				return errors.New("catalog write failed")
			}
		}
	}
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestFinishLegacyCopyJobPublication(t *testing.T) {
	const (
		l0        = 201
		base      = 202
		base2     = 203
		dropped   = 204
		unhealthy = 205
		compacted = 206
		ready     = 207
		empty     = 208
		missing   = 209
	)
	for _, tc := range []struct {
		name     string
		state    commonpb.SegmentState
		failBase bool
	}{
		{name: "importing", state: commonpb.SegmentState_Importing},
		{name: "already flushed but importing", state: commonpb.SegmentState_Flushed},
		{name: "failed base", state: commonpb.SegmentState_Importing, failBase: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			copies, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
			require.NoError(t, err)
			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			require.NoError(t, copies.AddJob(ctx, job))

			for _, seg := range []*datapb.SegmentInfo{
				{
					ID: l0, Level: datapb.SegmentLevel_L0, State: tc.state, IsImporting: true,
					Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 10, EntriesNum: 1}}}},
				},
				{ID: base, Level: datapb.SegmentLevel_L1, NumOfRows: 1, State: tc.state, IsImporting: true},
				{ID: base2, Level: datapb.SegmentLevel_L1, NumOfRows: 1, State: tc.state, IsImporting: true},
				{ID: dropped, Level: datapb.SegmentLevel_L1, NumOfRows: 1, State: commonpb.SegmentState_Dropped, IsImporting: true},
				{ID: unhealthy, State: commonpb.SegmentState_NotExist, IsImporting: true},
				{ID: compacted, Level: datapb.SegmentLevel_L1, NumOfRows: 1, State: tc.state, Compacted: true, IsImporting: true},
				{ID: ready, Level: datapb.SegmentLevel_L1, NumOfRows: 1, State: commonpb.SegmentState_Flushed},
				{ID: empty, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsImporting: true},
			} {
				seg.CollectionID = job.GetCollectionId()
				seg.PartitionID = 10
				seg.InsertChannel = "ch1"
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
			}

			first := CreateTestCopyTask(job.GetCollectionId(), l0).(*Task)
			second := CreateTestCopyTask(job.GetCollectionId(), base).(*Task)
			second.Task.Load().TaskId++
			second.Task.Load().IdMappings = append(second.GetIdMappings(),
				&datapb.CopySegmentIDMapping{TargetSegmentId: base2},
				&datapb.CopySegmentIDMapping{TargetSegmentId: l0})
			for _, id := range []int64{dropped, unhealthy, compacted, ready, empty, missing} {
				second.Task.Load().IdMappings = append(second.GetIdMappings(), &datapb.CopySegmentIDMapping{TargetSegmentId: id})
			}
			for _, task := range []*Task{first, second} {
				UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)(task)
				require.NoError(t, copies.AddTask(ctx, task))
			}
			catalog := &legacyCopyPublicationCatalog{GenericCatalog: m.Catalog}
			if tc.failBase {
				catalog.failID = base
			}
			m.Catalog = catalog
			meta.DrainBuildIndexChForTest()
			meta.DrainStatsBuildChForTest()

			checker := &Checker{
				Ctx: ctx, Meta: m,
				CopyMeta: orderedLegacyCopyTasks{CopySegmentMeta: copies, tasks: []CopySegmentTask{first, second}},
			}
			checker.finishJob(job, 1)
			updatedJob := copies.GetJob(ctx, job.GetJobId())
			if tc.failBase {
				require.Len(t, catalog.writes, 1)
				require.EqualValues(t, base, catalog.writes[0].GetID())
				require.True(t, m.GetSegment(ctx, base).GetIsImporting())
				require.True(t, m.GetSegment(ctx, base2).GetIsImporting())
				require.Equal(t, tc.state, m.GetSegment(ctx, base2).GetState())
				require.True(t, m.GetSegment(ctx, l0).GetIsImporting())
				require.Equal(t, tc.state, m.GetSegment(ctx, l0).GetState())
				require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, updatedJob.GetState())
				require.Contains(t, updatedJob.GetReason(), "failed to flush")
				require.Empty(t, meta.DrainBuildIndexChForTest())
				require.Empty(t, meta.DrainStatsBuildChForTest())
				return
			}

			require.Len(t, catalog.writes, 3)
			require.EqualValues(t, base, catalog.writes[0].GetID())
			require.EqualValues(t, base2, catalog.writes[1].GetID())
			require.EqualValues(t, l0, catalog.writes[2].GetID())
			for _, write := range catalog.writes {
				require.Equal(t, commonpb.SegmentState_Flushed, write.GetState())
				require.False(t, write.GetIsImporting())
				require.False(t, m.GetSegment(ctx, write.GetID()).GetIsImporting())
			}
			require.Equal(t, int64(0), m.GetSegment(ctx, l0).GetNumOfRows())
			require.NotEmpty(t, m.GetSegment(ctx, l0).GetDeltalogs())
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
			require.Equal(t, []int64{base, base2, l0}, meta.DrainBuildIndexChForTest())
			require.Equal(t, []int64{base, base2, l0}, meta.DrainStatsBuildChForTest())
		})
	}
}

type legacyCopyManifestNotifications struct {
	meta.SegmentIndexCatalog
	builds []int64
}

func (m *legacyCopyManifestNotifications) NotifyManifestIndexMigration(record *model.SegmentIndex) {
	m.builds = append(m.builds, record.BuildID)
	m.SegmentIndexCatalog.NotifyManifestIndexMigration(record)
}

func TestFinishLegacyCopyJobWakesManifestBackfill(t *testing.T) {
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
	UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)(task)
	require.NoError(t, copies.AddTask(ctx, task))
	job := NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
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
	notifications := &legacyCopyManifestNotifications{SegmentIndexCatalog: im}
	m.IndexCatalog = notifications
	meta.DrainBuildIndexChForTest()
	meta.DrainStatsBuildChForTest()
	checker := &Checker{Ctx: ctx, CopyMeta: copies, Meta: m}
	checker.finishJob(job, 1000)

	require.False(t, m.GetSegment(ctx, meta.RestartSegID).GetIsImporting())
	require.Equal(t, []int64{meta.RestartBuildID}, notifications.builds)
	select {
	case <-im.ManifestIndexBackfillNotifyForTest():
	default:
		t.Fatal("legacy publication did not wake manifest backfill")
	}
	work, pending = inspector.ScanForTest(ctx)
	require.Len(t, work, 1)
	require.Equal(t, 1, pending)
	require.Equal(t, []int64{meta.RestartSegID}, meta.DrainBuildIndexChForTest())
	require.Equal(t, []int64{meta.RestartSegID}, meta.DrainStatsBuildChForTest())

	// Rechecking an already published segment must not create any more work.
	total, failures := checker.publishLegacyCopySegments([]int64{meta.RestartSegID})
	require.Zero(t, total)
	require.Zero(t, failures)
	require.Len(t, notifications.builds, 1)
	require.Empty(t, im.ManifestIndexBackfillNotifyForTest())
	require.Empty(t, meta.DrainBuildIndexChForTest())
	require.Empty(t, meta.DrainStatsBuildChForTest())
}

func TestFinishJob_FlushFailure_RetriesUntilSuccess(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	const (
		jobID        = int64(600)
		collectionID = int64(100)
		segID        = int64(101)
	)
	mappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: segID, PartitionId: 10},
	}
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       collectionID,
			SourceCollectionId: collectionID,
			SnapshotName:       "test_snapshot_flush_fail",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection:  true,
			IdMappings:         mappings,
		},
		Tr:            timerecord.NewTimeRecorder("test job"),
		SnapshotCache: newCheckerRestoreSnapshotCache(mappings),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            segID,
		State:         commonpb.SegmentState_Flushed,
		IsImporting:   true,
		NumOfRows:     100,
		CollectionID:  collectionID,
		InsertChannel: "ch1",
	})))
	task := &Task{
		Ctx:      ctx,
		CopyMeta: copyMeta,
		Meta:     m,
		Tr:       timerecord.NewTimeRecorder("test task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       1001,
		JobId:        jobID,
		CollectionId: collectionID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		IdMappings:   mappings,
	})
	require.NoError(t, copyMeta.AddTask(ctx, task))

	var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
	failOnce := true
	patch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
		func(ctx context.Context, c metastore.GenericCatalog, segs []*datapb.SegmentInfo, incs ...metastore.BinlogsIncrement) error {
			if failOnce {
				failOnce = false
				return errors.New("etcd unavailable")
			}
			return origAlter(ctx, c, segs, incs...)
		}).Build()
	defer patch.UnPatch()

	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
	checker.CollectionRestorer = noopCollectionRestorer{}

	checker.checkCopyingJob(job)
	updatedJob := copyMeta.GetJob(ctx, jobID)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, updatedJob.GetState())
	require.True(t, m.GetSegment(ctx, segID).GetIsImporting())

	checker.checkCopyingJob(updatedJob)
	updatedJob = copyMeta.GetJob(ctx, jobID)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, updatedJob.GetState())
	require.False(t, m.GetSegment(ctx, segID).GetIsImporting())
}

type copyGroupingMetaTarget struct{ CopySegmentMeta }

func TestCopySegmentChecker_TextUsesConfiguredGrouping(t *testing.T) {
	cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
	previous := cfg.GetValue()
	defer cfg.SwapTempValue(previous)
	for _, size := range []int{1000, 0, -1} {
		for _, text := range []bool{false, true} {
			t.Run(fmt.Sprintf("size=%d/text=%t", size, text), func(t *testing.T) {
				cfg.SwapTempValue(fmt.Sprint(size))
				slotKey := Params.DataCoordCfg.SnapshotTaskSlotUsage.Key
				Params.Save(slotKey, "16")
				defer Params.Reset(slotKey)
				ctx := context.Background()
				pb := &datapb.CopySegmentJob{
					JobId:                        1,
					CollectionId:                 10,
					State:                        datapb.CopySegmentJobState_CopySegmentJobPending,
					CreatesCollection:            true,
					ChannelMapping:               map[string]string{"ch1": "ch1"},
					TransformStartAfterTimeticks: map[string]uint64{"ch1": 1},
				}
				if text {
					// Older persisted jobs must also use configured grouping for new tasks.
					pb.Options = []*commonpb.KeyValuePair{{Key: "snapshot_has_text", Value: "true"}}
				}
				for id := int64(1); id <= 2001; id++ {
					pb.IdMappings = append(pb.IdMappings, &datapb.CopySegmentIDMapping{SourceSegmentId: id, TargetSegmentId: 10000 + id, PartitionId: 1})
				}
				job := &Job{CopySegmentJob: pb, SnapshotCache: newCheckerRestoreSnapshotCache(pb.IdMappings)}
				catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
				store := metacache.NewMetaStore(catalog)
				mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store), MetaStore: store}
				fake := &copyGroupingMetaTarget{}
				defer mockey.Mock((*copyGroupingMetaTarget).GetJob).Return(job).Build().UnPatch()
				var tasks []CopySegmentTask
				defer mockey.Mock((*copyGroupingMetaTarget).GetTasksByJobID).To(func(context.Context, int64) []CopySegmentTask { return tasks }).Build().UnPatch()
				defer mockey.Mock((*copyGroupingMetaTarget).AddTask).To(func(_ context.Context, task CopySegmentTask) error { tasks = append(tasks, task); return nil }).Build().UnPatch()
				// Simulate a failed state transition after durable task creation.
				defer mockey.Mock((*copyGroupingMetaTarget).UpdateJobInState).Return(false, errors.New("persist failed")).Build().UnPatch()
				var next int64
				defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) { next++; return next, nil }).Build().UnPatch()
				checker := &Checker{Ctx: ctx, Meta: mt, CopyMeta: fake, alloc: &EmbeddedAllocator{}, CollectionRestorer: noopCollectionRestorer{}}
				require.NotPanics(t, func() { checker.checkPendingJob(job) })
				if size <= 0 {
					require.Empty(t, tasks, "invalid configuration must not create tasks")
					require.Zero(t, next, "invalid configuration must not allocate IDs")
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobPending, job.GetState())
					// Fixing the configuration resumes the same job's pending mappings.
					cfg.SwapTempValue("1000")
					checker.checkPendingJob(job)
				}
				require.Len(t, tasks, 3)
				require.Len(t, tasks[0].GetIdMappings(), 1000)
				require.Len(t, tasks[1].GetIdMappings(), 1000)
				require.Len(t, tasks[2].GetIdMappings(), 1)
				var count int
				for _, task := range tasks {
					count += len(task.GetIdMappings())
					require.EqualValues(t, 16, task.GetTaskSlot())
				}
				require.Equal(t, 2001, count)
				before := len(tasks)
				Params.Save(slotKey, "32")
				checker.checkPendingJob(job)
				require.Len(t, tasks, before, "recovery must reuse the persisted task grouping")
				for _, task := range tasks {
					require.EqualValues(t, 16, task.GetTaskSlot())
				}
			})
		}
	}
}
